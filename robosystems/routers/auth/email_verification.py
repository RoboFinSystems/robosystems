"""Email verification endpoints."""

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Request, status
from sqlalchemy.orm import Session

from robosystems.operations.notifications import deliver_email
from robosystems.security.request_context import publish_principal

from ...config.constants import (
  EMAIL_TOKEN_EXPIRY_HOURS,
  JWT_EXPIRY_HOURS,
  TOKEN_GRACE_PERIOD_MINUTES,
)
from ...database import get_async_db_session
from ...logger import logger
from ...middleware.auth.jwt import create_jwt_token, verify_jwt_claims
from ...middleware.rate_limits import auth_rate_limit_dependency
from ...models.api.auth import AuthResponse, EmailVerificationRequest
from ...models.api.common import COMMON_ERROR_RESPONSES, ErrorResponse
from ...models.core import User, UserToken
from ...security import SecurityAuditLogger, SecurityEventType
from ...security.device_fingerprinting import extract_device_fingerprint
from .utils import detect_app_source, may_issue_session_without_login

router = APIRouter()


async def get_current_user_for_email_verification(
  request: Request,
  session: Session = Depends(get_async_db_session),
) -> User:
  """Local copy of the shared dependency, avoiding a circular import with
  `middleware.auth.dependencies`. Raises 401 when authentication fails."""
  # Read directly so it doesn't show in the OpenAPI params.
  authorization = request.headers.get("authorization")

  if not authorization or not authorization.startswith("Bearer "):
    raise HTTPException(
      status_code=status.HTTP_401_UNAUTHORIZED,
      detail="Authentication required",
      headers={"WWW-Authenticate": "Bearer"},
    )

  jwt_token = authorization[7:]  # Remove "Bearer " prefix

  device_fingerprint = extract_device_fingerprint(request)
  verify_result = verify_jwt_claims(jwt_token, device_fingerprint)

  if not verify_result:
    raise HTTPException(
      status_code=status.HTTP_401_UNAUTHORIZED,
      detail="Invalid or expired token",
      headers={"WWW-Authenticate": "Bearer"},
    )
  user_id, token_session_version = verify_result

  user = User.get_by_id(user_id, session)
  if not user or not user.is_active:
    raise HTTPException(
      status_code=status.HTTP_401_UNAUTHORIZED,
      detail="User not found or inactive",
    )

  if int(user.session_version or 0) != int(token_session_version):
    raise HTTPException(
      status_code=status.HTTP_401_UNAUTHORIZED,
      detail="Token session has been invalidated",
      headers={"WWW-Authenticate": "Bearer"},
    )

  publish_principal(request, str(user.id), "jwt_token")

  client_ip = request.client.host if request.client else None
  user_agent = request.headers.get("user-agent")
  SecurityAuditLogger.log_auth_success(
    user_id=str(user_id),
    ip_address=client_ip,
    user_agent=user_agent,
    auth_method="jwt_token",
  )

  return user


@router.post(
  "/email/resend",
  summary="Resend Email Verification",
  description="Resend verification email to the authenticated user. Rate limited to 3 per hour.",
  operation_id="resendVerificationEmail",
  responses={
    **COMMON_ERROR_RESPONSES,
    503: {"model": ErrorResponse, "description": "Email service unavailable"},
  },
)
async def resend_verification_email(
  request: Request,
  background_tasks: BackgroundTasks,
  current_user: User = Depends(get_current_user_for_email_verification),
  session: Session = Depends(get_async_db_session),
  _rate_limit: None = Depends(auth_rate_limit_dependency),
) -> dict:
  if current_user.email_verified:
    raise HTTPException(
      status_code=status.HTTP_400_BAD_REQUEST,
      detail="Email is already verified",
    )

  client_ip = request.client.host if request.client else None
  user_agent = request.headers.get("user-agent")

  token = UserToken.create_token(
    user_id=current_user.id,
    token_type="email_verification",
    hours=EMAIL_TOKEN_EXPIRY_HOURS,
    session=session,
    ip_address=client_ip,
    user_agent=user_agent,
  )

  app = detect_app_source(request)

  background_tasks.add_task(
    deliver_email,
    email_type="email_verification",
    to_email=current_user.email,
    user_name=current_user.name,
    token=token,
    app=app,
  )

  SecurityAuditLogger.log_security_event(
    event_type=SecurityEventType.EMAIL_SENT,
    user_id=current_user.id,
    ip_address=client_ip,
    user_agent=user_agent,
    endpoint="/v1/auth/email/resend",
    details={
      "email_type": "verification",
      "app_source": app,
    },
    risk_level="low",
  )

  logger.info(f"Queued verification email to {current_user.email}")
  return {"message": "Verification email sent. Please check your inbox."}


async def _signed_in_as(request: Request, session: Session, user_id: str) -> bool:
  try:
    user = await get_current_user_for_email_verification(request, session)
  except HTTPException:
    return False
  return str(user.id) == user_id


@router.post(
  "/email/verify",
  response_model=AuthResponse,
  summary="Verify Email",
  description="Verify email address with token from email link, while signed in to the account. Without a session for that account it returns 403 and the token stays usable. Returns a renewed JWT.",
  operation_id="verifyEmail",
  responses={**COMMON_ERROR_RESPONSES},
)
async def verify_email(
  request: EmailVerificationRequest,
  fastapi_request: Request,
  background_tasks: BackgroundTasks,
  session: Session = Depends(get_async_db_session),
) -> AuthResponse:
  # The link shows control of the mailbox; the session shows the same person
  # holds the account. Checked before the token is consumed.
  user_id = UserToken.validate_token(request.token, "email_verification", session)
  if user_id and not await _signed_in_as(fastapi_request, session, user_id):
    raise HTTPException(
      status_code=status.HTTP_403_FORBIDDEN,
      detail=(
        "Sign in to your account, then open this link again. "
        "If you can't sign in, reset your password first."
      ),
    )

  user_id = user_id and UserToken.verify_token(
    raw_token=request.token,
    token_type="email_verification",
    session=session,
  )

  if not user_id:
    raise HTTPException(
      status_code=status.HTTP_400_BAD_REQUEST,
      detail="Invalid or expired verification token",
    )

  user = User.get_by_id(user_id, session)
  if not user:
    raise HTTPException(
      status_code=status.HTTP_400_BAD_REQUEST,
      detail="User not found",
    )

  user.verify_email(session)

  client_ip = fastapi_request.client.host if fastapi_request.client else None
  user_agent = fastapi_request.headers.get("user-agent")

  app = detect_app_source(fastapi_request)

  background_tasks.add_task(
    deliver_email,
    email_type="welcome",
    to_email=user.email,
    user_name=user.name,
    app=app,
  )

  SecurityAuditLogger.log_security_event(
    event_type=SecurityEventType.EMAIL_VERIFIED,
    user_id=user.id,
    ip_address=client_ip,
    user_agent=user_agent,
    endpoint="/v1/auth/email/verify",
    details={
      "app_source": app,
    },
    risk_level="low",
  )

  user_info = {
    "id": user.id,
    "name": user.name,
    "email": user.email,
    "email_verified": user.email_verified,
  }

  if not may_issue_session_without_login(session, user):
    logger.info(f"Email verified for user {user.email}; sign-in required")
    return AuthResponse(
      user=user_info,
      message="Email verified successfully. Sign in to continue.",
    )

  # Auto-login with device binding.
  device_fingerprint = extract_device_fingerprint(fastapi_request)
  jwt_token = create_jwt_token(user.id, device_fingerprint, session=session)

  logger.info(f"Email verified for user {user.email}")

  expires_in = int(JWT_EXPIRY_HOURS * 3600)
  refresh_threshold = int(TOKEN_GRACE_PERIOD_MINUTES * 60)

  return AuthResponse(
    user=user_info,
    message="Email verified successfully. Welcome to RoboSystems!",
    token=jwt_token,
    expires_in=expires_in,
    refresh_threshold=refresh_threshold,
  )
