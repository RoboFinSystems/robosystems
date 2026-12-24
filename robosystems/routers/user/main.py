"""User profile management endpoints."""

import asyncio
from datetime import UTC, datetime

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Request, status
from sqlalchemy.orm import Session

from ...config import env
from ...database import get_db_session
from ...logger import logger
from ...middleware.auth.dependencies import (
  get_current_user,
  get_optional_jwt_user,
)
from ...middleware.otel.metrics import (
  endpoint_metrics_decorator,
  get_endpoint_metrics,
)
from ...middleware.rate_limits import user_management_rate_limit_dependency
from ...models.api.common import (
  AUTHENTICATED_ERROR_RESPONSES,
  ErrorCode,
  ErrorResponse,
  create_error_response,
)
from ...models.api.user import (
  UpdateUserRequest,
  UserResponse,
)
from ...models.core import User
from ...operations import account_email
from ...operations import passkeys as passkey_ops
from ...operations.notifications import deliver_email
from ...security import SecurityAuditLogger, SecurityEventType
from ...security.input_validation import (
  sanitize_string,
  validate_email,
)
from ..auth.utils import detect_app_source

router = APIRouter(tags=["User"])


@router.get(
  "/user",
  response_model=UserResponse,
  summary="Get Current User",
  operation_id="getCurrentUser",
  responses={**AUTHENTICATED_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  endpoint_name="/v1/user", business_event_type="user_info_accessed"
)
async def get_current_user_info(
  current_user: User = Depends(get_current_user),
  _rate_limit: None = Depends(user_management_rate_limit_dependency),
) -> UserResponse:
  user_id = getattr(current_user, "id", None) if current_user else None

  try:
    user_response = UserResponse(
      id=current_user.id,
      name=current_user.name,
      email=current_user.email,
      email_verified=current_user.email_verified,
      accounts=[],
    )

    metrics_instance = get_endpoint_metrics()
    metrics_instance.record_business_event(
      endpoint="/v1/user",
      method="GET",
      event_type="user_info_accessed",
      event_data={
        "user_id": user_id,
        "has_name": bool(current_user.name),
        "has_email": bool(current_user.email),
      },
      user_id=user_id,
    )

    return user_response

  except Exception as e:
    logger.error(f"Error retrieving user info: {e!s}")
    raise create_error_response(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Error retrieving user information",
      code=ErrorCode.INTERNAL_ERROR,
    )


@router.put(
  "/user",
  response_model=UserResponse,
  summary="Update User Profile",
  description=(
    "Update the signed-in user's name or email address. Takes a signed-in "
    "session; an API key is answered with 401.\n\n"
    "Changing `email` needs a fresh proof in the same request "
    "(`reauth_password` or `reauth_assertion`) and does not take effect at "
    "once. The new address is returned as `pending_email` and a confirmation "
    "link is sent to it; `email` stays the current address, which keeps "
    "working for sign-in and password reset, until that link is opened while "
    "signed in to the account. A notice goes to the current address. A second "
    "request replaces the first, and its link stops working. On a deployment "
    "that runs without email verification the address changes at once and "
    "`pending_email` is not set."
  ),
  operation_id="updateUser",
  responses={
    **AUTHENTICATED_ERROR_RESPONSES,
    409: {"model": ErrorResponse, "description": "Email already in use"},
  },
)
@endpoint_metrics_decorator(
  endpoint_name="/v1/user", business_event_type="user_profile_updated"
)
async def update_user_profile(
  request: UpdateUserRequest,
  fastapi_request: Request,
  background_tasks: BackgroundTasks,
  current_user: User | None = Depends(get_optional_jwt_user),
  db: Session = Depends(get_db_session),
  _rate_limit: None = Depends(user_management_rate_limit_dependency),
) -> UserResponse:
  # Interactive session only: long-lived, widely copied API keys are not proof
  # of presence for changing the sign-in address (same rule as passkeys).
  if current_user is None:
    raise create_error_response(
      status_code=status.HTTP_401_UNAUTHORIZED,
      detail="An interactive session is required to update your profile",
      code=ErrorCode.UNAUTHORIZED,
    )
  user_id = current_user.id

  try:
    update_data = request.model_dump(exclude_unset=True)
    if not update_data:
      metrics_instance = get_endpoint_metrics()
      metrics_instance.record_business_event(
        endpoint="/v1/user",
        method="PUT",
        event_type="user_update_empty",
        event_data={"user_id": user_id},
        user_id=user_id,
      )
      raise create_error_response(
        status_code=status.HTTP_400_BAD_REQUEST,
        detail="No fields provided for update",
        code=ErrorCode.INVALID_INPUT,
      )

    fields_updated = list(update_data.keys())
    sanitized_email = None
    email_changed = False

    # Case-insensitive, so resubmitting your own address is a no-op rather than
    # a reauth prompt followed by a 409 against your own row.
    current_email_lower = (current_user.email or "").lower()
    if (
      "email" in update_data
      and update_data["email"].strip().lower() != current_email_lower
    ):
      if not validate_email(update_data["email"]):
        raise create_error_response(
          status_code=status.HTTP_400_BAD_REQUEST,
          detail="Invalid email format",
          code=ErrorCode.INVALID_INPUT,
        )

      # A live proof (password or fresh passkey assertion) is required, as for
      # passkey enrollment/removal; a session alone is not enough.
      try:
        await asyncio.to_thread(
          passkey_ops.verify_reauth,
          db,
          current_user,
          password=request.reauth_password,
          assertion=request.reauth_assertion,
        )
      except passkey_ops.ReauthInvalidError:
        client_ip = fastapi_request.client.host if fastapi_request.client else None
        SecurityAuditLogger.log_security_event(
          event_type=SecurityEventType.AUTH_FAILURE,
          user_id=str(user_id),
          ip_address=client_ip,
          user_agent=fastapi_request.headers.get("user-agent"),
          endpoint="/v1/user",
          details={"action": "email_change_reauth_failed"},
          risk_level="medium",
        )
        raise create_error_response(
          status_code=status.HTTP_401_UNAUTHORIZED,
          detail="Re-authentication is required to change your email",
          code=ErrorCode.UNAUTHORIZED,
        )

      # Stored lowercase: login and reset lowercase before lookup, so a
      # mixed-case address would never match.
      sanitized_email = sanitize_string(update_data["email"], max_length=254).lower()
      existing_user = User.get_by_email(sanitized_email, db)
      if existing_user:
        metrics_instance = get_endpoint_metrics()
        metrics_instance.record_business_event(
          endpoint="/v1/user",
          method="PUT",
          event_type="user_update_email_conflict",
          event_data={"user_id": user_id, "attempted_email": update_data["email"]},
          user_id=user_id,
        )
        raise create_error_response(
          status_code=status.HTTP_409_CONFLICT,
          detail="Email already in use by another account",
          code=ErrorCode.ALREADY_EXISTS,
        )

    user_in_session = User.get_by_id(user_id, db)
    if not user_in_session:
      raise create_error_response(
        status_code=status.HTTP_404_NOT_FOUND,
        detail="User not found",
        code=ErrorCode.NOT_FOUND,
      )

    client_ip = fastapi_request.client.host if fastapi_request.client else None
    user_agent = fastapi_request.headers.get("user-agent")

    if "name" in update_data:
      user_in_session.name = sanitize_string(update_data["name"], max_length=100)

    # sanitized_email is set only for a real, reauthenticated change. Where
    # verification runs, the new address is held as pending and the account
    # keeps its address until the link sent to the new one is confirmed.
    previous_email: str | None = None
    pending_email: str | None = None
    change_token: str | None = None
    if sanitized_email and env.EMAIL_VERIFICATION_ENABLED:
      change_token = account_email.request_email_change(
        db,
        user_in_session,
        sanitized_email,
        ip_address=client_ip,
        user_agent=user_agent,
        auto_commit=False,
      )
      pending_email = sanitized_email
    elif sanitized_email:
      previous_email = account_email.move_email(db, user_in_session, sanitized_email)
      email_changed = True

    user_in_session.updated_at = datetime.now(UTC)

    db.commit()
    db.refresh(user_in_session)

    app_source = detect_app_source(fastapi_request) if sanitized_email else None

    # The address the account holds is told of the change, or of the request
    # for one: the signal its holder gets if they did not ask for it. Sent
    # regardless of EMAIL_VERIFICATION_ENABLED; fire-and-forget.
    if email_changed and previous_email:
      background_tasks.add_task(
        deliver_email,
        email_type="email_changed",
        to_email=previous_email,
        user_name=user_in_session.name or "there",
        new_email=account_email.mask_email(user_in_session.email),
        app=app_source or "roboledger",
      )

    if pending_email and change_token:
      app = app_source or "roboledger"

      background_tasks.add_task(
        deliver_email,
        email_type="email_change_requested",
        to_email=user_in_session.email,
        user_name=user_in_session.name or "there",
        new_email=account_email.mask_email(pending_email),
        app=app,
      )
      background_tasks.add_task(
        deliver_email,
        email_type="email_change_confirmation",
        to_email=pending_email,
        user_name=user_in_session.name or "there",
        token=change_token,
        app=app,
      )

      SecurityAuditLogger.log_security_event(
        event_type=SecurityEventType.EMAIL_SENT,
        user_id=str(user_id),
        ip_address=client_ip,
        user_agent=user_agent,
        endpoint="/v1/user",
        details={
          "email_type": "email_change_confirmation",
          "reason": "email_change_requested",
          "app_source": app,
        },
        risk_level="low",
      )

      logger.info(f"Queued email change confirmation for user {user_id}")

    account_email.clear_cached_profile(user_id)

    SecurityAuditLogger.log_security_event(
      event_type=SecurityEventType.AUTH_SUCCESS,
      user_id=str(user_id),
      ip_address=client_ip,
      user_agent=user_agent,
      endpoint="/v1/user",
      details={
        "action": "profile_updated",
        "fields_changed": fields_updated,
        "email_changed": email_changed,
        "email_change_pending": pending_email is not None,
        "name_changed": "name" in fields_updated,
      },
      risk_level="low",
    )

    metrics_instance = get_endpoint_metrics()
    metrics_instance.record_business_event(
      endpoint="/v1/user",
      method="PUT",
      event_type="user_profile_updated",
      event_data={
        "user_id": user_id,
        "fields_updated": ",".join(fields_updated),
        "email_changed": email_changed,
        "name_changed": "name" in fields_updated,
      },
      user_id=user_id,
    )

    return UserResponse(
      id=user_in_session.id,
      name=user_in_session.name,
      email=user_in_session.email,
      email_verified=user_in_session.email_verified,
      pending_email=pending_email,
      accounts=[],
    )

  except HTTPException:
    raise
  except Exception as e:
    db.rollback()
    logger.error(f"Error updating user profile: {e!s}")
    raise create_error_response(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Error updating user profile",
      code=ErrorCode.INTERNAL_ERROR,
    )
