"""Single Sign-On (SSO) endpoints."""

import hashlib
import json
import secrets
import uuid
from datetime import UTC, datetime, timedelta
from urllib.parse import urlsplit

import jwt
import redis
from fastapi import (
  APIRouter,
  Cookie,
  Depends,
  HTTPException,
  Request,
  Response,
  status,
)
from sqlalchemy.orm import Session

from robosystems.security.request_context import publish_principal

from ...config import env
from ...config.constants import JWT_EXPIRY_HOURS, TOKEN_GRACE_PERIOD_MINUTES
from ...database import get_async_db_session
from ...logger import logger
from ...middleware.auth.distributed_lock import get_sso_lock_manager
from ...middleware.auth.jwt import (
  create_jwt_token,
  create_sso_token,
  get_async_redis_client,
  is_session_revoked,
  read_session_context,
  session_max_age_reached,
  verify_jwt_claims,
)
from ...middleware.rate_limits import sso_rate_limit_dependency
from ...models.api.auth import (
  AuthResponse,
  SSOCompleteRequest,
  SSOExchangeRequest,
  SSOExchangeResponse,
  SSOTokenResponse,
)
from ...models.api.common import COMMON_ERROR_RESPONSES
from ...models.core import User
from ...security import SecurityAuditLogger, SecurityEventType
from ...security.device_fingerprinting import extract_device_fingerprint
from .utils import (
  AVAILABLE_APPS,
  SSO_SESSION_EXPIRY_SECONDS,
  SSO_TOKEN_EXPIRY_SECONDS,
  Config,
  dump_sso_session,
  is_safe_relative_path,
  load_sso_session,
)

router = APIRouter()


@router.post(
  "/sso-token",
  response_model=SSOTokenResponse,
  summary="Generate SSO Token",
  description="Step 1 of 3 in the cross-app SSO flow. Issues a single-use token (5 minute TTL) for handoff to a target application.",
  operation_id="generateSSOToken",
  responses={**COMMON_ERROR_RESPONSES},
)
async def generate_sso_token(
  request: Request,
  auth_token: str | None = Cookie(None, alias="auth-token"),
  session: Session = Depends(get_async_db_session),
  _rate_limit: None = Depends(sso_rate_limit_dependency),
) -> SSOTokenResponse:
  try:
    # Header read directly so it doesn't show in the OpenAPI params; cookie fallback.
    authorization = request.headers.get("authorization")
    jwt_token = None
    if authorization and authorization.startswith("Bearer "):
      jwt_token = authorization[7:]  # Remove "Bearer " prefix
    elif auth_token:
      jwt_token = auth_token  # Cookie fallback for clients that still send one

    if not jwt_token:
      raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Not authenticated",
        headers={"WWW-Authenticate": "Bearer"},
      )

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
        status_code=status.HTTP_401_UNAUTHORIZED, detail="User not found or inactive"
      )

    if int(user.session_version or 0) != int(token_session_version):
      raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Token session has been invalidated",
        headers={"WWW-Authenticate": "Bearer"},
      )

    publish_principal(request, str(user.id), "jwt_token")

    # The handoff continues this session: same id, same sign-in time, so
    # switching apps neither forks the session nor restarts its clock.
    session_context = read_session_context(jwt_token)
    if session_context is None:
      raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid or expired token",
        headers={"WWW-Authenticate": "Bearer"},
      )
    if session_max_age_reached(session_context.auth_time):
      raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Session has reached its maximum age. Please sign in again.",
        headers={"WWW-Authenticate": "Bearer"},
      )

    sso_token, token_id = create_sso_token(
      user.id,
      session=session,
      session_id=session_context.session_id,
      auth_time=session_context.auth_time,
    )
    expires_at = datetime.now(UTC) + timedelta(seconds=SSO_TOKEN_EXPIRY_SECONDS)

    try:
      redis_client = await get_async_redis_client()

      lock_manager = get_sso_lock_manager()
      if lock_manager:
        async with lock_manager.lock_sso_token(token_id, "token_creation"):
          existing_token = await redis_client.get(f"sso_token:{token_id}")
          if existing_token:
            # UUID4 collision: effectively impossible, so treat as suspicious.
            SecurityAuditLogger.log_security_event(
              event_type=SecurityEventType.SUSPICIOUS_ACTIVITY,
              details={
                "action": "sso_token_id_collision",
                "token_id": token_id[:8] + "...",
                "user_id": user.id,
              },
              risk_level="high",
            )
            raise HTTPException(
              status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
              detail="Token generation conflict",
            )

          await redis_client.setex(
            f"sso_token:{token_id}",
            SSO_TOKEN_EXPIRY_SECONDS,
            user.id,
          )
      else:
        # Fallback without locking if lock manager unavailable
        logger.warning(
          "SSO lock manager unavailable, proceeding without distributed locking"
        )
        await redis_client.setex(
          f"sso_token:{token_id}",
          SSO_TOKEN_EXPIRY_SECONDS,
          user.id,
        )

    except redis.RedisError as e:
      logger.error(f"Failed to store SSO token in Redis: {e!s}")
      SecurityAuditLogger.log_security_event(
        event_type=SecurityEventType.SUSPICIOUS_ACTIVITY,
        details={
          "action": "sso_token_storage_failed",
          "error": str(e),
          "user_id": user.id,
        },
        risk_level="high",
      )
      raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="SSO token generation failed",
      )

    # Use available apps constant
    available_apps = AVAILABLE_APPS

    return SSOTokenResponse(
      token=sso_token,
      expires_at=expires_at,
      apps=available_apps,
    )

  except HTTPException:
    raise
  except Exception as e:
    logger.error(f"SSO token generation error: {e!s}")
    raise HTTPException(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="SSO token generation failed",
    )


@router.post(
  "/sso-exchange",
  response_model=SSOExchangeResponse,
  summary="SSO Token Exchange",
  description="Step 2 of 3. Exchanges the SSO token for a short-lived session ID. Avoids passing tokens in redirect URLs.",
  operation_id="ssoTokenExchange",
  responses={**COMMON_ERROR_RESPONSES},
)
async def sso_token_exchange(
  request: SSOExchangeRequest,
  session: Session = Depends(get_async_db_session),
  _rate_limit: None = Depends(sso_rate_limit_dependency),
) -> SSOExchangeResponse:
  try:
    if not request.token or not isinstance(request.token, str):
      raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid SSO token format"
      )

    if request.target_app not in AVAILABLE_APPS:
      raise HTTPException(
        status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid target application"
      )

    if request.return_url and not is_safe_relative_path(request.return_url):
      raise HTTPException(
        status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid return URL"
      )

    secret_key = Config.get_jwt_secret()

    try:
      payload = jwt.decode(
        request.token,
        secret_key,
        algorithms=["HS256"],
        issuer=env.JWT_ISSUER,
        audience=env.JWT_AUDIENCE,
      )
      user_id = payload.get("user_id")
      is_sso = payload.get("sso", False)
      token_id = payload.get("token_id")

      if not user_id or not is_sso or not token_id:
        raise HTTPException(
          status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid SSO token"
        )

      # Single-use check under a distributed lock.
      try:
        redis_client = await get_async_redis_client()
        lock_manager = get_sso_lock_manager()

        if lock_manager:
          async with lock_manager.lock_sso_token(token_id, "token_exchange"):
            stored_user_id = await redis_client.get(f"sso_token:{token_id}")

            if not stored_user_id:
              SecurityAuditLogger.log_security_event(
                event_type=SecurityEventType.AUTHORIZATION_DENIED,
                details={
                  "action": "sso_token_exchange_not_found",
                  "token_id": token_id[:8] + "...",
                  "user_id": user_id,
                },
                risk_level="medium",
              )
              raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="SSO token expired or already used",
              )

            if not secrets.compare_digest(stored_user_id, user_id):
              SecurityAuditLogger.log_security_event(
                event_type=SecurityEventType.AUTHORIZATION_DENIED,
                details={
                  "action": "sso_token_exchange_user_mismatch",
                  "token_id": token_id[:8] + "...",
                  "expected_user": user_id,
                },
                risk_level="high",
              )
              raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid SSO token"
              )

            exchange_marker = await redis_client.get(f"sso_token_exchange:{token_id}")
            if exchange_marker:
              SecurityAuditLogger.log_security_event(
                event_type=SecurityEventType.SUSPICIOUS_ACTIVITY,
                details={
                  "action": "sso_token_double_exchange_attempt",
                  "token_id": token_id[:8] + "...",
                  "user_id": user_id,
                },
                risk_level="high",
              )
              raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="SSO token is already being processed",
              )

            # The marker must outlive the token, or the double-exchange guard
            # expires while the token is still valid.
            await redis_client.setex(
              f"sso_token_exchange:{token_id}", SSO_TOKEN_EXPIRY_SECONDS, "exchanged"
            )

            SecurityAuditLogger.log_security_event(
              event_type=SecurityEventType.AUTH_SUCCESS,
              details={
                "action": "sso_token_exchange_marked",
                "token_id": token_id[:8] + "...",
                "user_id": user_id,
              },
              risk_level="low",
            )
        else:
          # Fallback without locking
          logger.warning("SSO lock manager unavailable for token exchange")
          stored_user_id = await redis_client.get(f"sso_token:{token_id}")

          if not stored_user_id:
            raise HTTPException(
              status_code=status.HTTP_401_UNAUTHORIZED,
              detail="SSO token expired or already used",
            )

          if not secrets.compare_digest(stored_user_id, user_id):
            raise HTTPException(
              status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid SSO token"
            )

          await redis_client.setex(
            f"sso_token_exchange:{token_id}", SSO_TOKEN_EXPIRY_SECONDS, "exchanged"
          )

      except redis.RedisError as e:
        logger.error(f"Redis error during SSO token exchange: {e!s}")
        raise HTTPException(
          status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
          detail="SSO token validation failed",
        )

    except jwt.ExpiredSignatureError:
      raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED, detail="SSO token expired"
      )
    except jwt.InvalidTokenError:
      raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid SSO token"
      )

    user = User.get_by_id(user_id, session)
    if not user or not user.is_active:
      raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED, detail="User not found or inactive"
      )

    try:
      token_session_version = int(payload.get("session_version", 0))
    except TypeError, ValueError:
      raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid SSO token"
      )

    try:
      current_session_version = int(getattr(user, "session_version", 0) or 0)
    except TypeError, ValueError:
      current_session_version = 0

    if token_session_version != current_session_version:
      raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="SSO token session has been invalidated",
      )

    session_id = str(uuid.uuid4())
    expires_at = datetime.now(UTC) + timedelta(
      seconds=SSO_SESSION_EXPIRY_SECONDS
    )  # Very short

    try:
      redis_client = await get_async_redis_client()
      lock_manager = get_sso_lock_manager()

      if lock_manager:
        async with lock_manager.lock_sso_session(session_id, "session_creation"):
          existing_session = await redis_client.get(f"sso_session:{session_id}")
          if existing_session:
            SecurityAuditLogger.log_security_event(
              event_type=SecurityEventType.SUSPICIOUS_ACTIVITY,
              details={
                "action": "sso_session_id_collision",
                "session_id": session_id[:8] + "...",
                "user_id": user_id,
              },
              risk_level="high",
            )
            raise HTTPException(
              status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
              detail="Session creation conflict",
            )

          session_data = {
            "user_id": user_id,
            "token_id": token_id,  # Reference to original SSO token
            "target_app": request.target_app,
            "return_url": request.return_url,
            "browser_nonce_hash": request.browser_nonce_hash,
            "session_version": current_session_version,
            "sid": payload.get("sid"),
            "auth_time": payload.get("auth_time"),
            "created_at": datetime.now(UTC).isoformat(),
          }

          await redis_client.setex(
            f"sso_session:{session_id}",
            SSO_SESSION_EXPIRY_SECONDS,
            dump_sso_session(session_id, session_data),
          )

          SecurityAuditLogger.log_security_event(
            event_type=SecurityEventType.AUTH_SUCCESS,
            details={
              "action": "sso_session_created",
              "session_id": session_id[:8] + "...",
              "user_id": user_id,
              "target_app": request.target_app,
            },
            risk_level="low",
          )
      else:
        # Fallback without locking
        logger.warning("SSO lock manager unavailable for session creation")
        session_data = {
          "user_id": user_id,
          "token_id": token_id,
          "target_app": request.target_app,
          "return_url": request.return_url,
          "browser_nonce_hash": request.browser_nonce_hash,
          "session_version": current_session_version,
          "sid": payload.get("sid"),
          "auth_time": payload.get("auth_time"),
          "created_at": datetime.now(UTC).isoformat(),
        }

        await redis_client.setex(
          f"sso_session:{session_id}",
          SSO_SESSION_EXPIRY_SECONDS,
          dump_sso_session(session_id, session_data),
        )

    except redis.RedisError as e:
      logger.error(f"Failed to store SSO session in Redis: {e!s}")
      raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Session creation failed",
      )

    app_urls = Config.get_app_urls()

    base_url = app_urls.get(request.target_app)
    if not base_url:
      raise HTTPException(
        status_code=status.HTTP_400_BAD_REQUEST, detail="Target app URL not configured"
      )

    # Handoff entry point: the target app's login page consumes ?session_id=
    # and calls sso-complete itself.
    redirect_url = f"{base_url}/login"

    return SSOExchangeResponse(
      session_id=session_id,
      redirect_url=redirect_url,
      expires_at=expires_at,
    )

  except HTTPException:
    raise
  except Exception as e:
    logger.error(f"SSO token exchange error: {e!s}")
    raise HTTPException(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="SSO exchange failed"
    )


def _assert_browser_binding(body: SSOCompleteRequest, session_data: dict) -> None:
  """A handoff completes only in the browser that started it.

  The target app mints a nonce when it begins the bridge and sends its hash
  through the login home into the exchange; the browser that completes must
  hold the nonce. A session minted without a hash has no browser to belong to,
  so it is never completed: current apps strip a handoff they did not start.
  """
  expected = session_data.get("browser_nonce_hash")
  provided = body.browser_nonce
  digest = hashlib.sha256((provided or "").encode()).hexdigest()
  if expected and provided and secrets.compare_digest(expected, digest):
    return
  SecurityAuditLogger.log_security_event(
    event_type=SecurityEventType.AUTHORIZATION_DENIED,
    details={
      "action": "sso_completion_browser_mismatch",
      "target_app": session_data.get("target_app"),
      "session_bound": bool(expected),
      "nonce_presented": bool(provided),
    },
    risk_level="high",
  )
  raise HTTPException(
    status_code=status.HTTP_401_UNAUTHORIZED,
    detail="Session expired or invalid",
  )


def _handoff_session(session_data: dict) -> tuple[str | None, int | None]:
  """The session a handoff continues, as ``(session_id, auth_time)``; both None
  when it starts a new one. Refuses a session that has since been ended or has
  reached its maximum age.

  The sign-in time is carried even when the originating token had no session
  id (one minted before sessions carried one), so a handoff never restarts
  the clock."""
  raw_session_id = session_data.get("sid")
  raw_auth_time = session_data.get("auth_time")
  if raw_auth_time is None:
    if raw_session_id:
      # A session id never travels without its sign-in time.
      raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid session data"
      )
    return None, None
  try:
    auth_time = int(raw_auth_time)
  except TypeError, ValueError:
    raise HTTPException(
      status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid session data"
    )
  session_id = str(raw_session_id) if raw_session_id else None
  if session_max_age_reached(auth_time) or (
    session_id and is_session_revoked(session_id)
  ):
    raise HTTPException(
      status_code=status.HTTP_401_UNAUTHORIZED,
      detail="Session has been invalidated",
    )
  return session_id, auth_time


def _load_handoff(session_id: str, raw: str) -> dict:
  """The handoff session the platform stored under ``session_id``, or 401."""
  session_data = load_sso_session(session_id, raw)
  if session_data is None:
    SecurityAuditLogger.log_security_event(
      event_type=SecurityEventType.SUSPICIOUS_ACTIVITY,
      details={
        "action": "sso_session_unsealed",
        "session_id": session_id[:8] + "...",
      },
      risk_level="high",
    )
    raise HTTPException(
      status_code=status.HTTP_401_UNAUTHORIZED, detail="Session expired or invalid"
    )
  return session_data


def _assert_completing_app(request: Request, session_data: dict) -> None:
  """A handoff is redeemed only by the app it was minted for.

  Browsers send ``Origin`` on this cross-site POST; a caller without one is not
  a browser, and there is no browser session to protect.
  """
  origin = request.headers.get("origin")
  if not origin:
    return
  base_url = Config.get_app_urls().get(session_data.get("target_app") or "")
  expected = urlsplit(base_url or "")
  if origin.rstrip("/").lower() != f"{expected.scheme}://{expected.netloc}".lower():
    SecurityAuditLogger.log_security_event(
      event_type=SecurityEventType.AUTHORIZATION_DENIED,
      details={
        "action": "sso_completion_wrong_app",
        "target_app": session_data.get("target_app"),
        "origin": origin,
      },
      risk_level="medium",
    )
    raise HTTPException(
      status_code=status.HTTP_401_UNAUTHORIZED, detail="Session expired or invalid"
    )


@router.post(
  "/sso-complete",
  response_model=AuthResponse,
  summary="Complete SSO Authentication",
  description="Step 3 of 3. Exchanges the session ID for a full JWT token. Called by the target app after redirect.",
  operation_id="completeSSOAuth",
  responses={**COMMON_ERROR_RESPONSES},
)
async def sso_complete(
  request: Request,
  body: SSOCompleteRequest,
  response: Response,
  session: Session = Depends(get_async_db_session),
  _rate_limit: None = Depends(sso_rate_limit_dependency),
) -> AuthResponse:
  try:
    session_id = body.session_id

    try:
      redis_client = await get_async_redis_client()
      lock_manager = get_sso_lock_manager()

      if lock_manager:
        async with lock_manager.lock_sso_session(session_id, "session_completion"):
          session_data_str = await redis_client.get(f"sso_session:{session_id}")

          if not session_data_str:
            SecurityAuditLogger.log_security_event(
              event_type=SecurityEventType.AUTHORIZATION_DENIED,
              details={
                "action": "sso_session_not_found",
                "session_id": session_id[:8] + "...",
              },
              risk_level="medium",
            )
            raise HTTPException(
              status_code=status.HTTP_401_UNAUTHORIZED,
              detail="Session expired or invalid",
            )

          session_data = _load_handoff(session_id, session_data_str)
          user_id = session_data.get("user_id")
          token_id = session_data.get("token_id")

          if not user_id or not token_id:
            SecurityAuditLogger.log_security_event(
              event_type=SecurityEventType.SUSPICIOUS_ACTIVITY,
              details={
                "action": "sso_session_invalid_data",
                "session_id": session_id[:8] + "...",
                "session_data": session_data,
              },
              risk_level="high",
            )
            raise HTTPException(
              status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid session data"
            )

          _assert_completing_app(request, session_data)
          _assert_browser_binding(body, session_data)

          # Single use: delete the session and related tokens atomically.
          await redis_client.delete(f"sso_session:{session_id}")
          await redis_client.delete(f"sso_token:{token_id}")
          await redis_client.delete(f"sso_token_exchange:{token_id}")

          SecurityAuditLogger.log_security_event(
            event_type=SecurityEventType.AUTH_SUCCESS,
            details={
              "action": "sso_session_completed",
              "session_id": session_id[:8] + "...",
              "user_id": user_id,
              "target_app": session_data.get("target_app"),
            },
            risk_level="low",
          )
      else:
        # Fallback without locking
        logger.warning("SSO lock manager unavailable for session completion")
        session_data_str = await redis_client.get(f"sso_session:{session_id}")

        if not session_data_str:
          raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Session expired or invalid",
          )

        session_data = _load_handoff(session_id, session_data_str)
        user_id = session_data.get("user_id")
        token_id = session_data.get("token_id")

        if not user_id or not token_id:
          raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid session data"
          )

        _assert_completing_app(request, session_data)
        _assert_browser_binding(body, session_data)

        await redis_client.delete(f"sso_session:{session_id}")
        await redis_client.delete(f"sso_token:{token_id}")
        await redis_client.delete(f"sso_token_exchange:{token_id}")

    except redis.RedisError as e:
      logger.error(f"Redis error during SSO completion: {e!s}")
      raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Session validation failed",
      )
    except json.JSONDecodeError as e:
      logger.error(f"Invalid session data format: {e!s}")
      raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid session data"
      )

    user = User.get_by_id(user_id, session)
    if not user or not user.is_active:
      raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED, detail="User not found or inactive"
      )

    # Reject handoffs invalidated between exchange and completion (password
    # change, deactivation).
    try:
      handoff_session_version = int(session_data.get("session_version", 0) or 0)
      current_session_version = int(getattr(user, "session_version", 0) or 0)
    except TypeError, ValueError:
      # Fail closed: an unparseable version must not count as a match.
      raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid session data"
      )

    if handoff_session_version != current_session_version:
      SecurityAuditLogger.log_security_event(
        event_type=SecurityEventType.AUTHORIZATION_DENIED,
        details={
          "action": "sso_completion_session_invalidated",
          "session_id": session_id[:8] + "...",
          "user_id": user_id,
        },
        risk_level="medium",
      )
      raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Session has been invalidated",
      )

    # A handoff from an existing session continues it; one with no session
    # behind it (enterprise sign-in) starts a new one.
    handoff_session_id, handoff_auth_time = _handoff_session(session_data)

    device_fingerprint = extract_device_fingerprint(request)
    jwt_token = create_jwt_token(
      user.id,
      device_fingerprint,
      session=session,
      session_id=handoff_session_id,
      auth_time=handoff_auth_time,
    )

    # Bearer-token auth: the token goes in the response body; no auth cookie.

    expires_in = int(JWT_EXPIRY_HOURS * 3600)
    refresh_threshold = int(TOKEN_GRACE_PERIOD_MINUTES * 60)

    return AuthResponse(
      user={
        "id": user.id,
        "name": user.name,
        "email": user.email,
        "email_verified": user.email_verified,
      },
      message="SSO authentication completed successfully",
      token=jwt_token,  # Return JWT for Bearer authentication
      expires_in=expires_in,
      refresh_threshold=refresh_threshold,
    )

  except HTTPException:
    raise
  except Exception as e:
    logger.error(f"SSO completion error: {e!s}")
    raise HTTPException(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="SSO completion failed"
    )
