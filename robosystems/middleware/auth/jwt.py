"""JWT minting, verification, and revocation.

Several token kinds share one secret: session bearers (``type: "access"``,
revocable by ``jti``), single-use SSO handoff tokens (``sso: true``, no
``jti``) and MFA challenge tokens (``type: "mfa"``). `verify_jwt_claims`
accepts only session bearers.

A session is one sign-in and every token refreshed or handed off from it.
Its tokens share a ``sid`` and the sign-in's ``auth_time``, so the session
can be ended as a whole and cannot be renewed past its maximum age.
"""

import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import jwt
import redis
from fastapi import HTTPException, status

from ...config import env
from ...config.constants import (
  JWT_EXPIRY_HOURS,
  JWT_REVOCATION_GRACE_SECONDS,
  JWT_REVOCATION_KEY_PREFIX,
  SESSION_MAX_AGE_HOURS,
  SESSION_REVOCATION_KEY_PREFIX,
  TOKEN_GRACE_PERIOD_MINUTES,
)
from ...config.logging import get_logger
from ...config.valkey_registry import (
  ValkeyDatabase,
  create_async_redis_client,
  create_redis_client,
)
from ...security.device_fingerprinting import create_device_hash

logger = get_logger("robosystems.auth.jwt")


class JWTConfig:
  @staticmethod
  def get_jwt_secret() -> str:
    """Return the signing secret, raising 500 when it is unset."""
    secret = env.JWT_SECRET_KEY
    if not secret:
      raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="JWT secret key is not set",
      )
    return secret


def get_redis_client():
  """Synchronous Redis client for token revocation tracking."""
  return create_redis_client(ValkeyDatabase.AUTH)


async def get_async_redis_client():
  """Async Redis client for token revocation tracking."""
  return create_async_redis_client(ValkeyDatabase.AUTH)


def is_jwt_token_revoked(token: str) -> bool:
  """Whether a token's `jti` is in the revocation list.

  Fails closed: an unreadable token or an unreachable Redis counts as
  revoked. A ``session_refresh`` revocation has a short grace period for
  requests already in flight.
  """
  REFRESH_GRACE_PERIOD = timedelta(seconds=JWT_REVOCATION_GRACE_SECONDS)

  try:
    secret_key = JWTConfig.get_jwt_secret()
    payload = jwt.decode(
      token,
      secret_key,
      algorithms=["HS256"],
      options={
        "verify_exp": False,
        "verify_aud": False,
        "verify_iss": False,
      },
    )

    jti = payload.get("jti")
    session_id = payload.get("sid")
    if not jti and not session_id:
      return False

    try:
      redis_client = get_redis_client()

      if session_id and redis_client.hgetall(
        f"{SESSION_REVOCATION_KEY_PREFIX}{session_id}"
      ):
        return True
      if not jti:
        return False

      revocation_key = f"{JWT_REVOCATION_KEY_PREFIX}{jti}"

      revocation_data = redis_client.hgetall(revocation_key)

      if not revocation_data:
        return False

      reason = revocation_data.get("reason", "")
      if reason == "session_refresh":
        revoked_at_str = revocation_data.get("revoked_at", "")
        if revoked_at_str:
          revoked_at = datetime.fromisoformat(revoked_at_str)
          if datetime.now(UTC) - revoked_at < REFRESH_GRACE_PERIOD:
            logger.debug(
              f"Token {jti[:8]}... in refresh grace period, allowing request"
            )
            return False

      return True

    except redis.ConnectionError as conn_err:
      logger.error(f"Redis connection error during token revocation check: {conn_err}")
      return True

  except jwt.InvalidTokenError as jwt_err:
    logger.warning(f"Invalid JWT token during revocation check: {jwt_err}")
    return True
  except Exception as e:
    logger.error(f"Unexpected error checking token revocation: {e}")
    return True


def _get_user_session_version(user_id: str, session: Any = None) -> int | None:
  """Look up a user's current session_version.

  Uses ``session`` without closing it, else a short-lived one. None means
  the user does not exist.
  """
  from ...models.core import User

  if session is not None:
    user = session.query(User).filter(User.id == user_id).first()
    if not user:
      return None
    return int(user.session_version or 0)

  from ...database import SessionFactory

  sess = SessionFactory()
  try:
    user = sess.query(User).filter(User.id == user_id).first()
    if not user:
      return None
    return int(user.session_version or 0)
  finally:
    sess.close()


def is_session_access_token(payload: dict[str, Any]) -> bool:
  """Whether this JWT is a session bearer, not a purpose-scoped token.

  Shared with the ``/refresh`` grace path so a purpose-scoped token can't
  mint a session.
  """
  if payload.get("sso"):
    return False
  return payload.get("type") == "access"


@dataclass(frozen=True)
class SessionContext:
  """The sign-in a session token descends from."""

  session_id: str | None  # None on a token minted before sessions carried one
  auth_time: int  # epoch seconds of the sign-in
  jti: str | None
  user_id: str | None


def _epoch_seconds(value: Any) -> int | None:
  try:
    return int(value)
  except TypeError, ValueError:
    return None


def read_session_context(token: str) -> SessionContext | None:
  """The session a token belongs to, or None when it is not one of ours.

  Signature, issuer and audience are verified; expiry is not, because logout
  and the refresh grace path read tokens that have just expired. A token
  minted before sessions carried ``auth_time`` counts from its own ``iat``.
  """
  try:
    payload = jwt.decode(
      token,
      JWTConfig.get_jwt_secret(),
      algorithms=["HS256"],
      issuer=env.JWT_ISSUER,
      audience=env.JWT_AUDIENCE,
      options={"verify_exp": False},
    )
  except jwt.InvalidTokenError:
    return None
  auth_time = _epoch_seconds(payload.get("auth_time"))
  if auth_time is None:
    auth_time = _epoch_seconds(payload.get("iat"))
  if auth_time is None:
    return None
  session_id = payload.get("sid")
  return SessionContext(
    session_id=session_id if isinstance(session_id, str) and session_id else None,
    auth_time=auth_time,
    jti=payload.get("jti"),
    user_id=payload.get("user_id"),
  )


def session_max_age_reached(auth_time: int) -> bool:
  """Whether a sign-in at ``auth_time`` is too old to renew."""
  return time.time() - auth_time > SESSION_MAX_AGE_HOURS * 3600


def revoke_session(
  session_id: str,
  auth_time: int,
  reason: str = "user_logout",
  user_id: str | None = None,
) -> bool:
  """End a session: every token carrying ``session_id`` reads as revoked.

  The entry lives until the last token the session could still hold is past
  its own refresh window.
  """
  try:
    last_usable = (
      auth_time
      + SESSION_MAX_AGE_HOURS * 3600
      + JWT_EXPIRY_HOURS * 3600
      + TOKEN_GRACE_PERIOD_MINUTES * 60
    )
    ttl_seconds = int(last_usable - time.time()) + 60
    if ttl_seconds <= 60:
      return True

    redis_client = get_redis_client()
    key = f"{SESSION_REVOCATION_KEY_PREFIX}{session_id}"
    pipe = redis_client.pipeline()
    pipe.hset(
      key,
      mapping={
        "revoked_at": datetime.now(UTC).isoformat(),
        "reason": reason,
        "user_id": user_id or "",
      },
    )
    pipe.expire(key, ttl_seconds)
    pipe.execute()
    logger.info(f"Session revoked for user {user_id}: {reason}")
    return True
  except Exception as e:
    logger.error(f"Failed to revoke session: {e}")
    return False


def is_session_revoked(session_id: str) -> bool:
  """Whether a session has been ended. Fails closed."""
  try:
    return bool(
      get_redis_client().hgetall(f"{SESSION_REVOCATION_KEY_PREFIX}{session_id}")
    )
  except Exception as e:
    logger.error(f"Unexpected error checking session revocation: {e}")
    return True


def refresh_replay_of(token: str) -> SessionContext | None:
  """The session of a token that an earlier refresh already retired, when it
  is presented again after the in-flight grace; None for any other token.

  A token is retired once, by the refresh that replaced it. Seeing it again
  later means two parties hold the session. Never raises: this is a record,
  not a gate.
  """
  try:
    context = read_session_context(token)
    if context is None or not context.jti:
      return None
    revocation = get_redis_client().hgetall(f"{JWT_REVOCATION_KEY_PREFIX}{context.jti}")
    if not revocation or revocation.get("reason") != "session_refresh":
      return None
    revoked_at = datetime.fromisoformat(revocation.get("revoked_at", ""))
    if datetime.now(UTC) - revoked_at < timedelta(seconds=JWT_REVOCATION_GRACE_SECONDS):
      return None
    return context
  except Exception:
    return None


def verify_jwt_claims(
  token: str, device_fingerprint: dict[str, Any] | None = None
) -> tuple[str, int] | None:
  """Verify a JWT token's claims and return (user_id, session_version) if valid.

  Validates signature, expiry, issuer, audience, revocation, token type and
  the optional device binding. Does NOT compare session_version against the
  User row; the caller must before treating the token as authenticated.
  """
  try:
    if is_jwt_token_revoked(token):
      logger.info("JWT token verification failed: token is revoked")
      return None

    secret_key = JWTConfig.get_jwt_secret()
    payload = jwt.decode(
      token,
      secret_key,
      algorithms=["HS256"],
      issuer=env.JWT_ISSUER,
      audience=env.JWT_AUDIENCE,
    )

    # Purpose-scoped tokens (SSO handoff, MFA) never authenticate as bearers.
    if not is_session_access_token(payload):
      logger.info("JWT token verification failed: non-access token presented as bearer")
      # Its own event, distinct from the caller's generic AUTH_TOKEN_INVALID.
      from ...security import SecurityAuditLogger, SecurityEventType

      SecurityAuditLogger.log_security_event(
        event_type=SecurityEventType.SUSPICIOUS_ACTIVITY,
        user_id=payload.get("user_id"),
        details={
          "reason": "non_access_token_as_bearer",
          "token_type": "sso" if payload.get("sso") else payload.get("type"),
        },
        risk_level="high",
      )
      return None

    if device_fingerprint and payload.get("device_hash"):
      from ...security.device_fingerprinting import create_device_hash

      current_device_hash = create_device_hash(device_fingerprint)
      stored_device_hash = payload.get("device_hash")

      if current_device_hash != stored_device_hash:
        logger.warning(
          f"JWT token verification failed: device fingerprint mismatch for user {payload.get('user_id')}"
        )
        return None

    user_id = payload.get("user_id")
    if not user_id or not payload.get("jti"):
      return None

    try:
      token_session_version = int(payload.get("session_version", 0))
    except TypeError, ValueError:
      logger.info("JWT token verification failed: invalid session_version claim")
      return None

    return user_id, token_session_version

  except jwt.ExpiredSignatureError:
    logger.info("JWT token verification failed: token expired")
    return None
  except (jwt.InvalidTokenError, jwt.InvalidIssuerError, jwt.InvalidAudienceError) as e:
    logger.info(f"JWT token verification failed: {type(e).__name__}")
    return None
  except Exception as e:
    logger.error(f"Unexpected error verifying JWT token: {e}")
    return None


def create_jwt_token(
  user_id: str,
  device_fingerprint: dict[str, Any] | None = None,
  session: Any = None,
  *,
  session_id: str | None = None,
  auth_time: int | None = None,
) -> str:
  """Mint a session bearer token, optionally bound to a device fingerprint.

  A sign-in passes neither ``session_id`` nor ``auth_time`` and starts a new
  session. A refresh or a cross-app handoff passes both from the token it
  continues, so the session keeps its identity and its age.

  The token carries the user's current ``session_version``; bumping that
  column invalidates every token issued before it. When ``session`` is
  passed the caller owns its lifecycle, otherwise a short-lived one is
  opened to read the version.
  """
  secret_key = JWTConfig.get_jwt_secret()

  jti = str(uuid.uuid4())

  payload = {
    "user_id": user_id,
    "jti": jti,
    "sid": session_id or str(uuid.uuid4()),
    "auth_time": auth_time if auth_time is not None else int(time.time()),
    "type": "access",
    "session_version": _get_user_session_version(user_id, session=session) or 0,
    "exp": datetime.now(UTC) + timedelta(hours=JWT_EXPIRY_HOURS),
    "iat": datetime.now(UTC),
    "iss": env.JWT_ISSUER,
    "aud": env.JWT_AUDIENCE,
  }

  if device_fingerprint:
    payload["device_hash"] = create_device_hash(device_fingerprint)
  return jwt.encode(payload, secret_key, algorithm="HS256")


def create_sso_token(
  user_id: str,
  session: Any = None,
  *,
  session_id: str | None = None,
  auth_time: int | None = None,
) -> tuple[str, str]:
  """Mint a short-lived SSO handoff token for cross-app authentication.

  Returns `(token, token_id)`; `token_id` is what /sso-exchange tracks to
  enforce single use. These tokens have no `jti`, which is why
  `verify_jwt_claims` refuses them as session bearers. ``session_id`` and
  ``auth_time`` carry the originating session across the handoff.
  """
  secret_key = JWTConfig.get_jwt_secret()

  token_id = str(uuid.uuid4())

  payload: dict[str, Any] = {
    "user_id": user_id,
    "sso": True,
    "token_id": token_id,
    "session_version": _get_user_session_version(user_id, session=session) or 0,
    "exp": datetime.now(UTC) + timedelta(seconds=300),
    "iat": datetime.now(UTC),
    "iss": env.JWT_ISSUER,
    "aud": env.JWT_AUDIENCE,
  }
  if session_id:
    payload["sid"] = session_id
  if auth_time is not None:
    payload["auth_time"] = auth_time
  token = jwt.encode(payload, secret_key, algorithm="HS256")
  return token, token_id


MFA_TOKEN_EXPIRY_SECONDS = 300


def create_mfa_token(
  user_id: str, purpose: str, session: Any = None
) -> tuple[str, str]:
  """Mint a short-lived MFA challenge token; returns ``(token, jti)``.

  ``purpose="login"`` authorizes the second-factor handshake, ``"enroll"``
  the forced first enrollment; the two are mutually exclusive. Carries
  ``session_version`` so redemption can re-check the live user row.
  """
  if purpose not in ("login", "enroll"):
    raise ValueError(f"Invalid MFA token purpose: {purpose}")
  secret_key = JWTConfig.get_jwt_secret()

  jti = str(uuid.uuid4())

  payload = {
    "user_id": user_id,
    "jti": jti,
    "type": "mfa",
    "purpose": purpose,
    "session_version": _get_user_session_version(user_id, session=session) or 0,
    "exp": datetime.now(UTC) + timedelta(seconds=MFA_TOKEN_EXPIRY_SECONDS),
    "iat": datetime.now(UTC),
    "iss": env.JWT_ISSUER,
    "aud": env.JWT_AUDIENCE,
  }
  return jwt.encode(payload, secret_key, algorithm="HS256"), jti


def decode_mfa_token(token: str, expected_purpose: str) -> dict[str, Any] | None:
  """Decode and validate an MFA challenge token; None on any mismatch.

  Decoded directly, since ``verify_jwt_claims`` refuses these by design.
  """
  try:
    payload = jwt.decode(
      token,
      JWTConfig.get_jwt_secret(),
      algorithms=["HS256"],
      issuer=env.JWT_ISSUER,
      audience=env.JWT_AUDIENCE,
    )
  except jwt.InvalidTokenError:
    return None
  if payload.get("type") != "mfa" or payload.get("purpose") != expected_purpose:
    return None
  if not payload.get("user_id") or not payload.get("jti"):
    return None
  return payload


def revoke_jwt_token(token: str, reason: str = "user_logout") -> bool:
  """Add a token's `jti` to the revocation list for as long as it is usable.

  A token stays refreshable for `TOKEN_GRACE_PERIOD_MINUTES` past `exp`, so
  the entry outlives `exp` by that window, and a token already past `exp`
  but still inside it is revoked too.

  `reason` is stored alongside; ``session_refresh`` triggers the grace
  period in `is_jwt_token_revoked`.
  """
  try:
    secret_key = JWTConfig.get_jwt_secret()
    payload = jwt.decode(
      token,
      secret_key,
      algorithms=["HS256"],
      options={
        "verify_exp": False,
        "verify_aud": False,
        "verify_iss": False,
      },
    )

    jti = payload.get("jti")
    exp = payload.get("exp")
    user_id = payload.get("user_id")

    if not jti or not exp:
      logger.warning("Cannot revoke token: missing jti or exp claim")
      return False

    usable_until = datetime.fromtimestamp(exp, tz=UTC) + timedelta(
      minutes=TOKEN_GRACE_PERIOD_MINUTES
    )
    ttl_seconds = int((usable_until - datetime.now(UTC)).total_seconds()) + 60

    if ttl_seconds <= 60:
      logger.info("Token is past its refresh window, no need to revoke")
      return True

    redis_client = get_redis_client()
    revocation_key = f"{JWT_REVOCATION_KEY_PREFIX}{jti}"
    revocation_data = {
      "revoked_at": datetime.now(UTC).isoformat(),
      "reason": reason,
      "user_id": user_id,
    }

    pipe = redis_client.pipeline()
    pipe.hset(revocation_key, mapping=revocation_data)
    pipe.expire(revocation_key, ttl_seconds)
    pipe.execute()

    logger.info(f"Token revoked for user {user_id}: {reason}")
    return True

  except Exception as e:
    logger.error(f"Failed to revoke token: {e}")
    return False
