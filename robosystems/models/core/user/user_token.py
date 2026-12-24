"""User token model for email verification, email change and password reset."""

import base64
import hashlib
import secrets
from datetime import UTC, datetime, timedelta

from sqlalchemy import DateTime, Index, String, Text, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Mapped, Session, mapped_column

from robosystems.database import Model
from robosystems.logger import logger

EMAIL_CHANGE = "email_change"

_SUBJECT_SEPARATOR = "."


class UserToken(Model):
  """Single-use token for email verification, email change and password reset.

  Only the SHA-256 hash is stored; the raw token exists once, in the return
  value of ``create_token``. An email-change token also names the address it
  was issued for, as part of the raw token: the stored hash covers it, so the
  address a live token names is the address it was issued for.
  """

  __tablename__ = "user_tokens"

  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: f"tok_{secrets.token_urlsafe(16)}"
  )
  user_id: Mapped[str] = mapped_column(String, nullable=False, index=True)
  token_hash: Mapped[str] = mapped_column(
    String, nullable=False, unique=True, index=True
  )
  token_type: Mapped[str] = mapped_column(
    String(50), nullable=False
  )  # email_verification, email_change, password_reset
  expires_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
  used_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
  created_at: Mapped[datetime] = mapped_column(
    DateTime, default=lambda: datetime.now(UTC), nullable=False
  )
  ip_address: Mapped[str | None] = mapped_column(String(45), nullable=True)
  user_agent: Mapped[str | None] = mapped_column(Text, nullable=True)

  __table_args__ = (
    Index("idx_user_tokens", "user_id", "token_type"),
    Index("idx_expires", "expires_at"),
    Index("idx_expired_unused", "expires_at", "used_at"),
  )

  def __repr__(self) -> str:
    return f"<UserToken {self.id} {self.token_type} for user {self.user_id}>"

  @classmethod
  def create_token(
    cls,
    user_id: str,
    token_type: str,
    hours: int,
    session: Session,
    ip_address: str | None = None,
    user_agent: str | None = None,
    auto_commit: bool = True,
    subject: str | None = None,
  ) -> str:
    """Issue a token, returning the raw string to send to the user.

    Any unused token of the same type for this user is invalidated first, so
    a user only ever holds one live token of each type. ``subject`` is the
    address an email-change token is issued for; no other type takes one.
    """
    valid_types = ["email_verification", EMAIL_CHANGE, "password_reset"]
    if token_type not in valid_types:
      raise ValueError(f"Invalid token type. Must be one of: {valid_types}")
    if (token_type == EMAIL_CHANGE) != bool(subject):
      raise ValueError("Only an email_change token names an address, and it must")

    raw_token = secrets.token_urlsafe(32)
    if subject:
      encoded = base64.urlsafe_b64encode(subject.encode()).decode().rstrip("=")
      raw_token = f"{raw_token}{_SUBJECT_SEPARATOR}{encoded}"
    token_hash = hashlib.sha256(raw_token.encode()).hexdigest()

    cls.invalidate_user_tokens(user_id, token_type, session, auto_commit=auto_commit)

    token = cls(
      user_id=user_id,
      token_hash=token_hash,
      token_type=token_type,
      expires_at=datetime.now(UTC) + timedelta(hours=hours),
      ip_address=ip_address,
      user_agent=user_agent,
    )

    session.add(token)
    if auto_commit:
      try:
        session.commit()
        logger.info(f"Created {token_type} token for user {user_id}")
      except SQLAlchemyError as e:
        session.rollback()
        logger.error(f"Failed to create token: {e}")
        raise

    return raw_token

  @staticmethod
  def subject_of(raw_token: str) -> str | None:
    """The address a raw email-change token names, or None.

    Read from the token itself, so it means something only for a token that
    ``validate_token`` or ``verify_token`` has just accepted.
    """
    _, separator, encoded = raw_token.partition(_SUBJECT_SEPARATOR)
    if not separator or not encoded:
      return None
    try:
      padded = encoded + "=" * (-len(encoded) % 4)
      return base64.urlsafe_b64decode(padded.encode()).decode() or None
    except ValueError:
      return None

  @classmethod
  def verify_token(
    cls,
    raw_token: str,
    token_type: str,
    session: Session,
    auto_commit: bool = True,
  ) -> str | None:
    """Verify a token and consume it, returning its user_id or None.

    One conditional UPDATE marks the row used, so of two concurrent calls with
    the same token only one succeeds. With ``auto_commit=False`` the caller's
    commit makes the redemption final and its rollback returns the token.
    """
    token_hash = hashlib.sha256(raw_token.encode()).hexdigest()
    now = datetime.now(UTC)

    try:
      user_id = session.execute(
        update(cls)
        .where(
          cls.token_hash == token_hash,
          cls.token_type == token_type,
          cls.used_at.is_(None),
          cls.expires_at > now,
        )
        .values(used_at=now)
        .returning(cls.user_id)
        .execution_options(synchronize_session=False)
      ).scalar_one_or_none()

      if user_id is None:
        if auto_commit:
          session.rollback()
        logger.warning(f"Invalid or expired {token_type} token attempted")
        return None

      if auto_commit:
        session.commit()
      logger.info(f"Successfully verified {token_type} token for user {user_id}")
    except SQLAlchemyError as e:
      session.rollback()
      logger.error(f"Failed to mark token as used: {e}")
      raise

    return user_id

  @classmethod
  def validate_token(
    cls, raw_token: str, token_type: str, session: Session
  ) -> str | None:
    """Check a token without consuming it, returning its user_id or None."""
    token_hash = hashlib.sha256(raw_token.encode()).hexdigest()

    token = (
      session.query(cls)
      .filter(
        cls.token_hash == token_hash,
        cls.token_type == token_type,
        cls.used_at.is_(None),
        cls.expires_at > datetime.now(UTC),
      )
      .first()
    )

    if not token:
      return None

    return token.user_id

  @classmethod
  def invalidate_user_tokens(
    cls, user_id: str, token_type: str, session: Session, auto_commit: bool = True
  ) -> int:
    """Mark every unused token of this type used; returns how many."""
    try:
      count = (
        session.query(cls)
        .filter(
          cls.user_id == user_id,
          cls.token_type == token_type,
          cls.used_at.is_(None),
        )
        .update({"used_at": datetime.now(UTC)})
      )
      if auto_commit:
        session.commit()
      if count > 0:
        logger.info(f"Invalidated {count} {token_type} tokens for user {user_id}")
      return count
    except SQLAlchemyError as e:
      session.rollback()
      logger.error(f"Failed to invalidate tokens: {e}")
      raise

  @classmethod
  def cleanup_expired_tokens(cls, session: Session) -> int:
    """Delete spent tokens; returns how many.

    Two cases qualify: expired and never used, or used more than 30 days ago.
    """
    try:
      cutoff_date = datetime.now(UTC) - timedelta(days=30)

      count = (
        session.query(cls)
        .filter(
          ((cls.expires_at < datetime.now(UTC)) & cls.used_at.is_(None))
          | (cls.used_at < cutoff_date)
        )
        .delete()
      )
      session.commit()
      if count > 0:
        logger.info(f"Cleaned up {count} expired tokens")
      return count
    except SQLAlchemyError as e:
      session.rollback()
      logger.error(f"Failed to cleanup expired tokens: {e}")
      raise

  @classmethod
  def get_active_tokens_for_user(
    cls, user_id: str, session: Session, token_type: str | None = None
  ) -> list:
    """Unused, unexpired tokens for a user, optionally filtered by type."""
    query = session.query(cls).filter(
      cls.user_id == user_id,
      cls.used_at.is_(None),
      cls.expires_at > datetime.now(UTC),
    )

    if token_type:
      query = query.filter(cls.token_type == token_type)

    return query.all()
