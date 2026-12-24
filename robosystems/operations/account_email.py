"""An account's sign-in address, after the account exists.

An address is an account's once its holder has confirmed it. A change asked
for from the account is held as pending in a single-use link sent to the new
address, and takes effect when that link is opened from the account's own
session; until then the account keeps the address it has. ``move_email`` is
the one place the stored address is assigned.

Only mutates the database; callers own validation, re-authentication, emails
and audit.
"""

from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from robosystems.config.constants import EMAIL_TOKEN_EXPIRY_HOURS
from robosystems.logger import logger
from robosystems.models.core import User, UserToken
from robosystems.models.core.user.user_token import EMAIL_CHANGE

# Links sent to an address stop working when the account leaves it.
_ADDRESS_BOUND_TOKEN_TYPES = ("email_verification", EMAIL_CHANGE, "password_reset")


class EmailChangeError(Exception):
  """Base class for email-change failures."""


class EmailChangeLinkInvalidError(EmailChangeError):
  """The link is unknown, used, expired, or was replaced by a newer request."""


class EmailHeldByAnotherAccountError(EmailChangeError):
  """Another account holds the address now; the link is spent."""


@dataclass(frozen=True)
class EmailMove:
  """A confirmed change: the account at its new address, and the one it left."""

  user: User
  previous_email: str


def request_email_change(
  session: Session,
  user: User,
  new_email: str,
  *,
  ip_address: str | None = None,
  user_agent: str | None = None,
  auto_commit: bool = True,
) -> str:
  """Hold ``new_email`` as the account's pending address.

  Returns the raw token for the link sent to that address. The stored address
  is not touched, so the pending address stays free for anyone to register. A
  newer request replaces an older one, whose link stops working.
  """
  return UserToken.create_token(
    user_id=str(user.id),
    token_type=EMAIL_CHANGE,
    hours=EMAIL_TOKEN_EXPIRY_HOURS,
    session=session,
    ip_address=ip_address,
    user_agent=user_agent,
    auto_commit=auto_commit,
    subject=new_email.lower(),
  )


def pending_change_account(session: Session, raw_token: str) -> str | None:
  """The account a live change link belongs to, without consuming the link."""
  return UserToken.validate_token(raw_token, EMAIL_CHANGE, session)


def confirm_email_change(session: Session, raw_token: str) -> EmailMove:
  """Redeem a change link and move its account to the address it names.

  One transaction carries the redeemed link and the move. The address is
  looked up again here, not trusted from the request: if another account holds
  it by now the account stays where it is and the link is spent.
  """
  new_email = UserToken.subject_of(raw_token)
  user_id = UserToken.verify_token(
    raw_token=raw_token,
    token_type=EMAIL_CHANGE,
    session=session,
    auto_commit=False,
  )
  if not user_id or not new_email:
    session.rollback()
    raise EmailChangeLinkInvalidError("Invalid or expired link")

  user = (
    session.query(User)
    .filter(User.id == user_id)
    .populate_existing()
    .with_for_update()
    .first()
  )
  if user is None:
    session.rollback()
    raise EmailChangeLinkInvalidError("Invalid or expired link")

  holder = User.get_by_email(new_email, session)
  if holder is not None and str(holder.id) != str(user.id):
    session.commit()
    raise EmailHeldByAnotherAccountError("Address is held by another account")

  try:
    previous_email = move_email(session, user, new_email, verified=True)
    session.commit()
  except IntegrityError:
    # The unique index decides a registration that landed after the lookup.
    session.rollback()
    UserToken.invalidate_user_tokens(user_id, EMAIL_CHANGE, session)
    raise EmailHeldByAnotherAccountError("Address is held by another account") from None

  session.refresh(user)
  clear_cached_profile(str(user.id))
  logger.info(f"Email change confirmed for user {user.id}")
  return EmailMove(user=user, previous_email=previous_email)


def move_email(
  session: Session,
  user: User,
  new_email: str,
  *,
  verified: bool | None = None,
) -> str:
  """Stage the account's move to ``new_email`` and return the address it left.

  The caller commits. ``verified`` is the new address's standing; None leaves
  the account's standing as it is, for a caller whose authority is not the
  holder's own confirmation (an identity provider's assertion, or a deployment
  that runs without email verification).
  """
  previous_email = str(user.email)
  user.email = new_email.lower()
  if verified is not None:
    user.email_verified = verified
  user.updated_at = datetime.now(UTC)
  for token_type in _ADDRESS_BOUND_TOKEN_TYPES:
    UserToken.invalidate_user_tokens(
      str(user.id), token_type, session, auto_commit=False
    )
  return previous_email


def mask_email(email: str | None) -> str:
  """``jane@example.com`` -> ``j***@example.com``: a notice to the address an
  account holds hints at the new one without disclosing it."""
  if not email or "@" not in email:
    return "a new address"
  local, _, domain = email.partition("@")
  shown = local[0] if local else ""
  return f"{shown}***@{domain}"


def clear_cached_profile(user_id: str) -> None:
  """Drop cached copies of the account's profile; they carry its address."""
  try:
    from robosystems.middleware.auth.cache import api_key_cache

    api_key_cache.invalidate_user_data(user_id)
  except Exception as e:
    logger.error(f"Cached profile not cleared after an address change: {e}")
