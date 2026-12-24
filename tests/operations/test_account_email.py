"""operations.account_email on the test database: a pending change, its
confirmation, and the one function that moves a stored address."""

from unittest.mock import patch

import pytest

from robosystems.models.core import User, UserToken
from robosystems.operations import account_email
from robosystems.operations.account_email import (
  EmailChangeLinkInvalidError,
  EmailHeldByAnotherAccountError,
)


@pytest.fixture(autouse=True)
def no_profile_cache():
  with patch.object(account_email, "clear_cached_profile") as cleared:
    yield cleared


@pytest.fixture
def account(test_db, test_user) -> User:
  test_user.email_verified = True
  test_db.commit()
  return test_user


def _stored(test_db, user_id: str) -> User:
  test_db.expire_all()
  return test_db.query(User).filter(User.id == user_id).one()


class TestRequest:
  def test_a_request_leaves_the_stored_address_alone(self, test_db, account):
    current = account.email

    token = account_email.request_email_change(
      test_db, account, "Requested@Example.com"
    )

    assert _stored(test_db, account.id).email == current
    assert User.get_by_email("requested@example.com", test_db) is None
    assert account_email.pending_change_account(test_db, token) == account.id
    assert UserToken.subject_of(token) == "requested@example.com"


class TestConfirm:
  def test_confirming_moves_the_address_and_verifies_it(
    self, test_db, test_user, no_profile_cache
  ):
    previous = test_user.email
    assert test_user.email_verified is False
    token = account_email.request_email_change(
      test_db, test_user, "requested@example.com"
    )

    move = account_email.confirm_email_change(test_db, token)

    assert move.previous_email == previous
    stored = _stored(test_db, test_user.id)
    assert stored.email == "requested@example.com"
    assert stored.email_verified is True
    no_profile_cache.assert_called_once_with(test_user.id)
    assert account_email.pending_change_account(test_db, token) is None

  def test_a_link_confirms_once(self, test_db, account):
    token = account_email.request_email_change(
      test_db, account, "requested@example.com"
    )
    account_email.confirm_email_change(test_db, token)

    with pytest.raises(EmailChangeLinkInvalidError):
      account_email.confirm_email_change(test_db, token)

  def test_an_unknown_link_is_refused(self, test_db, account):
    current = account.email

    with pytest.raises(EmailChangeLinkInvalidError):
      account_email.confirm_email_change(test_db, "unknown.bm9ib2R5QGV4YW1wbGUuY29t")

    assert _stored(test_db, account.id).email == current

  def test_an_address_another_account_holds_is_refused_and_the_link_spent(
    self, test_db, account, other_user
  ):
    current = account.email
    token = account_email.request_email_change(
      test_db, account, "requested@example.com"
    )
    other_user.email = "requested@example.com"
    test_db.commit()

    with pytest.raises(EmailHeldByAnotherAccountError):
      account_email.confirm_email_change(test_db, token)

    assert _stored(test_db, account.id).email == current
    assert account_email.pending_change_account(test_db, token) is None

  def test_the_unique_index_decides_when_the_lookup_missed(
    self, test_db, account, other_user
  ):
    """The same refusal when the other account lands between the lookup and
    the write."""
    current = account.email
    token = account_email.request_email_change(
      test_db, account, "requested@example.com"
    )
    other_user.email = "requested@example.com"
    test_db.commit()

    with (
      patch.object(User, "get_by_email", return_value=None),
      pytest.raises(EmailHeldByAnotherAccountError),
    ):
      account_email.confirm_email_change(test_db, token)

    assert _stored(test_db, account.id).email == current
    assert _stored(test_db, other_user.id).email == "requested@example.com"
    assert account_email.pending_change_account(test_db, token) is None


class TestMove:
  @pytest.mark.parametrize(
    ("was_verified", "verified", "expected"),
    [
      (True, None, True),
      (False, None, False),
      (False, True, True),
      (True, False, False),
    ],
  )
  def test_the_standing_is_what_the_caller_states(
    self, test_db, test_user, was_verified, verified, expected
  ):
    test_user.email_verified = was_verified
    test_db.commit()
    previous = test_user.email

    left = account_email.move_email(
      test_db, test_user, "Moved@Example.com", verified=verified
    )
    test_db.commit()

    assert left == previous
    stored = _stored(test_db, test_user.id)
    assert stored.email == "moved@example.com"
    assert stored.email_verified is expected

  def test_links_sent_to_the_address_it_left_stop_working(self, test_db, account):
    reset = UserToken.create_token(
      user_id=account.id, token_type="password_reset", hours=1, session=test_db
    )
    verification = UserToken.create_token(
      user_id=account.id, token_type="email_verification", hours=1, session=test_db
    )
    pending = account_email.request_email_change(
      test_db, account, "requested@example.com"
    )

    account_email.move_email(test_db, account, "moved@example.com")
    test_db.commit()

    assert UserToken.validate_token(reset, "password_reset", test_db) is None
    assert UserToken.validate_token(verification, "email_verification", test_db) is None
    assert account_email.pending_change_account(test_db, pending) is None


class TestSessionReset:
  def test_a_session_reset_ends_a_pending_change(self, test_db, account):
    token = account_email.request_email_change(
      test_db, account, "requested@example.com"
    )

    account.invalidate_sessions(test_db)

    assert account_email.pending_change_account(test_db, token) is None


def test_mask_shows_the_first_letter_and_the_domain():
  assert account_email.mask_email("jane@example.com") == "j***@example.com"
  assert account_email.mask_email(None) == "a new address"
  assert account_email.mask_email("not-an-address") == "a new address"
