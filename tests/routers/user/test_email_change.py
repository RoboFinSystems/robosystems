"""An account's email address changes when the new address is confirmed.

Real rows on the test database, real tokens, real sessions from the login
route. Only email delivery is stood in for, to read what was sent to whom.
"""

from unittest.mock import patch

import pytest

from robosystems.config import env
from robosystems.models.core import OrgUser, User, UserToken

PASSWORD = "T3stP@ssw0rd!"
OTHER_PASSWORD = "0th3rP@ssw0rd!"
NEW_PASSWORD = "N3w!Str0ng#Passw0rd"


def _address(label: str, user: User) -> str:
  return f"{label}+{user.id}@example.com"


def _stored(test_db, user_id: str) -> User:
  """The row as the database holds it now, whatever the session has loaded."""
  test_db.expire_all()
  return test_db.query(User).filter(User.id == user_id).one()


def _sign_in(client, email: str, password: str = PASSWORD):
  return client.post("/v1/auth/login", json={"email": email, "password": password})


def _session(client, user: User, password: str = PASSWORD) -> dict[str, str]:
  response = _sign_in(client, user.email, password)
  assert response.status_code == 200, response.text
  return {"Authorization": f"Bearer {response.json()['token']}"}


def _request_change(client, headers: dict[str, str], new_email: str):
  """PUT the change; returns the response and what was sent, by email type."""
  with patch("robosystems.routers.user.main.deliver_email") as deliver:
    response = client.put(
      "/v1/user",
      json={"email": new_email, "reauth_password": PASSWORD},
      headers=headers,
    )
  return response, {c.kwargs["email_type"]: c.kwargs for c in deliver.call_args_list}


def _confirm(client, token: str, headers: dict[str, str] | None):
  """Open the link; returns the response and what was sent, by email type."""
  with patch("robosystems.routers.auth.email_verification.deliver_email") as deliver:
    response = client.post(
      "/v1/auth/email/verify", json={"token": token}, headers=headers or {}
    )
  return response, {c.kwargs["email_type"]: c.kwargs for c in deliver.call_args_list}


def _register(client, email: str):
  with patch.object(env, "USER_REGISTRATION_ENABLED", True):
    return client.post(
      "/v1/auth/register",
      json={"name": "New Holder", "email": email, "password": NEW_PASSWORD},
    )


@pytest.fixture
def account(test_db, test_user) -> User:
  """An account at an address its holder has verified."""
  test_user.email_verified = True
  test_db.commit()
  return test_user


class TestARequestedAddressIsHeldUntilItIsConfirmed:
  def test_the_account_keeps_its_address_and_the_new_one_gets_the_link(
    self, client, test_db, account
  ):
    account_id, current = account.id, account.email
    requested = _address("requested", account)

    response, sent = _request_change(client, _session(client, account), requested)

    assert response.status_code == 200, response.text
    body = response.json()
    assert body["email"] == current
    assert body["email_verified"] is True
    assert body["pending_email"] == requested

    stored = _stored(test_db, account_id)
    assert stored.email == current
    assert stored.email_verified is True
    assert User.get_by_email(requested, test_db) is None

    assert sent["email_change_confirmation"]["to_email"] == requested
    assert sent["email_change_confirmation"]["token"]
    assert sent["email_change_requested"]["to_email"] == current
    assert requested not in sent["email_change_requested"]["new_email"]
    assert "email_verification" not in sent
    assert "email_changed" not in sent

    assert _sign_in(client, current).status_code == 200
    assert _sign_in(client, requested).status_code == 401

  def test_the_current_user_read_still_shows_the_current_address(
    self, client, test_db, account
  ):
    current = account.email
    headers = _session(client, account)
    _request_change(client, headers, _address("requested", account))

    body = client.get("/v1/user", headers=headers).json()

    assert body["email"] == current
    assert body["email_verified"] is True

  def test_a_pending_address_is_not_the_accounts_address_for_password_reset(
    self, client, test_db, account
  ):
    account_id = account.id
    requested = _address("requested", account)
    _request_change(client, _session(client, account), requested)

    with patch("robosystems.routers.auth.password_reset.deliver_email") as deliver:
      response = client.post("/v1/auth/password/forgot", json={"email": requested})

    assert response.status_code == 200
    assert deliver.call_count == 0
    assert (
      UserToken.get_active_tokens_for_user(account_id, test_db, "password_reset") == []
    )

  def test_without_verification_the_address_changes_at_once(
    self, client, test_db, account
  ):
    account_id, current = account.id, account.email
    requested = _address("requested", account)
    headers = _session(client, account)

    with patch.object(env, "EMAIL_VERIFICATION_ENABLED", False):
      response, sent = _request_change(client, headers, requested)

    assert response.status_code == 200, response.text
    assert response.json()["email"] == requested
    assert response.json()["pending_email"] is None
    assert _stored(test_db, account_id).email == requested
    assert sent["email_changed"]["to_email"] == current
    assert "email_change_confirmation" not in sent


class TestConfirmingTheLink:
  def _pending(self, client, account, label: str = "requested"):
    requested = _address(label, account)
    headers = _session(client, account)
    response, sent = _request_change(client, headers, requested)
    assert response.status_code == 200, response.text
    return requested, sent["email_change_confirmation"]["token"], headers

  def test_the_accounts_own_session_moves_the_address(self, client, test_db, account):
    account_id, previous = account.id, account.email
    requested, token, headers = self._pending(client, account)

    response, sent = _confirm(client, token, headers)

    assert response.status_code == 200, response.text
    assert response.json()["user"]["email"] == requested
    assert response.json()["user"]["email_verified"] is True
    stored = _stored(test_db, account_id)
    assert stored.email == requested
    assert stored.email_verified is True
    assert sent["email_changed"]["to_email"] == previous
    assert "welcome" not in sent

    assert _sign_in(client, requested).status_code == 200
    assert _sign_in(client, previous).status_code == 401

    again, _ = _confirm(client, token, headers)
    assert again.status_code == 400

  def test_no_session_does_not_move_it_and_the_link_survives(
    self, client, test_db, account
  ):
    account_id, previous = account.id, account.email
    _, token, headers = self._pending(client, account)

    response, sent = _confirm(client, token, None)

    assert response.status_code == 403
    assert sent == {}
    assert _stored(test_db, account_id).email == previous

    later, _ = _confirm(client, token, headers)
    assert later.status_code == 200

  def test_without_the_session_the_answer_says_which_account_to_sign_in_to(
    self, client, test_db, account, other_user
  ):
    other_session = _session(client, other_user, OTHER_PASSWORD)
    _, token, _ = self._pending(client, account)

    signed_out, _ = _confirm(client, token, None)
    elsewhere, _ = _confirm(client, token, other_session)

    for response in (signed_out, elsewhere):
      assert response.status_code == 403
      assert response.json()["detail"] == (
        "Sign in to the account that asked for this change, then open this link again."
      )

  def test_a_deactivation_ends_a_pending_change(self, client, test_db, account):
    account_id, previous = account.id, account.email
    _, token, _ = self._pending(client, account)

    _stored(test_db, account_id).deactivate(test_db)
    _stored(test_db, account_id).activate(test_db)

    signed_in = _sign_in(client, previous)
    assert signed_in.status_code == 200, signed_in.text
    headers = {"Authorization": f"Bearer {signed_in.json()['token']}"}
    response, _ = _confirm(client, token, headers)

    assert response.status_code == 400
    assert _stored(test_db, account_id).email == previous

  def test_another_accounts_session_does_not_move_it(
    self, client, test_db, account, other_user
  ):
    account_id, previous = account.id, account.email
    other_id, other_email = other_user.id, other_user.email
    requested, token, _ = self._pending(client, account)

    response, _ = _confirm(client, token, _session(client, other_user, OTHER_PASSWORD))

    assert response.status_code == 403
    assert _stored(test_db, account_id).email == previous
    assert _stored(test_db, other_id).email == other_email
    assert User.get_by_email(requested, test_db) is None

  def test_an_address_registered_in_the_meantime_is_not_taken(
    self, client, test_db, account
  ):
    account_id, previous = account.id, account.email
    requested, token, headers = self._pending(client, account)

    registered = _register(client, requested)
    assert registered.status_code == 201, registered.text
    holder_id = registered.json()["user"]["id"]

    response, sent = _confirm(client, token, headers)

    assert response.status_code == 409
    assert sent == {}
    stored = _stored(test_db, account_id)
    assert stored.email == previous
    assert stored.email_verified is True
    holder = User.get_by_email(requested, test_db)
    assert holder is not None
    assert holder.id == holder_id != account_id

    again, _ = _confirm(client, token, headers)
    assert again.status_code == 400

  def test_a_newer_request_replaces_the_older_one(self, client, test_db, account):
    account_id, previous = account.id, account.email
    _, first_token, headers = self._pending(client, account, "first")
    second, second_token, _ = self._pending(client, account, "second")

    stale, _ = _confirm(client, first_token, headers)
    assert stale.status_code == 400
    assert _stored(test_db, account_id).email == previous

    response, _ = _confirm(client, second_token, headers)
    assert response.status_code == 200, response.text
    assert _stored(test_db, account_id).email == second

  def test_a_password_reset_ends_a_pending_change(self, client, test_db, account):
    account_id, previous = account.id, account.email
    _, token, _ = self._pending(client, account)

    reset_token = UserToken.create_token(
      user_id=account_id, token_type="password_reset", hours=1, session=test_db
    )
    reset = client.post(
      "/v1/auth/password/reset",
      json={"token": reset_token, "new_password": NEW_PASSWORD},
    )
    assert reset.status_code == 200, reset.text

    signed_in = _sign_in(client, previous, NEW_PASSWORD)
    assert signed_in.status_code == 200, signed_in.text
    headers = {"Authorization": f"Bearer {signed_in.json()['token']}"}
    response, _ = _confirm(client, token, headers)

    assert response.status_code == 400
    assert _stored(test_db, account_id).email == previous

  def test_links_sent_to_the_address_it_left_stop_working(
    self, client, test_db, account
  ):
    account_id = account.id
    _, token, headers = self._pending(client, account)
    reset_token = UserToken.create_token(
      user_id=account_id, token_type="password_reset", hours=1, session=test_db
    )

    response, _ = _confirm(client, token, headers)
    assert response.status_code == 200, response.text

    assert UserToken.validate_token(reset_token, "password_reset", test_db) is None


class TestAPendingAddressStaysFree:
  def test_the_address_can_be_registered_and_the_account_is_unchanged(
    self, client, test_db, account, test_org
  ):
    account_id, current, org_id = account.id, account.email, test_org.id
    pending = _address("pending", account)

    response, _ = _request_change(client, _session(client, account), pending)
    assert response.status_code == 200, response.text

    registered = _register(client, pending)
    assert registered.status_code == 201, registered.text

    test_db.expire_all()
    holder = User.get_by_email(pending, test_db)
    assert holder is not None
    assert holder.id != account_id

    holder_orgs = [seat.org_id for seat in OrgUser.get_user_orgs(holder.id, test_db)]
    assert len(holder_orgs) == 1
    assert holder_orgs[0] != org_id
    assert [
      seat.user_id for seat in OrgUser.get_org_users(holder_orgs[0], test_db)
    ] == [holder.id]

    stored = _stored(test_db, account_id)
    assert stored.email == current
    assert stored.email_verified is True
    assert _sign_in(client, current).status_code == 200
