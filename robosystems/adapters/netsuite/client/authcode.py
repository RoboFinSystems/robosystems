"""NetSuite OAuth 2.0 authorization code grant, as a public client with PKCE.

A user signs in to NetSuite, picks a role and consents; the connection then
holds that user's grant. Oracle documents the flow at
https://docs.oracle.com/en/cloud/saas/netsuite/ns-online-help/section_158074210415.html

What shapes this module:

- PKCE (S256) on every authorization. Oracle requires it for integrations
  created from 2027.1.
- A public client sends no secret: ``client_id`` goes in the form body and
  no ``Authorization`` header is sent to the token or revoke endpoints.
- A public client's refresh token rotates and is single use. Two processes
  that refresh with the same token leave one of them with ``invalid_grant``,
  so the refresh runs through a ``TokenStore`` that serialises it per
  connection and saves the new token before anyone uses it.
- The access token lives 60 minutes; the refresh token lives as long as the
  integration record says (1 to 720 hours, 48 by default). After that, or
  after the record's maximum rotation time, only a new sign-in helps.
"""

from __future__ import annotations

import base64
import hashlib
import secrets
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from typing import Any, Protocol
from urllib.parse import urlencode

import httpx

from robosystems.adapters.netsuite.client.auth import (
  _TRANSIENT_STATUSES,
  M2M_SCOPES,
  NetSuiteAuthError,
  _json_or_empty,
  _positive_int,
  account_host,
  account_realm,
)
from robosystems.logger import logger

DEFAULT_SCOPES = ("rest_webservices",)
ACCESS_TOKEN_LIFETIME_SECONDS = 3600
# Refresh this long before the access token expires.
REFRESH_LEEWAY_SECONDS = 120
# NetSuite takes a state of 22 to 1024 characters.
_STATE_MIN, _STATE_MAX = 22, 1024
# Refusals only a new sign-in fixes: an expired, used or revoked refresh
# token, or an integration record that no longer allows the grant.
REAUTH_ERRORS = frozenset(
  {"invalid_grant", "invalid_client", "unauthorized_client", "invalid_scope"}
)


# NetSuite's shared login, for a user whose account isn't known yet: they
# sign in, pick an account and role, and the callback names the account.
SHARED_AUTHORIZE_ENDPOINT = "https://system.netsuite.com/app/login/oauth2/authorize.nl"


def authorize_endpoint(account_id: str | None) -> str:
  if not account_id:
    return SHARED_AUTHORIZE_ENDPOINT
  host = account_host(account_id)
  return f"https://{host}.app.netsuite.com/app/login/oauth2/authorize.nl"


def token_endpoint(account_id: str) -> str:
  host = account_host(account_id)
  return f"https://{host}.suitetalk.api.netsuite.com/services/rest/auth/oauth2/v1/token"


def revoke_endpoint(account_id: str) -> str:
  host = account_host(account_id)
  return (
    f"https://{host}.suitetalk.api.netsuite.com/services/rest/auth/oauth2/v1/revoke"
  )


def pkce_pair() -> tuple[str, str]:
  """A PKCE verifier and its S256 challenge (RFC 7636). The verifier stays
  on the server; only the challenge goes to the browser."""
  verifier = secrets.token_urlsafe(64)
  return verifier, pkce_challenge(verifier)


def pkce_challenge(verifier: str) -> str:
  """The S256 challenge for a verifier. Public: it travels in the authorize
  URL."""
  digest = hashlib.sha256(verifier.encode("ascii")).digest()
  return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


def authorize_url(
  account_id: str | None,
  *,
  client_id: str,
  redirect_uri: str,
  state: str,
  code_challenge: str,
  scopes: Sequence[str] = DEFAULT_SCOPES,
) -> str:
  """Where the user signs in. The account-specific host, so the user lands
  on the account the connection was created for; NetSuite's shared login
  when the connection names no account yet."""
  if not client_id:
    raise ValueError("A NetSuite authorization needs the integration's client id")
  if not _STATE_MIN <= len(state) <= _STATE_MAX:
    raise ValueError("NetSuite takes a state of 22 to 1024 characters")
  unknown = set(scopes) - M2M_SCOPES
  if not scopes or unknown:
    raise ValueError(f"Unknown NetSuite scopes: {sorted(unknown) or 'none given'}")
  params = {
    "response_type": "code",
    "client_id": client_id,
    "redirect_uri": redirect_uri,
    "scope": " ".join(scopes),
    "state": state,
    "code_challenge": code_challenge,
    "code_challenge_method": "S256",
  }
  return f"{authorize_endpoint(account_id)}?{urlencode(params)}"


@dataclass(frozen=True)
class AuthCodeGrant:
  """One user's grant on one account. ``expires_at`` is the access token's
  expiry in epoch seconds."""

  client_id: str
  access_token: str
  refresh_token: str
  expires_at: float
  scope: str = ""

  def __repr__(self) -> str:
    return f"AuthCodeGrant(client_id={self.client_id!r}, expires_at={self.expires_at})"

  def expiring(self, now: float, leeway: float = REFRESH_LEEWAY_SECONDS) -> bool:
    return not self.access_token or now + leeway >= self.expires_at


def exchange_code(
  account_id: str,
  *,
  client_id: str,
  code: str,
  redirect_uri: str,
  code_verifier: str,
  http: httpx.Client | None = None,
  clock: Callable[[], float] = time.time,
) -> AuthCodeGrant:
  """Trade the code the redirect brought back for the user's grant.
  ``redirect_uri`` must be the one sent to the authorize endpoint."""
  body = _post_token(
    account_id,
    {
      "grant_type": "authorization_code",
      "code": code,
      "redirect_uri": redirect_uri,
      "code_verifier": code_verifier,
      "client_id": client_id,
    },
    http=http,
    action="authorization code",
  )
  refresh_token = str(body.get("refresh_token") or "")
  if not refresh_token:
    raise NetSuiteAuthError(
      f"NetSuite issued no refresh token for {account_realm(account_id)}",
      recoverable=False,
      code="no_refresh_token",
    )
  return AuthCodeGrant(
    client_id=client_id,
    access_token=str(body["access_token"]),
    refresh_token=refresh_token,
    expires_at=clock() + _lifetime(body),
    scope=str(body.get("scope") or ""),
  )


def refresh_grant(
  account_id: str,
  grant: AuthCodeGrant,
  *,
  http: httpx.Client | None = None,
  clock: Callable[[], float] = time.time,
) -> AuthCodeGrant:
  """Spend the grant's refresh token for a new access token and, for a
  public client, a new refresh token. The old refresh token is dead once
  this returns: save the result before using it."""
  if not grant.refresh_token:
    raise NetSuiteAuthError(
      f"The NetSuite connection for {account_realm(account_id)} holds no "
      "refresh token; reconnect it",
      recoverable=False,
      code="no_refresh_token",
    )
  body = _post_token(
    account_id,
    {
      "grant_type": "refresh_token",
      "refresh_token": grant.refresh_token,
      "client_id": grant.client_id,
    },
    http=http,
    action="refresh token",
  )
  return replace(
    grant,
    access_token=str(body["access_token"]),
    # A confidential client's refresh token does not rotate.
    refresh_token=str(body.get("refresh_token") or grant.refresh_token),
    expires_at=clock() + _lifetime(body),
    scope=str(body.get("scope") or grant.scope),
  )


def revoke_grant(
  account_id: str, grant: AuthCodeGrant, *, http: httpx.Client | None = None
) -> bool:
  """Revoke the refresh token and the access tokens issued from it.
  Best effort: False when NetSuite could not be asked or refused."""
  client = http or httpx.Client(timeout=httpx.Timeout(30.0, connect=10.0))
  try:
    response = client.post(
      revoke_endpoint(account_id),
      data={"token": grant.refresh_token, "client_id": grant.client_id},
      headers={"Accept": "application/json"},
    )
  except httpx.TransportError as exc:
    logger.warning(f"Could not reach NetSuite to revoke a grant: {exc}")
    return False
  finally:
    if http is None:
      client.close()
  if response.status_code != 200:
    logger.warning(
      f"NetSuite answered HTTP {response.status_code} to a grant revocation "
      f"for account {account_realm(account_id)}"
    )
    return False
  return True


class TokenStore(Protocol):
  """Where a connection's grant lives between runs."""

  def load(self) -> AuthCodeGrant: ...

  def rotate(
    self,
    stale_access_token: str | None,
    refresh: Callable[[AuthCodeGrant], AuthCodeGrant],
  ) -> AuthCodeGrant:
    """The grant to use instead of ``stale_access_token``.

    Implementations hold the connection's lock while they decide: if another
    process already replaced the stale token with one that is not expiring,
    that grant is returned as is; otherwise ``refresh`` runs and its result
    is saved before the lock is released. A refusal that only a new sign-in
    fixes marks the connection for reauthorization before it is raised.
    """
    ...


class MemoryTokenStore:
  """A grant held in memory: tests, and the callback's first request."""

  def __init__(
    self, grant: AuthCodeGrant, *, clock: Callable[[], float] = time.time
  ) -> None:
    self.grant = grant
    self.needs_reauth = False
    self._clock = clock

  def load(self) -> AuthCodeGrant:
    return self.grant

  def rotate(
    self,
    stale_access_token: str | None,
    refresh: Callable[[AuthCodeGrant], AuthCodeGrant],
  ) -> AuthCodeGrant:
    current = self.grant
    if current.access_token != stale_access_token and not current.expiring(
      self._clock()
    ):
      return current
    try:
      self.grant = refresh(current)
    except NetSuiteAuthError as exc:
      if not exc.recoverable:
        self.needs_reauth = True
      raise
    return self.grant


class AuthCodeCredentials:
  """A user's grant as a ``CredentialSource``: a bearer token, refreshed
  shortly before it expires and when NetSuite answers 401."""

  def __init__(
    self,
    account_id: str,
    *,
    store: TokenStore,
    http: httpx.Client | None = None,
    clock: Callable[[], float] = time.time,
    leeway_seconds: float = REFRESH_LEEWAY_SECONDS,
  ) -> None:
    self.account_id = account_realm(account_id)
    self._store = store
    self._http = http
    self._clock = clock
    self._leeway = leeway_seconds
    self._grant: AuthCodeGrant | None = None
    self._rejected: str | None = None

  def __repr__(self) -> str:
    return f"AuthCodeCredentials(account_id={self.account_id!r})"

  def authorization(
    self, method: str, url: str, query: Sequence[tuple[str, str]]
  ) -> str:
    grant = self._grant or self._store.load()
    if grant.access_token == self._rejected or grant.expiring(
      self._clock(), self._leeway
    ):
      grant = self._store.rotate(grant.access_token or None, self._refresh)
      self._rejected = None
    self._grant = grant
    return f"Bearer {grant.access_token}"

  def invalidate(self) -> None:
    if self._grant is not None:
      self._rejected = self._grant.access_token
    self._grant = None

  def _refresh(self, grant: AuthCodeGrant) -> AuthCodeGrant:
    fresh = refresh_grant(self.account_id, grant, http=self._http, clock=self._clock)
    logger.info(f"NetSuite access token refreshed for account {self.account_id}")
    return fresh


def _post_token(
  account_id: str,
  form: dict[str, str],
  *,
  http: httpx.Client | None,
  action: str,
) -> dict[str, Any]:
  realm = account_realm(account_id)
  client = http or httpx.Client(timeout=httpx.Timeout(30.0, connect=10.0))
  try:
    response = client.post(
      token_endpoint(account_id), data=form, headers={"Accept": "application/json"}
    )
  except httpx.TransportError as exc:
    raise NetSuiteAuthError(
      f"Could not reach the NetSuite token endpoint for {realm}: {exc}",
      recoverable=True,
    ) from exc
  finally:
    if http is None:
      client.close()

  body = _json_or_empty(response)
  if response.status_code == 200 and body.get("access_token"):
    return body
  error = str(body.get("error") or "") or None
  recoverable = response.status_code in _TRANSIENT_STATUSES or (
    error not in REAUTH_ERRORS
  )
  logger.warning(
    f"NetSuite refused the {action} grant for account {realm}: "
    f"HTTP {response.status_code} ({error or 'no error code'})"
  )
  raise NetSuiteAuthError(
    f"NetSuite refused the {action} grant for {realm}: "
    f"HTTP {response.status_code} {error or ''}".strip(),
    recoverable=recoverable,
    code=error,
  )


def _lifetime(body: dict[str, Any]) -> int:
  return _positive_int(body.get("expires_in"), ACCESS_TOKEN_LIFETIME_SECONDS)
