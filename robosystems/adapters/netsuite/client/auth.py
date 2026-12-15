"""NetSuite credentials: OAuth 2.0 client credentials (M2M) and TBA.

Both sit behind ``CredentialSource``. The client asks it for an
``Authorization`` header on every attempt, so a retry is never sent with a
header that was already used, and tells it when NetSuite answered 401.

- ``M2MCredentials``: OAuth 2.0 client credentials. A JWT assertion signed
  with the certificate mapped to the integration record is exchanged at the
  token endpoint for a 60-minute access token. Oracle documents the claims at
  https://docs.oracle.com/en/cloud/saas/netsuite/ns-online-help/section_162790605110.html
- ``TbaCredentials``: token-based authentication, OAuth 1.0a (RFC 5849) with
  HMAC-SHA256. NetSuite accepts no new TBA integrations from 2027.1, so this
  serves accounts that already hold a token.

An account id has two spellings. The realm keeps NetSuite's own form
(``1234567_SB1``); hostnames take it lowercase with a hyphen (``1234567-sb1``).
Mixing them up calls the wrong account or fails with a 401.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import re
import secrets
import string
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any, Protocol
from urllib.parse import quote, urlsplit

import httpx
import jwt

from robosystems.logger import logger

# RFC 3986 section 2.3. quote() encodes everything else, ``! * ' ( )`` included,
# which is what RFC 5849 section 3.6 requires.
_UNRESERVED = string.ascii_letters + string.digits + "-._~"

_ACCOUNT_ID = re.compile(r"^[A-Z0-9]+(_[A-Z0-9]+)?$")

TBA_SIGNATURE_METHOD = "HMAC-SHA256"

M2M_ALGORITHMS = frozenset({"PS256", "PS384", "PS512", "ES256", "ES384", "ES512"})
M2M_SCOPES = frozenset({"restlets", "rest_webservices", "suite_analytics"})
# NetSuite refuses an assertion that lives 60 minutes or more.
M2M_ASSERTION_LIFETIME_SECONDS = 300
M2M_DEFAULT_TOKEN_LIFETIME_SECONDS = 3600
# Mint a new access token this long before the current one expires.
M2M_REFRESH_LEEWAY_SECONDS = 120
JWT_BEARER_ASSERTION = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"
# Token-endpoint refusals that only a new certificate mapping or integration
# record fixes. Anything else is transient.
M2M_REAUTH_ERRORS = frozenset(
  {"invalid_client", "invalid_grant", "unauthorized_client", "invalid_scope"}
)
_TRANSIENT_STATUSES = frozenset({429, 500, 502, 503, 504})


class NetSuiteAuthError(Exception):
  """NetSuite refused the credential, or could not be asked.

  ``recoverable=False`` means the credential itself is bad (revoked token,
  wrong account, role without permission) and only a reconnect fixes it.
  ``True`` means a transient failure that the next sync should retry.
  """

  def __init__(
    self, message: str, *, recoverable: bool, code: str | None = None
  ) -> None:
    super().__init__(message)
    self.recoverable = recoverable
    self.code = code


def percent_encode(value: object) -> str:
  """RFC 3986 percent-encoding, as RFC 5849 section 3.6 requires."""
  return quote(str(value), safe=_UNRESERVED)


def account_realm(account_id: str) -> str:
  """NetSuite's own spelling, used as the TBA realm: ``1234567_SB1``."""
  realm = account_id.strip().upper().replace("-", "_")
  if not _ACCOUNT_ID.match(realm):
    raise ValueError(f"Not a NetSuite account id: {account_id!r}")
  return realm


def account_host(account_id: str) -> str:
  """The hostname label: ``1234567-sb1``."""
  return account_realm(account_id).lower().replace("_", "-")


def is_sandbox(account_id: str) -> bool:
  return "_SB" in account_realm(account_id)


def signature_base_string(
  method: str, url: str, params: Iterable[tuple[str, str]]
) -> str:
  """RFC 5849 section 3.4.1.

  ``url`` is the request URL without its query; the query's pairs go in
  ``params`` with the ``oauth_*`` pairs. A JSON body is never signed.
  """
  parts = urlsplit(url)
  if parts.query or parts.fragment:
    raise ValueError("Pass the URL without a query; its pairs go in params")
  scheme = parts.scheme.lower()
  host = (parts.hostname or "").lower()
  port = parts.port
  default_port = {"http": 80, "https": 443}.get(scheme)
  netloc = host if port in (None, default_port) else f"{host}:{port}"
  base_uri = f"{scheme}://{netloc}{parts.path or '/'}"

  encoded = sorted((percent_encode(k), percent_encode(v)) for k, v in params)
  normalized = "&".join(f"{k}={v}" for k, v in encoded)
  return "&".join(
    (
      percent_encode(method.upper()),
      percent_encode(base_uri),
      percent_encode(normalized),
    )
  )


def hmac_sha256_signature(consumer_secret: str, token_secret: str, base: str) -> str:
  """RFC 5849 section 3.4.2, with SHA-256 in place of SHA-1."""
  key = f"{percent_encode(consumer_secret)}&{percent_encode(token_secret)}"
  digest = hmac.new(key.encode(), base.encode(), hashlib.sha256).digest()
  return base64.b64encode(digest).decode()


def tba_authorization_header(
  *,
  realm: str,
  consumer_key: str,
  consumer_secret: str,
  token_id: str,
  token_secret: str,
  method: str,
  url: str,
  query: Sequence[tuple[str, str]],
  nonce: str,
  timestamp: str,
) -> str:
  """The ``Authorization`` value for one TBA request. The realm is sent but
  never signed."""
  oauth = {
    "oauth_consumer_key": consumer_key,
    "oauth_token": token_id,
    "oauth_nonce": nonce,
    "oauth_timestamp": timestamp,
    "oauth_signature_method": TBA_SIGNATURE_METHOD,
    "oauth_version": "1.0",
  }
  base = signature_base_string(method, url, [*query, *oauth.items()])
  oauth["oauth_signature"] = hmac_sha256_signature(consumer_secret, token_secret, base)
  fields = ", ".join(f'{k}="{percent_encode(v)}"' for k, v in oauth.items())
  return f'OAuth realm="{percent_encode(realm)}", {fields}'


class CredentialSource(Protocol):
  """Hands the client an ``Authorization`` value for each attempt."""

  account_id: str

  def authorization(
    self, method: str, url: str, query: Sequence[tuple[str, str]]
  ) -> str: ...

  def invalidate(self) -> None:
    """NetSuite answered 401 with the current credential."""
    ...


class TbaCredentials:
  """Token-based authentication. Tokens never rotate, so invalidation is a
  no-op: a 401 here means the token is revoked, inactive or on the wrong
  account."""

  def __init__(
    self,
    account_id: str,
    *,
    consumer_key: str,
    consumer_secret: str,
    token_id: str,
    token_secret: str,
    clock: Callable[[], float] = time.time,
    nonce: Callable[[], str] = lambda: secrets.token_hex(16),
  ) -> None:
    if not all((consumer_key, consumer_secret, token_id, token_secret)):
      raise ValueError("TBA needs a consumer key and secret and a token id and secret")
    self.account_id = account_realm(account_id)
    self._consumer_key = consumer_key
    self._consumer_secret = consumer_secret
    self._token_id = token_id
    self._token_secret = token_secret
    self._clock = clock
    self._nonce = nonce

  def __repr__(self) -> str:
    return f"TbaCredentials(account_id={self.account_id!r})"

  def authorization(
    self, method: str, url: str, query: Sequence[tuple[str, str]]
  ) -> str:
    return tba_authorization_header(
      realm=self.account_id,
      consumer_key=self._consumer_key,
      consumer_secret=self._consumer_secret,
      token_id=self._token_id,
      token_secret=self._token_secret,
      method=method,
      url=url,
      query=query,
      nonce=self._nonce(),
      timestamp=str(int(self._clock())),
    )

  def invalidate(self) -> None:
    return None


class M2MCredentials:
  """OAuth 2.0 client credentials: a signed JWT assertion exchanged for a
  60-minute access token, kept until shortly before it expires."""

  def __init__(
    self,
    account_id: str,
    *,
    client_id: str,
    certificate_id: str,
    private_key: str,
    scopes: Sequence[str] = ("rest_webservices",),
    algorithm: str = "PS256",
    http: httpx.Client | None = None,
    clock: Callable[[], float] = time.time,
    timeout: httpx.Timeout | None = None,
  ) -> None:
    if not all((client_id, certificate_id, private_key)):
      raise ValueError("M2M needs a client id, a certificate id and a private key")
    if algorithm not in M2M_ALGORITHMS:
      raise ValueError(f"NetSuite does not accept {algorithm}; use one of PS256..ES512")
    unknown = set(scopes) - M2M_SCOPES
    if not scopes or unknown:
      raise ValueError(f"Unknown NetSuite scopes: {sorted(unknown) or 'none given'}")
    self.account_id = account_realm(account_id)
    self._client_id = client_id
    self._certificate_id = certificate_id
    self._private_key = private_key
    self._scopes = tuple(scopes)
    self._algorithm = algorithm
    self._http = http or httpx.Client(
      timeout=timeout or httpx.Timeout(30.0, connect=10.0)
    )
    self._clock = clock
    self._access_token: str | None = None
    self._expires_at = 0.0

  def __repr__(self) -> str:
    return (
      f"M2MCredentials(account_id={self.account_id!r}, "
      f"certificate_id={self._certificate_id!r})"
    )

  @property
  def token_url(self) -> str:
    host = account_host(self.account_id)
    return (
      f"https://{host}.suitetalk.api.netsuite.com/services/rest/auth/oauth2/v1/token"
    )

  def client_assertion(self) -> str:
    """The signed JWT the token endpoint takes as ``client_assertion``."""
    now = int(self._clock())
    claims = {
      "iss": self._client_id,
      "scope": ",".join(self._scopes),
      "aud": self.token_url,
      "iat": now,
      "exp": now + M2M_ASSERTION_LIFETIME_SECONDS,
    }
    return jwt.encode(
      claims,
      self._private_key,
      algorithm=self._algorithm,
      headers={"kid": self._certificate_id, "typ": "JWT"},
    )

  def authorization(
    self, method: str, url: str, query: Sequence[tuple[str, str]]
  ) -> str:
    if self._access_token is None or self._clock() >= self._expires_at:
      self._fetch_token()
    return f"Bearer {self._access_token}"

  def invalidate(self) -> None:
    self._access_token = None
    self._expires_at = 0.0

  def _fetch_token(self) -> None:
    try:
      response = self._http.post(
        self.token_url,
        data={
          "grant_type": "client_credentials",
          "client_assertion_type": JWT_BEARER_ASSERTION,
          "client_assertion": self.client_assertion(),
        },
        headers={"Accept": "application/json"},
      )
    except httpx.TransportError as exc:
      raise NetSuiteAuthError(
        f"Could not reach the NetSuite token endpoint for {self.account_id}: {exc}",
        recoverable=True,
      ) from exc

    body = _json_or_empty(response)
    if response.status_code == 200 and body.get("access_token"):
      lifetime = _positive_int(
        body.get("expires_in"), M2M_DEFAULT_TOKEN_LIFETIME_SECONDS
      )
      self._access_token = str(body["access_token"])
      self._expires_at = self._clock() + max(lifetime - M2M_REFRESH_LEEWAY_SECONDS, 0)
      logger.info(f"NetSuite M2M access token issued for account {self.account_id}")
      return

    error = str(body.get("error") or "") or None
    transient = response.status_code in _TRANSIENT_STATUSES
    recoverable = transient or error not in M2M_REAUTH_ERRORS
    logger.warning(
      f"NetSuite token endpoint answered HTTP {response.status_code} "
      f"({error or 'no error code'}) for account {self.account_id}"
    )
    raise NetSuiteAuthError(
      f"NetSuite refused the client-credentials grant for {self.account_id}: "
      f"HTTP {response.status_code} {error or ''}".strip(),
      recoverable=recoverable,
      code=error,
    )


_M2M_FIELDS = ("client_id", "certificate_id", "private_key")
_TBA_FIELDS = ("consumer_key", "consumer_secret", "token_id", "token_secret")


def credentials_from_bundle(
  account_id: str, bundle: Mapping[str, Any]
) -> TbaCredentials | M2MCredentials:
  """The credential source a connection's stored bundle describes.

  ``auth_type`` is ``m2m`` (the default: Oracle accepts no new TBA
  integrations from 2027.1) or ``tba``. Errors name missing fields, never
  values.
  """
  auth_type = str(bundle.get("auth_type") or "m2m").lower()
  if auth_type == "m2m":
    _require(bundle, _M2M_FIELDS, auth_type)
    scopes = bundle.get("scopes") or ("rest_webservices",)
    if isinstance(scopes, str):
      scopes = scopes.replace(",", " ").split()
    return M2MCredentials(
      account_id,
      client_id=str(bundle["client_id"]),
      certificate_id=str(bundle["certificate_id"]),
      private_key=str(bundle["private_key"]),
      scopes=tuple(scopes),
      algorithm=str(bundle.get("algorithm") or "PS256"),
    )
  if auth_type == "tba":
    _require(bundle, _TBA_FIELDS, auth_type)
    return TbaCredentials(
      account_id,
      consumer_key=str(bundle["consumer_key"]),
      consumer_secret=str(bundle["consumer_secret"]),
      token_id=str(bundle["token_id"]),
      token_secret=str(bundle["token_secret"]),
    )
  raise ValueError(f"Unknown NetSuite auth_type {auth_type!r}; use m2m or tba")


def _require(bundle: Mapping[str, Any], fields: Sequence[str], auth_type: str) -> None:
  missing = [name for name in fields if not bundle.get(name)]
  if missing:
    raise ValueError(
      f"NetSuite {auth_type} credentials are missing: {', '.join(missing)}"
    )


def _json_or_empty(response: httpx.Response) -> dict[str, Any]:
  try:
    body = response.json()
  except ValueError:
    return {}
  return body if isinstance(body, dict) else {}


def _positive_int(value: Any, default: int) -> int:
  try:
    number = int(value)
  except TypeError, ValueError:
    return default
  return number if number > 0 else default
