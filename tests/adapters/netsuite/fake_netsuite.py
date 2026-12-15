"""An in-memory NetSuite behind ``httpx.MockTransport``.

It checks every request the way NetSuite would: a TBA signature recomputed
here independently of the client's signer (with nonce replay refused), or a
bearer token it issued itself (from a verified client-credentials assertion,
or a PKCE-checked authorization code and single-use refresh tokens for a
public client).
It serves SuiteQL pages (canned, or run against synthetic tables: see
``fake_suiteql``), record GETs, creates and ``eid:`` upserts, and plays back
scripted failures (401, 429 with ``Retry-After``, 5xx, dropped connections).
Every payload is synthetic.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import re
import secrets
from collections import deque
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import parse_qsl, quote, unquote, urlsplit

import httpx
import jwt

from tests.adapters.netsuite.fake_suiteql import FakeSuiteQL, SuiteQLError

_UNRESERVED = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~"
_OAUTH_FIELD = re.compile(r'(\w+)="([^"]*)"')
_TOKEN_PATH = "/services/rest/auth/oauth2/v1/token"
_REVOKE_PATH = "/services/rest/auth/oauth2/v1/revoke"
_AUTHORIZE_PATH = "/app/login/oauth2/authorize.nl"
_SUITEQL_PATH = "/services/rest/query/v1/suiteql"
_RECORD_PATH = re.compile(r"^/services/rest/record/v1/([^/]+)(?:/([^/]+))?$")


def _enc(value: str) -> str:
  return quote(value, safe=_UNRESERVED)


def _error(status: int, code: str, detail: str) -> httpx.Response:
  return httpx.Response(
    status,
    json={
      "type": "https://www.rfc-editor.org/rfc/rfc9110.html",
      "title": {401: "Unauthorized", 429: "Too Many Requests"}.get(status, "Error"),
      "status": status,
      "o:errorDetails": [{"detail": detail, "o:errorCode": code}],
    },
  )


def invalid_login() -> httpx.Response:
  return _error(
    401,
    "INVALID_LOGIN_ATTEMPT",
    "Invalid login attempt. For more details, see the Login Audit Trail.",
  )


@dataclass
class TbaSecrets:
  consumer_key: str
  consumer_secret: str
  token_id: str
  token_secret: str


@dataclass
class M2MRegistration:
  client_id: str
  certificate_id: str
  public_key_pem: str
  algorithm: str = "PS256"


@dataclass
class PublicClient:
  """An integration record with Authorization Code Grant and Public Client
  ticked. ``rotate``: a public client's refresh token is single use."""

  client_id: str
  redirect_uri: str
  rotate: bool = True


@dataclass
class Scripted:
  path: str
  response: httpx.Response | None
  raise_exc: Exception | None = None


@dataclass
class FakeNetSuite:
  account_id: str
  tba: TbaSecrets | None = None
  m2m: M2MRegistration | None = None
  public_client: PublicClient | None = None
  # Exact SuiteQL text -> every row it returns, paged by the request.
  suiteql_results: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
  # Any other query runs against these synthetic tables, when given.
  suiteql_db: FakeSuiteQL | None = None
  records: dict[tuple[str, str], dict[str, Any]] = field(default_factory=dict)
  # Record type -> body fields a write must carry, as on a OneWorld account
  # (a journal without a subsidiary is refused).
  required_fields: dict[str, tuple[str, ...]] = field(default_factory=dict)
  requests: list[httpx.Request] = field(default_factory=list)
  issued_tokens: list[str] = field(default_factory=list)
  _scripted: deque[Scripted] = field(default_factory=deque)
  _seen_nonces: set[str] = field(default_factory=set)
  _next_id: int = 100
  _tokens_minted: int = 0
  # Authorization code -> (PKCE challenge, redirect URI).
  _codes: dict[str, tuple[str, str]] = field(default_factory=dict)
  live_refresh_tokens: set[str] = field(default_factory=set)
  revoked: list[str] = field(default_factory=list)

  @property
  def realm(self) -> str:
    return self.account_id

  @property
  def host(self) -> str:
    return f"{self.account_id.lower().replace('_', '-')}.suitetalk.api.netsuite.com"

  def transport(self) -> httpx.MockTransport:
    return httpx.MockTransport(self.handle)

  def client(self) -> httpx.Client:
    return httpx.Client(transport=self.transport())

  def fail_next(
    self,
    path: str,
    response: httpx.Response | None = None,
    *,
    raise_exc: Exception | None = None,
    times: int = 1,
  ) -> None:
    """Answer the next ``times`` requests whose path starts with ``path``
    with ``response``, or raise ``raise_exc`` as the transport would."""
    for _ in range(times):
      self._scripted.append(Scripted(path, response, raise_exc))

  def revoke_tokens(self) -> None:
    self.issued_tokens.clear()

  def sign_in(self, authorize_url: str) -> str:
    """A user signing in at ``authorize_url`` and consenting: checks it as
    NetSuite would and returns the code the redirect carries."""
    assert self.public_client is not None, "no integration record for sign-in"
    parts = urlsplit(authorize_url)
    host = self.host.replace(".suitetalk.api.", ".app.")
    # The account's own login, or NetSuite's shared one, where the user
    # picks this account.
    assert parts.scheme == "https", parts
    assert parts.hostname in (host, "system.netsuite.com"), parts
    assert parts.path == _AUTHORIZE_PATH, parts.path
    params = dict(parse_qsl(parts.query))
    assert params["response_type"] == "code"
    assert params["client_id"] == self.public_client.client_id
    assert params["redirect_uri"] == self.public_client.redirect_uri
    assert params["code_challenge_method"] == "S256"
    assert 22 <= len(params["state"]) <= 1024
    assert params["scope"]
    code = f"code-{secrets.token_hex(8)}"
    self._codes[code] = (params["code_challenge"], params["redirect_uri"])
    return code

  def expire_refresh_tokens(self) -> None:
    """The integration record's refresh token validity has passed."""
    self.live_refresh_tokens.clear()

  def calls(self, path_prefix: str) -> list[httpx.Request]:
    return [r for r in self.requests if r.url.path.startswith(path_prefix)]

  # Dispatch

  def handle(self, request: httpx.Request) -> httpx.Response:
    self.requests.append(request)
    if request.url.host != self.host:
      return _error(404, "UNKNOWN_HOST", f"No account at {request.url.host}")
    for scripted in list(self._scripted):
      if request.url.path.startswith(scripted.path):
        self._scripted.remove(scripted)
        if scripted.raise_exc is not None:
          raise scripted.raise_exc
        assert scripted.response is not None
        return scripted.response

    if request.url.path == _TOKEN_PATH:
      return self._token(request)
    if request.url.path == _REVOKE_PATH:
      return self._revoke(request)
    if not self._authenticated(request):
      return invalid_login()
    if request.url.path == _SUITEQL_PATH:
      return self._suiteql(request)
    match = _RECORD_PATH.match(request.url.path)
    if match:
      return self._record(request, unquote(match.group(1)), match.group(2))
    return _error(404, "NONEXISTENT_PATH", request.url.path)

  # Authentication

  def _authenticated(self, request: httpx.Request) -> bool:
    header = request.headers.get("Authorization", "")
    if header.startswith("Bearer "):
      return header.removeprefix("Bearer ") in self.issued_tokens
    if header.startswith("OAuth ") and self.tba is not None:
      return self._tba_valid(request, header)
    return False

  def _tba_valid(self, request: httpx.Request, header: str) -> bool:
    assert self.tba is not None
    fields = {k: unquote(v) for k, v in _OAUTH_FIELD.findall(header)}
    if fields.get("realm") != self.realm:
      return False
    if fields.get("oauth_consumer_key") != self.tba.consumer_key:
      return False
    if fields.get("oauth_token") != self.tba.token_id:
      return False
    if fields.get("oauth_signature_method") != "HMAC-SHA256":
      return False
    nonce = fields.get("oauth_nonce", "")
    if not nonce or nonce in self._seen_nonces:
      return False
    self._seen_nonces.add(nonce)

    raw_query = request.url.query.decode()
    pairs = parse_qsl(raw_query, keep_blank_values=True)
    pairs += [
      (k, v)
      for k, v in fields.items()
      if k.startswith("oauth_") and k != "oauth_signature"
    ]
    normalized = "&".join(
      f"{k}={v}" for k, v in sorted((_enc(k), _enc(v)) for k, v in pairs)
    )
    parts = urlsplit(str(request.url))
    base_uri = f"{parts.scheme}://{parts.hostname}{parts.path}"
    base = f"{_enc(request.method)}&{_enc(base_uri)}&{_enc(normalized)}"
    key = f"{_enc(self.tba.consumer_secret)}&{_enc(self.tba.token_secret)}"
    expected = base64.b64encode(
      hmac.new(key.encode(), base.encode(), hashlib.sha256).digest()
    ).decode()
    return hmac.compare_digest(expected, fields.get("oauth_signature", ""))

  def _token(self, request: httpx.Request) -> httpx.Response:
    form = dict(parse_qsl(request.content.decode()))
    grant_type = form.get("grant_type")
    if grant_type in ("authorization_code", "refresh_token"):
      return self._public_token(request, form)
    if self.m2m is None:
      return httpx.Response(400, json={"error": "invalid_client"})
    if grant_type != "client_credentials":
      return httpx.Response(400, json={"error": "unsupported_grant_type"})
    if (
      form.get("client_assertion_type")
      != "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"
    ):
      return httpx.Response(400, json={"error": "invalid_request"})
    assertion = form.get("client_assertion", "")
    try:
      header = jwt.get_unverified_header(assertion)
      claims = jwt.decode(
        assertion,
        self.m2m.public_key_pem,
        algorithms=[self.m2m.algorithm],
        audience=f"https://{self.host}{_TOKEN_PATH}",
        issuer=self.m2m.client_id,
        # The tests drive time with a fake clock; the lifetime is checked below.
        options={
          "require": ["iss", "aud", "iat", "exp", "scope"],
          "verify_exp": False,
          "verify_iat": False,
        },
      )
    except jwt.PyJWTError:
      return httpx.Response(400, json={"error": "invalid_grant"})
    if header.get("kid") != self.m2m.certificate_id:
      return httpx.Response(400, json={"error": "invalid_client"})
    if claims["exp"] - claims["iat"] >= 3600:
      return httpx.Response(400, json={"error": "invalid_grant"})
    self._tokens_minted += 1
    token = f"access-{self._tokens_minted}"
    self.issued_tokens.append(token)
    return httpx.Response(
      200, json={"access_token": token, "expires_in": "3600", "token_type": "Bearer"}
    )

  def _public_token(
    self, request: httpx.Request, form: dict[str, str]
  ) -> httpx.Response:
    client = self.public_client
    if (
      client is None
      or "Authorization" in request.headers
      or form.get("client_id") != client.client_id
    ):
      return httpx.Response(401, json={"error": "invalid_client"})
    if form["grant_type"] == "authorization_code":
      issued = self._codes.pop(form.get("code", ""), None)
      if issued is None:
        return httpx.Response(400, json={"error": "invalid_grant"})
      challenge, redirect_uri = issued
      verifier = form.get("code_verifier", "")
      digest = hashlib.sha256(verifier.encode()).digest()
      expected = base64.urlsafe_b64encode(digest).rstrip(b"=").decode()
      if form.get("redirect_uri") != redirect_uri or not hmac.compare_digest(
        expected, challenge
      ):
        return httpx.Response(400, json={"error": "invalid_grant"})
      return self._issue_pair()
    refresh_token = form.get("refresh_token", "")
    if refresh_token not in self.live_refresh_tokens:
      return httpx.Response(400, json={"error": "invalid_grant"})
    if not client.rotate:
      return self._issue_pair(keep_refresh=refresh_token)
    self.live_refresh_tokens.discard(refresh_token)
    return self._issue_pair()

  def _issue_pair(self, keep_refresh: str | None = None) -> httpx.Response:
    self._tokens_minted += 1
    access = f"access-{self._tokens_minted}"
    self.issued_tokens.append(access)
    body: dict[str, Any] = {
      "access_token": access,
      "expires_in": "3600",
      "token_type": "bearer",
    }
    if keep_refresh is None:
      refresh = f"refresh-{self._tokens_minted}"
      self.live_refresh_tokens.add(refresh)
      body["refresh_token"] = refresh
    return httpx.Response(200, json=body)

  def _revoke(self, request: httpx.Request) -> httpx.Response:
    form = dict(parse_qsl(request.content.decode()))
    client = self.public_client
    if client is None or form.get("client_id") != client.client_id:
      return httpx.Response(401, json={"error": "invalid_client"})
    token = form.get("token", "")
    self.live_refresh_tokens.discard(token)
    self.revoked.append(token)
    return httpx.Response(200)

  # Services

  def _suiteql(self, request: httpx.Request) -> httpx.Response:
    if request.method != "POST" or request.headers.get("Prefer") != "transient":
      return _error(
        400, "INVALID_PARAMETER", "SuiteQL needs POST and Prefer: transient"
      )
    params = dict(parse_qsl(request.url.query.decode()))
    limit = int(params.get("limit", "1000"))
    offset = int(params.get("offset", "0"))
    sql = json.loads(request.content)["q"]
    if sql in self.suiteql_results:
      rows = self.suiteql_results[sql]
    elif self.suiteql_db is not None:
      try:
        rows = self.suiteql_db.run(sql)
      except SuiteQLError as exc:
        return _error(400, "INVALID_SEARCH", f"Invalid search query: {exc}")
    else:
      return _error(400, "INVALID_SEARCH", f"Invalid search query: {sql}")
    page = rows[offset : offset + limit]
    return httpx.Response(
      200,
      json={
        "links": [{"rel": "self", "href": str(request.url)}],
        "count": len(page),
        "hasMore": offset + limit < len(rows),
        "offset": offset,
        "totalResults": len(rows),
        "items": [{"links": [], **row} for row in page],
      },
    )

  def _record(
    self, request: httpx.Request, record_type: str, raw_id: str | None
  ) -> httpx.Response:
    record_id = unquote(raw_id) if raw_id else None
    if request.method == "GET" and record_id:
      key = self._resolve(record_type, record_id)
      if key is None:
        return _error(404, "NONEXISTENT_ID", f"Record {record_id} not found")
      return httpx.Response(200, json=self.records[key])
    body = json.loads(request.content or b"{}")
    for name in self.required_fields.get(record_type, ()):
      if request.method in ("POST", "PUT") and name not in body:
        return _error(400, "FIELD_PARAM_REQD", f"Please enter a value for [{name}]")
    if request.method == "POST" and record_id is None:
      return self._store(record_type, None, body)
    if request.method == "PUT" and record_id and record_id.startswith("eid:"):
      return self._store(record_type, record_id.removeprefix("eid:"), body)
    return _error(405, "METHOD_NOT_ALLOWED", f"{request.method} {request.url.path}")

  def _resolve(self, record_type: str, record_id: str) -> tuple[str, str] | None:
    if record_id.startswith("eid:"):
      external = record_id.removeprefix("eid:")
      for (rtype, rid), rec in self.records.items():
        if rtype == record_type and rec.get("externalId") == external:
          return (rtype, rid)
      return None
    key = (record_type, record_id)
    return key if key in self.records else None

  def _store(
    self, record_type: str, external_id: str | None, body: dict[str, Any]
  ) -> httpx.Response:
    key = self._resolve(record_type, f"eid:{external_id}") if external_id else None
    if key is None:
      self._next_id += 1
      key = (record_type, str(self._next_id))
      self.records[key] = {"id": key[1]}
    self.records[key].update(body)
    if external_id:
      self.records[key]["externalId"] = external_id
    location = f"https://{self.host}/services/rest/record/v1/{record_type}/{key[1]}"
    return httpx.Response(204, headers={"Location": location})
