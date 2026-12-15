"""NetSuite REST client: SuiteQL and the REST record service.

Every request carries ``Accept`` and ``Content-Type: application/json`` (a
RESTlet decides what it may return from the request's Content-Type, on a GET
too). The query string is built here, with the same encoder the TBA signer
uses, so the URL carries exactly the bytes that were signed.

Retries follow idempotency. Reads and ``eid:`` upserts retry 429, 5xx and
transport errors with backoff, honouring ``Retry-After``. A create retries
only a failure to connect, since the request then never reached NetSuite.
Each attempt asks the credential source for a fresh header.

Upsert by external id: https://docs.oracle.com/en/cloud/saas/netsuite/ns-online-help/section_156335203191.html
"""

from __future__ import annotations

import string
import time
from collections.abc import Callable, Iterator, Sequence
from typing import Any
from urllib.parse import quote

import httpx

from robosystems.logger import logger

from .auth import (
  CredentialSource,
  NetSuiteAuthError,
  account_host,
  is_sandbox,
  percent_encode,
)

SUITEQL_MAX_PAGE_SIZE = 1000
_PATH_SAFE = string.ascii_letters + string.digits + "-._~:"
RETRYABLE_STATUSES = frozenset({429, 500, 502, 503, 504})
MAX_RETRY_DELAY_SECONDS = 60.0
# NetSuite's SuiteQL over many transactions can be slow to answer.
DEFAULT_TIMEOUT = httpx.Timeout(120.0, connect=10.0)


class NetSuiteError(Exception):
  """A NetSuite answer the client could not turn into a result.

  ``code`` is NetSuite's own error code (``o:errorCode``), when it sent one.
  """

  def __init__(
    self,
    message: str,
    *,
    status: int | None = None,
    code: str | None = None,
  ) -> None:
    super().__init__(message)
    self.status = status
    self.code = code


class NetSuiteUnavailableError(NetSuiteError):
  """NetSuite was unreachable, throttled us, or failed on its side, and the
  retries ran out (or the call could not be retried). The next sync retries."""


class NetSuiteRequestError(NetSuiteError):
  """NetSuite refused the request itself: a bad query, a missing record, a
  validation failure, or a role without permission for that record."""


class NetSuiteClient:
  """SuiteQL reads and REST record reads and writes for one account."""

  def __init__(
    self,
    credentials: CredentialSource,
    *,
    http: httpx.Client | None = None,
    timeout: httpx.Timeout = DEFAULT_TIMEOUT,
    sleep: Callable[[float], None] = time.sleep,
    max_attempts: int = 4,
  ) -> None:
    if max_attempts < 1:
      raise ValueError("max_attempts must be at least 1")
    self._credentials = credentials
    self.account_id = credentials.account_id
    self.host = account_host(self.account_id)
    self.is_sandbox = is_sandbox(self.account_id)
    self._http = http or httpx.Client(timeout=timeout)
    self._owns_http = http is None
    self._sleep = sleep
    self._max_attempts = max_attempts
    logger.info(
      f"NetSuite target: {'SANDBOX' if self.is_sandbox else 'PRODUCTION'} "
      f"account={self.account_id} host={self.host}"
    )

  @property
  def rest_base_url(self) -> str:
    return f"https://{self.host}.suitetalk.api.netsuite.com/services/rest"

  def ui_url(self, path: str) -> str:
    """A link into the NetSuite UI, such as ``/app/accounting/transactions/journal.nl?id=7``."""
    return f"https://{self.host}.app.netsuite.com/{path.lstrip('/')}"

  # SuiteQL

  def suiteql_page(
    self, sql: str, *, limit: int = SUITEQL_MAX_PAGE_SIZE, offset: int = 0
  ) -> dict[str, Any]:
    """One page of a SuiteQL query: NetSuite's body, with ``links`` removed
    from each item. Values arrive as strings, and NULL columns are absent."""
    if not 1 <= limit <= SUITEQL_MAX_PAGE_SIZE:
      raise ValueError(f"limit must be 1..{SUITEQL_MAX_PAGE_SIZE}")
    response = self._request(
      "POST",
      f"{self.rest_base_url}/query/v1/suiteql",
      query=[("limit", str(limit)), ("offset", str(offset))],
      json_body={"q": sql},
      headers={"Prefer": "transient"},
      idempotent=True,
    )
    body = _json_object(response)
    body["items"] = [
      {k: v for k, v in item.items() if k != "links"}
      for item in body.get("items") or []
      if isinstance(item, dict)
    ]
    return body

  def iter_suiteql(
    self, sql: str, *, page_size: int = SUITEQL_MAX_PAGE_SIZE
  ) -> Iterator[dict[str, Any]]:
    """Every row of a SuiteQL query, page by page, following ``hasMore``."""
    offset = 0
    while True:
      page = self.suiteql_page(sql, limit=page_size, offset=offset)
      items = page["items"]
      yield from items
      if not page.get("hasMore") or not items:
        return
      offset += len(items)

  def suiteql(
    self, sql: str, *, page_size: int = SUITEQL_MAX_PAGE_SIZE
  ) -> list[dict[str, Any]]:
    return list(self.iter_suiteql(sql, page_size=page_size))

  # REST record service

  def get_record(
    self,
    record_type: str,
    record_id: str,
    *,
    expand_sub_resources: bool = False,
  ) -> dict[str, Any]:
    """One record by internal id, or by external id as ``eid:<id>``."""
    query = [("expandSubResources", "true")] if expand_sub_resources else []
    response = self._request(
      "GET",
      self._record_url(record_type, record_id),
      query=query,
      idempotent=True,
    )
    return _json_object(response)

  def upsert_record(
    self,
    record_type: str,
    external_id: str,
    body: dict[str, Any],
    *,
    replace: Sequence[str] = (),
  ) -> str | None:
    """Create or update the record keyed by ``external_id``
    (``PUT .../{type}/eid:{external_id}``). Safe to repeat. Returns the
    internal id from the ``Location`` header, when NetSuite sends one.

    ``replace`` names sublists whose lines the body replaces outright; without
    it, an update merges the body's lines into the ones the record holds."""
    if not external_id:
      raise ValueError("upsert needs an external id")
    response = self._request(
      "PUT",
      self._record_url(record_type, f"eid:{external_id}"),
      query=[("replace", ",".join(replace))] if replace else [],
      json_body=body,
      idempotent=True,
    )
    return _location_id(response)

  def create_record(self, record_type: str, body: dict[str, Any]) -> str | None:
    """Create a record. Not idempotent, so a failure after the request was
    sent is raised, never retried; prefer ``upsert_record``."""
    response = self._request(
      "POST",
      self._record_url(record_type),
      json_body=body,
      idempotent=False,
    )
    return _location_id(response)

  def close(self) -> None:
    if self._owns_http:
      self._http.close()

  def __enter__(self) -> NetSuiteClient:
    return self

  def __exit__(self, *exc_info: object) -> None:
    self.close()

  # Transport

  def _record_url(self, record_type: str, record_id: str | None = None) -> str:
    url = f"{self.rest_base_url}/record/v1/{percent_encode(record_type)}"
    if record_id is not None:
      # ``:`` stays literal so ``eid:<external id>`` reaches NetSuite as written.
      url = f"{url}/{quote(record_id, safe=_PATH_SAFE)}"
    return url

  def _request(
    self,
    method: str,
    url: str,
    *,
    query: Sequence[tuple[str, str]] = (),
    json_body: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    idempotent: bool,
  ) -> httpx.Response:
    full_url = url
    if query:
      full_url = f"{url}?" + "&".join(
        f"{percent_encode(k)}={percent_encode(v)}" for k, v in query
      )
    reauthorized = False
    attempt = 0
    while True:
      attempt += 1
      final = attempt >= self._max_attempts
      request_headers = {
        "Authorization": self._credentials.authorization(method, url, query),
        "Accept": "application/json",
        "Content-Type": "application/json",
        **(headers or {}),
      }
      try:
        response = self._http.request(
          method,
          full_url,
          headers=request_headers,
          json=json_body,
        )
      except (httpx.ConnectError, httpx.ConnectTimeout) as exc:
        # Never reached NetSuite, so even a create can try again.
        if final:
          raise self._unavailable(method, url, f"could not connect: {exc}") from exc
        self._backoff(attempt, None, f"{method} {url}: could not connect")
        continue
      except httpx.TransportError as exc:
        if not idempotent:
          raise self._unavailable(
            method,
            url,
            f"the connection failed after the request was sent, so it may have "
            f"been applied; not retried: {exc}",
          ) from exc
        if final:
          raise self._unavailable(method, url, str(exc)) from exc
        self._backoff(attempt, None, f"{method} {url}: {type(exc).__name__}")
        continue

      status = response.status_code
      if status < 400:
        return response
      if status == 401:
        if reauthorized:
          raise self._auth_error(response)
        # An expired M2M token is replaced once; a TBA token is not, and
        # answers 401 again.
        reauthorized = True
        self._credentials.invalidate()
        continue
      if status in RETRYABLE_STATUSES:
        if not idempotent or final:
          raise self._unavailable_response(response, method, url, idempotent)
        self._backoff(attempt, response.headers.get("Retry-After"), f"HTTP {status}")
        continue
      raise self._request_error(response, method, url)

  def _backoff(self, attempt: int, retry_after: str | None, reason: str) -> None:
    delay = float(2 ** (attempt - 1))
    if retry_after:
      try:
        delay = float(retry_after)
      except ValueError:
        pass
    delay = min(max(delay, 0.0), MAX_RETRY_DELAY_SECONDS)
    logger.warning(
      f"NetSuite {self.account_id}: {reason}; retrying in {delay:.1f}s "
      f"(attempt {attempt}/{self._max_attempts})"
    )
    self._sleep(delay)

  def _unavailable(
    self, method: str, url: str, detail: str
  ) -> NetSuiteUnavailableError:
    return NetSuiteUnavailableError(
      f"NetSuite {self.account_id}: {method} {url} failed: {detail}"
    )

  def _unavailable_response(
    self, response: httpx.Response, method: str, url: str, idempotent: bool
  ) -> NetSuiteUnavailableError:
    code, message = error_detail(response)
    suffix = "" if idempotent else " (not retried: the call is not idempotent)"
    return NetSuiteUnavailableError(
      f"NetSuite {self.account_id}: {method} {url} answered HTTP "
      f"{response.status_code} {code or ''}: {message}{suffix}",
      status=response.status_code,
      code=code,
    )

  def _auth_error(self, response: httpx.Response) -> NetSuiteAuthError:
    code, message = error_detail(response)
    logger.warning(
      f"NetSuite rejected the credentials for {self.account_id} "
      f"({code or 'no error code'}); check the Login Audit Trail"
    )
    return NetSuiteAuthError(
      f"NetSuite rejected the credentials for account {self.account_id} "
      f"({code or 'HTTP 401'}): {message}",
      recoverable=False,
      code=code,
    )

  def _request_error(
    self, response: httpx.Response, method: str, url: str
  ) -> NetSuiteRequestError:
    code, message = error_detail(response)
    return NetSuiteRequestError(
      f"NetSuite {self.account_id}: {method} {url} answered HTTP "
      f"{response.status_code} {code or ''}: {message}",
      status=response.status_code,
      code=code,
    )


def error_detail(response: httpx.Response) -> tuple[str | None, str]:
  """NetSuite's error code and message.

  REST web services answer with ``o:errorDetails``; a RESTlet with
  ``{"error": {"code", "message"}}``. Anything else falls back to the text.
  """
  try:
    body = response.json()
  except ValueError:
    return None, response.text[:500]
  if isinstance(body, dict):
    details = body.get("o:errorDetails")
    if isinstance(details, list) and details and isinstance(details[0], dict):
      first = details[0]
      return (
        _str_or_none(first.get("o:errorCode")),
        str(first.get("detail") or body.get("title") or ""),
      )
    error = body.get("error")
    if isinstance(error, dict):
      return _str_or_none(error.get("code")), str(error.get("message") or "")
    if body.get("title"):
      return None, str(body["title"])
  return None, response.text[:500]


def _str_or_none(value: Any) -> str | None:
  return str(value) if value else None


def _json_object(response: httpx.Response) -> dict[str, Any]:
  try:
    body = response.json()
  except ValueError as exc:
    raise NetSuiteError(
      f"NetSuite answered HTTP {response.status_code} with a body that is not JSON",
      status=response.status_code,
    ) from exc
  if not isinstance(body, dict):
    raise NetSuiteError(
      "NetSuite answered with JSON that is not an object",
      status=response.status_code,
    )
  return body


def _location_id(response: httpx.Response) -> str | None:
  """The internal id at the end of a create or upsert's ``Location`` header."""
  location = response.headers.get("Location") or ""
  tail = location.rstrip("/").rsplit("/", 1)[-1]
  return tail or None
