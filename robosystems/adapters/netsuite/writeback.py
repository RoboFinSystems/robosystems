"""NetSuite write-back: post an event's draft Entry rows as NetSuite journal entries.

The NetSuite side of `execute_event_block`, which owns the
bookkeeping around it (recording ids, promoting entries, the event status);
see `robosystems.operations.event_block.qb_writeback` for the QuickBooks side.

Each draft Entry is upserted as its own ``journalentry`` keyed by an external
id derived from the entry id (``PUT .../journalentry/eid:RL-<entry id>``), so
a retry, or a re-run after a lost response, updates the journal it already
made rather than adding a second one. ``replace=line`` makes the upsert's
lines replace the record's instead of being merged into them.

The id recorded per entry is the journal's internal id, which is the
``external_id`` its synced copy carries, so the round-trip matcher in the
extensions loader can recognise the copy when the next sync brings it back.

``approved`` is never sent: an account that requires journal approval routes
the entry as NetSuite's own preference says, and the entry reaches the mirror
when it posts.

Upsert: https://docs.oracle.com/en/cloud/saas/netsuite/ns-online-help/section_156335203191.html
Sublist replace: https://docs.oracle.com/en/cloud/saas/netsuite/ns-online-help/section_1545297048.html
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, date, datetime
from typing import Any

from sqlalchemy.orm import Session

from robosystems.adapters.netsuite import queries
from robosystems.adapters.netsuite.client import (
  NetSuiteAuthError,
  NetSuiteClient,
  NetSuiteError,
  NetSuiteRequestError,
  NetSuiteUnavailableError,
)
from robosystems.adapters.netsuite.credentials import (
  credential_source_for,
  field_defaults,
  sync_settings,
)
from robosystems.logger import logger
from robosystems.models.extensions.element import Element
from robosystems.models.extensions.roboledger.event import Event
from robosystems.operations.event_block.qb_writeback import (
  QBWritebackError,
  _draft_entries,
  _validated_cents,
  published_entry_ids,
)

PROVIDER = "netsuite"
RECORD_TYPE = "journalentry"
EXTERNAL_ID_PREFIX = "RL-"
_REPLACED_SUBLISTS = ("line",)


class NetSuiteWritebackError(QBWritebackError):
  """NetSuite refused the write, or could not be reached; ``payload`` goes to
  `event.metadata.last_outbound_error` and ``published`` holds the entries
  that landed first. A `QBWritebackError`, so the caller handles both alike."""


def journal_external_id(entry_id: str) -> str:
  """The external id the entry's journal carries in NetSuite."""
  return f"{EXTERNAL_ID_PREFIX}{entry_id}"


def _resolve_account_id(
  session: Session, element_id: str, *, connection_id: str
) -> str:
  """Local element_id → NetSuite account internal id (the element's
  `external_id`). Only an account this connection synced is accepted: an id
  from another ledger, or another NetSuite account, names a different
  account there."""
  element = session.query(Element).filter(Element.id == element_id).first()
  if element is None:
    raise NetSuiteWritebackError(
      {
        "code": "element_not_found",
        "message": f"Element {element_id} not found in extensions DB.",
      }
    )
  label = f"Element {element_id} (code={element.code}, name={element.name})"
  if not element.external_id or element.external_source != PROVIDER:
    raise NetSuiteWritebackError(
      {
        "code": "element_not_netsuite_mapped",
        "message": (
          f"{label} is not a NetSuite account, so it can't be posted via "
          "write-back. Post to the account the NetSuite sync brought in."
        ),
      }
    )
  if element.connection_id and str(element.connection_id) != str(connection_id):
    raise NetSuiteWritebackError(
      {
        "code": "element_not_on_connection",
        "message": (
          f"{label} belongs to NetSuite connection {element.connection_id}, "
          f"not {connection_id}; its account id would post into another "
          "account."
        ),
      }
    )
  return str(element.external_id)


def _amount(cents: int) -> float:
  # NetSuite takes currency amounts as JSON numbers in the base unit; the
  # ledger keeps integer cents. Shortest repr of cents / 100 is exact to 2dp.
  return cents / 100


def _build_line(
  session: Session, line_item: Mapping[str, Any], *, connection_id: str
) -> dict[str, Any]:
  debit = _validated_cents(line_item.get("debit_amount"), "debit_amount")
  credit = _validated_cents(line_item.get("credit_amount"), "credit_amount")
  if debit > 0 and credit > 0:
    raise NetSuiteWritebackError(
      {
        "code": "invalid_line_both_debit_and_credit",
        "message": "Line has both debit_amount and credit_amount > 0.",
      }
    )
  if debit == 0 and credit == 0:
    raise NetSuiteWritebackError(
      {
        "code": "invalid_line_zero_amount",
        "message": "Line has neither debit nor credit set.",
      }
    )
  element_id = line_item.get("element_id")
  if not element_id:
    raise NetSuiteWritebackError(
      {
        "code": "line_missing_element_id",
        "message": "Line is missing element_id — unresolved external_id?",
      }
    )
  line: dict[str, Any] = {
    "account": {
      "id": _resolve_account_id(session, str(element_id), connection_id=connection_id)
    },
    "debit" if debit > 0 else "credit": _amount(debit or credit),
  }
  if line_item.get("description"):
    line["memo"] = str(line_item["description"])
  return line


def build_journal_entry(
  session: Session,
  entry: Mapping[str, Any],
  *,
  connection_id: str,
  subsidiary_id: str | None = None,
  journal_fields: Mapping[str, str] | None = None,
  line_fields: Mapping[str, str] | None = None,
) -> dict[str, Any]:
  """The ``journalentry`` body for one draft entry (``posting_date``,
  ``memo``, ``line_items`` with amounts in cents).

  The subsidiary is sent when the connection names one. Otherwise none is
  sent, which an account without OneWorld needs; a OneWorld account refuses
  the journal, and `_upsert_all` retries it with the account's only
  subsidiary.

  ``journal_fields`` and ``line_fields`` are the connection's values for
  fields the account makes mandatory, sent as list references."""
  posting_date = entry.get("posting_date")
  body: dict[str, Any] = {
    "tranDate": (
      posting_date.isoformat() if isinstance(posting_date, date) else str(posting_date)
    ),
    "line": {
      "items": [
        _build_line(session, li, connection_id=connection_id)
        for li in entry.get("line_items") or []
      ]
    },
  }
  if entry.get("memo"):
    body["memo"] = str(entry["memo"])
  if subsidiary_id:
    body["subsidiary"] = {"id": str(subsidiary_id)}
  for name, value in (journal_fields or {}).items():
    body[name] = {"id": value}
  for line in body["line"]["items"]:
    for name, value in (line_fields or {}).items():
      line[name] = {"id": value}
  return body


def _error_payload(
  exc: NetSuiteError | NetSuiteAuthError, *, event_id: str, entry_id: str
) -> dict[str, Any]:
  if isinstance(exc, NetSuiteAuthError):
    code = "netsuite_auth_error"
  elif isinstance(exc, NetSuiteUnavailableError):
    code = "netsuite_transport_error"
  else:
    code = "netsuite_validation_error"
  return {
    "code": code,
    "message": str(exc),
    "netsuite_error_code": getattr(exc, "code", None),
    "netsuite_response_at": datetime.now(UTC).isoformat(),
    "event_id": event_id,
    "request_id": journal_external_id(entry_id),
  }


class SubsidiaryRequiredError(NetSuiteError):
  """A OneWorld account with several subsidiaries, and a connection that
  names none: a journal belongs to exactly one, and guessing could post the
  entry to the wrong books."""


def _asks_for_subsidiary(exc: NetSuiteRequestError) -> bool:
  return exc.code == "FIELD_PARAM_REQD" and "subsidiary" in str(exc).lower()


def only_subsidiary(client: NetSuiteClient) -> str | None:
  """The account's only active, non-elimination subsidiary, for a journal
  NetSuite refused for want of one (a OneWorld account asks even when it has
  a single subsidiary). None when the subsidiary table can't be read or is
  empty; `SubsidiaryRequiredError` when there are several to choose from."""
  try:
    rows = client.suiteql(queries.subsidiaries())
  except NetSuiteRequestError as exc:
    logger.info(f"No subsidiary table ({exc.code}) to pick a journal's from")
    return None
  candidates = sorted(
    str(r.get("id"))
    for r in rows
    if r.get("iselimination") != "T" and r.get("isinactive") != "T"
  )
  if len(candidates) > 1:
    raise SubsidiaryRequiredError(
      f"NetSuite needs a subsidiary on each journal and the account has "
      f"{len(candidates)} ({', '.join(candidates)}); set subsidiary_id on the "
      "connection to say which one its journals belong to.",
      code="netsuite_subsidiary_required",
    )
  return candidates[0] if candidates else None


def _client_for(
  clients: dict[str, Any] | None,
  connection_id: str,
  account_id: str,
  stored_credentials: Mapping[str, Any],
) -> NetSuiteClient:
  """The run's client for this connection, built once. A credential
  NetSuite already refused this run is raised again, without asking."""
  cached = clients.get(connection_id) if clients is not None else None
  if isinstance(cached, NetSuiteAuthError):
    raise cached.with_traceback(None)
  if isinstance(cached, NetSuiteClient):
    return cached
  client = NetSuiteClient(
    credential_source_for(account_id, stored_credentials, connection_id=connection_id)
  )
  if clients is not None:
    clients[connection_id] = client
  return client


def post_event_to_netsuite(
  session: Session,
  event: Event,
  *,
  account_id: str,
  stored_credentials: Mapping[str, Any],
  connection_id: str,
  entry_ids: list[str] | None = None,
  clients: dict[str, Any] | None = None,
) -> dict[str, str]:
  """Post the event's unpublished draft entries to NetSuite, one journal each.

  Returns entry_id → the journal's internal id for the entries this call
  posted. Every entry is built (accounts resolved, amounts validated) before
  the first request, so a mapping error publishes nothing. A refusal
  mid-batch raises `NetSuiteWritebackError` with ``published`` holding the
  entries that landed first; the caller must record them.

  ``clients`` is the caller's per-run cache keyed by connection id: close
  passes one for the whole run, so one client (and one M2M token) serves
  every entry, and a refused credential fails the rest without a request.
  """
  already = published_entry_ids(event.metadata_)
  pending = [
    (entry_id, entry)
    for entry_id, entry in _draft_entries(session, str(event.id), entry_ids)
    if entry_id not in already
  ]
  if not pending:
    return {}

  subsidiary_id = sync_settings(stored_credentials)["subsidiary_id"] or None
  journal_fields, line_fields = field_defaults(stored_credentials)
  built = [
    (
      entry_id,
      build_journal_entry(
        session,
        entry,
        connection_id=connection_id,
        subsidiary_id=subsidiary_id,
        journal_fields=journal_fields,
        line_fields=line_fields,
      ),
    )
    for entry_id, entry in pending
  ]

  try:
    client = _client_for(clients, connection_id, account_id, stored_credentials)
  except NetSuiteAuthError as exc:
    raise NetSuiteWritebackError(
      _error_payload(exc, event_id=str(event.id), entry_id=built[0][0])
    ) from exc
  try:
    return _upsert_all(
      client, event, built, connection_id=connection_id, clients=clients
    )
  finally:
    if clients is None:
      client.close()


def _upsert_all(
  client: NetSuiteClient,
  event: Event,
  built: list[tuple[str, dict[str, Any]]],
  *,
  connection_id: str,
  clients: dict[str, Any] | None,
) -> dict[str, str]:
  published: dict[str, str] = {}
  known = f"{connection_id}#subsidiary"
  subsidiary = clients.get(known) if clients is not None else None
  for entry_id, body in built:
    external_id = journal_external_id(entry_id)
    try:
      if subsidiary and "subsidiary" not in body:
        body["subsidiary"] = {"id": subsidiary}
      try:
        internal_id = client.upsert_record(
          RECORD_TYPE, external_id, body, replace=_REPLACED_SUBLISTS
        )
      except NetSuiteRequestError as exc:
        # A refused PUT writes nothing, so it can be sent again.
        if "subsidiary" in body or not _asks_for_subsidiary(exc):
          raise
        subsidiary = only_subsidiary(client)
        if not subsidiary:
          raise
        if clients is not None:
          clients[known] = subsidiary
        body["subsidiary"] = {"id": subsidiary}
        internal_id = client.upsert_record(
          RECORD_TYPE, external_id, body, replace=_REPLACED_SUBLISTS
        )
      if not internal_id:
        # No Location header: read the id back by the external id just set.
        internal_id = str(
          client.get_record(RECORD_TYPE, f"eid:{external_id}").get("id") or ""
        )
    except (NetSuiteError, NetSuiteAuthError) as exc:
      if isinstance(exc, NetSuiteAuthError) and clients is not None:
        # The rest of the run fails without asking NetSuite again.
        clients[connection_id] = exc
      logger.warning(
        f"NetSuite rejected journal entry for event {event.id} "
        f"(external id {external_id}): {exc}"
      )
      error = NetSuiteWritebackError(
        _error_payload(exc, event_id=str(event.id), entry_id=entry_id)
      )
      error.published = published
      raise error from exc
    if not internal_id:
      error = NetSuiteWritebackError(
        {
          "code": "netsuite_no_id_returned",
          "message": (
            f"NetSuite accepted journal {external_id} but returned no id, "
            "and reading it back found none."
          ),
          "event_id": str(event.id),
          "request_id": external_id,
        }
      )
      error.published = published
      raise error
    published[entry_id] = internal_id
  return published
