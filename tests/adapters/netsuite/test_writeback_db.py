"""NetSuite write-back against a real database and the fake NetSuite.

A draft entry publishes as a ``journalentry`` upserted by an external id made
from the entry id, so a retry updates the journal it made. The journal's
internal id is recorded per entry, the next NetSuite sync recognises the copy
it brings back, a journal deleted or voided there is retracted on the event
that wrote it, and QuickBooks' own paths never read those ids as theirs.
Every account, amount and id here is synthetic.
"""

from __future__ import annotations

import json
import os
import uuid
from datetime import UTC, date, datetime
from unittest.mock import MagicMock, patch
from urllib.parse import parse_qs

import httpx
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

import robosystems.models.extensions  # noqa: F401  (register models on ExtensionsBase)
from robosystems.adapters.netsuite import queries
from robosystems.adapters.netsuite.client import NetSuiteClient, TbaCredentials
from robosystems.adapters.netsuite.pipeline.changes import (
  ChangePlan,
  apply_changes,
)
from robosystems.adapters.netsuite.writeback import (
  NetSuiteWritebackError,
  journal_external_id,
  post_event_to_netsuite,
)
from robosystems.adapters.quickbooks.pipeline.cdc import _published
from robosystems.models.api.event_block import ExecuteEventBlockRequest
from robosystems.models.extensions.element import Element
from robosystems.models.extensions.roboledger.entry import Entry
from robosystems.models.extensions.roboledger.event import Event
from robosystems.models.extensions.roboledger.line_item import LineItem
from robosystems.operations.event_block.commands import execute_event_block
from robosystems.operations.extensions.loader import OLTPLoader
from tests.adapters.netsuite.conftest import ACCOUNT_ID
from tests.adapters.netsuite.fake_netsuite import FakeNetSuite, invalid_login
from tests.ledger_entity import PARENT_ENTITY_ID, seed_parent_entity
from tests.tenant_schema import claim_tenant_schema, release_tenant_schema

pytestmark = pytest.mark.unit

GRAPH_ID = "kg_test"
CONN = "conn_ns"
OTHER_CONN = "conn_ns_other"
CASH, RENT = "135", "560"
_JOURNALS = "/services/rest/record/v1/journalentry"
_STORED = {"credential_source": "env", "sync_config": {}}


@pytest.fixture()
def db():
  url = os.environ.get("TEST_DATABASE_URL")
  if not url:
    pytest.skip("TEST_DATABASE_URL not configured")
  schema = f"ext_nswb_{uuid.uuid4().hex[:12]}"
  engine = create_engine(url)
  with engine.begin() as conn:
    claim_tenant_schema(conn, schema)
  session = sessionmaker(bind=engine)()
  session.execute(text(f'SET search_path TO "{schema}"'))
  seed_parent_entity(session)
  session.commit()
  session.execute(text(f'SET search_path TO "{schema}"'))
  try:
    yield session
  finally:
    session.rollback()
    session.close()
    with engine.begin() as conn:
      release_tenant_schema(conn, schema)
    engine.dispose()


@pytest.fixture
def ns_client(fake: FakeNetSuite, tba_credentials: TbaCredentials):
  with NetSuiteClient(
    tba_credentials, http=fake.client(), sleep=lambda _s: None, max_attempts=2
  ) as client:
    yield client


@pytest.fixture
def clients(ns_client: NetSuiteClient) -> dict:
  return {CONN: ns_client}


def _element(db, ext: str, name: str, *, source="netsuite", connection=CONN) -> str:
  element = Element(
    name=name,
    code=ext,
    external_id=ext,
    external_source=source,
    connection_id=connection,
    created_by="t",
  )
  db.add(element)
  db.flush()
  return str(element.id)


def _accounts(db) -> dict[str, str]:
  return {CASH: _element(db, CASH, "Checking"), RENT: _element(db, RENT, "Rent")}


def _event(db, metadata: dict | None = None) -> Event:
  event = Event(
    entity_id=PARENT_ENTITY_ID,
    event_type="journal_entry_recorded",
    event_category="adjustment",
    occurred_at=datetime(2026, 7, 15, tzinfo=UTC),
    source="manual",
    status="committed",
    created_by="usr_test",
    metadata_=metadata or {"connection_id": CONN},
  )
  db.add(event)
  db.flush()
  return event


def _entry(
  db,
  event: Event,
  lines: list[tuple[str, int, int]],
  *,
  memo: str = "July rent",
  posting_date: date = date(2026, 7, 15),
) -> Entry:
  entry = Entry(
    entity_id=PARENT_ENTITY_ID,
    posting_date=posting_date,
    status="draft",
    memo=memo,
    created_by="usr_test",
    triggered_by_event_id=event.id,
  )
  db.add(entry)
  db.flush()
  db.add_all(
    [
      LineItem(
        entry_id=entry.id,
        element_id=element_id,
        debit_amount=debit,
        credit_amount=credit,
        line_order=order,
        description=f"line {order}",
      )
      for order, (element_id, debit, credit) in enumerate(lines, start=1)
    ]
  )
  db.flush()
  return entry


def _rent(db, ids, event: Event, cents: int = 125_050, **kwargs) -> Entry:
  return _entry(db, event, [(ids[RENT], cents, 0), (ids[CASH], 0, cents)], **kwargs)


def _publish(db, event: Event, clients: dict | None, **kwargs) -> dict[str, str]:
  return post_event_to_netsuite(
    db,
    event,
    account_id=ACCOUNT_ID,
    stored_credentials=kwargs.pop("stored", _STORED),
    connection_id=CONN,
    clients=clients,
    **kwargs,
  )


def _puts(fake: FakeNetSuite) -> list[httpx.Request]:
  return [r for r in fake.calls(_JOURNALS) if r.method == "PUT"]


def test_a_draft_entry_publishes_as_a_journal_upserted_by_its_entry_id(
  db, fake, clients
):
  ids = _accounts(db)
  event = _event(db)
  entry = _rent(db, ids, event)

  published = _publish(db, event, clients)

  (put,) = _puts(fake)
  external_id = journal_external_id(str(entry.id))
  assert put.url.path == f"{_JOURNALS}/eid:{external_id}"
  assert parse_qs(put.url.query.decode()) == {"replace": ["line"]}
  assert json.loads(put.content) == {
    "tranDate": "2026-07-15",
    "memo": "July rent",
    "line": {
      "items": [
        {"account": {"id": RENT}, "debit": 1250.5, "memo": "line 1"},
        {"account": {"id": CASH}, "credit": 1250.5, "memo": "line 2"},
      ]
    },
  }
  ((_type, internal_id),) = [k for k in fake.records if k[0] == "journalentry"]
  assert published == {str(entry.id): internal_id}


def test_the_connections_subsidiary_is_sent_when_it_names_one(db, fake, clients):
  ids = _accounts(db)
  event = _event(db)
  _rent(db, ids, event)

  _publish(
    db,
    event,
    clients,
    stored={"credential_source": "env", "sync_config": {"subsidiary_id": "3"}},
  )

  (put,) = _puts(fake)
  assert json.loads(put.content)["subsidiary"] == {"id": "3"}


def test_the_connections_field_defaults_go_on_the_journal_and_every_line(
  db, fake, clients
):
  """An account that makes a segment mandatory gets the connection's value
  for it, as a list reference, on the journal and on each line."""
  fake.required_fields["journalentry"] = ("cseg_region",)
  ids = _accounts(db)
  event = _event(db)
  _rent(db, ids, event)

  _publish(
    db,
    event,
    clients,
    stored={
      "credential_source": "env",
      "sync_config": {
        "journal_fields": {"cseg_region": "4"},
        "line_fields": {"cseg_region": "4", "department": "12"},
      },
    },
  )

  (put,) = _puts(fake)
  body = json.loads(put.content)
  assert body["cseg_region"] == {"id": "4"}
  assert [
    (line["account"], line["cseg_region"], line["department"])
    for line in body["line"]["items"]
  ] == [
    ({"id": RENT}, {"id": "4"}, {"id": "12"}),
    ({"id": CASH}, {"id": "4"}, {"id": "12"}),
  ]


def _one_world(fake: FakeNetSuite, *subsidiary_ids: str) -> None:
  """A OneWorld account: every journal needs a subsidiary, even with one."""
  fake.required_fields["journalentry"] = ("subsidiary",)
  fake.suiteql_results[queries.subsidiaries()] = [
    {"id": "1", "iselimination": "F", "isinactive": "F"},
    {"id": "9", "iselimination": "T", "isinactive": "F"},
    *({"id": sid, "iselimination": "F", "isinactive": "F"} for sid in subsidiary_ids),
  ]


def test_a_one_world_account_gets_its_only_subsidiary_on_the_journal(db, fake, clients):
  """NetSuite refuses the first journal for want of a subsidiary; it is sent
  again with the account's only one (elimination subsidiaries don't count),
  and the rest of the run sends it up front."""
  _one_world(fake)
  ids = _accounts(db)
  event = _event(db)
  _rent(db, ids, event)
  later = _event(db)
  _rent(db, ids, later, memo="August rent", posting_date=date(2026, 8, 15))

  _publish(db, event, clients)
  _publish(db, later, clients)

  bodies = [json.loads(put.content) for put in _puts(fake)]
  assert [body.get("subsidiary") for body in bodies] == [
    None,
    {"id": "1"},
    {"id": "1"},
  ]
  journals = [rec for key, rec in fake.records.items() if key[0] == "journalentry"]
  assert [rec["subsidiary"] for rec in journals] == [{"id": "1"}, {"id": "1"}]


def test_a_one_world_account_with_several_subsidiaries_publishes_nothing(
  db, fake, clients
):
  """Picking one of several could post to the wrong books: the connection
  has to name it."""
  _one_world(fake, "2")
  ids = _accounts(db)
  event = _event(db)
  _rent(db, ids, event)

  with pytest.raises(NetSuiteWritebackError) as caught:
    _publish(db, event, clients)

  assert caught.value.payload["netsuite_error_code"] == "netsuite_subsidiary_required"
  assert "subsidiary_id" in caught.value.payload["message"]
  assert caught.value.published == {}
  assert not [key for key in fake.records if key[0] == "journalentry"]


def test_publishing_again_updates_the_same_journal(db, fake, clients):
  """A lost response leaves the entry unrecorded; the retry finds the journal
  by its external id and replaces its lines instead of adding a second one."""
  ids = _accounts(db)
  event = _event(db)
  _rent(db, ids, event)

  first = _publish(db, event, clients)
  again = _publish(db, event, clients)

  assert first == again
  journals = [rec for key, rec in fake.records.items() if key[0] == "journalentry"]
  assert len(journals) == 1
  assert len(journals[0]["line"]["items"]) == 2


def test_entries_already_in_netsuite_are_not_sent_again(db, fake, clients):
  ids = _accounts(db)
  event = _event(db)
  done = _rent(db, ids, event)
  todo = _rent(db, ids, event, cents=300, memo="August rent")
  event.metadata_ = {**event.metadata_, "qb_entry_ids": {str(done.id): "41"}}
  db.flush()

  published = _publish(db, event, clients)

  assert list(published) == [str(todo.id)]
  (put,) = _puts(fake)
  assert put.url.path.endswith(journal_external_id(str(todo.id)))


@pytest.mark.parametrize(
  ("source", "connection", "code"),
  [
    ("quickbooks", CONN, "element_not_netsuite_mapped"),
    ("netsuite", OTHER_CONN, "element_not_on_connection"),
  ],
)
def test_an_account_from_another_ledger_publishes_nothing(
  db, fake, clients, source, connection, code
):
  ids = _accounts(db)
  stranger = _element(db, "99", "Elsewhere", source=source, connection=connection)
  event = _event(db)
  _rent(db, ids, event)
  _entry(db, event, [(stranger, 100, 0), (ids[CASH], 0, 100)])

  with pytest.raises(NetSuiteWritebackError) as caught:
    _publish(db, event, clients)

  assert caught.value.payload["code"] == code
  assert caught.value.published == {}
  assert _puts(fake) == []


def test_a_refusal_mid_batch_keeps_what_landed(db, fake, clients):
  ids = _accounts(db)
  event = _event(db)
  first = _rent(db, ids, event)
  second = _rent(db, ids, event, cents=300, memo="August rent")
  # NetSuite refuses the second journal, as it would one in a closed period.
  fake.fail_next(
    f"{_JOURNALS}/eid:{journal_external_id(str(second.id))}",
    httpx.Response(
      400,
      json={
        "title": "Bad Request",
        "o:errorDetails": [
          {"detail": "The accounting period is closed.", "o:errorCode": "USER_ERROR"}
        ],
      },
    ),
  )

  with pytest.raises(NetSuiteWritebackError) as caught:
    _publish(db, event, clients)

  assert caught.value.payload["code"] == "netsuite_validation_error"
  assert caught.value.payload["netsuite_error_code"] == "USER_ERROR"
  assert list(caught.value.published) == [str(first.id)]


def test_netsuite_unavailable_is_a_transport_error(db, fake, clients):
  ids = _accounts(db)
  event = _event(db)
  _rent(db, ids, event)
  fake.fail_next(_JOURNALS, httpx.Response(503), times=2)

  with pytest.raises(NetSuiteWritebackError) as caught:
    _publish(db, event, clients)

  assert caught.value.payload["code"] == "netsuite_transport_error"
  assert caught.value.published == {}


def test_a_refused_credential_fails_the_rest_of_the_run_without_asking(
  db, fake, clients
):
  ids = _accounts(db)
  first, second = _event(db), _event(db)
  _rent(db, ids, first)
  _rent(db, ids, second)
  fake.fail_next(_JOURNALS, invalid_login(), times=2)

  with pytest.raises(NetSuiteWritebackError) as caught:
    _publish(db, first, clients)
  assert caught.value.payload["code"] == "netsuite_auth_error"
  asked = len(fake.requests)

  with pytest.raises(NetSuiteWritebackError) as again:
    _publish(db, second, clients)
  assert again.value.payload["code"] == "netsuite_auth_error"
  assert len(fake.requests) == asked


def test_an_upsert_without_a_location_reads_the_id_back(db, fake, clients):
  ids = _accounts(db)
  event = _event(db)
  entry = _rent(db, ids, event)
  external_id = journal_external_id(str(entry.id))
  fake.records[("journalentry", "907")] = {"id": "907", "externalId": external_id}
  fake.fail_next(f"{_JOURNALS}/eid:", httpx.Response(204))

  assert _publish(db, event, clients) == {str(entry.id): "907"}


# execute-event-block, the round trip and QuickBooks' deletion path


def _platform(write_policy: str = "qb_authoritative"):
  platform = MagicMock()
  platform.__enter__ = MagicMock(return_value=platform)
  platform.__exit__ = MagicMock(return_value=False)
  connection = MagicMock(
    graph_id=GRAPH_ID,
    entity_id=PARENT_ENTITY_ID,
    keeps_books=True,
    write_policy=write_policy,
    provider="netsuite",
    realm_id=ACCOUNT_ID,
  )
  credentials = MagicMock()
  credentials.get_credentials.return_value = _STORED
  return (
    patch("robosystems.database.SessionFactory", return_value=platform),
    patch(
      "robosystems.models.core.connection.connection.Connection.get_by_id",
      return_value=connection,
    ),
    patch(
      "robosystems.models.core.connection.connection_credentials."
      "ConnectionCredentials.get_by_connection_id",
      return_value=credentials,
    ),
  )


def _execute(db, event: Event, clients: dict, write_policy: str = "qb_authoritative"):
  factory, get_connection, get_credentials = _platform(write_policy)
  with factory, get_connection, get_credentials:
    return execute_event_block(
      db,
      ExecuteEventBlockRequest(event_id=str(event.id), connection_id=CONN),
      "usr_test",
      graph_id=GRAPH_ID,
      acquire_period_fence=False,
      qb_clients=clients,
    )


def test_execute_publishes_records_the_ids_and_fulfils_the_event(db, fake, clients):
  ids = _accounts(db)
  event = _event(db)
  entry = _rent(db, ids, event)

  result = _execute(db, event, clients)

  ((_type, internal_id),) = [k for k in fake.records if k[0] == "journalentry"]
  db.refresh(event)
  db.refresh(entry)
  assert result.qb_error is None
  assert result.qb_entry_ids == {str(entry.id): internal_id}
  assert event.status == "fulfilled"
  assert entry.status == "posted"
  assert event.metadata_["qb_external_id"] == internal_id
  assert event.metadata_["published_to"] == "netsuite"
  assert event.metadata_["routed_via"]["connection_id"] == CONN


def test_execute_on_a_shadow_connection_writes_nothing(db, fake, clients):
  ids = _accounts(db)
  event = _event(db)
  _rent(db, ids, event)

  result = _execute(db, event, clients, write_policy="shadow")

  assert result.status == "committed"
  assert fake.requests == []


def test_execute_stamps_a_refusal_and_keeps_the_drafts(db, fake, clients):
  ids = _accounts(db)
  event = _event(db)
  entry = _rent(db, ids, event)
  fake.fail_next(_JOURNALS, invalid_login(), times=2)

  result = _execute(db, event, clients)

  db.refresh(event)
  db.refresh(entry)
  assert result.qb_error is not None
  assert result.qb_error["code"] == "netsuite_auth_error"
  assert event.metadata_["last_outbound_error"]["code"] == "netsuite_auth_error"
  assert event.status == "committed"
  assert entry.status == "draft"


def _ns_sync(db, internal_id: str, cents: int, *, connection: str = CONN):
  data = {
    "transactions": [
      {
        "external_id": internal_id,
        "type": "Journal",
        "amount": cents,
        "date": date(2026, 7, 15),
        "description": "July rent",
      }
    ],
    "entries": [
      {
        "external_id": internal_id,
        "external_transaction_id": internal_id,
        "type": "standard",
        "posting_date": date(2026, 7, 15),
        "memo": "July rent",
      }
    ],
    "line_items": [
      {
        "entry_external_id": internal_id,
        "element_external_id": RENT,
        "debit_amount": cents,
        "credit_amount": 0,
        "line_order": 1,
      },
      {
        "entry_external_id": internal_id,
        "element_external_id": CASH,
        "debit_amount": 0,
        "credit_amount": cents,
        "line_order": 2,
      },
    ],
  }
  return OLTPLoader()._capture_transactions_as_events(
    db,
    data,
    source="netsuite",
    connection_id=connection,
    created_by="sync",
    now=datetime.now(UTC),
  )


def test_the_next_sync_recognises_the_journal_and_flags_an_edit(db, fake, clients):
  ids = _accounts(db)
  event = _event(db)
  _rent(db, ids, event)
  _execute(db, event, clients)
  ((_type, internal_id),) = [k for k in fake.records if k[0] == "journalentry"]

  same = _ns_sync(db, internal_id, 125_050)
  assert (same.cross_source_matched, same.inserted, same.drift_detected) == (1, 0, 0)

  edited = _ns_sync(db, internal_id, 130_000)
  db.refresh(event)
  assert (edited.cross_source_matched, edited.inserted) == (1, 0)
  assert edited.drift_detected == 1
  assert event.payload_drift is True


def test_another_netsuite_accounts_id_is_not_a_round_trip(db, fake, clients):
  """Internal ids are unique only within one account."""
  ids = _accounts(db)
  event = _event(db)
  _rent(db, ids, event)
  _execute(db, event, clients)
  ((_type, internal_id),) = [k for k in fake.records if k[0] == "journalentry"]

  other = _ns_sync(db, internal_id, 125_050, connection=OTHER_CONN)

  assert other.cross_source_matched == 0


def test_quickbooks_paths_never_read_netsuite_ids(db, fake, clients):
  ids = _accounts(db)
  event = _event(db)
  _rent(db, ids, event)
  _execute(db, event, clients)
  db.flush()

  # QuickBooks' deletion path lists the events it published; this is not one.
  assert str(event.id) not in {str(e.id) for e in _published(db)}


# A written-back journal deleted or voided in NetSuite


def _deleted_in_netsuite(internal_id: str, *, void: bool = False) -> ChangePlan:
  if void:
    return ChangePlan(
      mode="modified",
      voids=[{"id": internal_id, "type": "Journal", "reversed": False}],
    )
  return ChangePlan(
    mode="modified",
    deletions=[{"id": internal_id, "type": "JOURNALENTRY", "deleted_at": "x"}],
  )


@pytest.mark.parametrize("void", [False, True])
def test_a_written_back_journal_removed_in_netsuite_is_flagged_on_its_event(
  db, fake, clients, void
):
  ids = _accounts(db)
  event = _event(db)
  _rent(db, ids, event)
  _execute(db, event, clients)
  ((_type, internal_id),) = [k for k in fake.records if k[0] == "journalentry"]

  applied = apply_changes(
    db, _deleted_in_netsuite(internal_id, void=void), connection_id=CONN
  )

  db.refresh(event)
  assert (applied.published_deleted, applied.flagged, applied.unmatched) == (1, 1, 0)
  assert event.payload_drift is True
  drift = event.metadata_["drift_payload"]
  assert drift["entries"] == []
  assert drift["published_entry_deleted"] is True
  assert drift["source_removed_transaction_ids"] == [internal_id]
  assert drift.get("voided_upstream" if void else "deleted_upstream") is True

  again = apply_changes(
    db, _deleted_in_netsuite(internal_id, void=void), connection_id=CONN
  )
  assert (again.published_deleted, again.already_applied) == (0, 1)


def test_another_connections_deletion_leaves_the_event_alone(db, fake, clients):
  ids = _accounts(db)
  event = _event(db)
  _rent(db, ids, event)
  _execute(db, event, clients)
  ((_type, internal_id),) = [k for k in fake.records if k[0] == "journalentry"]

  applied = apply_changes(
    db, _deleted_in_netsuite(internal_id), connection_id=OTHER_CONN
  )

  db.refresh(event)
  assert (applied.published_deleted, applied.unmatched) == (0, 1)
  assert not event.payload_drift
