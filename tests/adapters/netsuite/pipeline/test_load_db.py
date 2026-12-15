"""The NetSuite sync end to end, against real Postgres.

The synthetic books are read through the fake account, built by the dbt
project and loaded by the generic loader into a real tenant schema, as
source ``netsuite``. Pinned: accounts land as ``ns:`` elements, every
posting transaction commits and posts balanced lines, a re-sync of the same
versions writes nothing, and a void or deletion retracts its event once.
"""

from __future__ import annotations

import os
import uuid
from contextlib import contextmanager

import pytest
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.orm import Session, sessionmaker

import robosystems.models.extensions  # noqa: F401  (register models on ExtensionsBase)
from robosystems.adapters.netsuite.pipeline.changes import (
  ChangePlan,
  apply_changes,
)
from robosystems.models.extensions import Entity
from robosystems.models.extensions.element import Element
from robosystems.models.extensions.roboledger import Agent
from robosystems.models.extensions.roboledger.entry import Entry
from robosystems.models.extensions.roboledger.event import Event
from robosystems.models.extensions.roboledger.line_item import LineItem
from robosystems.operations.extensions.loader import OLTPLoader
from tests.ledger_entity import PARENT_ENTITY_ID, seed_parent_entity_on
from tests.tenant_schema import claim_tenant_schema, release_tenant_schema

pytestmark = pytest.mark.unit

CONN = "conn_ns"


@pytest.fixture()
def tenant(monkeypatch):
  url = os.environ.get("TEST_DATABASE_URL")
  if not url:
    pytest.skip("TEST_DATABASE_URL not configured")
  schema = f"ext_ns_{uuid.uuid4().hex[:12]}"
  engine = create_engine(url)
  with engine.begin() as conn:
    claim_tenant_schema(conn, schema)
    conn.execute(text(f'SET search_path TO "{schema}"'))
    seed_parent_entity_on(conn)
  factory = sessionmaker(bind=engine)

  @contextmanager
  def tenant_session(_graph_id, **_kwargs):
    session = factory()
    session.execute(text(f'SET search_path TO "{schema}"'))
    try:
      yield session
      session.commit()
    except BaseException:
      session.rollback()
      raise
    finally:
      session.close()

  monkeypatch.setattr("robosystems.db.extensions.extensions_session", tenant_session)
  monkeypatch.setattr("robosystems.db.extensions.ensure_tenant_schema", lambda g: False)
  # The platform's connection registry is out of scope here: step 4 registers
  # the provider, and the event source check then finds the connection.
  monkeypatch.setattr(
    "robosystems.operations.event_block.commands._validate_event_source",
    lambda source, graph_id: None,
  )
  monkeypatch.setattr(
    "robosystems.operations.event_block.commands._validate_routed_connection",
    lambda metadata, graph_id: None,
  )
  try:
    yield tenant_session
  finally:
    with engine.begin() as conn:
      release_tenant_schema(conn, schema)
    engine.dispose()


def _sync(duckdb_path, *, baseline: bool = True, full_rebuild: bool = False):
  return OLTPLoader().load(
    "kg_test",
    "netsuite",
    CONN,
    duckdb_path,
    "sync",
    full_rebuild=full_rebuild,
    baseline=baseline,
  )


def _events(session: Session) -> dict[str, Event]:
  return {
    str(e.external_id): e
    for e in session.scalars(select(Event).where(Event.source == "netsuite"))
  }


class TestFirstSync:
  def test_the_books_land_posted_and_balanced(self, tenant, books, extract, build):
    extract(full_rebuild=True)
    result = _sync(build())

    assert result.elements == 6
    assert result.events_captured == 5
    assert result.events_handler_dispatched == 5
    assert result.events_dispatch_failed == 0
    assert result.agents_inserted == 4

    with tenant("kg_test") as s:
      qnames = set(
        s.scalars(select(Element.qname).where(Element.external_source == "netsuite"))
      )
      assert qnames == {
        "ns:1000",
        "ns:1100",
        "ns:2000",
        "ns:3000",
        "ns:4000",
        "ns:6000",
      }
      sources = set(
        s.scalars(select(Element.source).where(Element.external_source == "netsuite"))
      )
      assert sources == {"netsuite"}

      events = _events(s)
      assert sorted(events) == ["100", "101", "102", "104", "106"]
      # The handler sets its own outcome: a posted journal is fulfilled.
      assert {e.status for e in events.values()} <= {"committed", "fulfilled"}
      invoice = events["100"]
      assert invoice.event_type == "invoice_issued"
      assert invoice.amount == 50000
      customer = s.get(Agent, invoice.agent_id)
      assert customer is not None and customer.name == "Example Customer Co"

      posted = s.scalars(select(Entry).where(Entry.status == "posted")).all()
      assert len(posted) == 5
      debits, credits = s.execute(
        select(func.sum(LineItem.debit_amount), func.sum(LineItem.credit_amount))
      ).one()
      assert debits == credits == 50000 + 20000 + 5000 + 50000 + 7500

      entity = s.get(Entity, PARENT_ENTITY_ID)
      assert entity is not None and entity.name == "Example Holdings"

  def test_a_resync_of_the_same_versions_writes_nothing(
    self, tenant, books, extract, build
  ):
    extract(full_rebuild=True)
    duckdb_path = build()
    _sync(duckdb_path)
    again = _sync(duckdb_path)
    assert again.events_captured == 0
    assert again.events_skipped_same_sync_token == 5
    assert again.events_drift_detected == 0


class TestChanges:
  def test_a_void_and_a_deletion_retract_once(self, tenant, books, extract, build):
    extract(full_rebuild=True)
    _sync(build())
    plan = ChangePlan(
      mode="modified",
      deletions=[{"id": "102", "type": "JOURNALENTRY", "deleted_at": "x"}],
      voids=[
        {"id": "104", "type": "CustPymt", "last_modified": "y", "reversed": False},
        # Voided by a reversing journal: its reversal is its own transaction.
        {"id": "106", "type": "CustInvc", "last_modified": "z", "reversed": True},
        # Never synced.
        {"id": "999", "type": "CustInvc", "last_modified": "z", "reversed": False},
      ],
    )
    with tenant("kg_test") as s:
      first = apply_changes(s, plan)
    assert (first.flagged, first.unmatched, first.reversed_upstream) == (2, 1, 1)

    with tenant("kg_test") as s:
      events = _events(s)
      deleted = events["102"].metadata_["drift_payload"]
      assert deleted["deleted_upstream"] is True
      assert deleted["entries"] == []
      voided = events["104"].metadata_["drift_payload"]
      assert voided["voided_upstream"] is True
      assert events["104"].payload_drift is True
      assert events["106"].payload_drift is not True
      again = apply_changes(s, plan)
    assert (again.flagged, again.already_applied) == (0, 2)

  def test_an_unposted_event_is_voided(self, tenant, books, extract, build):
    extract(full_rebuild=True)
    _sync(build())
    with tenant("kg_test") as s:
      event = _events(s)["104"]
      event.status = "captured"
    plan = ChangePlan(mode="modified", deletions=[{"id": "104", "type": "x"}])
    with tenant("kg_test") as s:
      applied = apply_changes(s, plan)
      assert applied.voided == 1
      event = _events(s)["104"]
      assert event.status == "voided"
      assert event.metadata_["void_reason"] == "deleted_in_netsuite"
