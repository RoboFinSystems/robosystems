"""Unit tests for the graph-side effects of a connection lifecycle event:
``sever_synced_chart`` (the cutover stamp) and ``purge_bank_feed`` (the
bank-feed deletion protocol)."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from sqlalchemy.dialects import postgresql

from robosystems.operations.roboledger.commands.connections import (
  BANK_FEED_PAYLOAD_KEYS,
  SEVERABLE_SOURCES,
  purge_bank_feed,
  sever_synced_chart,
)


def _compiled(statement) -> str:
  return str(
    statement.compile(
      dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
    )
  )


@pytest.mark.unit
class TestSeverSyncedChart:
  def test_only_synced_ledgers_are_severable(self) -> None:
    # NetSuite (adapters/netsuite) is a synced ledger too.
    assert frozenset({"quickbooks", "netsuite"}) == SEVERABLE_SOURCES
    session = MagicMock()
    with pytest.raises(ValueError, match="cannot be severed"):
      sever_synced_chart(session, "conn_1", source="mercury")
    session.execute.assert_not_called()

  def test_stamps_only_this_connections_quickbooks_elements(self) -> None:
    session = MagicMock()
    session.execute.return_value.rowcount = 29

    stamped = sever_synced_chart(session, "conn_1")

    assert stamped == 29
    elements, entities = (c.args[0] for c in session.execute.call_args_list)
    # The entity rows the connection described are let go with its chart.
    released = _compiled(entities)
    assert released.startswith("UPDATE entities SET connection_id=NULL")
    assert released.endswith("WHERE entities.connection_id = 'conn_1'")
    sql = _compiled(elements)
    assert sql.startswith("UPDATE elements SET")
    assert "source='native'" in sql
    assert "external_source=NULL" in sql
    assert "connection_id=NULL" in sql
    assert "external_id=NULL" in sql
    assert "elements.external_source = 'quickbooks'" in sql
    assert "elements.connection_id = 'conn_1'" in sql
    # The qname is deliberately kept — nothing else is touched.
    assert "qname" not in sql
    assert "taxonomy_id" not in sql

  def test_missing_rowcount_reads_as_zero(self) -> None:
    session = MagicMock()
    session.execute.return_value.rowcount = None
    assert sever_synced_chart(session, "conn_1") == 0


# ---------------------------------------------------------------------------
# purge_bank_feed — the disconnect half of a bank-feed connection
# ---------------------------------------------------------------------------


class _PurgeSession:
  """Answers the purge's reads in order: feed events, the unposted events that
  still own ledger rows (read only when there are unposted events), referenced
  agent ids, feed agents, linked elements. Records every statement it
  executes."""

  def __init__(self, events, referenced, agents, elements, owners=None):
    self._events = events
    self._reads = [events, *([owners] if owners is not None else [])]
    self._reads += [referenced, agents, elements]
    self.statements = []
    self.flushes = 0

  def execute(self, statement):
    self.statements.append(statement)
    result = MagicMock()
    sql = _compiled(statement)
    if sql.startswith("SET LOCAL"):
      return result
    if sql.startswith("DELETE FROM events"):
      # The status predicate is the database's to apply; under the lock it
      # matches what the purge read.
      result.scalars.return_value = [
        e.id
        for e in self._events
        if f"'{e.id}'" in sql and e.status in ("captured", "classified", "voided")
      ]
      return result
    if sql.startswith("DELETE"):
      result.rowcount = 0
      return result
    rows = self._reads.pop(0)
    result.scalars.return_value.all.return_value = rows
    result.all.return_value = rows
    return result

  def flush(self):
    self.flushes += 1


def _event(
  id, status, metadata, agent_id=None, external_url="https://app.mercury.com/t"
):
  return SimpleNamespace(
    id=id,
    status=status,
    metadata_=metadata,
    agent_id=agent_id,
    external_url=external_url,
  )


@pytest.mark.unit
class TestPurgeBankFeed:
  def test_deletes_unposted_scrubs_posted_and_unlinks(self):
    captured = _event("evt_c", "captured", {"bank_description": "x"})
    classified = _event("evt_k", "classified", {"note": "n"})
    posted = _event(
      "evt_p",
      "fulfilled",
      {
        "connection_id": "conn_1",
        "classified_element_id": "elem_x",
        "counterparty_name": "Stripe",
        "gl_allocations": [{"gl_code_name": "500"}],
        "dashboard_link": "https://app.mercury.com/t",
      },
      agent_id="agt_keep",
    )
    clean = _event("evt_q", "committed", {"connection_id": "conn_1"}, external_url=None)
    agent_keep = SimpleNamespace(id="agt_keep")
    agent_drop = SimpleNamespace(id="agt_drop")
    created = SimpleNamespace(
      metadata_={"bank_feed": {"provider": "mercury", "account_id": "a1"}, "other": 1},
      external_source="mercury",
      external_id="a1",
      connection_id="conn_1",
    )
    linked = SimpleNamespace(
      metadata_={"bank_feed": {"provider": "mercury", "account_id": "a2"}},
      external_source="quickbooks",
      external_id="qb_9",
      connection_id="conn_qb",
    )
    session = _PurgeSession(
      [captured, classified, posted, clean],
      [("agt_keep",)],
      [agent_keep, agent_drop],
      [created, linked],
      owners=[],
    )

    purged = purge_bank_feed(session, source="mercury", connection_id="conn_1")

    assert purged == {
      "events_deleted": 2,
      "drafts_deleted": 0,
      "events_scrubbed": 1,
      "agents_deleted": 1,
      "accounts_unlinked": 2,
    }
    # The posted event keeps its accounting keys and loses the payload ones.
    assert posted.metadata_ == {
      "connection_id": "conn_1",
      "classified_element_id": "elem_x",
    }
    assert posted.external_url is None
    assert clean.metadata_ == {"connection_id": "conn_1"}
    # Elements: the link goes; provenance goes only on the row the feed created.
    assert created.metadata_ == {"other": 1}
    assert created.external_source is None and created.external_id is None
    assert created.connection_id is None
    assert "bank_feed" not in linked.metadata_
    assert linked.external_source == "quickbooks" and linked.external_id == "qb_9"
    selects = [
      _compiled(s) for s in session.statements if _compiled(s).startswith("SELECT")
    ]
    # Every read is scoped to this connection, never to the provider alone.
    assert "events.source = 'mercury'" in selects[0]
    # The feed's lines are locked when read, in the order every batch lock
    # over events takes them.
    assert selects[0].endswith("ORDER BY events.id FOR UPDATE")
    assert "(events.metadata ->> 'connection_id') = 'conn_1'" in selects[0]
    assert "'bank_feed'" in selects[4] and "'provider') = 'mercury'" in selects[4]
    assert "'connection_id') = 'conn_1'" in selects[4]
    deletes = [
      _compiled(s) for s in session.statements if _compiled(s).startswith("DELETE")
    ]
    assert any("event_dimensions" in d for d in deletes)
    # Their leftover drafts and unposted transactions go before they do.
    assert deletes[0].startswith("DELETE FROM entries")
    assert "entries.status = 'draft'" in deletes[0]
    assert deletes[1].startswith("DELETE FROM transactions")
    assert any(
      "FROM events" in d
      and "'evt_c'" in d
      and "'evt_k'" in d
      and "events.status IN ('captured', 'classified', 'voided')" in d
      for d in deletes
    )
    assert any(
      "FROM agents" in d and "'agt_drop'" in d and "'agt_keep'" not in d
      for d in deletes
    )
    assert session.flushes == 3

  def test_nested_payloads_are_scrubbed_too(self):
    from robosystems.operations.roboledger.commands.connections import (
      scrub_payload_keys,
    )

    metadata = {
      "connection_id": "conn_1",
      "classified_element_id": "elem_x",
      "transaction_id": "t1",
      "drift_payload": {
        "transaction_id": "t1",
        "bank_description": "PRIVATE",
        "source_amount": -1500,
        "line_items": [{"element_id": "elem_x", "debit_amount": 1500}],
        "legs": ["a", "b"],
      },
      "reconciliation_history": [
        {"disposition": "catch_up", "prior_dispatch_state": {"account_id": "acc"}}
      ],
      "rekeyed_from": [{"external_id": "plaid_txn_old"}],
    }
    assert scrub_payload_keys(metadata) == {
      "connection_id": "conn_1",
      "classified_element_id": "elem_x",
      "drift_payload": {
        "source_amount": -1500,
        "line_items": [{"element_id": "elem_x", "debit_amount": 1500}],
      },
      "reconciliation_history": [
        {"disposition": "catch_up", "prior_dispatch_state": {}}
      ],
    }

  def test_a_sibling_connections_rows_are_never_read(self):
    """The queries carry the connection scope, so a second live feed on the
    same graph (should the create path ever allow one) is untouched."""
    session = _PurgeSession([], [], [], [])
    purge_bank_feed(session, source="mercury", connection_id="conn_other")
    selects = [
      _compiled(s) for s in session.statements if _compiled(s).startswith("SELECT")
    ]
    assert all("conn_1" not in sql for sql in selects)
    assert "(events.metadata ->> 'connection_id') = 'conn_other'" in selects[0]
    assert "'connection_id') = 'conn_other'" in selects[3]

  def test_nothing_to_purge(self):
    session = _PurgeSession([], [], [], [])
    assert purge_bank_feed(session, source="mercury", connection_id="conn_1") == {
      "events_deleted": 0,
      "drafts_deleted": 0,
      "events_scrubbed": 0,
      "agents_deleted": 0,
      "accounts_unlinked": 0,
    }
    assert not [s for s in session.statements if _compiled(s).startswith("DELETE")]

  def test_payload_keys_never_include_the_accounting_keys(self):
    for key in (
      "connection_id",
      "classified_element_id",
      "suggested_element_id",
      "amount",
    ):
      assert key not in BANK_FEED_PAYLOAD_KEYS
    assert "gl_allocations" in BANK_FEED_PAYLOAD_KEYS
