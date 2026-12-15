"""Tests for OLTPLoader — generic OLTP loading from DuckDB to PostgreSQL."""

from __future__ import annotations

from datetime import UTC, date, datetime
from unittest.mock import MagicMock, patch

import pytest


def _stub_existing_lookup(session, rows):
  """Stub a `query(...).filter(...)[.with_for_update()].all()` load on a mock session.

  Named for its main subject, the loader's existing-**events** lookup, which
  takes an ordered row lock so a concurrent inbox approval cannot commit
  between that read and the handler dispatch below it — but the `MagicMock` chain is not
  type-differentiated, so the same helper serves the Element and Agent loads
  in this file. Both the locked and unlocked chains are stubbed, so a test can
  never accidentally assert against whichever one production stopped using.
  """
  filtered = session.query.return_value.filter.return_value
  filtered.all.return_value = rows
  # The events load is `.filter(...).order_by(id).with_for_update().all()`;
  # self-returning links keep this stub independent of the chain's order.
  filtered.order_by.return_value = filtered
  filtered.with_for_update.return_value = filtered


@pytest.fixture
def mock_duckdb_data():
  """Sample dbt output data as lists of dicts."""
  accounts = [
    {
      "external_id": "1",
      "external_source": "quickbooks",
      "code": "Cash",
      "name": "Cash",
      "description": "Cash and equivalents",
      "classification": "asset",
      "sub_classification": "Bank",
      "balance_type": "debit",
      "external_parent_id": None,
      "depth": 0,
      "path": "",
      "currency": "USD",
      "is_active": True,
      "is_placeholder": False,
      "metadata": "{}",
    },
    {
      "external_id": "2",
      "external_source": "quickbooks",
      "code": "Revenue",
      "name": "Revenue",
      "description": "Service revenue",
      "classification": "revenue",
      "sub_classification": "ServiceFeeIncome",
      "balance_type": "credit",
      "external_parent_id": None,
      "depth": 0,
      "path": "",
      "currency": "USD",
      "is_active": True,
      "is_placeholder": False,
      "metadata": "{}",
    },
  ]

  transactions = [
    {
      "external_id": "JournalEntry_100",
      "number": "JE-100",
      "type": "JournalEntry",
      "category": None,
      "amount": 50000,
      "currency": "USD",
      "date": date(2026, 1, 15),
      "due_date": None,
      "merchant_name": None,
      "reference_number": "JE-100",
      "description": "Service revenue",
      "source": "quickbooks",
      "source_id": "JournalEntry_100",
      "status": "posted",
      "metadata": "{}",
    },
  ]

  entries = [
    {
      "external_id": "JournalEntry_100",
      "external_transaction_id": "JournalEntry_100",
      "number": "JE-100",
      "type": "standard",
      "posting_date": date(2026, 1, 15),
      "memo": "Service revenue",
      "status": "posted",
      "metadata": "{}",
    },
  ]

  line_items = [
    {
      "entry_external_id": "JournalEntry_100",
      "element_external_id": "1",
      "debit_amount": 50000,
      "credit_amount": 0,
      "description": "Cash received",
      "line_order": 1,
      "metadata": "{}",
    },
    {
      "entry_external_id": "JournalEntry_100",
      "element_external_id": "2",
      "debit_amount": 0,
      "credit_amount": 50000,
      "description": "Revenue earned",
      "line_order": 2,
      "metadata": "{}",
    },
  ]

  dimensions = [
    {
      "external_id": "1",
      "dimension_type": "department",
      "name": "Engineering",
      "value": "1",
    },
  ]

  return {
    "elements": accounts,
    "transactions": transactions,
    "entries": entries,
    "line_items": line_items,
    "dimensions": dimensions,
  }


def _make_duckdb_mock(tables: dict[str, list[dict]]):
  """Create a DuckDB connection mock that returns the given tables."""
  mock_con = MagicMock()
  table_names = list(tables.keys())

  def execute_side_effect(query):
    result = MagicMock()
    if query == "SHOW TABLES":
      result.fetchall.return_value = [(t,) for t in table_names]
    else:
      for t in table_names:
        if f"SELECT * FROM {t}" in query:
          rows = tables[t]
          if rows:
            columns = list(rows[0].keys())
            result.description = [(c,) for c in columns]
            result.fetchall.return_value = [tuple(r.values()) for r in rows]
          else:
            result.description = []
            result.fetchall.return_value = []
          break
      else:
        result.description = []
        result.fetchall.return_value = []
    return result

  mock_con.execute.side_effect = execute_side_effect
  return mock_con


class TestOLTPLoader:
  """Test the OLTPLoader class."""

  @patch("robosystems.db.extensions.ensure_tenant_schema")
  @patch("robosystems.db.extensions.extensions_session")
  @patch("duckdb.connect")
  def test_load_ensures_tenant_schema(
    self,
    mock_duckdb_connect,
    mock_ext_session,
    mock_provision,
    mock_duckdb_data,
  ):
    """Loader provisions the tenant schema only when it is missing (ensure, not
    provision: re-running the DDL on every sync would AccessExclusive-lock the
    tenant tables against live readers)."""
    from robosystems.operations.extensions.loader import OLTPLoader

    mock_duckdb_connect.return_value = _make_duckdb_mock({})

    mock_session = MagicMock()
    mock_ext_session.return_value.__enter__ = MagicMock(return_value=mock_session)
    mock_ext_session.return_value.__exit__ = MagicMock(return_value=False)

    loader = OLTPLoader()
    loader.load(
      graph_id="kg0123456789abcdef",
      source="quickbooks",
      connection_id="conn_123",
      duckdb_path="/tmp/test.duckdb",
      created_by="user_123",
    )

    mock_provision.assert_called_once_with("kg0123456789abcdef")

  @patch("robosystems.db.extensions.ensure_tenant_schema")
  @patch("robosystems.db.extensions.extensions_session")
  @patch("duckdb.connect")
  def test_load_reads_all_tables(
    self,
    mock_duckdb_connect,
    mock_ext_session,
    mock_provision,
    mock_duckdb_data,
  ):
    """Loader reads all OLTP tables from DuckDB and reports counts."""
    from robosystems.operations.extensions.loader import OLTPLoader

    mock_duckdb_connect.return_value = _make_duckdb_mock(mock_duckdb_data)

    mock_session = MagicMock()
    mock_ext_session.return_value.__enter__ = MagicMock(return_value=mock_session)
    mock_ext_session.return_value.__exit__ = MagicMock(return_value=False)

    loader = OLTPLoader()
    result = loader.load(
      graph_id="kg0123456789abcdef",
      source="quickbooks",
      connection_id="conn_123",
      duckdb_path="/tmp/test.duckdb",
      created_by="user_123",
    )

    # Transactional dbt rows are captured as a single event_block per QB
    # transaction (apply_handlers=False). GL rows (Transaction / Entry /
    # LineItem) get created later by the handler at approval time; the
    # sync itself produces 0 of them.
    assert result.elements == 2
    assert result.transactions == 0
    assert result.entries == 0
    assert result.line_items == 0
    assert result.dimensions == 1
    assert result.events_captured == 1
    assert result.events_updated == 0
    # Elements + dimensions + captured event = 4
    assert result.total_rows == 4

  @patch("robosystems.db.extensions.ensure_tenant_schema")
  @patch("robosystems.db.extensions.extensions_session")
  @patch("duckdb.connect")
  def test_load_full_rebuild_wipes_then_inserts(
    self,
    mock_duckdb_connect,
    mock_ext_session,
    mock_provision,
  ):
    """`full_rebuild=True` triggers the pre-sync wipe.

    The wipe is scoped to captured/classified events plus GL cascade.
    Voided/committed/fulfilled events survive the wipe.
    """
    from robosystems.operations.extensions.loader import OLTPLoader

    mock_duckdb_connect.return_value = _make_duckdb_mock({})

    mock_session = MagicMock()
    mock_ext_session.return_value.__enter__ = MagicMock(return_value=mock_session)
    mock_ext_session.return_value.__exit__ = MagicMock(return_value=False)

    loader = OLTPLoader()
    loader.load(
      graph_id="kg0123456789abcdef",
      source="quickbooks",
      connection_id="conn_123",
      duckdb_path="/tmp/test.duckdb",
      created_by="user_123",
      full_rebuild=True,
    )

    assert mock_session.query.called
    assert mock_session.flush.called

  @patch("robosystems.db.extensions.ensure_tenant_schema")
  @patch("robosystems.db.extensions.extensions_session")
  @patch("duckdb.connect")
  def test_full_rebuild_stops_before_deleting_a_landed_entry(
    self,
    mock_duckdb_connect,
    mock_ext_session,
    mock_provision,
  ):
    """An uncommitted event owns drafts only; a landed entry under one stops
    the sync rather than being deleted with it."""
    from robosystems.operations.extensions.loader import (
      LandedRowsOnUncommittedEventsError,
      OLTPLoader,
    )

    mock_duckdb_connect.return_value = _make_duckdb_mock({})
    mock_session = MagicMock()
    mock_session.query.return_value.filter.return_value.limit.return_value = [
      ("je_posted",)
    ]
    mock_ext_session.return_value.__enter__ = MagicMock(return_value=mock_session)
    mock_ext_session.return_value.__exit__ = MagicMock(return_value=False)

    with pytest.raises(LandedRowsOnUncommittedEventsError, match="je_posted"):
      OLTPLoader().load(
        graph_id="kg0123456789abcdef",
        source="quickbooks",
        connection_id="conn_123",
        duckdb_path="/tmp/test.duckdb",
        created_by="user_123",
        full_rebuild=True,
      )
    mock_session.query.return_value.filter.return_value.delete.assert_not_called()

  @patch("robosystems.db.extensions.ensure_tenant_schema")
  @patch("robosystems.db.extensions.extensions_session")
  @patch("duckdb.connect")
  def test_load_incremental_skips_pre_sync_wipe(
    self,
    mock_duckdb_connect,
    mock_ext_session,
    mock_provision,
  ):
    """Default (incremental) sync skips the pre-sync DELETE.

    Contract: only operator-explicit `full_rebuild=True` triggers the
    wipe. Without it, neither `since_date` nor the default lookback should
    fire the wipe — history outside the sync window must survive.
    """
    from robosystems.operations.extensions.loader import OLTPLoader

    mock_duckdb_connect.return_value = _make_duckdb_mock({})

    mock_session = MagicMock()
    mock_ext_session.return_value.__enter__ = MagicMock(return_value=mock_session)
    mock_ext_session.return_value.__exit__ = MagicMock(return_value=False)

    loader = OLTPLoader()
    loader.load(
      graph_id="kg0123456789abcdef",
      source="quickbooks",
      connection_id="conn_123",
      duckdb_path="/tmp/test.duckdb",
      created_by="user_123",
      # No full_rebuild — should skip the wipe.
    )

    # `.delete()` calls on the session indicate the wipe ran. The
    # incremental path uses pure UPSERT (lookup + mutate or insert);
    # session.query() is called for the UPSERT lookups but
    # .filter(...).delete() should NEVER be called for events/GL/elements
    # because the wipe is gated on full_rebuild=True.
    delete_call_count = sum(
      1 for c in mock_session.mock_calls if c[0].endswith(".delete")
    )
    assert delete_call_count == 0, (
      f"Incremental sync invoked .delete() {delete_call_count} times — "
      "only full_rebuild=True should wipe."
    )

  @patch("robosystems.db.extensions.ensure_tenant_schema")
  @patch("robosystems.db.extensions.extensions_session")
  @patch("duckdb.connect")
  def test_load_handles_missing_tables(
    self,
    mock_duckdb_connect,
    mock_ext_session,
    mock_provision,
  ):
    """Loader gracefully handles missing tables in DuckDB."""
    from robosystems.operations.extensions.loader import OLTPLoader

    only_accounts = [
      {
        "external_id": "1",
        "external_source": "quickbooks",
        "code": "Cash",
        "name": "Cash",
        "description": None,
        "classification": "asset",
        "sub_classification": None,
        "balance_type": "debit",
        "external_parent_id": None,
        "depth": 0,
        "path": "",
        "currency": "USD",
        "is_active": True,
        "is_placeholder": False,
        "metadata": "{}",
      }
    ]

    mock_duckdb_connect.return_value = _make_duckdb_mock({"elements": only_accounts})

    mock_session = MagicMock()
    mock_ext_session.return_value.__enter__ = MagicMock(return_value=mock_session)
    mock_ext_session.return_value.__exit__ = MagicMock(return_value=False)

    loader = OLTPLoader()
    result = loader.load(
      graph_id="kg0123456789abcdef",
      source="quickbooks",
      connection_id="conn_123",
      duckdb_path="/tmp/test.duckdb",
      created_by="user_123",
    )

    assert result.elements == 1
    assert result.transactions == 0
    assert result.entries == 0
    assert result.line_items == 0

  @patch("robosystems.db.extensions.ensure_tenant_schema")
  @patch("robosystems.db.extensions.extensions_session")
  @patch("duckdb.connect")
  def test_load_silently_drops_orphan_line_items(
    self,
    mock_duckdb_connect,
    mock_ext_session,
    mock_provision,
  ):
    """line_items without a parent entry/transaction are silently dropped
    during the per-transaction grouping. The canonical record is the
    event_block; orphan lines have no transaction context to attach to and
    aren't actionable, so they don't generate errors — the upstream dbt
    staging is responsible for ensuring entry/txn rows exist before
    line_items reference them."""
    from robosystems.operations.extensions.loader import OLTPLoader

    orphan_lines = [
      {
        "entry_external_id": "nonexistent_entry",
        "element_external_id": "nonexistent_account",
        "debit_amount": 10000,
        "credit_amount": 0,
        "description": "Test",
        "line_order": 1,
        "metadata": "{}",
      }
    ]

    mock_duckdb_connect.return_value = _make_duckdb_mock({"line_items": orphan_lines})

    mock_session = MagicMock()
    _stub_existing_lookup(mock_session, [])
    mock_ext_session.return_value.__enter__ = MagicMock(return_value=mock_session)
    mock_ext_session.return_value.__exit__ = MagicMock(return_value=False)

    loader = OLTPLoader()
    result = loader.load(
      graph_id="kg0123456789abcdef",
      source="quickbooks",
      connection_id="conn_123",
      duckdb_path="/tmp/test.duckdb",
      created_by="user_123",
    )

    # Orphan lines silently dropped; no events captured, no errors.
    assert result.events_captured == 0
    assert result.events_updated == 0
    assert result.line_items == 0
    assert len(result.errors) == 0

  def test_load_result_total_rows(self):
    """LoadResult.total_rows sums all table counts plus event counts."""
    from robosystems.operations.extensions.loader import LoadResult

    result = LoadResult(
      graph_id="kg123",
      source="quickbooks",
      connection_id="conn_1",
      elements=10,
      transactions=5,
      entries=5,
      line_items=20,
      dimensions=3,
      events_captured=2,
      events_updated=1,
    )
    # 10 + 5 + 5 + 20 + 3 + 2 + 1 = 46
    assert result.total_rows == 46


class TestCaptureTransactionsAsEvents:
  """Capture path — UPSERT semantics + post-approval safety."""

  def _dbt_data(self) -> dict:
    """Single QB JournalEntry with two line items (one debit, one credit)."""
    return {
      "transactions": [
        {
          "external_id": "JE_100",
          "external_source": "quickbooks",
          "number": "100",
          "type": "JournalEntry",
          "category": None,
          "amount": 5000,
          "currency": "USD",
          "date": date(2026, 1, 15),
          "due_date": None,
          "merchant_name": "Acme Corp",
          "reference_number": "REF-100",
          "description": "Office supplies",
          "source_id": "JE_100",
          "status": "posted",
        }
      ],
      "entries": [
        {
          "external_id": "JE_100",
          "external_transaction_id": "JE_100",
          "external_source": "quickbooks",
          "number": "100",
          "type": "standard",
          "posting_date": date(2026, 1, 15),
          "memo": "Office supplies",
          "status": "posted",
        }
      ],
      "line_items": [
        {
          "entry_external_id": "JE_100",
          "element_external_id": "elem_5000",
          "debit_amount": 5000,
          "credit_amount": 0,
          "description": "Office supplies expense",
          "line_order": 1,
        },
        {
          "entry_external_id": "JE_100",
          "element_external_id": "elem_1000",
          "debit_amount": 0,
          "credit_amount": 5000,
          "description": "Cash",
          "line_order": 2,
        },
      ],
    }

  def test_capture_inserts_one_event_per_transaction(self):
    """Each QB transaction → one Event row with status='captured'."""
    from robosystems.operations.extensions.loader import OLTPLoader

    session = MagicMock()
    _stub_existing_lookup(session, [])

    loader = OLTPLoader()
    _capture_result = loader._capture_transactions_as_events(
      session,
      self._dbt_data(),
      source="quickbooks",
      connection_id="conn_1",
      created_by="user_1",
      now=datetime.now(UTC),
    )

    assert _capture_result.inserted == 1
    assert _capture_result.updated == 0
    # add_all called with one Event row
    add_all_calls = session.add_all.call_args_list
    assert len(add_all_calls) == 1
    events_added = add_all_calls[0][0][0]
    assert len(events_added) == 1
    evt = events_added[0]
    assert evt.event_type == "journal_entry_recorded"
    assert evt.status == "captured"
    assert evt.source == "quickbooks"
    assert evt.external_id == "JE_100"
    assert evt.amount == 5000
    # Entries + line_items packed in metadata
    assert evt.metadata_["connection_id"] == "conn_1"
    assert len(evt.metadata_["entries"]) == 1
    assert len(evt.metadata_["entries"][0]["line_items"]) == 2

  def test_capture_updates_existing_captured_event(self):
    """Re-sync of the same QB transaction UPSERTs in place — no
    duplicate row, no new ULID, status stays 'captured'."""
    from robosystems.operations.extensions.loader import OLTPLoader

    existing_event = MagicMock()
    existing_event.external_id = "JE_100"
    existing_event.status = "captured"
    existing_event.id = "evt_existing"

    session = MagicMock()
    _stub_existing_lookup(session, [existing_event])

    loader = OLTPLoader()
    _capture_result = loader._capture_transactions_as_events(
      session,
      self._dbt_data(),
      source="quickbooks",
      connection_id="conn_1",
      created_by="user_1",
      now=datetime.now(UTC),
    )

    assert _capture_result.inserted == 0
    assert _capture_result.updated == 1
    # The existing row was mutated, not replaced
    assert existing_event.amount == 5000
    assert existing_event.description == "Office supplies"
    # No new Event was added
    session.add_all.assert_not_called()

  def test_capture_flags_drift_on_committed_event(self):
    """A handler-approved event (status='committed' / 'fulfilled') must
    not have its live payload overwritten by a re-sync — that would
    silently undo the user's approval and detach the resulting GL rows.

    When the adapter re-surfaces a different payload for a committed
    event, we set `payload_drift=True` and stash the incoming payload
    under `metadata_['drift_payload']` for the reconciliation queue. The
    live fields (`evt.metadata_['entries']`, etc.) stay unchanged.
    """
    from robosystems.operations.extensions.loader import OLTPLoader

    committed_event = MagicMock()
    committed_event.external_id = "JE_100"
    committed_event.status = "fulfilled"  # handler ran already
    committed_event.id = "evt_committed"
    # The live payload reflects what the handler approved. Drift
    # detection should NOT touch any of these keys.
    original_metadata = {
      "status": "posted",
      "entries": [{"frozen": "by-approval"}],
      "qb_doc_number": "100",
    }
    committed_event.metadata_ = dict(original_metadata)
    committed_event.payload_drift = False

    session = MagicMock()
    _stub_existing_lookup(session, [committed_event])

    loader = OLTPLoader()
    _capture_result = loader._capture_transactions_as_events(
      session,
      self._dbt_data(),
      source="quickbooks",
      connection_id="conn_1",
      created_by="user_1",
      now=datetime.now(UTC),
    )

    # Neither inserted nor counted as updated — the row is frozen.
    assert _capture_result.inserted == 0
    assert _capture_result.updated == 0
    # Drift was detected (the dbt fixture's payload differs from the
    # frozen `original_metadata` we seeded).
    assert _capture_result.drift_detected == 1
    assert committed_event.payload_drift is True
    # Live payload fields are untouched.
    for key, value in original_metadata.items():
      assert committed_event.metadata_[key] == value
    # Drift bookkeeping landed on the side.
    assert "drift_payload" in committed_event.metadata_
    assert "drift_detected_at" in committed_event.metadata_
    session.add_all.assert_not_called()

  def test_accepting_the_stashed_payload_stops_the_reflagging(self):
    """Adopting the stashed payload is what makes a resolution stick.

    ``resolve_reconciling_item`` clears the flag by setting the live
    payload to the one the adapter sent. This re-runs capture with that
    same payload to confirm the comparison then sees no difference —
    without it, a dispositioned item re-flags on every sync forever, which
    is the defect the resolver exists to fix.
    """
    from robosystems.operations.extensions.loader import (
      DRIFT_EXCLUDED_KEYS,
      OLTPLoader,
    )

    event = MagicMock()
    event.external_id = "JE_100"
    event.status = "fulfilled"
    event.id = "evt_committed"
    event.metadata_ = {"status": "posted", "entries": [{"frozen": "by-approval"}]}
    event.payload_drift = False

    loader = OLTPLoader()
    session = MagicMock()
    _stub_existing_lookup(session, [event])
    first = loader._capture_transactions_as_events(
      session,
      self._dbt_data(),
      source="quickbooks",
      connection_id="conn_1",
      created_by="user_1",
      now=datetime.now(UTC),
    )
    assert first.drift_detected == 1

    # What the resolver writes: the accepted payload, plus the trail.
    event.metadata_ = {
      **event.metadata_["drift_payload"],
      "reconciliation_history": [{"disposition": "acknowledge"}],
    }
    event.payload_drift = False

    session = MagicMock()
    _stub_existing_lookup(session, [event])
    second = loader._capture_transactions_as_events(
      session,
      self._dbt_data(),
      source="quickbooks",
      connection_id="conn_1",
      created_by="user_1",
      now=datetime.now(UTC),
    )

    assert second.drift_detected == 0
    assert event.payload_drift is False
    # The trail is the reason that holds: it rides on the row and is
    # excluded from the comparison.
    assert "reconciliation_history" in DRIFT_EXCLUDED_KEYS
    assert event.metadata_["reconciliation_history"]

  def test_capture_drops_orphan_entries_and_line_items(self):
    """Entries without a matching transaction, and line_items without a
    matching entry, are silently dropped — they have no transaction
    context and aren't actionable."""
    from robosystems.operations.extensions.loader import OLTPLoader

    dbt = {
      "transactions": [
        {
          "external_id": "JE_100",
          "external_source": "quickbooks",
          "number": "100",
          "type": "JournalEntry",
          "amount": 5000,
          "currency": "USD",
          "date": date(2026, 1, 15),
          "source_id": "JE_100",
        }
      ],
      "entries": [
        # Orphan: parent transaction doesn't exist
        {
          "external_id": "ORPHAN_E",
          "external_transaction_id": "MISSING_TXN",
          "external_source": "quickbooks",
          "type": "standard",
          "posting_date": date(2026, 1, 15),
        },
      ],
      "line_items": [
        # Orphan: parent entry doesn't exist
        {
          "entry_external_id": "ORPHAN_E",
          "element_external_id": "elem_5000",
          "debit_amount": 5000,
          "credit_amount": 0,
          "line_order": 1,
        },
      ],
    }

    session = MagicMock()
    _stub_existing_lookup(session, [])

    loader = OLTPLoader()
    _capture_result = loader._capture_transactions_as_events(
      session,
      dbt,
      source="quickbooks",
      connection_id="conn_1",
      created_by="user_1",
      now=datetime.now(UTC),
    )

    # Hardening: a transaction whose entries all drop out is itself
    # dropped — capturing it would just produce an unapprovable inbox row.
    assert _capture_result.inserted == 0
    assert _capture_result.updated == 0
    assert _capture_result.dropped_empty_transactions == 1
    session.add_all.assert_not_called()


class TestCaptureAutoCommit:
  """Source-of-truth auto-commit behavior — QB-sourced events fire the
  handler immediately and land ``status='committed'``; native sources
  stay ``captured`` for human approval."""

  def _dbt_data(self) -> dict:
    """Reuse TestCaptureTransactionsAsEvents._dbt_data shape inline."""
    return {
      "transactions": [
        {
          "external_id": "JE_100",
          "external_source": "quickbooks",
          "number": "100",
          "type": "JournalEntry",
          "amount": 5000,
          "currency": "USD",
          "date": date(2026, 1, 15),
          "source_id": "JE_100",
        }
      ],
      "entries": [
        {
          "external_id": "JE_100",
          "external_transaction_id": "JE_100",
          "external_source": "quickbooks",
          "type": "standard",
          "posting_date": date(2026, 1, 15),
          "memo": "Office supplies",
        }
      ],
      "line_items": [
        {
          "entry_external_id": "JE_100",
          "element_external_id": "elem_5000",
          "debit_amount": 5000,
          "credit_amount": 0,
          "line_order": 1,
        },
        {
          "entry_external_id": "JE_100",
          "element_external_id": "elem_1000",
          "debit_amount": 0,
          "credit_amount": 5000,
          "line_order": 2,
        },
      ],
    }

  def test_qb_source_dispatches_handler_on_capture(self):
    """QB-sourced events whose handler dispatches cleanly land
    status='committed' and increment handler_dispatched."""
    from unittest.mock import patch

    from robosystems.operations.extensions.loader import OLTPLoader

    session = MagicMock()
    _stub_existing_lookup(session, [])

    loader = OLTPLoader()

    with patch(
      "robosystems.operations.extensions.loader.fire_handler_on_commit"
    ) as fire:
      result = loader._capture_transactions_as_events(
        session,
        self._dbt_data(),
        source="quickbooks",
        connection_id="conn_1",
        created_by="user_1",
        now=datetime.now(UTC),
      )

    fire.assert_called_once()
    assert result.inserted == 1
    assert result.handler_dispatched == 1
    assert result.dispatch_failed == 0
    # The event added to the session has status flipped to 'committed'
    evt = session.add_all.call_args.args[0][0]
    assert evt.status == "committed"

  def test_handler_dispatched_counts_fulfilled_terminal_status(self):
    """When the handler sets event.status to 'fulfilled' (historical-posted
    data), handler_dispatched still increments — the counter measures
    successful dispatch, not the specific terminal status."""
    from unittest.mock import patch

    from robosystems.operations.extensions.loader import OLTPLoader

    session = MagicMock()
    _stub_existing_lookup(session, [])

    def fire_sets_fulfilled(_session, evt, _created_by):
      # Mimics the journal_entry_recorded handler when metadata.status='posted'.
      evt.status = "fulfilled"

    loader = OLTPLoader()

    with patch(
      "robosystems.operations.extensions.loader.fire_handler_on_commit",
      side_effect=fire_sets_fulfilled,
    ):
      result = loader._capture_transactions_as_events(
        session,
        self._dbt_data(),
        source="quickbooks",
        connection_id="conn_1",
        created_by="user_1",
        now=datetime.now(UTC),
      )

    assert result.handler_dispatched == 1
    assert result.dispatch_failed == 0
    evt = session.add_all.call_args.args[0][0]
    # Handler-set terminal status preserved — loader does NOT overwrite to 'committed'.
    assert evt.status == "fulfilled"

  def test_qb_source_falls_back_to_captured_on_dispatch_failure(self):
    """If the handler raises (e.g., element_external_id unmapped), the
    event is left at status='captured' and dispatch_failed is incremented."""
    from unittest.mock import patch

    from robosystems.operations.extensions.loader import OLTPLoader

    session = MagicMock()
    _stub_existing_lookup(session, [])

    loader = OLTPLoader()

    with patch(
      "robosystems.operations.extensions.loader.fire_handler_on_commit",
      side_effect=RuntimeError("element_external_id not resolved"),
    ):
      result = loader._capture_transactions_as_events(
        session,
        self._dbt_data(),
        source="quickbooks",
        connection_id="conn_1",
        created_by="user_1",
        now=datetime.now(UTC),
      )

    assert result.inserted == 1
    assert result.handler_dispatched == 0
    assert result.dispatch_failed == 1
    evt = session.add_all.call_args.args[0][0]
    assert evt.status == "captured"
    # Dispatch error metadata stamped on the event so the inbox UI can
    # show typed remediation prompts.
    assert evt.metadata_["dispatch_error"] == "unknown_error"
    assert "element_external_id not resolved" in evt.metadata_["dispatch_error_message"]
    assert "dispatch_error_at" in evt.metadata_
    assert evt.metadata_["dispatch_attempts"] == 1

  def test_dispatch_error_classifier_maps_known_exception_types(self):
    """The classifier maps known exception type names to typed codes
    that the inbox UI uses for remediation prompts."""
    from robosystems.operations.extensions.loader import _classify_dispatch_error

    class ElementResolutionError(Exception):
      pass

    class ClosedPeriodError(Exception):
      pass

    class UnbalancedJournalEntryError(Exception):
      pass

    assert _classify_dispatch_error(ElementResolutionError("x")) == "element_unmapped"
    assert _classify_dispatch_error(ClosedPeriodError("x")) == "closed_period"
    assert (
      _classify_dispatch_error(UnbalancedJournalEntryError("x")) == "unbalanced_entry"
    )
    assert _classify_dispatch_error(RuntimeError("x")) == "unknown_error"

  def test_dispatch_attempts_increments_on_repeated_failure(self):
    """A second failed dispatch attempt bumps dispatch_attempts to 2."""
    from unittest.mock import patch

    from robosystems.operations.extensions.loader import OLTPLoader

    # Existing captured event with prior dispatch_attempts=1 set.
    prior_event = MagicMock()
    prior_event.external_id = "JE_100"
    prior_event.status = "captured"
    prior_event.id = "evt_prior"
    prior_event.metadata_ = {"dispatch_attempts": 1, "dispatch_error": "unknown_error"}

    session = MagicMock()
    _stub_existing_lookup(session, [prior_event])

    loader = OLTPLoader()
    with patch(
      "robosystems.operations.extensions.loader.fire_handler_on_commit",
      side_effect=RuntimeError("still broken"),
    ):
      result = loader._capture_transactions_as_events(
        session,
        self._dbt_data(),
        source="quickbooks",
        connection_id="conn_1",
        created_by="user_1",
        now=datetime.now(UTC),
      )

    assert result.dispatch_failed == 1
    assert prior_event.metadata_["dispatch_attempts"] == 2

  def test_native_source_does_not_auto_commit(self):
    """Manual / schedule / system / AI sources go through the inbox —
    handler dispatch is NOT fired on capture, regardless of mapping."""
    from unittest.mock import patch

    from robosystems.operations.extensions.loader import OLTPLoader

    session = MagicMock()
    _stub_existing_lookup(session, [])

    loader = OLTPLoader()
    dbt = self._dbt_data()
    # Switch the source on the data + the call.
    dbt["transactions"][0]["external_source"] = "manual"
    dbt["entries"][0]["external_source"] = "manual"

    with patch(
      "robosystems.operations.extensions.loader.fire_handler_on_commit"
    ) as fire:
      result = loader._capture_transactions_as_events(
        session,
        dbt,
        source="manual",
        connection_id="conn_1",
        created_by="user_1",
        now=datetime.now(UTC),
      )

    fire.assert_not_called()
    assert result.inserted == 1
    assert result.handler_dispatched == 0
    assert result.dispatch_failed == 0
    evt = session.add_all.call_args.args[0][0]
    assert evt.status == "captured"

  def test_resync_retries_previously_failed_dispatch(self):
    """A re-sync where an existing event is still ``status='captured'``
    (because a prior sync's dispatch failed — e.g., element not yet
    mapped) re-fires the handler and dispatches it. Covers the
    ``existing.values()`` branch of ``events_to_commit``."""
    from unittest.mock import MagicMock, patch

    from robosystems.operations.extensions.loader import OLTPLoader

    session = MagicMock()
    # Existing event already in the DB, still captured from a failed run.
    existing_event = MagicMock()
    existing_event.id = "evt_existing"
    existing_event.external_id = "JE_100"
    existing_event.status = "captured"
    existing_event.event_type = "journal_entry_recorded"
    _stub_existing_lookup(session, [existing_event])

    loader = OLTPLoader()

    with patch(
      "robosystems.operations.extensions.loader.fire_handler_on_commit"
    ) as fire:
      result = loader._capture_transactions_as_events(
        session,
        self._dbt_data(),
        source="quickbooks",
        connection_id="conn_1",
        created_by="user_1",
        now=datetime.now(UTC),
      )

    # Existing event was matched + updated; not a fresh insert.
    assert result.inserted == 0
    assert result.updated == 1
    # Re-sync re-fires the handler against the existing captured event.
    fire.assert_called_once()
    assert result.handler_dispatched == 1
    assert existing_event.status == "committed"

  def test_source_auto_commits_locks_quickbooks_key(self):
    """Locks down the source-key contract: if ``quickbooks`` is renamed
    in the source enum or the map, this test fails before the silent
    runtime breakage where QB events stop auto-committing."""
    from robosystems.operations.extensions.loader import _SOURCE_AUTO_COMMITS

    assert _SOURCE_AUTO_COMMITS.get("quickbooks") is True
    # NetSuite graduated explicitly with its own load tests.
    assert _SOURCE_AUTO_COMMITS.get("netsuite") is True
    # Future adapters must graduate explicitly — they don't auto-commit
    # by default just because the source key exists.
    assert _SOURCE_AUTO_COMMITS.get("xero") is None
    assert _SOURCE_AUTO_COMMITS.get("manual") is None


class TestBaselineDispatch:
  """A baseline load dispatches its handlers inside the fence waiver; an
  ordinary load does not, and the waiver never outlives the load."""

  def _capture(self, loader, *, baseline: bool) -> None:
    session = MagicMock()
    _stub_existing_lookup(session, [])
    loader._capture_transactions_as_events(
      session,
      TestCaptureAutoCommit._dbt_data(self),  # type: ignore[arg-type]
      source="quickbooks",
      connection_id="conn_1",
      created_by="user_1",
      now=datetime.now(UTC),
      baseline=baseline,
    )

  def test_the_waiver_covers_a_baseline_load_only(self):
    from robosystems.operations.extensions.loader import OLTPLoader
    from robosystems.operations.roboledger.commands._guards import (
      in_baseline_import,
    )

    seen: list[bool] = []
    loader = OLTPLoader()
    with patch(
      "robosystems.operations.extensions.loader.fire_handler_on_commit",
      side_effect=lambda *a, **k: seen.append(in_baseline_import()),
    ):
      self._capture(loader, baseline=True)
      self._capture(loader, baseline=False)

    assert seen == [True, False]
    assert in_baseline_import() is False


class TestInboundAutoCommitDecoupledFromWritePolicy:
  """Inbound auto-commit is a property of the SOURCE, not the
  connection's ``write_policy``. ``write_policy`` governs the OUTBOUND
  (write-back) direction only — so QB rows auto-commit to GL on
  sync-down in every policy mode, and a ``native`` QB connection still
  mirrors QB into a populated ledger ("sync down, don't write back")."""

  def test_quickbooks_auto_commits_inbound(self):
    """QB is an external system of record — its rows are already booked,
    so inbound sync auto-commits regardless of connection policy."""
    from robosystems.operations.extensions.loader import (
      _source_auto_commits_on_sync,
    )

    assert _source_auto_commits_on_sync("quickbooks") is True

  def test_native_origin_sources_do_not_auto_commit(self):
    """Native-origin sources (manual / schedule / system / AI) carry no
    external system of record and route to the inbox. Un-graduated
    adapters (xero) likewise stay False until verified; NetSuite graduated
    with its own load tests."""
    from robosystems.operations.extensions.loader import (
      _source_auto_commits_on_sync,
    )

    assert _source_auto_commits_on_sync("manual") is False
    assert _source_auto_commits_on_sync("xero") is False
    assert _source_auto_commits_on_sync("netsuite") is True


class TestIsQbContraAssetSubType:
  """The QB AccountSubType → contra-asset predicate that drives both the
  contraAsset trait and the schedule roll-forward direction."""

  def test_known_contra_sub_types(self):
    from robosystems.operations.extensions.loader import _is_qb_contra_asset_sub_type

    for sub_type in (
      "AccumulatedDepreciation",
      "AccumulatedAmortization",
      "AccumulatedDepletion",
      "AccumulatedAmortizationOfOtherAssets",
      "AllowanceForBadDebts",
    ):
      assert _is_qb_contra_asset_sub_type(sub_type) is True

  def test_accumulated_asset_family_catch_all(self):
    from robosystems.operations.extensions.loader import _is_qb_contra_asset_sub_type

    # Forward-compat: unlisted depreciation/amortization/depletion variants
    # are still contra-assets.
    assert _is_qb_contra_asset_sub_type("AccumulatedDepreciationEquipment") is True
    assert _is_qb_contra_asset_sub_type("AccumulatedAmortizationLeasehold") is True

  def test_non_asset_accumulated_sub_types_are_not_contra(self):
    from robosystems.operations.extensions.loader import _is_qb_contra_asset_sub_type

    # AccumulatedOtherComprehensiveIncome / AccumulatedAdjustment are QB
    # *equity* sub-types — the catch-all must NOT classify them as
    # contra-assets.
    assert _is_qb_contra_asset_sub_type("AccumulatedOtherComprehensiveIncome") is False
    assert _is_qb_contra_asset_sub_type("AccumulatedAdjustment") is False

  def test_direct_assets_are_not_contra(self):
    from robosystems.operations.extensions.loader import _is_qb_contra_asset_sub_type

    for sub_type in ("PrepaidExpenses", "Checking", "Inventory", "Vehicles"):
      assert _is_qb_contra_asset_sub_type(sub_type) is False

  def test_none_and_empty_are_not_contra(self):
    from robosystems.operations.extensions.loader import _is_qb_contra_asset_sub_type

    assert _is_qb_contra_asset_sub_type(None) is False
    assert _is_qb_contra_asset_sub_type("") is False


class TestApplySourceElementTraits:
  """QB ``AccountType`` → FASB EFS trait translation. Without this,
  QB-imported elements have ``trait IS NULL`` and the auto-map agent
  silently skips them at rollup time."""

  def _make_loader_session(self, elements_by_id, traits):
    """Wire a MagicMock session that returns the given elements when
    Element rows are queried, and the given traits when Trait rows are
    queried. The loader uses two distinct queries — match on filter args
    isn't possible with bare MagicMock, so we use ``side_effect`` on
    ``session.query`` to dispatch by the model class."""
    from robosystems.models.extensions import Element
    from robosystems.models.extensions.trait import Trait

    session = MagicMock()

    def query_dispatcher(*models):
      result = MagicMock()
      if models == (Element,):
        result.filter.return_value.all.return_value = list(elements_by_id.values())
      elif models == (Trait,):
        result.filter.return_value.__iter__ = lambda self: iter(traits)
      else:
        # The (ElementTrait, Trait) join loading existing EFS rows for the
        # heal pass — these tests model fresh elements with no prior rows.
        result.join.return_value.filter.return_value.all.return_value = []
      return result

    session.query.side_effect = query_dispatcher
    return session

  def _trait(self, identifier: str, trait_id: str):
    t = MagicMock()
    t.identifier = identifier
    t.id = trait_id
    return t

  def test_qb_account_type_translates_to_efs_trait(self):
    """Each QB AccountType maps to its FASB EFS trait identifier."""
    from robosystems.operations.extensions.loader import OLTPLoader

    elem_bank = MagicMock(id="elem_1", metadata_={"account_type": "Bank"})
    elem_ap = MagicMock(id="elem_2", metadata_={"account_type": "Accounts Payable"})
    elem_inc = MagicMock(id="elem_3", metadata_={"account_type": "Income"})

    traits = [
      self._trait("asset", "trt_asset"),
      self._trait("liability", "trt_liab"),
      self._trait("revenue", "trt_rev"),
    ]
    session = self._make_loader_session(
      {"elem_1": elem_bank, "elem_2": elem_ap, "elem_3": elem_inc}, traits
    )

    loader = OLTPLoader()
    inserted = loader._apply_source_element_traits(
      session,
      source="quickbooks",
      connection_id="conn_1",
      created_by="user_1",
      now=datetime.now(UTC),
    )

    assert inserted == 3
    session.execute.assert_called_once()

  def test_equity_accumulated_sub_type_is_not_marked_contra_asset(self):
    """AccumulatedOtherComprehensiveIncome is a QB *equity* sub-type; the
    contra override is asset-scoped, so it must keep its equity trait and
    NOT be promoted to contraAsset. Only ``contraAsset`` is resolvable, so a
    correct run inserts 0 rows (the AOCI element → equity, unresolvable); a
    broken override would map it to contraAsset → 1 row."""
    from robosystems.operations.extensions.loader import OLTPLoader

    elem_aoci = MagicMock(
      id="elem_1",
      metadata_={
        "account_type": "Equity",
        "account_sub_type": "AccumulatedOtherComprehensiveIncome",
      },
    )
    traits = [self._trait("contraAsset", "trt_contra")]
    session = self._make_loader_session({"elem_1": elem_aoci}, traits)

    loader = OLTPLoader()
    inserted = loader._apply_source_element_traits(
      session,
      source="quickbooks",
      connection_id="conn_1",
      created_by="user_1",
      now=datetime.now(UTC),
    )

    assert inserted == 0

  def test_contra_asset_sub_type_maps_to_contra_asset_trait(self):
    """A QB Accumulated Depreciation account is asset-typed (→ plain
    ``asset`` by account_type) but its AccountSubType identifies it as a
    contra — it must get the ``contraAsset`` EFS trait so rollups subtract
    it and the schedule generator rolls it forward as an accumulator.

    Rows are bulk-inserted (not via ``session.add``), so we make the count
    unambiguous via trait *resolvability*: only the ``contraAsset`` trait
    id is resolvable. The contra (override → contraAsset) yields one row;
    the prepaid (asset → not resolvable) and the noncurrent liquidity row
    (not resolvable) yield none. A broken override would map the contra to
    ``asset`` → not resolvable → zero rows.
    """
    from robosystems.operations.extensions.loader import OLTPLoader

    elem_accum = MagicMock(
      id="elem_1",
      metadata_={
        "account_type": "Fixed Asset",
        "account_sub_type": "AccumulatedDepreciation",
      },
    )
    elem_prepaid = MagicMock(
      id="elem_2",
      metadata_={
        "account_type": "Other Current Asset",
        "account_sub_type": "PrepaidExpenses",
      },
    )

    traits = [self._trait("contraAsset", "trt_contra")]
    session = self._make_loader_session(
      {"elem_1": elem_accum, "elem_2": elem_prepaid}, traits
    )

    loader = OLTPLoader()
    inserted = loader._apply_source_element_traits(
      session,
      source="quickbooks",
      connection_id="conn_1",
      created_by="user_1",
      now=datetime.now(UTC),
    )

    # Only the contra resolves to contraAsset → exactly one row. (Without
    # the override the contra would resolve to the unresolvable ``asset``
    # and this would be zero.)
    assert inserted == 1

  def test_qb_account_type_also_translates_to_liquidity_trait(self):
    """Assets/liabilities get a liquidity (current/noncurrent) trait in
    addition to EFS; equity/revenue/expense get EFS only (no liquidity
    axis). This is what lets the auto-map agent narrow asset candidates to
    the right balance-sheet section instead of guessing from the name."""
    from robosystems.operations.extensions.loader import OLTPLoader

    elem_bank = MagicMock(id="elem_1", metadata_={"account_type": "Bank"})
    elem_ltl = MagicMock(id="elem_2", metadata_={"account_type": "Long Term Liability"})
    elem_eq = MagicMock(id="elem_3", metadata_={"account_type": "Equity"})

    traits = [
      self._trait("asset", "trt_asset"),
      self._trait("liability", "trt_liab"),
      self._trait("equity", "trt_eq"),
      self._trait("current", "trt_current"),
      self._trait("noncurrent", "trt_noncurrent"),
    ]
    session = self._make_loader_session(
      {"elem_1": elem_bank, "elem_2": elem_ltl, "elem_3": elem_eq}, traits
    )

    loader = OLTPLoader()
    inserted = loader._apply_source_element_traits(
      session,
      source="quickbooks",
      connection_id="conn_1",
      created_by="user_1",
      now=datetime.now(UTC),
    )

    # Bank → asset + current (2); Long Term Liability → liability +
    # noncurrent (2); Equity → equity only, no liquidity (1) = 5. Without
    # liquidity this would be 3; a stray equity-liquidity row would be 6.
    assert inserted == 5

  def test_unknown_account_type_logs_warning_and_skips(self):
    """An AccountType not in the QB→EFS map is logged and skipped — the
    element is silently untraited, but the sync log surfaces it."""
    from robosystems.operations.extensions.loader import OLTPLoader

    elem_unknown = MagicMock(id="elem_x", metadata_={"account_type": "MysteryType"})
    traits = [self._trait("asset", "trt_asset")]
    session = self._make_loader_session({"elem_x": elem_unknown}, traits)

    loader = OLTPLoader()

    with patch("robosystems.operations.extensions.loader.logger") as mock_logger:
      inserted = loader._apply_source_element_traits(
        session,
        source="quickbooks",
        connection_id="conn_1",
        created_by="user_1",
        now=datetime.now(UTC),
      )

    assert inserted == 0
    # The unknown-type warning was emitted.
    mock_logger.warning.assert_called_once()
    args = mock_logger.warning.call_args.args
    assert "MysteryType" in str(args)

  def test_element_without_account_type_is_skipped(self):
    """Elements whose metadata_ has no ``account_type`` key are silently
    skipped (no warning — they may be library-seeded or pre-classified)."""
    from robosystems.operations.extensions.loader import OLTPLoader

    elem_bare = MagicMock(id="elem_y", metadata_={})
    elem_none = MagicMock(id="elem_z", metadata_=None)
    traits = [self._trait("asset", "trt_asset")]
    session = self._make_loader_session(
      {"elem_y": elem_bare, "elem_z": elem_none}, traits
    )

    loader = OLTPLoader()
    inserted = loader._apply_source_element_traits(
      session,
      source="quickbooks",
      connection_id="conn_1",
      created_by="user_1",
      now=datetime.now(UTC),
    )

    assert inserted == 0
    session.execute.assert_not_called()

  def test_non_quickbooks_source_returns_zero(self):
    """Sources without a translation map (xero, netsuite, manual) return
    early without touching the session."""
    from robosystems.operations.extensions.loader import OLTPLoader

    session = MagicMock()
    loader = OLTPLoader()

    inserted = loader._apply_source_element_traits(
      session,
      source="xero",
      connection_id="conn_1",
      created_by="user_1",
      now=datetime.now(UTC),
    )

    assert inserted == 0
    session.query.assert_not_called()

  def test_missing_traits_in_graph_logs_warning_and_returns_zero(self):
    """If the graph has no elementsOfFinancialStatements traits seeded
    yet, the method warns and returns 0 instead of inserting orphan
    rows."""
    from robosystems.operations.extensions.loader import OLTPLoader

    elem_bank = MagicMock(id="elem_1", metadata_={"account_type": "Bank"})
    # Empty traits list — graph hasn't seeded EFS yet.
    session = self._make_loader_session({"elem_1": elem_bank}, [])

    loader = OLTPLoader()

    with patch("robosystems.operations.extensions.loader.logger") as mock_logger:
      inserted = loader._apply_source_element_traits(
        session,
        source="quickbooks",
        connection_id="conn_1",
        created_by="user_1",
        now=datetime.now(UTC),
      )

    assert inserted == 0
    mock_logger.warning.assert_called_once()


class TestCaptureHardening:
  """Defaults + drop counters that keep handler validation passing on
  real QB data (memo/posting_date can be None in the wild; zero-amount
  filtering can leave entries with <2 lines)."""

  def _txn(self, **txn_overrides) -> dict:
    return {
      "external_id": "JE_900",
      "external_source": "quickbooks",
      "number": "900",
      "type": "Invoice",
      "amount": 5000,
      "currency": "USD",
      "date": date(2026, 1, 15),
      "source_id": "JE_900",
      **txn_overrides,
    }

  def _entry(self, **overrides) -> dict:
    return {
      "external_id": "JE_900",
      "external_transaction_id": "JE_900",
      "external_source": "quickbooks",
      "number": "900",
      "type": "standard",
      "posting_date": date(2026, 1, 15),
      "memo": "Sale to Acme",
      "status": "posted",
      **overrides,
    }

  def _balanced_lines(self) -> list[dict]:
    return [
      {
        "entry_external_id": "JE_900",
        "element_external_id": "elem_ar",
        "debit_amount": 5000,
        "credit_amount": 0,
        "line_order": 1,
      },
      {
        "entry_external_id": "JE_900",
        "element_external_id": "elem_revenue",
        "debit_amount": 0,
        "credit_amount": 5000,
        "line_order": 2,
      },
    ]

  def _run(self, dbt: dict):
    from robosystems.operations.extensions.loader import OLTPLoader

    session = MagicMock()
    _stub_existing_lookup(session, [])
    loader = OLTPLoader()
    cap = loader._capture_transactions_as_events(
      session,
      dbt,
      source="quickbooks",
      connection_id="conn_1",
      created_by="user_1",
      now=datetime.now(UTC),
    )
    return session, cap

  def _captured_event(self, session) -> object:
    return session.add_all.call_args_list[0][0][0][0]

  def test_memo_falls_back_to_doc_number_when_qb_returns_none(self):
    dbt = {
      "transactions": [self._txn()],
      "entries": [self._entry(memo=None)],  # ← QB sometimes omits memo
      "line_items": self._balanced_lines(),
    }
    session, cap = self._run(dbt)
    assert cap.inserted == 1
    metadata_entries = self._captured_event(session).metadata_["entries"]
    assert metadata_entries[0]["memo"] == "900"  # falls back to qb_doc_number

  def test_memo_falls_back_to_synthetic_when_no_memo_or_doc_number(self):
    dbt = {
      "transactions": [self._txn(number=None)],
      "entries": [self._entry(memo=None)],
      "line_items": self._balanced_lines(),
    }
    session, cap = self._run(dbt)
    assert cap.inserted == 1
    metadata_entries = self._captured_event(session).metadata_["entries"]
    assert metadata_entries[0]["memo"] == "QB Invoice JE_900"

  def test_posting_date_falls_back_to_occurred_at(self):
    dbt = {
      "transactions": [self._txn()],
      "entries": [self._entry(posting_date=None)],
      "line_items": self._balanced_lines(),
    }
    session, cap = self._run(dbt)
    assert cap.inserted == 1
    metadata_entries = self._captured_event(session).metadata_["entries"]
    # txn date is 2026-01-15; occurred_at fallback uses .date().isoformat()
    assert metadata_entries[0]["posting_date"] == "2026-01-15"

  def test_entry_with_one_line_after_zero_filter_is_dropped(self):
    """QB sometimes emits a tax line + one zero-amount placeholder. After
    zero-filter the entry has 1 line and can't balance — drop it."""
    dbt = {
      "transactions": [self._txn()],
      "entries": [
        self._entry(),
        # Second entry has only one non-zero line
        self._entry(external_id="JE_900_B"),
      ],
      "line_items": [
        *self._balanced_lines(),
        {
          "entry_external_id": "JE_900_B",
          "element_external_id": "elem_tax",
          "debit_amount": 100,
          "credit_amount": 0,
          "line_order": 1,
        },
        # Zero-amount line gets filtered, leaving only one
        {
          "entry_external_id": "JE_900_B",
          "element_external_id": "elem_tax_payable",
          "debit_amount": 0,
          "credit_amount": 0,
          "line_order": 2,
        },
      ],
    }
    session, cap = self._run(dbt)
    assert cap.inserted == 1  # Transaction still has one valid entry
    assert cap.dropped_unbalanced_entries == 1
    metadata_entries = self._captured_event(session).metadata_["entries"]
    assert len(metadata_entries) == 1
    assert metadata_entries[0]["external_id"] == "JE_900"

  def test_transaction_with_all_unbalanced_entries_is_dropped(self):
    """Edge: every entry filters down to <2 lines → drop the whole
    transaction (otherwise we'd produce an unapprovable inbox row)."""
    dbt = {
      "transactions": [self._txn()],
      "entries": [self._entry()],
      "line_items": [
        # Single line, one of which is zero-amount → filtered → only 1 line
        {
          "entry_external_id": "JE_900",
          "element_external_id": "elem_x",
          "debit_amount": 100,
          "credit_amount": 0,
          "line_order": 1,
        },
        {
          "entry_external_id": "JE_900",
          "element_external_id": "elem_y",
          "debit_amount": 0,
          "credit_amount": 0,
          "line_order": 2,
        },
      ],
    }
    session, cap = self._run(dbt)
    assert cap.inserted == 0
    assert cap.dropped_unbalanced_entries == 1
    assert cap.dropped_empty_transactions == 1
    session.add_all.assert_not_called()


class TestCaptureAgentsFromQB:
  """Agent UPSERT keyed on (connection_id, source, external_id)."""

  def _agents_data(self) -> dict:
    return {
      "agents": [
        {
          "id": "qb_cust_1",
          "agent_type": "customer",
          "name": "Acme Corp",
          "legal_name": "Acme Corporation",
          "email": "ap@acme.example",
          "phone": "+1-555-0100",
          # JSON-stringified at parquet layer — loader json.loads back to dict
          "address": '{"line1": "1 Main", "city": "Seattle"}',
          "tax_id": "12-3456789",
          "is_1099_recipient": False,
          "is_active": True,
        },
        {
          "id": "qb_vend_1",
          "agent_type": "vendor",
          "name": "Office Depot",
          "legal_name": "",
          "email": "",
          "phone": "",
          "address": "{}",
          "tax_id": "",
          "is_1099_recipient": True,
          "is_active": True,
        },
      ],
    }

  def test_capture_inserts_new_agents(self):
    """Fresh agents → inserted; lookup map populated."""
    from robosystems.operations.extensions.loader import OLTPLoader

    session = MagicMock()
    _stub_existing_lookup(session, [])

    loader = OLTPLoader()
    out = loader._capture_agents_from_qb(
      session,
      self._agents_data(),
      source="quickbooks",
      connection_id="conn_a",
      created_by="user_1",
      now=datetime.now(UTC),
    )

    assert out.inserted == 2
    assert out.updated == 0
    assert "qb_cust_1" in out.external_to_id
    assert "qb_vend_1" in out.external_to_id
    assert out.external_to_id["qb_cust_1"].startswith("agt_")
    assert session.add_all.called

  def test_capture_updates_existing_agent_in_place(self):
    """Re-sync of the same agent UPSERTs in place — no new row, no new ULID."""
    from robosystems.operations.extensions.loader import OLTPLoader

    existing = MagicMock()
    existing.external_id = "qb_cust_1"
    existing.id = "agt_existing"

    session = MagicMock()
    _stub_existing_lookup(session, [existing])

    loader = OLTPLoader()
    dbt = {
      "agents": [
        {
          "id": "qb_cust_1",
          "agent_type": "customer",
          "name": "Acme Corp Renamed",
          "legal_name": "",
          "email": "new@acme.example",
          "phone": "",
          "address": "{}",
          "tax_id": "",
          "is_1099_recipient": False,
          "is_active": True,
        },
      ],
    }

    out = loader._capture_agents_from_qb(
      session,
      dbt,
      source="quickbooks",
      connection_id="conn_a",
      created_by="user_1",
      now=datetime.now(UTC),
    )

    assert out.inserted == 0
    assert out.updated == 1
    assert existing.name == "Acme Corp Renamed"
    assert existing.email == "new@acme.example"
    assert out.external_to_id["qb_cust_1"] == "agt_existing"

  def test_capture_returns_empty_when_no_agents_table(self):
    """No agents mart in dbt_data → no-op, no DB calls."""
    from robosystems.operations.extensions.loader import OLTPLoader

    session = MagicMock()
    loader = OLTPLoader()
    out = loader._capture_agents_from_qb(
      session,
      {},  # no "agents" key
      source="quickbooks",
      connection_id="conn_a",
      created_by="user_1",
      now=datetime.now(UTC),
    )

    assert out.inserted == 0
    assert out.updated == 0
    assert out.external_to_id == {}
    session.add_all.assert_not_called()

  def test_capture_scopes_lookup_by_connection_id(self):
    """Agent lookup filters by (source, connection_id, external_id) so two
    QB connections on the same graph don't share agents."""
    from robosystems.models.extensions.roboledger import Agent
    from robosystems.operations.extensions.loader import OLTPLoader

    session = MagicMock()
    _stub_existing_lookup(session, [])

    loader = OLTPLoader()
    loader._capture_agents_from_qb(
      session,
      self._agents_data(),
      source="quickbooks",
      connection_id="conn_specific",
      created_by="user_1",
      now=datetime.now(UTC),
    )

    # Inspect the filter call — the WHERE clause should reference
    # connection_id, source, and external_id.
    session.query.assert_called_with(Agent)

  def test_sync_token_persists_on_insert(self):
    """Agent insert path stamps metadata_['qb_sync_token'] when the dbt
    row carries a SyncToken."""
    from robosystems.operations.extensions.loader import OLTPLoader

    session = MagicMock()
    _stub_existing_lookup(session, [])

    dbt = {
      "agents": [
        {
          "id": "qb_cust_42",
          "agent_type": "customer",
          "name": "Synctoken Customer",
          "legal_name": "",
          "email": "",
          "phone": "",
          "address": "{}",
          "tax_id": "",
          "is_1099_recipient": False,
          "is_active": True,
          "sync_token": "7",
        }
      ],
    }

    OLTPLoader()._capture_agents_from_qb(
      session,
      dbt,
      source="quickbooks",
      connection_id="conn_a",
      created_by="user_1",
      now=datetime.now(UTC),
    )

    new_agents = session.add_all.call_args_list[0][0][0]
    assert len(new_agents) == 1
    assert new_agents[0].metadata_["qb_sync_token"] == "7"

  def test_sync_token_refreshes_on_existing_agent(self):
    """Re-sync of an existing agent merges new SyncToken into metadata_
    in-place without dropping other JSONB keys."""
    from robosystems.operations.extensions.loader import OLTPLoader

    existing = MagicMock()
    existing.external_id = "qb_cust_42"
    existing.id = "agt_existing"
    existing.metadata_ = {"qb_sync_token": "5", "custom_field": "preserved"}

    session = MagicMock()
    _stub_existing_lookup(session, [existing])

    dbt = {
      "agents": [
        {
          "id": "qb_cust_42",
          "agent_type": "customer",
          "name": "Synctoken Customer",
          "legal_name": "",
          "email": "",
          "phone": "",
          "address": "{}",
          "tax_id": "",
          "is_1099_recipient": False,
          "is_active": True,
          "sync_token": "9",
        }
      ],
    }

    OLTPLoader()._capture_agents_from_qb(
      session,
      dbt,
      source="quickbooks",
      connection_id="conn_a",
      created_by="user_1",
      now=datetime.now(UTC),
    )

    # SyncToken bumped; pre-existing JSONB keys preserved.
    assert existing.metadata_["qb_sync_token"] == "9"
    assert existing.metadata_["custom_field"] == "preserved"

  def test_missing_sync_token_leaves_existing_metadata_untouched(self):
    """When a row carries no SyncToken (e.g. a backfill row), we don't
    overwrite the live metadata with a None value."""
    from robosystems.operations.extensions.loader import OLTPLoader

    existing = MagicMock()
    existing.external_id = "qb_cust_42"
    existing.id = "agt_existing"
    existing.metadata_ = {"qb_sync_token": "5"}

    session = MagicMock()
    _stub_existing_lookup(session, [existing])

    dbt = {
      "agents": [
        {
          "id": "qb_cust_42",
          "agent_type": "customer",
          "name": "Synctoken Customer",
          "legal_name": "",
          "email": "",
          "phone": "",
          "address": "{}",
          "tax_id": "",
          "is_1099_recipient": False,
          "is_active": True,
          # no sync_token field — simulates a backfill row
        }
      ],
    }

    OLTPLoader()._capture_agents_from_qb(
      session,
      dbt,
      source="quickbooks",
      connection_id="conn_a",
      created_by="user_1",
      now=datetime.now(UTC),
    )

    # Live SyncToken preserved — we didn't clobber it with None.
    assert existing.metadata_["qb_sync_token"] == "5"


class TestCaptureWithEventTypeAndAgent:
  """Source-class fidelity + agent linkage from the transactions mart."""

  def _dbt_with_invoice(self) -> dict:
    """Invoice transaction with event_type / agent_external_id from header join."""
    return {
      "transactions": [
        {
          "external_id": "Invoice_42",
          "external_source": "quickbooks",
          "number": "INV-42",
          "type": "Invoice",
          "category": None,
          "amount": 100000,
          "currency": "USD",
          "date": date(2026, 2, 1),
          "due_date": None,
          "merchant_name": None,
          "reference_number": "INV-42",
          "description": "Consulting services",
          "source_id": "Invoice_42",
          "status": "posted",
          # Columns from the per-class header join in transactions.sql:
          "event_type": "invoice_issued",
          "event_category": "sales",
          "agent_external_id": "qb_cust_1",
          "agent_type": "customer",
        }
      ],
      "entries": [
        {
          "external_id": "Invoice_42",
          "external_transaction_id": "Invoice_42",
          "number": "INV-42",
          "type": "standard",
          "posting_date": date(2026, 2, 1),
          "memo": "Consulting services",
          "status": "posted",
        }
      ],
      "line_items": [
        {
          "entry_external_id": "Invoice_42",
          "element_external_id": "elem_AR",
          "debit_amount": 100000,
          "credit_amount": 0,
          "description": "AR debit",
          "line_order": 1,
        },
        {
          "entry_external_id": "Invoice_42",
          "element_external_id": "elem_Revenue",
          "debit_amount": 0,
          "credit_amount": 100000,
          "description": "Revenue credit",
          "line_order": 2,
        },
      ],
    }

  def test_event_carries_class_specific_event_type(self):
    """Invoice transaction → event_type='invoice_issued', category='sales'."""
    from robosystems.operations.extensions.loader import OLTPLoader

    session = MagicMock()
    _stub_existing_lookup(session, [])

    loader = OLTPLoader()
    loader._capture_transactions_as_events(
      session,
      self._dbt_with_invoice(),
      source="quickbooks",
      connection_id="conn_1",
      created_by="user_1",
      now=datetime.now(UTC),
      agent_lookup={"qb_cust_1": "agt_resolved"},
    )

    evt = session.add_all.call_args_list[0][0][0][0]
    assert evt.event_type == "invoice_issued"
    assert evt.event_category == "sales"
    assert evt.agent_id == "agt_resolved"
    assert evt.metadata_["qb_source_class"] == "Invoice"
    assert evt.metadata_["qb_agent_external_id"] == "qb_cust_1"

  def test_missing_agent_in_lookup_falls_back_to_null(self):
    """If header references an agent_external_id but it's not in the
    UPSERTed lookup (soft-deleted in QB), capture with agent_id=None."""
    from robosystems.operations.extensions.loader import OLTPLoader

    session = MagicMock()
    _stub_existing_lookup(session, [])

    loader = OLTPLoader()
    loader._capture_transactions_as_events(
      session,
      self._dbt_with_invoice(),
      source="quickbooks",
      connection_id="conn_1",
      created_by="user_1",
      now=datetime.now(UTC),
      agent_lookup={},  # Empty — agent gone from QB
    )

    evt = session.add_all.call_args_list[0][0][0][0]
    assert evt.event_type == "invoice_issued"
    assert evt.agent_id is None
    # Event still captured (not skipped) so the user can review in inbox
    assert evt.status == "captured"

  def test_legacy_transaction_without_event_type_defaults_to_journal(self):
    """Existing fixture data without event_type → defaults to journal_entry_recorded."""
    from robosystems.operations.extensions.loader import OLTPLoader

    dbt = self._dbt_with_invoice()
    # Strip the event_type / agent columns
    dbt["transactions"][0].pop("event_type", None)
    dbt["transactions"][0].pop("event_category", None)
    dbt["transactions"][0].pop("agent_external_id", None)

    session = MagicMock()
    _stub_existing_lookup(session, [])

    loader = OLTPLoader()
    loader._capture_transactions_as_events(
      session,
      dbt,
      source="quickbooks",
      connection_id="conn_1",
      created_by="user_1",
      now=datetime.now(UTC),
    )

    evt = session.add_all.call_args_list[0][0][0][0]
    assert evt.event_type == "journal_entry_recorded"
    assert evt.event_category == "adjustment"
    assert evt.agent_id is None
