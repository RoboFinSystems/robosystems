"""Ledger GraphQL resolver tests.

Exercise representative resolvers via `schema.execute_sync()` with mocked
operation calls. The ops layer has its own unit tests (in
`tests/operations/roboinvestor/*` and `tests/routers/ledger/*`); these
tests cover:

1. Schema → resolver → type serialization round-trip
2. Authentication requirement (`require_user`)
3. Null propagation on `None`/missing rows
4. Graceful null on `ProgrammingError` (schema-not-initialized)
5. The recursive `AccountTreeNode` round-trip
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import UTC, date, datetime
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy.exc import ProgrammingError

from robosystems.graphql.schema import schema
from robosystems.models.api.event_block import EventBlockEnvelope
from robosystems.models.api.extensions.accounts import (
  AccountTreeNode as PydAccountTreeNode,
)
from robosystems.models.api.extensions.accounts import (
  AccountTreeResponse,
)
from robosystems.models.api.extensions.agent import LedgerAgentResponse
from robosystems.models.api.extensions.entity import LedgerEntityResponse
from robosystems.models.api.extensions.reports import ReportBundleDownloadResponse
from robosystems.operations.roboledger.entity_scope import EntityNotInGraphError

GRAPH_ID = "kg01234567890abcdef"


def _make_user() -> MagicMock:
  user = MagicMock()
  user.id = "usr_test"
  user.email = "test@example.com"
  return user


def _ctx(
  user: MagicMock | None = None,
  *,
  schema_extensions: tuple[str, ...] = ("roboledger",),
  graph_type: str = "entity",
) -> dict:
  """Build a fake Strawberry context.

  Tests using `schema.execute_sync(context_value=...)` bypass
  `get_context` entirely, so `graph_id` and `user` need to be passed
  in by hand. Auth + graph access are normally enforced in
  `get_context` before resolvers run; tests assume they passed.
  `schema_extensions` defaults to `("roboledger",)` so the per-domain
  feature gate (`require_extension`) passes for ledger resolvers.
  """
  return {
    "request": MagicMock(),
    "user": user or _make_user(),
    "graph_id": GRAPH_ID,
    "schema_extensions": schema_extensions,
    "graph_type": graph_type,
  }


@contextmanager
def _patch_session():
  """Patch `extensions_session` to return a mock session.

  Resolver modules import `extensions_session` inside the function
  body (local import), so the patch target is
  `robosystems.db.extensions.extensions_session`.
  """
  mock_session = MagicMock()
  mock_ctx_mgr = MagicMock()
  mock_ctx_mgr.__enter__ = MagicMock(return_value=mock_session)
  mock_ctx_mgr.__exit__ = MagicMock(return_value=False)

  with patch("robosystems.db.extensions.extensions_session", return_value=mock_ctx_mgr):
    yield mock_session


class TestAuthentication:
  def test_unauthenticated_user_gets_graphql_error(self) -> None:
    result = schema.execute_sync(
      "query { entity { id name } }",
      context_value={
        "request": MagicMock(),
        "user": None,
        "graph_id": GRAPH_ID,
        "schema_extensions": (),
        "graph_type": "",
      },
    )
    assert result.errors is not None
    assert any("Authentication required" in str(e.message) for e in result.errors)
    assert result.data == {"entity": None}


class TestExtensionGate:
  """Resolver-level `require_extension` check.

  `get_context` populates `schema_extensions` from the platform DB;
  data resolvers call `require_extension(info, "roboledger")` via the
  shared `_open_session` opener. A graph without roboledger must get a
  clean `EXTENSION_NOT_PROVISIONED` error, not a schema-missing 500.
  """

  def test_entity_graph_without_roboledger_extension(self) -> None:
    result = schema.execute_sync(
      "query { entity { id name } }",
      context_value=_ctx(schema_extensions=()),
    )
    assert result.errors is not None
    assert any(
      "none of roboledger, roboinvestor is provisioned" in str(e.message)
      for e in result.errors
    )

  def test_graph_with_only_roboinvestor_rejects_ledger_queries(self) -> None:
    result = schema.execute_sync(
      "query { fiscalCalendar { closedThrough } }",
      context_value=_ctx(schema_extensions=("roboinvestor",)),
    )
    assert result.errors is not None
    assert any(
      "EXTENSION_NOT_PROVISIONED" in str((e.extensions or {}).get("code", ""))
      for e in result.errors
    )

  @pytest.mark.parametrize(
    "query",
    [
      "{ libraryTaxonomies { __typename } }",
      "{ libraryElements(limit: 1) { __typename } }",
    ],
  )
  def test_library_reads_need_an_extension_off_the_library_graph(self, query) -> None:
    """A tenant's library rows live in its extensions schema; a graph with
    neither extension has none, so the read is refused cleanly instead of
    failing deep in the database."""
    with patch(
      "robosystems.db.extensions.extensions_session",
      side_effect=AssertionError("no session for a graph without an extension"),
    ):
      result = schema.execute_sync(query, context_value=_ctx(schema_extensions=()))
    assert result.errors is not None
    assert all(
      (e.extensions or {}).get("code") == "EXTENSION_NOT_PROVISIONED"
      for e in result.errors
    )

  def test_hello_probe_still_works_without_extension(self) -> None:
    """The liveness probe must stay reachable even on graphs without
    extensions — it never calls `require_extension`."""
    user = _make_user()
    user.email = "probe@example.com"
    result = schema.execute_sync(
      "query { hello }",
      context_value=_ctx(user=user, schema_extensions=()),
    )
    assert result.errors is None
    assert result.data == {"hello": "hello, probe@example.com"}

  def test_repository_graph_with_extension_is_allowed(self) -> None:
    """Lock in the intentional asymmetry with the REST gate.

    Repository graphs (e.g. SEC) declare `schema_extensions=["roboledger"]`
    in their manifest so ledger-shaped reads work against the shared
    data. GraphQL queries on such a graph must NOT be blocked — if
    this test starts failing, someone added a `graph_type ==
    "repository"` check to `require_extension` and broke SEC access.
    See the docstring on `graphql/resolvers/_common.py:require_extension`.
    """
    mock_response = LedgerEntityResponse(
      id="ent_sec",
      name="SEC EDGAR",
      status="active",
      is_parent=True,
      source="native",
    )
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.entity.get_entity",
        return_value=mock_response,
      ),
    ):
      result = schema.execute_sync(
        "query { entity { id name } }",
        context_value=_ctx(graph_type="repository"),
      )
    assert result.errors is None
    assert result.data is not None
    assert result.data["entity"]["id"] == "ent_sec"


class TestEntityResolver:
  def test_returns_entity_when_found(self) -> None:
    mock_response = LedgerEntityResponse(
      id="ent_01",
      name="Acme Corp",
      legal_name="Acme Corporation LLC",
      status="active",
      is_parent=True,
      source="native",
    )

    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.entity.get_entity",
        return_value=mock_response,
      ),
    ):
      result = schema.execute_sync(
        "query { entity { id name legalName status source } }",
        context_value=_ctx(),
      )

    assert result.errors is None
    assert result.data is not None
    assert result.data["entity"]["id"] == "ent_01"
    assert result.data["entity"]["name"] == "Acme Corp"
    assert result.data["entity"]["legalName"] == "Acme Corporation LLC"

  def test_returns_null_when_entity_missing(self) -> None:
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.entity.get_entity",
        return_value=None,
      ),
    ):
      result = schema.execute_sync(
        "query { entity { id name } }",
        context_value=_ctx(),
      )

    assert result.errors is None
    assert result.data == {"entity": None}

  def test_names_a_subsidiary_by_id(self) -> None:
    sub = LedgerEntityResponse(
      id="ent_sub",
      name="Maple Court LLC",
      status="active",
      is_parent=False,
      parent_entity_id="ent_01",
      ownership_pct=100.0,
      consolidation_method="full",
      joined_on=date(2026, 3, 1),
    )
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.entity.get_entity",
        return_value=sub,
      ) as get_entity,
    ):
      result = schema.execute_sync(
        'query { entity(entityId: "ent_sub") { id parentEntityId ownershipPct '
        "consolidationMethod entityRole joinedOn leftOn } }",
        context_value=_ctx(),
      )

    assert result.errors is None
    assert result.data == {
      "entity": {
        "id": "ent_sub",
        "parentEntityId": "ent_01",
        "ownershipPct": 100.0,
        "consolidationMethod": "full",
        "entityRole": "operating",
        "joinedOn": "2026-03-01",
        "leftOn": None,
      }
    }
    assert get_entity.call_args.args[1] == "ent_sub"

  def test_an_id_outside_the_graph_is_its_own_error(self) -> None:
    """Not `LEDGER_NOT_INITIALIZED`: the ledger is there, the id is not its."""
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.entity.get_entity",
        side_effect=EntityNotInGraphError("Entity 'ent_x' not found in this graph."),
      ),
    ):
      result = schema.execute_sync(
        'query { entity(entityId: "ent_x") { id } }',
        context_value=_ctx(),
      )

    assert result.errors is not None
    assert "not found in this graph" in result.errors[0].message
    assert not result.errors[0].extensions

  def test_raises_typed_error_when_schema_not_initialized(self) -> None:
    """Schema-missing errors must surface as a typed GraphQL error.

    Regression: an earlier version returned `{entity: null}` here,
    making "ledger not initialized" indistinguishable from "no
    parent entity row exists yet" on the client. The new contract
    raises `LEDGER_NOT_INITIALIZED` so frontends and agents can
    branch on the code.
    """
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.entity.get_entity",
        side_effect=ProgrammingError("stmt", {}, Exception("schema missing")),
      ),
    ):
      result = schema.execute_sync(
        "query { entity { id name } }",
        context_value=_ctx(),
      )

    assert result.errors is not None
    err = result.errors[0]
    assert "Ledger not initialized" in err.message
    assert err.extensions == {"code": "LEDGER_NOT_INITIALIZED"}


class TestEntityReadsOnInvestorGraphs:
  """An investor-only graph holds its fund's entity row and the companies that
  shared reports with it; Entity Info and the issuer picker read them."""

  def test_entity_reads_on_an_investor_only_graph(self) -> None:
    fund = LedgerEntityResponse(
      id="ent_fund", name="Harbor Fund", status="active", is_parent=True
    )
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.entity.get_entity",
        return_value=fund,
      ),
    ):
      result = schema.execute_sync(
        "query { entity { id name } }",
        context_value=_ctx(schema_extensions=("roboinvestor",)),
      )

    assert result.errors is None
    assert result.data == {"entity": {"id": "ent_fund", "name": "Harbor Fund"}}

  def test_linked_entities_list_on_an_investor_only_graph(self) -> None:
    linked = [
      LedgerEntityResponse(
        id="ent_issuer", name="Issuer Co", status="active", source="linked"
      )
    ]
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.entity.list_entities",
        return_value=linked,
      ) as list_entities,
    ):
      result = schema.execute_sync(
        'query { entities(source: "linked") { id name source } }',
        context_value=_ctx(schema_extensions=("roboinvestor",)),
      )

    assert result.errors is None
    assert result.data == {
      "entities": [{"id": "ent_issuer", "name": "Issuer Co", "source": "linked"}]
    }
    assert list_entities.call_args.kwargs == {"source": "linked"}


class TestEntitiesResolver:
  def test_lists_multiple_entities(self) -> None:
    entities = [
      LedgerEntityResponse(id=f"ent_{i}", name=f"Entity {i}", status="active")
      for i in range(3)
    ]

    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.entity.list_entities",
        return_value=entities,
      ),
    ):
      result = schema.execute_sync(
        "query { entities { id name } }",
        context_value=_ctx(),
      )

    assert result.errors is None
    assert result.data is not None
    assert len(result.data["entities"]) == 3
    assert result.data["entities"][0]["id"] == "ent_0"

  def test_raises_typed_error_on_schema_error_for_list(self) -> None:
    """List resolvers also surface schema errors instead of returning []."""
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.entity.list_entities",
        side_effect=ValueError("bad graph_id"),
      ),
    ):
      result = schema.execute_sync(
        "query { entities { id } }",
        context_value=_ctx(),
      )

    assert result.errors is not None
    err = result.errors[0]
    assert err.extensions == {"code": "LEDGER_NOT_INITIALIZED"}


class TestAgentResolvers:
  def _agent(self) -> LedgerAgentResponse:
    return LedgerAgentResponse(
      id="agt_01",
      agent_type="vendor",
      name="Vendor Co",
      source="native",
      external_id="ven_123",
      is_active=True,
      is_1099_recipient=False,
    )

  def test_returns_agent_when_found(self) -> None:
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.agent.get_agent",
        return_value=self._agent(),
      ),
    ):
      result = schema.execute_sync(
        'query { agent(id: "agt_01") { id name agentType source externalId } }',
        context_value=_ctx(),
      )

    assert result.errors is None
    assert result.data == {
      "agent": {
        "id": "agt_01",
        "name": "Vendor Co",
        "agentType": "vendor",
        "source": "native",
        "externalId": "ven_123",
      }
    }

  def test_agent_raises_typed_error_when_schema_not_initialized(self) -> None:
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.agent.get_agent",
        side_effect=ProgrammingError("stmt", {}, Exception("schema missing")),
      ),
    ):
      result = schema.execute_sync(
        'query { agent(id: "agt_01") { id } }',
        context_value=_ctx(),
      )

    assert result.errors is not None
    assert result.errors[0].extensions == {"code": "LEDGER_NOT_INITIALIZED"}

  def test_agents_raises_typed_error_when_schema_not_initialized(self) -> None:
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.agent.list_agents",
        side_effect=ValueError("bad graph_id"),
      ),
    ):
      result = schema.execute_sync(
        "query { agents { id } }",
        context_value=_ctx(),
      )

    assert result.errors is not None
    assert result.errors[0].extensions == {"code": "LEDGER_NOT_INITIALIZED"}

  @pytest.mark.asyncio
  async def test_agent_balances_load_once_per_request(self) -> None:
    """Balances on an agent list are one query per request, not one per agent
    per alias — the per-item lookup let one query fan out to thousands."""
    from robosystems.models.api.extensions.ar_ap import OpenBalanceByAgent

    agents = [
      self._agent().model_copy(update={"id": agent_id}) for agent_id in ("a1", "a2")
    ]
    balances = [
      OpenBalanceByAgent(
        agent_id="a1", open_balance_cents=500, open_event_count=1, currency="USD"
      )
    ]
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.agent.list_agents",
        return_value=agents,
      ),
      patch(
        "robosystems.operations.roboledger.reads.ar_ap.list_open_receivables_by_agent",
        return_value=balances,
      ) as list_receivables,
    ):
      result = await schema.execute(
        "query { x: agents { id openReceivable { openBalanceCents } }"
        " y: agents { id openReceivable { openBalanceCents } } }",
        context_value=_ctx(),
      )

    assert result.errors is None
    assert list_receivables.call_count == 1
    expected = [
      {"id": "a1", "openReceivable": {"openBalanceCents": 500}},
      {"id": "a2", "openReceivable": None},
    ]
    assert result.data == {"x": expected, "y": expected}


class TestEventBlockResolvers:
  """Inbox surface — event_block(id) + event_blocks(filters)."""

  def _event(
    self,
    *,
    id: str = "evt_01",
    status: str = "captured",
    source: str = "quickbooks",
    metadata: dict | None = None,
    document_id: str | None = None,
  ) -> EventBlockEnvelope:
    return EventBlockEnvelope(
      id=id,
      event_type="journal_entry_recorded",
      event_category="adjustment",
      event_class="economic",
      status=status,
      occurred_at=datetime(2026, 4, 15, 12, tzinfo=UTC),
      effective_at=None,
      source=source,
      external_id="qb_txn_42",
      external_url=None,
      amount=12345,
      currency="USD",
      description="Sale of widgets",
      metadata=metadata or {"qb_txn_type": "Invoice", "lines": []},
      dimension_ids=["dim_class_a"],
      agent_id="agt_customer_1",
      resource_type=None,
      resource_element_id=None,
      replaced_by_event_id=None,
      replaces_event_id=None,
      obligated_by_event_id=None,
      discharges_event_id=None,
      document_id=document_id,
      created_at=datetime(2026, 4, 16, 9, tzinfo=UTC),
      created_by="system",
    )

  @pytest.mark.asyncio
  async def test_triggered_entries_load_once_for_every_event_listed(self) -> None:
    """What each event posted, from one query for the whole list."""
    from robosystems.models.api.extensions.transactions import (
      LedgerJournalEntryResponse,
    )

    entry = LedgerJournalEntryResponse(
      id="je_1",
      type="standard",
      status="posted",
      posting_date=date(2026, 4, 15),
      triggered_by_event_id="evt_01",
      triggered_by_event_type="journal_entry_recorded",
      line_items=[],
      total_debit=0.0,
      total_credit=0.0,
      balanced=True,
    )
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.event_block.list_event_blocks",
        return_value=[self._event(id="evt_01"), self._event(id="evt_02")],
      ),
      patch(
        "robosystems.operations.roboledger.reads.journal_entries.entries_by_event",
        return_value={"evt_01": [entry]},
      ) as read,
    ):
      result = await schema.execute(
        "query { eventBlocks { id triggeredEntries { id triggeredByEventType } } }",
        context_value=_ctx(),
      )

    assert result.errors is None, result.errors
    assert read.call_count == 1
    assert sorted(read.call_args.args[1]) == ["evt_01", "evt_02"]
    assert result.data == {
      "eventBlocks": [
        {
          "id": "evt_01",
          "triggeredEntries": [
            {"id": "je_1", "triggeredByEventType": "journal_entry_recorded"}
          ],
        },
        {"id": "evt_02", "triggeredEntries": []},
      ]
    }

  @pytest.mark.asyncio
  async def test_event_blocks_filters_by_the_sources_own_id(self) -> None:
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.event_block.list_event_blocks",
        return_value=[self._event(id="evt_01", source="netsuite-uk")],
      ) as read,
      patch(
        "robosystems.operations.roboledger.reads.journal_entries.entries_by_event",
        return_value={},
      ),
    ):
      result = await schema.execute(
        'query { eventBlocks(source: "netsuite-uk", externalId: "JE-1") '
        "{ id externalId } }",
        context_value=_ctx(),
      )

    assert result.errors is None, result.errors
    assert read.call_args.kwargs["source"] == "netsuite-uk"
    assert read.call_args.kwargs["external_id"] == "JE-1"
    assert result.data == {"eventBlocks": [{"id": "evt_01", "externalId": "qb_txn_42"}]}

  def test_returns_event_when_found(self) -> None:
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.event_block.get_event_block",
        return_value=self._event(),
      ),
    ):
      result = schema.execute_sync(
        """
        query {
          eventBlock(id: "evt_01") {
            id
            eventType
            eventCategory
            eventClass
            status
            source
            externalId
            amount
            currency
            metadata
            dimensionIds
            agentId
          }
        }
        """,
        context_value=_ctx(),
      )

    assert result.errors is None
    assert result.data is not None
    block = result.data["eventBlock"]
    assert block["id"] == "evt_01"
    assert block["eventType"] == "journal_entry_recorded"
    assert block["status"] == "captured"
    assert block["source"] == "quickbooks"
    assert block["externalId"] == "qb_txn_42"
    assert block["amount"] == 12345
    assert block["currency"] == "USD"
    # JSON scalar — passes the dict through verbatim.
    assert block["metadata"] == {"qb_txn_type": "Invoice", "lines": []}
    assert block["dimensionIds"] == ["dim_class_a"]
    assert block["agentId"] == "agt_customer_1"

  def test_names_the_document_the_event_rests_on(self) -> None:
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.event_block.get_event_block",
        return_value=self._event(document_id="doc_bill_1"),
      ),
    ):
      result = schema.execute_sync(
        'query { eventBlock(id: "evt_01") { id documentId } }',
        context_value=_ctx(),
      )

    assert result.errors is None
    assert result.data == {"eventBlock": {"id": "evt_01", "documentId": "doc_bill_1"}}

  def test_returns_null_when_event_missing(self) -> None:
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.event_block.get_event_block",
        return_value=None,
      ),
    ):
      result = schema.execute_sync(
        'query { eventBlock(id: "evt_missing") { id } }',
        context_value=_ctx(),
      )

    assert result.errors is None
    assert result.data == {"eventBlock": None}

  def test_event_blocks_lists_with_filters(self) -> None:
    events = [self._event(id=f"evt_{i:02d}", status="captured") for i in range(3)]
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.event_block.list_event_blocks",
        return_value=events,
      ) as list_mock,
    ):
      result = schema.execute_sync(
        """
        query {
          eventBlocks(status: "captured", source: "quickbooks", limit: 10) {
            id
            status
            source
          }
        }
        """,
        context_value=_ctx(),
      )

    assert result.errors is None
    assert result.data is not None
    assert len(result.data["eventBlocks"]) == 3
    assert result.data["eventBlocks"][0]["id"] == "evt_00"
    # Filter args are forwarded to the ops layer.
    list_mock.assert_called_once()
    kwargs = list_mock.call_args.kwargs
    assert kwargs["status"] == "captured"
    assert kwargs["source"] == "quickbooks"
    assert kwargs["limit"] == 10
    assert kwargs["offset"] == 0

  def test_event_blocks_reconciling_item_filter_and_field(self) -> None:
    drifted = self._event(id="evt_drift", status="committed")
    drifted.is_reconciling_item = True
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.event_block.list_event_blocks",
        return_value=[drifted],
      ) as list_mock,
    ):
      result = schema.execute_sync(
        """
        query {
          eventBlocks(isReconcilingItem: true) {
            id
            isReconcilingItem
          }
        }
        """,
        context_value=_ctx(),
      )

    assert result.errors is None
    assert result.data is not None
    (block,) = result.data["eventBlocks"]
    assert block["id"] == "evt_drift"
    assert block["isReconcilingItem"] is True
    assert list_mock.call_args.kwargs["is_reconciling_item"] is True

  def test_event_block_raises_typed_error_when_schema_not_initialized(self) -> None:
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.event_block.get_event_block",
        side_effect=ProgrammingError("stmt", {}, Exception("schema missing")),
      ),
    ):
      result = schema.execute_sync(
        'query { eventBlock(id: "evt_01") { id } }',
        context_value=_ctx(),
      )

    assert result.errors is not None
    assert result.errors[0].extensions == {"code": "LEDGER_NOT_INITIALIZED"}

  def test_event_blocks_raises_typed_error_when_schema_not_initialized(self) -> None:
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.event_block.list_event_blocks",
        side_effect=ValueError("bad graph_id"),
      ),
    ):
      result = schema.execute_sync(
        "query { eventBlocks { id } }",
        context_value=_ctx(),
      )

    assert result.errors is not None
    assert result.errors[0].extensions == {"code": "LEDGER_NOT_INITIALIZED"}


class TestAccountTreeResolver:
  """The recursive `AccountTreeNode` round-trip is the highest-risk part
  of the schema because the Pydantic decorator can't synthesize it."""

  def _tree(self) -> AccountTreeResponse:
    # Build a 3-level tree: Assets → Current Assets → Cash
    cash = PydAccountTreeNode(
      id="e_cash",
      code="1000",
      name="Cash",
      classification="asset",
      balance_type="debit",
      depth=3,
      is_active=True,
      children=[],
    )
    current_assets = PydAccountTreeNode(
      id="e_current",
      code="100",
      name="Current Assets",
      classification="asset",
      balance_type="debit",
      depth=2,
      is_active=True,
      children=[cash],
    )
    assets = PydAccountTreeNode(
      id="e_assets",
      code="1",
      name="Assets",
      classification="asset",
      balance_type="debit",
      depth=1,
      is_active=True,
      children=[current_assets],
    )
    return AccountTreeResponse(roots=[assets], total_accounts=3)

  def test_three_level_tree_serializes(self) -> None:
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.accounts.get_account_tree",
        return_value=self._tree(),
      ),
    ):
      result = schema.execute_sync(
        """
        query {
          accountTree {
            totalAccounts
            roots {
              id
              name
              children {
                id
                name
                children {
                  id
                  name
                  children { id }
                }
              }
            }
          }
        }
        """,
        context_value=_ctx(),
      )

    assert result.errors is None, result.errors
    assert result.data is not None
    tree = result.data["accountTree"]
    assert tree["totalAccounts"] == 3
    assert tree["roots"][0]["name"] == "Assets"
    assert tree["roots"][0]["children"][0]["name"] == "Current Assets"
    assert tree["roots"][0]["children"][0]["children"][0]["name"] == "Cash"
    # Leaf has empty children, not null
    assert tree["roots"][0]["children"][0]["children"][0]["children"] == []

  def test_empty_tree(self) -> None:
    empty = AccountTreeResponse(roots=[], total_accounts=0)
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.accounts.get_account_tree",
        return_value=empty,
      ),
    ):
      result = schema.execute_sync(
        "query { accountTree { totalAccounts roots { id } } }",
        context_value=_ctx(),
      )

    assert result.errors is None
    assert result.data == {"accountTree": {"totalAccounts": 0, "roots": []}}


class TestSummaryResolver:
  def test_builds_summary_from_counts(self) -> None:
    from datetime import date

    from robosystems.operations.roboledger.reads.summary import LedgerCounts

    counts = LedgerCounts(
      account_count=42,
      transaction_count=100,
      entry_count=200,
      line_item_count=400,
      earliest_transaction_date=date(2024, 1, 1),
      latest_transaction_date=date(2024, 12, 31),
    )

    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.summary.get_ledger_counts",
        return_value=counts,
      ),
    ):
      result = schema.execute_sync(
        """
        query {
          summary {
            graphId
            accountCount
            transactionCount
            entryCount
            lineItemCount
            earliestTransactionDate
            latestTransactionDate
          }
        }
        """,
        context_value=_ctx(),
      )

    assert result.errors is None
    summary = result.data["summary"]
    assert summary["graphId"] == GRAPH_ID
    assert summary["accountCount"] == 42
    assert summary["transactionCount"] == 100
    assert summary["earliestTransactionDate"] == "2024-01-01"


class TestHelloResolver:
  def test_returns_greeting_with_email(self) -> None:
    user = _make_user()
    user.email = "alice@example.com"
    result = schema.execute_sync(
      "query { hello }",
      context_value={
        "request": MagicMock(),
        "user": user,
        "graph_id": GRAPH_ID,
        "schema_extensions": ("roboledger",),
        "graph_type": "entity",
      },
    )
    assert result.errors is None
    assert result.data == {"hello": "hello, alice@example.com"}


class TestPaginationBounds:
  """Mirror the retired REST `Query(..., ge=N, le=M)` validation.

  GraphQL doesn't have native scalar bounds, so resolvers call
  `_validate_pagination(limit, offset)` and raise a clean GraphQL
  error rather than passing unbounded values through to SQL.
  """

  def test_limit_too_small_rejected(self) -> None:
    result = schema.execute_sync(
      "query { accounts(limit: 0) { pagination { total } } }",
      context_value=_ctx(),
    )
    assert result.errors is not None
    assert any("limit must be between" in str(e.message) for e in result.errors)

  def test_limit_too_large_rejected(self) -> None:
    result = schema.execute_sync(
      "query { accounts(limit: 5000) { pagination { total } } }",
      context_value=_ctx(),
    )
    assert result.errors is not None
    assert any("limit must be between" in str(e.message) for e in result.errors)

  def test_negative_offset_rejected(self) -> None:
    result = schema.execute_sync(
      "query { accounts(offset: -1) { pagination { total } } }",
      context_value=_ctx(),
    )
    assert result.errors is not None
    assert any("offset must be" in str(e.message) for e in result.errors)

  def test_bounds_apply_to_transactions_too(self) -> None:
    result = schema.execute_sync(
      "query { transactions(limit: 99999) { pagination { total } } }",
      context_value=_ctx(),
    )
    assert result.errors is not None
    assert any("limit must be between" in str(e.message) for e in result.errors)

  def test_bounds_apply_to_agents_too(self) -> None:
    result = schema.execute_sync(
      "query { agents(limit: 0) { id } }",
      context_value=_ctx(),
    )
    assert result.errors is not None
    assert any("limit must be between" in str(e.message) for e in result.errors)


class TestReportPackageResolver:
  """GraphQL ``reportPackage(reportId)`` field — Plan-C package mode read."""

  def _make_envelope(self):
    """Minimal ReportPackageEnvelope for resolver projection tests."""
    from datetime import UTC
    from datetime import date as _date
    from datetime import datetime as _dt

    from robosystems.models.api.extensions.report_package import (
      ReportPackageEnvelope,
    )

    return ReportPackageEnvelope(
      id="rpt_01",
      name="Q1 2026 Statements",
      description=None,
      taxonomy_id="tax_usgaap_reporting",
      period_type="quarterly",
      period_start=_date(2026, 1, 1),
      period_end=_date(2026, 3, 31),
      generation_status="complete",
      last_generated=_dt(2026, 4, 1, tzinfo=UTC),
      filing_status="filed",
      filed_at=_dt(2026, 4, 15, tzinfo=UTC),
      filed_by="usr_01",
      supersedes_id=None,
      superseded_by_id=None,
      source_graph_id=None,
      source_report_id=None,
      shared_at=None,
      entity_name="Acme LLC",
      ai_generated=False,
      created_at=_dt(2026, 4, 1, tzinfo=UTC),
      created_by="usr_01",
      items=[],
    )

  def test_returns_package_when_found(self) -> None:
    envelope = self._make_envelope()
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.reports.get_report_package",
        return_value=envelope,
      ),
    ):
      result = schema.execute_sync(
        """
        query Q($id: String!) {
          reportPackage(reportId: $id) {
            id name filingStatus filedBy entityName items { factSetId }
          }
        }
        """,
        variable_values={"id": "rpt_01"},
        context_value=_ctx(),
      )

    assert result.errors is None
    assert result.data is not None
    pkg = result.data["reportPackage"]
    assert pkg["id"] == "rpt_01"
    assert pkg["filingStatus"] == "filed"
    assert pkg["filedBy"] == "usr_01"
    assert pkg["entityName"] == "Acme LLC"
    assert pkg["items"] == []

  def test_returns_null_when_report_missing(self) -> None:
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.reports.get_report_package",
        return_value=None,
      ),
    ):
      result = schema.execute_sync(
        "query Q($id: String!) { reportPackage(reportId: $id) { id } }",
        variable_values={"id": "rpt_missing"},
        context_value=_ctx(),
      )
    assert result.errors is None
    assert result.data == {"reportPackage": None}

  def test_raises_typed_error_when_schema_not_initialized(self) -> None:
    with (
      _patch_session(),
      patch(
        "robosystems.operations.roboledger.reads.reports.get_report_package",
        side_effect=ProgrammingError("stmt", {}, Exception("schema missing")),
      ),
    ):
      result = schema.execute_sync(
        "query Q($id: String!) { reportPackage(reportId: $id) { id } }",
        variable_values={"id": "rpt_01"},
        context_value=_ctx(),
      )

    assert result.errors is not None
    err = result.errors[0]
    assert "Ledger not initialized" in err.message
    assert err.extensions == {"code": "LEDGER_NOT_INITIALIZED"}


class TestReportsLifecycle:
  """`reports(lifecycle:)` forwards the filter; the default hides archived."""

  _TARGET = "robosystems.operations.roboledger.reads.reports.list_reports"

  def _run(self, query: str):
    from robosystems.models.api.extensions.reports import ReportListResponse

    with (
      _patch_session(),
      patch(self._TARGET, return_value=ReportListResponse(reports=[])) as mock,
    ):
      result = schema.execute_sync(query, context_value=_ctx())
    assert result.errors is None
    return mock.call_args.kwargs["lifecycle"]

  def test_default_is_current(self) -> None:
    from robosystems.models.api.extensions.reports import ReportLifecycle

    assert self._run("{ reports { reports { id } } }") == ReportLifecycle.CURRENT

  def test_archived_is_forwarded(self) -> None:
    from robosystems.models.api.extensions.reports import ReportLifecycle

    lifecycle = self._run("{ reports(lifecycle: ARCHIVED) { reports { id } } }")
    assert lifecycle == ReportLifecycle.ARCHIVED


class TestReportsSections:
  """`reports` reads each report's sections only when the query selects them."""

  _TARGET = "robosystems.operations.roboledger.reads.reports.list_reports"

  def _sections(self, query: str) -> bool:
    from robosystems.models.api.extensions.reports import ReportListResponse

    with (
      _patch_session(),
      patch(self._TARGET, return_value=ReportListResponse(reports=[])) as mock,
    ):
      result = schema.execute_sync(query, context_value=_ctx())
    assert result.errors is None
    return mock.call_args.kwargs["sections"]

  def test_a_list_that_does_not_select_them_does_not_read_them(self) -> None:
    assert self._sections("{ reports { reports { id name entityName } } }") is False

  def test_a_list_that_selects_them_reads_them(self) -> None:
    query = "{ reports { reports { id structures { id name blockType } } } }"
    assert self._sections(query) is True

  def test_a_selection_inside_a_fragment_counts(self) -> None:
    query = """
      query { reports { reports { id ...Sections } } }
      fragment Sections on Report { structures { id } }
    """
    assert self._sections(query) is True

  def test_a_selection_switched_off_by_a_directive_does_not_count(self) -> None:
    from robosystems.models.api.extensions.reports import ReportListResponse

    query = """
      query List($sections: Boolean!) {
        reports { reports { id structures @include(if: $sections) { id } } }
      }
    """
    for wanted in (False, True):
      with (
        _patch_session(),
        patch(self._TARGET, return_value=ReportListResponse(reports=[])) as mock,
      ):
        result = schema.execute_sync(
          query, variable_values={"sections": wanted}, context_value=_ctx()
        )
      assert result.errors is None
      assert mock.call_args.kwargs["sections"] is wanted

    skipped = "{ reports { reports { id structures @skip(if: true) { id } } } }"
    assert self._sections(skipped) is False
    in_a_skipped_fragment = """
      query { reports { reports { id ... on Report @skip(if: true) { structures { id } } } } }
    """
    assert self._sections(in_a_skipped_fragment) is False

  def test_an_inline_fragment_that_names_no_type_is_read(self) -> None:
    """`... { }` is valid GraphQL; so is a directive on it."""
    assert self._sections("{ reports { reports { id ... { name } } } }") is False
    assert (
      self._sections("{ reports { reports { ... { structures { id } } } } }") is True
    )
    assert (
      self._sections("{ reports { ... { reports { structures { id } } } } }") is True
    )
    gated = (
      "{ reports { reports { id ... @include(if: false) { structures { id } } } } }"
    )
    assert self._sections(gated) is False

  def test_the_same_field_stated_twice_is_read_if_either_asks(self) -> None:
    twice = """
      { reports { reports { id } } reports { reports { structures { id } } } }
    """
    assert self._sections(twice) is True
    first_left_out = """
      { reports { reports {
        structures @include(if: false) { id }
        structures { name }
      } } }
    """
    assert self._sections(first_left_out) is True

  def test_a_field_named_alike_elsewhere_does_not_count(self) -> None:
    """Only `reports.reports.structures`; an alias does not hide it either."""
    assert self._sections("{ reports { structures: reports { id } } }") is False
    assert self._sections("{ reports { reports { s: structures { id } } } }") is True


class TestReportDownloadUrl:
  """`reportDownloadUrl` resolver — presigned-URL read that replaced the
  retired `GET .../reports/{id}/download` REST endpoint."""

  _TARGET = "robosystems.operations.roboledger.reads.reports.get_report_download_url"

  def test_defaults_to_the_holon(self) -> None:
    mock_response = ReportBundleDownloadResponse(
      download_url="https://signed.example/holon",
      expires_at=datetime(2030, 1, 1, tzinfo=UTC),
      content_type="application/ld+json",
      format="holon-jsonld",
      generation_count=3,
    )
    with _patch_session(), patch(self._TARGET, return_value=mock_response) as m:
      result = schema.execute_sync(
        'query { reportDownloadUrl(reportId: "rpt_1") '
        "{ downloadUrl contentType format generationCount } }",
        context_value=_ctx(),
      )

    assert result.errors is None
    assert result.data is not None
    node = result.data["reportDownloadUrl"]
    assert node["downloadUrl"] == "https://signed.example/holon"
    assert node["format"] == "holon-jsonld"
    assert node["generationCount"] == 3
    assert m.call_args.kwargs["flavor"] == "holon-jsonld"

  def test_the_flat_json_ld_format_is_gone_from_the_schema(self) -> None:
    result = schema.execute_sync(
      'query { reportDownloadUrl(reportId: "rpt_1", format: JSONLD) { format } }',
      context_value=_ctx(),
    )
    assert result.errors is not None

  def test_passes_xbrl_format_through_to_ops(self) -> None:
    mock_response = ReportBundleDownloadResponse(
      download_url="https://signed.example/xbrl",
      expires_at=datetime(2030, 1, 1, tzinfo=UTC),
      content_type="application/zip",
      format="xbrl-2.1",
      generation_count=3,
    )
    with _patch_session(), patch(self._TARGET, return_value=mock_response) as m:
      result = schema.execute_sync(
        'query { reportDownloadUrl(reportId: "rpt_1", format: XBRL_2_1) '
        "{ format contentType } }",
        context_value=_ctx(),
      )

    assert result.errors is None
    # The enum member's value ("xbrl-2.1") is forwarded to the ops read.
    assert m.call_args.kwargs["flavor"] == "xbrl-2.1"

  def test_returns_null_when_report_missing(self) -> None:
    with _patch_session(), patch(self._TARGET, return_value=None):
      result = schema.execute_sync(
        'query { reportDownloadUrl(reportId: "rpt_missing") { downloadUrl } }',
        context_value=_ctx(),
      )

    assert result.errors is None
    assert result.data == {"reportDownloadUrl": None}

  def test_typed_error_when_bundle_not_available(self) -> None:
    from robosystems.operations.roboledger.reads.reports import (
      ReportBundleNotAvailableError,
    )

    with (
      _patch_session(),
      patch(self._TARGET, side_effect=ReportBundleNotAvailableError("no bundle")),
    ):
      result = schema.execute_sync(
        'query { reportDownloadUrl(reportId: "rpt_1") { downloadUrl } }',
        context_value=_ctx(),
      )

    assert result.errors is not None
    err = result.errors[0]
    assert (err.extensions or {}).get("code") == "REPORT_BUNDLE_NOT_AVAILABLE"

  def test_rejects_out_of_range_expires_in(self) -> None:
    with _patch_session(), patch(self._TARGET) as m:
      result = schema.execute_sync(
        'query { reportDownloadUrl(reportId: "rpt_1", expiresIn: 5) { downloadUrl } }',
        context_value=_ctx(),
      )

    assert result.errors is not None
    assert (result.errors[0].extensions or {}).get("code") == "INVALID_EXPIRES_IN"
    # Guard fires before the ops read is ever called.
    m.assert_not_called()


_OPS = "robosystems.operations.roboledger.reads"
_SCHEMA_MISSING = ProgrammingError("stmt", {}, Exception("schema missing"))


def _run(query: str):
  with _patch_session():
    return schema.execute_sync(query, context_value=_ctx())


class TestSingleRecordResolvers:
  """Field-by-field round-trips for the single-record ledger reads."""

  def test_reporting_taxonomy(self) -> None:
    from robosystems.models.api.extensions.taxonomies import TaxonomyResponse

    taxonomy = TaxonomyResponse(
      id="tax_usgaap",
      name="US GAAP",
      taxonomy_type="reporting_standard",
      standard="us-gaap",
      is_shared=True,
      is_active=True,
      is_locked=True,
    )
    with patch(f"{_OPS}.taxonomies.get_reporting_taxonomy", return_value=taxonomy):
      result = _run("query { reportingTaxonomy { id standard isLocked } }")
    assert result.errors is None
    assert result.data == {
      "reportingTaxonomy": {"id": "tax_usgaap", "standard": "us-gaap", "isLocked": True}
    }

  def test_mapping_with_associations(self) -> None:
    from robosystems.models.api.extensions.taxonomies import (
      AssociationResponse,
      MappingDetailResponse,
    )

    detail = MappingDetailResponse(
      id="map_1",
      name="CoA mapping",
      block_type="coa_mapping",
      taxonomy_id="tax_map",
      associations=[
        AssociationResponse(
          id="assoc_1",
          structure_id="map_1",
          from_element_id="el_checking",
          from_element_name="Checking",
          to_element_id="el_cash",
          to_element_qname="rs-gaap:Cash",
          association_type="mapping",
          confidence=0.95,
        )
      ],
      total_associations=1,
    )
    with patch(f"{_OPS}.taxonomies.get_mapping_detail", return_value=detail) as read:
      result = _run(
        'query { mapping(mappingId: "map_1") { id totalAssociations '
        "associations { fromElementName toElementQname confidence } } }"
      )
    assert result.errors is None
    assert result.data["mapping"] == {
      "id": "map_1",
      "totalAssociations": 1,
      "associations": [
        {
          "fromElementName": "Checking",
          "toElementQname": "rs-gaap:Cash",
          "confidence": 0.95,
        }
      ],
    }
    assert read.call_args.args[1] == "map_1"

  def test_transaction_with_entries_and_lines(self) -> None:
    from datetime import date

    from robosystems.models.api.extensions.transactions import (
      LedgerEntryResponse,
      LedgerLineItemResponse,
      LedgerTransactionDetailResponse,
    )

    txn = LedgerTransactionDetailResponse(
      id="txn_1",
      type="invoice",
      amount=125.5,
      currency="USD",
      date=date(2026, 3, 10),
      source="quickbooks",
      status="posted",
      entries=[
        LedgerEntryResponse(
          id="ent_1",
          type="standard",
          posting_date=date(2026, 3, 10),
          status="posted",
          line_items=[
            LedgerLineItemResponse(
              id="li_1",
              account_id="el_ar",
              debit_amount=125.5,
              credit_amount=0,
              line_order=0,
            )
          ],
        )
      ],
    )
    with patch(f"{_OPS}.transactions.get_transaction", return_value=txn):
      result = _run(
        'query { transaction(transactionId: "txn_1") { id amount date '
        "entries { postingDate lineItems { accountId debitAmount } } } }"
      )
    assert result.errors is None
    assert result.data["transaction"] == {
      "id": "txn_1",
      "amount": 125.5,
      "date": "2026-03-10",
      "entries": [
        {
          "postingDate": "2026-03-10",
          "lineItems": [{"accountId": "el_ar", "debitAmount": 125.5}],
        }
      ],
    }

  def test_report(self) -> None:
    from robosystems.models.api.extensions.reports import ReportResponse

    report = ReportResponse(
      id="rpt_1",
      name="March close",
      taxonomy_id="tax_usgaap",
      generation_status="complete",
      period_type="monthly",
      comparative=True,
      created_at=datetime(2026, 4, 1, tzinfo=UTC),
    )
    with patch(f"{_OPS}.reports.get_report", return_value=report):
      result = _run('query { report(reportId: "rpt_1") { id name comparative } }')
    assert result.errors is None
    assert result.data["report"] == {
      "id": "rpt_1",
      "name": "March close",
      "comparative": True,
    }

  @pytest.mark.parametrize(
    ("target", "query", "field"),
    [
      (
        "taxonomies.get_reporting_taxonomy",
        "query { reportingTaxonomy { id } }",
        "reportingTaxonomy",
      ),
      (
        "taxonomies.get_mapping_detail",
        'query { mapping(mappingId: "m") { id } }',
        "mapping",
      ),
      (
        "transactions.get_transaction",
        'query { transaction(transactionId: "t") { id } }',
        "transaction",
      ),
      ("reports.get_report", 'query { report(reportId: "r") { id } }', "report"),
      (
        "reports.get_statement",
        'query { statement(reportId: "r", blockType: "balance_sheet") { reportId } }',
        "statement",
      ),
    ],
  )
  def test_missing_row_is_null_not_an_error(self, target, query, field) -> None:
    with patch(f"{_OPS}.{target}", return_value=None):
      result = _run(query)
    assert result.errors is None
    assert result.data == {field: None}


class TestStatementResolver:
  def test_renders_the_statement_for_this_graph(self) -> None:
    from robosystems.models.api.extensions.reports import StatementResponse

    statement = StatementResponse(
      report_id="rpt_1",
      structure_id="bs_1",
      structure_name="Balance Sheet",
      block_type="balance_sheet",
    )
    with patch(f"{_OPS}.reports.get_statement", return_value=statement) as read:
      result = _run(
        'query { statement(reportId: "rpt_1", blockType: "balance_sheet") '
        "{ reportId structureName blockType } }"
      )
    assert result.errors is None
    assert result.data["statement"] == {
      "reportId": "rpt_1",
      "structureName": "Balance Sheet",
      "blockType": "balance_sheet",
    }
    # The graph id comes from the URL-scoped context, never the query.
    assert read.call_args.args[1:] == (GRAPH_ID, "rpt_1", "balance_sheet")

  def test_renders_a_received_report_on_an_investor_only_graph(self) -> None:
    """A report shared into a fund's graph reads like the report's other
    fields: an investor-only graph has no `roboledger` to gate on."""
    from robosystems.models.api.extensions.reports import StatementResponse

    statement = StatementResponse(
      report_id="rpt_in",
      structure_id="is_1",
      structure_name="Income Statement",
      block_type="income_statement",
    )
    with (
      _patch_session(),
      patch(f"{_OPS}.reports.get_statement", return_value=statement),
    ):
      result = schema.execute_sync(
        'query { statement(reportId: "rpt_in", blockType: "income_statement") '
        "{ reportId } }",
        context_value=_ctx(schema_extensions=("roboinvestor",)),
      )
    assert result.errors is None
    assert result.data == {"statement": {"reportId": "rpt_in"}}

  def test_a_block_type_the_report_lacks_is_null(self) -> None:
    from robosystems.operations.roboledger.reads.reports import (
      StatementStructureNotFoundError,
    )

    with patch(
      f"{_OPS}.reports.get_statement",
      side_effect=StatementStructureNotFoundError("cash_flow_statement"),
    ):
      result = _run(
        'query { statement(reportId: "rpt_1", blockType: "cash_flow_statement") '
        "{ reportId } }"
      )
    assert result.errors is None
    assert result.data == {"statement": None}


class TestAccountRollupsResolver:
  def test_groups_accounts_under_reporting_elements(self) -> None:
    from datetime import date

    from robosystems.models.api.extensions.account_rollups import (
      AccountRollupGroup,
      AccountRollupRow,
      AccountRollupsResponse,
    )

    rollups = AccountRollupsResponse(
      mapping_id="map_1",
      mapping_name="CoA mapping",
      groups=[
        AccountRollupGroup(
          reporting_element_id="el_cash",
          reporting_name="Cash",
          reporting_qname="rs-gaap:Cash",
          trait="asset",
          balance_type="debit",
          total=1500.0,
          accounts=[
            AccountRollupRow(
              element_id="el_checking",
              account_name="Checking",
              total_debits=2000.0,
              total_credits=500.0,
              net_balance=1500.0,
            )
          ],
        )
      ],
      total_mapped=1,
      total_unmapped=0,
    )
    with patch(
      f"{_OPS}.account_rollups.get_account_rollups", return_value=rollups
    ) as read:
      result = _run(
        'query { accountRollups(mappingId: "map_1", startDate: "2026-03-01", '
        'endDate: "2026-03-31") { mappingName totalMapped '
        "groups { reportingQname total accounts { accountName netBalance } } } }"
      )
    assert result.errors is None
    assert result.data["accountRollups"] == {
      "mappingName": "CoA mapping",
      "totalMapped": 1,
      "groups": [
        {
          "reportingQname": "rs-gaap:Cash",
          "total": 1500.0,
          "accounts": [{"accountName": "Checking", "netBalance": 1500.0}],
        }
      ],
    }
    assert read.call_args.kwargs == {
      "mapping_id": "map_1",
      "start_date": date(2026, 3, 1),
      "end_date": date(2026, 3, 31),
      "entity_id": None,
    }

  def test_unknown_mapping_is_null(self) -> None:
    from robosystems.operations.roboledger.reads.account_rollups import (
      MappingNotFoundError,
    )

    with patch(
      f"{_OPS}.account_rollups.get_account_rollups",
      side_effect=MappingNotFoundError("nope"),
    ):
      result = _run('query { accountRollups(mappingId: "nope") { mappingId } }')
    assert result.errors is None
    assert result.data == {"accountRollups": None}


class TestMappingCandidatesResolver:
  def _candidate(self):
    from robosystems.models.api.extensions.taxonomies import ElementResponse

    return ElementResponse(
      id="el_cash",
      name="Cash",
      qname="rs-gaap:Cash",
      trait="asset",
      balance_type="debit",
      period_type="instant",
      is_abstract=False,
      element_type="concept",
      source="rs-gaap",
      depth=2,
      is_active=True,
    )

  def test_narrows_to_the_parents_reporting_style(self) -> None:
    with (
      patch(
        "robosystems.graphql.resolvers.ledger.resolve_entity_id",
        return_value="ent_parent",
      ) as resolve,
      patch(
        "robosystems.graphql.resolvers.ledger.load_entity_reporting_style",
        return_value="style_1",
      ) as style,
      patch(
        f"{_OPS}.taxonomies.suggest_mapping_candidates",
        return_value=[self._candidate()],
      ) as suggest,
    ):
      result = _run('query { mappingCandidates(classification: "asset") { qname } }')
    assert result.errors is None
    assert result.data == {"mappingCandidates": [{"qname": "rs-gaap:Cash"}]}
    assert resolve.call_args.args[1] is None
    assert style.call_args.args[1] == "ent_parent"
    assert suggest.call_args.kwargs == {
      "trait": "asset",
      "reporting_style_id": "style_1",
    }

  def test_narrows_to_a_named_entitys_reporting_style(self) -> None:
    with (
      patch(
        "robosystems.graphql.resolvers.ledger.resolve_entity_id",
        return_value="ent_sub",
      ) as resolve,
      patch(
        "robosystems.graphql.resolvers.ledger.load_entity_reporting_style",
        return_value="style_llc",
      ),
      patch(
        f"{_OPS}.taxonomies.suggest_mapping_candidates", return_value=[]
      ) as suggest,
    ):
      result = _run(
        'query { mappingCandidates(classification: "asset", entityId: "ent_sub") '
        "{ qname } }"
      )
    assert result.errors is None
    assert resolve.call_args.args[1] == "ent_sub"
    assert suggest.call_args.kwargs["reporting_style_id"] == "style_llc"

  def test_an_entity_outside_the_graph_is_an_error(self) -> None:
    from robosystems.operations.roboledger.entity_scope import EntityNotInGraphError

    with patch(
      "robosystems.graphql.resolvers.ledger.resolve_entity_id",
      side_effect=EntityNotInGraphError("Entity 'x' not found in this graph."),
    ):
      result = _run(
        'query { mappingCandidates(classification: "asset", entityId: "x") { qname } }'
      )
    assert result.errors is not None
    assert "not found in this graph" in result.errors[0].message

  def test_without_an_entity_falls_back_to_no_style(self) -> None:
    from robosystems.operations.roboledger.entity_scope import NoEntityError

    with (
      patch(
        "robosystems.graphql.resolvers.ledger.resolve_entity_id",
        side_effect=NoEntityError("no entity"),
      ),
      patch(
        f"{_OPS}.taxonomies.suggest_mapping_candidates", return_value=[]
      ) as suggest,
    ):
      result = _run('query { mappingCandidates(classification: "asset") { qname } }')
    assert result.errors is None
    assert result.data == {"mappingCandidates": []}
    assert suggest.call_args.kwargs["reporting_style_id"] is None


class TestFlowCandidatesResolver:
  """`flowCandidates` reads the entity's Reporting Style, the way
  `mappingCandidates` does, so the picker offers the rows the write path
  accepts."""

  @staticmethod
  def _candidate():
    from robosystems.models.api.extensions.taxonomies import FlowCandidate

    return FlowCandidate(
      element_id="el_std",
      qname="rs-gaap:ProceedsFromShortTermDebt",
      name="Proceeds from Short-Term Debt",
      activity="financing",
    )

  def test_reads_the_parents_style_by_default(self) -> None:
    with (
      patch(
        "robosystems.operations.roboledger.reads.taxonomies.resolve_entity_id",
        return_value="ent_parent",
      ) as resolve,
      patch(
        "robosystems.operations.roboledger.reports.network_picker.load_entity_reporting_style",
        return_value="style_1",
      ) as style,
      patch(
        f"{_OPS}.taxonomies.list_flow_candidates",
        return_value=[self._candidate()],
      ) as flows,
    ):
      result = _run("query { flowCandidates { elementId qname name activity } }")
    assert result.errors is None
    assert result.data == {
      "flowCandidates": [
        {
          "elementId": "el_std",
          "qname": "rs-gaap:ProceedsFromShortTermDebt",
          "name": "Proceeds from Short-Term Debt",
          "activity": "financing",
        }
      ]
    }
    assert resolve.call_args.args[1] is None
    assert style.call_args.args[1] == "ent_parent"
    assert flows.call_args.args[1] == "style_1"

  def test_reads_a_named_entitys_style(self) -> None:
    with (
      patch(
        "robosystems.operations.roboledger.reads.taxonomies.resolve_entity_id",
        return_value="ent_sub",
      ) as resolve,
      patch(
        "robosystems.operations.roboledger.reports.network_picker.load_entity_reporting_style",
        return_value="style_llc",
      ),
      patch(f"{_OPS}.taxonomies.list_flow_candidates", return_value=[]) as flows,
    ):
      result = _run('query { flowCandidates(entityId: "ent_sub") { qname } }')
    assert result.errors is None
    assert resolve.call_args.args[1] == "ent_sub"
    assert flows.call_args.args[1] == "style_llc"

  def test_an_entity_outside_the_graph_is_an_error(self) -> None:
    with patch(
      "robosystems.operations.roboledger.reads.taxonomies.resolve_entity_id",
      side_effect=EntityNotInGraphError("Entity 'x' not found in this graph."),
    ):
      result = _run('query { flowCandidates(entityId: "x") { qname } }')
    assert result.errors is not None
    assert "not found in this graph" in result.errors[0].message

  def test_without_an_entity_reads_the_default_style(self) -> None:
    from robosystems.operations.roboledger.entity_scope import NoEntityError
    from robosystems.operations.roboledger.reports.network_picker import (
      DEFAULT_STYLE_ID,
    )

    with (
      patch(
        "robosystems.operations.roboledger.reads.taxonomies.resolve_entity_id",
        side_effect=NoEntityError("no entity"),
      ),
      patch(f"{_OPS}.taxonomies.list_flow_candidates", return_value=[]) as flows,
    ):
      result = _run("query { flowCandidates { qname } }")
    assert result.errors is None
    assert result.data == {"flowCandidates": []}
    assert flows.call_args.args[1] == DEFAULT_STYLE_ID


class TestCloseReadsNameTheirEntity:
  """`fiscalCalendar`, `periodCloseStatus` and `periodDrafts` read one
  entity's books; `entityId` names it and the reads default to the parent."""

  def test_fiscal_calendar(self) -> None:
    from robosystems.models.api.extensions.fiscal_calendar import (
      FiscalCalendarResponse,
    )

    calendar = MagicMock(name="calendar")
    platform_ctx = MagicMock()
    platform_ctx.__enter__ = MagicMock(return_value=MagicMock())
    platform_ctx.__exit__ = MagicMock(return_value=False)
    with (
      patch("robosystems.db.platform.platform_session", return_value=platform_ctx),
      patch(
        "robosystems.graphql.resolvers.ledger._fiscal_svc.get", return_value=calendar
      ) as get,
      patch(f"{_OPS}.fiscal_calendar.entity_sync_state", return_value=(False, None)),
      patch(
        f"{_OPS}.fiscal_calendar.build_fiscal_calendar_response",
        return_value=FiscalCalendarResponse(
          graph_id="kg0123456789abcdef", entity_id="ent_sub", fiscal_year_start_month=1
        ),
      ),
    ):
      result = _run('query { fiscalCalendar(entityId: "ent_sub") { entityId } }')
    assert result.errors is None
    assert result.data == {"fiscalCalendar": {"entityId": "ent_sub"}}
    assert get.call_args.kwargs["entity_id"] == "ent_sub"

  def test_period_close_status(self) -> None:
    from datetime import date

    from robosystems.models.api.extensions.schedules import (
      PeriodCloseStatusResponse,
    )

    status = PeriodCloseStatusResponse(
      fiscal_period_start=date(2026, 1, 1),
      fiscal_period_end=date(2026, 1, 31),
      period_status="open",
      schedules=[],
      total_draft=0,
      total_posted=0,
    )
    with patch(
      f"{_OPS}.schedules.get_period_close_status", return_value=status
    ) as read:
      result = _run(
        'query { periodCloseStatus(periodStart: "2026-01-01", '
        'periodEnd: "2026-01-31", entityId: "ent_sub") { periodStatus } }'
      )
    assert result.errors is None
    assert result.data == {"periodCloseStatus": {"periodStatus": "open"}}
    assert read.call_args.kwargs["entity_id"] == "ent_sub"


class TestPeriodDraftsResolver:
  def test_names_the_entity(self) -> None:
    from datetime import date

    from robosystems.models.api.extensions.fiscal_calendar import (
      PeriodDraftsResponse,
    )

    drafts = PeriodDraftsResponse(
      period="2026-03",
      period_start=date(2026, 3, 1),
      period_end=date(2026, 3, 31),
      draft_count=0,
      total_debit=0,
      total_credit=0,
      all_balanced=True,
      drafts=[],
    )
    platform_ctx = MagicMock()
    platform_ctx.__enter__ = MagicMock(return_value=MagicMock())
    platform_ctx.__exit__ = MagicMock(return_value=False)
    with (
      patch("robosystems.db.platform.platform_session", return_value=platform_ctx),
      patch(
        "robosystems.operations.roboledger.fiscal_calendar.qb_writeback."
        "publish_posture",
        return_value=(None, False),
      ) as posture,
      patch(
        "robosystems.operations.roboledger.entity_scope.find_entity_id",
        side_effect=lambda _session, entity_id=None: entity_id or "ent_parent",
      ),
      patch(f"{_OPS}.period_drafts.list_period_drafts", return_value=drafts) as read,
    ):
      result = _run(
        'query { periodDrafts(period: "2026-03", entityId: "ent_sub") { draftCount } }'
      )
    assert result.errors is None
    assert result.data == {"periodDrafts": {"draftCount": 0}}
    assert read.call_args.kwargs["entity_id"] == "ent_sub"
    # The outbox is decided by the named entity's keeper, not the graph's.
    assert posture.call_args.args[2] == "ent_sub"

  def test_lists_drafts_with_the_writeback_connection(self) -> None:
    from datetime import date

    from robosystems.models.api.extensions.fiscal_calendar import (
      DraftEntryResponse,
      DraftLineItem,
      PeriodDraftsResponse,
    )

    drafts = PeriodDraftsResponse(
      period="2026-03",
      period_start=date(2026, 3, 1),
      period_end=date(2026, 3, 31),
      draft_count=1,
      total_debit=50000,
      total_credit=50000,
      all_balanced=True,
      drafts=[
        DraftEntryResponse(
          entry_id="ent_1",
          posting_date=date(2026, 3, 31),
          type="adjusting",
          line_items=[
            DraftLineItem(
              line_item_id="li_1",
              element_id="el_dep",
              element_name="Depreciation",
              debit_amount=50000,
              credit_amount=0,
            )
          ],
          total_debit=50000,
          total_credit=50000,
          balanced=True,
        )
      ],
    )
    writeback = MagicMock(name="writeback")
    platform_ctx = MagicMock()
    platform_ctx.__enter__ = MagicMock(return_value=MagicMock())
    platform_ctx.__exit__ = MagicMock(return_value=False)
    with (
      patch("robosystems.db.platform.platform_session", return_value=platform_ctx),
      patch(
        "robosystems.operations.roboledger.fiscal_calendar.qb_writeback."
        "publish_posture",
        return_value=(writeback, False),
      ) as resolve,
      patch(
        "robosystems.operations.roboledger.entity_scope.find_entity_id",
        side_effect=lambda _session, entity_id=None: entity_id or "ent_parent",
      ),
      patch(f"{_OPS}.period_drafts.list_period_drafts", return_value=drafts) as read,
    ):
      result = _run(
        'query { periodDrafts(period: "2026-03") { period draftCount allBalanced '
        "drafts { entryId lineItems { elementName debitAmount } } } }"
      )
    assert result.errors is None
    assert result.data["periodDrafts"] == {
      "period": "2026-03",
      "draftCount": 1,
      "allBalanced": True,
      "drafts": [
        {
          "entryId": "ent_1",
          "lineItems": [{"elementName": "Depreciation", "debitAmount": 50000}],
        }
      ],
    }
    assert resolve.call_args.args[1] == GRAPH_ID
    assert read.call_args.kwargs == {
      "writeback": writeback,
      "entity_id": "ent_parent",
      "shadow": False,
    }


class TestNotInitializedAcrossReads:
  @pytest.mark.parametrize(
    ("target", "query"),
    [
      ("taxonomies.get_reporting_taxonomy", "query { reportingTaxonomy { id } }"),
      ("taxonomies.get_mapping_detail", 'query { mapping(mappingId: "m") { id } }'),
      (
        "transactions.get_transaction",
        'query { transaction(transactionId: "t") { id } }',
      ),
      ("reports.get_report", 'query { report(reportId: "r") { id } }'),
      (
        "reports.get_statement",
        'query { statement(reportId: "r", blockType: "balance_sheet") { reportId } }',
      ),
      (
        "account_rollups.get_account_rollups",
        "query { accountRollups { mappingId } }",
      ),
      (
        "taxonomies.suggest_mapping_candidates",
        'query { mappingCandidates(classification: "asset") { id } }',
      ),
    ],
  )
  def test_schema_missing_is_a_typed_error(self, target, query) -> None:
    with (
      patch(
        "robosystems.graphql.resolvers.ledger.resolve_entity_id",
        return_value="ent_parent",
      ),
      patch(
        "robosystems.graphql.resolvers.ledger.load_entity_reporting_style",
        return_value=None,
      ),
      patch(f"{_OPS}.{target}", side_effect=_SCHEMA_MISSING),
    ):
      result = _run(query)
    assert result.errors is not None
    assert result.errors[0].extensions == {"code": "LEDGER_NOT_INITIALIZED"}


class TestBooksReadsNameTheirEntity:
  """Each books read takes `entityId` and hands it to its read, which
  defaults to the group parent when nothing is named."""

  @staticmethod
  def _cases():
    from robosystems.models.api.common import create_pagination_info
    from robosystems.models.api.extensions.accounts import AccountTreeResponse
    from robosystems.models.api.extensions.ar_ap import OpenBalanceAggregate
    from robosystems.models.api.extensions.closing_book import (
      ClosingBookStructuresResponse,
    )
    from robosystems.models.api.extensions.reports import ReportListResponse
    from robosystems.models.api.extensions.transactions import (
      LedgerTransactionListResponse,
    )
    from robosystems.operations.roboledger.reads.summary import LedgerCounts

    aggregate = OpenBalanceAggregate(
      total_open_cents=0, counterparty_count=0, open_event_count=0, currency="USD"
    )
    page = create_pagination_info(0, 100, 0)
    return [
      (
        'openReceivables(entityId: "ent_sub") { totalOpenCents }',
        "ar_ap.compute_open_receivables",
        aggregate,
        "arg",
      ),
      (
        'openPayables(entityId: "ent_sub") { totalOpenCents }',
        "ar_ap.compute_open_payables",
        aggregate,
        "arg",
      ),
      (
        'openReceivablesByAgent(entityId: "ent_sub") { agentId }',
        "ar_ap.list_open_receivables_by_agent",
        [],
        "arg",
      ),
      (
        'openPayablesByAgent(entityId: "ent_sub") { agentId }',
        "ar_ap.list_open_payables_by_agent",
        [],
        "arg",
      ),
      (
        'eventBlocks(entityId: "ent_sub") { id }',
        "event_block.list_event_blocks",
        [],
        "kwarg",
      ),
      (
        'summary(entityId: "ent_sub") { entityId }',
        "summary.get_ledger_counts",
        LedgerCounts(0, 0, 0, 0, None, None, entity_id="ent_sub"),
        "arg",
      ),
      (
        'transactions(entityId: "ent_sub") { pagination { total } }',
        "transactions.list_transactions",
        LedgerTransactionListResponse(transactions=[], pagination=page),
        "kwarg",
      ),
      (
        'accountTree(entityId: "ent_sub") { totalAccounts }',
        "accounts.get_account_tree",
        AccountTreeResponse(roots=[], total_accounts=0),
        "kwarg",
      ),
      (
        'closingBookStructures(entityId: "ent_sub") { hasData }',
        "closing_book.get_closing_book_structures",
        ClosingBookStructuresResponse(categories=[], has_data=False),
        "kwarg",
      ),
      (
        'reports(entityId: "ent_sub") { reports { id } }',
        "reports.list_reports",
        ReportListResponse(reports=[]),
        "kwarg",
      ),
    ]

  @pytest.mark.parametrize("case", range(10))
  def test_the_named_entity_reaches_the_read(self, case: int) -> None:
    field, target, value, how = self._cases()[case]
    with patch(f"{_OPS}.{target}", return_value=value) as read:
      result = _run("query { " + field + " }")
    assert result.errors is None, result.errors
    if how == "arg":
      assert read.call_args.args[1] == "ent_sub"
    else:
      assert read.call_args.kwargs["entity_id"] == "ent_sub"


class TestAgedBalancesResolvers:
  """`agedReceivables` / `agedPayables` age one entity's or a group's open
  items at a date; `openItemsForAgent` lists one counterparty's."""

  @staticmethod
  def _item():
    from robosystems.models.api.extensions.ar_ap import OpenItem

    return OpenItem(
      event_id="evt_1",
      entity_id="ent_sub",
      agent_id="agt_acme",
      occurred_on=date(2026, 8, 15),
      original_cents=10000,
      settled_cents=0,
      open_cents=10000,
      due_date=date(2026, 8, 15),
      due_date_basis="defaulted",
      days_past_due=46,
      bucket="thirty_one_to_sixty",
    )

  def _aged(self):
    from robosystems.models.api.extensions.ar_ap import (
      AgedAgentRow,
      AgedBalances,
      AgingBuckets,
      ControlTieOut,
    )

    buckets = AgingBuckets(thirty_one_to_sixty_cents=10000, total_cents=10000)
    return AgedBalances(
      kind="receivables",
      as_of=date(2026, 9, 30),
      scope="group",
      entity_id="ent_parent",
      member_entity_ids=["ent_parent", "ent_sub"],
      buckets=buckets,
      agents=[
        AgedAgentRow(
          agent_id="agt_acme",
          agent_name="Acme",
          buckets=buckets,
          open_item_count=1,
          oldest_due_date=date(2026, 8, 15),
        )
      ],
      defaulted_due_date_count=1,
      intercompany=[self._item()],
      tie_outs=[
        ControlTieOut(
          entity_id="ent_sub",
          accounts=[],
          open_items_cents=10000,
        )
      ],
    )

  def test_ages_the_named_scope_at_the_date(self) -> None:
    with patch(f"{_OPS}.ar_ap.get_aged_balances", return_value=self._aged()) as read:
      result = _run(
        'query { agedReceivables(asOf: "2026-09-30", entityId: "ent_parent", '
        'scope: "group") { scope buckets { thirtyOneToSixtyCents totalCents } '
        "agents { agentName oldestDueDate } defaultedDueDateCount "
        "intercompany { dueDateBasis bucket daysPastDue } "
        "tieOuts { entityId controlBalanceCents differenceCents } } }"
      )
    assert result.errors is None, result.errors
    assert read.call_args.args[1] == "receivables"
    assert read.call_args.kwargs == {
      "as_of": date(2026, 9, 30),
      "entity_id": "ent_parent",
      "scope": "group",
    }
    assert result.data == {
      "agedReceivables": {
        "scope": "group",
        "buckets": {"thirtyOneToSixtyCents": 10000, "totalCents": 10000},
        "agents": [{"agentName": "Acme", "oldestDueDate": "2026-08-15"}],
        "defaultedDueDateCount": 1,
        "intercompany": [
          {
            "dueDateBasis": "defaulted",
            "bucket": "thirty_one_to_sixty",
            "daysPastDue": 46,
          }
        ],
        "tieOuts": [
          {
            "entityId": "ent_sub",
            "controlBalanceCents": None,
            "differenceCents": None,
          }
        ],
      }
    }

  def test_payables_default_to_one_entity_today(self) -> None:
    with patch(f"{_OPS}.ar_ap.get_aged_balances", return_value=self._aged()) as read:
      result = _run("query { agedPayables { kind } }")
    assert result.errors is None, result.errors
    assert read.call_args.args[1] == "payables"
    assert read.call_args.kwargs == {
      "as_of": date.today(),
      "entity_id": None,
      "scope": "entity",
    }

  def test_an_unknown_scope_is_refused(self) -> None:
    with patch(f"{_OPS}.ar_ap.get_aged_balances") as read:
      result = _run('query { agedReceivables(scope: "world") { kind } }')
    assert result.errors is not None
    assert "scope must be" in result.errors[0].message
    read.assert_not_called()

  def test_one_counterpartys_open_items(self) -> None:
    with patch(f"{_OPS}.ar_ap.list_open_items", return_value=[self._item()]) as read:
      result = _run(
        'query { openItemsForAgent(agentId: "agt_acme", kind: "receivables", '
        'asOf: "2026-09-30", entityId: "ent_sub") { eventId openCents dueDate } }'
      )
    assert result.errors is None, result.errors
    assert read.call_args.args[1] == "receivables"
    assert read.call_args.kwargs == {
      "as_of": date(2026, 9, 30),
      "entity_id": "ent_sub",
      "agent_id": "agt_acme",
    }
    assert result.data == {
      "openItemsForAgent": [
        {"eventId": "evt_1", "openCents": 10000, "dueDate": "2026-08-15"}
      ]
    }

  def test_an_unknown_kind_is_refused(self) -> None:
    with patch(f"{_OPS}.ar_ap.list_open_items") as read:
      result = _run(
        'query { openItemsForAgent(agentId: "agt_acme", kind: "loans") { eventId } }'
      )
    assert result.errors is not None
    assert "kind must be" in result.errors[0].message
    read.assert_not_called()


class TestDischargeCandidatesResolver:
  """`dischargeCandidates` lists the open items a payment may settle."""

  def test_ranks_the_lines_candidates(self) -> None:
    from robosystems.models.api.extensions.ar_ap import DischargeCandidates

    item = TestAgedBalancesResolvers._item()
    response = DischargeCandidates(
      event_id="evt_line",
      kind="receivables",
      amount_cents=10000,
      classified_to_control=True,
      candidates=[item],
    )
    with patch(
      f"{_OPS}.ar_ap.list_discharge_candidates", return_value=response
    ) as read:
      result = _run(
        'query { dischargeCandidates(eventId: "evt_line") { kind amountCents '
        "classifiedToControl candidates { eventId openCents } } }"
      )
    assert result.errors is None, result.errors
    assert read.call_args.args[1] == "evt_line"
    assert result.data == {
      "dischargeCandidates": {
        "kind": "receivables",
        "amountCents": 10000,
        "classifiedToControl": True,
        "candidates": [{"eventId": "evt_1", "openCents": 10000}],
      }
    }

  def test_no_such_event_is_null(self) -> None:
    with patch(f"{_OPS}.ar_ap.list_discharge_candidates", return_value=None):
      result = _run('query { dischargeCandidates(eventId: "evt_x") { kind } }')
    assert result.errors is None
    assert result.data == {"dischargeCandidates": None}


class TestClassificationStatsResolver:
  """`classificationStats` counts one month's bank lines per suggestion
  source, read from the lines' own outcome stamps."""

  @staticmethod
  def _stats(entity_id: str | None = "ent_sub"):
    from robosystems.models.api.extensions.agent import (
      ClassificationSourceStats,
      ClassificationStatsResponse,
    )

    return ClassificationStatsResponse(
      period="2026-10",
      entity_id=entity_id,
      lines=5,
      accepted=2,
      overridden=1,
      unsuggested=1,
      split=1,
      unstamped=1,
      human_choice_share=0.6,
      open_lines=2,
      by_source=[
        ClassificationSourceStats(
          source="agent_default",
          lines=3,
          accepted=2,
          overridden=1,
          unsuggested=0,
          split=0,
        )
      ],
    )

  def test_counts_the_named_entitys_month(self) -> None:
    with patch(
      f"{_OPS}.classification.classification_stats", return_value=self._stats()
    ) as read:
      result = _run(
        'query { classificationStats(period: "2026-10", entityId: "ent_sub") { '
        "period entityId lines accepted overridden unsuggested split unstamped "
        "humanChoiceShare openLines bySource { source lines accepted overridden "
        "unsuggested split } } }"
      )
    assert result.errors is None
    assert result.data == {
      "classificationStats": {
        "period": "2026-10",
        "entityId": "ent_sub",
        "lines": 5,
        "accepted": 2,
        "overridden": 1,
        "unsuggested": 1,
        "split": 1,
        "unstamped": 1,
        "humanChoiceShare": 0.6,
        "openLines": 2,
        "bySource": [
          {
            "source": "agent_default",
            "lines": 3,
            "accepted": 2,
            "overridden": 1,
            "unsuggested": 0,
            "split": 0,
          }
        ],
      }
    }
    assert read.call_args.args[1:] == ("2026-10", "ent_sub")

  def test_defaults_to_the_parent(self) -> None:
    with patch(
      f"{_OPS}.classification.classification_stats",
      return_value=self._stats(entity_id=None),
    ) as read:
      result = _run('query { classificationStats(period: "2026-10") { lines } }')
    assert result.errors is None
    assert result.data == {"classificationStats": {"lines": 5}}
    assert read.call_args.args[1:] == ("2026-10", None)

  def test_a_malformed_period_is_an_error_before_any_read(self) -> None:
    with patch(f"{_OPS}.classification.classification_stats") as read:
      result = _run('query { classificationStats(period: "October") { lines } }')
    assert result.errors is not None
    assert "YYYY-MM" in result.errors[0].message
    read.assert_not_called()

  def test_an_entity_outside_the_graph_is_an_error(self) -> None:
    with patch(
      f"{_OPS}.classification.classification_stats",
      side_effect=EntityNotInGraphError("Entity 'x' not found in this graph."),
    ):
      result = _run(
        'query { classificationStats(period: "2026-10", entityId: "x") { lines } }'
      )
    assert result.errors is not None
    assert "not found in this graph" in result.errors[0].message


class TestAccountRegisterResolver:
  """`accountRegister` reads one entity's lines on one account, sliced by a
  dimension pair that goes together."""

  @staticmethod
  def _register():
    from robosystems.models.api.extensions.account_register import (
      AccountRegisterResponse,
      RegisterAccount,
      RegisterLine,
    )

    return AccountRegisterResponse(
      account=RegisterAccount(
        id="elem_cash", name="Cash", balance_type="debit", temporary=False
      ),
      entity_id="ent_parent",
      opening_balance=100.0,
      total_debits=25.0,
      total_credits=0.0,
      closing_balance=125.0,
      line_count=1,
      page_opening_balance=100.0,
      lines=[
        RegisterLine(
          line_id="li_1",
          entry_id="je_1",
          posting_date=date(2026, 9, 3),
          entry_type="standard",
          status="posted",
          debit=25.0,
          credit=0.0,
          balance=125.0,
          agent_name="Acme",
        )
      ],
    )

  def test_reads_the_named_window_and_slice(self) -> None:
    with patch(
      f"{_OPS}.account_register.get_account_register",
      return_value=self._register(),
    ) as read:
      result = _run(
        'query { accountRegister(accountId: "elem_cash", startDate: "2026-09-01", '
        'endDate: "2026-09-30", entityId: "ent_sub", dimensionType: "department", '
        'dimensionMemberId: "unallocated", includeDrafts: true, limit: 50) '
        "{ openingBalance closingBalance account { name temporary } "
        "lines { balance agentName } nextCursor } }"
      )
    assert result.errors is None, result.errors
    kwargs = read.call_args.kwargs
    assert read.call_args.args[1] == "elem_cash"
    assert kwargs["entity_id"] == "ent_sub"
    assert (kwargs["line_slice"].dimension_type, kwargs["line_slice"].member_id) == (
      "department",
      None,
    )
    assert (kwargs["include_drafts"], kwargs["limit"]) == (True, 50)
    assert result.data == {
      "accountRegister": {
        "openingBalance": 100.0,
        "closingBalance": 125.0,
        "account": {"name": "Cash", "temporary": False},
        "lines": [{"balance": 125.0, "agentName": "Acme"}],
        "nextCursor": None,
      }
    }

  def test_half_a_dimension_pair_is_refused(self) -> None:
    with patch(f"{_OPS}.account_register.get_account_register") as read:
      result = _run(
        'query { accountRegister(accountId: "elem_cash", dimensionType: "class") '
        "{ closingBalance } }"
      )
    assert result.errors is not None
    assert "go together" in result.errors[0].message
    read.assert_not_called()

  def test_an_unknown_account_is_a_bad_input_not_a_missing_ledger(self) -> None:
    from robosystems.operations.roboledger.reads.account_register import (
      AccountNotFoundError,
    )

    with patch(
      f"{_OPS}.account_register.get_account_register",
      side_effect=AccountNotFoundError("Account 'x' not found in this graph."),
    ):
      result = _run('query { accountRegister(accountId: "x") { closingBalance } }')
    assert result.errors is not None
    assert "not found in this graph" in result.errors[0].message

  def test_a_page_size_out_of_range_is_invalid_pagination(self) -> None:
    with patch(f"{_OPS}.account_register.get_account_register") as read:
      result = _run(
        'query { accountRegister(accountId: "elem_cash", limit: 5000) '
        "{ closingBalance } }"
      )
    assert result.errors is not None
    assert result.errors[0].extensions["code"] == "INVALID_PAGINATION"
    read.assert_not_called()


class TestReportDownloadUrlLineage:
  """The holon with lineage is a format like the others on the wire, and the
  resolver names who asked for it."""

  _TARGET = "robosystems.operations.roboledger.reads.reports.get_report_download_url"

  def test_passes_the_lineage_format_and_the_actor_through(self) -> None:
    mock_response = ReportBundleDownloadResponse(
      download_url="https://signed.example/lineage",
      expires_at=datetime(2030, 1, 1, tzinfo=UTC),
      content_type="application/ld+json",
      format="holon-jsonld-lineage",
      generation_count=3,
    )
    user = MagicMock()
    user.id = "usr_9"
    with _patch_session(), patch(self._TARGET, return_value=mock_response) as m:
      result = schema.execute_sync(
        'query { reportDownloadUrl(reportId: "rpt_1", format: HOLON_JSONLD_LINEAGE) '
        "{ format } }",
        context_value=_ctx(user),
      )

    assert result.errors is None
    assert result.data == {"reportDownloadUrl": {"format": "holon-jsonld-lineage"}}
    assert m.call_args.kwargs["flavor"] == "holon-jsonld-lineage"
    assert m.call_args.kwargs["actor_id"] == "usr_9"


class TestReportSharesResolver:
  """`reportShares` is the sender's record of where a report went."""

  @staticmethod
  def _share(**overrides):
    from robosystems.models.api.extensions.report_shares import ReportShareResponse

    fields = {
      "id": "share_1",
      "report_id": "rpt_1",
      "target_graph_id": "kgtarget",
      "target_graph_name": "Harbor Fund",
      "shared_by": "usr_sender",
      "shared_at": datetime(2026, 10, 1, tzinfo=UTC),
      "revoked_at": None,
      "fact_count": 47,
    }
    fields.update(overrides)
    return ReportShareResponse(**fields)

  def test_lists_a_reports_recipients_with_their_revocation_state(self) -> None:
    from robosystems.models.api.common import create_pagination_info
    from robosystems.models.api.extensions.report_shares import (
      ReportShareListResponse,
    )

    response = ReportShareListResponse(
      report_shares=[
        self._share(),
        self._share(
          id="share_0", revoked_at=datetime(2026, 9, 1, tzinfo=UTC), fact_count=40
        ),
      ],
      pagination=create_pagination_info(2, 100, 0),
    )
    with patch(
      f"{_OPS}.report_shares.list_report_shares", return_value=response
    ) as read:
      result = _run(
        'query { reportShares(reportId: "rpt_1", includeRevoked: true) { '
        "reportShares { id targetGraphId targetGraphName factCount revokedAt } "
        "pagination { total } } }"
      )
    assert result.errors is None, result.errors
    assert read.call_args.kwargs == {
      "report_id": "rpt_1",
      "include_revoked": True,
      "limit": 100,
      "offset": 0,
    }
    assert result.data == {
      "reportShares": {
        "reportShares": [
          {
            "id": "share_1",
            "targetGraphId": "kgtarget",
            "targetGraphName": "Harbor Fund",
            "factCount": 47,
            "revokedAt": None,
          },
          {
            "id": "share_0",
            "targetGraphId": "kgtarget",
            "targetGraphName": "Harbor Fund",
            "factCount": 40,
            "revokedAt": "2026-09-01T00:00:00+00:00",
          },
        ],
        "pagination": {"total": 2},
      }
    }

  def test_defaults_to_the_live_shares_of_every_report(self) -> None:
    from robosystems.models.api.common import create_pagination_info
    from robosystems.models.api.extensions.report_shares import (
      ReportShareListResponse,
    )

    response = ReportShareListResponse(
      report_shares=[], pagination=create_pagination_info(0, 100, 0)
    )
    with patch(
      f"{_OPS}.report_shares.list_report_shares", return_value=response
    ) as read:
      result = _run("query { reportShares { reportShares { id } } }")
    assert result.errors is None, result.errors
    assert read.call_args.kwargs["report_id"] is None
    assert read.call_args.kwargs["include_revoked"] is False

  def test_schema_missing_is_a_typed_error(self) -> None:
    with patch(f"{_OPS}.report_shares.list_report_shares", side_effect=_SCHEMA_MISSING):
      result = _run("query { reportShares { reportShares { id } } }")
    assert result.errors is not None
    assert result.errors[0].extensions == {"code": "LEDGER_NOT_INITIALIZED"}


class TestEventHandlersResolver:
  """`eventHandlers` lists the rules that book events, with what awaits a person."""

  def test_lists_handlers_with_their_approval_state(self) -> None:
    from robosystems.models.api.common import create_pagination_info
    from robosystems.models.api.event_handler import (
      EventHandlerListResponse,
      EventHandlerResponse,
    )

    response = EventHandlerListResponse(
      event_handlers=[
        EventHandlerResponse(
          id="hdl_1",
          name="Stripe payouts",
          event_type="bank_transaction",
          match_metadata_expression={"payout": True},
          transaction_template={"transactions": []},
          priority=10,
          is_active=True,
          origin="tenant",
          suggested_by="ai",
          awaiting_approval=True,
        )
      ],
      pagination=create_pagination_info(1, 100, 0),
    )
    with patch(
      f"{_OPS}.event_handler.list_event_handlers_page", return_value=response
    ) as read:
      result = _run(
        "query { eventHandlers(awaitingApproval: true) { eventHandlers { id "
        "suggestedBy awaitingApproval matchMetadataExpression transactionTemplate "
        "} pagination { total } } }"
      )
    assert result.errors is None, result.errors
    assert read.call_args.kwargs["awaiting_approval"] is True
    assert result.data == {
      "eventHandlers": {
        "eventHandlers": [
          {
            "id": "hdl_1",
            "suggestedBy": "ai",
            "awaitingApproval": True,
            "matchMetadataExpression": {"payout": True},
            "transactionTemplate": {"transactions": []},
          }
        ],
        "pagination": {"total": 1},
      }
    }

  def test_a_missing_handler_is_null(self) -> None:
    with patch(f"{_OPS}.event_handler.get_event_handler", return_value=None):
      result = _run('query { eventHandler(id: "hdl_x") { id } }')
    assert result.errors is None
    assert result.data == {"eventHandler": None}
