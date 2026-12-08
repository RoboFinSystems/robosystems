"""The tool surface a tenant subgraph advertises.

A subgraph inherits its parent's ``schema_extensions``, so without an explicit
cut every roboledger tool registers on it — and roughly seventy percent of them
cannot run. The OLTP ones fail on a schema-name validator (`{parent}_{name}`
can't match ``^kg[0-9a-f]{16,}$``); the platform-lifecycle ones are worse
because they *succeed*, answering confidently about connections and
materialization the subgraph does not have.
"""

from unittest.mock import MagicMock, patch

import pytest

from robosystems.middleware.mcp.tools.manager import (
  SUBGRAPH_TOOL_PROFILE,
  GraphMCPTools,
)

PARENT = "kg19ed34f81c37ba3f31fa"
SUBGRAPH = f"{PARENT}_entities"


def _tools_for(graph_id: str) -> GraphMCPTools:
  client = MagicMock()
  client.graph_id = graph_id
  return GraphMCPTools(client, schema_extensions=("roboledger",))


@pytest.fixture
def all_flags_on(monkeypatch):
  """Register every optional family, so the cut is measured at full surface.

  Without this the parent registers a partial surface and the filter looks
  more effective than it is. The flags are patched on the class: undoing a
  patch on the `env` instance leaves an instance attribute behind, which
  shadows every later class-level patch of the same flag in that worker.
  """
  from robosystems.config.env import EnvConfig

  for flag in (
    "MCP_WORKSPACE_ENABLED",
    "MCP_SUBGRAPH_OPS_ENABLED",
    "MCP_GRAPHQL_ENABLED",
    "EXTENSIONS_GRAPHQL_ENABLED",
    "ROBOLEDGER_ENABLED",
    "FACT_GRID_ENABLED",
    "SEMANTIC_MEMORY_ENABLED",
    "MCP_SEMANTIC_MEMORY_ENABLED",
    "SEMANTIC_SEARCH_ENABLED",
  ):
    monkeypatch.setattr(EnvConfig, flag, True)


@pytest.mark.unit
class TestSubgraphToolProfile:
  def test_parent_advertises_far_more_than_the_subgraph(self, all_flags_on):
    parent_names = {
      t["name"] for t in _tools_for(PARENT).get_tool_definitions_as_dict()
    }
    subgraph_names = {
      t["name"] for t in _tools_for(SUBGRAPH).get_tool_definitions_as_dict()
    }

    # The magnitude is the finding, not just the direction: a subgraph used
    # to advertise the parent's whole surface with most of it broken.
    assert len(parent_names) > 60
    assert len(subgraph_names) < 20
    assert subgraph_names <= SUBGRAPH_TOOL_PROFILE

  def test_no_profile_entry_is_a_typo(self, all_flags_on):
    """Every profile name must be a real tool, or the allowlist silently lies.

    A misspelled entry withholds a tool it was meant to keep, and nothing
    fails — the filter just quietly drops it. `get-graph-info` is the one
    deliberate exception: it registers outside this manager and is listed
    only so the call_tool guard admits it. The subgraph write tools are
    served on a subgraph alone, so the parent and a subgraph are read together.
    """
    real = {
      t["name"]
      for graph_id in (PARENT, SUBGRAPH)
      for t in _tools_for(graph_id).get_tool_definitions_as_dict()
    }
    unmatched = SUBGRAPH_TOOL_PROFILE - real
    assert unmatched == {"get-graph-info"}, (
      f"profile names matching no real tool: {sorted(unmatched)}"
    )

  def test_the_retired_navigation_tools_are_gone(self, all_flags_on):
    """Neither `switch-workspace` nor `resolve-subgraph` may resurface.

    The first advertised a switch the URL-anchored transport never performed;
    the second only formatted a URL from an id `list-subgraphs` already
    returns. `list-subgraphs` now carries `connector_url` per row, which is
    the whole job in the place you were already looking.
    """
    names = {t["name"] for t in _tools_for(PARENT).get_tool_definitions_as_dict()}
    assert "list-subgraphs" in names
    assert "switch-workspace" not in names
    assert "resolve-subgraph" not in names

  def test_the_surface_that_makes_a_subgraph_useful_survives(self, all_flags_on):
    names = {t["name"] for t in _tools_for(SUBGRAPH).get_tool_definitions_as_dict()}

    # A subgraph is a live, writable graph database — schema plus Cypher —
    # and it's the only such surface, since raw writes are blocked on the
    # parent. Losing any of these would make the cut pointless.
    for essential in (
      "read-graph-cypher",
      "get-graph-schema",
      "create-subgraph-node-table",
      "create-subgraph-relationship-table",
      "alter-subgraph-table",
      "drop-subgraph-table",
    ):
      assert essential in names, f"{essential} must survive the subgraph cut"

  def test_oltp_and_lifecycle_tools_are_withheld(self, all_flags_on):
    names = {t["name"] for t in _tools_for(SUBGRAPH).get_tool_definitions_as_dict()}

    for withheld in (
      "get-fiscal-calendar",  # OLTP — fails on the schema validator
      "list-information-blocks",  # OLTP — same
      "get-graph-sync-status",  # platform — answers about a relationship it lacks
      "materialize",  # platform — nothing materializes into a subgraph
      "sync-connection",  # platform — a subgraph has no connections
    ):
      assert withheld not in names, f"{withheld} must not be offered on a subgraph"

  def test_parent_keeps_everything(self, all_flags_on):
    """The cut must be scoped to subgraphs, not leak onto the parent."""
    names = {t["name"] for t in _tools_for(PARENT).get_tool_definitions_as_dict()}
    assert "get-fiscal-calendar" in names
    assert "materialize" in names

  def test_subgraph_writes_are_served_on_subgraphs_only(self, all_flags_on):
    """A main graph refuses raw writes, so it does not offer them."""
    parent = {t["name"] for t in _tools_for(PARENT).get_tool_definitions_as_dict()}
    subgraph = {t["name"] for t in _tools_for(SUBGRAPH).get_tool_definitions_as_dict()}
    for name in (
      "write-graph-cypher",
      "create-subgraph-node-table",
      "create-subgraph-relationship-table",
      "alter-subgraph-table",
      "drop-subgraph-table",
      "create-subgraph-import",
      "run-subgraph-import",
    ):
      assert name in subgraph, name
      assert name not in parent, name

  @pytest.mark.parametrize("extensions", [(), ("roboinvestor",)])
  def test_ledger_connection_tools_need_a_ledger(self, all_flags_on, extensions):
    """A write policy belongs to a connection that keeps books, and a pull
    sync fills a ledger; another graph's connections are pushed to."""
    client = MagicMock()
    client.graph_id = PARENT
    names = {
      t["name"]
      for t in GraphMCPTools(
        client, schema_extensions=extensions
      ).get_tool_definitions_as_dict()
    }
    assert "sync-connection" not in names
    assert "set-write-policy" not in names
    ledger = {t["name"] for t in _tools_for(PARENT).get_tool_definitions_as_dict()}
    assert {"sync-connection", "set-write-policy"} <= ledger

  @pytest.mark.asyncio
  async def test_a_subgraph_write_on_the_parent_says_subgraphs_only(self, all_flags_on):
    for name in ("write-graph-cypher", "create-subgraph-node-table"):
      result = await _tools_for(PARENT).call_tool(name, {})
      assert "writes to a subgraph" in result, name


@pytest.mark.unit
class TestNotApplicableOnSubgraph:
  @pytest.mark.asyncio
  async def test_a_withheld_tool_answers_instead_of_dead_ending(self):
    """A stale client session gets a typed answer, not a validator string.

    A client that listed tools before switching — or that ignored
    `tools/list_changed` — will call tools this graph no longer advertises.
    Letting that reach `extensions_session` surfaces "Invalid graph_id for
    schema name: kg…_entities", which describes an internal invariant the
    caller cannot act on.
    """
    result = await _tools_for(SUBGRAPH).call_tool(
      "get-fiscal-calendar", {}, return_raw=True
    )

    assert result["error"] == "not_applicable_on_subgraph"
    assert "subgraph" in result["message"].lower()
    # The answer has to carry the way forward, not just the refusal.
    assert "parent" in result["message"].lower()
    assert "read-graph-cypher" in result["available_tools"]

  @pytest.mark.asyncio
  async def test_the_guard_does_not_fire_on_the_parent(self):
    """Same call on the parent must reach the real tool, not the guard."""
    tools = _tools_for(PARENT)
    result = await tools.call_tool("get-fiscal-calendar", {}, return_raw=True)
    assert (
      not isinstance(result, dict)
      or result.get("error") != "not_applicable_on_subgraph"
    )


@pytest.mark.unit
class TestRoboLedgerRouteToolProfile:
  def test_no_exclusion_is_a_typo(self, all_flags_on):
    """A misspelled exclusion lists a tool it was meant to withhold, and
    nothing fails. Every name must be a real tool on a RoboLedger graph or
    on its subgraph: the subgraph's tools stay listed as a backstop, should
    the route ever reach one."""
    from robosystems.middleware.mcp.tools.manager import (
      ROBOLEDGER_ROUTE_TOOL_EXCLUSIONS,
    )

    real = {
      t["name"]
      for graph_id in (PARENT, SUBGRAPH)
      for t in _tools_for(graph_id).get_tool_definitions_as_dict()
    }
    unmatched = ROBOLEDGER_ROUTE_TOOL_EXCLUSIONS - real
    assert unmatched == set(), f"exclusions matching no real tool: {sorted(unmatched)}"

  def test_the_subgraph_write_tools_stay_excluded(self):
    """Withheld twice over: a main graph does not serve them, and the route
    lists them, so a route that ever reaches a subgraph still drops them."""
    from robosystems.middleware.mcp.tools.manager import (
      ROBOLEDGER_ROUTE_TOOL_EXCLUSIONS,
      SUBGRAPH_WRITE_TOOL_NAMES,
    )

    assert SUBGRAPH_WRITE_TOOL_NAMES <= ROBOLEDGER_ROUTE_TOOL_EXCLUSIONS

  def test_the_report_bundle_link_stays_off_the_chat_route(self, all_flags_on):
    from robosystems.middleware.mcp.tools.manager import (
      ROBOLEDGER_ROUTE_TOOL_EXCLUSIONS,
    )

    real = {t["name"] for t in _tools_for(PARENT).get_tool_definitions_as_dict()}
    assert "get-report-bundle" in real
    assert "get-report-bundle" in ROBOLEDGER_ROUTE_TOOL_EXCLUSIONS

  def test_the_accounting_surface_survives_the_cut(self, all_flags_on):
    from robosystems.middleware.mcp.tools.manager import (
      ROBOLEDGER_ROUTE_TOOL_EXCLUSIONS,
    )

    real = {t["name"] for t in _tools_for(PARENT).get_tool_definitions_as_dict()}
    kept = real - ROBOLEDGER_ROUTE_TOOL_EXCLUSIONS
    for tool in (
      "get-close-playbook",
      "get-fiscal-calendar",
      "close-period",
      "promote-obligations",
      "list-period-drafts",
      "create-event-block",
      "live-financial-statement",
      "read-graph-cypher",
    ):
      assert tool in kept, tool

  # The event-block design whole: rules a tenant writes and the event that
  # runs them, on every route.
  _SERVED_ON_EVERY_ROUTE = (
    "create-event-handler",
    "update-event-handler",
    "execute-event-block",
  )
  # The common ledger reads, each its own tool.
  _TYPED_READS = (
    "list-accounts",
    "list-journal-entries",
    "list-transactions",
    "get-trial-balance",
    "get-mapped-trial-balance",
    "list-reconciliations",
    "search-library-elements",
    "get-account-register",
    "list-flow-candidates",
    "get-classification-stats",
    "list-discharge-candidates",
    "list-bank-accounts",
    "list-reports",
    "list-element-arcs",
    "list-entities",
    "list-industries",
    "get-transaction",
    "list-allocation-overrides",
    "list-taxonomy-blocks",
    "get-taxonomy-block",
  )

  @staticmethod
  def _route(all_tools):
    from robosystems.middleware.mcp.tools.route_profile import ROBOLEDGER_ROUTE

    return ROBOLEDGER_ROUTE.serve(all_tools)

  def _withheld(self) -> set[str]:
    """Every tool the graph serves elsewhere that the route does not."""
    from robosystems.middleware.mcp.tools.manager import (
      ROBOLEDGER_ROUTE_TOOL_EXCLUSIONS,
    )

    every = _tools_for(PARENT).get_tool_definitions_as_dict()
    route = {t["name"] for t in self._route(every)}
    return {t["name"] for t in every} - route | ROBOLEDGER_ROUTE_TOOL_EXCLUSIONS

  @staticmethod
  def _naming(text: str, names: set[str]) -> list[str]:
    import re

    return sorted(
      name
      for name in names
      if re.search(rf"(?<![\w-]){re.escape(name)}(?![\w-])", text)
    )

  def test_free_form_graphql_stays_off_the_route(self, all_flags_on):
    """A directory lists named operations: the route's reads are the typed
    tools, and the GraphQL pair is served on the other routes only."""
    real = {t["name"] for t in _tools_for(PARENT).get_tool_definitions_as_dict()}
    route = {
      t["name"] for t in self._route(_tools_for(PARENT).get_tool_definitions_as_dict())
    }
    for name in ("query-graphql", "get-graphql-schema"):
      assert name in real, name
      assert name not in route, name

  def test_rule_and_event_tools_are_on_the_route(self, all_flags_on):
    real = {t["name"] for t in _tools_for(PARENT).get_tool_definitions_as_dict()}
    route = {
      t["name"] for t in self._route(_tools_for(PARENT).get_tool_definitions_as_dict())
    }
    for name in self._SERVED_ON_EVERY_ROUTE:
      assert name in real, name
      assert name in route, f"{name} must be offered on the route too"

  def test_the_named_reads_are_typed_tools_on_both(self, all_flags_on):
    real = {t["name"] for t in _tools_for(PARENT).get_tool_definitions_as_dict()}
    route = {
      t["name"] for t in self._route(_tools_for(PARENT).get_tool_definitions_as_dict())
    }
    for name in self._TYPED_READS:
      assert name in real, name
      assert name in route, name

  def test_no_route_tool_text_points_at_a_withheld_tool(self, all_flags_on):
    """A description or schema naming a tool the route lacks sends the model
    after an operation it cannot call. Every withheld tool, not only the
    latest: a stale reference outlives the exclusion that made it one."""
    import json

    withheld = self._withheld()
    for tool in self._route(_tools_for(PARENT).get_tool_definitions_as_dict()):
      text = tool["description"] + json.dumps(tool.get("inputSchema", {}))
      named = self._naming(text, withheld)
      assert not named, f"{tool['name']} names {named}"

  def test_route_instructions_name_no_withheld_tool(self, all_flags_on):
    from robosystems.middleware.mcp.tools.instructions import build_instructions

    names = {
      t["name"] for t in self._route(_tools_for(PARENT).get_tool_definitions_as_dict())
    } | {"get-graph-info"}
    group = [
      {"id": "ent_p", "name": "Parent", "is_group_parent": True},
      {"id": "ent_s", "name": "Sub", "consolidation_method": "equity"},
      {"id": "ent_c", "name": "Group", "entity_role": "consolidation"},
    ]
    out = build_instructions(
      graph_id=PARENT,
      tool_names=names,
      is_shared_repo=False,
      read_only=False,
      entities=group,
    )
    assert out is not None
    assert self._naming(out, self._withheld()) == []
    for read in (
      "get-account-register",
      "list-flow-candidates",
      "get-classification-stats",
      "list-discharge-candidates",
      "list-reconciliations",
    ):
      assert f"`{read}(" in out, read
    for read in (
      "get-trial-balance",
      "list-journal-entries",
      "list-accounts",
      "search-library-elements",
      "get-mapped-trial-balance",
    ):
      assert f"`{read}`" in out, read

  @pytest.mark.parametrize("mode", ["overview", "initiate", "recurring"])
  def test_the_close_playbook_names_no_withheld_tool(self, all_flags_on, mode):
    import json

    from robosystems.middleware.mcp.tools.playbook_tools import _build_playbook

    text = json.dumps(_build_playbook(mode))
    assert self._naming(text, self._withheld()) == []

  @pytest.mark.asyncio
  async def test_a_typed_read_dispatches_by_name(self, all_flags_on):
    from unittest.mock import patch

    from robosystems.models.api.extensions.taxonomies import FlowCandidate

    flow = FlowCandidate(
      element_id="el_debt",
      qname="rs-gaap:ProceedsFromIssuanceOfLongTermDebt",
      name="Proceeds from long-term debt",
      activity="financing",
    )
    session_cm = MagicMock()
    session_cm.__enter__ = MagicMock(return_value=MagicMock())
    session_cm.__exit__ = MagicMock(return_value=False)
    with (
      patch(
        "robosystems.middleware.mcp.tools.ledger_read_tools.extensions_session",
        return_value=session_cm,
      ),
      patch(
        "robosystems.operations.roboledger.reads.taxonomies.list_entity_flow_candidates",
        return_value=[flow],
      ),
    ):
      result = await _tools_for(PARENT).call_tool(
        "list-flow-candidates", {}, return_raw=True
      )
    assert result["flows"][0]["qname"] == flow.qname

  def test_the_route_serves_each_tool_as_the_universal_route_does(self, all_flags_on):
    """The route only withholds; every tool it serves is the same definition,
    so an event block takes any event kind there too."""
    every = _tools_for(PARENT).get_tool_definitions_as_dict()
    universal = {t["name"]: t for t in every}
    for tool in self._route(every):
      assert tool == universal[tool["name"]], tool["name"]
    for name in ("create-event-block", "preview-event-block"):
      event_type = universal[name]["inputSchema"]["properties"]["event_type"]
      assert "enum" not in event_type


def _names(graph_id: str, extensions: tuple[str, ...], **kwargs) -> set[str]:
  client = MagicMock()
  client.graph_id = graph_id
  tools = GraphMCPTools(client, schema_extensions=extensions, **kwargs)
  return {t["name"] for t in tools.get_tool_definitions_as_dict()}


@pytest.mark.unit
class TestReportSharesTool:
  """`list-report-shares` is the MCP twin of the `reportShares` field: a
  ledger tenant's read, served wherever that graph is, except the
  `/v1/mcp/roboledger` route."""

  def test_a_ledger_tenant_lists_it_writable_or_read_only(self, all_flags_on):
    assert "list-report-shares" in _names(PARENT, ("roboledger",))
    assert "list-report-shares" in _names(PARENT, ("roboledger",), read_only=True)

  def test_a_ledger_tenant_that_also_invests_lists_it(self, all_flags_on):
    assert "list-report-shares" in _names(PARENT, ("roboledger", "roboinvestor"))

  def test_a_fund_graph_without_a_ledger_does_not(self, all_flags_on, monkeypatch):
    from robosystems.config.env import EnvConfig

    monkeypatch.setattr(EnvConfig, "ROBOINVESTOR_ENABLED", True)
    names = _names(PARENT, ("roboinvestor",))
    assert "list-reports" in names
    assert "list-report-shares" not in names

  def test_a_generic_graph_does_not(self, all_flags_on):
    assert "list-report-shares" not in _names(PARENT, ())

  def test_the_sec_repository_does_not(self, all_flags_on):
    assert "list-report-shares" not in _names("sec", ("roboledger",))

  def test_a_subgraph_does_not(self, all_flags_on):
    assert "list-report-shares" not in _names(SUBGRAPH, ("roboledger",))

  def test_the_roboledger_route_withholds_it(self, all_flags_on):
    from robosystems.middleware.mcp.tools.route_profile import ROBOLEDGER_ROUTE

    every = _tools_for(PARENT).get_tool_definitions_as_dict()
    assert "list-report-shares" not in {
      t["name"] for t in ROBOLEDGER_ROUTE.serve(every)
    }

  def test_a_viewer_may_call_it_as_the_field_allows(self):
    """The field needs graph access and the ledger, any role; the tool is a
    read, so a viewer's call is not refused as a write."""
    from robosystems.middleware.mcp.tools.annotations import tool_annotations
    from robosystems.middleware.mcp.tools.classification import (
      READ_ONLY_MCP_TOOLS,
    )

    assert "list-report-shares" in READ_ONLY_MCP_TOOLS
    assert tool_annotations("list-report-shares", "T")["readOnlyHint"] is True

  @pytest.mark.asyncio
  async def test_a_call_reaches_the_share_read(self, all_flags_on):
    from robosystems.models.api.common import PaginationInfo
    from robosystems.models.api.extensions.report_shares import (
      ReportShareListResponse,
    )

    session_cm = MagicMock()
    session_cm.__enter__ = MagicMock(return_value=MagicMock())
    session_cm.__exit__ = MagicMock(return_value=False)
    empty = ReportShareListResponse(
      report_shares=[],
      pagination=PaginationInfo(total=0, limit=100, offset=0, has_more=False),
    )
    with (
      patch(
        "robosystems.middleware.mcp.tools.report_tools.extensions_session",
        return_value=session_cm,
      ),
      patch(
        "robosystems.operations.roboledger.reads.report_shares.list_report_shares",
        return_value=empty,
      ) as read,
    ):
      result = await _tools_for(PARENT).call_tool(
        "list-report-shares", {"report_id": "rpt_1"}, return_raw=True
      )
    assert result["report_shares"] == []
    assert read.call_args.kwargs["report_id"] == "rpt_1"
