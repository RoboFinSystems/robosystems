"""Tool text names only tools the graph serves.

A description, an input schema, the handshake instructions or an error's tool
list that names a tool the graph does not serve sends the model after an
operation it cannot call. Each graph type is built at full surface (every flag
on), and every tool name any graph type serves, plus the operations held from
MCP, counts as a name to look for. A held operation is not named at all, not
even as a REST operation: a chat client cannot call REST, and a directory
reviewer reads the name as a reference to a tool that is not there.

Read-only ledger and investor graphs are the shape the Analyst operator reads;
the RoboLedger directory route is the ledger's tool list less its exclusions.
"""

import functools
import json
import re
from dataclasses import dataclass
from unittest.mock import MagicMock

import pytest

from robosystems.config.shared_repositories import (
  get_manifest,
  is_shared_repository_or_subgraph,
)
from robosystems.middleware.mcp.exposure_policy import MCP_EXPOSURE_HOLDS
from robosystems.middleware.mcp.tools.manager import GraphMCPTools
from robosystems.middleware.mcp.tools.route_profile import (
  ROBOLEDGER_ROUTE,
  UNIVERSAL_ROUTE,
  RouteProfile,
)
from robosystems.routers.graphs.mcp.handlers import (
  instructions_for,
  served_tool_definitions,
)

PARENT = "kg19ed34f81c37ba3f31fa"
SUBGRAPH = f"{PARENT}_ws"


@dataclass(frozen=True)
class Case:
  graph_id: str
  extensions: tuple[str, ...]
  # None: as `MCPHandler` decides it, read-only on a shared repository alone.
  read_only: bool | None = None
  route: RouteProfile = UNIVERSAL_ROUTE

  @property
  def is_read_only(self) -> bool:
    if self.read_only is not None:
      return self.read_only
    return is_shared_repository_or_subgraph(self.graph_id)


LEDGER = ("roboledger",)
INVESTOR = ("roboinvestor",)
BOTH = ("roboledger", "roboinvestor")

GRAPH_TYPES: dict[str, Case] = {
  "generic": Case(PARENT, ()),
  "roboledger": Case(PARENT, LEDGER),
  "roboinvestor": Case(PARENT, INVESTOR),
  "roboledger+roboinvestor": Case(PARENT, BOTH),
  "roboledger-read-only": Case(PARENT, LEDGER, read_only=True),
  "roboinvestor-read-only": Case(PARENT, INVESTOR, read_only=True),
  "roboledger+roboinvestor-read-only": Case(PARENT, BOTH, read_only=True),
  "roboledger-route": Case(PARENT, LEDGER, route=ROBOLEDGER_ROUTE),
  "roboledger+roboinvestor-route": Case(PARENT, BOTH, route=ROBOLEDGER_ROUTE),
  "sec": Case("sec", ()),  # extensions from the manifest
  "subgraph-of-ledger": Case(SUBGRAPH, LEDGER),
  "subgraph-of-generic": Case(SUBGRAPH, ()),
}
SUBGRAPH_TYPES = ("subgraph-of-ledger", "subgraph-of-generic")

# Deliberate mentions of a tool name the graph does not serve: (tool, name).
ALLOWED_MENTIONS = {
  # Says there is no such tool, so the model stops looking for one.
  ("list-period-drafts", "create-closing-entry"),
  # One operation with one text serves ledger graphs and a fund's graph. The
  # two tools named are the ledger's; on a fund's graph `standardize-report`
  # computes a framework's metrics itself.
  ("create-taxonomy-block", "compute-metrics"),
  ("create-taxonomy-block", "create-information-block"),
  ("update-taxonomy-block", "compute-metrics"),
}

# A reporting group, as `ledger_entities` returns it for a ledger graph.
_GROUP = [
  {"id": "ent_p", "name": "Parent", "is_group_parent": True},
  {"id": "ent_s", "name": "Sub", "consolidation_method": "equity"},
  {"id": "ent_c", "name": "Group", "entity_role": "consolidation"},
]


@pytest.fixture
def all_flags_on(monkeypatch):
  """Every optional family registered, so each graph type is at full surface.

  Patched on the class: undoing a patch on the `env` instance leaves an
  instance attribute behind that shadows later class-level patches.
  """
  from robosystems.config.env import EnvConfig

  for flag in (
    "MCP_WORKSPACE_ENABLED",
    "MCP_SUBGRAPH_OPS_ENABLED",
    "MCP_GRAPHQL_ENABLED",
    "EXTENSIONS_GRAPHQL_ENABLED",
    "ROBOLEDGER_ENABLED",
    "ROBOINVESTOR_ENABLED",
    "FACT_GRID_ENABLED",
    "SEMANTIC_MEMORY_ENABLED",
    "MCP_SEMANTIC_MEMORY_ENABLED",
    "SEMANTIC_SEARCH_ENABLED",
    # A shared repository's corpus search, off unless a deployment runs it.
    "OPENSEARCH_ENABLED",
  ):
    monkeypatch.setattr(EnvConfig, flag, True)


def _tools(kind: str) -> GraphMCPTools:
  case = GRAPH_TYPES[kind]
  extensions = case.extensions
  if case.graph_id == "sec":
    extensions = tuple(get_manifest("sec").schema_extensions or ())
  client = MagicMock()
  client.graph_id = case.graph_id
  return GraphMCPTools(
    client, schema_extensions=extensions, read_only=case.is_read_only
  )


@functools.cache
def _served(kind: str) -> tuple[dict, ...]:
  """What a connection lists, read once: the flags are the same every test."""
  case = GRAPH_TYPES[kind]
  return tuple(case.route.serve(served_tool_definitions(_tools(kind), case.graph_id)))


def _names(kind: str) -> set[str]:
  return {t["name"] for t in _served(kind)}


def _known() -> set[str]:
  served = set().union(*(_names(kind) for kind in GRAPH_TYPES))
  return served | set(MCP_EXPOSURE_HOLDS) | {"get-graph-info"}


def _named(text: str, known: set[str]) -> set[str]:
  """The known tool names ``text`` mentions. A one-word name (`recall`,
  `disclosures`) is a tool only in backticks; elsewhere it is a word."""
  hits = set()
  for name in known:
    if "-" in name:
      pattern = rf"(?<![\w-]){re.escape(name)}(?![\w-])"
    else:
      pattern = rf"`{re.escape(name)}[`(]"
    if re.search(pattern, text):
      hits.add(name)
  return hits


def _unknown_tool_like(text: str, known: set[str]) -> set[str]:
  """Backticked names shaped like a tool (a known tool's verb, then more)
  that are no tool at all: a retired tool, or a typo."""
  verbs = {name.split("-", 1)[0] for name in known if "-" in name}
  return {
    token
    for token in re.findall(r"`([a-z][a-z0-9]*(?:-[a-z0-9]+)+)`", text)
    if token.split("-", 1)[0] in verbs and token not in known
  }


def _text(tool: dict) -> str:
  return tool.get("description", "") + json.dumps(tool.get("inputSchema", {}))


def _strings(value) -> list[str]:
  """Every string in a description or schema, as written (not JSON-escaped)."""
  if isinstance(value, str):
    return [value]
  if isinstance(value, dict):
    return [s for v in value.values() for s in _strings(v)]
  if isinstance(value, list):
    return [s for v in value for s in _strings(v)]
  return []


def _named_held(text: str, known: set[str]) -> set[str]:
  """Operations held from MCP that the text names."""
  hits = set()
  for name in known & set(MCP_EXPOSURE_HOLDS):
    if "-" in name:
      pattern = rf"(?<![\w-]){re.escape(name)}(?![\w-])"
    else:
      pattern = rf"`{re.escape(name)}`"
    if re.search(pattern, text):
      hits.add(name)
  return hits


_HEADER = r"\*\*[A-Z][A-Z0-9 /'&-]+:?\*\*:?"


def _empty_sections(description: str) -> list[str]:
  """Section headers with nothing under them before the next one."""
  return re.findall(rf"({_HEADER})\s*(?={_HEADER}|\Z)", description)


@pytest.mark.unit
@pytest.mark.parametrize("kind", list(GRAPH_TYPES))
class TestToolReferencesServed:
  def test_descriptions_and_schemas_name_only_served_tools(self, all_flags_on, kind):
    served = _names(kind)
    known = _known()
    stray = {}
    for tool in _served(kind):
      text = _text(tool)
      named = _named(text, known) | _unknown_tool_like(text, known)
      missing = {
        name
        for name in named - served - set(MCP_EXPOSURE_HOLDS)
        if (tool["name"], name) not in ALLOWED_MENTIONS
      } | _named_held("\n".join(_strings(tool)), known)
      if missing:
        stray[tool["name"]] = sorted(missing)
    assert stray == {}, f"{kind}: tool text names tools it does not serve: {stray}"

  def test_a_funds_graph_serves_the_tools_that_define_a_framework(
    self, all_flags_on, kind
  ):
    """They are RoboLedger operations that admit an investor graph
    (`OperationSpec.also_extensions`), with the two reads beside them."""
    if kind != "roboinvestor":
      return
    assert {
      "create-taxonomy-block",
      "update-taxonomy-block",
      "delete-taxonomy-block",
      "list-taxonomy-blocks",
      "get-taxonomy-block",
      "set-report-mapping",
      "standardize-report",
      "preview-report-mapping",
      "review-report-mapping",
    } <= _names(kind)

  def test_no_section_is_left_empty(self, all_flags_on, kind):
    """A section whose every line named an unserved tool is dropped whole."""
    empty = {
      tool["name"]: found
      for tool in _served(kind)
      if (found := _empty_sections(tool.get("description", "")))
    }
    assert empty == {}, f"{kind}: empty sections {empty}"

  def test_instructions_name_only_served_tools(self, all_flags_on, kind):
    case = GRAPH_TYPES[kind]
    served = _names(kind)
    entities = _GROUP if "get-close-playbook" in served else None
    out = instructions_for(case.graph_id, served, case.is_read_only, entities)
    assert out is not None
    known = _known()
    missing = (_named(out, known) | _unknown_tool_like(out, known)) - served
    assert missing == set(), f"{kind}: instructions name {sorted(missing)}"


GRAPHQL_TOOLS = {"query-graphql", "get-graphql-schema"}


@pytest.mark.unit
@pytest.mark.parametrize("kind", list(GRAPH_TYPES))
class TestGraphqlFollowsTheGraph:
  """GraphQL fields resolve only on a graph with the ledger or investor
  extension, and its examples name fields that graph answers.

  The schema's own text (`get-graphql-schema` output) is not checked for tool
  names: it is the GraphQL schema the apps and the REST reference share, and
  it names the REST operations that act on its objects. The tool lists only
  the root fields of the graph's own extensions, so another domain's text
  never reaches it.
  """

  def test_served_only_with_an_extension(self, all_flags_on, kind):
    served = _names(kind)
    case = GRAPH_TYPES[kind]
    answers = bool({"roboledger", "roboinvestor"} & set(case.extensions))
    expected = answers and case.graph_id != "sec" and case.graph_id != SUBGRAPH
    if case.route is ROBOLEDGER_ROUTE:
      expected = False  # the directory route withholds free-form GraphQL
    assert (served >= GRAPHQL_TOOLS) is expected
    assert not (GRAPHQL_TOOLS & served) or expected

  @pytest.mark.asyncio
  async def test_examples_resolve_on_this_graph(self, all_flags_on, kind):
    if not _names(kind) >= GRAPHQL_TOOLS:
      pytest.skip("no GraphQL on this graph type")
    tools = _tools(kind)
    by_name = {t["name"]: t for t in _served(kind)}
    schema_tool = tools.graphql_schema_tool
    assert schema_tool is not None
    index = (await schema_tool.execute({}))["schema"]
    roots = {line.split("(")[0].split(":")[0] for line in index.splitlines()[1:]}

    example = re.search(r"``\{ (\w+) ", by_name["query-graphql"]["description"])
    assert example, "query-graphql has no example"
    assert example.group(1) in roots

    names = re.search(
      r"e\.g\. ``\[([^\]]+)\]``", by_name["get-graphql-schema"]["description"]
    )
    assert names, "get-graphql-schema has no types example"
    types = [n.strip().strip("'") for n in names.group(1).split(",")]
    result = await schema_tool.execute({"types": types})
    assert "unknown_types" not in result


@pytest.mark.unit
def test_a_held_operation_is_not_named():
  known = {"auto-map-elements", "initialize"}
  assert _named_held("the `auto-map-elements` operation (REST)", known) == {
    "auto-map-elements"
  }
  assert _named_held("use `auto-map-elements` for bulk", known) == {"auto-map-elements"}
  assert _named_held("a calendar (`initialize`)", known) == {"initialize"}
  assert _named_held("initialize the chart", known) == set()


@pytest.mark.unit
def test_an_empty_section_is_found():
  assert _empty_sections("x\n\n**WHEN TO USE:**\n\n**PARAMETERS:**\n- a") == [
    "**WHEN TO USE:**"
  ]
  assert _empty_sections("**RETURNS:** a JSON object") == []


@pytest.mark.unit
@pytest.mark.parametrize("kind", SUBGRAPH_TYPES)
class TestSubgraphRefusal:
  @pytest.mark.asyncio
  async def test_available_tools_are_the_subgraph_s_own(self, all_flags_on, kind):
    """A tool the subgraph does not serve is refused with the tools it does."""
    result = await _tools(kind).call_tool("get-fiscal-calendar", {}, return_raw=True)
    assert result["error"] == "not_applicable_on_subgraph"
    assert set(result["available_tools"]) <= _names(kind)
    assert "ledger" not in result["message"].lower()
