"""Tool text names only tools the graph serves.

A description, an input schema, the handshake instructions or an error's tool
list that names a tool the graph does not serve sends the model after an
operation it cannot call. Each graph type is built at full surface (every flag
on), and every tool name any graph type serves, plus the operations held from
MCP, counts as a name to look for.
"""

import functools
import json
import re
from unittest.mock import MagicMock

import pytest

from robosystems.config.shared_repositories import (
  get_manifest,
  is_shared_repository_or_subgraph,
)
from robosystems.middleware.mcp.exposure_policy import MCP_EXPOSURE_HOLDS
from robosystems.middleware.mcp.tools.manager import GraphMCPTools
from robosystems.routers.graphs.mcp.handlers import (
  instructions_for,
  served_tool_definitions,
)

PARENT = "kg19ed34f81c37ba3f31fa"
SUBGRAPH = f"{PARENT}_ws"

GRAPH_TYPES: dict[str, tuple[str, tuple[str, ...]]] = {
  "generic": (PARENT, ()),
  "roboledger": (PARENT, ("roboledger",)),
  "roboinvestor": (PARENT, ("roboinvestor",)),
  "roboledger+roboinvestor": (PARENT, ("roboledger", "roboinvestor")),
  "sec": ("sec", ()),  # extensions from the manifest
  "subgraph-of-ledger": (SUBGRAPH, ("roboledger",)),
  "subgraph-of-generic": (SUBGRAPH, ()),
}
SUBGRAPH_TYPES = ("subgraph-of-ledger", "subgraph-of-generic")

# Deliberate mentions of a tool name the graph does not serve: (tool, name).
ALLOWED_MENTIONS = {
  # Says there is no such tool, so the model stops looking for one.
  ("list-period-drafts", "create-closing-entry"),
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
  ):
    monkeypatch.setattr(EnvConfig, flag, True)


def _tools(kind: str) -> GraphMCPTools:
  graph_id, extensions = GRAPH_TYPES[kind]
  if graph_id == "sec":
    extensions = tuple(get_manifest("sec").schema_extensions or ())
  client = MagicMock()
  client.graph_id = graph_id
  # As `MCPHandler` builds it: a shared repository is read-only.
  return GraphMCPTools(
    client,
    schema_extensions=extensions,
    read_only=is_shared_repository_or_subgraph(graph_id),
  )


@functools.cache
def _served(kind: str) -> tuple[dict, ...]:
  """What a connection lists, read once: the flags are the same every test."""
  graph_id, _ = GRAPH_TYPES[kind]
  return tuple(served_tool_definitions(_tools(kind), graph_id))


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
        name for name in named - served if (tool["name"], name) not in ALLOWED_MENTIONS
      }
      if missing:
        stray[tool["name"]] = sorted(missing)
    assert stray == {}, f"{kind}: tool text names tools it does not serve: {stray}"

  def test_instructions_name_only_served_tools(self, all_flags_on, kind):
    graph_id, _ = GRAPH_TYPES[kind]
    served = _names(kind)
    entities = _GROUP if "get-close-playbook" in served else None
    out = instructions_for(
      graph_id,
      served,
      is_shared_repository_or_subgraph(graph_id),
      entities,
    )
    assert out is not None
    known = _known()
    missing = (_named(out, known) | _unknown_tool_like(out, known)) - served
    assert missing == set(), f"{kind}: instructions name {sorted(missing)}"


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
