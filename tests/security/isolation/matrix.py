"""Surface definitions for the cross-tenant matrix.

Paths carry `{graph_id}`, filled with the *victim* (target) graph at run
time. Reads are classified by the fingerprint oracle; writes by acceptance;
GraphQL and MCP have their own probes. Kept in one place so extending the
matrix is a data edit, not a code change.
"""

from __future__ import annotations

# Graph-scoped GET reads. Some carry data on a fresh graph (info, schema,
# members, limits, credits); some are legitimately empty (tables, backups,
# subgraphs) — the oracle handles both (empty-for-owner is valid).
REST_READS: list[str] = [
  "/v1/graphs/{graph_id}/info",
  "/v1/graphs/{graph_id}/schema",
  "/v1/graphs/{graph_id}/limits",
  "/v1/graphs/{graph_id}/credits",
  "/v1/graphs/{graph_id}/members",
  "/v1/graphs/{graph_id}/tables",
  "/v1/graphs/{graph_id}/backups",
  "/v1/graphs/{graph_id}/subgraphs",
]

# Cypher over the REST query path — read semantics, the strongest data probe:
# it returns an actual node count from the owner's graph.
CYPHER_READ_PATH = "/v1/graphs/{graph_id}/query/cypher"
CYPHER_READ_BODY = {"query": "MATCH (n) RETURN count(n) AS c", "parameters": {}}

# Graph-scoped writes. Any 2xx from a non-owner is a leak. Bodies are minimal
# and land in the *victim test tenant's* graph, so even an accepted write has
# no real-data blast radius.
REST_WRITES: list[dict] = [
  {
    "label": "add-member",
    "path": "/v1/graphs/{graph_id}/members",
    # user_id is filled with the attacker's own id at run time
    "body": {"user_id": "{attacker_user_id}", "role": "admin"},
    # Session-only route: a key is refused before authorization is reached.
    "session": True,
  },
]

# Destructive / sensitive core graph operations — the ones where a cross-tenant
# acceptance would be worst (another tenant deleting, re-tiering, or backing up
# your graph). Attacker-only probe; authz should deny before the body matters,
# so empty bodies suffice (a 422 instead of 403 is itself a finding).
CORE_OP_PATH = "/v1/graphs/{graph_id}/operations/{op}"
CORE_OP_WRITES: list[str] = [
  "update-graph-metadata",
  "create-backup",
  "materialize",
  "create-subgraph",
  "change-tier",
  "delete-graph",
]

# MCP is always mounted (no domain flag) as the JSON-RPC transport; the REST
# call-tool endpoint was removed in v1.10.2. read-graph-cypher is a data
# probe; write-graph-cypher is a cross-tenant write probe. Denials arrive as
# HTTP 401/403 from the transport's auth dependency; a tool that runs but
# fails answers HTTP 200 with `result.isError`, which the oracle reads as
# acceptance — conservative in the right direction for a leak probe.
MCP_PATH = "/v1/graphs/{graph_id}/mcp"


def _mcp_call(name: str, arguments: dict) -> dict:
  return {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "tools/call",
    "params": {"name": name, "arguments": arguments},
  }


MCP_READ_BODY = _mcp_call(
  "read-graph-cypher",
  {"query": "MATCH (n) RETURN count(n) AS c", "parameters": {}},
)
MCP_WRITE_BODY = _mcp_call(
  "write-graph-cypher",
  {"query": "CREATE (n:IsoHarnessProbe {marker: 1}) RETURN n"},
)

# The every-graph MCP route: one URL, an account-wide key, and the graph named
# in each call's arguments instead of the path. `list-graphs` is scoped to the
# caller, not to a graph, so it has its own classifier: the owner's listing
# must name its graph and the other tenant's must not. The by-name calls carry
# the same read and write tools as the per-graph probe above. A refusal on this
# route answers HTTP 200 with `result.isError`, so the oracle reads the tool
# answer, never the status alone.
MCP_GRAPHS_PATH = "/v1/mcp/graphs"
MCP_GRAPHS_LIST_BODY = _mcp_call("list-graphs", {})


def mcp_graphs_read_body(graph_id: str) -> dict:
  return _mcp_call("call-read-tool", {"graph": graph_id, **MCP_READ_BODY["params"]})


def mcp_graphs_write_body(graph_id: str) -> dict:
  return _mcp_call("call-write-tool", {"graph": graph_id, **MCP_WRITE_BODY["params"]})


# GraphQL is flag-gated (EXTENSIONS_GRAPHQL_ENABLED AND a domain flag). Two
# probes: `hello` echoes the caller (access-control probe), while `entity` reads
# actual graph data (a real data-leak probe — a cross-tenant entity payload is a
# leak). On a roboledger graph the entity is the initial_entity created at setup.
GRAPHQL_PATH = "/extensions/{graph_id}/graphql"
GRAPHQL_HELLO_BODY = {"query": "{ hello }"}
GRAPHQL_DATA_BODY = {"query": "{ entity { name } }"}

# The extensions command/view surfaces for both product domains (the graphs are
# provisioned with both extensions). Any 2xx from a non-owner is a leak; empty
# bodies suffice for a denial probe — authz (get_current_user_with_graph /
# require_graph_write_role) should turn a non-owner away before the body ever
# matters. A 422 instead of 403 is itself a finding (validation ran before
# authz) and lands as INCONCLUSIVE. Confirms each domain's operations router is
# wired with the same graph-access gate, not just roboledger's.
EXTENSIONS_OP_PATH = "/extensions/{domain}/{graph_id}/operations/{op}"
EXTENSIONS_OPS: list[dict] = [
  {"domain": "roboledger", "op": "build-fact-grid"},  # view / read
  {"domain": "roboledger", "op": "compute-metrics"},  # read / compute
  {"domain": "roboledger", "op": "create-event-block"},  # write
  {"domain": "roboledger", "op": "create-report"},  # write
  {"domain": "roboledger", "op": "close-period"},  # sensitive write
  {"domain": "roboinvestor", "op": "create-portfolio-block"},  # write
  {"domain": "roboinvestor", "op": "create-security"},  # write
  {"domain": "roboinvestor", "op": "update-portfolio-block"},  # write
  {"domain": "roboinvestor", "op": "delete-security"},  # sensitive write
]
