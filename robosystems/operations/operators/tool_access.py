"""`ToolAccess` implementations: `HttpToolAccess` (the GraphMCPTools pipeline,
used by the worker adapter) and `DirectToolAccess` (in-process tool classes)."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from robosystems.logger import logger
from robosystems.security.operation_audit import AuditCaller

if TYPE_CHECKING:
  from robosystems.middleware.mcp import GraphMCPTools

# Under these keys a dict maps names to schemas; under the data keys the
# values are payloads, not schemas.
_NAME_MAPS = frozenset({"properties", "$defs", "definitions"})
_DATA_KEYS = frozenset({"default", "enum", "const", "example", "examples"})


def _repeats_its_name(name: str, schema: Any) -> bool:
  title = schema.get("title") if isinstance(schema, dict) else None
  if not isinstance(title, str):
    return False

  def letters(text: str) -> str:
    return "".join(ch for ch in text.lower() if ch.isalnum())

  return letters(title) == letters(name)


def without_titles(node: Any, names: bool = False) -> Any:
  """A JSON schema minus the titles that only repeat a name. Pydantic
  writes one beside every field ("Period Start" on ``period_start``) and
  every model; in an operator's cached prefix they are tokens that tell the
  model nothing. A title that says anything else is kept: the registrar
  labels each option of a payload union with one, and its description
  points the model at them."""
  if isinstance(node, dict):
    if names:
      return {
        name: {k: v for k, v in cleaned.items() if k != "title"}
        if _repeats_its_name(name, cleaned)
        else cleaned
        for name, cleaned in (
          (name, without_titles(schema)) for name, schema in node.items()
        )
      }
    return {
      key: value
      if key in _DATA_KEYS
      else without_titles(value, names=key in _NAME_MAPS)
      for key, value in node.items()
    }
  if isinstance(node, list):
    return [without_titles(item) for item in node]
  return node


class _RemoteToolHandle:
  """Tool-shaped handle whose ``execute`` goes through ``call_tool``.

  ``return_raw=True`` matters: the default JSON string would turn callers'
  ``"error" in result`` checks into substring matches.
  """

  def __init__(self, access: HttpToolAccess, tool_name: str) -> None:
    self._access = access
    self._tool_name = tool_name

  async def execute(self, arguments: dict[str, Any]) -> Any:
    return await self._access.call_tool(self._tool_name, arguments, return_raw=True)


class HttpToolAccess:
  """MCP tool access through the full GraphMCPTools pipeline.

  ``read_only`` must mirror the operator spec's flag: read-only operators skip
  the write-role gate, so a write-capable surface would be an ungated write
  path.
  """

  def __init__(
    self,
    graph_id: str,
    read_only: bool = True,
    user_id: str | None = None,
    caller: AuditCaller | None = None,
  ) -> None:
    self._graph_id = graph_id
    self._read_only = read_only
    self._user_id = user_id
    self._caller = caller
    self._client = None
    self._tools: GraphMCPTools | None = None

  @property
  def graph_id(self) -> str:
    return self._graph_id

  async def _ready(self) -> GraphMCPTools:
    """The tool pipeline, built on first use."""
    if self._tools is None:
      await self.initialize()
    tools = self._tools
    if tools is None:
      raise RuntimeError("MCP tools did not initialize")
    return tools

  async def initialize(self) -> None:
    if self._tools is not None:
      return

    from robosystems.middleware.mcp import GraphMCPTools, create_graph_mcp_client
    from robosystems.middleware.mcp.tools.manager import resolve_schema_extensions

    self._client = await create_graph_mcp_client(graph_id=self._graph_id)
    # Registrar tools stamp `created_by` from this; unset, writes are
    # attributed to `mcp:{graph_id}`.
    if self._user_id:
      self._client.user_id = self._user_id
    # The mutation audit attributes writes to this operator run.
    if self._caller is not None:
      self._client.audit_caller = self._caller
    schema_extensions = resolve_schema_extensions(self._graph_id)
    self._tools = GraphMCPTools(
      self._client,
      schema_extensions=schema_extensions,
      read_only=self._read_only,
    )
    logger.info(
      f"Initialized HTTP tool access for graph {self._graph_id} "
      f"(extensions={schema_extensions}, read_only={self._read_only})"
    )

  async def call_tool(
    self,
    tool_name: str,
    arguments: dict[str, Any],
    return_raw: bool = False,
  ) -> Any:
    tools = await self._ready()
    return await tools.call_tool(tool_name, arguments, return_raw=return_raw)

  async def stale_graph_notice(self, tool_name: str) -> dict[str, Any] | None:
    tools = await self._ready()
    return await tools.stale_graph_notice(tool_name)

  def get_tool_instance(self, tool_class: type) -> Any:
    """Return a handle that routes back through :meth:`call_tool`, so the
    ``read_only`` gating and registrar dispatch always apply. The class is
    instantiated only to read its name; never execute a tool object here."""
    tool_name = tool_class(self).get_tool_definition()["name"]
    return _RemoteToolHandle(self, tool_name)

  async def get_tool_schemas(self, names: list[str]) -> list[dict[str, Any]]:
    """MCP-shaped definitions for `names`, intersected with what this graph
    exposes."""
    tools = await self._ready()
    wanted = set(names)
    return [
      {
        "name": defn["name"],
        "description": defn["description"],
        "inputSchema": without_titles(defn["inputSchema"]),
      }
      for defn in tools.get_tool_definitions_as_dict()
      if defn["name"] in wanted
    ]

  async def close(self) -> None:
    if self._client:
      try:
        await self._client.close()
        logger.debug("Closed HTTP tool access connection")
      except Exception as e:
        logger.error(f"Error closing HTTP tool access: {e}")


class DirectToolAccess:
  """Instantiates tool classes in-process, acting as their client. Bypasses
  GraphMCPTools, so no read-only gating or registrar dispatch; neither adapter
  uses it."""

  def __init__(self, graph_id: str, user_id: str | None = None) -> None:
    self._graph_id = graph_id
    self._user_id = user_id
    self._tool_instances: dict[str, Any] = {}

  @property
  def graph_id(self) -> str:
    return self._graph_id

  @property
  def user_id(self) -> str | None:
    """Read by tools as ``client.user_id`` for ``created_by``."""
    return self._user_id

  def get_tool_instance(self, tool_class: type) -> Any:
    """Memoized per class; this object is the tool's client."""
    key = tool_class.__name__
    if key not in self._tool_instances:
      self._tool_instances[key] = tool_class(self)
    return self._tool_instances[key]

  async def call_tool(
    self,
    tool_name: str,
    arguments: dict[str, Any],
    return_raw: bool = False,
  ) -> Any:
    """Only tools already registered via ``get_tool_instance``."""
    for tool in self._tool_instances.values():
      defn = tool.get_tool_definition()
      if defn.get("name") == tool_name:
        return await tool.execute(arguments)
    raise ValueError(
      f"Tool '{tool_name}' not registered in DirectToolAccess. "
      f"Use get_tool_instance() to register tool classes first."
    )

  async def stale_graph_notice(self, tool_name: str) -> dict[str, Any] | None:
    """Neither adapter uses this access, so it reports no freshness."""
    return None

  async def get_tool_schemas(self, names: list[str]) -> list[dict[str, Any]]:
    """Only registered instances, so a model-driven loop on this sees none."""
    wanted = set(names)
    schemas: list[dict[str, Any]] = []
    for tool in self._tool_instances.values():
      defn = tool.get_tool_definition()
      if defn.get("name") in wanted:
        schemas.append(
          {
            "name": defn["name"],
            "description": defn["description"],
            "inputSchema": defn["inputSchema"],
          }
        )
    return schemas

  async def close(self) -> None:
    pass
