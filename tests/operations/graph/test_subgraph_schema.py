"""Tests for a subgraph's own tables: create, alter and drop."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException

from robosystems.operations.graph import subgraph_schema
from robosystems.operations.graph.subgraph_schema import (
  SubgraphSchemaError,
  alter_table,
  create_node_table,
  create_relationship_table,
  drop_table,
)

SUBGRAPH = "kg1234567890abcdef_scratch"
MAIN = "kg1234567890abcdef"

PERSON = [
  {"name": "identifier", "type": "STRING", "is_primary_key": True},
  {"name": "name", "type": "STRING"},
]


class Catalog:
  """A Graph API client over an in-memory catalog: tables by name, each with
  a type, columns (the first is a node table's primary key) and, for a
  relationship table, its endpoint pairs."""

  def __init__(self, **tables: dict):
    self.tables = tables
    self.client = MagicMock()
    self.client.graph_id = None
    self.client.execute_query = AsyncMock(side_effect=self._query)
    self.client.install_schema = AsyncMock(return_value={"success": True})
    self.client.alter_schema = AsyncMock(return_value={"success": True})
    self.client.close = AsyncMock()

  async def _query(self, query: str, params=None):
    if "SHOW_TABLES" in query:
      return [{"name": n, "type": t["type"]} for n, t in self.tables.items()]
    name = query.split("'")[1]
    table = self.tables[name]
    if "TABLE_INFO" in query:
      rows = []
      for i, column in enumerate(table["columns"]):
        row = {"name": column, "type": "STRING"}
        if table["type"] == "NODE":
          row["primary key"] = i == 0
        rows.append(row)
      return rows
    if "SHOW_CONNECTION" in query:
      return [
        {"source table name": f, "destination table name": t}
        for f, t in table.get("connections", [])
      ]
    return []


class Wired:
  def __init__(self, catalog: Catalog):
    self.catalog = catalog
    self.lock = MagicMock()
    self.lock.release = AsyncMock()
    self.lock.aclose = AsyncMock()
    self.acquire = AsyncMock(return_value=self.lock)
    self.paused = AsyncMock()
    self.invalidate = AsyncMock()


@pytest.fixture
def wire():
  """Patch the factory, the write lock, the pause check and the MCP cache."""
  patches = []

  def apply(catalog: Catalog) -> Wired:
    wired = Wired(catalog)
    for target, value in (
      (
        "robosystems.graph_api.client.factory.GraphClientFactory.create_client",
        AsyncMock(return_value=catalog.client),
      ),
      (
        "robosystems.operations.graph.commands.materialize.acquire_materialize_lock",
        wired.acquire,
      ),
      (
        "robosystems.middleware.graph.write_pause.refuse_while_writes_paused",
        wired.paused,
      ),
      ("robosystems.middleware.mcp.cache.invalidate_schema_cache", wired.invalidate),
    ):
      p = patch(target, value)
      p.start()
      patches.append(p)
    return wired

  yield apply
  for p in patches:
    p.stop()


def _node(*columns):
  return {"type": "NODE", "columns": list(columns)}


def _rel(connections, *columns):
  return {"type": "REL", "columns": list(columns), "connections": connections}


class TestScope:
  @pytest.mark.unit
  @pytest.mark.asyncio
  @pytest.mark.parametrize(
    ("graph_id", "code"), [(MAIN, "subgraph_required"), ("sec_historical", "read_only")]
  )
  async def test_only_a_tenant_subgraph(self, wire, graph_id, code):
    wired = wire(Catalog())
    for call in (
      create_node_table(graph_id=graph_id, table_name="Person", properties=PERSON),
      drop_table(graph_id=graph_id, table_name="Person"),
    ):
      with pytest.raises(SubgraphSchemaError) as e:
        await call
      assert e.value.code == code
    wired.catalog.client.install_schema.assert_not_awaited()
    wired.catalog.client.alter_schema.assert_not_awaited()


class TestCreateNodeTable:
  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_new_table_is_created_and_the_cache_cleared(self, wire):
    wired = wire(Catalog())
    result = await create_node_table(
      graph_id=SUBGRAPH, table_name="Person", properties=PERSON
    )

    assert result["created"] is True
    ddl = wired.catalog.client.install_schema.await_args.kwargs["custom_ddl"]
    assert ddl == (
      "CREATE NODE TABLE IF NOT EXISTS `Person`"
      "(`identifier` STRING, `name` STRING, PRIMARY KEY(`identifier`))"
    )
    assert wired.catalog.client.graph_id == SUBGRAPH
    wired.invalidate.assert_awaited_once_with(SUBGRAPH)
    wired.catalog.client.close.assert_awaited_once()

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_the_same_table_again_changes_nothing(self, wire):
    wired = wire(Catalog(Person=_node("identifier", "name")))
    result = await create_node_table(
      graph_id=SUBGRAPH, table_name="Person", properties=PERSON
    )
    assert result["created"] is False
    wired.catalog.client.install_schema.assert_not_awaited()
    wired.invalidate.assert_not_awaited()

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_property_the_table_lacks_points_at_alter(self, wire):
    wire(Catalog(Person=_node("identifier")))
    with pytest.raises(SubgraphSchemaError) as e:
      await create_node_table(graph_id=SUBGRAPH, table_name="Person", properties=PERSON)
    assert e.value.code == "table_exists"
    assert e.value.details["missing_properties"] == ["name"]
    assert "alter-subgraph-table" in str(e.value)

  @pytest.mark.unit
  @pytest.mark.asyncio
  @pytest.mark.parametrize(
    ("table_name", "properties", "code"),
    [
      ("bad name", PERSON, "invalid_table_name"),
      ("Person", [], "invalid_properties"),
      ("Person", [{"name": "identifier", "type": "STRING"}], "missing_primary_key"),
      ("Person", [{"name": "Bad", "type": "STRING"}], "invalid_property_name"),
      ("Person", [{"name": "x", "type": "FLOAT"}], "invalid_property_type"),
    ],
  )
  async def test_bad_input_is_refused_before_the_graph(
    self, wire, table_name, properties, code
  ):
    wired = wire(Catalog())
    with pytest.raises(SubgraphSchemaError) as e:
      await create_node_table(
        graph_id=SUBGRAPH, table_name=table_name, properties=properties
      )
    assert e.value.code == code
    wired.catalog.client.execute_query.assert_not_awaited()

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_failed_install_is_reported(self, wire):
    wired = wire(Catalog())
    wired.catalog.client.install_schema.return_value = {
      "success": False,
      "message": "Binder exception",
    }
    with pytest.raises(SubgraphSchemaError) as e:
      await create_node_table(graph_id=SUBGRAPH, table_name="Person", properties=PERSON)
    assert e.value.code == "schema_install_failed"
    wired.invalidate.assert_not_awaited()


class TestCreateRelationshipTable:
  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_new_table_joins_its_endpoints(self, wire):
    wired = wire(Catalog(Person=_node("identifier")))
    result = await create_relationship_table(
      graph_id=SUBGRAPH,
      table_name="KNOWS",
      from_node="Person",
      to_node="Person",
      properties=[{"name": "since", "type": "INT64"}],
    )
    assert result["created"] is True
    ddl = wired.catalog.client.install_schema.await_args.kwargs["custom_ddl"]
    assert ddl == (
      "CREATE REL TABLE IF NOT EXISTS `KNOWS`(FROM `Person` TO `Person`, `since` INT64)"
    )

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_other_endpoints_are_refused(self, wire):
    wire(Catalog(WORKS_ON=_rel([("Person", "Project")])))
    with pytest.raises(SubgraphSchemaError) as e:
      await create_relationship_table(
        graph_id=SUBGRAPH,
        table_name="WORKS_ON",
        from_node="Person",
        to_node="Team",
        properties=[],
      )
    assert e.value.code == "table_exists"
    assert e.value.details["connections"] == [
      {"from_node": "Person", "to_node": "Project"}
    ]


class TestAlterTable:
  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_add_a_property(self, wire):
    catalog = Catalog(Person=_node("identifier"))
    wired = wire(catalog)

    async def add(graph_id, change):
      catalog.tables["Person"]["columns"].append(change["property_name"])
      return {"success": True}

    catalog.client.alter_schema.side_effect = add
    result = await alter_table(
      graph_id=SUBGRAPH,
      table_name="person",
      action="add_property",
      property_name="age",
      property_type="INT64",
    )

    graph_id, change = catalog.client.alter_schema.await_args.args
    assert graph_id == SUBGRAPH
    assert change["table_name"] == "Person"  # the catalog's own spelling
    assert change["action"] == "add_property"
    assert result["properties"] == ["identifier", "age"]
    wired.acquire.assert_awaited_once()
    wired.lock.release.assert_awaited_once()
    wired.invalidate.assert_awaited_once_with(SUBGRAPH)

  @pytest.mark.unit
  @pytest.mark.asyncio
  @pytest.mark.parametrize(
    ("kwargs", "code"),
    [
      (
        {"action": "add_property", "property_name": "name", "property_type": "STRING"},
        "property_exists",
      ),
      ({"action": "drop_property", "property_name": "age"}, "no_such_property"),
      ({"action": "drop_property", "property_name": "identifier"}, "primary_key_fixed"),
      (
        {
          "action": "rename_property",
          "property_name": "identifier",
          "new_property_name": "id",
        },
        "primary_key_fixed",
      ),
      (
        {
          "action": "rename_property",
          "property_name": "name",
          "new_property_name": "identifier",
        },
        "property_exists",
      ),
    ],
  )
  async def test_changes_the_table_cannot_take(self, wire, kwargs, code):
    wired = wire(Catalog(Person=_node("identifier", "name")))
    with pytest.raises(SubgraphSchemaError) as e:
      await alter_table(graph_id=SUBGRAPH, table_name="Person", **kwargs)
    assert e.value.code == code
    wired.catalog.client.alter_schema.assert_not_awaited()
    wired.lock.release.assert_awaited_once()

  @pytest.mark.unit
  @pytest.mark.asyncio
  @pytest.mark.parametrize(
    ("kwargs", "code"),
    [
      ({"action": "truncate", "property_name": "name"}, "invalid_action"),
      ({"action": "add_property", "property_name": "age"}, "invalid_property_type"),
      ({"action": "rename_property", "property_name": "name"}, "invalid_property_name"),
    ],
  )
  async def test_incomplete_requests_are_refused_before_the_lock(
    self, wire, kwargs, code
  ):
    wired = wire(Catalog(Person=_node("identifier", "name")))
    with pytest.raises(SubgraphSchemaError) as e:
      await alter_table(graph_id=SUBGRAPH, table_name="Person", **kwargs)
    assert e.value.code == code
    wired.acquire.assert_not_awaited()

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_running_import_holds_the_change_off(self, wire):
    wired = wire(Catalog(Person=_node("identifier", "name")))
    wired.acquire.side_effect = HTTPException(
      status_code=409, detail="held", headers={"Retry-After": "45"}
    )
    with pytest.raises(SubgraphSchemaError) as e:
      await alter_table(
        graph_id=SUBGRAPH,
        table_name="Person",
        action="drop_property",
        property_name="name",
      )
    assert e.value.code == "graph_busy"
    assert e.value.retry_after_seconds == 45
    wired.catalog.client.alter_schema.assert_not_awaited()

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_paused_writes_refuse_before_the_lock(self, wire):
    wired = wire(Catalog(Person=_node("identifier", "name")))
    wired.paused.side_effect = HTTPException(status_code=503, detail="paused")
    with pytest.raises(SubgraphSchemaError) as e:
      await alter_table(
        graph_id=SUBGRAPH,
        table_name="Person",
        action="drop_property",
        property_name="name",
      )
    assert e.value.code == "writes_paused"
    wired.acquire.assert_not_awaited()


class TestDropTable:
  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_drop_a_table(self, wire):
    wired = wire(Catalog(Person=_node("identifier")))
    result = await drop_table(graph_id=SUBGRAPH, table_name="Person")

    assert result["dropped"] is True
    assert wired.catalog.client.alter_schema.await_args.args == (
      SUBGRAPH,
      {"action": "drop_table", "table_name": "Person"},
    )
    wired.lock.release.assert_awaited_once()
    wired.invalidate.assert_awaited_once_with(SUBGRAPH)

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_missing_table(self, wire):
    wired = wire(Catalog())
    with pytest.raises(SubgraphSchemaError) as e:
      await drop_table(graph_id=SUBGRAPH, table_name="Person")
    assert e.value.code == "no_such_table"
    wired.lock.release.assert_awaited_once()

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_the_engine_refusing_is_reported(self, wire):
    wired = wire(Catalog(Person=_node("identifier")))
    wired.catalog.client.alter_schema.return_value = {
      "success": False,
      "message": "Schema change failed: Person is referenced by KNOWS",
    }
    with pytest.raises(SubgraphSchemaError) as e:
      await drop_table(graph_id=SUBGRAPH, table_name="Person")
    assert e.value.code == "schema_change_failed"
    assert "KNOWS" in str(e.value)
    wired.invalidate.assert_not_awaited()
    wired.lock.release.assert_awaited_once()


class TestAfterTheChange:
  """Once the change has landed, nothing afterwards turns it into a failure."""

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_failed_re_read_still_reports_the_change(self, wire):
    catalog = Catalog(Person=_node("identifier", "name"))
    wired = wire(catalog)
    reads = 0
    original = catalog._query

    async def query(q, params=None):
      nonlocal reads
      if "SHOW_TABLES" in q:
        reads += 1
        if reads > 1:
          raise RuntimeError("catalog read failed")
      return await original(q, params)

    catalog.client.execute_query.side_effect = query
    result = await alter_table(
      graph_id=SUBGRAPH,
      table_name="Person",
      action="drop_property",
      property_name="name",
    )
    assert result["success"] is True
    assert result["properties"] == ["identifier", "name"]  # the pre-change read
    wired.invalidate.assert_awaited_once_with(SUBGRAPH)

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_failed_lock_release_does_not_mask_the_result(self, wire):
    wired = wire(Catalog(Person=_node("identifier")))
    wired.lock.release.side_effect = RuntimeError("valkey down")
    result = await drop_table(graph_id=SUBGRAPH, table_name="Person")
    assert result["dropped"] is True
    wired.lock.aclose.assert_awaited_once()

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_failed_lock_release_does_not_mask_a_refusal(self, wire):
    wired = wire(Catalog())
    wired.lock.release.side_effect = RuntimeError("valkey down")
    with pytest.raises(SubgraphSchemaError) as e:
      await drop_table(graph_id=SUBGRAPH, table_name="Person")
    assert e.value.code == "no_such_table"


class TestGraphTierNotUpgraded:
  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_missing_endpoint_says_the_tier_is_behind(self, wire):
    from robosystems.graph_api.client.exceptions import GraphClientError

    wired = wire(Catalog(Person=_node("identifier")))
    wired.catalog.client.alter_schema.side_effect = GraphClientError(
      "Not Found", 404, {"detail": "Not Found"}
    )
    with pytest.raises(SubgraphSchemaError) as e:
      await drop_table(graph_id=SUBGRAPH, table_name="Person")
    assert e.value.code == "graph_tier_outdated"
    wired.invalidate.assert_not_awaited()

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_the_endpoints_own_404_is_not_mistaken_for_it(self, wire):
    from robosystems.graph_api.client.exceptions import GraphClientError

    wired = wire(Catalog(Person=_node("identifier")))
    wired.catalog.client.alter_schema.side_effect = GraphClientError(
      "missing", 404, {"detail": f"Database '{SUBGRAPH}' not found"}
    )
    with pytest.raises(GraphClientError):
      await drop_table(graph_id=SUBGRAPH, table_name="Person")


@pytest.mark.unit
def test_error_as_dict_carries_details_and_retry():
  err = SubgraphSchemaError("graph_busy", "busy", 30, table_name="Person")
  assert err.as_dict() == {
    "error": "graph_busy",
    "message": "busy",
    "table_name": "Person",
    "retry_after_seconds": 30,
  }
  assert subgraph_schema.SubgraphSchemaError("x", "y").as_dict() == {
    "error": "x",
    "message": "y",
  }
