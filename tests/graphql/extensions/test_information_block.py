"""Information Block GraphQL resolver tests.

Exercises ``informationBlock`` / ``informationBlocks`` via
``schema.execute_sync()`` with mocked reads operations. The resolver is
always-on (no extension gate) and uses ``open_library_session``, so the
session patch target is ``robosystems.db.extensions.extensions_session``.
"""

from __future__ import annotations

from contextlib import contextmanager
from unittest.mock import MagicMock, patch

from robosystems.graphql.schema import schema
from robosystems.models.api.extensions.schedules import EntryTemplateRequest
from robosystems.models.api.information_block import (
  ArtifactResponse,
  InformationBlockEnvelope,
  InformationBlockSummary,
  InformationModelResponse,
  ScheduleMechanics,
  StatementMechanics,
)

_TEST_ENTRY_TEMPLATE = EntryTemplateRequest(
  debit_element_id="elem_dr", credit_element_id="elem_cr"
)

GRAPH_ID = "kg01234567890abcdef"
LIBRARY_GRAPH_ID = "library"

GET_PATH = "robosystems.graphql.resolvers.information_block.get_information_block"
LIST_PATH = "robosystems.graphql.resolvers.information_block.list_information_blocks"


def _make_user() -> MagicMock:
  user = MagicMock()
  user.id = "usr_test"
  user.email = "test@example.com"
  return user


def _ctx(
  user: MagicMock | None = None,
  *,
  graph_id: str = GRAPH_ID,
  schema_extensions: tuple[str, ...] = ("roboledger",),
  graph_type: str = "entity",
) -> dict:
  return {
    "request": MagicMock(),
    "user": user or _make_user(),
    "graph_id": graph_id,
    "schema_extensions": schema_extensions,
    "graph_type": graph_type,
  }


@contextmanager
def _patch_session():
  mock_session = MagicMock()
  mock_ctx_mgr = MagicMock()
  mock_ctx_mgr.__enter__ = MagicMock(return_value=mock_session)
  mock_ctx_mgr.__exit__ = MagicMock(return_value=False)
  with patch("robosystems.db.extensions.extensions_session", return_value=mock_ctx_mgr):
    yield mock_session


def _envelope(structure_id: str = "struct_ib_01") -> InformationBlockEnvelope:
  return InformationBlockEnvelope(
    id=structure_id,
    block_type="schedule",
    name="Equipment Depreciation",
    display_name="Schedule",
    category="Close",
    information_model=InformationModelResponse(concept_arrangement="roll_forward"),
    artifact=ArtifactResponse(
      mechanics=ScheduleMechanics(entry_template=_TEST_ENTRY_TEMPLATE)
    ),
  )


_IB_FIELDS = (
  "{ id blockType name displayName category informationModel { conceptArrangement } }"
)


class TestInformationBlockQuery:
  def test_returns_envelope_when_found(self) -> None:
    expected = _envelope("struct_ib_01")
    with (
      _patch_session(),
      patch(GET_PATH, return_value=expected),
    ):
      result = schema.execute_sync(
        f'query {{ informationBlock(id: "struct_ib_01") {_IB_FIELDS} }}',
        context_value=_ctx(),
      )
    assert result.errors is None
    data = result.data["informationBlock"]
    assert data["id"] == "struct_ib_01"
    assert data["blockType"] == "schedule"
    assert data["name"] == "Equipment Depreciation"
    assert data["displayName"] == "Schedule"
    assert data["category"] == "Close"
    assert data["informationModel"]["conceptArrangement"] == "roll_forward"

  def test_returns_null_when_not_found(self) -> None:
    with (
      _patch_session(),
      patch(GET_PATH, return_value=None),
    ):
      result = schema.execute_sync(
        'query { informationBlock(id: "struct_missing") { id } }',
        context_value=_ctx(),
      )
    assert result.errors is None
    assert result.data["informationBlock"] is None

  def test_unauthenticated_returns_error(self) -> None:
    result = schema.execute_sync(
      'query { informationBlock(id: "struct_x") { id } }',
      context_value={
        "request": MagicMock(),
        "user": None,
        "graph_id": GRAPH_ID,
        "schema_extensions": (),
        "graph_type": "entity",
      },
    )
    assert result.errors is not None
    assert any("Authentication required" in str(e.message) for e in result.errors)

  def test_works_with_either_extension(self) -> None:
    """Not gated on roboledger: a graph with only roboinvestor reads it too."""
    expected = _envelope()
    with (
      _patch_session(),
      patch(GET_PATH, return_value=expected),
    ):
      result = schema.execute_sync(
        f'query {{ informationBlock(id: "struct_ib_01") {_IB_FIELDS} }}',
        context_value=_ctx(schema_extensions=("roboinvestor",)),
      )
    assert result.errors is None
    assert result.data["informationBlock"]["id"] == "struct_ib_01"

  def test_a_graph_with_no_extension_is_refused(self) -> None:
    """Its rows would live in an extensions schema the graph does not have."""
    with _patch_session(), patch(GET_PATH) as get:
      result = schema.execute_sync(
        f'query {{ informationBlock(id: "struct_ib_01") {_IB_FIELDS} }}',
        context_value=_ctx(schema_extensions=()),
      )
    assert result.errors is not None
    assert result.errors[0].extensions["code"] == "EXTENSION_NOT_PROVISIONED"
    get.assert_not_called()


class TestInformationBlocksQuery:
  def test_returns_list_for_tenant_graph(self) -> None:
    envelopes = [_envelope("struct_ib_01"), _envelope("struct_ib_02")]
    with (
      _patch_session(),
      patch(LIST_PATH, return_value=envelopes),
    ):
      result = schema.execute_sync(
        f"query {{ informationBlocks {_IB_FIELDS} }}",
        context_value=_ctx(),
      )
    assert result.errors is None
    items = result.data["informationBlocks"]
    assert len(items) == 2
    assert items[0]["id"] == "struct_ib_01"
    assert items[1]["id"] == "struct_ib_02"

  def test_explicit_null_pagination_variables_are_accepted(self) -> None:
    """Regression: generated SDK clients (graphql-codegen) send explicit
    ``null`` for every omitted variable. GraphQL rejects explicit null
    for ``Int!`` args even with a server default, which broke the
    roboledger-app Analytics list ("Argument 'offset' of non-null type
    'Int!' must not be null"). Pagination args must be nullable and
    defaulted server-side."""
    with (
      _patch_session(),
      patch(LIST_PATH, return_value=[]) as mock_list,
    ):
      result = schema.execute_sync(
        "query List($blockType: String, $category: String, $limit: Int, $offset: Int) {"
        " informationBlocks(blockType: $blockType, category: $category,"
        " limit: $limit, offset: $offset) { id } }",
        variable_values={
          "blockType": None,
          "category": None,
          "limit": 200,
          "offset": None,
        },
        context_value=_ctx(),
      )
    assert result.errors is None
    assert result.data["informationBlocks"] == []
    _, kwargs = mock_list.call_args
    assert kwargs["limit"] == 200
    assert kwargs["offset"] == 0

  def test_explicit_null_series_variables_are_accepted(self) -> None:
    """Regression: the series args must follow the same nullable contract
    as pagination — generated SDK clients send explicit ``null`` for every
    omitted variable, and ``series: Boolean! = false`` rejected it
    ("Argument 'series' of non-null type 'Boolean!' must not be null")."""
    with (
      _patch_session(),
      patch(GET_PATH, return_value=None) as mock_get,
    ):
      result = schema.execute_sync(
        "query Get($id: ID!, $series: Boolean, $seriesHistory: Int,"
        " $seriesForecast: Int) {"
        " informationBlock(id: $id, series: $series,"
        " seriesHistory: $seriesHistory, seriesForecast: $seriesForecast)"
        " { id } }",
        variable_values={
          "id": "struct_ib_01",
          "series": None,
          "seriesHistory": None,
          "seriesForecast": None,
        },
        context_value=_ctx(),
      )
    assert result.errors is None
    _, kwargs = mock_get.call_args
    assert kwargs["series"] is False

  def test_returns_empty_list_on_library_sentinel(self) -> None:
    """Schedule has surfaces_in_library=False, so the sentinel returns []."""
    with (
      _patch_session(),
      patch(LIST_PATH, return_value=[]) as mock_list,
    ):
      result = schema.execute_sync(
        'query { informationBlocks(blockType: "schedule") { id } }',
        context_value=_ctx(graph_id=LIBRARY_GRAPH_ID),
      )
    assert result.errors is None
    assert result.data["informationBlocks"] == []
    mock_list.assert_called_once()
    _, kwargs = mock_list.call_args
    assert kwargs.get("library_sentinel") is True

  def test_block_type_filter_passed_through(self) -> None:
    with (
      _patch_session(),
      patch(LIST_PATH, return_value=[]) as mock_list,
    ):
      result = schema.execute_sync(
        'query { informationBlocks(blockType: "schedule") { id } }',
        context_value=_ctx(),
      )
    assert result.errors is None
    _, kwargs = mock_list.call_args
    assert kwargs.get("block_type") == "schedule"
    assert kwargs.get("library_sentinel") is False


def _statement_envelope(
  structure_id: str = "struct_balance_sheet",
  block_type: str = "balance_sheet",
  display_name: str = "Balance Sheet",
) -> InformationBlockEnvelope:
  return InformationBlockEnvelope(
    id=structure_id,
    block_type=block_type,
    name=display_name,
    display_name=display_name,
    category="Reporting",
    information_model=InformationModelResponse(
      concept_arrangement="roll_up", member_arrangement="whole_part"
    ),
    artifact=ArtifactResponse(mechanics=StatementMechanics()),
  )


class TestStatementInformationBlocks:
  """Phase β: statement block types surface on both sentinel and tenant."""

  def test_balance_sheet_envelope_on_tenant_graph(self) -> None:
    expected = _statement_envelope()
    with (
      _patch_session(),
      patch(GET_PATH, return_value=expected),
    ):
      result = schema.execute_sync(
        'query { informationBlock(id: "struct_balance_sheet")'
        " { id blockType category informationModel"
        " { conceptArrangement memberArrangement } artifact { mechanics } } }",
        context_value=_ctx(),
      )
    assert result.errors is None
    data = result.data["informationBlock"]
    assert data["id"] == "struct_balance_sheet"
    assert data["blockType"] == "balance_sheet"
    assert data["category"] == "Reporting"
    assert data["informationModel"]["conceptArrangement"] == "roll_up"
    assert data["informationModel"]["memberArrangement"] == "whole_part"
    assert data["artifact"]["mechanics"]["kind"] == "statement_renderer"

  def test_balance_sheet_filter_surfaces_on_library_sentinel(self) -> None:
    """Statement block types have ``surfaces_in_library=True``; the
    sentinel returns their envelopes (with empty facts) when queried."""
    expected = _statement_envelope()
    with (
      _patch_session(),
      patch(LIST_PATH, return_value=[expected]) as mock_list,
    ):
      result = schema.execute_sync(
        'query { informationBlocks(blockType: "balance_sheet")'
        " { id blockType displayName } }",
        context_value=_ctx(graph_id=LIBRARY_GRAPH_ID),
      )
    assert result.errors is None
    items = result.data["informationBlocks"]
    assert len(items) == 1
    assert items[0]["blockType"] == "balance_sheet"
    # Resolver forwards library_sentinel=True on the sentinel endpoint.
    _, kwargs = mock_list.call_args
    assert kwargs.get("block_type") == "balance_sheet"
    assert kwargs.get("library_sentinel") is True

  def test_cash_flow_returns_empty_when_not_seeded(self) -> None:
    """`cash_flow_statement` is registered but its library Structure
    isn't seeded yet — the query returns []."""
    with (
      _patch_session(),
      patch(LIST_PATH, return_value=[]),
    ):
      result = schema.execute_sync(
        'query { informationBlocks(blockType: "cash_flow_statement") { id } }',
        context_value=_ctx(),
      )
    assert result.errors is None
    assert result.data["informationBlocks"] == []


# ── informationBlockSummaries ──────────────────────────────────────────────

SUMMARIES_PATH = (
  "robosystems.graphql.resolvers.information_block.list_information_block_summaries"
)


def _summary(structure_id: str = "struct_ib_01") -> InformationBlockSummary:
  return InformationBlockSummary(
    id=structure_id,
    block_type="schedule",
    name="Equipment Depreciation",
    display_name="Schedule",
    category="Close",
    taxonomy_id="tax_1",
    taxonomy_name="rs-gaap",
    entity_id="ent_parent",
    fact_count=12,
    connection_count=3,
  )


class TestInformationBlockSummariesQuery:
  def test_returns_identities_and_counts(self) -> None:
    """The list a picker fills from: identity fields and counts, no atoms."""
    with (
      _patch_session(),
      patch(SUMMARIES_PATH, return_value=[_summary("a"), _summary("b")]) as read,
    ):
      result = schema.execute_sync(
        "query { informationBlockSummaries(limit: 200) { id blockType name"
        " displayName category taxonomyId taxonomyName entityId factCount"
        " connectionCount } }",
        context_value=_ctx(),
      )
    assert result.errors is None
    items = result.data["informationBlockSummaries"]
    assert [i["id"] for i in items] == ["a", "b"]
    assert items[0]["displayName"] == "Schedule"
    assert items[0]["entityId"] == "ent_parent"
    assert (items[0]["factCount"], items[0]["connectionCount"]) == (12, 3)
    read.assert_called_once()
    assert read.call_args.kwargs["limit"] == 200
    assert read.call_args.kwargs["library_sentinel"] is False

  def test_filters_and_entity_pass_through(self) -> None:
    with (
      _patch_session(),
      patch(SUMMARIES_PATH, return_value=[]) as read,
    ):
      result = schema.execute_sync(
        'query { informationBlockSummaries(blockType: "forecast",'
        ' category: "Planning", entityId: "ent_sub") { id } }',
        context_value=_ctx(),
      )
    assert result.errors is None
    assert result.data["informationBlockSummaries"] == []
    kwargs = read.call_args.kwargs
    assert (kwargs["block_type"], kwargs["category"], kwargs["entity_id"]) == (
      "forecast",
      "Planning",
      "ent_sub",
    )
