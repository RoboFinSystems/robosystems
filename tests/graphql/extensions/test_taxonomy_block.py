"""Taxonomy Block GraphQL resolver tests.

Exercises ``taxonomyBlock`` / ``taxonomyBlocks`` via
``schema.execute_sync()`` with mocked reads operations. The resolver is
always-on (no extension gate) and uses ``open_library_session``, so the
session patch target is ``robosystems.db.extensions.extensions_session``.
"""

from __future__ import annotations

from contextlib import contextmanager
from unittest.mock import MagicMock, patch

from robosystems.graphql.schema import schema
from robosystems.models.api.taxonomy_block import (
  TaxonomyBlockElement,
  TaxonomyBlockEnvelope,
  TaxonomyBlockSummary,
)

GRAPH_ID = "kg01234567890abcdef"
LIBRARY_GRAPH_ID = "library"

GET_PATH = "robosystems.graphql.resolvers.taxonomy_block.get_taxonomy_block"
LIST_PATH = "robosystems.graphql.resolvers.taxonomy_block.list_taxonomy_blocks"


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


def _envelope(
  taxonomy_id: str = "tx_coa_01",
  taxonomy_type: str = "chart_of_accounts",
) -> TaxonomyBlockEnvelope:
  return TaxonomyBlockEnvelope(
    id=taxonomy_id,
    name="Acme CoA 2026",
    taxonomy_type=taxonomy_type,
    display_name="Chart of Accounts",
    category="Chart",
    elements=[
      TaxonomyBlockElement(
        id="elem_1",
        qname="acme:Cash",
        name="Cash",
        trait="asset",
        balance_type="debit",
        period_type="instant",
        origin="tenant",
      ),
    ],
    element_count=1,
  )


def _summary(taxonomy_id: str) -> TaxonomyBlockSummary:
  return TaxonomyBlockSummary(
    id=taxonomy_id,
    name="Acme CoA 2026",
    taxonomy_type="chart_of_accounts",
    display_name="Chart of Accounts",
    category="Chart",
    element_count=412,
    structure_count=3,
    association_count=411,
    rule_count=9,
  )


_SUMMARY_FIELDS = (
  "{ id name taxonomyType displayName category isLocked "
  "elementCount structureCount associationCount ruleCount }"
)

_TB_FIELDS = (
  "{ id name taxonomyType displayName category elementCount "
  "elements { id qname name trait balanceType origin } }"
)


class TestTaxonomyBlockQuery:
  def test_returns_envelope_when_found(self) -> None:
    expected = _envelope("tx_coa_01")
    with (
      _patch_session(),
      patch(GET_PATH, return_value=expected),
    ):
      result = schema.execute_sync(
        f'query {{ taxonomyBlock(id: "tx_coa_01") {_TB_FIELDS} }}',
        context_value=_ctx(),
      )
    assert result.errors is None
    data = result.data["taxonomyBlock"]
    assert data["id"] == "tx_coa_01"
    assert data["taxonomyType"] == "chart_of_accounts"
    assert data["displayName"] == "Chart of Accounts"
    assert data["elementCount"] == 1
    assert data["elements"][0]["qname"] == "acme:Cash"
    assert data["elements"][0]["origin"] == "tenant"

  def test_returns_null_when_not_found(self) -> None:
    with (
      _patch_session(),
      patch(GET_PATH, return_value=None),
    ):
      result = schema.execute_sync(
        'query { taxonomyBlock(id: "tx_missing") { id } }',
        context_value=_ctx(),
      )
    assert result.errors is None
    assert result.data["taxonomyBlock"] is None

  def test_unauthenticated_returns_error(self) -> None:
    result = schema.execute_sync(
      'query { taxonomyBlock(id: "tx_x") { id } }',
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
        f'query {{ taxonomyBlock(id: "tx_coa_01") {_TB_FIELDS} }}',
        context_value=_ctx(schema_extensions=("roboinvestor",)),
      )
    assert result.errors is None
    assert result.data["taxonomyBlock"]["id"] == "tx_coa_01"

  def test_a_graph_with_no_extension_is_refused(self) -> None:
    """Its rows would live in an extensions schema the graph does not have."""
    with _patch_session(), patch(GET_PATH) as get:
      result = schema.execute_sync(
        f'query {{ taxonomyBlock(id: "tx_coa_01") {_TB_FIELDS} }}',
        context_value=_ctx(schema_extensions=()),
      )
    assert result.errors is not None
    assert result.errors[0].extensions["code"] == "EXTENSION_NOT_PROVISIONED"
    get.assert_not_called()


class TestTaxonomyBlockPage:
  def _read(self, query: str):
    with (
      _patch_session() as session,
      patch(GET_PATH, return_value=_envelope("tx_coa_01")) as get,
    ):
      result = schema.execute_sync(query, context_value=_ctx())
    return result, get, session

  def test_only_the_selected_sections_are_read(self) -> None:
    result, get, session = self._read(
      'query { taxonomyBlock(id: "tx_coa_01") { id elementCount elements { id } } }'
    )
    assert result.errors is None
    get.assert_called_once_with(
      session,
      "tx_coa_01",
      sections=frozenset({"elements"}),
      limit=1000,
      offset=0,
      counts=frozenset({"element_count"}),
    )

  def test_a_header_only_read_selects_no_section(self) -> None:
    result, get, session = self._read(
      'query { taxonomyBlock(id: "tx_coa_01") { id name associationCount } }'
    )
    assert result.errors is None
    get.assert_called_once_with(
      session,
      "tx_coa_01",
      sections=frozenset(),
      limit=1000,
      offset=0,
      counts=frozenset({"association_count"}),
    )

  def test_a_count_is_counted_only_when_selected(self) -> None:
    result, get, _ = self._read(
      'query { taxonomyBlock(id: "tx_coa_01") { id name elements { id } } }'
    )
    assert result.errors is None
    assert get.call_args.kwargs["counts"] == frozenset()

    result, get, _ = self._read(
      'query { taxonomyBlock(id: "tx_coa_01") '
      "{ elementCount structureCount associationCount ruleCount } }"
    )
    assert result.errors is None
    assert get.call_args.kwargs["counts"] == frozenset(
      {"element_count", "structure_count", "association_count", "rule_count"}
    )

  def test_a_count_asked_under_an_alias_is_counted(self) -> None:
    result, get, _ = self._read(
      'query { taxonomyBlock(id: "tx_coa_01") { n: structureCount rows: rules { id } } }'
    )
    assert result.errors is None
    assert get.call_args.kwargs["counts"] == frozenset({"structure_count"})
    assert get.call_args.kwargs["sections"] == frozenset({"rules"})

  def test_an_inline_fragment_that_names_no_type_is_read(self) -> None:
    """`... { }` and `... @include(if:) { }` are valid and name no type."""
    result, get, _ = self._read(
      'query { taxonomyBlock(id: "tx_coa_01") { id ... { elementCount rules { id } } } }'
    )
    assert result.errors is None
    assert get.call_args.kwargs["sections"] == frozenset({"rules"})
    assert get.call_args.kwargs["counts"] == frozenset({"element_count"})

    for wanted in (True, False):
      with (
        _patch_session(),
        patch(GET_PATH, return_value=_envelope("tx_coa_01")) as get,
      ):
        result = schema.execute_sync(
          'query Q($v: Boolean!) { taxonomyBlock(id: "tx_coa_01") '
          "{ id ... @include(if: $v) { elements { id } } } }",
          variable_values={"v": wanted},
          context_value=_ctx(),
        )
      assert result.errors is None
      expected = frozenset({"elements"}) if wanted else frozenset()
      assert get.call_args.kwargs["sections"] == expected

  def test_sections_selected_through_fragments_are_read(self) -> None:
    result, get, _ = self._read(
      """
      query {
        taxonomyBlock(id: "tx_coa_01") {
          id
          ...Arcs
          ... on TaxonomyBlock { rules { id } }
        }
      }
      fragment Arcs on TaxonomyBlock { associations { id } structures { id } }
      """
    )
    assert result.errors is None
    assert get.call_args.kwargs["sections"] == frozenset(
      {"associations", "structures", "rules"}
    )

  def test_limit_and_offset_cut_the_page(self) -> None:
    result, get, session = self._read(
      'query { taxonomyBlock(id: "tx_coa_01", limit: 50, offset: 150) '
      "{ associations { id } } }"
    )
    assert result.errors is None
    get.assert_called_once_with(
      session,
      "tx_coa_01",
      sections=frozenset({"associations"}),
      limit=50,
      offset=150,
      counts=frozenset(),
    )

  def test_a_page_out_of_range_is_refused_before_the_read(self) -> None:
    for arguments in ("limit: 1001", "limit: 0", "offset: -1"):
      result, get, _ = self._read(
        f'query {{ taxonomyBlock(id: "tx_coa_01", {arguments}) {{ id }} }}'
      )
      assert result.errors is not None
      assert result.errors[0].extensions["code"] == "INVALID_PAGINATION"
      get.assert_not_called()


class TestTaxonomyBlocksQuery:
  def test_returns_summaries_for_tenant_graph(self) -> None:
    summaries = [_summary("tx_a"), _summary("tx_b")]
    with (
      _patch_session(),
      patch(LIST_PATH, return_value=summaries) as mock_list,
    ):
      result = schema.execute_sync(
        f"query {{ taxonomyBlocks {_SUMMARY_FIELDS} }}",
        context_value=_ctx(),
      )
    assert result.errors is None
    rows = result.data["taxonomyBlocks"]
    assert [row["id"] for row in rows] == ["tx_a", "tx_b"]
    assert rows[0]["elementCount"] == 412
    assert rows[0]["ruleCount"] == 9
    mock_list.assert_called_once()
    _, kwargs = mock_list.call_args
    assert kwargs["library_sentinel"] is False
    assert kwargs["counts"] == frozenset(
      {"element_count", "structure_count", "association_count", "rule_count"}
    )

  def test_a_list_that_selects_no_count_counts_nothing(self) -> None:
    with (
      _patch_session(),
      patch(LIST_PATH, return_value=[_summary("tx_a")]) as mock_list,
    ):
      result = schema.execute_sync(
        "query { taxonomyBlocks { id name taxonomyType } }", context_value=_ctx()
      )
    assert result.errors is None
    assert mock_list.call_args.kwargs["counts"] == frozenset()

  def test_the_list_has_no_rows_to_select(self) -> None:
    """A block's rows are read from `taxonomyBlock`, one block at a time."""
    with (
      _patch_session(),
      patch(LIST_PATH, return_value=[]) as mock_list,
    ):
      result = schema.execute_sync(
        "query { taxonomyBlocks { id elements { id } } }",
        context_value=_ctx(),
      )
    assert result.errors is not None
    assert "elements" in result.errors[0].message
    mock_list.assert_not_called()

  def test_library_sentinel_flag_set_for_library_graph(self) -> None:
    with (
      _patch_session(),
      patch(LIST_PATH, return_value=[]) as mock_list,
    ):
      result = schema.execute_sync(
        f"query {{ taxonomyBlocks {_SUMMARY_FIELDS} }}",
        context_value=_ctx(graph_id=LIBRARY_GRAPH_ID),
      )
    assert result.errors is None
    _, kwargs = mock_list.call_args
    assert kwargs["library_sentinel"] is True

  def test_taxonomy_type_filter_passed_through(self) -> None:
    with (
      _patch_session(),
      patch(LIST_PATH, return_value=[]) as mock_list,
    ):
      schema.execute_sync(
        'query { taxonomyBlocks(taxonomyType: "chart_of_accounts") { id } }',
        context_value=_ctx(),
      )
    _, kwargs = mock_list.call_args
    assert kwargs["taxonomy_type"] == "chart_of_accounts"

  def test_pagination_bounds_rejected(self) -> None:
    with _patch_session():
      result = schema.execute_sync(
        "query { taxonomyBlocks(limit: 10000) { id } }",
        context_value=_ctx(),
      )
    assert result.errors is not None
