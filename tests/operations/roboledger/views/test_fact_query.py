"""Tests for query_fact_grid — the shared ops-layer Cypher query used by
both the REST `build-fact-grid` operation and the MCP tool.

Covers LadybugDB-specific behaviors:

- Inline node anchoring for single-element / single-ticker filters (fast
  path, avoids full Fact scans).
- Parameterized fallback for multi-value / non-ticker filters.
- With an entity filter, element / period / report predicates applied after
  the MATCH, so the planner cannot join them by a backward edge scan.
- `DISTINCT` and `ORDER BY` intentionally omitted (both broken together
  in LadybugDB) — dedup + sort happen in Python.
- `has_dimensions = false` stays in WHERE (inline boolean filters
  silently return zero results in LadybugDB).
"""

import json
from unittest.mock import AsyncMock, patch

import pytest

from robosystems.operations.roboledger.views.fact_query import (
  ENGINE_ROW_CAP,
  FactGridTooBroadError,
  _deduplicate_fact_rows,
  _is_ticker,
  _safe_str,
  _with_renamed_filers,
  elements_not_found,
  fiscal_year_note,
  period_scope_hint,
  query_fact_grid,
  shared_only_selectors,
)

MOCK_GRAPH_ID = "kg_test123"
PATCH_REPO = (
  "robosystems.operations.roboledger.views.fact_query.get_universal_repository"
)
PATCH_TENANT = "robosystems.operations.roboledger.views.fact_query.is_ledger_graph"
PATCH_OUTSIDE = "robosystems.operations.roboledger.views.fact_query._outside_entity_ids"


@pytest.fixture(autouse=True)
def no_ledger_schema():
  """The query shape tests use a made-up graph the platform DB doesn't know."""
  with patch(
    "robosystems.operations.roboledger.views.fact_query._has_ledger_schema",
    return_value=False,
  ):
    yield


@pytest.fixture(autouse=True)
def no_group():
  """No entity is named for a group unless a test says."""
  with patch(
    "robosystems.operations.roboledger.views.fact_query._group_labels",
    return_value={},
  ):
    yield


@pytest.fixture
def mock_repository():
  repo = AsyncMock()
  repo.execute_query = AsyncMock(return_value=[])
  return repo


# ---------------------------------------------------------------------------
# Inline sanitization helpers
# ---------------------------------------------------------------------------


class TestSafeStr:
  @pytest.mark.unit
  def test_accepts_qname(self):
    assert _safe_str("us-gaap:Assets") == "us-gaap:Assets"

  @pytest.mark.unit
  def test_accepts_a_bare_name(self):
    assert _safe_str("total_assets") == "total_assets"

  @pytest.mark.unit
  def test_rejects_injection_attempts(self):
    assert _safe_str("foo'; DROP TABLE facts --") is None
    assert _safe_str("foo bar") is None  # space
    assert _safe_str("foo}bar") is None  # brace


class TestIsTicker:
  @pytest.mark.unit
  def test_accepts_standard_ticker(self):
    assert _is_ticker("NVDA") is True

  @pytest.mark.unit
  def test_accepts_dotted_ticker(self):
    assert _is_ticker("BRK.B") is True
    assert _is_ticker("BF-B") is True

  @pytest.mark.unit
  def test_rejects_cik(self):
    assert _is_ticker("0000320193") is False  # all digits — CIK

  @pytest.mark.unit
  def test_rejects_company_name(self):
    assert _is_ticker("Apple Inc.") is False  # contains space


# ---------------------------------------------------------------------------
# query_fact_grid — Cypher construction
# ---------------------------------------------------------------------------


class TestQueryFactGrid:
  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_routes_to_read_endpoint(self, mock_repository):
    """Read-only analytical query: must acquire the repository with
    operation_type="read" so shared repos (SEC) route to the replica ALB.
    The default, "write", is refused there."""
    with patch(PATCH_REPO, return_value=mock_repository) as mock_get_repo:
      await query_fact_grid(MOCK_GRAPH_ID, elements=["us-gaap:Assets"])
    assert mock_get_repo.call_args.kwargs.get("operation_type") == "read"

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_single_element_uses_inline_anchor(self, mock_repository):
    """Single qname → inline `(el:Element {qname: 'x'})` for fast lookup."""
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(MOCK_GRAPH_ID, elements=["us-gaap:Assets"])

    query = mock_repository.execute_query.call_args[0][0]
    params = mock_repository.execute_query.call_args[0][1]
    assert "(el:Element {qname: 'us-gaap:Assets'})" in query
    # No parameterized fallback when inline anchoring succeeded.
    assert "elements" not in params
    assert "el.qname IN $elements" not in query

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_multiple_elements_use_parameterized_where(self, mock_repository):
    """Multi-element → fall back to `el.qname IN $elements`."""
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(
        MOCK_GRAPH_ID, elements=["us-gaap:Assets", "us-gaap:Liabilities"]
      )

    query = mock_repository.execute_query.call_args[0][0]
    params = mock_repository.execute_query.call_args[0][1]
    assert "el.qname IN $elements" in query
    assert params["elements"] == ["us-gaap:Assets", "us-gaap:Liabilities"]

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_a_concept_on_a_ledger_is_refused_not_dropped(self, mock_repository):
    """Dropped, it would leave a query with no element filter at all."""
    with patch(PATCH_REPO, return_value=mock_repository):
      with pytest.raises(ValueError, match="canonical_concepts is only available"):
        await query_fact_grid(MOCK_GRAPH_ID, canonical_concepts=["revenue"])
    mock_repository.execute_query.assert_not_called()

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_period_type_annual(self, mock_repository):
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(
        MOCK_GRAPH_ID, elements=["us-gaap:NetIncomeLoss"], period_type="annual"
      )
    query = mock_repository.execute_query.call_args[0][0]
    assert "p.duration_type = 'annual'" in query

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_period_type_instant(self, mock_repository):
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(
        MOCK_GRAPH_ID, elements=["us-gaap:Assets"], period_type="instant"
      )
    query = mock_repository.execute_query.call_args[0][0]
    assert "p.period_type = 'instant'" in query

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_ticker_entity_uses_inline_anchor(self, mock_repository):
    """Single ticker on a shared repository → inline `(ent:Entity {ticker: 'NVDA'})`."""
    with (
      patch(PATCH_REPO, return_value=mock_repository),
      patch(PATCH_TENANT, return_value=False),
    ):
      await query_fact_grid(MOCK_GRAPH_ID, elements=["us-gaap:Assets"], entity="NVDA")

    query = mock_repository.execute_query.call_args[0][0]
    params = mock_repository.execute_query.call_args[0][1]
    assert "(ent:Entity {ticker: 'NVDA'})" in query
    # No parameterized fallback when inline succeeded.
    assert "entities" not in params

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_cik_entity_uses_parameterized_where(self, mock_repository):
    """CIKs (digit-only) → parameterized WHERE, not inline."""
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(
        MOCK_GRAPH_ID, elements=["us-gaap:Assets"], entity="0000320193"
      )
    query = mock_repository.execute_query.call_args[0][0]
    params = mock_repository.execute_query.call_args[0][1]
    assert "ent.ticker IN $entities" in query
    assert params["entities"] == ["0000320193"]

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_multi_entity_uses_parameterized_where(self, mock_repository):
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(
        MOCK_GRAPH_ID, elements=["us-gaap:Assets"], entities=["NVDA", "AAPL"]
      )
    query = mock_repository.execute_query.call_args[0][0]
    params = mock_repository.execute_query.call_args[0][1]
    assert "ent.ticker IN $entities" in query
    assert params["entities"] == ["NVDA", "AAPL"]

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_report_filters(self, mock_repository):
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(
        MOCK_GRAPH_ID,
        elements=["us-gaap:Assets"],
        form="10-K",
        fiscal_year=2024,
        fiscal_period="FY",
      )
    query = mock_repository.execute_query.call_args[0][0]
    params = mock_repository.execute_query.call_args[0][1]
    assert "REPORT_HAS_FACT" in query
    assert params["form"] == "10-K"
    assert params["fiscal_year"] == 2024
    assert params["fiscal_period"] == "FY"

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_has_dimensions_always_false(self, mock_repository):
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(MOCK_GRAPH_ID, elements=["us-gaap:Assets"])
    query = mock_repository.execute_query.call_args[0][0]
    assert "f.has_dimensions = false" in query

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_query_omits_distinct_and_order_by(self, mock_repository):
    """LadybugDB quirk: DISTINCT + ORDER BY returns empty. Dedup happens in Python."""
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(MOCK_GRAPH_ID, elements=["us-gaap:Assets"])
    query = mock_repository.execute_query.call_args[0][0]
    assert "DISTINCT" not in query
    assert "ORDER BY" not in query

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_entity_columns_included_when_filtered(self, mock_repository):
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(MOCK_GRAPH_ID, elements=["us-gaap:Assets"], entity="NVDA")
    query = mock_repository.execute_query.call_args[0][0]
    assert "entity_ticker" in query
    assert "entity_name" in query

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_entity_columns_included_without_filter(self, mock_repository):
    """Entity identity is always returned — without it facts from different
    filers are indistinguishable."""
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(MOCK_GRAPH_ID, elements=["us-gaap:Assets"])
    query = mock_repository.execute_query.call_args[0][0]
    assert "entity_ticker" in query
    assert "entity_name" in query

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_leads_with_element_anchor_without_entity_filter(self, mock_repository):
    """Never lead with (f:Fact) — that full-scans the fact table."""
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(MOCK_GRAPH_ID, elements=["us-gaap:Assets"])
    query = mock_repository.execute_query.call_args[0][0]
    assert query.startswith("MATCH (el:Element {qname: 'us-gaap:Assets'})")
    assert "MATCH (f:Fact)" not in query

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_leads_with_entity_anchor_when_filtered(self, mock_repository):
    with (
      patch(PATCH_REPO, return_value=mock_repository),
      patch(PATCH_TENANT, return_value=False),
    ):
      await query_fact_grid(MOCK_GRAPH_ID, elements=["us-gaap:Assets"], entity="NVDA")
    query = mock_repository.execute_query.call_args[0][0]
    assert query.startswith("MATCH (ent:Entity {ticker: 'NVDA'})")

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_entity_filter_defers_dimension_predicates(self, mock_repository):
    """With an entity filter, a filtered Element / Period / Report inside the
    MATCH lets the planner scan that node's edges backwards across every
    filer (25s timeouts on SEC). They are applied after the MATCH instead."""
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(
        MOCK_GRAPH_ID,
        elements=["us-gaap:Revenues"],
        entity="NVDA",
        form="10-K",
        fiscal_year=2026,
        period_type="annual",
      )
    query = mock_repository.execute_query.call_args[0][0]
    params = mock_repository.execute_query.call_args[0][1]
    match, late = query.split("\nWITH ")

    assert "-[:FACT_HAS_ELEMENT]->(el:Element)," in match
    assert "f.has_dimensions = false" in match
    for predicate in ("el.", "p.duration_type", "r.form", "r.fiscal_year_focus"):
      assert predicate not in match.split("\nWHERE ")[1]

    assert late.startswith("el, p, f, u, ent, r\nWHERE ")
    assert "el.qname IN $elements" in late
    assert "p.duration_type = 'annual'" in late
    assert "r.form = $form" in late
    assert "r.fiscal_year_focus = $fiscal_year" in late
    assert params["elements"] == ["us-gaap:Revenues"]

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_entity_predicate_stays_in_the_match(self, mock_repository):
    """The entity is what the MATCH must be narrowed by."""
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(
        MOCK_GRAPH_ID,
        elements=["us-gaap:Revenues", "us-gaap:NetIncomeLoss"],
        entities=["NVDA", "AAPL"],
        period_type="instant",
      )
    query = mock_repository.execute_query.call_args[0][0]
    match, late = query.split("\nWITH ")
    assert "ent.ticker IN $entities" in match
    assert late.startswith("el, p, f, u, ent\nWHERE ")
    assert "el.qname IN $elements" in late
    assert "p.period_type = 'instant'" in late

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_schedule_filter_stays_in_the_match(self, mock_repository):
    """It is a predicate on the fact, so it narrows alongside the entity."""
    with (
      patch(PATCH_REPO, return_value=mock_repository),
      patch(
        "robosystems.operations.roboledger.views.fact_query._has_ledger_schema",
        return_value=True,
      ),
    ):
      await query_fact_grid(MOCK_GRAPH_ID, elements=["us-gaap:Assets"], entity="DRIFT")
    query = mock_repository.execute_query.call_args[0][0]
    match, late = query.split("\nWITH ")
    assert "sfs.factset_type = 'schedule'" in match
    assert "sfs.factset_type" not in late

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_a_tenant_entity_matches_by_name_or_id(self, mock_repository):
    """A one-word company name reads as a ticker; a tenant's entity often
    has none, so the name and the id are tried as well."""
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(
        MOCK_GRAPH_ID, elements=["rs-gaap:Assets"], entity="Corvane"
      )
    query = mock_repository.execute_query.call_args[0][0]
    params = mock_repository.execute_query.call_args[0][1]
    assert "{ticker:" not in query
    assert "ent.name IN $entities" in query
    assert "ent.identifier IN $entities" in query
    assert params["entities"] == ["Corvane", "CORVANE"]

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_a_ledger_unscoped_read_leaves_out_received_companies(
    self, mock_repository
  ):
    """A company whose report the ledger received reports the same concepts;
    unscoped, the grid answers for the ledger's own entities."""
    with (
      patch(PATCH_REPO, return_value=mock_repository),
      patch(
        "robosystems.operations.roboledger.views.fact_query._has_ledger_schema",
        return_value=True,
      ),
      patch(PATCH_OUTSIDE, return_value=["ent_issuer"]),
    ):
      await query_fact_grid(MOCK_GRAPH_ID, elements=["rs-gaap:Assets"])
    query = mock_repository.execute_query.call_args[0][0]
    params = mock_repository.execute_query.call_args[0][1]
    assert "NOT ent.identifier IN $outside_entities" in query
    assert params["outside_entities"] == ["ent_issuer"]

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_the_groups_consolidated_totals_are_named_for_the_group(
    self, mock_repository
  ):
    """The consolidation entity's facts are the group's consolidated totals,
    so its column is the group's, never "Consolidation Adjustments"."""

    def _row(entity_id: str, name: str, value: float) -> dict:
      return {
        "element_id": "rs-gaap:Revenues",
        "element_name": "Revenues",
        "period_start": "2026-10-01",
        "period_end": "2026-10-31",
        "duration_type": "monthly",
        "value": value,
        "raw_value": str(value),
        "decimals": "2",
        "unit": "USD",
        "entity_ticker": None,
        "entity_name": name,
        "entity_identifier": entity_id,
        "fact_id": None,
      }

    mock_repository.execute_query = AsyncMock(
      return_value=[
        _row("ent_parent", "Harbor Holdings", 135.0),
        _row("ent_cons", "Consolidation Adjustments", 175.0),
      ]
    )
    with (
      patch(PATCH_REPO, return_value=mock_repository),
      patch(
        "robosystems.operations.roboledger.views.fact_query._has_ledger_schema",
        return_value=True,
      ),
      patch(PATCH_OUTSIDE, return_value=[]),
      patch(
        "robosystems.operations.roboledger.views.fact_query._group_labels",
        return_value={"ent_cons": "Harbor Holdings (consolidated)"},
      ),
    ):
      facts, _ = await query_fact_grid(MOCK_GRAPH_ID, elements=["rs-gaap:Revenues"])

    query = mock_repository.execute_query.call_args[0][0]
    assert "ent.identifier as entity_identifier" in query
    assert sorted((f["entity_name"], f["value"]) for f in facts) == [
      ("Harbor Holdings", 135.0),
      ("Harbor Holdings (consolidated)", 175.0),
    ]
    assert all("entity_identifier" not in f for f in facts)

  @pytest.mark.asyncio
  @pytest.mark.unit
  @pytest.mark.parametrize(
    ("asked", "consolidated"),
    [
      ("Harbor Holdings (consolidated)", True),
      ("Harbor Holdings", False),
      ("DCONS", False),
    ],
  )
  async def test_the_consolidated_totals_answer_to_their_own_name(
    self, mock_repository, asked, consolidated
  ):
    """The consolidated totals answer to the name the grid gives them, as
    well as the consolidation entity's own (matched in the graph). The
    group's own name is the parent's books alone, as its ticker is: a summary
    over both would count the group twice."""
    with (
      patch(PATCH_REPO, return_value=mock_repository),
      patch(
        "robosystems.operations.roboledger.views.fact_query._has_ledger_schema",
        return_value=True,
      ),
      patch(PATCH_OUTSIDE, return_value=[]),
      patch(
        "robosystems.operations.roboledger.views.fact_query._group_labels",
        return_value={"ent_cons": "Harbor Holdings (consolidated)"},
      ),
    ):
      await query_fact_grid(MOCK_GRAPH_ID, elements=["rs-gaap:Revenues"], entity=asked)

    params = mock_repository.execute_query.call_args[0][1]
    assert asked in params["entities"]
    assert ("ent_cons" in params["entities"]) is consolidated

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_a_named_received_company_is_returned(self, mock_repository):
    with (
      patch(PATCH_REPO, return_value=mock_repository),
      patch(
        "robosystems.operations.roboledger.views.fact_query._has_ledger_schema",
        return_value=True,
      ),
      patch(PATCH_OUTSIDE, return_value=["ent_issuer"]) as outside,
    ):
      await query_fact_grid(
        MOCK_GRAPH_ID, elements=["rs-gaap:Assets"], entity="ent_issuer"
      )
    query = mock_repository.execute_query.call_args[0][0]
    assert "outside_entities" not in query
    outside.assert_not_called()

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_a_graph_without_books_returns_every_company(self, mock_repository):
    """A fund's graph holds no books of its own: the companies whose reports
    it received are what an unscoped read is for."""
    with (
      patch(PATCH_REPO, return_value=mock_repository),
      patch(PATCH_OUTSIDE, return_value=["ent_issuer"]) as outside,
    ):
      await query_fact_grid(MOCK_GRAPH_ID, elements=["rs-gaap:Assets"])
    query = mock_repository.execute_query.call_args[0][0]
    assert "outside_entities" not in query
    outside.assert_not_called()

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_without_entity_filter_nothing_is_deferred(self, mock_repository):
    """The element is the only anchor there is, so it stays in the MATCH."""
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(
        MOCK_GRAPH_ID,
        elements=["us-gaap:Revenues", "us-gaap:NetIncomeLoss"],
        period_type="annual",
        form="10-K",
      )
    query = mock_repository.execute_query.call_args[0][0]
    assert "WITH" not in query
    assert "el.qname IN $elements" in query
    assert "p.duration_type = 'annual'" in query
    assert "r.form = $form" in query

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_empty_results_returns_empty_list(self, mock_repository):
    mock_repository.execute_query.return_value = []
    with patch(PATCH_REPO, return_value=mock_repository):
      result, truncated = await query_fact_grid(
        MOCK_GRAPH_ID, elements=["us-gaap:Assets"]
      )

    assert result == []
    assert truncated is False

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_periods_filter(self, mock_repository):
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(
        MOCK_GRAPH_ID,
        elements=["us-gaap:Assets"],
        periods=["2024-12-31", "2025-01-26"],
      )
    query = mock_repository.execute_query.call_args[0][0]
    params = mock_repository.execute_query.call_args[0][1]
    assert "p.end_date IN $periods" in query
    assert params["periods"] == ["2024-12-31", "2025-01-26"]

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_dedup_applied_to_results(self, mock_repository):
    """Duplicate rows (same element+period) collapse; first row wins."""
    mock_repository.execute_query.return_value = [
      {
        "element_id": "us-gaap:Assets",
        "element_name": "Assets",
        "period_end": "2025-12-31",
        "value": 100.0,
        "unit": "USD",
      },
      {
        "element_id": "us-gaap:Assets",
        "element_name": "Assets",
        "period_end": "2025-12-31",
        "value": 999.0,  # duplicate — should be discarded
        "unit": "USD",
      },
      {
        "element_id": "us-gaap:Assets",
        "element_name": "Assets",
        "period_end": "2024-12-31",
        "value": 90.0,
        "unit": "USD",
      },
    ]
    with patch(PATCH_REPO, return_value=mock_repository):
      result, truncated = await query_fact_grid(
        MOCK_GRAPH_ID, elements=["us-gaap:Assets"]
      )
    assert len(result) == 2
    # Sorted DESC by period_end
    assert result[0]["period_end"] == "2025-12-31"
    assert result[0]["value"] == 100.0
    assert result[1]["period_end"] == "2024-12-31"
    assert truncated is False

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_limit_truncates_after_sort(self, mock_repository):
    """Truncation keeps the most recent periods, not an arbitrary slice."""
    mock_repository.execute_query.return_value = [
      {
        "element_id": "us-gaap:Assets",
        "element_name": "Assets",
        "period_end": end,
        "value": 1.0,
        "unit": "USD",
        "entity_ticker": "NVDA",
      }
      for end in ["2023-12-31", "2025-12-31", "2024-12-31"]
    ]
    with patch(PATCH_REPO, return_value=mock_repository):
      result, truncated = await query_fact_grid(
        MOCK_GRAPH_ID, elements=["us-gaap:Assets"], limit=2
      )

    assert truncated is True
    assert [r["period_end"] for r in result] == ["2025-12-31", "2024-12-31"]

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_a_result_at_the_engine_row_cap_is_refused(self, mock_repository):
    """The engine stops buffering at its cap, so a result that long is an
    arbitrary slice of the matches, cut before dedup and sort."""
    mock_repository.execute_query.return_value = [
      {
        "element_id": "us-gaap:Assets",
        "period_end": "2025-12-31",
        "value": 1.0,
        "unit": "USD",
        "entity_ticker": f"T{i}",
      }
      for i in range(ENGINE_ROW_CAP)
    ]
    with patch(PATCH_REPO, return_value=mock_repository):
      with pytest.raises(FactGridTooBroadError):
        await query_fact_grid(MOCK_GRAPH_ID, elements=["us-gaap:Assets"], limit=5000)

  @pytest.mark.unit
  def test_engine_row_cap_matches_the_graph_api(self):
    from robosystems.graph_api.core.ladybug.service import MAX_BUFFERED_ROWS

    assert ENGINE_ROW_CAP == MAX_BUFFERED_ROWS

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_limit_not_applied_in_cypher(self, mock_repository):
    """ORDER BY + LIMIT forces a full materialize-then-sort in LadybugDB
    (25s timeout over 269k facts), so the limit is a Python-side bound."""
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(MOCK_GRAPH_ID, elements=["us-gaap:Assets"], limit=10)
    query = mock_repository.execute_query.call_args[0][0]
    assert "LIMIT" not in query.upper()

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_projects_the_full_period_signature(self, mock_repository):
    """The dedup key needs both ends of the period, so the query must
    project them. Without period_start the caller cannot distinguish a
    quarterly fact from the YTD fact sharing its end_date — and neither
    can the dedup."""
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(MOCK_GRAPH_ID, elements=["us-gaap:Assets"])
    query = mock_repository.execute_query.call_args[0][0]
    assert "p.start_date as period_start" in query
    assert "p.end_date as period_end" in query
    assert "p.duration_type as duration_type" in query
    assert "p.period_type as period_type" in query

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_an_instant_has_no_start_and_reads_once(self, mock_repository):
    """A ledger's instant Period can carry a start date, so one balance came
    back as two facts, one of them with a start it does not have."""
    balance = {
      "element_id": "rs-gaap:Cash",
      "element_name": "Cash",
      "period_end": "2026-03-31",
      "period_type": "instant",
      "value": 100.0,
      "unit": "USD",
      "entity_ticker": "CASC",
    }
    mock_repository.execute_query.return_value = [
      {**balance, "period_start": "2026-03-01"},
      {**balance, "period_start": None},
    ]
    with patch(PATCH_REPO, return_value=mock_repository):
      result, _ = await query_fact_grid(MOCK_GRAPH_ID, elements=["rs-gaap:Cash"])

    assert len(result) == 1
    assert result[0]["period_start"] is None
    assert result[0]["period_type"] == "instant"


class TestDeduplicateFactRows:
  @pytest.mark.unit
  def test_keeps_first_per_key(self):
    rows = [
      {"element_id": "us-gaap:Assets", "period_end": "2025-12-31", "value": 100},
      {"element_id": "us-gaap:Assets", "period_end": "2025-12-31", "value": 999},
      {"element_id": "us-gaap:Revenue", "period_end": "2025-12-31", "value": 50},
    ]
    deduped = _deduplicate_fact_rows(rows)
    assert len(deduped) == 2

  @pytest.mark.unit
  def test_entity_is_part_of_the_key(self):
    """Same (qname, period) but different tickers should NOT dedup."""
    rows = [
      {
        "element_id": "us-gaap:Assets",
        "period_end": "2025-12-31",
        "entity_ticker": "NVDA",
        "value": 100,
      },
      {
        "element_id": "us-gaap:Assets",
        "period_end": "2025-12-31",
        "entity_ticker": "AAPL",
        "value": 200,
      },
    ]
    deduped = _deduplicate_fact_rows(rows)
    assert len(deduped) == 2

  @pytest.mark.unit
  def test_overlapping_durations_sharing_an_end_date_are_not_collapsed(self):
    """A 10-Q reports the same element for both the quarterly and the
    year-to-date window ending on the same day. Keying on period_end alone
    dropped one of them and returned the other with no way to tell which —
    reproduced live on SEC: NVDA us-gaap:Revenues for 2024-10-27 returned
    the nine-month 91,166,000,000 while the quarterly 35,082,000,000 was
    silently discarded.
    """
    rows = [
      {
        "element_id": "us-gaap:Revenues",
        "period_start": "2024-01-29",
        "period_end": "2024-10-27",
        "duration_type": "nine_months",
        "entity_ticker": "NVDA",
        "value": 91_166_000_000,
      },
      {
        "element_id": "us-gaap:Revenues",
        "period_start": "2024-07-29",
        "period_end": "2024-10-27",
        "duration_type": "quarterly",
        "entity_ticker": "NVDA",
        "value": 35_082_000_000,
      },
    ]
    deduped = _deduplicate_fact_rows(rows)
    assert len(deduped) == 2
    assert {r["duration_type"] for r in deduped} == {"nine_months", "quarterly"}

  @pytest.mark.unit
  def test_true_duplicates_still_collapse(self):
    """Identical period signature — the dedup this function exists for."""
    rows = [
      {
        "element_id": "us-gaap:Revenues",
        "period_start": "2024-07-29",
        "period_end": "2024-10-27",
        "duration_type": "quarterly",
        "entity_ticker": "NVDA",
        "value": 35_082_000_000,
      },
      {
        "element_id": "us-gaap:Revenues",
        "period_start": "2024-07-29",
        "period_end": "2024-10-27",
        "duration_type": "quarterly",
        "entity_ticker": "NVDA",
        "value": 35_082_000_000,
      },
    ]
    assert len(_deduplicate_fact_rows(rows)) == 1

  @pytest.mark.unit
  def test_instants_without_a_start_date_still_collapse(self):
    """Instant facts carry no start_date; the missing key element must not
    turn two reads of the same instant into two rows."""
    rows = [
      {
        "element_id": "us-gaap:Assets",
        "period_end": "2024-10-27",
        "entity_ticker": "NVDA",
        "value": 1,
      },
      {
        "element_id": "us-gaap:Assets",
        "period_end": "2024-10-27",
        "entity_ticker": "NVDA",
        "value": 1,
      },
    ]
    assert len(_deduplicate_fact_rows(rows)) == 1

  @pytest.mark.unit
  def test_sorted_desc_by_period_end(self):
    rows = [
      {"element_id": "a", "period_end": "2024-12-31", "value": 1},
      {"element_id": "b", "period_end": "2025-06-30", "value": 2},
      {"element_id": "c", "period_end": "2023-12-31", "value": 3},
    ]
    deduped = _deduplicate_fact_rows(rows)
    assert [r["period_end"] for r in deduped] == [
      "2025-06-30",
      "2024-12-31",
      "2023-12-31",
    ]

  @pytest.mark.unit
  def test_same_period_reported_at_two_precisions_keeps_the_precise_one(self):
    """3M FY2024 R&D: 1,085 (decimals -6) on the income statement and 1,100
    (decimals -8) in the narrative share the element, period and entity.
    The statement figure must win in either row order."""
    statement = {
      "element_id": "us-gaap:ResearchAndDevelopmentExpense",
      "period_start": "2024-01-01",
      "period_end": "2024-12-31",
      "duration_type": "annual",
      "entity_ticker": "MMM",
      "value": 1_085_000_000,
      "decimals": "-6",
    }
    narrative = {**statement, "value": 1_100_000_000, "decimals": "-8"}
    assert [r["value"] for r in _deduplicate_fact_rows([statement, narrative])] == [
      1_085_000_000
    ]
    assert [r["value"] for r in _deduplicate_fact_rows([narrative, statement])] == [
      1_085_000_000
    ]

  @pytest.mark.unit
  def test_one_figure_in_two_units_is_two_facts(self):
    """Alibaba FY2026 revenue: 1,023,670M CNY and its 148,401M USD
    translation share the element, period, entity and precision. Dropping
    either leaves a series that changes currency from year to year."""
    cny = {
      "element_id": "us-gaap:Revenues",
      "period_start": "2025-04-01",
      "period_end": "2026-03-31",
      "duration_type": "annual",
      "entity_ticker": "BABA",
      "value": 1_023_670_000_000,
      "decimals": "-6",
      "unit": "CNY",
    }
    usd = {**cny, "value": 148_401_000_000, "unit": "USD"}
    assert {r["unit"] for r in _deduplicate_fact_rows([cny, usd])} == {"CNY", "USD"}
    assert {r["unit"] for r in _deduplicate_fact_rows([usd, cny])} == {"CNY", "USD"}


class TestProjectsDecimals:
  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_decimals_is_projected_for_the_dedup(self, mock_repository):
    """The dedup ranks survivors by decimals, so the query must project it."""
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(MOCK_GRAPH_ID, elements=["us-gaap:Assets"])
    query = mock_repository.execute_query.call_args[0][0]
    assert "f.decimals as decimals" in query


@pytest.mark.unit
class TestSharedOnlySelectors:
  """A ledger's graph has no canonical concepts and its reports no form or
  fiscal period: a query by them matches nothing, which reads as "no data"."""

  def test_a_shared_repository_takes_them_all(self):
    assert (
      shared_only_selectors(
        "sec",
        canonical_concepts=["revenue"],
        form="10-K",
        fiscal_year=2025,
        fiscal_period="FY",
      )
      is None
    )

  def test_a_ledger_query_by_elements_is_fine(self):
    assert shared_only_selectors(MOCK_GRAPH_ID) is None
    assert shared_only_selectors(MOCK_GRAPH_ID, canonical_concepts=[], form="") is None

  def test_one_selector_is_refused_by_name(self):
    refusal = shared_only_selectors(MOCK_GRAPH_ID, canonical_concepts=["revenue"])
    assert refusal is not None
    assert refusal.startswith("canonical_concepts is only available")
    assert "elements" in refusal

  def test_a_subgraph_is_left_alone(self):
    # What a subgraph holds is whatever was written to it, as query_fact_grid
    # itself assumes; only a ledger's own graph is known to lack these.
    assert shared_only_selectors("kg1234567890abcdef_dev", fiscal_year=2025) is None

  def test_a_subgraph_takes_no_canonical_concepts(self):
    refusal = shared_only_selectors(
      "kg1234567890abcdef_dev", canonical_concepts=["revenue"], fiscal_year=2025
    )
    assert refusal is not None
    assert refusal.startswith("canonical_concepts is only available")

  def test_the_scope_hint_names_only_what_the_graph_answers(self):
    assert period_scope_hint(MOCK_GRAPH_ID) == (
      "Provide periods or period_type to scope the query"
    )
    assert "fiscal_year" in period_scope_hint("sec")

  def test_several_are_named_together(self):
    refusal = shared_only_selectors(MOCK_GRAPH_ID, form="10-K", fiscal_year=2025)
    assert refusal is not None
    assert refusal.startswith("form, fiscal_year are only available")


@pytest.mark.unit
class TestRenamedFilers:
  @pytest.mark.asyncio
  async def test_a_renamed_filers_ticker_becomes_its_cik(self):
    with patch(
      "robosystems.adapters.sec.mcp.report_resolver.renamed_filer_cik_sync",
      side_effect=lambda t: "0001390777" if t == "BK" else None,
    ):
      resolved = await _with_renamed_filers(
        "sec", ["BK", "NVDA", "0000320193", "Acme Corp"]
      )

    assert resolved == ["0001390777", "NVDA", "0000320193", "Acme Corp"]

  @pytest.mark.asyncio
  async def test_a_tenant_graph_never_looks_up(self):
    with patch(
      "robosystems.adapters.sec.mcp.report_resolver.renamed_filer_cik_sync"
    ) as lookup:
      assert await _with_renamed_filers(MOCK_GRAPH_ID, ["BK"]) == ["BK"]
    lookup.assert_not_called()

  @pytest.mark.asyncio
  async def test_no_filter_stays_no_filter(self):
    assert await _with_renamed_filers("sec", None) is None


@pytest.mark.unit
class TestFactGridValuesFromText:
  @pytest.mark.asyncio
  async def test_the_value_is_read_from_the_fact_text(self, mock_repository):
    """LadybugDB 0.22 can project numeric_value as 0.0 under a filtered scan;
    the grid reads the number from the fact's text instead."""
    mock_repository.execute_query = AsyncMock(
      return_value=[
        {
          "element_id": "us-gaap:Goodwill",
          "element_name": "Goodwill",
          "period_start": None,
          "period_end": "2025-06-30",
          "duration_type": None,
          "value": 0.0,
          "raw_value": "119509000000",
          "decimals": "-6",
          "unit": "USD",
          "entity_ticker": "MSFT",
          "entity_name": "Microsoft",
          "fact_id": "f1",
        }
      ]
    )
    with patch(PATCH_REPO, return_value=mock_repository):
      facts, _ = await query_fact_grid("sec", elements=["us-gaap:Goodwill"])

    query = mock_repository.execute_query.call_args[0][0]
    assert "f.value as raw_value" in query
    assert [fact["value"] for fact in facts] == [119509000000.0]
    assert all("raw_value" not in fact for fact in facts)


def _standardized_row(value: float, statement: str, **over) -> dict:
  """One standardized fact as the graph returns it, in the filer's series."""
  scope = {"filing": over.pop("filing"), "scope": "filing"} if "filing" in over else {}
  return {
    "element_id": "rs-gaap:NetIncomeLoss",
    "element_name": "NetIncomeLoss",
    "period_start": "2024-02-01",
    "period_end": "2025-01-31",
    "period_type": "duration",
    "value": value,
    "unit": "USD",
    "entity_ticker": "AAA",
    "fact_id": f"{statement}-{value}-{scope.get('filing')}",
    "provenance": json.dumps({"statement": statement, "scope": "entity", **scope}),
    **over,
  }


class TestStandardizedRows:
  """`rs-gaap` elements on a shared repository: facts no report links."""

  @pytest.fixture(autouse=True)
  def no_renamed_filers(self):
    with patch(
      "robosystems.adapters.sec.mcp.report_resolver.renamed_filer_cik",
      AsyncMock(return_value=None),
    ):
      yield

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_a_fiscal_filter_reads_the_facts_own_label(self, mock_repository):
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(
        "sec",
        elements=["rs-gaap:Revenues"],
        entities=["AAA", "BBB"],
        fiscal_year=2025,
        fiscal_period="FY",
      )
    mock_repository.execute_query.assert_awaited_once()
    query, params = mock_repository.execute_query.call_args[0]
    assert "REPORT_HAS_FACT" not in query
    assert "f.fiscal_year = $fiscal_year" in query
    assert "f.fiscal_period = $fiscal_period" in query
    assert "fs.factset_type = 'standardized'" in query
    # Deferred, or the planner may start from every fact with that label.
    assert query.index("WITH") < query.index("f.fiscal_year = $fiscal_year")
    assert params["fiscal_year"] == 2025
    assert params["elements"] == ["rs-gaap:Revenues"]

  @pytest.mark.asyncio
  @pytest.mark.unit
  @pytest.mark.parametrize(
    "period, left_out",
    [(None, True), ("FY", True), ("TTM", False), ("Q2TTM", False), ("Q4TTM", False)],
  )
  async def test_trailing_twelve_months_come_back_only_when_asked_for(
    self, mock_repository, period, left_out
  ):
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(
        "sec",
        elements=["rs-gaap:Revenues"],
        entities=["AAA", "BBB"],
        fiscal_period=period,
      )
    query, params = mock_repository.execute_query.call_args[0]
    trailing = "f.fiscal_period IN ['Q1TTM', 'Q2TTM', 'Q3TTM', 'TTM']"
    year = "(f.fiscal_period = 'FY' AND p.period_type <> 'instant')"
    # A fact with no label at all is not one of them.
    assert (f"(f.fiscal_period IS NULL OR NOT {trailing})" in query) is left_out
    # Every quarter's end, the year's included; one quarter's; the year's.
    assert (f"({trailing} OR {year})" in query) is (period == "TTM")
    assert (params.get("fiscal_period") == "Q2TTM") is (period == "Q2TTM")
    assert (year in query) is (period in ("TTM", "Q4TTM"))

  @pytest.mark.asyncio
  @pytest.mark.unit
  @pytest.mark.parametrize("period, year_end", [("Q4", True), ("Q3", False)])
  async def test_q4_takes_the_year_end_balance_sheet(
    self, mock_repository, period, year_end
  ):
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(
        "sec",
        elements=["rs-gaap:Assets"],
        entities=["AAA", "BBB"],
        fiscal_year=2025,
        fiscal_period=period,
      )
    query = mock_repository.execute_query.call_args[0][0]
    also = "f.fiscal_period = 'FY' AND p.period_type = 'instant'"
    assert (also in query) is year_end

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_filed_and_standardized_elements_are_read_apart(self, mock_repository):
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(
        "sec",
        elements=["rs-gaap:Revenues", "us-gaap:NetIncomeLoss"],
        entities=["AAA", "BBB"],
        fiscal_year=2025,
      )
    (standardized, standardized_params), (filed, filed_params) = [
      call.args for call in mock_repository.execute_query.call_args_list
    ]
    assert "REPORT_HAS_FACT" in filed
    assert filed_params["elements"] == ["us-gaap:NetIncomeLoss"]
    assert "REPORT_HAS_FACT" not in standardized
    assert standardized_params["elements"] == ["rs-gaap:Revenues"]

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_a_metric_is_read_where_the_standardized_rows_are(
    self, mock_repository
  ):
    metrics = ["rs-metric:ReturnOnEquity", "rs-filer-metric:GrossProfitMargin"]
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(
        "sec", elements=metrics, entities=["AAA", "BBB"], fiscal_period="Q2TTM"
      )
    # One read, of the filers' own sets: a metric is in no filing.
    mock_repository.execute_query.assert_awaited_once()
    query, params = mock_repository.execute_query.call_args[0]
    assert "REPORT_HAS_FACT" not in query
    assert params["elements"] == metrics
    assert params["fiscal_period"] == "Q2TTM"

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_a_form_keeps_the_values_of_its_filings(self, mock_repository):
    mock_repository.execute_query.side_effect = [
      [{"accession": "0001-25-000001"}],
      [
        _standardized_row(10.0, "income", filing="0001-25-000001"),
        _standardized_row(
          3.0, "income", filing="0001-25-000002", period_end="2025-04-30"
        ),
        _standardized_row(10.0, "income"),
      ],
      [],
    ]
    with patch(PATCH_REPO, return_value=mock_repository):
      rows, _ = await query_fact_grid(
        "sec",
        elements=["rs-gaap:NetIncomeLoss"],
        entities=["AAA", "BBB"],
        form="10-K",
        fiscal_year=2025,
      )
    filings, facts, _ = [c.args for c in mock_repository.execute_query.call_args_list]
    assert "ENTITY_HAS_REPORT" in filings[0]
    assert filings[1]["form"] == "10-K"
    assert filings[1]["fiscal_year"] == 2025
    # A fact in a filing's own set carries no fiscal label to filter on.
    assert "f.fiscal_year" not in facts[0]
    assert [row["period_end"] for row in rows] == ["2025-01-31"]

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_a_form_with_no_filing_reads_no_facts(self, mock_repository):
    with patch(PATCH_REPO, return_value=mock_repository):
      rows, truncated = await query_fact_grid(
        "sec", elements=["rs-gaap:Assets"], entity="AAA", form="10-K", periods=["x"]
      )
    mock_repository.execute_query.assert_awaited_once()
    assert (rows, truncated) == ([], False)

  @pytest.mark.asyncio
  @pytest.mark.unit
  @pytest.mark.parametrize("reverse", [False, True])
  async def test_the_income_statements_value_stands(self, mock_repository, reverse):
    """The cash flow opens on net income before noncontrolling interests."""
    rows = [
      _standardized_row(20.0, "cashflow"),
      _standardized_row(19.0, "income"),
      _standardized_row(20.0, "cashflow", filing="0001-25-000001"),
    ]
    mock_repository.execute_query.side_effect = [rows[::-1] if reverse else rows, []]
    with patch(PATCH_REPO, return_value=mock_repository):
      result, _ = await query_fact_grid(
        "sec",
        elements=["rs-gaap:NetIncomeLoss"],
        entities=["AAA", "BBB"],
        period_type="annual",
      )
    assert [row["value"] for row in result] == [19.0]
    assert not {"provenance", "reading_rank", "fact_id"} & result[0].keys()

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_a_ledgers_own_rows_are_not_standardized_ones(self, mock_repository):
    with patch(PATCH_REPO, return_value=mock_repository):
      await query_fact_grid(
        MOCK_GRAPH_ID, elements=["rs-gaap:Assets"], period_type="instant"
      )
    assert "FactSet" not in mock_repository.execute_query.call_args[0][0]


class TestFiscalYearNote:
  @pytest.mark.unit
  @pytest.mark.parametrize(
    "graph_id, elements, form, fiscal_year, noted",
    [
      ("sec", ["rs-gaap:Assets", "us-gaap:Assets"], None, 2025, True),
      ("sec", ["rs-gaap:Assets"], "10-K", 2025, False),
      ("sec", ["rs-gaap:Assets"], None, None, False),
      ("sec", ["us-gaap:Assets"], None, 2025, False),
      (MOCK_GRAPH_ID, ["rs-gaap:Assets"], None, 2025, False),
    ],
  )
  def test_said_only_where_the_years_can_differ(
    self, graph_id, elements, form, fiscal_year, noted
  ):
    note = fiscal_year_note(graph_id, elements, form=form, fiscal_year=fiscal_year)
    assert (note is not None) is noted


class TestElementsNotFound:
  @pytest.mark.unit
  def test_names_what_came_back_with_nothing(self):
    facts = [{"element_id": "us-gaap:Assets"}]
    asked = ["us-gaap:Assets", "rs-gaap:Revenues", "rs-gaap:Revenues"]
    assert elements_not_found(asked, facts, truncated=False) == ["rs-gaap:Revenues"]
    assert elements_not_found(None, facts, truncated=False) == []

  @pytest.mark.unit
  def test_a_truncated_result_cannot_say(self):
    assert elements_not_found(["us-gaap:Assets"], [], truncated=True) == []
