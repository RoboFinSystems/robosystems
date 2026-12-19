"""Tests for ``cmd_compute_metrics`` — Derive rules → standing metric FactSet."""

from __future__ import annotations

from datetime import date
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from robosystems.models.api.information_block import ComputeMetricsRequest
from robosystems.models.extensions.roboledger.fact import Fact
from robosystems.operations.information_block import metrics as metrics_mod


@pytest.fixture(autouse=True)
def _structure_lock():
  """A mock session cannot hold the structure's row lock; the lock's own
  behavior runs against a real database in test_text_block_bind_db.py."""
  with patch("robosystems.operations.information_block.metrics.lock_for_standing_set"):
    yield


PERIOD_END = date(2026, 3, 31)


def _scalars(items: list[Any]) -> MagicMock:
  result = MagicMock()
  result.scalars.return_value.all.return_value = items
  return result


def _scalar_one(value: Any) -> MagicMock:
  result = MagicMock()
  result.scalar_one_or_none.return_value = value
  return result


def _first(row: Any, unit: str = "USD") -> MagicMock:
  """An operand's row: its value and period start, given the id of the fact
  it was read from and that fact's unit."""
  result = MagicMock()
  if isinstance(row, tuple) and len(row) == 2:
    row = (*row, f"fact_{row[0]:g}")
  if isinstance(row, tuple) and len(row) == 3:
    row = (*row, unit)
  result.first.return_value = row
  return result


def _scalar(value: Any) -> MagicMock:
  result = MagicMock()
  result.scalar.return_value = value
  return result


def _fetchone(row: Any) -> MagicMock:
  result = MagicMock()
  result.fetchone.return_value = row
  return result


def _structure(block_type: str = "metric") -> MagicMock:
  s = MagicMock()
  s.id = "str_metrics"
  s.block_type = block_type
  return s


def _element(
  element_id: str,
  qname: str,
  name: str,
  *,
  monetary: bool = False,
  period_type: str = "instant",
  item_type: str | None = None,
) -> SimpleNamespace:
  return SimpleNamespace(
    id=element_id,
    qname=qname,
    name=name,
    is_monetary=monetary,
    period_type=period_type,
    item_type=item_type,
  )


EL_WC = _element("el_wc", "rs-metric:WorkingCapital", "Working Capital", monetary=True)
EL_CR = _element("el_cr", "rs-metric:CurrentRatio", "Current Ratio")
EL_IC = _element(
  "el_ic", "rs-metric:InterestCoverage", "Interest Coverage", period_type="duration"
)
EL_AC = _element("el_ac", "rs-gaap:AssetsCurrent", "Current Assets")
EL_LC = _element("el_lc", "rs-gaap:LiabilitiesCurrent", "Current Liabilities")
EL_OIL = _element("el_oil", "rs-gaap:OperatingIncomeLoss", "Operating Income")
EL_IE = _element("el_ie", "rs-gaap:InterestExpenseNonoperating", "Interest Expense")


def _arc(to_element_id: str, order: float) -> SimpleNamespace:
  return SimpleNamespace(
    from_element_id="el_kfm", to_element_id=to_element_id, order_value=order
  )


def _rule(
  rule_id: str,
  target_element_id: str,
  expression: str,
  variables: list[tuple[str, str]],
) -> SimpleNamespace:
  return SimpleNamespace(
    id=rule_id,
    target_element_id=target_element_id,
    rule_pattern="Derive",
    rule_expression=expression,
    rule_variables=[{"variable_name": n, "variable_qname": q} for n, q in variables],
  )


RULE_WC = _rule(
  "rule_wc",
  "el_wc",
  "$WorkingCapital = ($AssetsCurrent - $LiabilitiesCurrent)",
  [
    ("WorkingCapital", "rs-metric:WorkingCapital"),
    ("AssetsCurrent", "rs-gaap:AssetsCurrent"),
    ("LiabilitiesCurrent", "rs-gaap:LiabilitiesCurrent"),
  ],
)
RULE_CR = _rule(
  "rule_cr",
  "el_cr",
  "$CurrentRatio = ($AssetsCurrent / $LiabilitiesCurrent)",
  [
    ("CurrentRatio", "rs-metric:CurrentRatio"),
    ("AssetsCurrent", "rs-gaap:AssetsCurrent"),
    ("LiabilitiesCurrent", "rs-gaap:LiabilitiesCurrent"),
  ],
)
RULE_IC = _rule(
  "rule_ic",
  "el_ic",
  "$InterestCoverage = ($OperatingIncomeLoss / $InterestExpense)",
  [
    ("InterestCoverage", "rs-metric:InterestCoverage"),
    ("OperatingIncomeLoss", "rs-gaap:OperatingIncomeLoss"),
    ("InterestExpense", "rs-gaap:InterestExpenseNonoperating"),
  ],
)


def _session(structure: MagicMock, elements: dict[str, Any]) -> MagicMock:
  session = MagicMock()

  def _get(model, pk):
    if pk == structure.id:
      return structure
    return elements.get(pk)

  session.get.side_effect = _get
  return session


def _body(**overrides: Any) -> ComputeMetricsRequest:
  kwargs: dict[str, Any] = {
    "structure_id": "str_metrics",
    "period_end": PERIOD_END,
    "entity_id": "ent_1",
  }
  kwargs.update(overrides)
  return ComputeMetricsRequest(**kwargs)


class TestComputeMetrics:
  def test_computes_all_metrics_in_arc_order(self) -> None:
    structure = _structure()
    session = _session(
      structure, {"el_wc": EL_WC, "el_cr": EL_CR, "el_ac": EL_AC, "el_lc": EL_LC}
    )
    session.execute.side_effect = [
      _scalars([_arc("el_wc", 1.0), _arc("el_cr", 2.0)]),
      # Reversed order from the DB — the arc order must re-sort them.
      _scalars([RULE_CR, RULE_WC]),
      _scalar_one(EL_AC),  # qname lookup AssetsCurrent
      _first((100.0, None)),  # bind AssetsCurrent (rule_wc)
      _scalar_one(EL_LC),  # qname lookup LiabilitiesCurrent
      _first((40.0, None)),  # bind LiabilitiesCurrent (rule_wc)
      _first((100.0, None)),  # bind AssetsCurrent (rule_cr, qname cached)
      _first((40.0, None)),  # bind LiabilitiesCurrent (rule_cr)
      _scalar_one(None),  # standing FactSet lookup
    ]

    with patch.object(
      metrics_mod,
      "create_fact_set",
      return_value=SimpleNamespace(id="fs_new", provenance=None),
    ) as create_fs:
      response = metrics_mod.cmd_compute_metrics(session, _body(), "usr_1")

    assert [m.element_qname for m in response.computed] == [
      "rs-metric:WorkingCapital",
      "rs-metric:CurrentRatio",
    ]
    wc, cr = response.computed
    assert wc.value == pytest.approx(60.0)
    assert wc.unit == "USD"
    assert cr.value == pytest.approx(2.5)
    assert cr.unit == "pure"
    assert response.skipped == []
    assert response.fact_set_id == "fs_new"
    create_fs.assert_called_once()
    assert create_fs.call_args.kwargs["factset_type"] == "metric"

    added_facts = [
      c.args[0] for c in session.add.call_args_list if isinstance(c.args[0], Fact)
    ]
    assert len(added_facts) == 2
    for fact in added_facts:
      assert fact.fact_set_id == "fs_new"
      assert fact.fact_type == "Numeric"
      assert fact.period_end == PERIOD_END
      assert fact.period_start is None  # instant metrics
      assert fact.entity_id == "ent_1"
      # What it was made from: the formula and the facts it bound.
      assert fact.provenance["origin"] == "derived"
      assert fact.provenance["formula"]
      assert fact.provenance["source_fact_ids"] == ["fact_100", "fact_40"]

  def test_missing_operand_skips_with_missing_list(self) -> None:
    structure = _structure()
    session = _session(structure, {"el_ic": EL_IC, "el_oil": EL_OIL, "el_ie": EL_IE})
    session.execute.side_effect = [
      _scalars([_arc("el_ic", 1.0)]),
      _scalars([RULE_IC]),
      _scalar_one(EL_OIL),
      _first((50.0, date(2025, 4, 1))),
      _scalar_one(EL_IE),
      _first(None),  # no InterestExpense fact — debt-free entity
      _scalar_one(None),  # standing lookup
    ]

    with patch.object(metrics_mod, "create_fact_set") as create_fs:
      response = metrics_mod.cmd_compute_metrics(session, _body(), "usr_1")

    assert response.computed == []
    assert len(response.skipped) == 1
    skip = response.skipped[0]
    assert skip.element_qname == "rs-metric:InterestCoverage"
    assert skip.missing == ["rs-gaap:InterestExpenseNonoperating"]
    assert response.fact_set_id is None
    create_fs.assert_not_called()

  def test_division_by_zero_skips_with_reason(self) -> None:
    structure = _structure()
    session = _session(structure, {"el_cr": EL_CR, "el_ac": EL_AC, "el_lc": EL_LC})
    session.execute.side_effect = [
      _scalars([_arc("el_cr", 1.0)]),
      _scalars([RULE_CR]),
      _scalar_one(EL_AC),
      _first((100.0, None)),
      _scalar_one(EL_LC),
      _first((0.0, None)),
      _scalar_one(None),
    ]

    response = metrics_mod.cmd_compute_metrics(session, _body(), "usr_1")

    assert response.computed == []
    assert len(response.skipped) == 1
    assert "division by zero" in response.skipped[0].reason

  def test_rerun_replaces_prior_facts_in_same_standing_set(self) -> None:
    structure = _structure()
    session = _session(structure, {"el_wc": EL_WC, "el_ac": EL_AC, "el_lc": EL_LC})
    standing = MagicMock()
    standing.id = "fs_old"
    old_facts = [MagicMock(), MagicMock()]
    session.execute.side_effect = [
      _scalars([_arc("el_wc", 1.0)]),
      _scalars([RULE_WC]),
      _scalar_one(EL_AC),
      _first((120.0, None)),
      _scalar_one(EL_LC),
      _first((70.0, None)),
      _scalar_one(standing),
      _scalars(old_facts),  # prior facts of the standing set
    ]

    response = metrics_mod.cmd_compute_metrics(session, _body(), "usr_1")

    assert response.fact_set_id == "fs_old"
    assert [c.args[0] for c in session.delete.call_args_list] == old_facts
    assert standing.provenance["origin"] == "derived"
    added_facts = [
      c.args[0] for c in session.add.call_args_list if isinstance(c.args[0], Fact)
    ]
    assert len(added_facts) == 1
    assert added_facts[0].fact_set_id == "fs_old"
    assert added_facts[0].value == pytest.approx(50.0)

  def test_duration_metric_carries_operand_period_start(self) -> None:
    structure = _structure()
    session = _session(structure, {"el_ic": EL_IC, "el_oil": EL_OIL, "el_ie": EL_IE})
    fy_start = date(2025, 4, 1)
    session.execute.side_effect = [
      _scalars([_arc("el_ic", 1.0)]),
      _scalars([RULE_IC]),
      _scalar_one(EL_OIL),
      _first((50.0, fy_start)),
      _scalar_one(EL_IE),
      _first((10.0, fy_start)),
      _scalar_one(None),
    ]

    with patch.object(
      metrics_mod,
      "create_fact_set",
      return_value=SimpleNamespace(id="fs_new", provenance=None),
    ):
      response = metrics_mod.cmd_compute_metrics(session, _body(), "usr_1")

    assert response.computed[0].value == pytest.approx(5.0)
    assert response.computed[0].period_type == "duration"
    added_facts = [
      c.args[0] for c in session.add.call_args_list if isinstance(c.args[0], Fact)
    ]
    assert added_facts[0].period_start == fy_start
    assert added_facts[0].period_type == "duration"

  def test_wrong_block_type_raises(self) -> None:
    structure = _structure(block_type="schedule")
    session = _session(structure, {})
    with pytest.raises(ValueError, match="block_type='metric'"):
      metrics_mod.cmd_compute_metrics(session, _body(), "usr_1")

  def test_structure_missing_raises(self) -> None:
    session = MagicMock()
    session.get.return_value = None
    with pytest.raises(ValueError, match="Structure not found"):
      metrics_mod.cmd_compute_metrics(session, _body(), "usr_1")

  def test_no_entity_raises(self) -> None:
    structure = _structure()
    session = _session(structure, {})
    session.execute.side_effect = [_fetchone(None)]
    with pytest.raises(ValueError, match="No entity found"):
      metrics_mod.cmd_compute_metrics(session, _body(entity_id=None), "usr_1")


EL_NI = _element("el_ni", "rs-gaap:NetIncomeLoss", "Net Income", period_type="duration")
EL_REV = _element("el_rev", "rs-gaap:Revenues", "Revenues", period_type="duration")
EL_SE = _element("el_se", "rs-gaap:StockholdersEquity", "Stockholders' Equity")
EL_A = _element("el_a", "rs-gaap:Assets", "Assets")
EL_ROE = _element(
  "el_roe",
  "rs-metric:ReturnOnEquity",
  "Return on Equity",
  period_type="duration",
  item_type="percent",
)
EL_NPM = _element(
  "el_npm",
  "rs-metric:NetProfitMargin",
  "Net Profit Margin",
  period_type="duration",
  item_type="percent",
)
EL_EM = _element(
  "el_em",
  "rs-metric:EquityMultiplier",
  "Equity Multiplier",
  period_type="duration",
  item_type="multiple",
)

RULE_ROE = _rule(
  "rule_roe",
  "el_roe",
  "$ReturnOnEquity = ($NetIncomeLoss / avg($StockholdersEquity))",
  [
    ("ReturnOnEquity", "rs-metric:ReturnOnEquity"),
    ("NetIncomeLoss", "rs-gaap:NetIncomeLoss"),
    ("StockholdersEquity", "rs-gaap:StockholdersEquity"),
  ],
)
RULE_EM = _rule(
  "rule_em",
  "el_em",
  "$EquityMultiplier = (avg($Assets) / avg($StockholdersEquity))",
  [
    ("EquityMultiplier", "rs-metric:EquityMultiplier"),
    ("Assets", "rs-gaap:Assets"),
    ("StockholdersEquity", "rs-gaap:StockholdersEquity"),
  ],
)
RULE_NPM = _rule(
  "rule_npm",
  "el_npm",
  "$NetProfitMargin = ($NetIncomeLoss / $Revenues)",
  [
    ("NetProfitMargin", "rs-metric:NetProfitMargin"),
    ("NetIncomeLoss", "rs-gaap:NetIncomeLoss"),
    ("Revenues", "rs-gaap:Revenues"),
  ],
)
RULE_DOUBLE_NPM = _rule(
  "rule_double_npm",
  "el_em",
  "$EquityMultiplier = ($NetProfitMargin * 2)",
  [
    ("EquityMultiplier", "rs-metric:EquityMultiplier"),
    ("NetProfitMargin", "rs-metric:NetProfitMargin"),
  ],
)


class TestAvgOperand:
  """avg($X) — the M-2 period-average aggregate."""

  def test_avg_via_request_window(self) -> None:
    """body.period_start present → begin fact binds at period_start - 1d."""
    structure = _structure()
    session = _session(structure, {"el_roe": EL_ROE, "el_ni": EL_NI, "el_se": EL_SE})
    session.execute.side_effect = [
      _scalars([_arc("el_roe", 1.0)]),
      _scalars([RULE_ROE]),
      _scalar_one(EL_NI),
      _first((30.0, date(2026, 3, 1))),  # NetIncomeLoss for the month
      _scalar_one(EL_SE),
      _first((120.0, None)),  # StockholdersEquity end instant
      _first((80.0, None)),  # StockholdersEquity begin instant (@ 2026-02-28)
      _scalar_one(None),  # standing lookup
    ]

    with patch.object(
      metrics_mod,
      "create_fact_set",
      return_value=SimpleNamespace(id="fs_new", provenance=None),
    ):
      response = metrics_mod.cmd_compute_metrics(
        session, _body(period_start=date(2026, 3, 1)), "usr_1"
      )

    assert len(response.computed) == 1
    roe = response.computed[0]
    # 30 / ((80 + 120) / 2) = 0.3
    assert roe.value == pytest.approx(0.3)
    assert roe.item_type == "percent"
    assert roe.unit == "pure"
    # Exactly the choreographed queries ran — in particular, NO
    # data-driven prior lookup (the request window supplied the begin).
    assert len(session.execute.call_args_list) == 8

  def test_avg_via_duration_operand_window(self) -> None:
    """No request window — a bound duration operand's start supplies it."""
    structure = _structure()
    session = _session(structure, {"el_roe": EL_ROE, "el_ni": EL_NI, "el_se": EL_SE})
    fy_start = date(2025, 4, 1)
    session.execute.side_effect = [
      _scalars([_arc("el_roe", 1.0)]),
      _scalars([RULE_ROE]),
      _scalar_one(EL_NI),
      _first((50.0, fy_start)),  # duration operand carries the window
      _scalar_one(EL_SE),
      _first((150.0, None)),
      _first((100.0, None)),  # begin @ fy_start - 1d — no prior-lookup query
      _scalar_one(None),
    ]

    with patch.object(
      metrics_mod,
      "create_fact_set",
      return_value=SimpleNamespace(id="fs_new", provenance=None),
    ):
      response = metrics_mod.cmd_compute_metrics(session, _body(), "usr_1")

    assert response.computed[0].value == pytest.approx(50.0 / 125.0)
    assert response.skipped == []

  def test_avg_data_driven_prior_fallback_shared_across_operands(self) -> None:
    """All-instant rule with no window — one cached prior-period lookup."""
    structure = _structure()
    session = _session(structure, {"el_em": EL_EM, "el_a": EL_A, "el_se": EL_SE})
    session.execute.side_effect = [
      _scalars([_arc("el_em", 1.0)]),
      _scalars([RULE_EM]),
      _scalar_one(EL_A),
      _first((400.0, None)),  # Assets end
      _scalar_one(EL_SE),
      _first((200.0, None)),  # Equity end
      _scalar(date(2026, 2, 28)),  # data-driven prior period (ONE query)
      _first((300.0, None)),  # Assets begin
      _first((100.0, None)),  # Equity begin — prior cached, no second lookup
      _scalar_one(None),
    ]

    with patch.object(
      metrics_mod,
      "create_fact_set",
      return_value=SimpleNamespace(id="fs_new", provenance=None),
    ):
      response = metrics_mod.cmd_compute_metrics(session, _body(), "usr_1")

    # avg(A)=350, avg(SE)=150 → 2.333…
    assert response.computed[0].value == pytest.approx(350.0 / 150.0)
    assert response.computed[0].unit == "pure"
    assert response.computed[0].item_type == "multiple"

  def test_avg_with_no_prior_period_skips_with_reason(self) -> None:
    """First period of a series — the data-driven fallback finds nothing."""
    structure = _structure()
    session = _session(structure, {"el_em": EL_EM, "el_a": EL_A, "el_se": EL_SE})
    session.execute.side_effect = [
      _scalars([_arc("el_em", 1.0)]),
      _scalars([RULE_EM]),
      _scalar_one(EL_A),
      _first((400.0, None)),
      _scalar_one(EL_SE),
      _first((200.0, None)),
      _scalar(None),  # no prior report period exists
      _scalar_one(None),
    ]

    with patch.object(metrics_mod, "create_fact_set") as create_fs:
      response = metrics_mod.cmd_compute_metrics(session, _body(), "usr_1")

    assert response.computed == []
    skip = response.skipped[0]
    assert skip.element_qname == "rs-metric:EquityMultiplier"
    assert any("no prior period for avg" in m for m in skip.missing)
    create_fs.assert_not_called()

  def test_avg_missing_begin_fact_skips_with_prior_annotation(self) -> None:
    structure = _structure()
    session = _session(structure, {"el_roe": EL_ROE, "el_ni": EL_NI, "el_se": EL_SE})
    session.execute.side_effect = [
      _scalars([_arc("el_roe", 1.0)]),
      _scalars([RULE_ROE]),
      _scalar_one(EL_NI),
      _first((30.0, date(2026, 3, 1))),
      _scalar_one(EL_SE),
      _first((120.0, None)),
      _first(None),  # begin instant absent at the prior period end
      _scalar_one(None),
    ]

    response = metrics_mod.cmd_compute_metrics(
      session, _body(period_start=date(2026, 3, 1)), "usr_1"
    )

    assert response.computed == []
    skip = response.skipped[0]
    assert any("prior @ 2026-02-28" in m for m in skip.missing)


class TestComposition:
  """Metric-on-metric operands — the M-2 DuPont dependency feature."""

  def test_in_run_dependency_evaluates_first_and_reuses_value(self) -> None:
    """The composite's operand resolves from the in-run value (no bind
    query), evaluation runs dependency-first, and the response re-sorts
    to presentation-arc order (composite first here)."""
    structure = _structure()
    session = _session(
      structure,
      {"el_em": EL_EM, "el_npm": EL_NPM, "el_ni": EL_NI, "el_rev": EL_REV},
    )
    session.execute.side_effect = [
      # Composite is arc-FIRST — topo must still evaluate NPM before it.
      _scalars([_arc("el_em", 1.0), _arc("el_npm", 2.0)]),
      _scalars([RULE_DOUBLE_NPM, RULE_NPM]),
      _scalar_one(EL_NI),
      _first((20.0, date(2026, 3, 1))),
      _scalar_one(EL_REV),
      _first((100.0, date(2026, 3, 1))),
      # NO bind for the composite's NPM operand — in-run value reused.
      _scalar_one(None),
    ]

    with patch.object(
      metrics_mod,
      "create_fact_set",
      return_value=SimpleNamespace(id="fs_new", provenance=None),
    ):
      response = metrics_mod.cmd_compute_metrics(session, _body(), "usr_1")

    assert [m.element_qname for m in response.computed] == [
      "rs-metric:EquityMultiplier",  # arc order 1.0
      "rs-metric:NetProfitMargin",  # arc order 2.0
    ]
    composite, npm = response.computed
    assert npm.value == pytest.approx(0.2)
    assert composite.value == pytest.approx(0.4)
    assert response.skipped == []

    # The composite names the metric fact of this run that it used.
    facts = {
      c.args[0].element_id: c.args[0]
      for c in session.add.call_args_list
      if isinstance(c.args[0], Fact)
    }
    assert facts["el_npm"].provenance["source_fact_ids"] == ["fact_20", "fact_100"]
    assert facts["el_em"].provenance["source_fact_ids"] == [facts["el_npm"].id]

  def test_skipped_dependency_cascades_with_reason(self) -> None:
    structure = _structure()
    session = _session(
      structure,
      {"el_em": EL_EM, "el_npm": EL_NPM, "el_ni": EL_NI, "el_rev": EL_REV},
    )
    session.execute.side_effect = [
      _scalars([_arc("el_em", 1.0), _arc("el_npm", 2.0)]),
      _scalars([RULE_DOUBLE_NPM, RULE_NPM]),
      _scalar_one(EL_NI),
      _first(None),  # NetIncomeLoss missing → NPM skips
      _scalar_one(EL_REV),
      _first((100.0, date(2026, 3, 1))),
      # Composite falls back to a persisted-metric bind, which also misses.
      _scalar_one(EL_NPM),
      _first(None),
      _scalar_one(None),
    ]

    with patch.object(metrics_mod, "create_fact_set") as create_fs:
      response = metrics_mod.cmd_compute_metrics(session, _body(), "usr_1")

    assert response.computed == []
    reasons = {s.element_qname: s.missing for s in response.skipped}
    assert reasons["rs-metric:NetProfitMargin"] == ["rs-gaap:NetIncomeLoss"]
    assert reasons["rs-metric:EquityMultiplier"] == [
      "rs-metric:NetProfitMargin (metric not computed)"
    ]
    create_fs.assert_not_called()

  def test_cyclic_rules_degrade_to_skips(self) -> None:
    el_a = _element("el_ma", "rs-metric:MetricA", "Metric A")
    el_b = _element("el_mb", "rs-metric:MetricB", "Metric B")
    rule_a = _rule(
      "rule_ma",
      "el_ma",
      "$MetricA = ($MetricB * 1)",
      [("MetricA", "rs-metric:MetricA"), ("MetricB", "rs-metric:MetricB")],
    )
    rule_b = _rule(
      "rule_mb",
      "el_mb",
      "$MetricB = ($MetricA * 1)",
      [("MetricB", "rs-metric:MetricB"), ("MetricA", "rs-metric:MetricA")],
    )
    structure = _structure()
    session = _session(structure, {"el_ma": el_a, "el_mb": el_b})
    session.execute.side_effect = [
      _scalars([_arc("el_ma", 1.0), _arc("el_mb", 2.0)]),
      _scalars([rule_a, rule_b]),
      _scalar_one(el_b),  # A's operand B — no in-run value yet
      _first(None),  # no persisted metric fact either
      _scalar_one(el_a),  # B's operand A
      _first(None),
      _scalar_one(None),
    ]

    with patch.object(metrics_mod, "create_fact_set") as create_fs:
      response = metrics_mod.cmd_compute_metrics(session, _body(), "usr_1")

    assert response.computed == []
    assert len(response.skipped) == 2
    for skip in response.skipped:
      assert any("(metric not computed)" in m for m in skip.missing)
    create_fs.assert_not_called()


class TestUnitFamilies:
  """item_type → fact unit mapping (M-2 unit/format)."""

  def test_days_item_type_maps_to_days_unit(self) -> None:
    el_dso = _element(
      "el_dso",
      "rs-metric:DaysSalesOutstanding",
      "Days Sales Outstanding",
      period_type="duration",
      item_type="days",
    )
    rule_dso = _rule(
      "rule_dso",
      "el_dso",
      "$DaysSalesOutstanding = ($Assets / $Revenues)",
      [
        ("DaysSalesOutstanding", "rs-metric:DaysSalesOutstanding"),
        ("Assets", "rs-gaap:Assets"),
        ("Revenues", "rs-gaap:Revenues"),
      ],
    )
    structure = _structure()
    session = _session(structure, {"el_dso": el_dso, "el_a": EL_A, "el_rev": EL_REV})
    session.execute.side_effect = [
      _scalars([_arc("el_dso", 1.0)]),
      _scalars([rule_dso]),
      _scalar_one(EL_A),
      _first((300.0, None)),
      _scalar_one(EL_REV),
      _first((10.0, date(2026, 3, 1))),
      _scalar_one(None),
    ]

    with patch.object(
      metrics_mod,
      "create_fact_set",
      return_value=SimpleNamespace(id="fs_new", provenance=None),
    ):
      response = metrics_mod.cmd_compute_metrics(session, _body(), "usr_1")

    assert response.computed[0].unit == "days"
    assert response.computed[0].item_type == "days"

  def test_monetary_item_type_maps_to_usd(self) -> None:
    el = _element(
      "el_wc2",
      "rs-metric:WorkingCapital",
      "Working Capital",
      monetary=True,
      item_type="monetary",
    )
    structure = _structure()
    session = _session(structure, {"el_wc2": el, "el_ac": EL_AC, "el_lc": EL_LC})
    rule = _rule(
      "rule_wc2",
      "el_wc2",
      "$WorkingCapital = ($AssetsCurrent - $LiabilitiesCurrent)",
      [
        ("WorkingCapital", "rs-metric:WorkingCapital"),
        ("AssetsCurrent", "rs-gaap:AssetsCurrent"),
        ("LiabilitiesCurrent", "rs-gaap:LiabilitiesCurrent"),
      ],
    )
    session.execute.side_effect = [
      _scalars([_arc("el_wc2", 1.0)]),
      _scalars([rule]),
      _scalar_one(EL_AC),
      _first((100.0, None)),
      _scalar_one(EL_LC),
      _first((40.0, None)),
      _scalar_one(None),
    ]

    with patch.object(
      metrics_mod,
      "create_fact_set",
      return_value=SimpleNamespace(id="fs_new", provenance=None),
    ):
      response = metrics_mod.cmd_compute_metrics(session, _body(), "usr_1")

    assert response.computed[0].unit == "USD"


EL_QR = _element("el_qr", "rs-metric:QuickRatio", "Quick Ratio", item_type="ratio")
EL_INV = _element("el_inv", "rs-gaap:InventoryNet", "Inventory")


def _quick_ratio_rule(fallback: Any = 0) -> SimpleNamespace:
  """A rule that subtracts an optional term, the term carrying a fallback.
  The mechanism's fixture; the library's own Quick Ratio is below."""
  rule = _rule(
    "rule_qr",
    "el_qr",
    "$QuickRatio = (($AssetsCurrent - $Inventory) / $LiabilitiesCurrent)",
    [
      ("QuickRatio", "rs-metric:QuickRatio"),
      ("AssetsCurrent", "rs-gaap:AssetsCurrent"),
      ("Inventory", "rs-gaap:InventoryNet"),
      ("LiabilitiesCurrent", "rs-gaap:LiabilitiesCurrent"),
    ],
  )
  rule.rule_variables[2]["fallback_value"] = fallback
  return rule


class TestFallbackValue:
  """A variable's ``fallback_value`` stands in for a fact that never binds,
  so a metric skips only for the operands it cannot do without."""

  def _run(self, side_effect: list[Any], rule: SimpleNamespace | None = None):
    structure = _structure()
    session = _session(
      structure,
      {"el_qr": EL_QR, "el_ac": EL_AC, "el_inv": EL_INV, "el_lc": EL_LC},
    )
    session.execute.side_effect = [
      _scalars([_arc("el_qr", 1.0)]),
      _scalars([rule or _quick_ratio_rule()]),
      *side_effect,
    ]
    with patch.object(
      metrics_mod,
      "create_fact_set",
      return_value=SimpleNamespace(id="fs_new", provenance=None),
    ):
      return metrics_mod.cmd_compute_metrics(session, _body(), "usr_1")

  def test_no_inventory_fact_counts_as_zero(self) -> None:
    response = self._run(
      [
        _scalar_one(EL_AC),
        _first((100.0, None)),
        _scalar_one(EL_INV),
        _first(None),  # the entity reports no inventory
        _scalar_one(EL_LC),
        _first((40.0, None)),
        _scalar_one(None),
      ]
    )
    assert response.skipped == []
    assert [m.element_qname for m in response.computed] == ["rs-metric:QuickRatio"]
    assert response.computed[0].value == pytest.approx(2.5)

  def test_inventory_concept_absent_from_the_tenant_counts_as_zero(self) -> None:
    response = self._run(
      [
        _scalar_one(EL_AC),
        _first((100.0, None)),
        _scalar_one(None),  # the tenant never received the concept
        _scalar_one(EL_LC),
        _first((40.0, None)),
        _scalar_one(None),
      ]
    )
    assert response.skipped == []
    assert response.computed[0].value == pytest.approx(2.5)

  def test_inventory_present_is_subtracted_as_before(self) -> None:
    response = self._run(
      [
        _scalar_one(EL_AC),
        _first((100.0, None)),
        _scalar_one(EL_INV),
        _first((20.0, None)),
        _scalar_one(EL_LC),
        _first((40.0, None)),
        _scalar_one(None),
      ]
    )
    assert response.computed[0].value == pytest.approx(2.0)

  @pytest.mark.parametrize(
    ("assets_current", "liabilities_current", "missing"),
    [
      (None, (40.0, None), ["rs-gaap:AssetsCurrent"]),
      ((100.0, None), None, ["rs-gaap:LiabilitiesCurrent"]),
    ],
  )
  def test_missing_operand_without_fallback_still_skips(
    self,
    assets_current: tuple[float, None] | None,
    liabilities_current: tuple[float, None] | None,
    missing: list[str],
  ) -> None:
    response = self._run(
      [
        _scalar_one(EL_AC),
        _first(assets_current),
        _scalar_one(EL_INV),
        _first(None),
        _scalar_one(EL_LC),
        _first(liabilities_current),
        _scalar_one(None),
      ]
    )
    assert response.computed == []
    assert response.fact_set_id is None
    assert response.skipped[0].element_qname == "rs-metric:QuickRatio"
    assert response.skipped[0].missing == missing

  def test_zero_current_liabilities_still_skips_as_division_by_zero(self) -> None:
    response = self._run(
      [
        _scalar_one(EL_AC),
        _first((100.0, None)),
        _scalar_one(EL_INV),
        _first(None),
        _scalar_one(EL_LC),
        _first((0.0, None)),
        _scalar_one(None),
      ]
    )
    assert response.computed == []
    assert "division by zero" in response.skipped[0].reason

  def test_non_numeric_fallback_skips_the_metric(self) -> None:
    response = self._run([_scalar_one(None)], rule=_quick_ratio_rule("zero"))
    assert response.computed == []
    assert "non-numeric fallback_value" in response.skipped[0].reason


class TestLibraryQuickRatio:
  """The rs-metric package's own Quick Ratio rule, as a tenant stores it:
  cash, short-term investments and receivables over current liabilities.
  Prepaids and inventory are current assets the acid test leaves out."""

  QNAMES = {
    "rs-gaap:CashAndCashEquivalentsAtCarryingValue": "el_cash",
    "rs-gaap:ShortTermInvestments": "el_sti",
    "rs-gaap:AccountsReceivableNetCurrent": "el_ar",
    "rs-gaap:LiabilitiesCurrent": "el_lc",
    "rs-gaap:AssetsCurrent": "el_ac",
    "rs-gaap:InventoryNet": "el_inv",
    "rs-gaap:PrepaidExpenseCurrent": "el_pre",
  }

  @staticmethod
  def _library_rule() -> SimpleNamespace:
    from robosystems.operations.taxonomy_block.library_creator import (
      rule_variables_json,
    )
    from robosystems.taxonomy.discovery import framework_root
    from robosystems.taxonomy.loader import load_taxonomy_package

    path = framework_root("rs-gaap") / "packages" / "rs-metric" / "v1"
    package = load_taxonomy_package(path / "taxonomy.jsonld")
    spec = next(
      r
      for r in package.rules
      if r.rule_target is not None
      and r.rule_target.target_ref == "rs-metric:QuickRatio"
    )
    return SimpleNamespace(
      id="rule_qr",
      target_element_id="el_qr",
      rule_pattern="Derive",
      rule_expression=spec.rule_expression,
      rule_variables=rule_variables_json(spec.rule_variables),
    )

  def _run(self, facts: dict[str, float]):
    """Compute with the entity holding exactly ``facts`` (qname → value)."""
    elements = {
      element_id: _element(element_id, qname, qname)
      for qname, element_id in self.QNAMES.items()
    }
    by_qname = {e.qname: e for e in elements.values()}
    value_by_element = {self.QNAMES[q]: v for q, v in facts.items()}

    def _execute(stmt, *args, **kwargs):
      params = stmt.compile().params
      qnames = [v for v in params.values() if v in by_qname]
      if qnames:
        return _scalar_one(by_qname[qnames[0]])
      if {t.name for t in stmt.get_final_froms()} == {"associations"}:
        return _scalars([_arc("el_qr", 1.0)])
      return _scalar_one(None)

    def _bind(session, *, element_id, **kwargs):
      if element_id not in value_by_element:
        return None
      return SimpleNamespace(
        value=value_by_element[element_id],
        period_start=None,
        fact_id=f"fact_{element_id}",
        unit="USD",
      )

    session = _session(_structure(), {"el_qr": EL_QR, **elements})
    session.execute.side_effect = _execute
    with (
      patch.object(
        metrics_mod, "_load_derive_rules", return_value=[self._library_rule()]
      ),
      patch.object(metrics_mod, "_bind_operand", side_effect=_bind),
      patch.object(
        metrics_mod,
        "create_fact_set",
        return_value=SimpleNamespace(id="fs_new", provenance=None),
      ),
    ):
      return metrics_mod.cmd_compute_metrics(session, _body(), "usr_1")

  # Cadence at October 2026: no inventory, prepaids of 36,500.
  CADENCE = {
    "rs-gaap:CashAndCashEquivalentsAtCarryingValue": 1_557_604.43,
    "rs-gaap:AccountsReceivableNetCurrent": 9_200.0,
    "rs-gaap:PrepaidExpenseCurrent": 36_500.0,
    "rs-gaap:AssetsCurrent": 1_603_304.43,
    "rs-gaap:LiabilitiesCurrent": 699_538.51,
  }

  def test_prepaids_are_not_quick_assets(self) -> None:
    response = self._run(self.CADENCE)
    assert response.skipped == []
    value = response.computed[0].value
    assert value == pytest.approx((1_557_604.43 + 9_200.0) / 699_538.51)
    assert round(value, 4) == 2.2398
    # Not the current ratio, which counts the prepaids.
    assert value != pytest.approx(1_603_304.43 / 699_538.51)

  def test_inventory_is_not_a_quick_asset(self) -> None:
    response = self._run(
      {
        "rs-gaap:CashAndCashEquivalentsAtCarryingValue": 300_000.0,
        "rs-gaap:AccountsReceivableNetCurrent": 120_000.0,
        "rs-gaap:InventoryNet": 250_000.0,
        "rs-gaap:AssetsCurrent": 690_000.0,
        "rs-gaap:LiabilitiesCurrent": 280_000.0,
      }
    )
    assert response.computed[0].value == pytest.approx(420_000.0 / 280_000.0)

  def test_short_term_investments_are_quick_assets(self) -> None:
    response = self._run(
      {
        "rs-gaap:CashAndCashEquivalentsAtCarryingValue": 100.0,
        "rs-gaap:ShortTermInvestments": 50.0,
        "rs-gaap:AccountsReceivableNetCurrent": 30.0,
        "rs-gaap:LiabilitiesCurrent": 90.0,
      }
    )
    assert response.computed[0].value == pytest.approx(2.0)

  def test_missing_receivables_still_computes(self) -> None:
    response = self._run(
      {
        "rs-gaap:CashAndCashEquivalentsAtCarryingValue": 100.0,
        "rs-gaap:LiabilitiesCurrent": 40.0,
      }
    )
    assert response.skipped == []
    assert response.computed[0].value == pytest.approx(2.5)

  def test_missing_current_liabilities_is_no_value(self) -> None:
    response = self._run(
      {
        "rs-gaap:CashAndCashEquivalentsAtCarryingValue": 100.0,
        "rs-gaap:AccountsReceivableNetCurrent": 30.0,
      }
    )
    assert response.computed == []
    assert response.skipped[0].missing == ["rs-gaap:LiabilitiesCurrent"]

  def test_zero_current_liabilities_is_no_value(self) -> None:
    response = self._run(
      {
        "rs-gaap:CashAndCashEquivalentsAtCarryingValue": 100.0,
        "rs-gaap:LiabilitiesCurrent": 0.0,
      }
    )
    assert response.computed == []
    assert "division by zero" in response.skipped[0].reason

  def test_missing_cash_is_no_value(self) -> None:
    """Every balance sheet carries cash; without it the numerator would be
    receivables alone, so the metric is skipped rather than understated."""
    response = self._run(
      {
        "rs-gaap:AccountsReceivableNetCurrent": 30.0,
        "rs-gaap:LiabilitiesCurrent": 40.0,
      }
    )
    assert response.computed == []
    assert response.skipped[0].missing == [
      "rs-gaap:CashAndCashEquivalentsAtCarryingValue"
    ]


class TestScenarioBinding:
  """The scenario pins on operand binding — the compute-side half of the
  hijack fix. Asserted on the emitted SQL (the predicates ARE the
  behavior; full-cascade coverage lives in the forecast compute tests
  and the showcase e2e)."""

  def _captured_sql(self, session: MagicMock) -> str:
    stmt = session.execute.call_args.args[0]
    return str(stmt.compile(compile_kwargs={"literal_binds": True}))

  def test_bind_operand_default_pins_actuals(self) -> None:
    session = MagicMock()
    session.execute.return_value.first.return_value = None
    metrics_mod._bind_operand(
      session,
      element_id="el_1",
      entity_id="ent_1",
      period_end=date(2026, 3, 31),
      period_start=None,
    )
    sql = self._captured_sql(session)
    assert "scenario_id IS NULL" in sql

  def test_bind_operand_never_reads_a_reports_breakdown(self) -> None:
    """A report's set with no structure holds its breakdowns (a segment's
    share of a line). A set with no report is left alone."""
    session = MagicMock()
    session.execute.return_value.first.return_value = None
    metrics_mod._bind_operand(
      session,
      element_id="el_1",
      entity_id="ent_1",
      period_end=date(2026, 3, 31),
      period_start=None,
    )
    sql = self._captured_sql(session)
    assert "structure_id IS NOT NULL OR fact_sets.report_id IS NULL" in sql

  def test_bind_operand_scenario_widens_with_actual_fallback(self) -> None:
    """Scenario binds reach the scenario slice AND actuals — the seam
    fallback that lets an avg() begin bind at the actual base month."""
    session = MagicMock()
    session.execute.return_value.first.return_value = None
    metrics_mod._bind_operand(
      session,
      element_id="el_1",
      entity_id="ent_1",
      period_end=date(2026, 4, 30),
      period_start=None,
      scenario_id="struct_budget",
    )
    sql = self._captured_sql(session)
    assert "scenario_id IS NULL" in sql
    assert "scenario_id = 'struct_budget'" in sql

  def test_prior_period_spine_default_pins_actuals(self) -> None:
    session = MagicMock()
    session.execute.return_value.scalar.return_value = None
    metrics_mod._latest_report_period_end_before(session, "ent_1", date(2026, 3, 31))
    sql = self._captured_sql(session)
    assert "scenario_id IS NULL" in sql

  def test_prior_period_spine_scenario_widens(self) -> None:
    session = MagicMock()
    session.execute.return_value.scalar.return_value = None
    metrics_mod._latest_report_period_end_before(
      session, "ent_1", date(2026, 4, 30), "struct_budget"
    )
    sql = self._captured_sql(session)
    assert "scenario_id = 'struct_budget'" in sql


class TestMetricEntity:
  def test_a_followed_company_is_its_own_entity(self) -> None:
    session = MagicMock()
    session.get.return_value = SimpleNamespace(id="ent_issuer", source="linked")
    assert metrics_mod._metric_entity_id(session, "ent_issuer") == "ent_issuer"

  def test_any_other_name_resolves_as_a_ledger_entity(self) -> None:
    session = MagicMock()
    session.get.return_value = SimpleNamespace(id="ent_1", source="native")
    with patch.object(metrics_mod, "resolve_entity_id", return_value="ent_1") as r:
      assert metrics_mod._metric_entity_id(session, "ent_1") == "ent_1"
    r.assert_called_once_with(session, "ent_1")


class TestDerivedUnits:
  """A computed metric's unit comes from its operands' units, not from the
  target concept: the ratio of two amounts is pure in any currency, and a
  difference of amounts is in the currency they were stated in."""

  def _run(self, target: SimpleNamespace, rule: SimpleNamespace, binds: list[Any]):
    structure = _structure()
    session = _session(structure, {target.id: target})
    session.execute.side_effect = [
      _scalars([_arc(target.id, 1.0)]),
      _scalars([rule]),
      *binds,
      _scalar_one(None),
    ]
    with patch.object(
      metrics_mod,
      "create_fact_set",
      return_value=SimpleNamespace(id="fs_new", provenance=None),
    ):
      response = metrics_mod.cmd_compute_metrics(session, _body(), "usr_1")
    facts = [
      c.args[0] for c in session.add.call_args_list if isinstance(c.args[0], Fact)
    ]
    return response, facts

  def test_a_difference_of_euro_amounts_is_in_euros(self) -> None:
    response, facts = self._run(
      EL_WC,
      RULE_WC,
      [
        _scalar_one(EL_AC),
        _first((100.0, None), unit="EUR"),
        _scalar_one(EL_LC),
        _first((40.0, None), unit="EUR"),
      ],
    )
    assert response.skipped == []
    assert response.computed[0].unit == "EUR"
    assert [f.unit for f in facts] == ["EUR"]

  def test_a_ratio_of_euro_amounts_is_pure(self) -> None:
    response, _ = self._run(
      EL_CR,
      RULE_CR,
      [
        _scalar_one(EL_AC),
        _first((100.0, None), unit="EUR"),
        _scalar_one(EL_LC),
        _first((40.0, None), unit="EUR"),
      ],
    )
    assert response.computed[0].unit == "pure"

  def test_an_amount_over_a_count_is_an_amount_per_that_count(self) -> None:
    target = _element("el_cac", "rsx:CostPerSignup", "Cost per Signup")
    spend = _element("el_spend", "rsx:AdSpend", "Ad Spend", monetary=True)
    signups = _element("el_signups", "rsx:Signups", "Signups")
    rule = _rule(
      "rule_cac",
      "el_cac",
      "$CostPerSignup = ($AdSpend / $Signups)",
      [
        ("CostPerSignup", "rsx:CostPerSignup"),
        ("AdSpend", "rsx:AdSpend"),
        ("Signups", "rsx:Signups"),
      ],
    )
    response, facts = self._run(
      target,
      rule,
      [
        _scalar_one(spend),
        _first((500.0, None), unit="USD"),
        _scalar_one(signups),
        _first((25.0, None), unit="rsx:Signup"),
      ],
    )
    assert response.computed[0].value == pytest.approx(20.0)
    assert response.computed[0].unit == "USD/rsx:Signup"
    assert [f.unit for f in facts] == ["USD/rsx:Signup"]

  def test_a_sum_of_unlike_units_skips_the_metric_with_the_reason(self) -> None:
    response, facts = self._run(
      EL_WC,
      RULE_WC,
      [
        _scalar_one(EL_AC),
        _first((100.0, None), unit="USD"),
        _scalar_one(EL_LC),
        _first((40.0, None), unit="EUR"),
      ],
    )
    assert response.computed == []
    assert facts == []
    (skip,) = response.skipped
    assert skip.element_qname == "rs-metric:WorkingCapital"
    assert "do not make a unit this metric can carry" in skip.reason
    assert "USD" in skip.reason and "EUR" in skip.reason

  def test_a_typed_metric_whose_rule_makes_another_kind_of_unit_is_skipped(
    self,
  ) -> None:
    """A ratio that works out to an amount is a wrong rule; storing it would
    put a currency on a concept that takes none."""
    target = _element("el_bad", "rsx:Leverage", "Leverage", item_type="ratio")
    rule = _rule(
      "rule_bad",
      "el_bad",
      "$Leverage = ($AssetsCurrent - $LiabilitiesCurrent)",
      [
        ("Leverage", "rsx:Leverage"),
        ("AssetsCurrent", "rs-gaap:AssetsCurrent"),
        ("LiabilitiesCurrent", "rs-gaap:LiabilitiesCurrent"),
      ],
    )
    response, facts = self._run(
      target,
      rule,
      [
        _scalar_one(EL_AC),
        _first((100.0, None)),
        _scalar_one(EL_LC),
        _first((40.0, None)),
      ],
    )
    assert response.computed == [] and facts == []
    (skip,) = response.skipped
    assert "rsx:Leverage is ratio, which does not take the unit 'USD'" in skip.reason

  def test_a_monetary_metric_made_of_pure_numbers_is_skipped(self) -> None:
    target = _element(
      "el_m", "rsx:Amount", "Amount", monetary=True, item_type="monetary"
    )
    rule = _rule(
      "rule_m",
      "el_m",
      "$Amount = ($AssetsCurrent / $LiabilitiesCurrent)",
      [
        ("Amount", "rsx:Amount"),
        ("AssetsCurrent", "rs-gaap:AssetsCurrent"),
        ("LiabilitiesCurrent", "rs-gaap:LiabilitiesCurrent"),
      ],
    )
    response, _ = self._run(
      target,
      rule,
      [
        _scalar_one(EL_AC),
        _first((100.0, None)),
        _scalar_one(EL_LC),
        _first((40.0, None)),
      ],
    )
    (skip,) = response.skipped
    assert "does not take the unit 'pure'" in skip.reason

  def test_a_number_over_an_amount_is_skipped_with_what_happened(self) -> None:
    target = _element("el_inv", "rsx:Inverse", "Inverse")
    rule = _rule(
      "rule_inv",
      "el_inv",
      "$Inverse = (1 / $AssetsCurrent)",
      [("Inverse", "rsx:Inverse"), ("AssetsCurrent", "rs-gaap:AssetsCurrent")],
    )
    response, _ = self._run(target, rule, [_scalar_one(EL_AC), _first((100.0, None))])
    (skip,) = response.skipped
    assert "a plain number divided by an amount in USD has no single unit" in (
      skip.reason
    )

  def test_a_literal_scales_a_metric_without_changing_its_unit(self) -> None:
    target = _element("el_half", "rsx:HalfAssets", "Half of Current Assets")
    rule = _rule(
      "rule_half",
      "el_half",
      "$HalfAssets = ($AssetsCurrent / 2)",
      [("HalfAssets", "rsx:HalfAssets"), ("AssetsCurrent", "rs-gaap:AssetsCurrent")],
    )
    response, _ = self._run(
      target, rule, [_scalar_one(EL_AC), _first((100.0, None), unit="EUR")]
    )
    assert response.computed[0].unit == "EUR"
