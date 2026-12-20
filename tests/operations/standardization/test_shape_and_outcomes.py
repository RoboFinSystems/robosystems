"""A report's shape, the three outcomes of a total, and the filer package's names."""

import json

import pytest

from robosystems.operations.standardization import ReportLine
from robosystems.operations.standardization.place import place
from robosystems.operations.standardization.rollup import rollup
from robosystems.operations.standardization.shape import shape_of
from robosystems.operations.standardization.styles import load_style
from robosystems.taxonomy.discovery import FRAMEWORKS_DIR

pytestmark = pytest.mark.unit

PACKAGES = FRAMEWORKS_DIR / "rs-gaap" / "packages"


def face(*names: str) -> list[ReportLine]:
  return [
    ReportLine(name=f"us-gaap:{n}", label=n, statement="balance", value=1.0)
    for n in names
  ]


class TestShape:
  def test_current_assets_mark_a_corporate_report(self):
    assert shape_of(face("AssetsCurrent", "Assets")) == "corporate"

  def test_a_trust_account_marks_a_blank_check_company_first(self):
    assert (
      shape_of(face("AssetsCurrent", "AssetsHeldInTrustNoncurrent")) == "blank_check"
    )

  def test_a_security_deposit_does_not_make_a_bank(self):
    assert shape_of(face("AssetsCurrent", "DepositsAssetsNoncurrent")) == "corporate"
    assert shape_of(face("Deposits", "Assets")) == "bank"

  def test_no_marker_is_unclassified(self):
    assert shape_of(face("Assets", "Liabilities")) == "unclassified"


def income(name: str, value: float, parent: str | None = None, weight: float = 1.0):
  return ReportLine(
    name=f"us-gaap:{name}",
    label=name,
    statement="income",
    value=value,
    calc_parent=f"us-gaap:{parent}" if parent else None,
    calc_weight=weight,
  )


class TestOutcomes:
  def test_a_line_the_filer_adds_into_another_total_is_a_reclassification(self):
    # The filer counts a gain on a sale inside operating income; the style's
    # row for it is non-operating.
    lines = [
      income("OperatingIncomeLoss", 71.0),
      income("GrossProfit", 103.0, "OperatingIncomeLoss"),
      income("GeneralAndAdministrativeExpense", 42.0, "OperatingIncomeLoss", -1.0),
      income("GainLossOnSaleOfPropertyPlantEquipment", 10.0, "OperatingIncomeLoss"),
    ]
    style = load_style()
    (check,) = rollup(lines, place(lines, style), style).checks
    assert (check.reported, check.computed) == (71.0, 61.0)
    assert check.status == "differs by reclassification"
    assert check.reclassified == (
      ("us-gaap:GainLossOnSaleOfPropertyPlantEquipment", 10.0),
    )

  def test_a_line_with_no_row_is_a_failure_and_never_a_reclassification(self):
    lines = [
      income("NetIncomeLoss", 71.0),
      income("IncomeLossFromContinuingOperations", 61.0, "NetIncomeLoss"),
      ReportLine(
        name="exf:SomethingElse",
        label="Something else",
        statement="income",
        value=10.0,
        calc_parent="us-gaap:NetIncomeLoss",
      ),
    ]
    style = load_style()
    checks = rollup(lines, place(lines, style), style).checks
    assert [c.status for c in checks if c.total == "rs-gaap:NetIncomeLoss"] == ["fails"]


class TestFilerPackageNames:
  """Graduating a filer style into rs-gaap has to be a copy: the names it
  declares must not collide with, or stray from, the library's."""

  @staticmethod
  def _graph(package: str) -> list[dict]:
    path = PACKAGES / package / "v1" / "taxonomy.jsonld"
    return json.loads(path.read_text())["@graph"]

  def test_it_declares_no_name_the_library_already_has(self):
    library = {
      n["@id"] for n in self._graph("rs-gaap") if n.get("@type") == "rs:Element"
    }
    declared = [
      n["@id"]
      for n in self._graph("rs-gaap-filer-styles")
      if n.get("@type") == "rs:Element"
    ]
    assert declared and len(declared) == len(set(declared))
    assert not set(declared) & library

  def test_every_row_is_a_library_concept_or_one_it_declares(self):
    library = {
      n["@id"] for n in self._graph("rs-gaap") if n.get("@type") == "rs:Element"
    }
    graph = self._graph("rs-gaap-filer-styles")
    declared = {n["@id"] for n in graph if n.get("@type") == "rs:Element"}
    ends = {
      n[end]["@id"]
      for n in graph
      if n.get("@type") == "rs:Association"
      for end in ("from", "to")
    }
    assert ends <= library | declared

  def test_every_concept_it_declares_is_a_row_a_heading_or_anchored_to_a_row(self):
    graph = self._graph("rs-gaap-filer-styles")
    declared = {n["@id"] for n in graph if n.get("@type") == "rs:Element"}
    rows = {
      n[end]["@id"]
      for n in graph
      if n.get("associationType") == "presentation"
      for end in ("from", "to")
    }
    anchors = [
      n for n in graph if str(n.get("arcrole", "")).endswith("/placement-breakdown")
    ]
    assert anchors and all(n["from"]["@id"] in rows for n in anchors)
    assert declared <= rows | {n["to"]["@id"] for n in anchors}

  def test_a_name_a_style_anchors_lands_on_the_row_not_in_what_is_left(self):
    style = load_style("CorporateFiler")
    assert style.row_for("us-gaap:LongTermDebt", "balance") == (
      "rs-gaap:LongTermDebtNoncurrent",
      False,
    )
    assert style.row_for("us-gaap:AmortizationOfIntangibleAssets", "income") == (
      "rs-gaap:DepreciationAndAmortization",
      False,
    )
    assert style.row_for("us-gaap:RepaymentsOfBankDebt", "cashflow") == (
      "rs-gaap:RepaymentsOfDebt",
      False,
    )


class TestReviewFindings:
  def test_an_empty_statement_rolls_up_to_nothing(self):
    assert rollup([], {}, load_style()).checks == ()

  def test_one_figure_stated_to_the_dollar_does_not_set_the_unit(self):
    from robosystems.operations.standardization.rollup import rounding

    thousands = [float(n) * 1000 for n in range(1, 30)]
    assert rounding(thousands) == 1000.0
    assert rounding([*thousands, 1234.0]) == 1000.0
    assert rounding([1234.0, 5678.0]) == 1.0

  def test_a_line_the_model_did_not_answer_is_unsettled(self):
    from robosystems.operations.standardization import Answer, resolve

    lines = [
      ReportLine(name="a", label="a", statement="balance", value=1.0),
      ReportLine(name="b", label="b", statement="balance", value=1.0),
    ]
    out = resolve(lines, {"a": Answer("Cash", 0.9, 0.9)}, additive=True)
    assert out["a"].target_line == "Cash"
    assert not out["b"].settled

  def test_the_roll_up_draft_names_only_rows_of_the_default_style(self):
    path = FRAMEWORKS_DIR.parent / "benchmarks" / "investor" / "default_rollup.json"
    draft = json.loads(path.read_text())
    style = load_style()
    for statement in ("income", "balance", "cashflow"):
      rows = {row.rsplit(":", 1)[-1] for row in style.rows[statement]}
      named = {row for listed in draft[statement].values() for row in listed}
      assert named <= rows, (statement, sorted(named - rows))

  def test_a_name_filers_answers_agree_on_is_anchored_to_that_row(self):
    style = load_style("CorporateFiler")
    assert style.row_for("us-gaap:RestructuringCosts", "income") == (
      "rs-gaap:RestructuringCharges",
      False,
    )
    assert style.row_for("us-gaap:DeferredIncomeCurrent", "balance") == (
      "rs-gaap:DeferredRevenueCurrent",
      False,
    )
