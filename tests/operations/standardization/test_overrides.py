"""Mapping fixes and adjustments: how a statement is read with them, how the
totals judge them, and how a batch of them is kept."""

import dataclasses
from datetime import UTC, datetime

import pytest

from robosystems.operations.standardization import ReportLine
from robosystems.operations.standardization.layers import (
  AdjustmentRecord,
  Fixes,
  OverrideRecord,
  read_fixes,
  write_batch,
)
from robosystems.operations.standardization.overrides import (
  adjusted,
  applies,
  carried,
  judge,
  sound,
  statuses,
)
from robosystems.operations.standardization.place import place
from robosystems.operations.standardization.rollup import FAILS, HOLDS, rollup
from robosystems.operations.standardization.styles import load_style
from robosystems.operations.standardization.types import Adjustment, Override
from robosystems.taxonomy.scripts.propose_single_fixes import (
  candidates,
  propose,
  turned_together,
)

pytestmark = pytest.mark.unit

NET = "us-gaap:NetIncomeLoss"
MINORITY = "us-gaap:NetIncomeLossAttributableToNoncontrollingInterest"
PROFIT = "us-gaap:ProfitLoss"
WITH_NCI = (
  "us-gaap:IncomeLossFromContinuingOperationsIncludingPortionAttributableTo"
  "NoncontrollingInterest"
)
PRETAX = (
  "us-gaap:IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItems"
  "NoncontrollingInterest"
)
DISCONTINUED = "us-gaap:IncomeLossFromDiscontinuedOperationsNetOfTax"
CONTINUING_TO_PARENT = "us-gaap:IncomeLossFromContinuingOperations"
DISCONTINUED_TO_PARENT = (
  "us-gaap:IncomeLossFromDiscontinuedOperationsNetOfTaxAttributableToReportingEntity"
)
CURRENT = "us-gaap:AssetsCurrent"


def line(
  name: str,
  value: float,
  parent: str | None = None,
  statement: str = "income",
  weight: float = 1.0,
) -> ReportLine:
  return ReportLine(
    name=name,
    label=name,
    statement=statement,
    value=value,
    calc_parent=parent,
    calc_weight=weight,
  )


def income(minority: float = 14.1) -> list[ReportLine]:
  """Net income summed from its parts, then two of them stated again as the
  parent's share, adding into nothing."""
  return [
    line(PRETAX, 150.4, WITH_NCI),
    line("us-gaap:IncomeTaxExpenseBenefit", 30.5, WITH_NCI, weight=-1.0),
    line(WITH_NCI, 119.9, PROFIT),
    line(DISCONTINUED, -21.2, PROFIT),
    line(PROFIT, 98.7, NET),
    line(
      "us-gaap:NetIncomeLossAttributableToNoncontrollingInterest",
      minority,
      NET,
      weight=-1.0,
    ),
    line(NET, 84.6),
    line(CONTINUING_TO_PARENT, 105.8),
    line(DISCONTINUED_TO_PARENT, -21.2),
  ]


def current_assets(inventory: float = 10.3) -> list[ReportLine]:
  return [
    line(CURRENT, 30.7, statement="balance"),
    line("us-gaap:InventoryNet", inventory, CURRENT, "balance"),
    line("us-gaap:PrepaidExpenseCurrent", 20.4, CURRENT, "balance"),
  ]


@pytest.fixture(scope="module")
def style():
  return load_style("CorporateFiler")


class TestAFigureStatedAgainOutsideTheSums:
  def test_it_carries_nothing_and_stands_for_no_total(self, style):
    lines = income()
    out = place(lines, style)
    assert out[CONTINUING_TO_PARENT].how == "outside the sums"
    assert out[DISCONTINUED_TO_PARENT].how == "outside the sums"
    assert not out[CONTINUING_TO_PARENT].carries_value
    checks = {c.total: c.status for c in rollup(lines, out, style).checks}
    assert checks["rs-gaap:NetIncomeLoss"] == HOLDS

  def test_it_is_kept_where_the_filers_own_sum_is_not_whole(self, style):
    # The parts no longer come to the total: a line with no link may be the
    # part that was left out, so it is not set aside.
    out = place(income(minority=4.1), style)
    assert out[DISCONTINUED_TO_PARENT].how != "outside the sums"

  def test_a_total_nothing_else_supplies_is_still_the_total(self, style):
    operating = "us-gaap:OperatingIncomeLoss"
    lines = [
      line("us-gaap:Revenues", 100.6),
      line(operating, -40.3),
      line(
        "us-gaap:SellingGeneralAndAdministrativeExpense", 40.3, operating, weight=-1.0
      ),
    ]
    out = place(lines, style)
    assert (out["us-gaap:Revenues"].row, out["us-gaap:Revenues"].how) == (
      "rs-gaap:Revenues",
      "total",
    )


class TestMappingFixes:
  def test_a_line_read_as_carrying_nothing_goes_nowhere(self, style):
    lines = current_assets()
    out = place(lines, style, overrides=[Override("us-gaap:InventoryNet", "no value")])
    inventory = out["us-gaap:InventoryNet"]
    assert (inventory.row, inventory.how, inventory.overridden) == (
      None,
      "set aside",
      True,
    )

  def test_a_line_read_as_a_row_is_placed_as_if_it_carried_the_name(self, style):
    lines = [*current_assets(), line("exf:Depots", 5.5, CURRENT, "balance")]
    out = place(
      lines, style, overrides=[Override("exf:Depots", "is", "rs-gaap:InventoryNet")]
    )
    assert (out["exf:Depots"].row, out["exf:Depots"].how) == (
      "rs-gaap:InventoryNet",
      "name",
    )

  def test_a_line_read_as_not_what_its_name_says_is_placed_without_it(self, style):
    lines = current_assets()
    out = place(lines, style, overrides=[Override("us-gaap:InventoryNet", "is not")])
    assert (out["us-gaap:InventoryNet"].row, out["us-gaap:InventoryNet"].how) == (
      "rs-gaap:OtherAssetsCurrent",
      "other",
    )

  def test_a_line_read_as_a_total_is_the_total_whatever_sits_beside_it(self, style):
    # Code reads a line with a total's name and no parts, beside a line of
    # that total, as what is left of it. A fix that says it is the total wins.
    pretax = PRETAX
    nonoperating = "us-gaap:NonoperatingIncomeExpense"
    lines = [
      line("us-gaap:OperatingIncomeLoss", 100.6, pretax),
      line("us-gaap:InterestExpenseNonoperating", 10.2, pretax, weight=-1.0),
      line(nonoperating, 2.1, pretax),
      line(pretax, 92.5),
    ]
    assert place(lines, style)[nonoperating].how == "other"
    fix = Override(nonoperating, "is", "rs-gaap:NonoperatingIncomeExpense")
    fixed = place(lines, style, overrides=[fix])[nonoperating]
    assert (fixed.row, fixed.how) == ("rs-gaap:NonoperatingIncomeExpense", "total")

  def test_a_fix_the_statement_cannot_take_is_ignored(self, style):
    lines = current_assets()
    plain = place(lines, style)
    fixes = [
      Override("exf:NoSuchLine", "no value"),
      Override("us-gaap:InventoryNet", "is", "rs-gaap:NoSuchRow"),
    ]
    assert place(lines, style, overrides=fixes) == plain


class TestAdjustments:
  def test_a_restated_line_replaces_the_filed_one_and_says_so(self):
    lines = current_assets(inventory=-10.3)
    out = adjusted(lines, [Adjustment("sign", "us-gaap:InventoryNet", factor=-1.0)])
    assert [(ln.value, ln.adjusted) for ln in out] == [
      (30.7, None),
      (10.3, "sign"),
      (20.4, None),
    ]
    assert lines[1].value == -10.3  # what was filed is untouched

  def test_an_added_line_adds_into_the_line_it_names(self):
    out = adjusted(
      current_assets(inventory=4.1),
      [Adjustment("missing part", "added:Missing", amount=6.2, parent=CURRENT)],
    )
    added = next(ln for ln in out if ln.name == "added:Missing")
    assert (added.value, added.calc_parent, added.adjusted, added.statement) == (
      6.2,
      CURRENT,
      "missing part",
      "balance",
    )

  def test_an_adjustment_the_statement_cannot_take_is_left_out(self):
    lines = current_assets()
    out = adjusted(
      lines,
      [
        Adjustment("sign", "exf:NoSuchLine", factor=-1.0),
        Adjustment("missing part", "added:X", amount=1.0, parent="exf:NoSuchLine"),
        Adjustment("missing part", CURRENT, amount=1.0, parent=CURRENT),
      ],
    )
    assert out == lines


class TestTheTotalsJudge:
  def test_a_sign_that_makes_the_total_hold_is_accepted(self, style):
    lines = current_assets(inventory=-10.3)
    assert statuses(lines, style) == {"rs-gaap:AssetsCurrent": FAILS}
    verdict = judge(
      lines,
      style,
      adjustments=[Adjustment("sign", "us-gaap:InventoryNet", factor=-1.0)],
    )
    assert verdict.fixed == ("rs-gaap:AssetsCurrent",) and verdict.clean

  def test_a_fix_that_fixes_nothing_is_not_accepted(self, style):
    verdict = judge(
      current_assets(), style, overrides=[Override("us-gaap:InventoryNet", "is not")]
    )
    assert not verdict.fixed and not verdict.accepted

  def test_a_fix_that_breaks_a_total_that_held_is_not_accepted(self, style):
    verdict = judge(
      current_assets(), style, overrides=[Override("us-gaap:InventoryNet", "no value")]
    )
    assert verdict.broken == ("rs-gaap:AssetsCurrent",) and not verdict.accepted

  def test_reading_a_failing_total_as_no_total_does_not_fix_it(self, style):
    lines = current_assets(inventory=-10.3)
    verdict = judge(lines, style, overrides=[Override(CURRENT, "no value")])
    assert verdict.dropped == ("rs-gaap:AssetsCurrent",) and not verdict.accepted

  def test_a_fix_is_judged_on_top_of_the_ones_already_kept(self, style):
    lines = current_assets(inventory=-10.3)
    kept = Adjustment("sign", "us-gaap:InventoryNet", factor=-1.0)
    more = Override("us-gaap:PrepaidExpenseCurrent", "is not")
    verdict = judge(lines, style, overrides=[more], standing=((), (kept,)))
    # The total already holds with what was kept, so there is nothing to fix.
    assert not verdict.fixed and not verdict.failing and not verdict.accepted


class TestTheSingleMoveSearch:
  def test_the_one_move_that_makes_the_statement_add_up_is_proposed(self, style):
    accepted, rejected = propose(current_assets(inventory=-10.3), style)
    assert accepted == [Adjustment("sign", "us-gaap:InventoryNet", factor=-1.0)]
    assert rejected == []

  def test_a_statement_that_adds_up_gets_no_proposal(self, style):
    assert propose(current_assets(), style) == ([], [])

  def test_two_moves_that_both_work_are_both_left_for_a_reader(self, style):
    # Either line could be the one stated twice: dropping each makes it foot.
    lines = [
      line(CURRENT, 10.3, statement="balance"),
      line("us-gaap:InventoryNet", 10.3, CURRENT, "balance"),
      line("us-gaap:PrepaidExpenseCurrent", 10.3, CURRENT, "balance"),
    ]
    accepted, rejected = propose(lines, style)
    assert accepted == [] and len(rejected) == 2


class TestBatches:
  def records(self, move: Override, accepted: bool = True) -> list[OverrideRecord]:
    return [
      OverrideRecord("0001-26-000001", "balance", move, "rule:test", accepted=accepted)
    ]

  def test_a_batch_is_read_back_as_the_fixes_for_each_statement(self, tmp_path):
    fix = Override("us-gaap:InventoryNet", "is", "rs-gaap:InventoryNet")
    sign = Adjustment("sign", "us-gaap:InventoryNet", factor=-1.0)
    written = write_batch(
      tmp_path,
      "first",
      "CorporateFiler",
      self.records(fix),
      [AdjustmentRecord("0001-26-000001", "balance", sign, "rule:test")],
    )
    assert [path.name for path in written] == ["first.parquet", "first.parquet"]
    assert read_fixes(tmp_path, "CorporateFiler") == {
      ("0001-26-000001", "balance"): Fixes((fix,), (sign,))
    }
    assert read_fixes(tmp_path, "BankFiler") == {}

  def test_the_later_batch_wins_and_a_rejected_row_is_never_applied(self, tmp_path):
    early = datetime(2026, 1, 1, tzinfo=UTC)
    late = datetime(2026, 1, 2, tzinfo=UTC)
    name = "us-gaap:InventoryNet"
    write_batch(
      tmp_path,
      "a",
      "CorporateFiler",
      self.records(Override(name, "no value")),
      written_at=early,
    )
    write_batch(
      tmp_path,
      "b",
      "CorporateFiler",
      self.records(Override(name, "is not")),
      written_at=late,
    )
    write_batch(
      tmp_path,
      "c",
      "CorporateFiler",
      self.records(Override(name, "no value"), accepted=False),
      written_at=datetime(2026, 1, 3, tzinfo=UTC),
    )
    fixes = read_fixes(tmp_path, "CorporateFiler")[("0001-26-000001", "balance")]
    assert fixes.overrides == (Override(name, "is not"),)

  def test_a_batch_is_never_written_over(self, tmp_path):
    records = self.records(Override("us-gaap:InventoryNet", "no value"))
    write_batch(tmp_path, "a", "CorporateFiler", records)
    with pytest.raises(FileExistsError):
      write_batch(tmp_path, "a", "CorporateFiler", records)

  def test_a_name_taken_in_either_table_is_refused_before_anything_is_written(
    self, tmp_path
  ):
    sign = Adjustment("sign", "us-gaap:InventoryNet", factor=-1.0)
    adjustment = [AdjustmentRecord("0001-26-000001", "balance", sign, "rule:test")]
    write_batch(tmp_path, "a", "CorporateFiler", adjustments=adjustment)
    records = self.records(Override("us-gaap:InventoryNet", "no value"))
    with pytest.raises(FileExistsError):
      write_batch(tmp_path, "a", "CorporateFiler", records, adjustment)
    assert not (tmp_path / "overrides").exists()

  def test_a_folder_whose_name_has_pattern_characters_is_read_as_named(self, tmp_path):
    root = tmp_path / "fixes [2026]"
    records = self.records(Override("us-gaap:InventoryNet", "no value"))
    write_batch(root, "a", "CorporateFiler", records)
    assert list(read_fixes(root, "CorporateFiler")) == [("0001-26-000001", "balance")]

  def test_a_folder_with_no_batches_reads_as_no_fixes(self, tmp_path):
    assert read_fixes(tmp_path, "CorporateFiler") == {}


def test_a_restated_line_takes_the_figure_another_fact_states():
  lines = [line("us-gaap:CostOfRevenue", 20_403_246.0), line(NET, 1.0)]
  fix = Adjustment(
    "restated",
    "us-gaap:CostOfRevenue",
    amount=20_403_346.0,
    sources=("us-gaap:CostOfRevenue[x:TypeAxis=x:ProductMember]",),
  )
  read = adjusted(lines, [fix])
  assert read[0].value == 20_403_346.0
  assert read[0].adjusted == "restated"
  assert read[0].derived_from == fix.sources
  # The filed line is not changed.
  assert lines[0].value == 20_403_246.0


def test_a_restated_figure_that_cites_no_fact_is_left_out():
  lines = [line("us-gaap:CostOfRevenue", 20_403_246.0)]
  typed = Adjustment("restated", "us-gaap:CostOfRevenue", amount=20_403_346.0)
  assert adjusted(lines, [typed]) == lines


def test_the_totals_judge_a_restated_line():
  style = load_style("CorporateFiler")
  # Minority interest filed as 4.1; the filing's own breakdown says 14.1.
  fix = Adjustment(
    "restated",
    "us-gaap:NetIncomeLossAttributableToNoncontrollingInterest",
    amount=14.1,
    sources=("us-gaap:NetIncomeLossAttributableToNoncontrollingInterest[a=b]",),
  )
  verdict = judge(income(minority=4.1), style, adjustments=[fix])
  assert verdict.accepted and not verdict.failing


def sheet_with_a_total_under_the_wrong_name() -> list[ReportLine]:
  """Total liabilities filed under the element for noncurrent liabilities."""
  wrong, both = (
    "us-gaap:LiabilitiesNoncurrent",
    "us-gaap:LiabilitiesAndStockholdersEquity",
  )
  current, equity = "us-gaap:LiabilitiesCurrent", "us-gaap:StockholdersEquity"
  return [
    line("us-gaap:AccountsPayableCurrent", 60.0, current, "balance"),
    line(current, 60.0, wrong, "balance"),
    line("us-gaap:LongTermDebtNoncurrent", 115.0, wrong, "balance"),
    line(wrong, 175.0, both, "balance"),
    line("us-gaap:CommonStockValue", 75.0, equity, "balance"),
    line(equity, 75.0, both, "balance"),
    line(both, 250.0, None, "balance"),
  ]


def test_a_total_read_as_another_total_is_not_a_total_read_away():
  style = load_style("CorporateFiler")
  lines = sheet_with_a_total_under_the_wrong_name()
  wrong = "us-gaap:LiabilitiesNoncurrent"
  assert "rs-gaap:LiabilitiesNoncurrent" in statuses(lines, style)
  fix = [Override(wrong, "is", "rs-gaap:Liabilities")]
  after = statuses(lines, style, fix)
  assert after["rs-gaap:Liabilities"] == HOLDS
  assert "rs-gaap:LiabilitiesNoncurrent" not in after
  verdict = judge(lines, style, fix)
  assert verdict.dropped == () and verdict.broken == ()


def test_a_total_read_as_no_total_is_still_read_away():
  style = load_style("CorporateFiler")
  lines = sheet_with_a_total_under_the_wrong_name()
  verdict = judge(lines, style, [Override("us-gaap:LiabilitiesNoncurrent", "is not")])
  assert verdict.dropped == ("rs-gaap:LiabilitiesNoncurrent",)
  assert not verdict.accepted


def test_a_weight_adjustment_turns_the_line_round_and_keeps_its_value():
  style = load_style("CorporateFiler")
  # The minority share added where the filer's own figures take it off.
  lines = [
    dataclasses.replace(found, calc_weight=1.0)
    if found.name == "us-gaap:NetIncomeLossAttributableToNoncontrollingInterest"
    else found
    for found in income()
  ]
  fix = Adjustment(
    "weight",
    "us-gaap:NetIncomeLossAttributableToNoncontrollingInterest",
    factor=-1.0,
  )
  read = adjusted(lines, [fix])
  turned = next(found for found in read if found.name == fix.line)
  assert (turned.value, turned.calc_weight, turned.adjusted) == (14.1, -1.0, "weight")
  assert statuses(lines, style)["rs-gaap:NetIncomeLoss"] == FAILS
  assert judge(lines, style, adjustments=[fix]).accepted


def test_fixes_are_sound_while_the_totals_still_take_them():
  style = load_style("CorporateFiler")
  fix = Adjustment(
    "restated",
    "us-gaap:NetIncomeLossAttributableToNoncontrollingInterest",
    amount=14.1,
    sources=("us-gaap:NetIncomeLossAttributableToNoncontrollingInterest[a=b]",),
  )
  # Needed where the line is filed as 4.1.
  assert sound(income(minority=4.1), style, adjustments=[fix])
  # Not where the line already reads 14.1: the fix has nothing left to do,
  # and a statement nobody has to correct has no corrected reading.
  assert not sound(income(), style, adjustments=[fix])
  # Not where the statement holds and the fix would break it.
  wrong = dataclasses.replace(fix, amount=4.1)
  assert not sound(income(), style, adjustments=[wrong])


def test_an_added_amount_sized_for_a_gap_that_has_narrowed_is_set_aside():
  style = load_style("CorporateFiler")
  # Net income 10 short of its parts, and an amount added to close it.
  plug = Adjustment("does not foot", "x:NotFooting", amount=-10.0, parent=NET)
  assert sound(income(minority=4.1), style, adjustments=[plug])
  # The reader now finds half of it: the same amount would overshoot.
  assert not sound(income(minority=9.1), style, adjustments=[plug])


def test_half_of_a_set_is_not_applied_without_the_other_half():
  style = load_style("CorporateFiler")
  needed = Adjustment("restated", MINORITY, amount=14.1, sources=(f"{MINORITY}[a=b]",))
  gone = Adjustment("sign", "us-gaap:ALineTheReportNoLongerHas", factor=-1.0)
  lines = income(minority=4.1)
  assert sound(lines, style, adjustments=[needed])
  assert not applies(lines, style, adjustments=[needed, gone])
  assert not sound(lines, style, adjustments=[needed, gone])
  # A row the style does not have is the same.
  nowhere = Override(MINORITY, "is", "rs-gaap:NoSuchRow")
  assert not applies(lines, style, [nowhere])


def test_a_total_made_to_hold_with_a_line_from_one_that_held_is_not_accepted():
  style = load_style("CorporateFiler")
  current, later = "us-gaap:LiabilitiesCurrent", "us-gaap:LiabilitiesNoncurrent"
  lines = [
    line("us-gaap:AccountsPayableCurrent", 40.0, current, "balance"),
    line("us-gaap:AccruedLiabilitiesCurrent", 20.0, current, "balance"),
    line(current, 60.0, "us-gaap:Liabilities", "balance"),
    line("us-gaap:LongTermDebtNoncurrent", 100.0, later, "balance"),
    # 20 more than its one part: the accrual would fill it exactly.
    line(later, 120.0, "us-gaap:Liabilities", "balance"),
    line("us-gaap:Liabilities", 180.0, statement="balance"),
  ]
  move = Override(
    "us-gaap:AccruedLiabilitiesCurrent", "is", "rs-gaap:OtherLiabilitiesNoncurrent"
  )
  verdict = judge(lines, style, [move])
  assert verdict.fixed == ("rs-gaap:LiabilitiesNoncurrent",)
  assert verdict.loosened == ("rs-gaap:LiabilitiesCurrent",)
  assert not verdict.accepted and not sound(lines, style, [move])


def turned_round(lines: list[ReportLine]) -> list[ReportLine]:
  """The minority share added where the filer's own figures take it off."""
  return [
    dataclasses.replace(found, calc_weight=1.0) if found.name == MINORITY else found
    for found in lines
  ]


def test_a_fix_is_carried_to_another_period_where_its_totals_take_it():
  style = load_style("CorporateFiler")
  fix = Adjustment("weight", MINORITY, factor=-1.0)
  # The same mistake a year earlier, with other figures.
  earlier = turned_round(income())
  assert carried(earlier, style, adjustments=[fix]) == ([], [fix])


def test_a_fix_is_not_carried_where_the_statement_has_no_need_of_it():
  style = load_style("CorporateFiler")
  fix = Adjustment("weight", MINORITY, factor=-1.0)
  # A year in which the filer had it right: the fix would break the total.
  assert carried(income(), style, adjustments=[fix]) == ([], [])


def test_a_fix_that_carries_an_amount_is_never_carried():
  style = load_style("CorporateFiler")
  fix = Adjustment("restated", MINORITY, amount=14.1, sources=(f"{MINORITY}[a=b]",))
  assert carried(income(minority=4.1), style, adjustments=[fix]) == ([], [])


def test_a_fix_for_a_line_the_statement_lacks_is_not_carried():
  style = load_style("CorporateFiler")
  fix = Adjustment("weight", "acme:NoSuchLine", factor=-1.0)
  assert carried(turned_round(income()), style, adjustments=[fix]) == ([], [])


def test_of_several_fixes_the_ones_that_apply_are_carried():
  style = load_style("CorporateFiler")
  needed = Adjustment("weight", MINORITY, factor=-1.0)
  # Right for the year it was found in, wrong for this one.
  harmful = Adjustment("sign", "us-gaap:IncomeTaxExpenseBenefit", factor=-1.0)
  kept = carried(turned_round(income()), style, adjustments=[needed, harmful])
  assert kept == ([], [needed])


def test_the_search_tries_a_weight_where_a_lines_value_is_stated_elsewhere():
  lines = turned_round(income())
  kinds = lambda moves: {  # noqa: E731
    fix.type for fix in moves if isinstance(fix, Adjustment) and fix.line == MINORITY
  }
  # With nothing else to go by, the line's sign is what can be flipped.
  assert kinds(candidates(lines)) == {"sign"}
  # Stated with the same value on another statement, its value is right,
  # so how it adds in is tried too.
  assert kinds(candidates(lines, {MINORITY: {14.1}})) == {"sign", "weight"}
  # A different value elsewhere says nothing.
  assert kinds(candidates(lines, {MINORITY: {9.0}})) == {"sign"}


OPERATING_CASH = "us-gaap:NetCashProvidedByUsedInOperatingActivities"


def cash(*, prepaid: float, payables: float, total: float) -> list[ReportLine]:
  """Operating cash from net income and two changes, one the filer subtracts."""
  changes = "us-gaap:IncreaseDecreaseIn"
  return [
    line("us-gaap:NetIncomeLoss", 1_003.0, OPERATING_CASH, "cashflow"),
    line(changes + "PrepaidExpense", prepaid, OPERATING_CASH, "cashflow", -1.0),
    line(changes + "AccountsPayable", payables, OPERATING_CASH, "cashflow"),
    line(OPERATING_CASH, total, None, "cashflow"),
  ]


def test_several_lines_turned_round_together_make_the_sum_whole():
  # Both changes tagged with the sign printed on the face: the total is off
  # by exactly twice the two of them, and by twice no other set.
  lines = cash(prepaid=-71.0, payables=-123.0, total=1_055.0)
  found = turned_together(lines)
  assert sorted((fix.type, fix.line.rsplit(":", 1)[-1]) for fix in found) == [
    ("sign", "IncreaseDecreaseInAccountsPayable"),
    ("sign", "IncreaseDecreaseInPrepaidExpense"),
  ]
  style = load_style("CorporateFiler")
  accepted, rejected = propose(lines, style)
  assert len(accepted) == 2 and not rejected
  assert judge(lines, style, [], accepted).clean


def test_a_sum_that_is_whole_turns_nothing_round():
  assert turned_together(cash(prepaid=71.0, payables=123.0, total=1_055.0)) == []


def test_two_sets_that_would_each_do_turn_nothing_round():
  # Two lines of the same amount: either one explains the total.
  lines = [
    line("us-gaap:NetIncomeLoss", 100.0, OPERATING_CASH, "cashflow"),
    line("us-gaap:IncreaseDecreaseInPrepaidExpense", 7.0, OPERATING_CASH, "cashflow"),
    line("us-gaap:IncreaseDecreaseInAccountsPayable", 7.0, OPERATING_CASH, "cashflow"),
    line(OPERATING_CASH, 100.0, None, "cashflow"),
  ]
  assert turned_together(lines) == []


def test_a_line_turned_round_keeps_its_value_where_it_is_stated_elsewhere():
  lines = cash(prepaid=-71.0, payables=-123.0, total=1_055.0)
  found = turned_together(
    lines, {"us-gaap:IncreaseDecreaseInAccountsPayable": {-123.0}}
  )
  kinds = {fix.line.rsplit(":", 1)[-1]: fix.type for fix in found}
  assert kinds == {
    "IncreaseDecreaseInAccountsPayable": "weight",
    "IncreaseDecreaseInPrepaidExpense": "sign",
  }


def test_a_fix_that_gives_a_total_a_value_is_carried():
  style = load_style("CorporateFiler")
  # A line of the filer's own beside revenue keeps revenue from being
  # derived; said to be other operating income, revenue has a value.
  operating = "us-gaap:OperatingIncomeLoss"
  lines = [
    line(
      "us-gaap:RevenueFromContractWithCustomerExcludingAssessedTax", 500.0, operating
    ),
    line("acme:LicenceAndOther", 10.0, operating),
    line(
      "us-gaap:SellingGeneralAndAdministrativeExpense", 120.0, operating, weight=-1.0
    ),
    line(operating, 390.0, NET),
    line(NET, 390.0),
  ]
  fix = Override("acme:LicenceAndOther", "is", "rs-gaap:OtherOperatingIncomeExpenseNet")
  assert carried(lines, style, [fix]) == ([fix], [])
  # A fix that changes nothing is not carried.
  idle = Override("us-gaap:SellingGeneralAndAdministrativeExpense", "is not")
  assert carried(lines, style, [idle])[0] != [idle]
