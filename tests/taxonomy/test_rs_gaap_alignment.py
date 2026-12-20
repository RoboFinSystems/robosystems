"""The rs-gaap Style networks after the 2026-11-30 alignment.

The cash flow's indirect lines come from balance sheet changes through
``derivation`` arcs: ``sum of weight * (balance at end - balance at opening)`` on
natural-sign balances (``cash_flow._derive_cash_flow_facts``). Two rows that
move the same cash flow line in opposite directions need opposite weights.
"""

from __future__ import annotations

import json
from collections import defaultdict

import pytest

from robosystems.taxonomy.discovery import framework_root

PACKAGES = framework_root("rs-gaap") / "packages"
PRES_ROLE = "https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-presentation/"
BALANCE_SHEETS = ("BS-classified", "BS-classified-PART", "BS-classified-LLC")
CASH_FLOWS = ("CashFlow-indirect", "CashFlow-indirect-PART", "CashFlow-indirect-LLC")


def _graph(package: str) -> list[dict]:
  return json.loads((PACKAGES / package / "v1" / "taxonomy.jsonld").read_text())[
    "@graph"
  ]


def _qname(ref: str | dict) -> str:
  return ref["@id"] if isinstance(ref, dict) else ref


@pytest.fixture(scope="module")
def derivations() -> dict[tuple[str, str], float]:
  return {
    (_qname(a["from"]), _qname(a["to"])): float(a["weight"])
    for a in _graph("rs-gaap-calculations")
    if a.get("associationType") == "derivation"
  }


@pytest.fixture(scope="module")
def network_rows() -> dict[str, set[str]]:
  rows: dict[str, set[str]] = defaultdict(set)
  for a in _graph("rs-gaap-presentation"):
    role = a.get("role") or ""
    if role.startswith(PRES_ROLE):
      rows[role.removeprefix(PRES_ROLE)] |= {_qname(a["from"]), _qname(a["to"])}
  return rows


def test_deferred_tax_asset_and_liability_move_the_line_oppositely(derivations):
  line = "rs-gaap:DeferredIncomeTaxExpenseBenefit"
  assert derivations[(line, "rs-gaap:DeferredIncomeTaxLiabilitiesNet")] == 1.0
  # A rising asset is a deferred tax benefit: it raised net income, not cash.
  assert derivations[(line, "rs-gaap:DeferredIncomeTaxAssetsNet")] == -1.0


def test_both_operating_lease_liabilities_feed_the_lease_line_alike(derivations):
  line = "rs-gaap:IncreaseDecreaseInOperatingLeaseLiability"
  assert derivations[(line, "rs-gaap:OperatingLeaseLiabilityNoncurrent")] == 1.0
  assert derivations[(line, "rs-gaap:OperatingLeaseLiabilityCurrent")] == 1.0


@pytest.mark.parametrize("network", BALANCE_SHEETS)
def test_every_balance_sheet_presents_the_lease_and_tax_rows(network, network_rows):
  assert {
    "rs-gaap:OperatingLeaseLiabilityCurrent",
    "rs-gaap:DeferredIncomeTaxAssetsNet",
  } <= network_rows[network]


@pytest.mark.parametrize("network", CASH_FLOWS)
def test_every_cash_flow_presents_the_added_lines(network, network_rows):
  assert {
    "rs-gaap:ProceedsFromStockOptionsExercised",
    "rs-gaap:PaymentsRelatedToTaxWithholdingForShareBasedCompensation",
    "rs-gaap:PaymentsOfDebtIssuanceCosts",
    "rs-gaap:ProceedsFromPaymentsForOtherFinancingActivities",
    "rs-gaap:PaymentsForProceedsFromOtherInvestingActivities",
  } <= network_rows[network]


# -- rs-gaap-placements: the home of each concept no Style presents ---------

PLACEMENT_KINDS = {
  f"https://robosystems.ai/arcrole/placement-{kind}"
  for kind in ("option", "breakdown", "section")
}
SECTION_SUBTOTALS = {
  "rs-gaap:NetCashProvidedByUsedInFinancingActivities",
  "rs-gaap:NetCashProvidedByUsedInInvestingActivities",
  "rs-gaap:NetCashProvidedByUsedInOperatingActivities",
  "rs-gaap:OperatingExpenses",
}


OTHER_ROW = "https://robosystems.ai/arcrole/placement-other"


@pytest.fixture(scope="module")
def placements() -> list[dict]:
  """Where each unpresented concept goes: the option, breakdown and section arcs."""
  return [a for a in _graph("rs-gaap-placements") if a["arcrole"] != OTHER_ROW]


@pytest.fixture(scope="module")
def other_rows() -> list[dict]:
  """The row that takes what a total's named rows do not."""
  return [a for a in _graph("rs-gaap-placements") if a["arcrole"] == OTHER_ROW]


def test_placements_are_not_seeded() -> None:
  manifest = json.loads((framework_root("rs-gaap") / "v1.json").read_text())
  standards = {p["standard"] for p in manifest["packages"]}
  assert "rs-gaap-placements" not in standards


def test_each_concept_is_placed_once_by_a_placement_arc(placements) -> None:
  targets = [_qname(a["to"]) for a in placements]
  assert len(targets) == len(set(targets))
  assert {a["arcrole"] for a in placements} <= PLACEMENT_KINDS
  assert {a["associationType"] for a in placements} == {"definition"}


def test_every_anchor_is_a_style_row_or_a_section_subtotal(
  placements, network_rows
) -> None:
  style_rows = set().union(*network_rows.values())
  anchors = {_qname(a["from"]) for a in placements}
  assert anchors <= style_rows | SECTION_SUBTOTALS


def test_no_style_row_is_also_placed(placements, network_rows) -> None:
  style_rows = set().union(*network_rows.values())
  assert not {_qname(a["to"]) for a in placements} & style_rows


def test_a_total_has_at_most_one_other_row(other_rows) -> None:
  totals = [(a["role"], _qname(a["from"])) for a in other_rows]
  assert other_rows and len(totals) == len(set(totals))
  assert {a["associationType"] for a in other_rows} == {"definition"}


def test_an_other_row_is_a_row_wherever_its_total_is(other_rows, network_rows) -> None:
  for arc in other_rows:
    total, row = _qname(arc["from"]), _qname(arc["to"])
    with_total = [rows for rows in network_rows.values() if total in rows]
    assert with_total, total
    assert all(row in rows for rows in with_total), (total, row)
