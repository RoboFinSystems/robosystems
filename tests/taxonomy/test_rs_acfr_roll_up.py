"""The rs-acfr roll-up: a subtotal a report states is kept, one it does not
state is derived from its lines, and one whose lines are not all placed is
left blank."""

from __future__ import annotations

import importlib.util
import sys
from datetime import date

import pytest
from xbrlkit.deserialize.holon import from_holon_json
from xbrlkit.model import (
  Arc,
  Concept,
  DimQualifier,
  EntityIdentity,
  FilingMeta,
  Network,
  Period,
  Unit,
  XbrlFact,
  XbrlModel,
)
from xbrlkit.serialize.holon import to_holon

from robosystems.taxonomy.discovery import FRAMEWORKS_DIR

GASB = "http://gasb.org/gaap/2026/exposure"
OWN = "https://example.invalid/springfield"
END = date(2025, 6, 30)
SUMMATION = "http://www.xbrl.org/2003/arcrole/summation-item"


def _module():
  path = FRAMEWORKS_DIR / "rs-acfr" / "scripts" / "roll_up.py"
  spec = importlib.util.spec_from_file_location("rs_acfr_roll_up", path)
  assert spec and spec.loader
  module = importlib.util.module_from_spec(spec)
  sys.modules[spec.name] = module
  spec.loader.exec_module(module)
  return module


ROLL = _module()
FRAMEWORK = ROLL.load_framework()
NAMESPACES = {"gasb": GASB, "rs-acfr": ROLL.NS, "spr": OWN}


def _report(
  lines: dict[str, float],
  sums: list[tuple[str, str]] | None = None,
  *,
  duration: frozenset[str] = frozenset(),
  member: str = "PrimaryGovernmentIncludingBlendedComponentUnitsMember",
) -> XbrlModel:
  """A one-column report: ``lines`` by qname, ``sums`` as (total, term)."""
  qnames = set(lines) | {q for pair in sums or [] for q in pair}
  concepts = {}
  for qname in qnames:
    prefix, name = qname.split(":")
    concepts[qname] = Concept(
      qname=qname,
      namespace=NAMESPACES[prefix],
      name=name,
      period_type="duration" if qname in duration else "instant",
      is_numeric=True,
      item_type="monetaryItemType",
    )
  for qname in (
    "gasb:FinancialReportingEntityAxis",
    "gasb:BasisOfAccountingAxis",
    f"gasb:{member}",
    "gasb:AccrualBasisMember",
  ):
    concepts[qname] = Concept(
      qname=qname, namespace=GASB, name=qname.split(":")[1], is_abstract=True
    )
  dims = [
    DimQualifier(
      axis_qname="gasb:FinancialReportingEntityAxis", member_qname=f"gasb:{member}"
    ),
    DimQualifier(
      axis_qname="gasb:BasisOfAccountingAxis", member_qname="gasb:AccrualBasisMember"
    ),
  ]
  facts = [
    XbrlFact(
      id=f"f-{n}",
      concept_qname=qname,
      period_id="year" if qname in duration else "end",
      unit_id="usd",
      entity_cik="springfield",
      dims=dims,
      value_str=str(value),
      numeric_value=float(value),
      decimals="-3",
    )
    for n, (qname, value) in enumerate(lines.items())
  ]
  networks = [
    Network(
      role_uri="https://example.invalid/role/statement",
      definition="Statement",
      kind="presentation",
      arcs=[
        Arc(from_qname=next(iter(lines)), to_qname=qname, order=float(n))
        for n, qname in enumerate(list(lines)[1:], start=1)
      ],
    ),
    Network(
      role_uri="https://example.invalid/role/statement",
      definition="Statement",
      kind="calculation",
      arcs=[
        Arc(from_qname=total, to_qname=term, arcrole=SUMMATION, weight=1.0)
        for total, term in sums or []
      ],
    ),
  ]
  return XbrlModel(
    filing=FilingMeta(
      accession="springfield-fy2025",
      cik="springfield",
      form="ACFR",
      report_date=END,
      reporting_style="authored-package",
      taxonomy_namespaces=[GASB, OWN],
    ),
    entity=EntityIdentity(
      cik="springfield", scheme="http://robosystems.ai/entity", name="Springfield"
    ),
    concepts=concepts,
    periods=[
      Period(id="end", period_type="instant", end=END),
      Period(id="year", period_type="duration", start=date(2024, 7, 1), end=END),
    ],
    units=[
      Unit(id="usd", measure="iso4217:USD", uri="http://www.xbrl.org/2003/iso4217#USD")
    ],
    facts=facts,
    networks=networks,
  )


def _roll(model: XbrlModel):
  return ROLL.Report(model, FRAMEWORK).roll_up("primary")


def test_a_stated_subtotal_is_kept_and_an_unstated_one_is_derived():
  result = _roll(
    _report(
      {
        "gasb:Assets": 900_000.0,
        "gasb:Cash": 100_000.0,
        "gasb:Investments": 300_000.0,
        "gasb:ReceivablesNet": 500_000.0,
      }
    )
  )
  # the report states neither cash and investments as one figure, so it is derived
  assert result.value["CashCashEquivalentsAndInvestments"] == 400_000.0
  assert "CashCashEquivalentsAndInvestments" in result.derived
  # it states receivables and total assets, so those are its own figures
  assert result.value["ReceivablesNet"] == 500_000.0
  assert result.value["Assets"] == 900_000.0
  assert not {"ReceivablesNet", "Assets"} & result.derived
  assert result.differences == {} and result.unmapped == [] and result.withheld == []


def test_a_stated_total_that_differs_from_its_lines_is_reported_not_changed():
  result = _roll(
    _report(
      {"gasb:Assets": 900_000.0, "gasb:Cash": 100_000.0, "gasb:ReceivablesNet": 500.0}
    )
  )
  assert result.value["Assets"] == 900_000.0
  assert result.differences == {"Assets": 900_000.0 - 100_500.0}
  total, lines = result.placed_in["Assets"]
  assert total == 100_500.0
  assert lines == ["Cash, cash equivalents and investments", "Receivables, net"]


def test_an_own_line_is_a_part_of_the_element_the_report_puts_it_under():
  taxes = {"spr:RealEstateTaxes", "spr:HotelTax", "rs-acfr:PropertyTaxes"}
  model = _report(
    {
      "rs-acfr:GeneralRevenues": 700.0,
      "spr:RealEstateTaxes": 400.0,
      "spr:HotelTax": 100.0,
      "gasb:PersonalIncomeTax": 200.0,
    },
    [
      ("rs-acfr:PropertyTaxes", "spr:RealEstateTaxes"),
      ("rs-acfr:OtherTaxes", "spr:HotelTax"),
    ],
    duration=frozenset(
      taxes
      | {"rs-acfr:GeneralRevenues", "rs-acfr:OtherTaxes", "gasb:PersonalIncomeTax"}
    ),
  )
  result = _roll(model)
  assert result.value["PropertyTaxes"] == 400.0
  assert result.value["OtherTaxes"] == 100.0
  assert result.value["IncomeTax"] == 200.0  # derived from the personal income tax line
  assert result.value["Taxes"] == 700.0
  assert {"PropertyTaxes", "OtherTaxes", "IncomeTax", "Taxes"} <= result.derived
  assert result.value["GeneralRevenues"] == 700.0
  assert "GeneralRevenues" not in result.derived
  assert result.coarse == [] and result.unmapped == []


def test_a_subtotal_is_left_blank_when_a_line_is_placed_only_at_its_total():
  """An own line under total assets may be cash or may not: the groups beneath
  the total are then not known to be complete, so none is derived."""
  result = _roll(
    _report(
      {"gasb:Assets": 600.0, "gasb:Cash": 100.0, "spr:DepositsWithTrustee": 500.0},
      [("gasb:Assets", "gasb:Cash"), ("gasb:Assets", "spr:DepositsWithTrustee")],
    )
  )
  assert result.coarse == ["spr:DepositsWithTrustee -> Assets"]
  assert "CashCashEquivalentsAndInvestments" not in result.value
  assert result.withheld == ["CashCashEquivalentsAndInvestments"]
  assert result.value["Assets"] == 600.0 and result.differences == {}


def test_a_line_no_element_holds_blanks_its_statement_and_is_named():
  result = _roll(
    _report({"gasb:Assets": 600.0, "gasb:Cash": 100.0, "spr:Mystery": 500.0})
  )
  assert result.unmapped == ["spr:Mystery"]
  assert "CashCashEquivalentsAndInvestments" not in result.value
  assert result.differences == {}  # nor is the stated total checked against them


def test_a_printed_subtotal_and_its_lines_are_not_counted_twice():
  model = _report(
    {
      "gasb:Assets": 400.0,
      "spr:CashAndDeposits": 400.0,
      "gasb:Cash": 100.0,
      "gasb:Investments": 300.0,
    },
    [
      ("rs-acfr:CashCashEquivalentsAndInvestments", "spr:CashAndDeposits"),
      ("spr:CashAndDeposits", "gasb:Cash"),
      ("spr:CashAndDeposits", "gasb:Investments"),
    ],
  )
  result = _roll(model)
  assert result.value["CashCashEquivalentsAndInvestments"] == 400.0
  assert result.differences == {}


def test_a_total_across_two_sections_is_left_out_not_unplaced():
  """GASB has a line for assets and deferred outflows together. No element is
  that total, and it must not blank the statement the way an unknown line does."""
  result = _roll(
    _report(
      {
        "gasb:Assets": 400.0,
        "gasb:Cash": 100.0,
        "gasb:Investments": 300.0,
        "gasb:AssetsAndDeferredOutflowsOfResources": 400.0,
      }
    )
  )
  assert result.left_out == ["gasb:AssetsAndDeferredOutflowsOfResources"]
  assert result.unmapped == [] and result.withheld == []
  assert result.value["CashCashEquivalentsAndInvestments"] == 400.0


@pytest.mark.parametrize("column", ["governmental", "business"])
def test_a_column_the_report_does_not_state_is_not_offered(column):
  report = ROLL.Report(_report({"gasb:Assets": 1.0}), FRAMEWORK)
  assert report.columns() == ["primary"]
  assert column not in report.columns()


def test_derived_subtotals_are_written_as_marked_facts_and_read_back():
  model = _report({"gasb:Assets": 400.0, "gasb:Cash": 100.0, "gasb:Investments": 300.0})
  updated, count = ROLL.Report(model, FRAMEWORK).with_derived()
  assert count == 1
  again = from_holon_json(to_holon(updated))
  derived = [f for f in again.facts if f.provenance and f.provenance.kind == "derived"]
  assert [f.concept_qname for f in derived] == [
    "rs-acfr:CashCashEquivalentsAndInvestments"
  ]
  fact = derived[0]
  assert fact.numeric_value == 400.0 and fact.decimals == "-3"
  assert {d.member_qname for d in fact.dims} == {
    "gasb:PrimaryGovernmentIncludingBlendedComponentUnitsMember",
    "gasb:AccrualBasisMember",
  }
  # what the report stated is untouched, and nothing derived duplicates it
  assert len(again.facts) == len(model.facts) + 1
  assert not [f for f in derived if f.concept_qname == "rs-acfr:Assets"]
  # running it again on its own output adds nothing
  assert ROLL.Report(again, FRAMEWORK).with_derived()[1] == 0
