"""Tests for the graph's statement rule and the two disclosure rules."""

import pytest

from robosystems.adapters.sec.structure_classification import (
  StructureClassifier,
  classify_statement,
)
from robosystems.operations.standardization.report_lines import statement_of


def _statement(title: str) -> str:
  return f"0001001 - Statement - {title}"


@pytest.mark.unit
class TestClassifyStatement:
  @pytest.mark.parametrize(
    ("title", "expected"),
    [
      ("CONSOLIDATED STATEMENTS OF INCOME", "income_statement"),
      ("Consolidated Statements of Operations", "income_statement"),
      ("Consolidated Statements of Earnings", "income_statement"),
      ("CONSOLIDATED BALANCE SHEETS", "balance_sheet"),
      ("Statements of Financial Condition", "balance_sheet"),
      ("CONSOLIDATED STATEMENTS OF CASH FLOWS", "cash_flow_statement"),
      ("CONSOLIDATED STATEMENTS OF COMPREHENSIVE INCOME", "comprehensive_income"),
      ("Consolidated Statements of Comprehensive Loss", "comprehensive_income"),
      ("Consolidated Statements of Comprehensive Earnings", "comprehensive_income"),
      (
        "Consolidated Statements of Comprehensive (Loss) Income",
        "comprehensive_income",
      ),
      ("CONSOLIDATED STATEMENTS OF STOCKHOLDERS' EQUITY", "equity_statement"),
    ],
  )
  def test_the_five_statements(self, title, expected):
    assert classify_statement(_statement(title)) == expected

  @pytest.mark.parametrize(
    "title",
    [
      "Consolidated Statements of Operations and Comprehensive Loss",
      "Consolidated Statements of Income and Comprehensive Income",
      "Statements of Operations and Other Comprehensive Income",
      "Consolidated Statements of Operations & Comprehensive Income (Loss)",
      "Condensed Consolidated Statements of Income and Total Comprehensive Income",
    ],
  )
  def test_one_combined_statement_is_the_income_statement(self, title):
    assert classify_statement(_statement(title)) == "income_statement"

  @pytest.mark.parametrize(
    "title", ["Statements of Loss", "Consolidated Statements of Net Loss"]
  )
  def test_a_statement_of_loss_is_the_income_statement(self, title):
    assert classify_statement(_statement(title)) == "income_statement"

  @pytest.mark.parametrize(
    "title",
    [
      "Statement of Allowance for Loan Losses",
      "Statements of Changes in Loss Reserves",
      "Statement of Credit Loss Activity",
    ],
  )
  def test_a_roll_forward_titled_as_a_statement_is_not_typed(self, title):
    assert classify_statement(_statement(title)) is None

  @pytest.mark.parametrize(
    ("title", "expected"),
    [
      ("Consolidated Balance Sheets (Parenthetical)", "balance_sheet"),
      ("CONSOLIDATED STATEMENTS OF INCOME [Parenthetical]", "income_statement"),
      (
        "Consolidated Statements of Stockholders' Equity (Parenthetical)",
        "equity_statement",
      ),
    ],
  )
  def test_a_parenthetical_takes_its_statements_type(self, title, expected):
    assert classify_statement(_statement(title)) == expected

  @pytest.mark.parametrize(
    "title",
    [
      "Consolidated Statements of Shareholders\u2019 Equity",
      "Statements of Changes in Stockholders' Deficit",
      "Consolidated Statements of Changes in Equity",
      "Statements of Changes in Equity and Comprehensive Income",
    ],
  )
  def test_equity_statements(self, title):
    assert classify_statement(_statement(title)) == "equity_statement"

  @pytest.mark.parametrize(
    "definition",
    [
      "0002001 - Disclosure - Balance Sheet Components (Details)",
      "0002002 - Disclosure - Supplemental Cash Flow Information",
      "0003001 - Document - Cover Page",
      "CONSOLIDATED BALANCE SHEETS",
      "",
      None,
    ],
  )
  def test_only_a_statement_by_its_definition_is_typed(self, definition):
    assert classify_statement(definition) is None

  def test_an_unreadable_title_is_left_to_the_embedding(self):
    assert classify_statement(_statement("Results Summary")) is None

  @pytest.mark.parametrize(
    ("title", "kind"),
    [
      ("Consolidated Statements of Operations", "income"),
      ("Consolidated Balance Sheets", "balance"),
      ("Consolidated Statements of Cash Flows", "cashflow"),
      ("Consolidated Statements of Comprehensive Income", "comprehensive"),
      ("Statements of Operations and Comprehensive Loss", "income"),
    ],
  )
  def test_agrees_with_standardization(self, title, kind):
    types = {
      "income": "income_statement",
      "balance": "balance_sheet",
      "cashflow": "cash_flow_statement",
      "comprehensive": "comprehensive_income",
    }
    definition = _statement(title)
    assert statement_of(definition) == kind
    assert classify_statement(definition) == types[kind]


@pytest.mark.unit
class TestDisclosureRules:
  def test_cover_page_by_document_elements(self):
    elements = ["dei:DocumentType", "dei:DocumentPeriodEndDate", "dei:AmendmentFlag"]
    assert StructureClassifier.detect_dei_structure(elements) == "DocumentInformation"

  def test_entity_information_when_entity_elements_lead(self):
    elements = ["dei:EntityRegistrantName", "dei:EntityCentralIndexKey"]
    assert StructureClassifier.detect_dei_structure(elements) == "EntityInformation"

  def test_no_dei_element_is_not_a_cover_page(self):
    assert StructureClassifier.detect_dei_structure(["us-gaap:Assets"]) is None

  def test_assets_roll_up_needs_two_companions(self):
    elements = ["us-gaap:Assets", "us-gaap:AssetsCurrent", "us-gaap:AssetsAbstract"]
    assert StructureClassifier.detect_balance_sheet_rollup(elements) == "AssetsRollUp"
    assert (
      StructureClassifier.detect_balance_sheet_rollup(
        ["us-gaap:Assets", "us-gaap:AssetsCurrent"]
      )
      is None
    )

  def test_liabilities_and_equity_roll_up(self):
    elements = [
      "us-gaap:LiabilitiesAndStockholdersEquity",
      "us-gaap:LiabilitiesCurrent",
      "us-gaap:RetainedEarningsAccumulatedDeficit",
    ]
    assert (
      StructureClassifier.detect_balance_sheet_rollup(elements)
      == "LiabilitiesAndEquityRollUp"
    )
