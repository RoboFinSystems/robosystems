"""Which standardized (``rs-gaap``) rows answer a plain concept.

Standardization puts every US GAAP filer's statement lines on one set of rows,
whatever tag each filer used, its own included. This table names the rows a
concept (``revenue``) is read from, and how they combine. A concept with no
entry, and a filer with no value on the rows, is answered from the tag table
(``canonical_element_map``) instead.

The rows were matched to the concepts by name and then compared with what the
filers tag. Concepts with no row of their meaning are left out, and so are
answered from the tags: per-share amounts, share counts and total debt, which
the styles do not have, and depreciation and amortization, whose row also takes
the amortization of debt costs and investment discounts.
"""

from __future__ import annotations

from dataclasses import dataclass

INCOME, BALANCE, CASHFLOW = "income", "balance", "cashflow"


@dataclass(frozen=True)
class StandardizedRows:
  """The rows of a concept.

  ``choices`` are tried in order and the first with a value answers. The rows
  within a choice are separate lines of one statement, and are added.
  ``statements`` are the statements the rows are read from, the first that
  has a value: one row can be on two and differ.
  """

  choices: tuple[tuple[str, ...], ...]
  statements: tuple[str, ...]

  @property
  def rows(self) -> tuple[str, ...]:
    return tuple(dict.fromkeys(row for choice in self.choices for row in choice))


def _on(*statements: str):
  def rows(*choices: str | tuple[str, ...]) -> StandardizedRows:
    named = (choice if isinstance(choice, tuple) else (choice,) for choice in choices)
    return StandardizedRows(
      tuple(tuple(f"rs-gaap:{row}" for row in choice) for choice in named), statements
    )

  return rows


_income, _balance, _cash = _on(INCOME), _on(BALANCE), _on(CASHFLOW)

STANDARDIZED_ROWS: dict[str, StandardizedRows] = {
  # Income statement. The contract-revenue rows are parts of Revenues.
  "revenue": _income("Revenues"),
  "cost_of_revenue": _income("CostOfRevenue"),
  "gross_profit": _income("GrossProfit"),
  "research_and_development": _income("ResearchAndDevelopmentExpense"),
  "selling_general_admin": _income("SellingGeneralAndAdministrativeExpense"),
  "general_and_administrative": _income("GeneralAndAdministrativeExpense"),
  "selling_and_marketing": _income("SellingAndMarketingExpense"),
  "restructuring_charges": _income("RestructuringCharges"),
  "goodwill_impairment": _income("GoodwillImpairmentLoss"),
  "other_operating_expense": _income("OtherCostAndExpenseOperating"),
  "operating_expenses": _income("OperatingExpenses"),
  # An insurer's total of expenses is on its own row, whatever it tags it.
  "total_costs_and_expenses": _income("CostsAndExpenses", "BenefitsLossesAndExpenses"),
  "operating_income": _income("OperatingIncomeLoss"),
  "interest_income": _income("InvestmentIncomeInterest"),
  "interest_expense": _income(
    ("InterestExpense", "InterestExpenseNonoperating"), "InterestExpenseDebt"
  ),
  "net_interest_income_expense": _income(
    ("InterestIncomeExpenseNet", "InterestIncomeExpenseNonoperatingNet")
  ),
  "nonoperating_income": _income("NonoperatingIncomeExpense"),
  "pretax_income": _income(
    "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest",
    "IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments",
  ),
  "income_tax_expense": _income("IncomeTaxExpenseBenefit"),
  "income_from_continuing_operations": _income("IncomeLossFromContinuingOperations"),
  "net_income": _income("NetIncomeLoss"),
  "net_income_including_noncontrolling_interest": _on(INCOME, CASHFLOW)("ProfitLoss"),
  "net_income_attributable_to_noncontrolling_interest": _income(
    "NetIncomeLossAttributableToNoncontrollingInterest"
  ),
  "net_income_available_to_common": _income(
    "NetIncomeLossAvailableToCommonStockholdersBasic"
  ),
  "other_comprehensive_income": _income("OtherComprehensiveIncomeLossNetOfTax"),
  "total_comprehensive_income": _income("ComprehensiveIncomeNetOfTax"),
  # Balance sheet.
  "cash_and_equivalents": _balance("CashAndCashEquivalentsAtCarryingValue"),
  "short_term_investments": _balance(
    ("ShortTermInvestments", "AvailableForSaleSecuritiesDebtSecuritiesCurrent")
  ),
  "accounts_receivable": _balance(
    "AccountsReceivableNetCurrent", "AccountsReceivableNet"
  ),
  "inventory": _balance("InventoryNet"),
  # An "other" row holds every line of its section the style has no row for, so
  # it is often more than the line the filer calls other.
  "other_current_assets": _balance(
    ("OtherAssetsCurrent", "PrepaidExpenseAndOtherAssetsCurrent")
  ),
  "current_assets": _balance("AssetsCurrent"),
  "property_plant_equipment": _balance(
    "PropertyPlantAndEquipmentNet",
    "PropertyPlantAndEquipmentAndFinanceLeaseRightOfUseAssetAfterAccumulatedDepreciationAndAmortization",
  ),
  "operating_lease_right_of_use_asset": _balance("OperatingLeaseRightOfUseAsset"),
  "goodwill": _balance("Goodwill"),
  "intangible_assets": _balance(
    "IntangibleAssetsNetExcludingGoodwill", "FiniteLivedIntangibleAssetsNet"
  ),
  "long_term_investments": _balance("LongTermInvestments"),
  "other_noncurrent_assets": _balance("OtherAssetsNoncurrent", "OtherAssets"),
  "noncurrent_assets": _balance("AssetsNoncurrent"),
  "real_estate_investment_property_at_cost": _balance(
    "RealEstateInvestmentPropertyAtCost"
  ),
  "real_estate_accumulated_depreciation": _balance(
    "RealEstateInvestmentPropertyAccumulatedDepreciation"
  ),
  "real_estate_investment_property_net": _balance("RealEstateInvestmentPropertyNet"),
  "total_assets": _balance("Assets"),
  "accounts_payable": _balance(
    "AccountsPayableCurrent", "AccountsPayableAndAccruedLiabilitiesCurrent"
  ),
  "accrued_liabilities_current": _balance("AccruedLiabilitiesCurrent"),
  "deferred_revenue": _balance(
    ("ContractWithCustomerLiabilityCurrent", "DeferredRevenueCurrent")
  ),
  "short_term_borrowings": _balance("ShortTermBorrowings"),
  "long_term_debt_current": _balance("LongTermDebtCurrent"),
  "operating_lease_liability_current": _balance("OperatingLeaseLiabilityCurrent"),
  "other_current_liabilities": _balance("OtherLiabilitiesCurrent"),
  "current_liabilities": _balance("LiabilitiesCurrent"),
  "long_term_debt": _balance(
    ("LongTermDebtNoncurrent", "LongTermDebtAndCapitalLeaseObligations")
  ),
  "long_term_debt_including_current": _balance("LongTermDebt"),
  "operating_lease_liability_noncurrent": _balance("OperatingLeaseLiabilityNoncurrent"),
  "other_noncurrent_liabilities": _balance("OtherLiabilitiesNoncurrent"),
  "noncurrent_liabilities": _balance("LiabilitiesNoncurrent"),
  "total_liabilities": _balance("Liabilities"),
  "preferred_stock_value": _balance("PreferredStockValue"),
  "common_stock_value": _balance("CommonStockValue"),
  "additional_paid_in_capital": _balance(
    "AdditionalPaidInCapital", "AdditionalPaidInCapitalCommonStock"
  ),
  "treasury_stock_value": _balance("TreasuryStockValue", "TreasuryStockCommonValue"),
  "retained_earnings": _balance("RetainedEarningsAccumulatedDeficit"),
  "accumulated_other_comprehensive_income": _balance(
    "AccumulatedOtherComprehensiveIncomeLossNetOfTax"
  ),
  "stockholders_equity": _balance("StockholdersEquity", "PartnersCapital"),
  "noncontrolling_interest": _balance("MinorityInterest"),
  "total_equity": _balance(
    "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"
  ),
  "total_liabilities_and_equity": _balance("LiabilitiesAndStockholdersEquity"),
  # Cash flow statement.
  "cash_and_restricted_cash": _on(CASHFLOW, BALANCE)(
    "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents"
  ),
  "stock_based_compensation": _cash("ShareBasedCompensation"),
  "operating_cash_flow": _cash("NetCashProvidedByUsedInOperatingActivities"),
  # Not added: beside a property line, the other is equipment bought to lease
  # out, or businesses.
  "capital_expenditures": _cash(
    "PaymentsToAcquirePropertyPlantAndEquipment", "PaymentsToAcquireProductiveAssets"
  ),
  "investing_cash_flow": _cash("NetCashProvidedByUsedInInvestingActivities"),
  "dividends_paid": _cash(("PaymentsOfDividends", "PaymentsOfDividendsCommonStock")),
  "share_repurchases": _cash("PaymentsForRepurchaseOfCommonStock"),
  "financing_cash_flow": _cash("NetCashProvidedByUsedInFinancingActivities"),
  "net_change_in_cash": _cash(
    "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect"
  ),
}
