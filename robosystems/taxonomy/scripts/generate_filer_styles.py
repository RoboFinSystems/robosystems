"""Generate ``frameworks/rs-gaap/packages/rs-gaap-filer-styles`` from what
public filers put on the face of their statements.

A filer style is a Reporting Style for statements as filed, kept as files apart
from the Styles a ledger renders (the package is in no manifest). Two kinds:

- **Corporate**: every row of the Default Style, plus each standard face line
  that at least ``ROW_SHARE`` of corporate filers report and Default has no row
  for, under the total those filers add it into.
- **A sector** (bank, insurer, REIT): derived from the sector's own filers. Its
  rows are the standard face lines at least ``ROW_SHARE`` of them report; a
  row's total is the one the largest share of them add it into, in their own
  calculation trees; a total has to be stated by ``TOTAL_SHARE`` of them, a
  smaller one being a plain row. Derived on every other filer, so the rest can
  test it.
  Where a sector's filers lay a statement out in more than one way, the totals
  that come out side by side are put in order by hand (``chain_totals``).

A cash flow statement opens on ``ProfitLoss`` in every style
(``open_on_profit_loss``).

Every total gets a row for what its named rows do not take: a standard "other"
line where filers report one, and otherwise a concept this package declares,
named ``<Total>NotSeparatelyReported``. A row whose standard name rs-gaap does
not have is declared here under that name, with its standard label.

Reads the file ``stage_filer_corpus`` writes:

    uv run python -m robosystems.taxonomy.scripts.generate_filer_styles \\
        data/filer-corpus.duckdb
"""

from __future__ import annotations

import argparse
import json
import re
from collections import Counter, defaultdict
from collections.abc import Iterator
from datetime import date
from functools import cached_property
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import duckdb

from robosystems.operations.standardization import ReportLine, face_lines
from robosystems.operations.standardization.place import OTHER, UNPLACED, place
from robosystems.operations.standardization.shape import shape_of
from robosystems.operations.standardization.styles import load_style
from robosystems.taxonomy.discovery import FRAMEWORKS_DIR
from robosystems.taxonomy.loader import load_taxonomy_package

PACKAGES = FRAMEWORKS_DIR / "rs-gaap" / "packages"
OUT = PACKAGES / "rs-gaap-filer-styles" / "v1" / "taxonomy.jsonld"

ROW_SHARE = 0.03  # corporate: of some 3,900 filers
SECTOR_ROW_SHARE = 0.05  # a sector has a few hundred filers at most
MIN_FILERS = 5
PARENT_SHARE = 0.2
TOTAL_SHARE = 0.25
OTHER_SHARE = 0.10

_ROLES = "https://robosystems.ai/seattle/cm-roles/roles/"
_PKG = _ROLES + "rs-gaap-filer-styles/"
_VOCAB = "https://robosystems.ai/vocab/"
_PARENT_CHILD = "http://www.xbrl.org/2003/arcrole/parent-child"
_SUMMATION = "http://www.xbrl.org/2003/arcrole/summation-item"
_OTHER = "https://robosystems.ai/arcrole/placement-other"
_BREAKDOWN = "https://robosystems.ai/arcrole/placement-breakdown"
_OPTION = "https://robosystems.ai/arcrole/placement-option"
_LABEL = "http://www.xbrl.org/2003/role/label"
_DOCUMENTATION = "http://www.xbrl.org/2003/role/documentation"

# statement -> (network prefix, block type, the heading its loose rows sit under)
STATEMENTS: dict[str, tuple[str, str, str]] = {
  "balance": ("BS", "balance_sheet", "StatementOfFinancialPositionAbstract"),
  "income": ("IS", "income_statement", "IncomeStatementAbstract"),
  "cashflow": ("CashFlow", "cash_flow_statement", "StatementOfCashFlowsAbstract"),
}
# The Default Style's own networks, which the corporate style starts from.
DEFAULT_NETWORKS = {
  "balance": ("BS-classified", "BalanceSheet"),
  "income": ("IS-multistep", "IncomeStatement"),
  "cashflow": ("CashFlow-indirect", "CashFlowStatement"),
}
SECTORS = (
  ("bank", "Bank", "BSU-CORP-IS-BANK-CF1-FILER"),
  ("insurer", "Insurer", "INS-CORP-IS-INS-CF1-FILER"),
  ("reit", "Reit", "BSU-CORP-IS-REIT-CF1-FILER"),
)
# Where corporate filers add a line straight into a total the Default Style
# builds from two others, the total it belongs under.
_UNDER = {
  "Assets": "AssetsNoncurrent",
  "Liabilities": "LiabilitiesNoncurrent",
  "OperatingIncomeLoss": "OperatingExpenses",
  "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest": (
    "NonoperatingIncomeExpense"
  ),
  "GrossProfit": "Revenues",
}
# Corporate totals with no row for the remainder and no single total beneath
# them to take one from.
_CORPORATE_REMAINDERS = {
  "balance": ("StockholdersEquity", "LiabilitiesAndStockholdersEquity"),
  "income": (
    "Revenues",
    "GrossProfit",
    "IncomeLossFromContinuingOperations",
    "NetIncomeLoss",
  ),
  "cashflow": (
    "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect",
  ),
}
_OUTSIDE = "SupplementalCashFlowInformationNotSeparatelyReported"
# Standard names with no row in a style and one plain home there, found by
# reading where the lines that ratios are built from had landed: total debt,
# depreciation and amortization, share-based compensation, buybacks, capital
# expenditure. statement -> the row -> the names it takes. A name is anchored
# in a style only where the style has the row.
_DEBT_ISSUED = "ProceedsFromIssuanceOfDebt"
_DEBT_REPAID = "RepaymentsOfDebt"
_ANCHORS: dict[str, dict[str, tuple[str, ...]]] = {
  "income": {
    "InterestExpense": (
      "InterestAndDebtExpense",
      "InterestExpenseDebtExcludingAmortization",
    ),
    "DepreciationAndAmortization": ("AmortizationOfIntangibleAssets",),
    "DepreciationDepletionAndAmortization": (
      "DepreciationAmortizationAndAccretionNet",
    ),
    # Gains and other income a filer nets among its costs or adds in beside
    # revenue. Left unnamed, each one put a filer's revenue in doubt.
    "GainLossOnDispositionOfAssets1": (
      "GainLossOnDispositionOfAssets",
      "GainLossOnSaleOfOilAndGasProperty",
      "GainLossOnSaleOfProperties",
      "GainLossOnSalesOfAssetsAndAssetImpairmentCharges",
    ),
    "GainLossOnSaleOfBusiness": (
      "DisposalGroupNotDiscontinuedOperationGainLossOnDisposal",
    ),
    "OtherOperatingIncomeExpenseNet": ("OtherOperatingIncome", "InsuredEventGainLoss"),
    "InterestIncomeExpenseNet": ("InterestRevenueExpenseNet",),
    "RevenuesNotSeparatelyReported": (
      "RevenueFromCollaborativeArrangementExcludingRevenueFromContractWithCustomer",
    ),
  },
  "balance": {
    "AccruedLiabilitiesAndOtherLiabilities": (
      "AccruedLiabilitiesCurrentAndNoncurrent",
    ),
    "AccountsReceivableNetCurrent": ("AccountsReceivableNet",),
    "LongTermDebtNoncurrent": (
      "LongTermDebt",
      "NotesPayable",
      "LineOfCredit",
      "LoansPayable",
      "SecuredDebt",
      "SeniorNotes",
      "ConvertibleDebt",
      "ConvertibleNotesPayable",
      "ConvertibleNotesPayableNoncurrent",
      "DebtInstrumentCarryingAmount",
    ),
    # A filer that once held a business for sale keeps this name for the cash
    # line on the face. Left unnamed, its cash sat on the other row.
    "CashAndCashEquivalentsAtCarryingValue": (
      "CashAndCashEquivalentsAtCarryingValueIncludingDiscontinuedOperations",
    ),
  },
  "cashflow": {
    # Where income is split into continuing and discontinued operations, the
    # operating section starts from the continuing part.
    "NetIncomeLoss": (
      "IncomeLossFromContinuingOperations",
      "IncomeLossFromContinuingOperationsIncludingPortionAttributableToNoncontrollingInterest",
    ),
    "DepreciationDepletionAndAmortization": (
      "DepreciationAmortizationAndAccretionNet",
    ),
    "ShareBasedCompensation": (
      "AllocatedShareBasedCompensationExpense",
      "EmployeeBenefitsAndShareBasedCompensation",
      "EmployeeBenefitsAndShareBasedCompensationNoncash",
    ),
    "PaymentsForRepurchaseOfCommonStock": ("PaymentsForRepurchaseOfEquity",),
    _DEBT_ISSUED: (
      "ProceedsFromDebtNetOfIssuanceCosts",
      "ProceedsFromIssuanceOfLongTermDebtAndCapitalSecuritiesNet",
      "ProceedsFromIssuanceOfMediumTermNotes",
      "ProceedsFromDebtMaturingInMoreThanThreeMonths",
      "ProceedsFromIssuanceOfSubordinatedLongTermDebt",
      "ProceedsFromIssuanceOfCommercialPaper",
      "ProceedsFromBankDebt",
      "ProceedsFromOtherDebt",
      "ProceedsFromConvertibleNotesPayable",
    ),
    _DEBT_REPAID: (
      "RepaymentsOfLongTermDebtAndCapitalSecurities",
      "RepaymentsOfDebtAndCapitalLeaseObligations",
      "RepaymentsOfOtherDebt",
      "RepaymentsOfBankDebt",
      "RepaymentsOfOtherShortTermDebt",
      "RepaymentsOfCommercialPaper",
    ),
    "PaymentsToAcquireProductiveAssets": (
      "PaymentsToExploreAndDevelopOilAndGasProperties",
      "PaymentsToAcquireOilAndGasProperty",
      "PaymentsToAcquireOilAndGasPropertyAndEquipment",
      "PaymentsToAcquireOilAndGasEquipment",
      "PaymentsToAcquireMiningAssets",
      "PaymentsForConstructionInProcess",
    ),
  },
}

# Standard names code had left on an "other" row, anchored to the row a
# decision model put them on when asked which row under the line's own total
# holds it (``ask_leftover_lines``). Kept only where the answer was the same
# for at least four in five of the corporate filers stating the name, five
# filers or more, with no second row answered; read through by hand, and a
# name that nets two rows (proceeds from and repayments of) left out. An anchor
# never moves a total: placement keeps a line under the total its filer adds it
# into wherever the anchored row sits under another.
_CONSISTENT: dict[str, dict[str, tuple[str, ...]]] = {
  "balance": {
    "AccountsPayableAndOtherAccruedLiabilitiesCurrent": (
      "AccountsPayableAndOtherAccruedLiabilities",
      "OtherAccountsPayableAndAccruedLiabilities",
    ),
    "AccumulatedOtherComprehensiveIncomeLossNetOfTax": (
      "AociLossCashFlowHedgeCumulativeGainLossAfterTax",
    ),
    "AssetRetirementObligationsNoncurrent": (
      "AssetRetirementObligation",
      "MineReclamationAndClosingLiabilityNoncurrent",
    ),
    "AvailableForSaleSecuritiesDebtSecuritiesCurrent": (
      "AvailableForSaleSecuritiesDebtSecurities",
      "DebtSecuritiesAvailableForSaleExcludingAccruedInterestCurrent",
      "DebtSecuritiesCurrent",
    ),
    "ContractWithCustomerAssetNetCurrent": (
      "ContractWithCustomerAssetNet",
      "ContractWithCustomerReceivableAfterAllowanceForCreditLossCurrent",
      "UnbilledContractsReceivable",
    ),
    "ContractWithCustomerLiabilityCurrent": ("ContractWithCustomerLiability",),
    "DeferredIncomeTaxAssetsNet": ("DeferredTaxAssetsDeferredIncome",),
    "DeferredRevenueCurrent": ("DeferredIncomeCurrent",),
    "DeferredRevenueNoncurrent": ("DeferredIncomeNoncurrent",),
    "DepositsAssetsNoncurrent": (
      "DepositsAssets",
      "SecurityDeposit",
    ),
    "DerivativeLiabilitiesCurrent": ("DerivativeInstrumentsAndHedgesLiabilities",),
    "IncomeTaxesReceivable": ("IncomeTaxReceivable",),
    "InventoryNet": (
      "AirlineRelatedInventoryNet",
      "FIFOInventoryAmount",
      "InventoryFinishedGoods",
      "InventoryFinishedGoodsNetOfReserves",
      "InventoryNetOfAllowancesCustomerAdvancesAndProgressBillings",
      "InventoryRawMaterialsAndSupplies",
      "RetailRelatedInventoryMerchandise",
    ),
    "LiabilitiesOfDisposalGroupIncludingDiscontinuedOperationCurrent": (
      "LiabilitiesOfDisposalGroupIncludingDiscontinuedOperation",
    ),
    "LongTermDebtNoncurrent": ("OtherLoansPayableLongTerm",),
    "MinorityInterest": ("NonredeemableNoncontrollingInterest",),
    "PensionAndOtherPostretirementDefinedBenefitPlansLiabilitiesNoncurrent": (
      "PensionAndOtherPostretirementAndPostemploymentBenefitPlansLiabilitiesNoncurrent",
      "PostemploymentBenefitsLiabilityNoncurrent",
    ),
    "PrepaidExpenseAndOtherAssetsCurrent": ("PrepaidExpenseAndOtherAssets",),
    "PropertyPlantAndEquipmentNet": (
      "PropertyPlantAndEquipmentExcludingLessorAssetUnderOperatingLeaseAfterAccumulatedDepreciation",
      "PropertyPlantAndEquipmentOtherNet",
    ),
    "RestrictedCashNoncurrent": ("RestrictedCashAndCashEquivalentsNoncurrent",),
    "ShortTermInvestments": (
      "DebtSecuritiesHeldToMaturityAmortizedCostAfterAllowanceForCreditLossCurrent",
    ),
    "TemporaryEquityCarryingAmountAttributableToParent": (
      "TemporaryEquityValueExcludingAdditionalPaidInCapital",
    ),
  },
  "cashflow": {
    "AssetImpairmentCharges": (
      "ImpairmentOfOilAndGasProperties",
      "OtherAssetImpairmentCharges",
    ),
    "DeferredIncomeTaxExpenseBenefit": ("DeferredOtherTaxExpenseBenefit",),
    "DepreciationDepletionAndAmortization": (
      "CostDepreciationAmortizationAndDepletion",
      "CostOfGoodsAndServicesSoldDepreciationAndAmortization",
      "ResultsOfOperationsDepreciationDepletionAmortizationAndAccretion",
      "ResultsOfOperationsDepreciationDepletionAndAmortizationAndValuationProvisions",
    ),
    "DerivativeGainLossOnDerivativeNet": (
      "DerivativeInstrumentsNotDesignatedAsHedgingInstrumentsGainLossNet",
      "GainLossOnDerivativeInstrumentsNetPretax",
    ),
    "ForeignCurrencyTransactionGainLossBeforeTax": (
      "ForeignCurrencyTransactionGainBeforeTax",
    ),
    "GainLossOnDispositionOfAssets1": ("GainsLossesOnSalesOfAssets",),
    "GainLossOnSaleOfPropertyPlantEquipment": (
      "GainLossOnSaleOfOilAndGasProperty",
      "GainLossOnSaleOfProperties",
    ),
    "GainOrLossOnSaleOfStockInSubsidiary": (
      "GainLossOnSaleOfStockInSubsidiaryOrEquityMethodInvestee",
    ),
    "GainsLossesOnExtinguishmentOfDebt": (
      "ExtinguishmentOfDebtGainLossNetOfTax",
      "GainLossOnRepurchaseOfDebtInstrument",
    ),
    "IncreaseDecreaseInAccruedIncomeTaxesPayable": (
      "IncreaseDecreaseInAccruedTaxesPayable",
    ),
    "IncreaseDecreaseInDueFromAffiliatesCurrent": (
      "IncreaseDecreaseInDueFromRelatedPartiesCurrent",
    ),
    "IncreaseDecreaseInDueToAffiliatesCurrent": (
      "IncreaseDecreaseInDueToAffiliates",
      "IncreaseDecreaseInDueToOtherRelatedParties",
      "IncreaseDecreaseInDueToRelatedParties",
    ),
    "PaymentsForRepurchaseOfPreferredStockAndPreferenceStock": (
      "PaymentsForRepurchaseOfConvertiblePreferredStock",
      "PaymentsForRepurchaseOfRedeemablePreferredStock",
    ),
    "PaymentsOfDividends": ("DistributionMadeToLimitedPartnerCashDistributionsPaid",),
    "PaymentsToAcquireBusinessesNetOfCashAcquired": (
      "CashAcquiredInExcessOfPaymentsToAcquireBusiness",
      "PaymentsToAcquireBusinessTwoNetOfCashAcquired",
    ),
    "PaymentsToAcquireInvestments": ("PaymentsToAcquireEquitySecuritiesFvNi",),
    "PaymentsToAcquireNotesReceivable": (
      "OriginationOfNotesReceivableFromRelatedParties",
    ),
    "ProceedsFromIssuanceOfPreferredStockAndPreferenceStock": (
      "ProceedsFromIssuanceOfConvertiblePreferredStock",
      "ProceedsFromIssuanceOfRedeemablePreferredStock",
    ),
    "ProceedsFromSaleOfPropertyPlantAndEquipment": (
      "ProceedsFromSaleOfOilAndGasPropertyAndEquipment",
    ),
    "ProceedsFromShortTermDebt": (
      "ProceedsFromOtherShortTermDebt",
      "ProceedsFromShortTermDebtMaturingInMoreThanThreeMonths",
    ),
    "RepaymentsOfLongTermDebt": ("MaturitiesOfSeniorDebt",),
    "RepaymentsOfShortTermDebt": (
      "RepaymentsOfShortTermDebtMaturingInMoreThanThreeMonths",
    ),
    "UnrealizedGainLossOnDerivatives": (
      "UnrealizedGainLossOnDerivativesAndCommodityContracts",
    ),
    "UnrealizedGainLossOnInvestments": (
      "DebtAndEquitySecuritiesUnrealizedGainLoss",
      "EquitySecuritiesFvNiUnrealizedGainLoss",
      "MarketableSecuritiesUnrealizedGainLoss",
    ),
  },
  "income": {
    "AssetImpairmentCharges": (
      "ImpairmentOfOilAndGasProperties",
      "OtherAssetImpairmentCharges",
    ),
    "DepreciationDepletionAndAmortization": (
      "ResultsOfOperationsDepreciationDepletionAndAmortizationAndValuationProvisions",
    ),
    "DerivativeGainLossOnDerivativeNet": (
      "DerivativeInstrumentsNotDesignatedAsHedgingInstrumentsGainLossNet",
      "GainLossOnDerivativeInstrumentsNetPretax",
      "UnrealizedGainLossOnDerivatives",
    ),
    "IncomeLossFromDiscontinuedOperationsNetOfTax": (
      "DiscontinuedOperationTaxEffectOfDiscontinuedOperation",
    ),
    "IncomeLossFromEquityMethodInvestments": (
      "IncomeLossFromEquityMethodInvestmentsNetOfDividendsOrDistributions",
    ),
    "IncomeTaxExpenseBenefit": ("DeferredIncomeTaxExpenseBenefit",),
    "InterestIncomeExpenseNet": (
      "InterestAndDividendIncomeOperating",
      "InterestIncomeOperating",
    ),
    "InvestmentIncomeInterest": (
      "InvestmentIncomeInterestAndDividend",
      "InvestmentIncomeNonoperating",
    ),
    "LaborAndRelatedExpense": (
      "CompensationExpenseExcludingCostOfGoodAndServiceSold",
      "EmployeeBenefitsAndShareBasedCompensation",
    ),
    "NetIncomeLossAttributableToNoncontrollingInterest": (
      "IncomeLossAttributableToNoncontrollingInterest",
      "NetIncomeLossAttributableToNonredeemableNoncontrollingInterest",
    ),
    "RestructuringCharges": (
      "RestructuringAndRelatedCostIncurredCost",
      "RestructuringCosts",
    ),
  },
}


def rs(qname: str) -> str:
  return "rs-gaap:" + qname.rsplit(":", 1)[-1]


def local(qname: str) -> str:
  return qname.rsplit(":", 1)[-1]


def _arc_tag(role: str, up: str, down: str) -> str:
  """An arc's id from its network and its two ends, so that adding a row
  leaves every other id as it was."""
  return f"{role.removeprefix(_PKG).lower()}-{local(up)}-{local(down)}"


class Corpus:
  """The staged filings: each report's face lines, and what the filings say
  about the elements on them."""

  def __init__(self, path: Path) -> None:
    if path.is_dir():
      # A part of a corpus (``stage_filer_corpus.split``), a folder a table.
      self.con = duckdb.connect()
      for table in sorted(folder for folder in path.iterdir() if folder.is_dir()):
        at = (table / "*.parquet").as_posix().replace("'", "''")
        self.con.execute(
          f"CREATE VIEW {table.name} AS SELECT * FROM "
          f"read_parquet('{at}', hive_partitioning = false)"
        )
    else:
      self.con = duckdb.connect(str(path), read_only=True)

  @cached_property
  def meta(self) -> dict[str, tuple[str | None, str | None, bool]]:
    return {
      q: (balance, period, bool(abstract))
      for q, abstract, _, balance, period in self.con.execute(
        "SELECT qname, is_abstract, item_type, balance, period_type FROM els"
      ).fetchall()
    }

  @cached_property
  def texts(self) -> dict[tuple[str, str], str]:
    return {
      (q, role): value
      for q, role, value in self.con.execute(
        "SELECT qname, role, value FROM texts"
      ).fetchall()
    }

  def reports(self) -> Iterator[tuple[int, list[ReportLine]]]:
    for rep, model, end in self.models():
      yield rep, face_lines(model, end)

  def models(self) -> Iterator[tuple[int, Any, date]]:
    """Each report as the reader takes one: its concepts, facts and networks."""
    concepts = {
      q: SimpleNamespace(
        name=local(q),
        pref_label=local(q),
        is_abstract=bool(abstract),
        item_type=(item_type or "").rsplit("#", 1)[-1],
        labels=[],
      )
      for q, abstract, item_type in self.con.execute(
        "SELECT qname, is_abstract, item_type FROM els"
      ).fetchall()
    }
    ends = dict(self.con.execute("SELECT rep, report_date FROM rep").fetchall())
    definitions: dict[int, dict[int, str]] = defaultdict(dict)
    for rep, struct, definition in self.con.execute(
      "SELECT DISTINCT rep, struct, definition FROM sstruct"
    ).fetchall():
      definitions[rep][struct] = definition
    arcs: dict[int, dict[tuple[int, str], list[Any]]] = defaultdict(
      lambda: defaultdict(list)
    )
    for rep, struct, kind, order, weight, preferred, up, down in self.con.execute(
      "SELECT rep, struct, kind, order_value, weight, preferred_label, from_q, to_q "
      # In one order every time: where two arcs tie (a line with two parents
      # in one role, two children at one place) the reader takes the first.
      "FROM arcs ORDER BY rep, struct, kind, order_value, from_q, to_q, "
      "weight, preferred_label"
    ).fetchall():
      arcs[rep][(struct, kind)].append(
        SimpleNamespace(
          from_qname=up,
          to_qname=down,
          order=order,
          weight=None if weight is None or weight != weight else weight,
          preferred_label=preferred,
        )
      )
    dims = {
      fact: (axis, member)
      for fact, axis, member in self.con.execute(
        "SELECT fact, axis, member FROM fdims"
      ).fetchall()
    }
    facts: dict[int, list[tuple[Any, ...]]] = defaultdict(list)
    # A corpus staged before the stager kept them has no fact identifiers.
    staged = {row[0] for row in self.con.execute("DESCRIBE facts").fetchall()}
    identifier = "fact_id" if "fact_id" in staged else "NULL"
    unit = "unit_id, unit" if "unit_id" in staged else "NULL, NULL"
    for row in self.con.execute(
      "SELECT rep, fact, qname, numeric_value, decimals, dimension_count, "
      f"period_type, start_date, end_date, {identifier}, {unit} FROM facts "
      "ORDER BY rep, qname, end_date, start_date, fact"
    ).fetchall():
      facts[row[0]].append(row[1:])
    for rep in sorted(arcs):
      try:
        end = date.fromisoformat(str(ends.get(rep)))
      except ValueError:
        continue
      periods: dict[tuple[Any, ...], Any] = {}
      stated: list[Any] = []
      seen: set[int | str] = set()  # a row number, or an identifier
      for (
        fact,
        qname,
        value,
        decimals,
        count,
        kind,
        start,
        finish,
        fact_id,
        unit_id,
        unit_name,
      ) in facts[rep]:
        if fact in seen:
          continue
        seen.add(fact)
        key = (kind, start, finish)
        if key not in periods:
          try:
            periods[key] = SimpleNamespace(
              id=key,
              period_type="instant" if kind == "instant" else "duration",
              start=date.fromisoformat(start) if start and kind != "instant" else None,
              end=date.fromisoformat(finish),
            )
          except TypeError, ValueError:
            continue
        if count == 1 and fact in dims:
          axis, member = dims[fact]
          on = [SimpleNamespace(axis_qname=axis, member_qname=member)]
        elif count == 0:
          on = []
        else:
          continue
        stated.append(
          SimpleNamespace(
            concept_qname=qname,
            period_id=key,
            numeric_value=value,
            decimals=decimals,
            dims=on,
            is_nil=False,
            id=fact_id,
            unit_id=unit_id,
            unit=unit_name,
          )
        )
      model = SimpleNamespace(
        concepts=concepts,
        periods=list(periods.values()),
        facts=stated,
        networks=[
          SimpleNamespace(
            kind=kind.lower(),
            definition=definitions[rep].get(struct),
            role_uri=struct,
            arcs=listed,
          )
          for (struct, kind), listed in arcs[rep].items()
        ],
      )
      yield rep, model, end


class Package:
  """The package being written: its nodes, and the concepts it has to declare."""

  def __init__(self, corpus: Corpus) -> None:
    self.corpus = corpus
    self.library = {
      e.qname: e
      for e in load_taxonomy_package(PACKAGES / "rs-gaap/v1/taxonomy.jsonld").elements
    }
    self.elements: dict[str, dict[str, Any]] = {}
    self.nodes: list[dict[str, Any]] = []
    self.rows: dict[str, set[str]] = defaultdict(set)  # network role -> its rows

  def balance(self, qname: str) -> str | None:
    known = self.library.get(rs(qname))
    if known is not None:
      return known.balance_type
    return self.corpus.meta.get("us-gaap:" + local(qname), (None, None, False))[0]

  def label(self, qname: str) -> str:
    known = self.library.get(rs(qname))
    if known is not None:
      return next((t.text for t in known.labels if t.role == "standard"), local(qname))
    stated = self.corpus.texts.get(("us-gaap:" + local(qname), _LABEL))
    return stated or re.sub(r"(?<=[a-z0-9])(?=[A-Z])", " ", local(qname))

  def use(self, qname: str) -> str:
    """A row's concept: the library's, or one declared here under its
    standard name."""
    name = rs(qname)
    if name in self.library or name in self.elements:
      return name
    source = "us-gaap:" + local(qname)
    balance, period, abstract = self.corpus.meta.get(source, (None, "duration", False))
    abstract = abstract or name.endswith("Abstract")
    self._declare(
      name,
      None if abstract else balance,
      period or "duration",
      self.label(qname),
      self.corpus.texts.get((source, _DOCUMENTATION)),
      abstract,
    )
    return name

  def remainder(self, total: str, comment: str | None = None) -> str:
    """The concept for what a total's named rows do not take."""
    name = rs(total) + "NotSeparatelyReported"
    if name not in self.elements:
      known = self.library.get(rs(total))
      period = (
        known.period_type
        if known is not None
        else self.corpus.meta.get("us-gaap:" + local(total), (None, "duration", False))[
          1
        ]
      )
      self._declare(
        name,
        self.balance(total),
        period or "duration",
        f"{self.label(total)}, Not Separately Reported",
        comment
        or (
          "What a report adds into this total on lines the style does not name. "
          "Not a standard element: declared by the filer styles so the total has "
          "a row for the remainder."
        ),
        False,
      )
    return name

  def _declare(
    self,
    name: str,
    balance: str | None,
    period: str,
    label: str,
    comment: str | None,
    abstract: bool,
  ) -> None:
    node: dict[str, Any] = {"@id": name, "@type": "rs:Element"}
    if balance:
      node["balance"] = [{"@value": balance}]
    node["periodType"] = [{"@value": period}]
    node[_VOCAB + "abstract"] = [{"@type": "xsd:boolean", "@value": abstract}]
    node[_VOCAB + "monetary"] = [{"@type": "xsd:boolean", "@value": not abstract}]
    node[_VOCAB + "elementType"] = [{"@value": "abstract" if abstract else "concept"}]
    node[_VOCAB + "itemType"] = [{"@value": "text" if abstract else "monetary"}]
    node[_VOCAB + "substitutionGroup"] = [{"@id": "xbrli:item"}]
    node[_VOCAB + "source"] = [{"@value": "rs-gaap-filer-styles"}]
    node["rdfs:label"] = [{"@value": label, "@language": "en"}]
    if comment:
      node["rdfs:comment"] = [{"@value": comment, "@language": "en"}]
    node[_VOCAB + "internalId"] = [{"@value": name}]
    self.elements[name] = node

  def network(self, style: str, network: str, block_type: str) -> tuple[str, str]:
    """Declare a style's presentation network and the calculation network
    beside it; returns their roles."""
    role, calc = _PKG + network, f"{_PKG}calc/{network}"
    for uri, what in ((role, ""), (calc, " calculation")):
      self.nodes.append(
        {
          "@id": "_:filer-" + uri.removeprefix(_PKG).replace("/", "-").lower(),
          "@type": "rs:Structure",
          "roleUri": uri,
          "structureName": f"rs-gaap filer styles — {style} — {network}{what}",
          "blockType": block_type,
          "conceptArrangementPattern": "arithmetic",
          "internalId": uri,
        }
      )
    return role, calc

  def row(
    self,
    role: str,
    calc: str,
    parent: str,
    child: str,
    order: float,
    weight: float | None,
  ) -> None:
    """One row under its parent, adding into it where ``weight`` is given."""
    tag = _arc_tag(role, parent, child)
    self.rows[role].update((parent, child))
    self.nodes.append(
      {
        "@id": f"_:filer-pres-{tag}",
        "from": {"@id": parent},
        "to": {"@id": child},
        "associationType": "presentation",
        "role": role,
        "order": order,
        "@type": "rs:Association",
        "arcrole": _PARENT_CHILD,
      }
    )
    if weight is not None:
      self.nodes.append(
        {
          "@id": f"_:filer-calc-{tag}",
          "from": {"@id": parent},
          "to": {"@id": child},
          "associationType": "calculation",
          "role": calc,
          "weight": weight,
          "order": order,
          "@type": "rs:Association",
          "arcrole": _SUMMATION,
        }
      )

  def other(self, role: str, total: str, row: str) -> None:
    self.nodes.append(
      {
        "@id": f"_:filer-other-{_arc_tag(role, total, row)}",
        "@type": "rs:Association",
        "from": {"@id": total},
        "to": {"@id": row},
        "associationType": "definition",
        "arcrole": _OTHER,
        "role": role,
      }
    )

  def anchor(self, role: str, statement: str) -> None:
    """Anchor the names in ``_ANCHORS`` and ``_CONSISTENT`` to the rows this
    network has."""
    rows = self.rows[role]
    wanted: dict[str, list[str]] = defaultdict(list)
    for table in (_ANCHORS, _CONSISTENT):
      for row, names in table.get(statement, {}).items():
        wanted[row].extend(names)
    for row, names in wanted.items():
      if rs(row) not in rows:
        continue
      for name in names:
        known = "us-gaap:" + name in self.corpus.meta or rs(name) in self.library
        if not known or rs(name) in rows:
          continue
        self.nodes.append(_anchor(role, row, self.use(name)))

  def style(self, name: str, code: str, networks: dict[str, str]) -> None:
    uri = f"{_ROLES}styles/{name}Filer"
    self.nodes.append(
      {
        "@id": f"_:style-{name.lower()}-filer-structure",
        "@type": "rs:Structure",
        "roleUri": uri,
        "structureName": f"{name} Filer Style — Composition",
        "blockType": "custom",
        "conceptArrangementPattern": "set",
        "reportingStyleCode": code,
        "retainedEarningsConcept": "rs-gaap:RetainedEarningsAccumulatedDeficit",
        "reportingStyleNetworks": [
          {"statementType": STATEMENTS[s][1], "networkRoleUri": _PKG + network}
          for s, network in networks.items()
        ],
        "internalId": uri,
      }
    )


def open_on_profit_loss(nodes: list[dict[str, Any]]) -> list[dict[str, Any]]:
  """Every cash flow network with its opening line on one row, ``ProfitLoss``.

  A cash flow statement starts from income before minority interests are taken
  out, whatever the filer tags it: net income, profit or loss, income from
  continuing operations. ``NetIncomeLoss`` is the income statement's row, net
  income to shareholders, and a filer with minority interests states a
  different figure there. Run on nodes already so, it changes nothing."""
  net, opening = "rs-gaap:NetIncomeLoss", "rs-gaap:ProfitLoss"
  prefix = _PKG + STATEMENTS["cashflow"][0]

  def network(node: dict[str, Any]) -> str | None:
    role = str(node.get("role") or "").replace(f"{_PKG}calc/", _PKG)
    return role if role.startswith(prefix) else None

  held = {
    (role, end)
    for node in nodes
    if (role := network(node)) and node["associationType"] == "presentation"
    for end in (node["from"]["@id"], node["to"]["@id"])
  }
  out: list[dict[str, Any]] = []
  for node in nodes:
    role = network(node)
    if role is None or (role, net) not in held:
      out.append(node)
      continue
    up, down = node["from"]["@id"], node["to"]["@id"]
    if down == net:
      if (role, opening) not in held:
        tag, new = _arc_tag(role, up, net), _arc_tag(role, up, opening)
        out.append(
          node | {"@id": node["@id"].replace(tag, new), "to": {"@id": opening}}
        )
      if node["associationType"] == "presentation":
        out.append(_anchor(role, opening, net))
    elif up == net:
      # Names anchored to the row: the row's own name needs no anchor.
      if down != opening:
        out.append(node | {"from": {"@id": opening}})
    else:
      out.append(node)
  return out


# A sector's chain of totals, set by hand: network -> the row -> the total it
# adds into, and its weight there. A sector's rows and their totals are read
# from its filers, each row under the total most of them add it into; where
# they lay a statement out in more than one way, two totals that are the same
# figure at different filers (income before tax less tax, and profit or loss)
# come out side by side under one total, and neither adds up. The chain says
# which is above which, as the corporate style's own networks do.
_PRETAX = "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest"
_ALL_EQUITY = "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"
_CHAINS: dict[str, dict[str, tuple[str, float]]] = {
  "IS-insurer": {
    _PRETAX: ("ProfitLoss", 1.0),
    "IncomeTaxExpenseBenefit": ("ProfitLoss", -1.0),
    "ProfitLoss": ("NetIncomeLoss", 1.0),
    # An insurer's total of expenses takes its cost of services and the
    # interest it states beside its benefits.
    "CostOfGoodsAndServicesSold": ("BenefitsLossesAndExpenses", 1.0),
    "InterestExpenseNonoperating": ("BenefitsLossesAndExpenses", 1.0),
  },
  "IS-reit": {
    _PRETAX: ("ProfitLoss", 1.0),
    "OperatingExpenses": ("CostsAndExpenses", 1.0),
  },
  # Equity with the minority's share is shareholders' equity and that share:
  # the two totals of equity are one above the other, never side by side.
  "BS-insurer": {"StockholdersEquity": (_ALL_EQUITY, 1.0)},
  "BS-bank": {
    "StockholdersEquity": (_ALL_EQUITY, 1.0),
    "MinorityInterest": (_ALL_EQUITY, 1.0),
  },
}
# And where the rows filers add straight into one total belong under a total
# inside it: network -> the outer total -> (the inner one, the rows that stay).
# A real estate trust's profit or loss is income before tax less tax, with the
# operating and other lines in income before tax; its total of costs and
# expenses is its operating expenses and the interest beside them. The row for
# an outer total's remainder stays with it.
_WITHIN: dict[str, dict[str, tuple[str, tuple[str, ...]]]] = {
  "IS-reit": {
    "ProfitLoss": (
      _PRETAX,
      (
        "IncomeTaxExpenseBenefit",
        "IncomeLossFromContinuingOperationsIncludingPortionAttributableToNoncontrollingInterest",
        "IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments",
      ),
    ),
    "CostsAndExpenses": (
      "OperatingExpenses",
      ("OtherCostAndExpenseOperating", "InterestExpenseOperating"),
    ),
  },
}
_REMAINDER = "NotSeparatelyReported"


def chain_totals(
  nodes: list[dict[str, Any]],
  chains: dict[str, dict[str, tuple[str, float]]] | None = None,
  within: dict[str, dict[str, tuple[str, tuple[str, ...]]]] | None = None,
) -> list[dict[str, Any]]:
  """Every sector network with its chain of totals as ``_CHAINS`` and
  ``_WITHIN`` set it.

  A row of the chain is moved under its total, in the presentation and in the
  calculation, at the weight given; a row the network does not have, or whose
  total it does not have, is left alone. A row that adds straight into an
  outer total of ``_WITHIN`` is moved under the inner one at the weight it
  had. Run on nodes already so, it changes nothing."""
  given = _CHAINS if chains is None else chains
  within = (_WITHIN if chains is None else {}) if within is None else within
  chains = {name: dict(given.get(name, {})) for name in {*given, *within}}
  for node in nodes:
    if (
      node.get("@type") != "rs:Association"
      or node.get("associationType") != "calculation"
    ):
      continue
    name = str(node.get("role") or "").removeprefix(_PKG).removeprefix("calc/")
    rule = within.get(name, {}).get(local(node["from"]["@id"]))
    row = local(node["to"]["@id"])
    if rule is None or row in chains[name]:
      continue
    inner, stay = rule
    if row != inner and row not in stay and not row.endswith(_REMAINDER):
      chains[name][row] = (inner, node["weight"])

  def network(node: dict[str, Any]) -> str | None:
    if node.get("@type") != "rs:Association":
      return None
    name = str(node.get("role") or "").removeprefix(_PKG).removeprefix("calc/")
    return name if name in chains else None

  held: dict[str, set[str]] = defaultdict(set)
  summed: set[tuple[str, str]] = set()
  for node in nodes:
    name = network(node)
    if name is None:
      continue
    if node["associationType"] == "presentation":
      held[name].update((node["from"]["@id"], node["to"]["@id"]))
    elif node["associationType"] == "calculation":
      summed.add((name, node["to"]["@id"]))
  out: list[dict[str, Any]] = []
  for node in nodes:
    name = network(node)
    kind = node.get("associationType")
    link = chains[name].get(local(node["to"]["@id"])) if name else None
    if name is None or link is None or kind not in ("presentation", "calculation"):
      out.append(node)
      continue
    total, weight = rs(link[0]), link[1]
    row = node["to"]["@id"]
    if total not in held[name]:
      out.append(node)
      continue
    role = _PKG + name
    old, tag = _arc_tag(role, node["from"]["@id"], row), _arc_tag(role, total, row)
    moved = node | {"@id": node["@id"].replace(old, tag), "from": {"@id": total}}
    if kind == "calculation":
      moved["weight"] = weight
    out.append(moved)
    if kind == "presentation" and (name, row) not in summed:
      out.append(
        {
          "@id": f"_:filer-calc-{tag}",
          "from": {"@id": total},
          "to": {"@id": row},
          "associationType": "calculation",
          "role": f"{_PKG}calc/{name}",
          "weight": weight,
          "order": node.get("order"),
          "@type": "rs:Association",
          "arcrole": _SUMMATION,
        }
      )
  return out


# Two names a sector's filers give one total: network -> the name -> the row
# that is the total. An insurer's total of expenses is benefits, losses and
# expenses; some tag it costs and expenses, some operating expenses, and as
# three rows each held a part of what the others should.
_SAME: dict[str, dict[str, str]] = {
  "IS-insurer": {
    "OperatingExpenses": "BenefitsLossesAndExpenses",
    "CostsAndExpenses": "BenefitsLossesAndExpenses",
  },
}


def merge_totals(
  nodes: list[dict[str, Any]], same: dict[str, dict[str, str]] | None = None
) -> list[dict[str, Any]]:
  """Every sector network with each total of ``_SAME`` on one row.

  The name stops being a row: what added into it adds into the row at the
  weight it had, its own row for the remainder goes, and a placement-option
  arc says the name is another form of the row, so a report that states the
  total under that name is read as stating the row. Run on nodes already so,
  it changes nothing."""
  same = _SAME if same is None else same

  def network(node: dict[str, Any]) -> str | None:
    if node.get("@type") != "rs:Association":
      return None
    name = str(node.get("role") or "").removeprefix(_PKG).removeprefix("calc/")
    return name if name in same else None

  have: set[tuple[str, str, str, str]] = set()
  rows: dict[str, set[str]] = defaultdict(set)
  for node in nodes:
    name = network(node)
    if name is not None:
      up, down = node["from"]["@id"], node["to"]["@id"]
      have.add((name, node["associationType"], up, down))
      if node["associationType"] == "presentation":
        rows[name].update((up, down))
  out: list[dict[str, Any]] = []
  for node in nodes:
    name = network(node)
    if name is None:
      out.append(node)
      continue
    kind = node["associationType"]
    up, down = node["from"]["@id"], node["to"]["@id"]
    merged = {rs(q): rs(row) for q, row in same[name].items() if rs(row) in rows[name]}
    if down in merged and kind != "definition":
      continue
    if up not in merged:
      out.append(node)
      continue
    row = merged[up]
    if local(down).endswith(_REMAINDER) or (name, kind, row, down) in have:
      continue
    role = _PKG + name
    old, tag = _arc_tag(role, up, down), _arc_tag(role, row, down)
    out.append(node | {"@id": node["@id"].replace(old, tag), "from": {"@id": row}})
  for name, names in same.items():
    for q, row in names.items():
      known = (name, "presentation", rs(row), rs(q)) in have or any(
        (name, "presentation", up, rs(q)) in have for up in rows[name]
      )
      if known and (name, "definition", rs(row), rs(q)) not in have:
        out.append(
          {
            "@id": f"_:filer-option-{_arc_tag(_PKG + name, row, q)}",
            "@type": "rs:Association",
            "from": {"@id": rs(row)},
            "to": {"@id": rs(q)},
            "associationType": "definition",
            "arcrole": _OPTION,
            "role": _PKG + name,
          }
        )
  return out


def _anchor(role: str, row: str, name: str) -> dict[str, Any]:
  return {
    "@id": f"_:filer-anchor-{role.removeprefix(_PKG).lower()}-{local(name)}",
    "@type": "rs:Association",
    "from": {"@id": rs(row)},
    "to": {"@id": rs(name)},
    "associationType": "definition",
    "arcrole": _BREAKDOWN,
    "role": role,
  }


def corporate(package: Package, reports: list[list[ReportLine]]) -> None:
  """The Default Style's rows, plus what corporate filers report beside them."""
  default = load_style()
  filers: dict[tuple[str, str], set[int]] = defaultdict(set)
  under: dict[tuple[str, str], Counter[str | None]] = defaultdict(Counter)
  for n, lines in enumerate(reports):
    for statement in STATEMENTS:
      stated = [line for line in lines if line.statement == statement]
      if not stated:
        continue
      for name, placement in place(stated, default).items():
        if placement.how in (OTHER, UNPLACED) and name.startswith("us-gaap:"):
          filers[(statement, name)].add(n)
          under[(statement, name)][placement.under] += 1
  floor = ROW_SHARE * len(reports)
  presentation = json.loads(
    (PACKAGES / "rs-gaap-presentation/v1/taxonomy.jsonld").read_text()
  )["@graph"]
  calculation = json.loads(
    (PACKAGES / "rs-gaap-calculations/v1/taxonomy.jsonld").read_text()
  )["@graph"]
  networks: dict[str, str] = {}
  for statement, (network, calc_name) in DEFAULT_NETWORKS.items():
    networks[statement] = network
    role, calc = package.network("Corporate", network, STATEMENTS[statement][1])
    rows = set(default.rows[statement])
    totals = default.totals[statement]
    top = 0.0
    heading: str | None = None
    for arc in presentation:
      if arc.get("role") == f"{_ROLES}rs-gaap-presentation/{network}":
        order = float(arc.get("order") or 0.0)
        top = max(top, order)
        if "Supplemental" in arc["from"]["@id"]:
          heading = arc["from"]["@id"]
        package.row(role, calc, arc["from"]["@id"], arc["to"]["@id"], order, None)
    for arc in calculation:
      if (
        arc.get("role") == f"{_ROLES}rs-gaap-calculations/{calc_name}"
        and arc["from"]["@id"] in rows
        and arc["to"]["@id"] in rows
      ):
        package.nodes.append(
          {
            "@id": "_:filer-calc-"
            + _arc_tag(role, arc["from"]["@id"], arc["to"]["@id"]),
            "from": arc["from"],
            "to": arc["to"],
            "associationType": "calculation",
            "role": calc,
            "weight": arc.get("weight", 1.0),
            "order": arc.get("order"),
            "@type": "rs:Association",
            "arcrole": _SUMMATION,
          }
        )
    root = next(iter(sorted(totals)))
    added = sorted(
      (
        (len(who), name)
        for (st, name), who in filers.items()
        if st == statement and len(who) >= floor and rs(name) not in rows
      ),
      reverse=True,
    )
    for _, name in added:
      known = "us-gaap:" + local(name) in package.corpus.meta or rs(name) in (
        package.library
      )
      if not known:
        continue
      stated_under = under[(statement, name)].most_common(1)[0][0]
      parent = rs(_UNDER.get(local(stated_under or ""), stated_under or "")) or None
      if local(name).startswith("CostOfGoodsAndServiceExcluding"):
        parent = "rs-gaap:CostOfRevenue"
      if parent not in totals:
        parent = None
      top += 10.0
      weight = None
      if parent:
        weight = 1.0 if package.balance(name) == package.balance(parent) else -1.0
      package.row(role, calc, parent or heading or root, package.use(name), top, weight)
    for total in _CORPORATE_REMAINDERS[statement]:
      top += 10.0
      row = package.remainder(total)
      package.row(role, calc, rs(total), row, top, 1.0)
      package.other(role, rs(total), row)
    if statement == "cashflow" and heading:
      # What the statement lists outside its totals: non-cash activity and
      # other supplemental disclosures, which add into nothing.
      row = package.remainder(
        "SupplementalCashFlowInformation",
        "What a cash flow statement lists outside its totals on lines the style "
        "does not name: non-cash activity and other supplemental disclosures. "
        "Not a standard element, and not an amount that adds into anything.",
      )
      package.row(role, calc, heading, row, top + 10.0, None)
      package.other(role, heading, row)
    package.anchor(role, statement)
  package.style("Corporate", "BSC-CORP-IS02-CF1-FILER", networks)


def sector(
  package: Package, name: str, code: str, reports: list[list[ReportLine]]
) -> None:
  """A style derived from one sector's filers, every other one of them."""
  sample = reports[0::2]
  floor = max(MIN_FILERS, SECTOR_ROW_SHARE * len(sample))
  networks: dict[str, str] = {}
  for statement, (prefix, block_type, heading) in STATEMENTS.items():
    count: Counter[str] = Counter()
    into: dict[str, Counter[tuple[str, float]]] = defaultdict(Counter)
    for lines in sample:
      for line in lines:
        if line.statement != statement or not line.name.startswith("us-gaap:"):
          continue
        count[line.name] += 1
        if line.calc_parent and line.calc_parent.startswith("us-gaap:"):
          into[line.name][(line.calc_parent, line.calc_weight)] += 1
    rows = {q for q, n in count.items() if n >= floor}
    parent: dict[str, tuple[str, float]] = {}
    for q in rows:
      options = [(k, n) for k, n in into[q].items() if k[0] in rows and k[0] != q]
      if options:
        best, n = max(options, key=lambda option: (option[1], option[0]))
        if n >= PARENT_SHARE * count[q]:
          parent[q] = best
    for q in sorted(parent):  # a loop in the filers' trees has no top
      seen, at = {q}, q
      while at in parent:
        at = parent[at][0]
        if at in seen:
          del parent[min(seen, key=lambda one: (count[one], one))]
          break
        seen.add(at)
    while True:  # a total too few state is a plain row; its parts move up
      weak = {p for p, _ in parent.values() if count[p] < TOTAL_SHARE * len(sample)}
      if not weak:
        break
      for q, (p, weight) in list(parent.items()):
        if p in weak:
          if p in parent:
            parent[q] = (parent[p][0], weight * parent[p][1])
          else:
            del parent[q]
    totals = {p for p, _ in parent.values()}
    network = f"{prefix}-{name.lower()}"
    networks[statement] = network
    role, calc = package.network(name, network, block_type)
    top = package.use("us-gaap:" + heading)
    order = 0.0
    for q in sorted(rows, key=lambda one: (-count[one], one)):
      order += 10.0
      above = parent.get(q)
      package.row(
        role,
        calc,
        package.use(above[0]) if above else top,
        package.use(q),
        order,
        above[1] if above else None,
      )
    for total in sorted(totals, key=lambda one: (-count[one], one)):
      named = [
        q
        for q, (p, _) in parent.items()
        if p == total
        and "Other" in local(q)
        and q not in totals
        and count[q] >= OTHER_SHARE * len(sample)
      ]
      if named:
        row = rs(max(named, key=lambda one: (count[one], one)))
      else:
        order += 10.0
        row = package.remainder(total)
        package.row(role, calc, rs(total), row, order, 1.0)
      package.other(role, rs(total), row)
    package.anchor(role, statement)
  package.style(name, code, networks)


def main() -> None:
  parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n", 1)[0])
  parser.add_argument("corpus", type=Path, help="the file stage_filer_corpus wrote")
  args = parser.parse_args()
  corpus = Corpus(args.corpus)
  by_shape: dict[str, list[list[ReportLine]]] = defaultdict(list)
  for _, lines in corpus.reports():
    by_shape[shape_of(lines)].append(lines)
  package = Package(corpus)
  corporate(package, by_shape["corporate"])
  for shape, name, code in SECTORS:
    sector(package, name, code, by_shape[shape])
  package.nodes = open_on_profit_loss(package.nodes)
  package.nodes = chain_totals(package.nodes)
  package.nodes = merge_totals(package.nodes)
  styles = json.loads(
    (PACKAGES / "rs-gaap-reporting-styles/v1/taxonomy.jsonld").read_text()
  )
  document = {
    "@context": styles["@context"],
    "standard": "rs-gaap-filer-styles",
    "version": "v1",
    "taxonomy_type": "reporting_extension",
    "namespace_uri": "https://robosystems.ai/taxonomy/rs-gaap/filer-styles/v1/",
    "origin": "native",
    "created_at": "2026-12-19",
    "default_block_type": "custom",
    "description": (
      "Reporting Styles for statements as public filers present them, kept apart "
      "from the Styles a ledger renders until they are proven. The Corporate "
      "Filer style is the Default Style's rows plus the face lines most filers "
      "report that Default has no row for; the Bank, Insurer and Reit Filer "
      "styles are first drafts derived from those filers' own statements. Each "
      "style adds up in calculation networks of its own. Not in the rs-gaap "
      "manifest, so not seeded: read from this file by report standardization. "
      "Rows whose standard names rs-gaap does not have are declared here under "
      "those names; a concept named ...NotSeparatelyReported is not a standard "
      "element and takes what a total's named rows do not. A placement-breakdown "
      "arc in a style's network anchors a standard name to the row that takes "
      "it there. Written by "
      "robosystems.taxonomy.scripts.generate_filer_styles; meant to converge "
      "into rs-gaap-reporting-styles."
    ),
    "@graph": [package.elements[k] for k in sorted(package.elements)] + package.nodes,
  }
  OUT.parent.mkdir(parents=True, exist_ok=True)
  OUT.write_text(json.dumps(document, indent=2) + "\n")
  print(
    f"wrote {OUT}: {len(package.elements)} concepts declared, "
    f"{len(package.nodes)} other nodes; "
    + ", ".join(f"{shape} {len(found)}" for shape, found in sorted(by_shape.items()))
  )


if __name__ == "__main__":
  main()
