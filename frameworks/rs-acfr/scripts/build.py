"""Build the draft ``rs-acfr`` framework packages from the curation below.

``rs-acfr`` is the roll-up tree for a government's government-wide statements
(Statement of Net Position, Statement of Activities). GASB's taxonomy names
the lines and ships no calculations; this framework says what adds up to what,
so a report's own lines derive the same subtotals whatever it prints.

The curation is the tree tables and the ``BRIDGE`` rules in this file. Running the
script rewrites the packages under ``frameworks/rs-acfr/``:

  uv run python frameworks/rs-acfr/scripts/build.py \
    --gasb-xsd /path/to/gasb-exposure-2026.xsd

``--gasb-xsd`` is GASB's schema, read for concept names only, and only for the
bridge. Without it the bridge package is left as it is.

The framework is a draft: it has no top-level manifest, so discovery does not
see it and nothing seeds it. See ``frameworks/rs-acfr/README.md``.
"""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

# The framework is a draft the platform does not read, so its builder lives
# with it and imports nothing from the platform.
FRAMEWORKS_DIR = Path(__file__).resolve().parents[2]

NS = "https://robosystems.ai/taxonomy/rs-acfr/v1/"
GASB_NS = "http://gasb.org/gaap/2026/exposure#"
ROLE = "https://robosystems.ai/taxonomy/rs-acfr/roles/"
SUMMATION = "http://www.xbrl.org/2003/arcrole/summation-item"
PARENT_CHILD = "http://www.xbrl.org/2003/arcrole/parent-child"

# One line per element: indentation nests it under its total. Columns:
# name | balance (d, c or n for none) | label. An element GASB's taxonomy also
# has carries GASB's name, so a report tagged with it has stated the element.
# Sections: (structure key, title, block type, period type, lines).
NET_POSITION = """
Assets | d | Total assets
  CashCashEquivalentsAndInvestments | d | Cash, cash equivalents and investments
  ReceivablesNet | d | Receivables, net
  InternalBalanceAssets | d | Internal balances
  InventoriesAndPrepaidAssets | d | Inventories and prepaid assets
  RestrictedAssets | d | Restricted assets
  CapitalAssets | d | Capital assets, net
    NondepreciableCapitalAssets | d | Capital assets not being depreciated
    DepreciableCapitalAssetsNet | d | Capital assets being depreciated, net
  NetPensionAndOtherPostemploymentBenefitsAssets | d | Net pension and OPEB assets
  OtherAssets | d | Other assets
DeferredOutflowsOfResources | d | Total deferred outflows of resources
  DeferredOutflowsOfResourcesAssociatedWithPensions | d | Deferred outflows related to pensions
  DeferredOutflowsOfResourcesAssociatedWithOtherPostemploymentBenefits | d | Deferred outflows related to OPEB
  DeferredOutflowsOfResourcesAssociatedWithRefundingsOfDebt | d | Deferred outflows from refundings of debt
  OtherDeferredOutflowsOfResources | d | Other deferred outflows of resources
Liabilities | c | Total liabilities
  PayablesAndAccruedLiabilities | c | Payables and accrued liabilities
  UnearnedRevenues | c | Unearned revenues
  OtherLiabilities | c | Other liabilities
  LongTermLiabilities | c | Long-term liabilities
    LongTermLiabilitiesDueInOneYear | c | Long-term liabilities due within one year
    LongTermLiabilitiesDueInMoreThanOneYear | c | Long-term liabilities due in more than one year
DeferredInflowsOfResources | c | Total deferred inflows of resources
  DeferredInflowsOfResourcesAssociatedWithPensions | c | Deferred inflows related to pensions
  DeferredInflowsOfResourcesAssociatedWithOtherPostemployementBenefits | c | Deferred inflows related to OPEB
  DeferredInflowsOfResourcesAssociatedWithLeases | c | Deferred inflows related to leases
  DeferredInflowsOfResourcesAssociatedWithRefundingsOfDebt | c | Deferred inflows from refundings of debt
  OtherDeferredInflowsOfResources | c | Other deferred inflows of resources
NetPosition | c | Total net position
  NetInvestmentInCapitalAssets | c | Net investment in capital assets
  NetPositionRestricted | c | Restricted net position
  NetPositionUnrestrictedDeficit | n | Unrestricted net position (deficit)
"""

ACTIVITIES = """
ChangeInNetPosition | c | Change in net position
  NetExpenseRevenueAndChangesInNetPosition | c | Net (expense) revenue
  GeneralRevenuesAndTransfers | c | General revenues, contributions, special items and transfers
    GeneralRevenues | c | Total general revenues
      Taxes | c | Taxes
        IncomeTax | c | Income taxes
          PersonalIncomeTax | c | Personal income taxes
          CorporateIncomeTax | c | Corporate income taxes
          OtherIncomeTaxes | c | Other income taxes
        SalesAndUseTax | c | Sales and use taxes
        PropertyTaxes | c | Property taxes
        MotorFuelAndTransportationTaxes | c | Motor fuel and other transportation taxes
        OtherTaxes | c | Other taxes
      UnrestrictedInvestmentEarnings | c | Unrestricted investment earnings
      UnrestrictedGrantsAndContributions | c | Grants and contributions not restricted to specific programs
      OtherGeneralRevenues | c | Other general revenues
    ContributionsToEndowmentsAndPermanentFunds | c | Contributions to endowments and permanent funds
    SpecialAndExtraordinaryItems | c | Special and extraordinary items
    TransfersNet | n | Transfers
"""

# A second way of reaching a total, each its own structure so the two do not add.
IDENTITIES = [
  (
    "net-position-identity",
    "Net position = assets + deferred outflows - liabilities - deferred inflows",
    "NetPosition",
    [
      ("Assets", 1),
      ("DeferredOutflowsOfResources", 1),
      ("Liabilities", -1),
      ("DeferredInflowsOfResources", -1),
    ],
  ),
  (
    "net-expense-revenue",
    "Net (expense) revenue = program revenues - expenses",
    "NetExpenseRevenueAndChangesInNetPosition",
    [("ProgramRevenues", 1), ("Expenses", -1)],
  ),
  (
    "program-revenues",
    "Program revenues by type",
    "ProgramRevenues",
    [
      ("ChargesForServices", 1),
      ("OperatingGrantsAndContributions", 1),
      ("CapitalGrantsAndContributions", 1),
    ],
  ),
]

# Elements no tree above places: (name, balance, period type, label).
EXTRA = [
  ("ProgramRevenues", "c", "duration", "Program revenues"),
  ("ChargesForServices", "c", "duration", "Charges for services"),
  (
    "OperatingGrantsAndContributions",
    "c",
    "duration",
    "Operating grants and contributions",
  ),
  (
    "CapitalGrantsAndContributions",
    "c",
    "duration",
    "Capital grants and contributions",
  ),
  ("Expenses", "d", "duration", "Expenses"),
]

# Axes and their members. A report states each value for one member of each.
AXES = {
  "FinancialReportingEntityAxis": (
    "Reporting entity",
    [
      (
        "PrimaryGovernmentIncludingBlendedComponentUnitsMember",
        "Primary government",
        None,
      ),
      (
        "GovernmentalActivitiesMember",
        "Governmental activities",
        "PrimaryGovernmentIncludingBlendedComponentUnitsMember",
      ),
      (
        "BusinessTypeActivitiesMember",
        "Business-type activities",
        "PrimaryGovernmentIncludingBlendedComponentUnitsMember",
      ),
      (
        "DiscretelyPresentedComponentUnitsMember",
        "Discretely presented component units",
        None,
      ),
    ],
  ),
  "FunctionAxis": (
    "Function or program",
    [
      ("AllFunctionsMember", "All functions", None),
      ("GeneralGovernmentMember", "General government", "AllFunctionsMember"),
      ("EducationMember", "Education", "AllFunctionsMember"),
      (
        "HealthAndHumanServicesMember",
        "Health and human services",
        "AllFunctionsMember",
      ),
      (
        "PublicSafetyAndJusticeMember",
        "Public safety and justice",
        "AllFunctionsMember",
      ),
      ("TransportationMember", "Transportation", "AllFunctionsMember"),
      (
        "NaturalResourcesAndEnvironmentMember",
        "Natural resources and environment",
        "AllFunctionsMember",
      ),
      (
        "EconomicDevelopmentAndRegulationMember",
        "Economic development and regulation",
        "AllFunctionsMember",
      ),
      ("HousingAndCommunityMember", "Housing and community", "AllFunctionsMember"),
      ("CultureAndRecreationMember", "Culture and recreation", "AllFunctionsMember"),
      (
        "IntergovernmentalRevenueSharingMember",
        "Intergovernmental revenue sharing",
        "AllFunctionsMember",
      ),
      (
        "InterestOnLongTermDebtMember",
        "Interest on long-term debt",
        "AllFunctionsMember",
      ),
      (
        "UnemploymentCompensationMember",
        "Unemployment compensation",
        "AllFunctionsMember",
      ),
      ("LotteryAndGamingMember", "Lottery and gaming", "AllFunctionsMember"),
      (
        "HigherEducationInstitutionsMember",
        "Colleges and universities",
        "AllFunctionsMember",
      ),
      (
        "UtilitiesAndEnterprisesMember",
        "Utilities and other enterprises",
        "AllFunctionsMember",
      ),
      ("OtherFunctionsMember", "Other functions", "AllFunctionsMember"),
    ],
  ),
}

# GASB concept -> the rs-acfr element it is a part of. An element that GASB
# also has carries GASB's own name, so those need no rule: `build` leaves a
# concept with an element's name out of the bridge. First match wins; a pattern
# is matched against the whole local name. A target of "" leaves the concept
# out on purpose: gross amounts, allowances and accumulated depreciation, since
# the tree is net, and the totals GASB prints across two of its sections.
BRIDGE: list[tuple[str, str]] = [
  (
    r"AssetsAndDeferredOutflowsOfResources|"
    r"LiabilitiesAndDeferredInflowsOfResources(NetPosition|FundBalance)?",
    "",
  ),
  (r"NetPositionRestricted.+", "NetPositionRestricted"),
  (r"ExpensesAfterAllocationOfIndirectExpenses", "Expenses"),
  (
    r"UnusualOrInfrequentItems|SpecialItems|ExtraordinaryItems",
    "SpecialAndExtraordinaryItems",
  ),
  # assets
  (r".*(Gross|AllowanceForUncollectibleAmounts)", ""),
  (r".*AccumulatedDepreciation.*", ""),
  (
    r"Cash|CashAndCashEquivalents.*|Pooled.*",
    "CashCashEquivalentsAndInvestments",
  ),
  (
    r"Investments|InvestmentsHeld.*|EquityInterestOwnerships",
    "CashCashEquivalentsAndInvestments",
  ),
  (r".*Receivable.*Net|DueFromFiduciaryFunds", "ReceivablesNet"),
  (r"Inventories|PrepaidAssets", "InventoriesAndPrepaidAssets"),
  (
    r".*NotBeingDepreciated|ConstructionInProgress|SoftwareInProgress",
    "NondepreciableCapitalAssets",
  ),
  (
    r"(Buildings.*|Software|.*Improvements|LandAndWaterRights|"
    r"VehiclesMachineryAndEquipment|IntangibleCapitalAssets|IntangibleRightToUseAssets|"
    r"InfrastructureAssets|TangibleCapitalAssets|WorksOfArtAndHistoricalTreasures)Net",
    "DepreciableCapitalAssetsNet",
  ),
  (
    r"Net(Pension|OtherPostemploymentBenefits)Assets",
    "NetPensionAndOtherPostemploymentBenefitsAssets",
  ),
  (
    r".*AssetPosition|SecurityLendingCollateral|RegulatoryAssets|BenefitInterestAssets",
    "OtherAssets",
  ),
  # deferred outflows and inflows
  (r"DeferredOutflowsOfResourcesAssociatedWith.*", "OtherDeferredOutflowsOfResources"),
  (r"DeferredInflowsOfResourcesAssociatedWith.*", "OtherDeferredInflowsOfResources"),
  # liabilities
  (r".*DueWithinOneYear|.*PayableWithinOneYear", "LongTermLiabilitiesDueInOneYear"),
  (r".*DueInMoreThanOneYear", "LongTermLiabilitiesDueInMoreThanOneYear"),
  (
    r"(Net|Total)(Pension|OtherPostemploymentBenefits)Liability|.*PostemploymentBenefitsLiabilities",
    "LongTermLiabilities",
  ),
  (r"UnearnedRevenues.+|UnearnedHealthInsurancePremiums", "UnearnedRevenues"),
  (
    r"Payables|AccountsPayable|AccruedLiabilities|.*Payable|PayableTo.*|DueToFiduciaryFunds",
    "PayablesAndAccruedLiabilities",
  ),
  (
    r"FundsHeldForOthers|SecurityLendingObligations|.*LiabilityPosition|LinesOfCredits|"
    r"InternalBalancesLiabilities|SelfInsuranceLiabilities|EscheatAndUnclaimedPropertyLiabilities",
    "OtherLiabilities",
  ),
  # general revenues
  (r"TaxRevenuesAndTaxRelatedRevenues", "Taxes"),
  (r"SalesTax|UseTax", "SalesAndUseTax"),
  (r"RealPropertyTax|PersonalPropertyTax|AdValoremTax", "PropertyTaxes"),
  (
    r"MotorFuelTax|SpecialFuelsTax|HighwayUseTax|RentalVehicleTax",
    "MotorFuelAndTransportationTaxes",
  ),
  (r"[A-Z][A-Za-z]*Tax", "OtherTaxes"),
  (r"InvestmentIncomeLossRevenue", "UnrestrictedInvestmentEarnings"),
  (r"MiscellaneousRevenue", "OtherGeneralRevenues"),
]


def bridge_target(local: str) -> str | None:
  """The element a GASB concept is a part of: "" when it is left out on
  purpose, None when no rule names it."""
  return next((to for pattern, to in BRIDGE if re.fullmatch(pattern, local)), None)


XS = "{http://www.w3.org/2001/XMLSchema}"
XBRLI = "{http://www.xbrl.org/2003/instance}"


def gasb_concepts(xsd: Path) -> dict[str, dict[str, str | None]]:
  """Every element GASB's schema declares, by local name, read by attribute
  name so the order they are written in does not matter."""
  from lxml import etree  # only the bridge build reads a schema

  # A local schema the developer names on the command line, read for names only.
  root = etree.parse(str(xsd)).getroot()
  return {
    node.get("name"): {
      "type": (node.get("type") or "").split(":")[-1],
      "abstract": node.get("abstract", "false"),
      "period": node.get(f"{XBRLI}periodType"),
      "balance": node.get(f"{XBRLI}balance"),
    }
    for node in root.iter(f"{XS}element")
    if node.get("name")
  }


# The elements GASB's taxonomy also has, which carry GASB's names and are cited
# with its prefix. The build holds this to GASB's schema when one is given.
GASB_NAMED = frozenset({
  "Assets",
  "BusinessTypeActivitiesMember",
  "CapitalAssets",
  "CashCashEquivalentsAndInvestments",
  "ChangeInNetPosition",
  "ChargesForServices",
  "CorporateIncomeTax",
  "DeferredInflowsOfResources",
  "DeferredInflowsOfResourcesAssociatedWithLeases",
  "DeferredInflowsOfResourcesAssociatedWithOtherPostemployementBenefits",
  "DeferredInflowsOfResourcesAssociatedWithPensions",
  "DeferredInflowsOfResourcesAssociatedWithRefundingsOfDebt",
  "DeferredOutflowsOfResources",
  "DeferredOutflowsOfResourcesAssociatedWithOtherPostemploymentBenefits",
  "DeferredOutflowsOfResourcesAssociatedWithPensions",
  "DeferredOutflowsOfResourcesAssociatedWithRefundingsOfDebt",
  "DepreciableCapitalAssetsNet",
  "DiscretelyPresentedComponentUnitsMember",
  "Expenses",
  "FinancialReportingEntityAxis",
  "GovernmentalActivitiesMember",
  "IncomeTax",
  "InternalBalanceAssets",
  "Liabilities",
  "LongTermLiabilitiesDueInMoreThanOneYear",
  "LongTermLiabilitiesDueInOneYear",
  "NetExpenseRevenueAndChangesInNetPosition",
  "NetInvestmentInCapitalAssets",
  "NetPensionAndOtherPostemploymentBenefitsAssets",
  "NetPosition",
  "NetPositionAbstract",
  "NetPositionRestricted",
  "NetPositionUnrestrictedDeficit",
  "NondepreciableCapitalAssets",
  "PersonalIncomeTax",
  "PrimaryGovernmentIncludingBlendedComponentUnitsMember",
  "ProgramRevenues",
  "ReceivablesNet",
  "SalesAndUseTax",
  "Taxes",
  "TransfersNet",
  "UnearnedRevenues",
})  # fmt: skip

BALANCE = {"d": "debit", "c": "credit", "n": None}

# What a roll-up needs to read a report against this framework, written to
# roll-up/v1.json: where a column and a part are found on a fact. It is GASB's
# way of stating a value, kept as data so the tool that rolls reports up holds
# none of it.
ROLL_UP = {
  "column_axis": "FinancialReportingEntityAxis",
  "columns": {
    "primary": "PrimaryGovernmentIncludingBlendedComponentUnitsMember",
    "governmental": "GovernmentalActivitiesMember",
    "business": "BusinessTypeActivitiesMember",
    "component": "DiscretelyPresentedComponentUnitsMember",
  },
  # an axis every value names, and the member a government-wide value names
  "fixed_axes": {"BasisOfAccountingAxis": "AccrualBasisMember"},
  # a typed axis that names a government's own line: always a part
  "part_axes": ["IdentifierOfCustomLineItemAxis"],
  # an axis whose member says which element the value is
  "member_elements": {
    "TypeOfProgramRevenuesAxis": {
      "ProgramRevenuesFromChargesForServicesMember": "ChargesForServices",
      "ProgramRevenuesFromOperatingGrantsAndContributionsMember": (
        "OperatingGrantsAndContributions"
      ),
      "ProgramRevenuesFromCapitalGrantsAndContributionsMember": (
        "CapitalGrantsAndContributions"
      ),
    },
  },
}


def _context() -> dict:
  """The library's own package context, with this framework's two prefixes."""
  path = (
    FRAMEWORKS_DIR / "fac" / "packages" / "fac-presentation" / "v1" / "taxonomy.jsonld"
  )
  context = dict(json.loads(path.read_text())["@context"])
  context["rs-acfr"] = NS
  context["gasb"] = GASB_NS
  return context


def _tree(text: str) -> list[tuple[str, str | None, str | None, str]]:
  """(name, parent, balance, label) for each line, in order."""
  rows: list[tuple[str, str | None, str | None, str]] = []
  stack: list[tuple[int, str]] = []
  for line in text.splitlines():
    if not line.strip():
      continue
    depth = (len(line) - len(line.lstrip())) // 2
    name, balance, label = (part.strip() for part in line.strip().split("|"))
    while stack and stack[-1][0] >= depth:
      stack.pop()
    rows.append((name, stack[-1][1] if stack else None, BALANCE[balance], label))
    stack.append((depth, name))
  return rows


def _element(
  name: str, label: str, period: str, balance: str | None, kind: str
) -> dict:
  abstract = kind != "concept"
  node: dict = {
    "@id": f"rs-acfr:{name}",
    "@type": "rs:Element",
    "http://www.w3.org/2000/01/rdf-schema#label": [
      {"@language": "en", "@value": label}
    ],
    "abstract": abstract,
    "monetary": not abstract,
    "elementType": kind,
    "https://robosystems.ai/vocab/itemType": [
      {"@value": "string" if abstract else "monetary"}
    ],
    "periodType": period,
    "source": "rs-acfr",
    "substitutionGroup": "xbrli:item",
    "https://robosystems.ai/vocab/internalId": [{"@value": f"rs-acfr:{name}"}],
  }
  if balance:
    node["balance"] = balance
  return node


def _structure(key: str, title: str, block_type: str) -> dict:
  return {
    "@id": f"_:rs-acfr-{key}",
    "@type": "rs:Structure",
    "roleUri": ROLE + key,
    "structureName": title,
    "blockType": block_type,
    "internalId": ROLE + key,
  }


def _arc(
  kind: str, key: str, n: int, frm: str, to: str, order: float, weight: float | None
) -> dict:
  node: dict = {
    "@id": f"_:rs-acfr-{kind[:4]}-{key}-arc-{n}",
    "@type": "rs:Association",
    "from": {"@id": frm},
    "to": {"@id": to},
    "associationType": kind,
    "role": ROLE + key,
    "order": order,
    "arcrole": SUMMATION if kind == "calculation" else PARENT_CHILD,
  }
  if weight is not None:
    node["weight"] = weight
  return node


def _write(path: Path, header: dict, graph: list[dict]) -> None:
  path.parent.mkdir(parents=True, exist_ok=True)
  doc = {"@context": _context(), **header, "@graph": graph}
  path.write_text(
    json.dumps(doc, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
  )


SECTIONS = [
  (
    "net-position",
    "Statement of Net Position",
    "balance_sheet",
    "instant",
    NET_POSITION,
  ),
  (
    "activities",
    "Statement of Activities: change in net position",
    "income_statement",
    "duration",
    ACTIVITIES,
  ),
]


def _cited(name: str) -> str:
  """An element as a report cites it: under GASB's prefix where GASB has it."""
  return f"{'gasb' if name in GASB_NAMED else 'rs-acfr'}:{name}"


def outline() -> str:
  """The tree as plain text: what a reader, or an agent naming a report's own
  line, needs of the framework without parsing the packages."""
  lines = [
    "# rs-acfr outline",
    "",
    "Generated by `frameworks/rs-acfr/scripts/build.py`. Do not edit.",
    "",
    "Each line is an element as it is cited, its label, and its balance. An indented",
    "element adds into the one above it. To place a report's own line, pick the lowest",
    "element that fits. Where none does, use the `Other` element of that group and say",
    "so; never add an element.",
    "",
    "An element GASB's taxonomy also has carries GASB's name and is cited as",
    "`gasb:<Name>`; it is not declared. The others are `rs-acfr:<Name>` and are",
    "declared, with the label, the balance and the period type given here.",
  ]
  for _key, title, _block, period, text in SECTIONS:
    when = "at the report date" if period == "instant" else "for the period"
    lines += ["", f"## {title} ({when})", "", "```"]
    for raw in text.splitlines():
      if raw.strip():
        indent = len(raw) - len(raw.lstrip())
        name, _balance, label = (part.strip() for part in raw.strip().split("|"))
        side = f" [{BALANCE[_balance]}]" if BALANCE[_balance] else ""
        lines.append(f"{' ' * indent}{_cited(name)}: {label}{side}")
    lines.append("```")
  lines += [
    "",
    "## Program revenues and expenses (for the period, by function)",
    "",
    "```",
  ]
  lines += [
    f"{_cited(name)}: {label} [{BALANCE[balance]}]"
    for name, balance, _period, label in EXTRA
  ]
  lines += ["```", "", "## Totals reached a second way", ""]
  for _key, title, _total, _terms in IDENTITIES:
    lines.append(f"- {title}")
  for axis, (label, members) in AXES.items():
    lines += ["", f"## {label}: `{_cited(axis)}`", "", "```"]
    for member, member_label, parent in members:
      lines.append(f"{'  ' if parent else ''}{_cited(member)}: {member_label}")
    lines.append("```")
  return "\n".join(lines) + "\n"


def build(root: Path, gasb_xsd: Path | None) -> dict[str, int]:
  elements: list[dict] = []
  presentation: list[dict] = []
  calculation: list[dict] = []
  names: set[str] = set()

  for key, title, block_type, period, text in SECTIONS:
    head = f"{key.title().replace('-', '')}Abstract"
    elements.append(_element(head, f"{title} [Abstract]", period, None, "abstract"))
    presentation.append(_structure(f"presentation/{key}", title, block_type))
    calculation.append(
      _structure(f"calculation/{key}", f"{title}: totals", "validation_rules")
    )
    for n, (name, parent, balance, label) in enumerate(_tree(text), start=1):
      names.add(name)
      elements.append(_element(name, label, period, balance, "concept"))
      presentation.append(
        _arc(
          "presentation",
          f"presentation/{key}",
          n,
          f"rs-acfr:{parent or head}",
          f"rs-acfr:{name}",
          float(n),
          None,
        )
      )
      if parent:
        calculation.append(
          _arc(
            "calculation",
            f"calculation/{key}",
            n,
            f"rs-acfr:{parent}",
            f"rs-acfr:{name}",
            float(n),
            1.0,
          )
        )

  for name, balance, period, label in EXTRA:
    names.add(name)
    elements.append(_element(name, label, period, BALANCE[balance], "concept"))
  for key, title, total, terms in IDENTITIES:
    calculation.append(_structure(f"calculation/{key}", title, "validation_rules"))
    for n, (term, weight) in enumerate(terms, start=1):
      calculation.append(
        _arc(
          "calculation",
          f"calculation/{key}",
          n,
          f"rs-acfr:{total}",
          f"rs-acfr:{term}",
          float(n),
          float(weight),
        )
      )

  for axis, (label, members) in AXES.items():
    key = re.sub(r"(?<!^)(?=[A-Z])", "-", axis.removesuffix("Axis")).lower()
    elements.append(_element(axis, f"{label} [Axis]", "duration", None, "axis"))
    presentation.append(_structure(f"members/{key}", f"{label}: members", "disclosure"))
    for n, (member, member_label, parent) in enumerate(members, start=1):
      elements.append(
        _element(member, f"{member_label} [Member]", "duration", None, "member")
      )
      presentation.append(
        _arc(
          "presentation",
          f"members/{key}",
          n,
          f"rs-acfr:{parent or axis}",
          f"rs-acfr:{member}",
          float(n),
          None,
        )
      )

  (root / "outline.md").write_text(outline(), encoding="utf-8")

  packages = root / "packages"
  _write(
    packages / "rs-acfr" / "v1" / "taxonomy.jsonld",
    {
      "standard": "rs-acfr",
      "version": "v1",
      "taxonomy_type": "reporting_standard",
      "namespace_uri": NS,
      "origin": "native",
      "description": (
        "Draft. The elements of a government's government-wide statements at the level "
        "reports compare: the totals of the Statement of Net Position and the Statement of "
        "Activities, the groups beneath them, and the axes a value is stated for."
      ),
    },
    elements,
  )
  _write(
    packages / "rs-acfr-presentation" / "v1" / "taxonomy.jsonld",
    {
      "standard": "rs-acfr-presentation",
      "version": "v1",
      "taxonomy_type": "mapping",
      "namespace_uri": NS + "presentation/",
      "description": "Draft. The order of the rs-acfr statements, and each axis's members.",
    },
    presentation,
  )
  _write(
    packages / "rs-acfr-calculations" / "v1" / "taxonomy.jsonld",
    {
      "standard": "rs-acfr-calculations",
      "version": "v1",
      "taxonomy_type": "mapping",
      "namespace_uri": NS + "calculations/",
      "description": (
        "Draft. What adds up to what: each rs-acfr total against the groups beneath it, "
        "and the identities that reach a total a second way. GASB's taxonomy ships none."
      ),
    },
    calculation,
  )
  counts = {
    "elements": len(elements),
    "presentation": len(presentation),
    "calculation": len(calculation),
  }

  if gasb_xsd is not None:
    gasb = gasb_concepts(gasb_xsd)
    kinds = {node["@id"].split(":")[1]: node for node in elements}
    wrong = []
    shared_names = frozenset(set(kinds) & set(gasb))
    if shared_names != GASB_NAMED:
      raise ValueError(
        "GASB_NAMED is not the elements GASB's schema has: "
        f"{sorted(shared_names ^ GASB_NAMED)}"
      )
    for name in sorted(set(kinds) & set(gasb)):
      ours, theirs = kinds[name], gasb[name]
      if ours["elementType"] != "concept":
        continue
      if (
        theirs["type"] != "monetaryItemType"
        or theirs["abstract"] != "false"
        or theirs["period"] != ours["periodType"]
        or theirs["balance"] != ours.get("balance")
      ):
        wrong.append(f"{name}: GASB has {theirs}")
    if wrong:
      raise ValueError(
        "an element with GASB's name must be GASB's concept:\n  " + "\n  ".join(wrong)
      )
    bridge: list[dict] = []
    shared = excluded = unmatched = monetary = 0
    for local, concept in gasb.items():
      if concept["type"] != "monetaryItemType" or concept["abstract"] != "false":
        continue
      monetary += 1
      if local in kinds:
        shared += 1
        continue
      target = bridge_target(local)
      if target is None:
        unmatched += 1
      elif not target:
        excluded += 1
      else:
        bridge.append(
          {"@id": f"gasb:{local}", "skos:broadMatch": [{"@id": f"rs-acfr:{target}"}]}
        )
    _write(
      root / "bridges" / "gasb-to-rs-acfr" / "v1" / "taxonomy.jsonld",
      {
        "standard": "gasb-to-rs-acfr",
        "version": "v1",
        "taxonomy_type": "mapping",
        "default_block_type": "taxonomy_mapping",
        "namespace_uri": NS + "gasb-to-rs-acfr/",
        "origin": "native",
        "description": (
          "Draft. Where a concept of GASB's 2026 exposure taxonomy is a part of an rs-acfr "
          "element: one arc from the GASB concept to the element that holds it. A concept "
          "that is an element has the element's name and needs no arc. A report tagged "
          "with GASB's names derives rs-acfr's subtotals through these."
        ),
      },
      bridge,
    )
    left_out = sorted(
      local
      for local, concept in gasb.items()
      if concept["type"] == "monetaryItemType"
      and concept["abstract"] == "false"
      and local not in kinds
      and bridge_target(local) == ""
    )
    counts["gasb_monetary_concepts"] = monetary
    counts["gasb_named_elements"] = shared
    counts["bridge"] = len(bridge)
    counts["gasb_excluded_on_purpose"] = excluded
    counts["gasb_unmatched"] = unmatched
  # The left-out list needs GASB's schema; without it the list is kept as it is.
  # In a folder of its own: a .json beside the packages would be read as the
  # framework's manifest.
  config_path = root / "roll-up" / "v1.json"
  config_path.parent.mkdir(parents=True, exist_ok=True)
  if gasb_xsd is None:
    left_out = (
      json.loads(config_path.read_text())["left_out"] if config_path.exists() else []
    )
  config = {
    "framework": "rs-acfr",
    "prefix": "rs-acfr",
    "namespace": NS,
    "source_prefix": "gasb",
    "source_namespace": GASB_NS.rstrip("#"),
    "elements": "packages/rs-acfr/v1/taxonomy.jsonld",
    "presentation": "packages/rs-acfr-presentation/v1/taxonomy.jsonld",
    "calculations": "packages/rs-acfr-calculations/v1/taxonomy.jsonld",
    "bridge": "bridges/gasb-to-rs-acfr/v1/taxonomy.jsonld",
    "statement_roles": [ROLE + f"presentation/{key}" for key, *_ in SECTIONS],
    "tree_roles": [ROLE + f"calculation/{key}" for key, *_ in SECTIONS],
    "derived_role": ROLE + "derived",
    "source_named": sorted(GASB_NAMED),
    **ROLL_UP,
    "left_out": left_out,
  }
  config_path.write_text(json.dumps(config, indent=2) + "\n", encoding="utf-8")
  return counts


def main() -> None:
  parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
  parser.add_argument("--gasb-xsd", type=Path, default=None)
  parser.add_argument("--root", type=Path, default=FRAMEWORKS_DIR / "rs-acfr")
  args = parser.parse_args()
  for key, value in build(args.root, args.gasb_xsd).items():
    print(f"{key}: {value}")


if __name__ == "__main__":
  main()
