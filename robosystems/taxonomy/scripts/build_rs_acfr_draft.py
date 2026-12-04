"""Build the draft ``rs-acfr`` framework packages from the curation below.

``rs-acfr`` is the roll-up tree for a government's government-wide statements
(Statement of Net Position, Statement of Activities). GASB's taxonomy names
the lines and ships no calculations; this framework says what adds up to what,
so a report's own lines derive the same subtotals whatever it prints.

The curation is the ``TREE`` and ``BRIDGE`` tables in this file. Running the
script rewrites the packages under ``frameworks/rs-acfr/``:

  uv run python -m robosystems.taxonomy.scripts.build_rs_acfr_draft \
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

from robosystems.taxonomy.discovery import FRAMEWORKS_DIR

NS = "https://robosystems.ai/taxonomy/rs-acfr/v1/"
GASB_NS = "http://gasb.org/gaap/2026/exposure#"
ROLE = "https://robosystems.ai/taxonomy/rs-acfr/roles/"
SUMMATION = "http://www.xbrl.org/2003/arcrole/summation-item"
PARENT_CHILD = "http://www.xbrl.org/2003/arcrole/parent-child"

# One line per element: indentation nests it under its total. A leading "-"
# subtracts. Columns: name | balance (d, c or n for none) | label.
# Sections: (structure key, title, block type, period type, lines).
NET_POSITION = """
Assets | d | Total assets
  CashAndInvestments | d | Cash, cash equivalents and investments
  ReceivablesNet | d | Receivables, net
  InternalBalances | d | Internal balances
  InventoriesAndPrepaidAssets | d | Inventories and prepaid assets
  RestrictedAssets | d | Restricted assets
  CapitalAssets | d | Capital assets, net
    NondepreciableCapitalAssets | d | Capital assets not being depreciated
    DepreciableCapitalAssetsNet | d | Capital assets being depreciated, net
  NetPensionAndOpebAssets | d | Net pension and OPEB assets
  OtherAssets | d | Other assets
DeferredOutflowsOfResources | d | Total deferred outflows of resources
  DeferredOutflowsRelatedToPensions | d | Deferred outflows related to pensions
  DeferredOutflowsRelatedToOpeb | d | Deferred outflows related to OPEB
  DeferredOutflowsFromRefundingsOfDebt | d | Deferred outflows from refundings of debt
  OtherDeferredOutflowsOfResources | d | Other deferred outflows of resources
Liabilities | c | Total liabilities
  PayablesAndAccruedLiabilities | c | Payables and accrued liabilities
  UnearnedRevenues | c | Unearned revenues
  OtherLiabilities | c | Other liabilities
  LongTermLiabilities | c | Long-term liabilities
    LongTermLiabilitiesDueWithinOneYear | c | Long-term liabilities due within one year
    LongTermLiabilitiesDueInMoreThanOneYear | c | Long-term liabilities due in more than one year
DeferredInflowsOfResources | c | Total deferred inflows of resources
  DeferredInflowsRelatedToPensions | c | Deferred inflows related to pensions
  DeferredInflowsRelatedToOpeb | c | Deferred inflows related to OPEB
  DeferredInflowsRelatedToLeases | c | Deferred inflows related to leases
  DeferredInflowsFromRefundingsOfDebt | c | Deferred inflows from refundings of debt
  OtherDeferredInflowsOfResources | c | Other deferred inflows of resources
NetPosition | c | Total net position
  NetInvestmentInCapitalAssets | c | Net investment in capital assets
  RestrictedNetPosition | c | Restricted net position
  UnrestrictedNetPosition | n | Unrestricted net position (deficit)
"""

ACTIVITIES = """
ChangeInNetPosition | c | Change in net position
  NetExpenseRevenue | c | Net (expense) revenue
  GeneralRevenuesAndTransfers | c | General revenues, contributions, special items and transfers
    GeneralRevenues | c | Total general revenues
      Taxes | c | Taxes
        IncomeTaxes | c | Income taxes
          PersonalIncomeTaxes | c | Personal income taxes
          CorporateIncomeTaxes | c | Corporate income and franchise taxes
          OtherIncomeTaxes | c | Other income taxes
        SalesAndUseTaxes | c | Sales and use taxes
        PropertyTaxes | c | Property taxes
        MotorFuelAndTransportationTaxes | c | Motor fuel and other transportation taxes
        OtherTaxes | c | Other taxes
      UnrestrictedInvestmentEarnings | c | Unrestricted investment earnings
      UnrestrictedGrantsAndContributions | c | Grants and contributions not restricted to specific programs
      OtherGeneralRevenues | c | Other general revenues
    ContributionsToEndowmentsAndPermanentFunds | c | Contributions to endowments and permanent funds
    SpecialAndExtraordinaryItems | c | Special and extraordinary items
    Transfers | n | Transfers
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
    "NetExpenseRevenue",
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
  "ReportingEntityAxis": (
    "Reporting entity",
    [
      ("PrimaryGovernmentMember", "Primary government", None),
      (
        "GovernmentalActivitiesMember",
        "Governmental activities",
        "PrimaryGovernmentMember",
      ),
      (
        "BusinessTypeActivitiesMember",
        "Business-type activities",
        "PrimaryGovernmentMember",
      ),
      ("ComponentUnitsMember", "Discretely presented component units", None),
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

# GASB concept -> the rs-acfr element it rolls into. First match wins; a
# pattern is matched against the whole local name. Gross amounts, allowances
# and accumulated depreciation are left out: the tree is net.
BRIDGE: list[tuple[str, str]] = [
  # same thing, GASB's name
  (r"Assets", "Assets"),
  (r"DeferredOutflowsOfResources", "DeferredOutflowsOfResources"),
  (r"Liabilities", "Liabilities"),
  (r"DeferredInflowsOfResources", "DeferredInflowsOfResources"),
  (r"NetPosition", "NetPosition"),
  (r"NetInvestmentInCapitalAssets", "NetInvestmentInCapitalAssets"),
  (r"NetPositionUnrestrictedDeficit", "UnrestrictedNetPosition"),
  (r"NetPositionRestricted.*", "RestrictedNetPosition"),
  (r"ChangeInNetPosition", "ChangeInNetPosition"),
  (r"NetExpenseRevenueAndChangesInNetPosition", "NetExpenseRevenue"),
  (r"ProgramRevenues", "ProgramRevenues"),
  (r"Expenses|ExpensesAfterAllocationOfIndirectExpenses", "Expenses"),
  (r"TransfersNet", "Transfers"),
  (
    r"UnusualOrInfrequentItems|SpecialItems|ExtraordinaryItems",
    "SpecialAndExtraordinaryItems",
  ),
  # assets
  (r".*(Gross|AllowanceForUncollectibleAmounts)", ""),
  (r".*AccumulatedDepreciation.*", ""),
  (
    r"CashCashEquivalentsAndInvestments|Cash|CashAndCashEquivalents.*|Pooled.*",
    "CashAndInvestments",
  ),
  (r"Investments|InvestmentsHeld.*|EquityInterestOwnerships", "CashAndInvestments"),
  (r"ReceivablesNet|.*Receivable.*Net|DueFromFiduciaryFunds", "ReceivablesNet"),
  (r"InternalBalanceAssets", "InternalBalances"),
  (r"Inventories|PrepaidAssets", "InventoriesAndPrepaidAssets"),
  (r"CapitalAssets", "CapitalAssets"),
  (
    r"NondepreciableCapitalAssets|.*NotBeingDepreciated|ConstructionInProgress|SoftwareInProgress",
    "NondepreciableCapitalAssets",
  ),
  (
    r"DepreciableCapitalAssetsNet|(Buildings.*|Software|.*Improvements|LandAndWaterRights|"
    r"VehiclesMachineryAndEquipment|IntangibleCapitalAssets|IntangibleRightToUseAssets|"
    r"InfrastructureAssets|TangibleCapitalAssets|WorksOfArtAndHistoricalTreasures)Net",
    "DepreciableCapitalAssetsNet",
  ),
  (
    r"Net(Pension|OtherPostemploymentBenefits|PensionAndOtherPostemploymentBenefits)Assets",
    "NetPensionAndOpebAssets",
  ),
  (
    r".*AssetPosition|SecurityLendingCollateral|RegulatoryAssets|BenefitInterestAssets",
    "OtherAssets",
  ),
  # deferred outflows and inflows
  (
    r"DeferredOutflowsOfResourcesAssociatedWithPensions",
    "DeferredOutflowsRelatedToPensions",
  ),
  (
    r"DeferredOutflowsOfResourcesAssociatedWithOtherPostemploymentBenefits",
    "DeferredOutflowsRelatedToOpeb",
  ),
  (
    r"DeferredOutflowsOfResourcesAssociatedWithRefundingsOfDebt",
    "DeferredOutflowsFromRefundingsOfDebt",
  ),
  (r"DeferredOutflowsOfResourcesAssociatedWith.*", "OtherDeferredOutflowsOfResources"),
  (
    r"DeferredInflowsOfResourcesAssociatedWithPensions",
    "DeferredInflowsRelatedToPensions",
  ),
  (
    r"DeferredInflowsOfResourcesAssociatedWithOtherPostemployementBenefits",
    "DeferredInflowsRelatedToOpeb",
  ),
  (r"DeferredInflowsOfResourcesAssociatedWithLeases", "DeferredInflowsRelatedToLeases"),
  (
    r"DeferredInflowsOfResourcesAssociatedWithRefundingsOfDebt",
    "DeferredInflowsFromRefundingsOfDebt",
  ),
  (r"DeferredInflowsOfResourcesAssociatedWith.*", "OtherDeferredInflowsOfResources"),
  # liabilities
  (
    r"LongTermLiabilitiesDueInOneYear|.*DueWithinOneYear|.*PayableWithinOneYear",
    "LongTermLiabilitiesDueWithinOneYear",
  ),
  (r".*DueInMoreThanOneYear", "LongTermLiabilitiesDueInMoreThanOneYear"),
  (
    r"(Net|Total)(Pension|OtherPostemploymentBenefits)Liability|.*PostemploymentBenefitsLiabilities",
    "LongTermLiabilities",
  ),
  (r"UnearnedRevenues.*|UnearnedHealthInsurancePremiums", "UnearnedRevenues"),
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
  (r"Taxes|TaxRevenuesAndTaxRelatedRevenues", "Taxes"),
  (r"IncomeTax", "IncomeTaxes"),
  (r"PersonalIncomeTax", "PersonalIncomeTaxes"),
  (r"CorporateIncomeTax|FranchiseTax", "CorporateIncomeTaxes"),
  (r"SalesTax|UseTax|SalesAndUseTax", "SalesAndUseTaxes"),
  (r"RealPropertyTax|PersonalPropertyTax|AdValoremTax", "PropertyTaxes"),
  (
    r"MotorFuelTax|SpecialFuelsTax|HighwayUseTax|RentalVehicleTax",
    "MotorFuelAndTransportationTaxes",
  ),
  (r"[A-Z][A-Za-z]*Tax", "OtherTaxes"),
  (r"InvestmentIncomeLossRevenue", "UnrestrictedInvestmentEarnings"),
  (r"MiscellaneousRevenue", "OtherGeneralRevenues"),
]

# GASB concepts that ARE an rs-acfr element, not a part of one. A report that
# states one has stated the element's own value.
SAME = {
  "Assets", "DeferredOutflowsOfResources", "Liabilities", "DeferredInflowsOfResources",
  "NetPosition", "NetInvestmentInCapitalAssets", "NetPositionUnrestrictedDeficit",
  "NetPositionRestricted", "ChangeInNetPosition", "NetExpenseRevenueAndChangesInNetPosition",
  "ProgramRevenues", "Expenses", "TransfersNet", "CashCashEquivalentsAndInvestments",
  "ReceivablesNet", "InternalBalanceAssets", "CapitalAssets", "NondepreciableCapitalAssets",
  "DepreciableCapitalAssetsNet", "NetPensionAndOtherPostemploymentBenefitsAssets",
  "DeferredOutflowsOfResourcesAssociatedWithPensions",
  "DeferredOutflowsOfResourcesAssociatedWithOtherPostemploymentBenefits",
  "DeferredOutflowsOfResourcesAssociatedWithRefundingsOfDebt",
  "DeferredInflowsOfResourcesAssociatedWithPensions",
  "DeferredInflowsOfResourcesAssociatedWithOtherPostemployementBenefits",
  "DeferredInflowsOfResourcesAssociatedWithLeases",
  "DeferredInflowsOfResourcesAssociatedWithRefundingsOfDebt",
  "Payables", "UnearnedRevenues", "LongTermLiabilitiesDueInOneYear",
  "LongTermLiabilitiesDueInMoreThanOneYear", "Taxes", "IncomeTax", "PersonalIncomeTax",
  "CorporateIncomeTax", "SalesAndUseTax", "InvestmentIncomeLossRevenue",
}  # fmt: skip

GASB_MEMBERS = {
  "FinancialReportingEntityAxis": "ReportingEntityAxis",
  "PrimaryGovernmentIncludingBlendedComponentUnitsMember": "PrimaryGovernmentMember",
  "GovernmentalActivitiesMember": "GovernmentalActivitiesMember",
  "BusinessTypeActivitiesMember": "BusinessTypeActivitiesMember",
  "DiscretelyPresentedComponentUnitsMember": "ComponentUnitsMember",
}

BALANCE = {"d": "debit", "c": "credit", "n": None}


def _context() -> dict:
  """The library's own package context, with this framework's two prefixes."""
  path = (
    FRAMEWORKS_DIR / "fac" / "packages" / "fac-presentation" / "v1" / "taxonomy.jsonld"
  )
  context = dict(json.loads(path.read_text())["@context"])
  context["rs-acfr"] = NS
  context["gasb"] = GASB_NS
  return context


def _tree(text: str) -> list[tuple[str, str | None, str | None, str, float]]:
  """(name, parent, balance, label, weight) for each line, in order."""
  rows: list[tuple[str, str | None, str | None, str, float]] = []
  stack: list[tuple[int, str]] = []
  for line in text.splitlines():
    if not line.strip():
      continue
    depth = (len(line) - len(line.lstrip())) // 2
    name, balance, label = (part.strip() for part in line.strip().split("|"))
    weight = -1.0 if name.startswith("-") else 1.0
    name = name.lstrip("-").strip()
    while stack and stack[-1][0] >= depth:
      stack.pop()
    rows.append(
      (name, stack[-1][1] if stack else None, BALANCE[balance], label, weight)
    )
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


def outline() -> str:
  """The tree as plain text: what a reader, or an agent naming a report's own
  line, needs of the framework without parsing the packages."""
  lines = [
    "# rs-acfr outline",
    "",
    "Generated by `robosystems/taxonomy/scripts/build_rs_acfr_draft.py`. Do not edit.",
    "",
    "Each line is `rs-acfr:<Name>`: its label. An indented element adds into the one",
    "above it. To place a report's own line, pick the lowest element that fits. Where",
    "none does, use the `Other` element of that group and say so; never add an element.",
  ]
  for _key, title, _block, period, text in SECTIONS:
    when = "at the report date" if period == "instant" else "for the period"
    lines += ["", f"## {title} ({when})", "", "```"]
    for raw in text.splitlines():
      if raw.strip():
        indent = len(raw) - len(raw.lstrip())
        name, _balance, label = (part.strip() for part in raw.strip().split("|"))
        lines.append(f"{' ' * indent}{name.lstrip('-').strip()}: {label}")
    lines.append("```")
  lines += [
    "",
    "## Program revenues and expenses (for the period, by function)",
    "",
    "```",
  ]
  lines += [f"{name}: {label}" for name, _balance, _period, label in EXTRA]
  lines += ["```", "", "## Totals reached a second way", ""]
  for _key, title, _total, _terms in IDENTITIES:
    lines.append(f"- {title}")
  for axis, (label, members) in AXES.items():
    lines += ["", f"## {label}: `rs-acfr:{axis}`", "", "```"]
    for member, member_label, parent in members:
      lines.append(f"{'  ' if parent else ''}{member}: {member_label}")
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
    for n, (name, parent, balance, label, weight) in enumerate(_tree(text), start=1):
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
            weight,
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
    bridge: list[dict] = []
    unmatched = 0
    for match in re.finditer(
      r'<xs:element name="([^"]+)"[^>]*type="xbrli:monetaryItemType"[^>]*abstract="false"',
      gasb_xsd.read_text(),
    ):
      local = match.group(1)
      target = next(
        (to for pattern, to in BRIDGE if re.fullmatch(pattern, local)), None
      )
      if not target:
        unmatched += target is None
        continue
      relation = "equivalent" if local in SAME else "skos:broadMatch"
      bridge.append({"@id": f"gasb:{local}", relation: [{"@id": f"rs-acfr:{target}"}]})
    for local, target in GASB_MEMBERS.items():
      bridge.append(
        {"@id": f"gasb:{local}", "equivalent": [{"@id": f"rs-acfr:{target}"}]}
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
          "Draft. Where each concept of GASB's 2026 exposure taxonomy rolls into rs-acfr: one "
          "mapping arc from a GASB concept to the rs-acfr element that holds it, and an "
          "equivalence where the two are the same thing, axes and members included. A report tagged with GASB's names derives "
          "rs-acfr's subtotals through these."
        ),
      },
      bridge,
    )
    counts["bridge"] = len(bridge)
    counts["gasb_unmatched"] = unmatched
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
