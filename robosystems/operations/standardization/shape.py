"""Which statement shape a report has, read from the lines on its face.

A style fits one shape: a bank's balance sheet has no current assets and its
income statement starts from interest. The markers are standard element names,
so this reads reports that carry them; a draft, to be tuned against filers.
"""

from __future__ import annotations

from collections.abc import Iterable

from robosystems.operations.standardization.types import ReportLine

# In order: the first shape with a marker on the face wins. A blank-check
# company also states current assets, so it is asked before the general case.
_MARKERS: tuple[tuple[str, tuple[str, ...]], ...] = (
  ("blank_check", ("AssetsHeldInTrust*",)),
  (
    "bank",
    (
      "Deposits",
      "LoansAndLeasesReceivableNetReportedAmount",
      "InterestExpenseDeposits",
    ),
  ),
  (
    "insurer",
    (
      "PremiumsEarnedNet",
      "PolicyholderBenefitsAndClaimsIncurredNet",
      "LiabilityForClaimsAndClaimsAdjustmentExpense",
    ),
  ),
  ("reit", ("RealEstateInvestmentPropertyNet", "RealEstateInvestmentPropertyAtCost")),
  (
    "utility",
    ("RegulatoryAssetsNoncurrent", "PublicUtilitiesPropertyPlantAndEquipmentNet"),
  ),
  ("fund", ("InvestmentOwnedAtFairValue", "AssetsNet")),
  ("corporate", ("AssetsCurrent",)),
)


def shape_of(lines: Iterable[ReportLine]) -> str:
  """The report's shape, or ``unclassified`` where no marker is on its face."""
  names = {line.name.rsplit(":", 1)[-1] for line in lines}
  for shape, markers in _MARKERS:
    for marker in markers:
      # A marker ending in * is a family of names: the trust account, current
      # or not. Any other is one name: a security deposit is not a bank's.
      if marker.endswith("*"):
        if any(name.startswith(marker[:-1]) for name in names):
          return shape
      elif marker in names:
        return shape
  return "unclassified"
