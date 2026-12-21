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
# A marker is a standard element's name: a filer's own element of the same
# name (its deposits) says nothing about its shape.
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


# The frameworks whose element names the markers are.
_STANDARD = ("us-gaap", "rs-gaap")
# The shapes whose balance sheet has no current assets: a report that states
# them is no bank, insurer or real estate trust, whatever else is on its
# face (a homebuilder's investment property, a payments company's deposits).
_UNCLASSIFIED = frozenset({"bank", "insurer", "reit"})
# A blank-check company is its trust account: most of what it owns. A
# company that only holds assets in a trust for a pension plan is not one.
_MOST = 0.5


def shape_of(lines: Iterable[ReportLine]) -> str:
  """The report's shape, or ``unclassified`` where no marker is on its face."""
  value: dict[str, float] = {}
  for line in lines:
    prefix, _, name = line.name.rpartition(":")
    if not prefix or prefix in _STANDARD:
      value.setdefault(name, line.value)
  classified = "AssetsCurrent" in value
  for shape, markers in _MARKERS:
    if classified and shape in _UNCLASSIFIED:
      continue
    for marker in markers:
      # A marker ending in * is a family of names: the trust account, current
      # or not. Any other is one name: a security deposit is not a bank's.
      if marker.endswith("*"):
        held = [v for name, v in value.items() if name.startswith(marker[:-1])]
        assets = value.get("Assets")
        # The largest, not the sum: a face that states the trust account and
        # the part of it that is current states the same assets twice.
        if held and (not assets or max(held) >= _MOST * assets):
          return shape
      elif marker in value:
        return shape
  return "unclassified"
