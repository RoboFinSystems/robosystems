"""The per-share measures of a report, from the lines that state them.

A share count and a per-share amount add into nothing, so there is no roll-up
to check them against: a measure is the first of its names the report states.
The names are the standard elements'; rs-gaap has none of them yet.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from robosystems.operations.standardization.types import PerShareLine

# measure -> the names that state it, nearest first. A filer with one class of
# share and no dilution states basic and diluted on one line, under the name
# for both or under either one's.
MEASURES: dict[str, tuple[str, ...]] = {
  "EarningsPerShareBasic": (
    "EarningsPerShareBasic",
    "EarningsPerShareBasicAndDiluted",
    "NetIncomeLossPerOutstandingLimitedPartnershipUnitBasicNetOfTax",
    "EarningsPerShareDiluted",
  ),
  "EarningsPerShareDiluted": (
    "EarningsPerShareDiluted",
    "EarningsPerShareBasicAndDiluted",
    "NetIncomeLossPerOutstandingLimitedPartnershipUnitDiluted",
    "EarningsPerShareBasic",
  ),
  "WeightedAverageNumberOfSharesOutstandingBasic": (
    "WeightedAverageNumberOfSharesOutstandingBasic",
    "WeightedAverageNumberOfShareOutstandingBasicAndDiluted",
  ),
  "WeightedAverageNumberOfDilutedSharesOutstanding": (
    "WeightedAverageNumberOfDilutedSharesOutstanding",
    "WeightedAverageNumberOfShareOutstandingBasicAndDiluted",
  ),
  "CommonStockSharesOutstanding": ("CommonStockSharesOutstanding",),
  "CommonStockSharesIssued": ("CommonStockSharesIssued",),
  "TreasuryStockCommonShares": ("TreasuryStockCommonShares",),
  "CommonStockDividendsPerShareDeclared": (
    "CommonStockDividendsPerShareDeclared",
    "CommonStockDividendsPerShareCashPaid",
  ),
}
_CONTINUING = {
  "EarningsPerShareBasic": "IncomeLossFromContinuingOperationsPerBasicShare",
  "EarningsPerShareDiluted": "IncomeLossFromContinuingOperationsPerDilutedShare",
}


@dataclass(frozen=True)
class PerShare:
  measure: str
  value: float
  line: str  # the report's line the value was read from


def per_share(lines: Sequence[PerShareLine]) -> dict[str, PerShare]:
  """Each measure the report states, with the line it was read from. Shares
  outstanding, where the report states only the shares issued, is those less
  the shares held in treasury."""
  by_name = {line.name.rsplit(":", 1)[-1]: line for line in lines}
  out: dict[str, PerShare] = {}
  for measure, names in MEASURES.items():
    for name in names:
      line = by_name.get(name)
      if line is not None:
        out[measure] = PerShare(measure, line.value, line.name)
        break
  # With nothing discontinued, earnings per share from continuing operations
  # is earnings per share.
  discontinued = any("DiscontinuedOperations" in name for name in by_name)
  for measure, name in _CONTINUING.items():
    line = by_name.get(name)
    if measure not in out and line is not None and not discontinued:
      out[measure] = PerShare(measure, line.value, line.name)
  outstanding = "CommonStockSharesOutstanding"
  issued = out.get("CommonStockSharesIssued")
  if outstanding not in out and issued is not None:
    treasury = out.get("TreasuryStockCommonShares")
    held = treasury.value if treasury is not None else 0.0
    out[outstanding] = PerShare(outstanding, issued.value - held, issued.line)
  return out
