"""The quarters of a filer's year, from what its reports state for longer spans.

A filer states three quarters outright and never the fourth: the annual report
covers the year. Its cash flow statement is stated for the year to date in
every quarterly report, so no quarter but the first is stated at all. Both are
recovered the same way: a span less the shorter span that starts on the same
day and ends the day before the quarter begins. The year less the nine months
is the fourth quarter; the six months less the three is the second quarter's
cash flow.

Standardized rows are sums of lines, so the difference of a row over two spans
is that row for the span between. A row that is a balance (the cash a cash flow
statement ends on) is not a flow and is not differenced: the longer span's
figure is the quarter's. A row with a value in only one of the two spans is
read as nothing in the other and marked: it is kept, since a section's rows
then still add up to the section total's own difference, but where the filer
moved a line between rows from one report to the next the two rows carry equal
and opposite errors.

What is lost is the check: a derived
quarter's totals were never stated, so nothing says they hold beyond the two
statements they came from. Each value says which it is, and which filings it
came from.

Pure: values in, values out. Reading the compiled tables is the caller's
(``taxonomy/scripts/derive_quarters``).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date, timedelta

STATED = "stated"
DIFFERENCE = "difference"

# A quarter is thirteen weeks, give or take a week for a 52/53-week year or a
# month-end that moves.
_SHORTEST, _LONGEST = 80, 100
_YEAR = (350, 380)


@dataclass(frozen=True)
class Span:
  """One statement of one filing read for one span: row -> its value. A
  balance sheet has no ``start``."""

  filing: str
  start: date | None
  end: date
  rows: Mapping[str, float | None]
  # The rows that are a balance at ``end`` and not a flow over the span: the
  # cash a cash flow statement ends on.
  balances: frozenset[str] = frozenset()
  # The day the filing was filed, where known: of two filings that state the
  # same span, the one filed later is taken (an amendment over its original).
  filed: date | None = None


@dataclass(frozen=True)
class QuarterValue:
  row: str
  start: date | None  # none for a balance sheet row
  end: date
  value: float
  how: str  # STATED, or DIFFERENCE of two longer spans
  filing: str  # the filing that states it, or the longer span's
  less: str | None = None  # the filing of the span taken off
  # The row has a value in only one of the two spans, and is read as nothing
  # in the other: right for a row with no line there, wrong where the filer
  # moved a line between rows from one report to the next.
  one_sided: bool = False
  year_start: date | None = None  # the first day of the fiscal year it is in
  quarter: int | None = None  # 1 to 4 within that year
  # No longer span of the filer holds the quarter, so it is taken to open its
  # year: right for a first quarter whose year is not over, and a guess for a
  # later quarter whose year to date was not read.
  inferred: bool = False
  # The start of the span of ``filing`` the value was read from: the quarter's
  # own for one stated, the longer span's for a difference (the span taken off
  # starts the same day and ends the day before the quarter), none for a
  # balance sheet. With ``end`` it names the filing's statement read.
  from_start: date | None = None


def _days(start: date, end: date) -> int:
  return (end - start).days + 1


def is_quarter(start: date, end: date) -> bool:
  return _SHORTEST <= _days(start, end) <= _LONGEST


def _position(
  start: date, end: date, spans: Iterable[tuple[date, date]]
) -> tuple[date, int | None, bool]:
  """The fiscal year a quarter is in, its place there, and whether the place
  is inferred. From the longer spans the filer states: the year that holds
  it, else the year to date that ends with it. With neither, the quarter is
  taken to open its year and marked as inferred."""
  holding = [
    (s, e)
    for s, e in spans
    if s <= start and e >= end and (s, e) != (start, end) and _days(s, e) <= _YEAR[1]
  ]
  if not holding:
    return start, 1, True
  # The longest span that holds it opens on the year's first day.
  year_start = min(s for s, _ in holding)
  place = round(_days(year_start, end) / 91.31)
  return year_start, place if 1 <= place <= 4 else None, False


def _order(span: Span) -> tuple[date, str]:
  """Filings in the order they were filed; by number where the day is not
  known (a number orders one filer agent's filings, not two agents')."""
  return span.filed or date.min, span.filing


def quarters(flows: Iterable[Span]) -> list[QuarterValue]:
  """Every quarter of one filer's one statement, stated or derived.

  ``flows`` are the statement's spans from every filing of the filer (one
  reading). Where two filings state the same span the later filing's is
  taken. A quarter the filer states is never also derived.
  """
  by_span: dict[tuple[date, date], Span] = {}
  for span in sorted(flows, key=_order):
    if span.start is not None:
      by_span[(span.start, span.end)] = span
  out: list[QuarterValue] = []
  for (start, end), span in sorted(by_span.items()):
    if not is_quarter(start, end):
      continue
    position = _position(start, end, by_span)
    out.extend(
      QuarterValue(
        row, start, end, value, STATED, span.filing, None, False, *position, start
      )
      for row, value in span.rows.items()
      if value is not None
    )
  done = {(start, end) for start, end in by_span if is_quarter(start, end)}
  for (start, end), whole in sorted(by_span.items()):
    if is_quarter(start, end):
      continue
    # The shorter span from the same day whose end leaves a quarter.
    for (other_start, other_end), part in sorted(by_span.items()):
      if other_start != start or other_end >= end:
        continue
      opens = other_end + timedelta(days=1)
      if not is_quarter(opens, end) or (opens, end) in done:
        continue
      done.add((opens, end))
      position = _position(opens, end, by_span)
      for row in sorted({*whole.rows, *part.rows}):
        a, b = whole.rows.get(row), part.rows.get(row)
        # A balance is the same at the quarter's end whatever span the
        # statement around it covers.
        if row in whole.balances:
          if a is not None:
            out.append(
              QuarterValue(
                row, opens, end, a, STATED, whole.filing, None, False, *position, start
              )
            )
          continue
        # A total neither stated nor derived in one span says nothing here.
        if (row in whole.rows and a is None) or (row in part.rows and b is None):
          continue
        out.append(
          QuarterValue(
            row,
            opens,
            end,
            (a or 0.0) - (b or 0.0),
            DIFFERENCE,
            whole.filing,
            part.filing,
            row not in whole.rows or row not in part.rows,
            *position,
            start,
          )
        )
  return out


def balances(
  instants: Iterable[Span], found: Iterable[QuarterValue]
) -> list[QuarterValue]:
  """A balance sheet at each quarter's end: stated, and placed in the year by
  the flow quarter that ends the same day."""
  placed = {q.end: (q.year_start, q.quarter, q.inferred) for q in found}
  latest: dict[date, Span] = {}
  for span in sorted(instants, key=_order):
    latest[span.end] = span
  return [
    QuarterValue(row, None, end, value, STATED, span.filing, None, False, *placed[end])
    for end, span in sorted(latest.items())
    if end in placed
    for row, value in span.rows.items()
    if value is not None
  ]
