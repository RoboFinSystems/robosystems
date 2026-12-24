"""A filer's trailing twelve months, from the spans its reports state.

At a year end the trailing twelve months are the year. Between year ends they
are the last year, plus the year to date, less the same span to date a year
earlier: three figures the filer states, in three filings.

They are never four quarters added up. The quarters a filer states and the
longer spans it states later are not always on one basis (``quarters``), so
four of them come to a figure the filer never stated; and a fourth quarter is
itself the year less nine months, so adding it back only returns to the spans
this starts from.

Standardized rows are sums of lines, so a row over the three spans is that row
for the twelve months. A row that is a balance (the cash a cash flow statement
ends on) is the span to date's own figure. A row with a value in only some of
the three spans is read as nothing in the others and marked, as a derived
quarter's is: right for a row with no line there, wrong where the filer moved
a line between rows from one report to the next.

What a trailing value does not say is that its three figures are on one basis.
A filer that recast a line during the year states its year to date on the new
basis, and the year and the earlier span, read from the filings that first
stated them, are on the old one.

Pure: values in, values out.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, timedelta

from robosystems.operations.standardization.quarters import (
  _SAME_OPENING,
  _YEAR,
  STATED,
  Span,
  _days,
  _is_year,
  _order,
)

TRAILING = "trailing"
# What a fact for twelve trailing months gives as its fiscal period, in a
# graph: the quarter of the fiscal year they end with, so the same point of
# the year can be asked of filers whose years end in different months.
TRAILING_PERIOD = "TTM"
# Those that end where a quarter does but a year does not, and the last for
# one whose place in its year is not known. The twelve months a year ends
# with are the year, and carry its own name.
TRAILING_PERIODS = ("Q1TTM", "Q2TTM", "Q3TTM", TRAILING_PERIOD)
YEAR_END_TRAILING = "Q4TTM"

# How far the span to date a year earlier may differ in length from this
# year's: a week, where one of the two years has fifty-three.
_SAME_LENGTH = 7


@dataclass(frozen=True)
class TrailingValue:
  row: str
  start: date
  end: date
  value: float
  how: str  # STATED where the twelve months are a year the filer states
  filing: str  # the filing of the span to date, or of the year
  # The start of the span of ``filing`` the value was read from: with ``end``
  # it names the filing's statement read.
  from_start: date
  # The year added, where the twelve months are not a year: its filing, and
  # the span it states.
  year_filing: str | None = None
  year_start: date | None = None
  year_end: date | None = None
  # The span to date a year earlier, taken off: its filing and its first day.
  # It ends the day before ``start``.
  less: str | None = None
  less_start: date | None = None
  # The row has no value in one or two of the three spans.
  one_sided: bool = False


def trailing(flows: Iterable[Span]) -> list[TrailingValue]:
  """The trailing twelve months of one filer's one statement, at every year
  end and at the end of every span to date that has a year before it and the
  same span to date within that year.

  ``flows`` are the statement's spans from every filing of the filer (one
  reading). Where two filings state the same span the later filing's is
  taken. Where a term is missing nothing is written: a new filer, a year end
  that moved, a quarterly report not read.
  """
  by_span: dict[tuple[date, date], Span] = {}
  for span in sorted(flows, key=_order):
    if span.start is not None:
      by_span[(span.start, span.end)] = span
  years = {
    (start, end): span for (start, end), span in by_span.items() if _is_year(start, end)
  }
  out: list[TrailingValue] = []
  for (start, end), year in sorted(years.items()):
    out.extend(
      TrailingValue(row, start, end, value, STATED, year.filing, start)
      for row, value in year.rows.items()
      if value is not None
    )
  ends = {end for _, end in years}
  for (start, end), to_date in sorted(by_span.items()):
    if end in ends or _days(start, end) >= _YEAR[0]:
      continue
    before = _year_before(start, years)
    if before is None:
      continue
    earlier = _same_span(before[0], _days(start, end), by_span)
    if earlier is None:
      continue
    opens = earlier[1] + timedelta(days=1)
    if not _is_year(opens, end):
      continue
    ends.add(end)
    year, less = years[before], by_span[earlier]
    for row in sorted({*year.rows, *to_date.rows, *less.rows}):
      found = [span.rows.get(row) for span in (year, to_date, less)]
      # A balance is the same at the span's end whatever came before it.
      if row in to_date.balances:
        if found[1] is not None:
          out.append(
            TrailingValue(row, opens, end, found[1], STATED, to_date.filing, start)
          )
        continue
      # A total neither stated nor derived in one span says nothing here.
      if any(
        row in span.rows and value is None
        for span, value in zip((year, to_date, less), found, strict=True)
      ):
        continue
      added, current, taken = (value or 0.0 for value in found)
      out.append(
        TrailingValue(
          row,
          opens,
          end,
          round(added + current - taken, 2) + 0.0,
          TRAILING,
          to_date.filing,
          start,
          year.filing,
          before[0],
          before[1],
          less.filing,
          earlier[0],
          any(row not in span.rows for span in (year, to_date, less)),
        )
      )
  return out


def _year_before(
  start: date, years: Iterable[tuple[date, date]]
) -> tuple[date, date] | None:
  """The year that ends as the span that starts on ``start`` begins."""
  found = [
    (opened, ended)
    for opened, ended in years
    if abs((start - ended).days - 1) <= _SAME_OPENING
  ]
  return min(found, key=lambda year: abs((start - year[1]).days - 1), default=None)


def _same_span(
  year_start: date, length: int, spans: Iterable[tuple[date, date]]
) -> tuple[date, date] | None:
  """The span that opens the year that starts on ``year_start`` and runs as
  long as ``length`` days, give or take a week."""
  found = [
    (opened, ended)
    for opened, ended in spans
    if abs((opened - year_start).days) <= _SAME_OPENING
    and abs(_days(opened, ended) - length) <= _SAME_LENGTH
  ]
  return min(found, key=lambda span: abs(_days(*span) - length), default=None)
