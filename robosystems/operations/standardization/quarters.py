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

import dataclasses
from calendar import monthrange
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date, timedelta

STATED = "stated"
DIFFERENCE = "difference"

# How many days a quarter and a year run, first day to last. A quarter is
# thirteen weeks, give or take a week for a 52/53-week year or a month-end
# that moves; twelve weeks, or sixteen and seventeen, for a filer whose year
# is three quarters of twelve weeks and one of the rest. Seventeen weeks are
# 119 days, and four calendar months are never fewer than 120, so a year to
# date of four months is not a quarter. The one definition: the series is
# derived and labelled by it, and a read by period type (the fact grid, the
# statement view) selects by it, so a quarter the series labels is a quarter
# to every reader.
QUARTER_DAYS = (80, 119)
YEAR_DAYS = (350, 380)
_SHORTEST, _LONGEST = QUARTER_DAYS
_YEAR = YEAR_DAYS
# How far apart two spans may open and still be one quarter: a filer whose
# periods end on a weekday states a quarter from the day after the last one
# ended, and that day is not always the day after its year to date ended.
_SAME_OPENING = 7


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
  # The month the filing's own cover page gives for the end of the filer's
  # fiscal year, where it gives one.
  year_end_month: int | None = None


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
  # Where the quarter falls in a fiscal year is a guess. No longer span of the
  # filer holds it, so it is taken to open its year: right for a first quarter
  # whose year is not over, and a guess for a later quarter whose year to date
  # was not read. Or the span to date that holds it does not open one of the
  # filer's fiscal years: a first period from the day a filer began, a period
  # after a fresh start, the months before a year end moved.
  inferred: bool = False
  # The start of the span of ``filing`` the value was read from: the quarter's
  # own for one stated, the longer span's for a difference (the span taken off
  # starts the same day and ends the day before the quarter), none for a
  # balance sheet. With ``end`` it names the filing's statement read.
  from_start: date | None = None
  # A flow row in a year with all four quarters and the year itself stated:
  # the four quarters added up, less the year's figure. Not nothing where the
  # quarters a filer stated and the longer spans it stated later are not on
  # one basis (a line recast, operations since discontinued): the quarters
  # derived as differences then carry what the stated ones do not. None
  # where the year or a quarter is missing.
  year_gap: float | None = None


def _days(start: date, end: date) -> int:
  return (end - start).days + 1


def is_quarter(start: date, end: date) -> bool:
  return _SHORTEST <= _days(start, end) <= _LONGEST


def year_end_of(recorded: str | None) -> tuple[int, int] | None:
  """The month and day a filer's fiscal year ends, from the four digits the
  graph holds for it (``Entity.fiscal_year_end``, ``MMDD``, as the filer last
  gave it to EDGAR). None where nothing is on record, or what is there is no
  day of the year."""
  text = (recorded or "").strip()
  if len(text) != 4 or not text.isdigit():
    return None
  month, day = int(text[:2]), int(text[2:])
  return (month, day) if 1 <= month <= 12 and 1 <= day <= 31 else None


def fiscal_year_of(year_start: date) -> int:
  """The name of the fiscal year that opens on ``year_start``: the calendar
  year it ends in, read from the day it starts. A year of fifty-two or
  fifty-three weeks may end a few days into the next calendar year and is
  still the year its quarters are in, and so is one that starts a few days
  into January, hence the two weeks. The projection names a year the same
  way (``project_standardized._FISCAL_YEAR``)."""
  leap_day = year_start.month == 2 and year_start.day == 29
  a_year_on = year_start.replace(
    year=year_start.year + 1, day=28 if leap_day else year_start.day
  )
  return (a_year_on - timedelta(days=14)).year


def _ends_a_year(day: date, year_end: tuple[int, int]) -> bool:
  """Whether ``day`` is the filer's fiscal year end, give or take the week a
  year of fifty-two or fifty-three weeks moves it by."""
  month, last = year_end
  return any(
    abs((day - date(year, month, min(last, monthrange(year, month)[1]))).days)
    <= _SAME_OPENING
    for year in (day.year - 1, day.year, day.year + 1)
  )


def _in_month(day: date, month: int) -> bool:
  """Whether ``day`` is in ``month``, or within the same week of it."""
  week = timedelta(days=_SAME_OPENING)
  return any(
    date(year, month, 1) - week
    <= day
    <= date(year, month, monthrange(year, month)[1]) + week
    for year in (day.year - 1, day.year, day.year + 1)
  )


def _on_record(
  day: date, month: int | None, year_end: tuple[int, int] | None
) -> bool | None:
  """Whether ``day`` ends a fiscal year by what is on record for the filer,
  or None where nothing is.

  Two things can be: ``month``, which a filing's own cover page gives for the
  end of the filer's year, and ``year_end``, the one month and day the graph
  holds for the filer. The filer keeps the second itself and it is wrong for
  some filers and out of date for some whose year end moved, so where the two
  name different months the filing's own is taken. Where they name the same
  month the day is the finer test."""
  if month is None:
    return None if year_end is None else _ends_a_year(day, year_end)
  if year_end is not None and year_end[0] == month:
    return _ends_a_year(day, year_end)
  return _in_month(day, month)


def _rivals(one: tuple[date, date], other: tuple[date, date]) -> bool:
  """Two years that share days and would take the same name, and are not one
  year stated twice from a day or two apart. Years that overlap and are named
  apart (a year end moved earlier, and the whole new year then reported) are
  no rivals: no label of theirs is on two dates."""
  if one == other or all(
    abs((a - b).days) <= _SAME_OPENING for a, b in zip(one, other, strict=True)
  ):
    return False
  if fiscal_year_of(one[0]) != fiscal_year_of(other[0]):
    return False
  return one[0] <= other[1] and other[0] <= one[1]


def fiscal_years(
  years: Iterable[tuple[date, date]],
  year_end: tuple[int, int] | None = None,
  months: Mapping[tuple[date, date], int | None] | None = None,
) -> set[tuple[date, date]]:
  """The years a filer states that are taken as its fiscal years.

  All of them, unless two share days and would take one name. A filer that
  moves its year end later and then reports a whole year on the new calendar
  states the months between twice. Of two such years, the one that ends where
  its own filing (``months``: a year -> the month its filing's cover page
  gives) or the record (``year_end``) puts the filer's year end is its year;
  where both do, or neither, the one that ends later, which is the calendar
  the filer moved to. The other keeps its values and names no year."""
  stated = {span for span in years if _is_year(*span)}
  months = months or {}

  def standing(year: tuple[date, date]) -> tuple[bool, date, date]:
    return (bool(_on_record(year[1], months.get(year), year_end)), year[1], year[0])

  return {
    year
    for year in stated
    if all(standing(year) > standing(other) for other in stated if _rivals(year, other))
  }


def opens_a_year(
  opened: date,
  spans: Iterable[tuple[date, date]],
  years: Iterable[tuple[date, date]] = (),
  year_end: tuple[int, int] | None = None,
  months: Mapping[tuple[date, date], int | None] | None = None,
) -> bool:
  """Whether a span to date that opens on ``opened`` opens one of the filer's
  fiscal years. In this order:

  Never where something the filer states runs across the day that year would
  end: a span that opens inside the year and ends after it belongs to a year
  that began early.

  It does where one of the filer's fiscal years (``years``) ends the day
  before: the filer's own years outrank anything on record for it. Unless its
  own spans show the year end has moved since: a span to date, longer than a
  quarter, that opens inside that year on the day after a year end on record.
  Then the months from ``opened`` are the months between two year ends.

  With no year before it, what is on record for the filer decides
  (``_on_record``, for the latest span that opens that day): the month its
  filing's cover page gives, or the month and day the graph holds
  (``year_end``). That is what tells a company in its first year as a
  registrant, whose spans to date open its year, from one whose statements
  begin partway through a year; the dates alone cannot.

  With nothing on record either, only the year itself, stated from that day.
  ``spans`` are every span of the statement; ``months`` a span -> the month
  its filing's cover page gives."""
  spans, years, months = set(spans), set(years), months or {}
  if any(
    _SAME_OPENING < (s - opened).days < _YEAR[0] and _days(opened, e) > _YEAR[1]
    for s, e in spans | years
  ):
    return False

  def ends_a_year(span: tuple[date, date]) -> bool | None:
    """Whether the day before ``span`` opens is a year end on record."""
    return _on_record(span[0] - timedelta(days=1), months.get(span), year_end)

  if any(abs((opened - e).days - 1) <= _SAME_OPENING for _, e in years):
    return not any(
      _SAME_OPENING < (s - opened).days < _YEAR[0]
      and _LONGEST < _days(s, e) < _YEAR[0]
      and ends_a_year((s, e))
      for s, e in spans
    )
  here = [span for span in spans if span[0] == opened]
  on_record = ends_a_year(max(here, key=lambda span: span[1])) if here else None
  if on_record is not None:
    return on_record
  return any(abs((s - opened).days) <= _SAME_OPENING for s, _ in years)


def _position(
  start: date,
  end: date,
  spans: Iterable[tuple[date, date]],
  years: Iterable[tuple[date, date]] = (),
  year_end: tuple[int, int] | None = None,
  months: Mapping[tuple[date, date], int | None] | None = None,
) -> tuple[date, int | None, bool]:
  """The fiscal year a quarter is in, its place there, and whether the place
  is inferred. From the longer spans the filer states: the fiscal year that
  holds it (``fiscal_years``), else the span to date that ends with it, where
  that span opens a fiscal year (``opens_a_year``). A span to date that does
  not, one that runs from the day a filer began or belongs to a year cut
  short, names no year: the place it gives is marked as inferred, as is that
  of a quarter nothing holds, which is taken to open its year.

  ``years`` are the years the filer states on any statement, beside the
  ``spans`` of this one; ``year_end`` and ``months`` what is on record for
  where its fiscal year ends."""
  spans = set(spans)
  stated = fiscal_years({*spans, *years}, year_end, months)

  def holds(span: tuple[date, date]) -> bool:
    return span[0] <= start and span[1] >= end and span != (start, end)

  whole = [span for span in stated if holds(span)]
  to_date = [span for span in spans if holds(span) and _days(*span) < _YEAR[0]]
  if not (whole or to_date):
    return start, 1, True
  # The longest span that holds it opens on the year's first day.
  year_start = min(s for s, _ in whole or to_date)
  place = round(_days(year_start, end) / 91.31)
  placed = place if 1 <= place <= 4 else None
  known = whole or opens_a_year(year_start, spans, stated, year_end, months)
  return year_start, placed, not known


def _order(span: Span) -> tuple[date, str]:
  """Filings in the order they were filed; by number where the day is not
  known (a number orders one filer agent's filings, not two agents')."""
  return span.filed or date.min, span.filing


def quarters(
  flows: Iterable[Span],
  years: Iterable[tuple[date, date]] | Mapping[tuple[date, date], int | None] = (),
  year_end: tuple[int, int] | None = None,
) -> list[QuarterValue]:
  """Every quarter of one filer's one statement, stated or derived.

  ``flows`` are the statement's spans from every filing of the filer (one
  reading). Where two filings state the same span the later filing's is
  taken. A quarter the filer states is never also derived. ``years`` are the
  years the filer states on any of its statements, first day and last: a
  quarter is placed in one of them where this statement's own year was not
  read. As a mapping, each to the month its filing's cover page gives for the
  filer's year end. ``year_end`` is the month and day the graph holds for it
  (``year_end_of``). The two say which span to date opens a year where the
  filer's own years do not (``opens_a_year``).
  """
  months: dict[tuple[date, date], int | None] = (
    dict(years) if isinstance(years, Mapping) else dict.fromkeys(years)
  )
  years = tuple(months)
  by_span: dict[tuple[date, date], Span] = {}
  for span in sorted(flows, key=_order):
    if span.start is not None:
      by_span[(span.start, span.end)] = span
  months |= {at: span.year_end_month for at, span in by_span.items()}
  # Of two quarter-long spans that end the same day the shorter is the
  # quarter: the longer runs from the day a new filer began.
  stated = {
    (start, end)
    for start, end in by_span
    if is_quarter(start, end)
    and not any(ends == end and opened > start for opened, ends in by_span)
  }
  out: list[QuarterValue] = []
  for (start, end), span in sorted(by_span.items()):
    if (start, end) not in stated:
      continue
    position = _position(start, end, by_span, years, year_end, months)
    out.extend(
      QuarterValue(
        row, start, end, value, STATED, span.filing, None, False, *position, start
      )
      for row, value in span.rows.items()
      if value is not None
    )
  done = set(stated)
  for (start, end), whole in sorted(by_span.items()):
    if is_quarter(start, end):
      continue
    # The shorter span from the same day whose end leaves a quarter.
    for (other_start, other_end), part in sorted(by_span.items()):
      if other_start != start or other_end >= end:
        continue
      opens = other_end + timedelta(days=1)
      if not is_quarter(opens, end) or any(
        ends == end and abs((opened - opens).days) <= _SAME_OPENING
        for opened, ends in done
      ):
        continue
      done.add((opens, end))
      position = _position(opens, end, by_span, years, year_end, months)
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
  return _with_year_gaps(out, by_span)


def _with_year_gaps(
  found: list[QuarterValue], by_span: Mapping[tuple[date, date], Span]
) -> list[QuarterValue]:
  """Each flow value, with what its year's four quarters come to less the
  year the filer states, where all five are there."""
  years = {
    start: span for (start, end), span in by_span.items() if _is_year(start, end)
  }
  # (year start, row) -> the values of its quarters, by place in the year
  in_year: dict[tuple[date, str], dict[int, QuarterValue]] = defaultdict(dict)
  # A row with two values for one place in the year: which of them the year's
  # quarters are is not known, so no gap is stated for it.
  twice: set[tuple[date, str]] = set()
  for value in found:
    if value.year_start is None or value.quarter is None or value.inferred:
      continue
    at = (value.year_start, value.row)
    if value.quarter in in_year[at]:
      twice.add(at)
    in_year[at][value.quarter] = value
  gaps: dict[tuple[date, str], float] = {}
  for (year_start, row), placed in in_year.items():
    year = years.get(year_start)
    stated = year.rows.get(row) if year is not None else None
    if stated is None or year is None or row in year.balances or len(placed) != 4:
      continue
    if (year_start, row) in twice:
      continue
    if max(value.end for value in placed.values()) != year.end:
      continue
    # To the cent: figures on one basis come to nothing, not to what is left
    # of adding and subtracting them as floats.
    gap = sum(value.value for value in placed.values()) - stated
    gaps[(year_start, row)] = round(gap, 2) + 0.0
  return [
    dataclasses.replace(value, year_gap=gaps[(value.year_start, value.row)])
    if value.year_start is not None and (value.year_start, value.row) in gaps
    else value
    for value in found
  ]


def _is_year(start: date, end: date) -> bool:
  return _YEAR[0] <= _days(start, end) <= _YEAR[1]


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
