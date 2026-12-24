"""A filer's quarters: the ones it states, and the ones only a difference of
two longer spans gives."""

from datetime import date

import pytest

from robosystems.operations.standardization.quarters import (
  DIFFERENCE,
  STATED,
  Span,
  balances,
  fiscal_years,
  is_quarter,
  opens_a_year,
  quarters,
  year_end_of,
)
from robosystems.taxonomy.scripts.derive_quarters import derive

pytestmark = pytest.mark.unit

REVENUE, COSTS = "rs-gaap:Revenues", "rs-gaap:CostOfRevenue"
JAN, APR, JUL, OCT = (
  date(2025, 1, 1),
  date(2025, 4, 1),
  date(2025, 7, 1),
  date(2025, 10, 1),
)
MAR, JUN, SEP, DEC = (
  date(2025, 3, 31),
  date(2025, 6, 30),
  date(2025, 9, 30),
  date(2025, 12, 31),
)


def span(filing, start, end, revenue, **rows):
  return Span(filing, start, end, {REVENUE: revenue, **rows})


def a_year():
  """Three quarterly reports and the annual one, the income statement."""
  return [
    span("q1", JAN, MAR, 100.0),
    span("q2", APR, JUN, 120.0),
    span("q2", JAN, JUN, 220.0),
    span("q3", JUL, SEP, 130.0),
    span("q3", JAN, SEP, 350.0),
    span("k", JAN, DEC, 500.0),
  ]


def by_quarter(found, row=REVENUE):
  return {q.quarter: q for q in found if q.row == row}


def test_the_fourth_quarter_is_the_year_less_the_nine_months():
  fourth = by_quarter(quarters(a_year()))[4]
  assert (fourth.start, fourth.end, fourth.value) == (OCT, DEC, 150.0)
  assert (fourth.how, fourth.filing, fourth.less) == (DIFFERENCE, "k", "q3")


def test_a_quarter_the_filer_states_is_taken_as_stated_and_not_derived_too():
  found = quarters(a_year())
  assert [(q.quarter, q.value, q.how) for q in found] == [
    (1, 100.0, STATED),
    (2, 120.0, STATED),
    (3, 130.0, STATED),
    (4, 150.0, DIFFERENCE),
  ]


def test_every_quarter_is_placed_in_the_year_by_the_spans_that_hold_it():
  assert {q.year_start for q in quarters(a_year())} == {JAN}


def test_a_cash_flow_statement_stated_only_to_date_gives_every_quarter():
  to_date = [
    span("q1", JAN, MAR, 10.0),
    span("q2", JAN, JUN, 25.0),
    span("q3", JAN, SEP, 45.0),
    span("k", JAN, DEC, 70.0),
  ]
  found = by_quarter(quarters(to_date))
  assert {n: q.value for n, q in found.items()} == {1: 10.0, 2: 15.0, 3: 20.0, 4: 25.0}
  assert found[1].how == STATED and found[2].how == DIFFERENCE
  assert (found[2].filing, found[2].less) == ("q2", "q1")


def test_with_a_report_missing_the_quarters_it_bounds_are_not_guessed():
  # No second quarter's report: the six months are unknown, so the second and
  # third quarters cannot be told apart, and the fourth still can.
  to_date = [
    span("q1", JAN, MAR, 10.0),
    span("q3", JAN, SEP, 45.0),
    span("k", JAN, DEC, 70.0),
  ]
  assert set(by_quarter(quarters(to_date))) == {1, 4}


def test_a_row_in_only_one_span_is_read_as_nothing_in_the_other_and_says_so():
  spans = [
    span("q3", JAN, SEP, 350.0),
    span("k", JAN, DEC, 500.0, **{COSTS: 40.0}),
  ]
  found = quarters(spans)
  costs = by_quarter(found, COSTS)[4]
  assert (costs.value, costs.one_sided) == (40.0, True)
  assert not by_quarter(found)[4].one_sided


def test_a_total_with_no_value_in_one_span_gives_no_quarter():
  spans = [span("q3", JAN, SEP, None), span("k", JAN, DEC, 500.0)]
  assert quarters(spans) == []


def test_a_fifty_three_week_year_still_has_four_quarters():
  # A year from 2024-09-29 to 2025-09-27, quarters of thirteen weeks.
  ends = [date(2024, 12, 28), date(2025, 3, 29), date(2025, 6, 28), date(2025, 9, 27)]
  start = date(2024, 9, 29)
  to_date = [span(f"f{n}", start, end, 100.0 * (n + 1)) for n, end in enumerate(ends)]
  found = by_quarter(quarters(to_date))
  assert set(found) == {1, 2, 3, 4}
  assert all(q.year_start == start for q in found.values())


def test_the_same_span_from_two_filings_takes_the_later_filing():
  spans = [
    span("0001-25-000002", JAN, MAR, 101.0),
    span("0001-25-000001", JAN, MAR, 100.0),
  ]
  (first,) = quarters(spans)
  assert (first.value, first.filing) == (101.0, "0001-25-000002")


def test_a_span_that_is_no_quarter_and_bounds_none_gives_nothing():
  assert quarters([span("k", JAN, DEC, 500.0)]) == []
  assert is_quarter(JAN, MAR) and not is_quarter(JAN, JUN)


def test_a_balance_sheet_is_placed_by_the_quarter_that_ends_with_it():
  found = quarters(a_year())
  sheets = [
    Span("q3", None, SEP, {"rs-gaap:Assets": 900.0}),
    Span("k", None, DEC, {"rs-gaap:Assets": 950.0}),
    Span("old", None, date(2023, 12, 31), {"rs-gaap:Assets": 700.0}),
  ]
  placed = balances(sheets, found)
  assert [(q.quarter, q.end, q.value, q.start) for q in placed] == [
    (3, SEP, 900.0, None),
    (4, DEC, 950.0, None),
  ]


def test_a_corrected_quarter_is_written_only_where_a_span_was_corrected():
  standardized = {
    ("q1", JAN, MAR): {REVENUE: 100.0},
    ("q3", JAN, SEP): {REVENUE: 350.0},
    ("k", JAN, DEC): {REVENUE: 500.0},
  }
  corrected = {("k", JAN, DEC): {REVENUE: 520.0}}
  found = derive(standardized, corrected)
  assert [(q.quarter, q.value) for q in found["standardized"]] == [
    (1, 100.0),
    (4, 150.0),
  ]
  # The first quarter was never corrected; the fourth is the corrected year
  # less the nine months as standardized.
  assert [(q.quarter, q.value) for q in found["corrected"]] == [(4, 170.0)]
  assert "corrected" not in derive(standardized, {})


def test_a_balance_sheet_takes_its_place_from_the_filers_flow_quarters():
  income = derive({("q1", JAN, MAR): {REVENUE: 100.0}}, {})["standardized"]
  sheet = {("q1", None, MAR): {"rs-gaap:Assets": 900.0}}
  assert derive(sheet, {})["standardized"] == []
  (assets,) = derive(sheet, {}, income)["standardized"]
  assert (assets.quarter, assets.year_start, assets.value) == (1, JAN, 900.0)


def test_a_balance_on_a_flow_statement_is_the_quarters_and_is_not_differenced():
  cash = "rs-gaap:Cash"
  to_date = [
    Span("q3", JAN, SEP, {REVENUE: 45.0, cash: 300.0}, frozenset({cash})),
    Span("k", JAN, DEC, {REVENUE: 70.0, cash: 320.0}, frozenset({cash})),
  ]
  found = quarters(to_date)
  ending = by_quarter(found, cash)[4]
  assert (ending.value, ending.how, ending.less) == (320.0, STATED, None)
  assert by_quarter(found)[4].value == 25.0


def test_of_two_filings_for_a_span_the_one_filed_later_is_taken_whatever_its_number():
  # An amendment filed through another agent has a number that sorts first.
  original = Span("0002-25-000009", JAN, MAR, {REVENUE: 100.0}, filed=date(2025, 5, 1))
  amended = Span("0001-25-000001", JAN, MAR, {REVENUE: 101.0}, filed=date(2025, 8, 1))
  (first,) = quarters([amended, original])
  assert (first.value, first.filing) == (101.0, "0001-25-000001")
  days = {original.filing: original.filed, amended.filing: amended.filed}
  read = {(s.filing, s.start, s.end): dict(s.rows) for s in (original, amended)}
  (again,) = derive(read, {}, filed=days)["standardized"]
  assert again.value == 101.0


def test_a_quarter_no_longer_span_holds_is_taken_as_the_first_and_says_so():
  (alone,) = quarters([span("q", JUL, SEP, 130.0)])
  assert (alone.quarter, alone.year_start, alone.inferred) == (1, JUL, True)
  assert not any(q.inferred for q in quarters(a_year()))
  # A balance sheet placed by such a quarter carries the same doubt.
  (sheet,) = balances([Span("q", None, SEP, {"rs-gaap:Assets": 9.0})], [alone])
  assert sheet.inferred


def test_a_quarter_names_the_span_of_its_filing_it_was_read_from():
  found = by_quarter(quarters(a_year()))
  assert found[3].from_start == JUL  # stated: its own span
  assert found[4].from_start == JAN  # the year, less the nine months from JAN


def test_four_quarters_that_do_not_come_to_the_year_say_by_how_much():
  # The nine months were recast after the second quarter was filed: the
  # quarters as stated come to 350 and the filer now says 330.
  year = a_year()
  year[4] = span("q3", JAN, SEP, 330.0)
  found = by_quarter(quarters(year))

  assert found[4].value == 170.0  # the year less the nine months as recast
  assert {q.year_gap for q in found.values()} == {20.0}
  assert {q.year_gap for q in by_quarter(quarters(a_year())).values()} == {0.0}


def test_a_year_short_a_quarter_has_no_gap_to_state():
  short = [found for found in a_year() if found.filing != "q2"]
  assert {q.year_gap for q in quarters(short)} == {None}


def test_a_quarter_stated_from_a_day_off_is_not_derived_as_well():
  # A year of weeks: the third quarter stated from a Monday, the six months
  # ending the Saturday two days before.
  spans = [
    span("q2", JAN, date(2025, 6, 28), 220.0),
    span("q3", date(2025, 7, 1), SEP, 130.0),
    span("q3", JAN, SEP, 350.0),
  ]
  third = [q for q in quarters(spans) if q.end == SEP]
  assert [(q.how, q.start) for q in third] == [(STATED, date(2025, 7, 1))]


def test_a_year_of_twelve_week_quarters_and_one_of_sixteen_has_four():
  # 16, 12, 12 and 12 weeks.
  first, half, nine = date(2025, 4, 22), date(2025, 7, 15), date(2025, 10, 7)
  year_end = date(2025, 12, 30)
  spans = [
    span("q1", JAN, first, 160.0),
    span("q2", JAN, half, 280.0),
    span("q3", JAN, nine, 400.0),
    span("k", JAN, year_end, 520.0),
  ]
  found = by_quarter(quarters(spans))
  assert {place: q.value for place, q in found.items()} == {
    1: 160.0,
    2: 120.0,
    3: 120.0,
    4: 120.0,
  }
  assert found[1].how == STATED


def test_a_corrected_quarter_keeps_the_cash_it_ends_on():
  cash = "rs-gaap:Cash"
  standardized = {
    ("q3", JAN, SEP): {REVENUE: 45.0, cash: 300.0},
    ("k", JAN, DEC): {REVENUE: 70.0, cash: 320.0},
  }
  # Only the nine months were corrected; the cash is the year's, as filed.
  corrected = {("q3", JAN, SEP): {REVENUE: 40.0, cash: 300.0}}
  found = derive(standardized, corrected, balance_rows=frozenset({cash}))
  fourth = {q.row: q.value for q in found["corrected"] if q.quarter == 4}

  assert fourth == {REVENUE: 30.0, cash: 320.0}


def test_of_a_quarter_and_the_span_since_a_filer_began_the_quarter_is_the_quarter():
  began = date(2025, 6, 5)
  spans = [span("q3", JUL, SEP, 30.0), span("q3", began, SEP, 36.0)]
  found = quarters(spans)

  assert [(q.start, q.value) for q in found] == [(JUL, 30.0)]
  # The longer span holds the quarter and is no year: where the quarter falls
  # in a year is a guess, and says so.
  assert found[0].year_start == began and found[0].inferred


def test_figures_on_one_basis_come_to_no_gap_whatever_floats_make_of_them():
  tenths = [
    span("q1", JAN, MAR, 0.1),
    span("q2", APR, JUN, 0.2),
    span("q3", JUL, SEP, 0.3),
    span("q3", JAN, SEP, 0.1 + 0.2 + 0.3),
    span("k", JAN, DEC, 1.0),
  ]
  assert {q.year_gap for q in quarters(tenths)} == {0.0}


def test_a_year_with_two_values_for_one_quarter_states_no_gap():
  # A third quarter stated from July, and one derived from a half year that
  # ended ten days before it: nothing says which the year's third quarter is.
  spans = [
    span("q1", JAN, MAR, 100.0),
    span("q2", JAN, date(2025, 6, 20), 210.0),
    span("q3", JUL, SEP, 130.0),
    span("q3", JAN, SEP, 350.0),
    span("k", JAN, DEC, 500.0),
  ]
  found = quarters(spans)

  assert sorted(q.quarter for q in found) == [1, 2, 3, 3, 4]
  assert {q.year_gap for q in found} == {None}


def test_a_quarter_is_at_most_seventeen_weeks():
  from datetime import timedelta

  from robosystems.operations.standardization.quarters import is_quarter

  assert is_quarter(JAN, JAN + timedelta(weeks=17) - timedelta(days=1))
  # Four calendar months, January to April, are a year to date and no quarter.
  assert not is_quarter(JAN, date(2025, 4, 30))


def test_spans_from_the_day_a_filer_began_are_not_taken_for_its_year():
  # Statements that begin on the first of March, in a year that ends in
  # December: every quarter is found, and none is placed in a year.
  began = date(2025, 3, 1)
  spans = [
    span("q2", APR, JUN, 30.0),
    span("q2", began, JUN, 40.0),
    span("q3", JUL, SEP, 35.0),
    span("q3", began, SEP, 75.0),
    span("k", began, DEC, 115.0),
  ]
  found = quarters(spans)

  assert [(q.start, q.value, q.how) for q in found] == [
    (APR, 30.0, STATED),
    (JUL, 35.0, STATED),
    (OCT, 40.0, DIFFERENCE),
  ]
  assert all(q.inferred for q in found)
  # The balance sheet the short period ends on is placed no better.
  (sheet,) = balances([Span("k", None, DEC, {"rs-gaap:Assets": 9.0})], found)
  assert sheet.inferred


def a_year_in_progress():
  """Two quarterly reports of a year whose annual report is not out."""
  return [
    span("q1", JAN, MAR, 100.0),
    span("q2", APR, JUN, 120.0),
    span("q2", JAN, JUN, 220.0),
  ]


def test_a_year_in_progress_is_placed_by_the_year_stated_before_it():
  before = span("k-24", date(2024, 1, 1), date(2024, 12, 31), 400.0)
  found = by_quarter(quarters([before, *a_year_in_progress()]))

  assert {place: (q.year_start, q.inferred) for place, q in found.items()} == {
    1: (JAN, False),
    2: (JAN, False),
  }
  # With no year before it, nothing says the spans to date open a year.
  assert all(q.inferred for q in quarters(a_year_in_progress()))


def test_a_year_another_statement_states_places_a_quarter():
  # The year as the filer's cash flow statement states it, where its income
  # statement for the year was not read.
  found = by_quarter(quarters(a_year_in_progress(), years=[(JAN, DEC)]))

  assert {place: (q.year_start, q.inferred) for place, q in found.items()} == {
    1: (JAN, False),
    2: (JAN, False),
  }


def test_a_year_cut_short_by_a_new_year_end_places_no_quarter():
  # A year to March 2025, two quarters of the next, and then a year end
  # moved to December: spans that open in January and run past March.
  last_march_year = span("k", date(2024, 4, 1), date(2025, 3, 31), 400.0)
  first, second = (
    span("q1", APR, JUN, 101.0),
    [span("q2", JUL, SEP, 102.0), span("q2", APR, SEP, 203.0)],
  )
  before_the_change = quarters([last_march_year, first, *second])
  # As first reported they are the first two quarters of a year from April.
  assert [(q.quarter, q.year_start, q.inferred) for q in before_the_change] == [
    (1, APR, False),
    (2, APR, False),
  ]

  new_year = [
    span("n1", date(2026, 1, 1), date(2026, 3, 31), 111.0),
    span("n2", date(2026, 4, 1), date(2026, 6, 30), 112.0),
    span("n2", date(2026, 1, 1), date(2026, 6, 30), 223.0),
  ]
  found = quarters([last_march_year, first, *second, *new_year])

  assert all(q.inferred for q in found)


@pytest.mark.parametrize(
  ("recorded", "read"),
  [
    ("1231", (12, 31)),
    ("0926", (9, 26)),
    (" 0131 ", (1, 31)),
    # Nothing on record, or nothing that is a day of the year.
    (None, None),
    ("", None),
    ("1331", None),
    ("12-31", None),
  ],
)
def test_a_fiscal_year_end_is_read_from_the_four_digits_on_record(recorded, read):
  assert year_end_of(recorded) == read


@pytest.mark.parametrize(
  ("year_end", "opened", "opens"),
  [
    # The day after a December year end, and the Sunday a year of weeks opens.
    ((12, 31), JAN, True),
    ((12, 31), date(2024, 12, 29), True),
    # A year of weeks whose end on record is the latest, six days off this one.
    ((9, 26), date(2024, 9, 29), True),
    ((1, 31), date(2026, 1, 26), True),
    # A leap day on record, in a year that has none.
    ((2, 29), date(2025, 3, 1), True),
    # A span that opens weeks into the year, or at the old year end.
    ((12, 31), date(2025, 2, 6), False),
    ((12, 31), date(2025, 1, 16), False),
    ((12, 31), JUL, False),
  ],
)
def test_a_span_to_date_opens_a_year_the_day_after_the_filers_year_end(
  year_end, opened, opens
):
  assert opens_a_year(opened, [(opened, opened)], year_end=year_end) is opens


def test_a_first_year_registrant_is_placed_by_its_year_end_alone():
  found = by_quarter(quarters(a_year_in_progress(), year_end=(12, 31)))

  assert {place: (q.year_start, q.inferred) for place, q in found.items()} == {
    1: (JAN, False),
    2: (JAN, False),
  }
  # The same reports from a filer whose year ends in June open no year.
  assert all(q.inferred for q in quarters(a_year_in_progress(), year_end=(6, 30)))


def test_a_filers_own_year_outranks_what_is_on_record_until_its_spans_show_a_move():
  # A year to March and then spans from April. They open a year because the
  # filer's own year ends the day before, whatever is on record for it: its
  # March year end, a December one, a day that is none of its year ends.
  last_march_year = span("k", date(2024, 4, 1), date(2025, 3, 31), 400.0)
  from_april = [span("q2", JUL, SEP, 102.0), span("q2", APR, SEP, 203.0)]

  for on_record in ((3, 31), (12, 31), (8, 15), None):
    found = quarters([last_march_year, *from_april], year_end=on_record)
    assert [(q.quarter, q.inferred) for q in found] == [(2, False)], on_record

  # Then six months from January are reported: a span to date that opens
  # inside that year, on the day after the year end on record. The year end
  # has moved, and the months from April are the months between.
  from_january = span("n2", date(2026, 1, 1), date(2026, 6, 30), 223.0)
  moved = quarters([last_march_year, *from_april, from_january], year_end=(12, 31))
  assert [q.inferred for q in moved if q.end == SEP] == [True]
  # A quarter from January says nothing: the third quarter of a year from
  # April opens that day too.
  third = span("n1", date(2026, 1, 1), date(2026, 3, 31), 111.0)
  not_shown = quarters([last_march_year, *from_april, third], year_end=(12, 31))
  assert [q.inferred for q in not_shown if q.end == SEP] == [False]


def test_a_filings_own_cover_page_outranks_the_record_for_the_filer():
  # No year behind it. The record says June; the reports' own cover pages
  # say December, and the spans to date open in January.
  def reported(cover: int | None):
    return [
      Span(s.filing, s.start, s.end, s.rows, year_end_month=cover)
      for s in a_year_in_progress()
    ]

  assert all(q.inferred for q in quarters(reported(None), year_end=(6, 30)))
  assert not any(q.inferred for q in quarters(reported(12), year_end=(6, 30)))
  assert not any(q.inferred for q in quarters(reported(12)))
  # Where the two name the same month, the record's day is the finer test.
  assert not any(q.inferred for q in quarters(reported(12), year_end=(12, 31)))
  assert all(q.inferred for q in quarters(reported(6), year_end=(6, 30)))


def test_a_stale_record_does_not_hide_a_move_the_cover_pages_show():
  # The record still says March. The reports from January say December on
  # their own cover pages: the months from April are the months between, and
  # the months from January open the new year.
  last_march_year = span("k", date(2024, 4, 1), date(2025, 3, 31), 400.0)
  old = [span("q2", JUL, SEP, 102.0), span("q2", APR, SEP, 203.0)]
  jan = date(2026, 1, 1)
  new = [
    Span("n1", jan, date(2026, 3, 31), {REVENUE: 111.0}, year_end_month=12),
    Span(
      "n2", date(2026, 4, 1), date(2026, 6, 30), {REVENUE: 112.0}, year_end_month=12
    ),
    Span("n2", jan, date(2026, 6, 30), {REVENUE: 223.0}, year_end_month=12),
  ]
  found = quarters([last_march_year, *old, *new], year_end=(3, 31))

  assert {(q.start, q.inferred) for q in found} == {
    (JUL, True),
    (jan, False),
    (date(2026, 4, 1), False),
  }


@pytest.mark.parametrize(
  "year_start",
  [
    date(2024, 1, 1),
    date(2023, 12, 31),
    date(2024, 1, 14),
    date(2024, 1, 15),
    date(2024, 2, 29),
    date(2023, 7, 1),
    date(2024, 12, 29),
    date(2025, 2, 2),
  ],
)
def test_a_year_is_named_here_as_the_projection_names_it(year_start):
  import duckdb

  from robosystems.operations.standardization.quarters import fiscal_year_of
  from robosystems.taxonomy.scripts.project_standardized import _FISCAL_YEAR

  (named,) = duckdb.connect().execute(
    f"SELECT {_FISCAL_YEAR.format(start='CAST(? AS DATE)')}", [year_start]
  ).fetchone() or (None,)
  assert fiscal_year_of(year_start) == named


def test_a_span_across_the_day_a_year_would_end_stops_it_whatever_is_on_record():
  spans = [(APR, SEP), (date(2026, 1, 1), date(2026, 6, 30))]

  assert opens_a_year(APR, spans[:1], year_end=(3, 31))
  assert not opens_a_year(APR, spans, year_end=(3, 31))


def test_of_two_years_that_overlap_the_one_on_the_filers_year_end_is_its_year():
  june_year = (date(2023, 7, 1), date(2024, 6, 30))
  calendar_year = (date(2024, 1, 1), date(2024, 12, 31))
  before, after = (date(2022, 7, 1), date(2023, 6, 30)), (JAN, DEC)
  stated = [before, june_year, calendar_year, after]

  assert fiscal_years(stated, (12, 31)) == {before, calendar_year, after}
  # A year end not yet moved on record keeps the June year.
  assert fiscal_years(stated, (6, 30)) == {before, june_year, after}
  # With none on record, the one that ends later: the calendar moved to.
  assert fiscal_years(stated) == {before, calendar_year, after}
  # A stale record, and the calendar year's own report says December: each
  # ends where its own filing puts the year end, and the later one stands.
  covers = {june_year: 6, calendar_year: 12}
  assert fiscal_years(stated, (6, 30), covers) == {before, calendar_year, after}
  # One year stated twice from a day apart is one year, and a span that is
  # not a year long is none.
  twice = [(JAN, DEC), (date(2025, 1, 2), DEC), (JAN, JUN)]
  assert fiscal_years(twice, (12, 31)) == set(twice[:2])


def test_a_quarter_is_placed_in_the_fiscal_year_of_two_that_hold_it():
  june_year = span("k-jun", date(2023, 7, 1), date(2024, 6, 30), 100.0)
  first_nine = span("q-mar", date(2023, 7, 1), date(2024, 3, 31), 60.0)
  third = span("q-mar", date(2024, 1, 1), date(2024, 3, 31), 30.0)
  calendar = span("k-dec", date(2024, 1, 1), date(2024, 12, 31), 180.0)

  found = quarters([june_year, first_nine, third, calendar], year_end=(12, 31))
  placed = {(q.start, q.end): (q.year_start, q.quarter, q.inferred) for q in found}

  # January to March is the calendar year's first quarter, not the June
  # year's third; April to June its second, not the June year's fourth.
  assert placed == {
    (date(2024, 1, 1), date(2024, 3, 31)): (date(2024, 1, 1), 1, False),
    (date(2024, 4, 1), date(2024, 6, 30)): (date(2024, 1, 1), 2, False),
  }


def test_years_that_overlap_and_are_named_apart_are_both_fiscal_years():
  # A December year end moved to June, and the whole year to June reported:
  # calendar 2023 is fiscal 2023 and July 2023 to June 2024 is fiscal 2024.
  calendar_2023 = (date(2023, 1, 1), date(2023, 12, 31))
  to_june = (date(2023, 7, 1), date(2024, 6, 30))

  for on_record in ((6, 30), (12, 31), (3, 31), None):
    assert fiscal_years([calendar_2023, to_june], on_record) == {
      calendar_2023,
      to_june,
    }
