"""A filer's quarters: the ones it states, and the ones only a difference of
two longer spans gives."""

from datetime import date

import pytest

from robosystems.operations.standardization.quarters import (
  DIFFERENCE,
  STATED,
  Span,
  balances,
  is_quarter,
  quarters,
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
  # The longer span holds the quarter, so its year opens the day it began.
  assert found[0].year_start == began and not found[0].inferred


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


def test_a_quarter_is_at_most_a_hundred_and_twenty_days():
  from datetime import timedelta

  from robosystems.operations.standardization.quarters import is_quarter

  assert is_quarter(JAN, JAN + timedelta(days=119))
  assert not is_quarter(JAN, JAN + timedelta(days=120))
