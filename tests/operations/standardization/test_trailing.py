"""A filer's trailing twelve months: the year at a year end, and between year
ends the year, plus the span to date, less the same span a year earlier."""

from datetime import date

import pytest

from robosystems.operations.standardization.quarters import STATED, Span
from robosystems.operations.standardization.trailing import TRAILING, trailing
from robosystems.taxonomy.scripts.derive_quarters import derive_trailing

pytestmark = pytest.mark.unit

REVENUE, COSTS, CASH = (
  "rs-gaap:Revenues",
  "rs-gaap:CostOfRevenue",
  "rs-gaap:CashAndCashEquivalentsAtCarryingValue",
)


def span(filing, start, end, revenue, **rows):
  return Span(filing, date(*start), date(*end), {REVENUE: revenue, **rows})


def two_years():
  """A year, its six months, and the next year's six months and year."""
  return [
    span("q2-24", (2024, 1, 1), (2024, 6, 30), 200.0),
    span("k-24", (2024, 1, 1), (2024, 12, 31), 500.0),
    span("q2-25", (2025, 4, 1), (2025, 6, 30), 140.0),
    span("q2-25", (2025, 1, 1), (2025, 6, 30), 260.0),
    span("k-25", (2025, 1, 1), (2025, 12, 31), 600.0),
  ]


def at(found, end, row=REVENUE):
  (value,) = [v for v in found if v.end == date(*end) and v.row == row]
  return value


def test_between_year_ends_it_is_the_year_plus_the_span_to_date_less_last_years():
  value = at(trailing(two_years()), (2025, 6, 30))
  assert (value.start, value.value, value.how) == (date(2024, 7, 1), 560.0, TRAILING)


def test_a_trailing_value_names_the_three_statements_it_was_read_from():
  value = at(trailing(two_years()), (2025, 6, 30))
  assert (value.filing, value.from_start) == ("q2-25", date(2025, 1, 1))
  assert (value.year_filing, value.year_start, value.year_end) == (
    "k-24",
    date(2024, 1, 1),
    date(2024, 12, 31),
  )
  assert (value.less, value.less_start) == ("q2-24", date(2024, 1, 1))


def test_at_a_year_end_it_is_the_year_as_stated():
  value = at(trailing(two_years()), (2025, 12, 31))
  assert (value.start, value.value, value.how) == (date(2025, 1, 1), 600.0, STATED)
  assert (value.filing, value.year_filing, value.less) == ("k-25", None, None)


def test_a_quarter_inside_the_year_is_not_a_span_to_date():
  ends = [value.end for value in trailing(two_years())]
  assert ends == [date(2024, 12, 31), date(2025, 12, 31), date(2025, 6, 30)]


def test_nothing_is_written_without_the_same_span_a_year_earlier():
  flows = [s for s in two_years() if s.filing != "q2-24"]
  assert {value.end for value in trailing(flows)} == {
    date(2024, 12, 31),
    date(2025, 12, 31),
  }


def test_nothing_is_written_without_the_year_before():
  flows = [s for s in two_years() if s.filing != "k-24"]
  assert {value.end for value in trailing(flows)} == {date(2025, 12, 31)}


def test_a_first_quarter_is_a_span_to_date():
  flows = [
    span("q1-24", (2024, 1, 1), (2024, 3, 31), 90.0),
    span("k-24", (2024, 1, 1), (2024, 12, 31), 500.0),
    span("q1-25", (2025, 1, 1), (2025, 3, 31), 110.0),
  ]
  value = at(trailing(flows), (2025, 3, 31))
  assert (value.start, value.value) == (date(2024, 4, 1), 520.0)


def test_a_year_of_fifty_three_weeks_still_finds_its_spans():
  flows = [
    span("q1-24", (2023, 10, 1), (2023, 12, 30), 90.0),
    span("k-24", (2023, 10, 1), (2024, 9, 28), 500.0),
    span("q1-25", (2024, 9, 29), (2025, 1, 4), 120.0),
  ]
  value = at(trailing(flows), (2025, 1, 4))
  assert (value.start, value.value) == (date(2023, 12, 31), 530.0)


def test_of_two_filings_stating_a_span_the_later_is_taken():
  flows = [
    *two_years(),
    Span(
      "q2-24/a",
      date(2024, 1, 1),
      date(2024, 6, 30),
      {REVENUE: 210.0},
      filed=date(2024, 9, 1),
    ),
  ]
  value = at(trailing(flows), (2025, 6, 30))
  assert (value.value, value.less) == (550.0, "q2-24/a")


def test_a_row_in_only_some_of_the_spans_is_read_as_nothing_and_marked():
  flows = two_years()
  flows[3] = span("q2-25", (2025, 1, 1), (2025, 6, 30), 260.0, **{COSTS: 100.0})
  found = trailing(flows)
  costs = at(found, (2025, 6, 30), COSTS)
  assert (costs.value, costs.one_sided) == (100.0, True)
  assert at(found, (2025, 6, 30)).one_sided is False


def test_a_total_with_no_value_in_one_span_says_nothing():
  flows = two_years()
  flows[0] = span("q2-24", (2024, 1, 1), (2024, 6, 30), None)
  assert not [v for v in trailing(flows) if v.end == date(2025, 6, 30)]


def test_a_balance_is_the_span_to_dates_own_and_not_a_sum():
  flows = [
    Span(s.filing, s.start, s.end, {**s.rows, CASH: cash}, frozenset({CASH}))
    for s, cash in zip(two_years(), (30.0, 40.0, 55.0, 55.0, 70.0), strict=True)
  ]
  cash = at(trailing(flows), (2025, 6, 30), CASH)
  assert (cash.value, cash.how, cash.filing) == (55.0, STATED, "q2-25")


def test_a_year_end_that_moved_leaves_no_twelve_months_that_are_not_a_year():
  flows = [
    span("q2-24", (2024, 1, 1), (2024, 6, 30), 200.0),
    span("k-24", (2024, 1, 1), (2024, 12, 31), 500.0),
    span("q-25", (2025, 4, 1), (2025, 9, 30), 260.0),
  ]
  assert {value.end for value in trailing(flows)} == {date(2024, 12, 31)}


def _read(flows):
  return {(s.filing, s.start, s.end): dict(s.rows) for s in flows}


def test_the_derive_step_leaves_a_stated_year_to_its_filing():
  found = derive_trailing(_read(two_years()), {})
  assert [value.end for value in found["standardized"]] == [date(2025, 6, 30)]
  assert "corrected" not in found


def test_a_correction_to_any_of_the_three_spans_corrects_the_twelve_months():
  corrected = {("q2-24", date(2024, 1, 1), date(2024, 6, 30)): {REVENUE: 190.0}}
  (value,) = derive_trailing(_read(two_years()), corrected)["corrected"]
  assert (value.end, value.value) == (date(2025, 6, 30), 570.0)
