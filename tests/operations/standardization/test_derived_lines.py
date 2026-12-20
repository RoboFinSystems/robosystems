"""A line a report states only by member: when it gets a value, and which."""

import pytest

from robosystems.operations.standardization.report_lines import _derive

pytestmark = pytest.mark.unit

TOTAL, CASH, PAYABLES = "x:Total", "x:Cash", "x:Payables"
PARTY = "x:PartyAxis"


def derive(plain, by_member, parents=None, weights=None):
  parents = parents or {CASH: TOTAL, PAYABLES: TOTAL}
  return _derive(plain, by_member, parents, weights or {})


def test_the_members_are_summed_where_the_total_is_short_by_their_sum():
  out = derive(
    {TOTAL: 100_400.0, CASH: 60_100.0},
    {PAYABLES: {PARTY: {"x:Trade": 30_200.0, "x:Related": 10_100.0}}},
  )
  assert out == {PAYABLES: (40_300.0, (f"{PARTY}=x:Related", f"{PARTY}=x:Trade"))}


def test_members_that_repeat_another_line_give_no_value():
  # The total is whole without the line: its members sit in a note.
  out = derive(
    {TOTAL: 60_100.0, CASH: 60_100.0},
    {PAYABLES: {PARTY: {"x:Trade": 30_200.0, "x:Related": 10_100.0}}},
  )
  assert out == {}


def test_two_members_stating_the_same_figure_are_read_once():
  out = derive(
    {TOTAL: 90_300.0, CASH: 60_100.0},
    {PAYABLES: {PARTY: {"x:Trade": 30_200.0, "x:Related": 30_200.0}}},
  )
  assert out[PAYABLES][0] == 30_200.0 and len(out[PAYABLES][1]) == 1


def test_the_axis_that_closes_the_total_is_the_one_read():
  out = derive(
    {TOTAL: 100_400.0, CASH: 60_100.0},
    {
      PAYABLES: {
        PARTY: {"x:Trade": 30_200.0, "x:Related": 10_100.0},
        "x:RegionAxis": {"x:North": 5_500.0},
      }
    },
  )
  assert out[PAYABLES][0] == 40_300.0
  assert all(source.startswith(PARTY) for source in out[PAYABLES][1])


def test_a_part_the_filer_subtracts_closes_the_gap_with_its_sign():
  out = derive(
    {TOTAL: 19_800.0, CASH: 60_100.0},
    {PAYABLES: {PARTY: {"x:Trade": 30_200.0, "x:Related": 10_100.0}}},
    weights={PAYABLES: -1.0},
  )
  assert out[PAYABLES][0] == 40_300.0


def test_with_no_total_to_test_against_one_axis_is_summed_and_several_are_not():
  one = {PAYABLES: {PARTY: {"x:Trade": 30_200.0, "x:Related": 10_100.0}}}
  assert derive({}, one, parents={})[PAYABLES][0] == 40_300.0
  two = {PAYABLES: {PARTY: {"x:Trade": 30_200.0}, "x:RegionAxis": {"x:North": 5_500.0}}}
  assert derive({}, two, parents={}) == {}


def test_where_nothing_closes_the_total_it_says_nothing_about_the_line():
  # The total is off by something else, so the line keeps the simple reading.
  out = derive(
    {TOTAL: 500_000.0, CASH: 60_100.0},
    {PAYABLES: {PARTY: {"x:Trade": 30_200.0, "x:Related": 10_100.0}}},
  )
  assert out[PAYABLES][0] == 40_300.0
