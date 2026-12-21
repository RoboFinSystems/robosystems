"""A line a report states only by member: when it gets a value, and which."""

import pytest

from robosystems.operations.standardization.report_lines import (
  _derive,
  _face_member,
  _readings,
)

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


def test_a_member_that_holds_another_is_not_added_to_it():
  # Related parties, and again one named party among them: the total is
  # short by the first alone.
  out = derive(
    {TOTAL: 100_400.0, CASH: 60_100.0},
    {PAYABLES: {PARTY: {"x:Related": 40_300.0, "x:NamedParty": 12_500.0}}},
  )
  assert out == {PAYABLES: (40_300.0, (f"{PARTY}=x:Related",))}


def test_the_smaller_member_alone_can_be_the_line():
  out = derive(
    {TOTAL: 72_600.0, CASH: 60_100.0},
    {PAYABLES: {PARTY: {"x:Related": 40_300.0, "x:NamedParty": 12_500.0}}},
  )
  assert out == {PAYABLES: (12_500.0, (f"{PARTY}=x:NamedParty",))}


def test_the_members_that_close_the_total_are_read_and_a_notes_members_left():
  # Four members carry the element; two of them are the face line and two
  # sit in a note.
  members = {
    "x:Term": 170_500.0,
    "x:Revolver": 597_800.0,
    "x:NotesA": 291_900.0,
    "x:NotesB": 446_000.0,
  }
  out = derive({TOTAL: 828_400.0, CASH: 60_100.0}, {PAYABLES: {PARTY: members}})
  assert out == {PAYABLES: (768_300.0, (f"{PARTY}=x:Revolver", f"{PARTY}=x:Term"))}


def test_of_two_readings_that_close_the_total_the_likelier_is_kept():
  # All the members summed closes it, and so would a group of them to
  # within rounding: the whole is the plainer reading.
  out = derive(
    {TOTAL: 100_000.0, CASH: 60_000.0, "x:Other": 0.0},
    {PAYABLES: {PARTY: {"x:Trade": 30_000.0, "x:Related": 10_000.0}}},
    parents={CASH: TOTAL, PAYABLES: TOTAL, "x:Other": TOTAL},
  )
  assert len(out[PAYABLES][1]) == 2


def restate(plain, beside, parents=None):
  parents = parents or {CASH: TOTAL, PAYABLES: TOTAL}
  return _derive(plain, {}, parents, {}, beside)


def test_a_rounded_copy_gives_way_to_members_that_make_the_total_whole():
  # 1,000,000 beside members that come to 1,040,859, in a total that only
  # adds up with the second.
  out = restate(
    {TOTAL: 1_101_000.0, CASH: 60_141.0, PAYABLES: 1_000_000.0},
    {PAYABLES: {PARTY: {"x:Trade": 31_376.0, "x:Related": 1_009_483.0}}},
  )
  assert out[PAYABLES][0] == 1_040_859.0


def test_a_line_keeps_its_plain_figure_where_the_total_is_whole():
  out = restate(
    {TOTAL: 1_060_141.0, CASH: 60_141.0, PAYABLES: 1_000_000.0},
    {PAYABLES: {PARTY: {"x:Trade": 31_376.0, "x:Related": 1_009_483.0}}},
  )
  assert out == {}


def test_no_line_is_restated_where_two_could_make_the_total_whole():
  out = restate(
    {TOTAL: 1_101_000.0, CASH: 60_141.0, PAYABLES: 1_000_000.0},
    {
      PAYABLES: {PARTY: {"x:Trade": 31_376.0, "x:Related": 1_009_483.0}},
      CASH: {PARTY: {"x:Trade": 101_000.0}},
    },
  )
  assert out == {}


def test_members_that_do_not_make_the_total_whole_change_nothing():
  out = restate(
    {TOTAL: 1_500_000.0, CASH: 60_141.0, PAYABLES: 1_000_000.0},
    {PAYABLES: {PARTY: {"x:Trade": 31_376.0, "x:Related": 1_009_483.0}}},
  )
  assert out == {}


def test_with_a_part_not_stated_only_the_members_as_a_whole_restate_a_line():
  parents = {CASH: TOTAL, PAYABLES: TOTAL, "x:Unstated": TOTAL}
  members = {PAYABLES: {PARTY: {"x:Trade": 31_376.0, "x:Related": 1_009_483.0}}}
  whole = restate(
    {TOTAL: 1_101_000.0, CASH: 60_141.0, PAYABLES: 1_000_000.0}, members, parents
  )
  assert whole[PAYABLES][0] == 1_040_859.0
  # One member alone would close this one, and what is left may as well be
  # the part the filer did not state.
  one = restate(
    {TOTAL: 1_069_624.0, CASH: 60_141.0, PAYABLES: 1_000_000.0}, members, parents
  )
  assert one == {}


def test_an_axis_of_many_members_is_not_searched_for_groups():
  members = {f"x:M{n}": 1_000.0 * (n + 1) for n in range(11)}
  readings = _readings({PARTY: members}, every=True)
  # The members left once those that equal a sum of others are taken out,
  # every member summed, and each member alone: no groups.
  assert len(readings) == 13
  assert readings[1][0] == sum(members.values())


def test_too_many_readings_to_try_falls_back_to_the_plain_ones():
  # Three lines of ten members each: every grouping of all three is far
  # past what is tried, so each is read whole or by its largest member.
  lines = ["x:A", "x:B", "x:C"]
  # Doubling, so that no member is the sum of others.
  members = {f"x:M{n}": 1_000.0 * 2**n for n in range(10)}
  out = _derive(
    {TOTAL: 3 * 1_023_000.0},
    {line: {PARTY: dict(members)} for line in lines},
    dict.fromkeys(lines, TOTAL),
    {},
  )
  assert {value for value, _ in out.values()} == {1_023_000.0}


def test_a_line_stated_twice_takes_the_figure_its_total_needs():
  out = _derive(
    {TOTAL: 262_164.0, CASH: 60_100.0, PAYABLES: 200_000.0},
    {},
    {CASH: TOTAL, PAYABLES: TOTAL},
    {},
    also={PAYABLES: (202_064.0,)},
  )
  assert out[PAYABLES][0] == 202_064.0
  assert "more than once" in out[PAYABLES][1][0]


def test_a_second_figure_is_not_taken_where_the_total_is_whole():
  out = _derive(
    {TOTAL: 260_100.0, CASH: 60_100.0, PAYABLES: 200_000.0},
    {},
    {CASH: TOTAL, PAYABLES: TOTAL},
    {},
    also={PAYABLES: (202_064.0,)},
  )
  assert out == {}


def add(plain, beside, parents=None):
  added: dict = {}
  out = _derive(
    plain, {}, parents or {CASH: TOTAL, PAYABLES: TOTAL}, {}, beside, None, added
  )
  return out, added


def test_a_parts_member_can_be_a_second_line_on_the_same_element():
  # Payables of 30,200, and payables to an affiliate of 5,100 under a
  # member: the total is short by the second.
  out, added = add(
    {TOTAL: 95_400.0, CASH: 60_100.0, PAYABLES: 30_200.0},
    {PAYABLES: {PARTY: {"x:Affiliate": 5_100.0}}},
  )
  assert out == {}
  name = f"{PAYABLES}[{PARTY}=x:Affiliate]"
  assert added == {name: (5_100.0, (f"{PARTY}=x:Affiliate",), TOTAL, 1.0, PAYABLES)}


def test_the_totals_own_element_by_member_can_be_a_part_of_it():
  out, added = add(
    {TOTAL: 95_400.0, CASH: 60_100.0, PAYABLES: 30_200.0},
    {TOTAL: {PARTY: {"x:OtherBusiness": 5_100.0}}},
  )
  assert out == {}
  assert list(added.values()) == [
    (5_100.0, (f"{PARTY}=x:OtherBusiness",), TOTAL, 1.0, None)
  ]


def test_a_member_that_is_the_whole_total_is_not_a_part_of_it():
  # Net income again, in the column for retained earnings.
  out, added = add(
    {TOTAL: 95_400.0},
    {TOTAL: {PARTY: {"x:RetainedEarnings": 95_400.0}}},
    parents={CASH: TOTAL},
  )
  assert (out, added) == ({}, {})


def test_members_that_restate_a_line_add_no_second_line_for_the_same_amount():
  # A rounded 76,600 beside members of 76,599 and 10,487: the members are
  # the line, and the smaller one is not also a line of its own.
  out, added = add(
    {TOTAL: 147_186.0, CASH: 60_100.0, PAYABLES: 76_600.0},
    {PAYABLES: {PARTY: {"x:Franchise": 76_599.0, "x:Other": 10_487.0}}},
  )
  assert out[PAYABLES][0] == 87_086.0
  assert added == {}


def test_two_things_that_could_make_a_total_whole_change_nothing():
  out, added = add(
    {TOTAL: 95_400.0, CASH: 60_100.0, PAYABLES: 30_200.0},
    {
      PAYABLES: {PARTY: {"x:Affiliate": 5_100.0}},
      CASH: {PARTY: {"x:Restricted": 5_100.0}},
    },
  )
  assert (out, added) == ({}, {})


def test_two_other_figures_that_would_each_do_change_nothing():
  out = _derive(
    {TOTAL: 262_164.0, CASH: 60_100.0, PAYABLES: 200_000.0},
    {},
    {CASH: TOTAL, PAYABLES: TOTAL},
    {},
    also={PAYABLES: (202_064.0, 202_065.0)},
  )
  assert out == {}


AXIS = "x:CompanyAxis"


def test_a_statement_stated_under_one_member_is_found_by_its_totals():
  plain = {CASH: 60_100.0}
  by_member = {
    TOTAL: {AXIS: {"x:Successor": 100_400.0}},
    "x:Assets": {AXIS: {"x:Successor": 300_000.0}},
    PAYABLES: {AXIS: {"x:Successor": 40_300.0}},
  }
  assert _face_member(plain, by_member, {TOTAL, "x:Assets"}) == (AXIS, "x:Successor")


def test_one_total_by_member_is_not_a_statement_stated_under_it():
  by_member = {TOTAL: {AXIS: {"x:Successor": 100_400.0}}}
  assert _face_member({CASH: 60_100.0}, by_member, {TOTAL}) is None


def test_totals_that_mostly_have_a_figure_of_their_own_are_read_as_they_are():
  plain = {"x:A": 1.0, "x:B": 2.0, "x:C": 3.0}
  by_member = {
    TOTAL: {AXIS: {"x:Segment": 100_400.0}},
    "x:Assets": {AXIS: {"x:Segment": 300_000.0}},
  }
  totals = {TOTAL, "x:Assets", "x:A", "x:B", "x:C"}
  assert _face_member(plain, by_member, totals) is None


def test_two_members_that_qualify_alike_are_left_to_the_totals():
  # Two registrants in one filing, or the figures as reported and adjusted.
  both = {"x:Parent": 100_400.0, "x:Subsidiary": 90_000.0}
  by_member = {TOTAL: {AXIS: dict(both)}, "x:Assets": {AXIS: dict(both)}}
  assert _face_member({}, by_member, {TOTAL, "x:Assets"}) is None
