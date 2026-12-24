"""A fact's unit: its stored form, the measure it stands for, what a concept's
item type admits, and what an expression makes of its operands' units."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from robosystems.operations.information_block.units import (
  InvalidUnit,
  combine_units,
  default_unit,
  stored_unit,
  unit_measure,
  unit_measure_sql,
  validated_unit,
)

pytestmark = pytest.mark.unit

# Every stored unit and its measure; the pairs both directions must agree on.
ROUND_TRIPS = [
  ("USD", "iso4217:USD"),
  ("EUR", "iso4217:EUR"),
  ("pure", "xbrli:pure"),
  ("shares", "xbrli:shares"),
  ("USD/shares", "iso4217:USD/xbrli:shares"),
  ("rsx:Star", "rsx:Star"),
  ("USD/rsx:Signup", "iso4217:USD/rsx:Signup"),
  ("utr:sqft", "utr:sqft"),
]


def _element(item_type: str | None, *, monetary: bool = False) -> SimpleNamespace:
  return SimpleNamespace(
    qname="rsx:Thing", name="Thing", item_type=item_type, is_monetary=monetary
  )


@pytest.mark.parametrize(("stored", "measure"), ROUND_TRIPS)
def test_a_unit_round_trips_between_its_stored_form_and_its_measure(stored, measure):
  assert unit_measure(stored) == measure
  assert stored_unit(measure) == stored


def test_a_custom_measure_keeps_its_namespace_through_the_round_trip():
  assert unit_measure(stored_unit("rsx:Star")) == "rsx:Star"


INSTANCE = "http://www.xbrl.org/2003/instance"
CURRENCY = "http://www.xbrl.org/2003/iso4217"


@pytest.mark.parametrize(
  ("measure", "uris", "stored"),
  [
    # A filing binds the instance namespace as it likes; the measure is the same.
    ("i:shares", (f"{INSTANCE}#shares",), "shares"),
    ("i:pure", (f"{INSTANCE}#pure",), "pure"),
    ("c:USD/i:shares", (f"{CURRENCY}#USD", f"{INSTANCE}#shares"), "USD/shares"),
    # A measure in any other namespace keeps the file's prefix.
    ("acme:Store", ("https://acme.example/units#Store",), "acme:Store"),
    ("xbrli:Store", ("https://acme.example/units#Store",), "xbrli:Store"),
    # A prefix the file binds to nothing, or no namespace at all: the prefix decides.
    ("xbrli:shares", ("xbrli#shares",), "shares"),
    ("xbrli:pure", (None,), "pure"),
    ("i:shares", (), "i:shares"),
    ("iso4217:USD/xbrli:shares", (f"{CURRENCY}#USD",), "USD/shares"),
  ],
)
def test_a_standard_measure_is_known_by_its_namespace_not_its_prefix(
  measure, uris, stored
):
  assert stored_unit(measure, uris) == stored


def test_an_unprefixed_unit_that_is_no_standard_measure_is_left_as_stored():
  assert unit_measure("days") == "days"
  assert unit_measure("usd") == "usd"


def test_the_sql_mapping_agrees_with_the_python_one():
  duckdb = pytest.importorskip("duckdb")
  stored = [s for s, _ in ROUND_TRIPS] + ["days", "usd", "A:B", "US1"]
  values = ", ".join(f"('{unit}')" for unit in stored)
  rows = (
    duckdb.connect()
    .execute(f"SELECT unit, {unit_measure_sql('unit')} FROM (VALUES {values}) t(unit)")
    .fetchall()
  )
  assert dict(rows) == {unit: unit_measure(unit) for unit in stored}


@pytest.mark.parametrize(
  ("item_type", "monetary", "expected"),
  [
    ("monetary", True, "USD"),
    ("days", False, "days"),
    ("shares", False, "shares"),
    ("ratio", False, "pure"),
    ("integer", False, "pure"),
    (None, True, "USD"),
    (None, False, "pure"),
  ],
)
def test_the_default_unit_follows_the_item_type(item_type, monetary, expected):
  assert default_unit(_element(item_type, monetary=monetary)) == expected


@pytest.mark.parametrize(
  ("item_type", "unit", "stored"),
  [
    ("monetary", "EUR", "EUR"),
    ("monetary", "iso4217:EUR", "EUR"),
    ("shares", "xbrli:shares", "shares"),
    ("ratio", "xbrli:pure", "pure"),
    ("percent", "pure", "pure"),
    ("integer", "rsx:Star", "rsx:Star"),
    ("decimal", "xbrli:pure", "pure"),
    ("decimal", "USD/rsx:Signup", "USD/rsx:Signup"),
    ("integer", "utr:sqft", "utr:sqft"),
    (None, "rsx:Visit", "rsx:Visit"),
    ("days", "days", "days"),
    ("days", "rsx:BusinessDay", "rsx:BusinessDay"),
  ],
)
def test_a_unit_the_item_type_admits_is_returned_in_stored_form(
  item_type, unit, stored
):
  assert validated_unit(unit, _element(item_type)) == stored


@pytest.mark.parametrize(
  ("item_type", "unit"),
  [
    ("monetary", "rsx:Star"),
    ("monetary", "pure"),
    ("monetary", "usd"),
    ("shares", "USD"),
    ("ratio", "USD"),
    ("percent", "rsx:Star"),
    ("integer", "USD"),
    ("integer", "Star"),
    ("monetary", "USD/shares"),
    ("string", "USD"),
    ("text_block", "pure"),
    ("integer", "rsx:Star per day"),
    ("integer", "a/b/c"),
    ("integer", ""),
    ("days", "pure"),
    ("days", "USD"),
  ],
)
def test_a_unit_the_item_type_does_not_admit_is_refused(item_type, unit):
  with pytest.raises(InvalidUnit):
    validated_unit(unit, _element(item_type))


def test_a_measure_under_a_library_prefix_is_refused():
  with pytest.raises(InvalidUnit, match="library-owned prefix"):
    validated_unit(
      "rs-gaap:Star", _element("integer"), reserved_prefixes=frozenset({"rs-gaap"})
    )


@pytest.mark.parametrize(
  ("op", "left", "right", "expected"),
  [
    ("+", "USD", "USD", "USD"),
    ("-", "rsx:Star", "rsx:Star", "rsx:Star"),
    ("/", "USD", "USD", "pure"),
    ("*", "USD", "pure", "USD"),
    ("*", "pure", "USD", "USD"),
    ("/", "USD", "pure", "USD"),
    ("/", "USD", "rsx:Signup", "USD/rsx:Signup"),
    ("/", "USD", "shares", "USD/shares"),
    ("*", "USD/shares", "shares", "USD"),
    ("*", "shares", "USD/shares", "USD"),
    ("/", "USD", "EUR", "USD/EUR"),
  ],
)
def test_an_operation_states_the_unit_of_its_result(op, left, right, expected):
  assert combine_units(op, left, right) == expected


@pytest.mark.parametrize(
  ("op", "left", "right"),
  [
    ("+", "USD", "EUR"),
    ("-", "USD", "pure"),
    ("*", "USD", "USD"),
    ("/", "pure", "USD"),
    ("/", "USD/shares", "rsx:Star"),
  ],
)
def test_an_operation_no_single_unit_states_is_refused(op, left, right):
  with pytest.raises(InvalidUnit):
    combine_units(op, left, right)
