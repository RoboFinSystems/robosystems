"""Placing a report's lines on a style's rows with code alone."""

import pytest

from robosystems.operations.standardization import ReportLine
from robosystems.operations.standardization.place import place
from robosystems.operations.standardization.styles import load_style

pytestmark = pytest.mark.unit


def line(
  name: str, parent: str | None = None, statement: str = "balance"
) -> ReportLine:
  return ReportLine(
    name=name, label=name, statement=statement, value=1.0, calc_parent=parent
  )


def placed(*lines: ReportLine):
  return place(list(lines), load_style())


def test_a_rows_own_name_takes_the_row():
  out = placed(
    line("us-gaap:AssetsCurrent"), line("us-gaap:InventoryNet", "us-gaap:AssetsCurrent")
  )
  inventory = out["us-gaap:InventoryNet"]
  assert (inventory.row, inventory.how) == ("rs-gaap:InventoryNet", "name")
  assert inventory.under == "rs-gaap:AssetsCurrent" and inventory.agrees
  assert out["us-gaap:AssetsCurrent"].how == "total"


def test_a_line_no_name_settles_goes_to_the_other_row_under_its_total():
  out = placed(
    line("us-gaap:AssetsCurrent"),
    line("exf:PrepaidsAndSundry", "us-gaap:AssetsCurrent"),
  )
  other = out["exf:PrepaidsAndSundry"]
  assert (other.row, other.how) == ("rs-gaap:OtherAssetsCurrent", "other")


def test_a_line_under_no_reported_total_is_left_unplaced():
  out = placed(line("exf:SomethingOfItsOwn"))
  assert (out["exf:SomethingOfItsOwn"].row, out["exf:SomethingOfItsOwn"].how) == (
    None,
    "unplaced",
  )


def test_a_row_under_a_different_total_than_the_filers_is_a_disagreement():
  out = placed(
    line("us-gaap:AssetsCurrent"),
    line("us-gaap:Goodwill", "us-gaap:AssetsCurrent"),
  )
  goodwill = out["us-gaap:Goodwill"]
  assert goodwill.row == "rs-gaap:Goodwill" and not goodwill.agrees


def test_one_statement_at_a_time():
  with pytest.raises(ValueError, match="one statement"):
    placed(line("us-gaap:Goodwill"), line("us-gaap:Revenues", statement="income"))
