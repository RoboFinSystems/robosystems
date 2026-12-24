"""The metrics computed on public filers' statements: the library's catalog
under its own names, and the package tried on the filings beside it."""

import json

import pytest

from robosystems.operations.standardization.metric_packages import (
  METRIC_STYLES,
  read_metrics,
)
from robosystems.operations.standardization.metrics import read
from robosystems.operations.standardization.styles import read_style
from robosystems.taxonomy.discovery import framework_root

pytestmark = pytest.mark.unit

PACKAGE = (
  framework_root("rs-gaap") / "packages" / "rs-gaap-filer-metrics" / "v1"
) / "taxonomy.jsonld"


@pytest.fixture(scope="module")
def metrics():
  return read_metrics()


def test_every_rule_is_read_as_the_catalogs_are(metrics):
  assert len(read(metrics)) == len(metrics)
  names = [metric.qname for metric in metrics]
  assert len(set(names)) == len(names)
  assert {name.split(":")[0] for name in names} == {"rs-metric", "rs-filer-metric"}


def test_no_metric_is_under_the_librarys_name_and_under_this_one(metrics):
  by_package: dict[str, set[str]] = {}
  for metric in metrics:
    prefix, name = metric.qname.split(":")
    by_package.setdefault(prefix, set()).add(name)
  assert not by_package["rs-metric"] & by_package["rs-filer-metric"]
  # Nor one formula under two names.
  written = [metric.expression.split("=", 1)[1].strip() for metric in metrics]
  assert len(set(written)) == len(written)


@pytest.mark.parametrize("style", METRIC_STYLES)
def test_every_operand_is_a_row_of_the_style_or_a_metric(metrics, style):
  rows = {row for found in read_style(style).rows.values() for row in found}
  names = {metric.qname for metric in metrics}
  missing = {
    (metric.qname, operand)
    for metric in metrics
    for operand in metric.operands.values()
    if operand not in rows and operand not in names
  }
  assert missing == set()


def test_the_package_is_a_file_only_and_seeded_into_no_library():
  manifest = (framework_root("rs-gaap") / "v1.json").read_text(encoding="utf-8")
  assert "rs-gaap-filer-metrics" not in manifest
  document = json.loads(PACKAGE.read_text(encoding="utf-8"))
  assert document["standard"] == "rs-gaap-filer-metrics"
  ids = [str(node.get("@id")) for node in document["@graph"]]
  assert not [name for name in ids if name.startswith("rs-metric:")]


def test_a_figure_at_a_date_is_told_from_one_over_a_span(metrics):
  instant = {metric.qname for metric in metrics if metric.instant}
  assert instant == {
    "rs-metric:WorkingCapital",
    "rs-metric:CurrentRatio",
    "rs-metric:QuickRatio",
    "rs-metric:DebtToEquity",
    "rs-filer-metric:TotalDebt",
  }


def test_a_measure_is_computed_once_and_the_metrics_on_it_name_it(metrics):
  by_name = {metric.qname: metric for metric in metrics}
  free = by_name["rs-filer-metric:FreeOperatingCashFlow"]
  assert "rs-filer-metric:CapitalExpenditures" in free.operands.values()
  # Rows a filer may have only some of count as nothing where it has none.
  spending = by_name["rs-filer-metric:CapitalExpenditures"]
  assert set(spending.fallbacks.values()) == {0.0} and len(spending.fallbacks) == 2
  debt = by_name["rs-filer-metric:TotalDebt"]
  assert len(debt.fallbacks) == 4
  for name in ("CashFromOperationsToTotalDebt", "FreeOperatingCashFlowToTotalDebt"):
    assert debt.qname in by_name[f"rs-filer-metric:{name}"].operands.values()
