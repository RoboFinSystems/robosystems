"""The metrics computed on public filers' standardized statements, read from
the packages that define them.

Two packages, in the one rule language. ``rs-metric`` is the library's
catalog, and its metrics are computed here under their own names: one formula,
one name. ``rs-gaap-filer-metrics`` holds what the library does not have yet,
tried on the filings before any of it is admitted there. It is a file only,
in no manifest, as the filer styles are.

A metric is declared for the styles it applies to. Today that is the corporate
style alone: a bank's balance sheet has no current assets to divide, and what
an insurer's turnover would mean is not settled.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from functools import cache
from pathlib import Path

from robosystems.operations.standardization.metrics import Metric
from robosystems.operations.standardization.styles import _PACKAGES
from robosystems.taxonomy.loader import load_taxonomy_package

METRIC_PACKAGES = ("rs-metric", "rs-gaap-filer-metrics")
# The filer styles a metric is computed for.
METRIC_STYLES = ("CorporateFiler",)
# metric -> row -> the style's rows that hold the same kind of line under
# another name. The style adds each into current assets on its own, so they
# add up. In a ledger's library one of them can be the total of the others,
# which is why the rule itself names only the first.
_ROWS_BESIDE: dict[str, dict[str, tuple[str, ...]]] = {
  "rs-metric:QuickRatio": {
    "rs-gaap:AccountsReceivableNetCurrent": (
      "rs-gaap:ReceivablesNetCurrent",
      "rs-gaap:AccountsAndOtherReceivablesNetCurrent",
    ),
    "rs-gaap:ShortTermInvestments": (
      "rs-gaap:AvailableForSaleSecuritiesDebtSecuritiesCurrent",
    ),
  }
}


def read_metrics(root: Path = _PACKAGES) -> list[Metric]:
  """Every ``Derive`` rule of the metric packages, as a metric to compute."""
  metrics: list[Metric] = []
  for name in METRIC_PACKAGES:
    package = load_taxonomy_package(root / name / "v1" / "taxonomy.jsonld")
    # By local name: the loader gives a prefix only to the namespaces the
    # library declares, and a package tried here first is not one of them.
    periods = {
      element.qname.rsplit(":", 1)[-1]: element.period_type
      for element in package.elements
    }
    for rule in package.rules:
      if rule.rule_pattern != "Derive" or rule.rule_target is None:
        continue
      qname = rule.rule_target.target_ref
      metrics.append(
        Metric(
          qname=qname,
          expression=rule.rule_expression,
          operands={v.variable_name: v.variable_qname for v in rule.rule_variables},
          fallbacks={
            v.variable_name: float(v.fallback_value)
            for v in rule.rule_variables
            if v.fallback_value is not None
          },
          instant=periods[qname.split(":", 1)[1]] == "instant",
          message=rule.rule_message or "",
          beside=_ROWS_BESIDE.get(qname, {}),
        )
      )
  return metrics


@cache
def load_metrics() -> tuple[Metric, ...]:
  return tuple(read_metrics())


@dataclass(frozen=True)
class MetricElement:
  qname: str
  label: str
  period_type: str
  item_type: str | None
  monetary: bool
  abstract: bool
  balance: str | None


@dataclass(frozen=True)
class MetricCatalog:
  """One metric package as a graph needs it: the structure that lists its
  metrics, and each as an element."""

  package: str
  # What a filer's set of these metrics is called, where a statement's set is
  # called ``income``.
  statement: str
  namespace_uri: str
  prefix: str
  role: str
  name: str
  container: str
  # In the order the package presents them, the container left out.
  elements: tuple[MetricElement, ...]
  container_element: MetricElement


_STATEMENTS = {"rs-metric": "metrics", "rs-gaap-filer-metrics": "filer_metrics"}


def read_catalogs(root: Path = _PACKAGES) -> list[MetricCatalog]:
  """The metric packages' elements and structures, read from the files: the
  loader gives a prefix only to namespaces the library declares."""
  catalogs: list[MetricCatalog] = []
  for package in METRIC_PACKAGES:
    path = root / package / "v1" / "taxonomy.jsonld"
    document = json.loads(path.read_text(encoding="utf-8"))
    nodes = {str(node.get("@id")): node for node in document["@graph"]}

    def element(qname: str, nodes: dict[str, dict] = nodes) -> MetricElement:
      node = nodes[qname]
      return MetricElement(
        qname=qname,
        label=str(node.get("label") or qname),
        period_type=str(node.get("periodType") or "duration"),
        item_type=node.get("itemType"),
        monetary=bool(node.get("monetary")),
        abstract=bool(node.get("abstract")),
        balance=node.get("balance"),
      )

    (container,) = [name for name, node in nodes.items() if "roleUri" in node]
    role = str(nodes[container]["roleUri"])
    listed = sorted(
      (float(node.get("order") or 0), str(node["to"]["@id"]))
      for node in nodes.values()
      if node.get("associationType") == "presentation" and node.get("role") == role
    )
    catalogs.append(
      MetricCatalog(
        package=package,
        statement=_STATEMENTS[package],
        namespace_uri=str(document["namespace_uri"]),
        prefix=container.split(":", 1)[0],
        role=role,
        name=str(nodes[container].get("structureName") or container),
        container=container,
        elements=tuple(element(qname) for _, qname in listed),
        container_element=element(container),
      )
    )
  return catalogs
