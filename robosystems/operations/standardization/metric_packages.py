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

from functools import cache
from pathlib import Path

from robosystems.operations.standardization.metrics import Metric
from robosystems.operations.standardization.styles import _PACKAGES
from robosystems.taxonomy.loader import load_taxonomy_package

METRIC_PACKAGES = ("rs-metric", "rs-gaap-filer-metrics")
# The filer styles a metric is computed for.
METRIC_STYLES = ("CorporateFiler",)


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
        )
      )
  return metrics


@cache
def load_metrics() -> tuple[Metric, ...]:
  return tuple(read_metrics())
