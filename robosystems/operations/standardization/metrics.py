"""A filer's metrics, computed from its standardized series.

A metric is a ``Derive`` rule over standardized rows, in the rule language the
library's metric catalog is written in (``operations/information_block/rules``):
``$ReturnOnEquity = ($NetIncomeLoss / avg($StockholdersEquity))``. The rules
are read as that catalog reads them; what differs is where an operand's value
comes from. There it is a tenant's stored fact. Here it is a value of one
filer's series, bound by period:

- a flow (revenue, cash from operations) at the span the metric is for;
- a stock (equity, receivables) at the day that span ends;
- ``avg($X)`` as the stock on the day before the span starts and on the day it
  ends, over two, whatever the span: a year's average is of two year ends, and
  that of twelve trailing months is of the balance now and a year ago;
- another metric of the same run (working capital, in a turnover) at the same
  period.

A metric whose operands are all stocks, with no average, is a figure at a date
and is computed at every balance date. Any other is computed for each span
given. An operand with no value, and no fallback declared for it, leaves the
metric out for that period: nothing is estimated. So does a division by zero,
an operand known only in part (a line that moved to another row between the
reports it was read from), and operands in more than one currency.

Each value names the series values it was computed from, with the share each
entered at (a half for either end of an average), so a metric leads back to
them.

Pure: values in, values out.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, timedelta

from robosystems.operations.information_block.rules.expressions import (
  InvalidRuleExpression,
  ParsedExpression,
  desugar_aggregates,
  evaluate_derivation,
  lhs_variable_names,
  parse_arithmetic_expression,
  variable_names_in,
)

Span = tuple[date, date]


@dataclass(frozen=True)
class Metric:
  """One ``Derive`` rule: the element it computes and how."""

  qname: str
  expression: str
  # variable name -> the row or metric it stands for
  operands: Mapping[str, str]
  # variable name -> the value it takes where the filer has none
  fallbacks: Mapping[str, float]
  # A figure at a date (a ratio of balances), not one over a span.
  instant: bool
  message: str = ""
  # row -> the rows beside it that hold the same kind of line, added to it
  beside: Mapping[str, tuple[str, ...]] = field(default_factory=dict)


@dataclass(frozen=True)
class Held:
  """A value of a filer's series, and the fact that holds it."""

  value: float
  fact: str
  unit: str | None = None
  # Read from spans that do not all have the row, so it may be part of a figure.
  partial: bool = False


@dataclass(frozen=True)
class MetricValue:
  qname: str
  start: date | None  # none for a figure at a date
  end: date
  value: float
  # (fact, share) for each series value or metric it was computed from
  made_from: tuple[tuple[str, float], ...]


@dataclass(frozen=True)
class _Read:
  metric: Metric
  parsed: ParsedExpression
  # variable name, as parsed -> the operand averaged, or none for a plain one
  averaged: Mapping[str, str | None]


def read(metrics: Iterable[Metric]) -> list[_Read]:
  """The metrics parsed, in an order that computes a metric before one that
  uses it. Raises ``InvalidRuleExpression`` for a rule that cannot be read, a
  variable with no operand, or metrics that depend on each other in a ring."""
  found: dict[str, _Read] = {}
  for metric in metrics:
    expression, averages = desugar_aggregates(metric.expression)
    names = [*metric.operands, *averages]
    parsed = parse_arithmetic_expression(expression, names)
    (target,) = lhs_variable_names(parsed) or [None]
    if target is None or metric.operands.get(target) != metric.qname:
      raise InvalidRuleExpression(
        f"{metric.qname}: the rule's left side is not the metric it computes"
      )
    # An operand named only inside ``avg()`` is not also a plain one.
    written = set(variable_names_in(parsed.tree))
    used = {
      name: averages.get(name) for name in names if name in written and name != target
    }
    found[metric.qname] = _Read(metric, parsed, used)
  ordered: list[_Read] = []
  waiting = dict(found)
  while waiting:
    ready = [
      qname
      for qname, one in waiting.items()
      if all(
        needed not in waiting or needed == qname
        for needed in _needs(one)
        if needed in found
      )
    ]
    if not ready:
      raise InvalidRuleExpression(
        f"metrics that depend on each other: {', '.join(sorted(waiting))}"
      )
    for qname in ready:
      ordered.append(waiting.pop(qname))
  return ordered


def _needs(one: _Read) -> set[str]:
  return {
    one.metric.operands[averaged or name] for name, averaged in one.averaged.items()
  }


def compute(
  metrics: Sequence[_Read],
  flows: Mapping[Span, Mapping[str, Held]],
  stocks: Mapping[date, Mapping[str, Held]],
  spans: Iterable[Span],
  *,
  fact_of: Callable[[str, date | None, date], str] | None = None,
) -> list[MetricValue]:
  """Every metric that can be computed, at each span given and each balance
  date.

  ``flows`` holds the filer's flow rows by span and ``stocks`` its balances by
  date. A row is a stock where any date holds it. ``fact_of`` names the fact a
  metric value will be, from the metric, its start and its end, so that a
  metric computed from another names that one's fact; without it the metric's
  own name stands in.
  """
  stock_rows = {row for held in stocks.values() for row in held}
  spans = sorted(set(spans))
  out: list[MetricValue] = []
  # (metric, start, end) -> its value, for the metrics that use it
  done: dict[tuple[str, date | None, date], Held] = {}

  def named(qname: str, start: date | None, end: date) -> str:
    return fact_of(qname, start, end) if fact_of else qname

  def held(one: _Read, operand: str, start: date | None, end: date) -> list[Held]:
    """What the filer has for an operand: its row, and the rows beside it."""
    rows = (operand, *one.metric.beside.get(operand, ()))
    if (operand, None, end) in done or any(row in stock_rows for row in rows):
      at, start = stocks.get(end, {}), None
    else:
      at = flows.get((start, end), {}) if start is not None else {}
    found = [at[row] for row in rows if row in at]
    other = done.get((operand, start, end))
    return found or ([other] if other else [])

  def bind(
    one: _Read, start: date | None, end: date
  ) -> tuple[dict[str, float], list[Held], list[tuple[str, float]]] | None:
    values: dict[str, float] = {}
    read_from: list[Held] = []
    made_from: list[tuple[str, float]] = []
    for name, averaged in one.averaged.items():
      operand = one.metric.operands[averaged or name]
      fallback = one.metric.fallbacks.get(averaged or name)
      if averaged is not None:
        if start is None:
          return None
        ends = [
          held(one, operand, None, day) for day in (start - timedelta(days=1), end)
        ]
        if not all(ends):
          return None
        share, found = 0.5, [*ends[0], *ends[1]]
      else:
        share, found = 1.0, held(one, operand, start, end)
        if not found:
          if fallback is None:
            return None
          values[name] = fallback
          continue
      values[name] = sum(value.value for value in found) * share
      read_from += found
      made_from += [(value.fact, share) for value in found]
    units = {value.unit for value in read_from if value.unit}
    if len(units) > 1 or any(value.partial for value in read_from):
      return None
    return values, read_from, made_from

  for one in metrics:
    periods: list[tuple[date | None, date]] = (
      [(None, day) for day in sorted(stocks)] if one.metric.instant else list(spans)
    )
    for start, end in periods:
      bound = bind(one, start, end)
      # A value made of fallbacks alone is no figure of the filer's.
      if bound is None or not bound[1]:
        continue
      try:
        value = evaluate_derivation(one.parsed, bound[0])
      except InvalidRuleExpression:
        continue
      qname = one.metric.qname
      unit = next((read.unit for read in bound[1] if read.unit), None)
      done[(qname, start, end)] = Held(value, named(qname, start, end), unit)
      out.append(MetricValue(qname, start, end, value, tuple(bound[2])))
  return out
