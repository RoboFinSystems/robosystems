"""Closing income and expense into retained earnings for a balance sheet."""

from __future__ import annotations

from datetime import date

from sqlalchemy import text
from sqlalchemy.orm import Session

from robosystems.logger import logger
from robosystems.models.api.extensions import cents_to_dollars
from robosystems.operations.roboledger.entry_status import (
  landed_entry_bindparam,
)
from robosystems.operations.roboledger.reports.facts import (
  ReportFact,
  _infer_classification,
  _is_equity_flow_reducer,
  _mark_derived,
  _natural_sign,
)

# Used only when the close finds no target fact (unmapped graphs).
_ANON_RE_ELEMENT_ID = "elem_rsgaap_retained_earnings_anon"

# Labels for the anonymous fallback row, so PART/LLC graphs don't show
# "Retained Earnings".
_CLOSE_TARGET_LABELS = {
  "rs-gaap:RetainedEarningsAccumulatedDeficit": "Retained Earnings (Accumulated Deficit)",
  "rs-gaap:PartnersCapital": "Partners' Capital",
  "rs-gaap:MembersEquity": "Members' Equity",
}


def _close_target_label(qname: str) -> str:
  return _CLOSE_TARGET_LABELS.get(qname, qname)


def _find_close_target(
  facts: list[ReportFact],
  period_start: date,
  period_end: date,
  close_target_qname: str = "rs-gaap:RetainedEarningsAccumulatedDeficit",
) -> ReportFact | None:
  """The equity fact that receives the closing entry, or ``None``.

  Exact qname match, except that the corporate default also accepts any
  ``*RetainedEarnings*`` / ``*RetainedDeficit*`` qname (seeded taxonomies
  name RE differently). Form-specific targets never widen.
  """
  re_default = close_target_qname == "rs-gaap:RetainedEarningsAccumulatedDeficit"
  for fact in facts:
    if fact.period_start != period_start or fact.period_end != period_end:
      continue
    if fact.classification != "equity":
      continue
    if fact.element_qname == close_target_qname:
      return fact
    if re_default:
      qname_lower = (fact.element_qname or "").lower()
      if "retainedearnings" in qname_lower or "retaineddeficit" in qname_lower:
        return fact

  return None


def _cumulative_closeable_sums(
  session: Session,
  mapping_id: str,
  period_end: date,
  arc_type: str = "mapping",
  entity_id: str | None = None,
) -> tuple[float, float, float]:
  """Cumulative (revenue, expense, equity_reductions) from inception to period_end.

  Counted once per source account, not once per mapped target: each source
  takes one classification — reducer targets first, then trait-classified
  P&L targets ahead of inferred ones.
  """
  result = session.execute(
    text("""
      SELECT
        source_elem.id AS source_id,
        target.qname,
        target.balance_type,
        tcls.identifier AS classification,
        COALESCE(SUM(li.debit_amount), 0) AS total_debits,
        COALESCE(SUM(li.credit_amount), 0) AS total_credits
      FROM elements source_elem
      JOIN line_items li ON li.element_id = source_elem.id
      JOIN entries e ON e.id = li.entry_id
      JOIN associations mapping
        ON mapping.from_element_id = source_elem.id
        AND mapping.association_type = :arc_type
        AND mapping.structure_id = :mapping_id
      JOIN elements target ON target.id = mapping.to_element_id
      LEFT JOIN (
        SELECT et.element_id, t.identifier
        FROM element_traits et
        JOIN traits t ON t.id = et.trait_id
        WHERE et.is_primary = TRUE
          AND t.category = 'elementsOfFinancialStatements'
      ) tcls ON tcls.element_id = target.id
      WHERE e.status IN :landed_entry_statuses
        AND (:entity_id IS NULL OR e.entity_id = :entity_id)
        AND target.element_type = 'concept'
        AND target.is_abstract = false
        AND e.posting_date <= :end_date
      GROUP BY source_elem.id, target.qname, target.balance_type, tcls.identifier
    """).bindparams(landed_entry_bindparam()),
    {
      "mapping_id": mapping_id,
      "arc_type": arc_type,
      "end_date": period_end,
      "entity_id": entity_id,
    },
  )

  by_source: dict[str, list] = {}
  for row in result:
    by_source.setdefault(row.source_id, []).append(row)

  total_revenue = 0.0
  total_expenses = 0.0
  total_equity_reductions = 0.0
  for rows in by_source.values():
    reducer = next((r for r in rows if _is_equity_flow_reducer(r.qname)), None)
    if reducer is not None:
      net = cents_to_dollars(reducer.total_debits - reducer.total_credits)
      total_equity_reductions += _natural_sign(net, reducer.balance_type)
      continue
    classified = []
    for r in rows:
      cls = r.classification or _infer_classification(r.qname, r.balance_type)
      if cls in _INCOME_SIGN:
        classified.append((r.classification is None, r.qname, cls, r))
    if not classified:
      continue
    classified.sort()
    _, _, cls, row = classified[0]
    net = cents_to_dollars(row.total_debits - row.total_credits)
    natural = _natural_sign(net, row.balance_type)
    if _INCOME_SIGN[cls] > 0:
      total_revenue += natural
    else:
      total_expenses += natural

  return total_revenue, total_expenses, total_equity_reductions


# Sign each income-statement class carries into net income, applied to its
# natural-signed value (gain and expenseReversal are credit-natural, loss is
# debit-natural). Every sum that feeds net income or the retained-earnings
# close reads this one table.
_INCOME_SIGN: dict[str, int] = {
  "revenue": 1,
  "gain": 1,
  "expenseReversal": 1,
  "expense": -1,
  "loss": -1,
}


def _close_value(fact: ReportFact) -> float:
  """The close-eligible portion of a fact's value (see ``ReportFact.close_value``)."""
  return fact.value if fact.close_value is None else fact.close_value


def _close_to_retained_earnings(
  facts: list[ReportFact],
  period_start: date,
  period_end: date,
  close_target_qname: str = "rs-gaap:RetainedEarningsAccumulatedDeficit",
) -> None:
  """Add the period's revenue - expense + equity reducers to the close target.

  Uses close-eligible values so multi-mapped accounts count once. With no
  target fact (unmapped graphs), appends an anonymous row.
  """
  total_revenue = 0.0
  total_expenses = 0.0
  # Reducer values are already natural-signed negative; add without a flip.
  total_equity_reductions = 0.0

  for fact in facts:
    if fact.period_start != period_start or fact.period_end != period_end:
      continue
    sign = _INCOME_SIGN.get(fact.classification or "")
    if sign is not None:
      if sign > 0:
        total_revenue += _close_value(fact)
      else:
        total_expenses += _close_value(fact)
    elif _is_equity_flow_reducer(fact.element_qname):
      total_equity_reductions += _close_value(fact)

  net_income = total_revenue - total_expenses + total_equity_reductions
  if net_income == 0.0:
    return

  target = _find_close_target(
    facts, period_start, period_end, close_target_qname=close_target_qname
  )
  if target is not None:
    # Marked before the addition: the mark keeps the value as it was.
    _mark_derived(target, "close_to_retained_earnings", amount=net_income)
    target.value += net_income
    return

  logger.warning(
    "close_to_retained_earnings: no %s fact in scope for period "
    "%s..%s; appending anonymous fallback row. CoA is missing a mapping "
    "to the Style's earnings-home equity concept.",
    close_target_qname,
    period_start,
    period_end,
  )
  facts.append(
    ReportFact(
      element_id=_ANON_RE_ELEMENT_ID,
      element_qname=close_target_qname,
      element_name=_close_target_label(close_target_qname),
      classification="equity",
      balance_type="credit",
      value=net_income,
      period_start=period_start,
      period_end=period_end,
      period_type="instant",
      origin="derived",
      derivation={
        "computations": ["close_to_retained_earnings"],
        "amounts": {"close_to_retained_earnings": net_income},
      },
    )
  )


def _close_prior_periods_to_retained_earnings(
  session: Session,
  mapping_id: str,
  facts: list[ReportFact],
  period_start: date,
  period_end: date,
  arc_type: str = "mapping",
  close_target_qname: str = "rs-gaap:RetainedEarningsAccumulatedDeficit",
  entity_id: str | None = None,
) -> None:
  """Add un-closed net income from before the current period to the close target.

  Cumulative net income from inception through ``period_end``, minus the
  current period's (already closed). Inception is always safe: a real
  closing entry zeroes the rev/exp accounts it closes, so the cumulative
  sum is only the still-unclosed portion — no double count.
  """
  cumulative_revenue, cumulative_expenses, cumulative_equity_reductions = (
    _cumulative_closeable_sums(session, mapping_id, period_end, arc_type, entity_id)
  )
  cumulative_net_income = (
    cumulative_revenue - cumulative_expenses + cumulative_equity_reductions
  )

  current_revenue = 0.0
  current_expenses = 0.0
  current_equity_reductions = 0.0
  for fact in facts:
    if fact.period_start != period_start or fact.period_end != period_end:
      continue
    sign = _INCOME_SIGN.get(fact.classification or "")
    if sign is not None:
      if sign > 0:
        current_revenue += _close_value(fact)
      else:
        current_expenses += _close_value(fact)
    elif _is_equity_flow_reducer(fact.element_qname):
      current_equity_reductions += _close_value(fact)

  current_net_income = current_revenue - current_expenses + current_equity_reductions
  prior_periods_net_income = cumulative_net_income - current_net_income

  if prior_periods_net_income == 0.0:
    return

  target = _find_close_target(
    facts, period_start, period_end, close_target_qname=close_target_qname
  )
  if target is not None:
    # Marked before the addition: the mark keeps the value as it was.
    _mark_derived(
      target,
      "close_prior_periods_to_retained_earnings",
      amount=prior_periods_net_income,
    )
    target.value += prior_periods_net_income
  else:
    logger.warning(
      "close_prior_periods_to_retained_earnings: no %s fact in "
      "scope for period %s..%s; appending anonymous fallback row. "
      "CoA is missing a mapping to the Style's earnings-home equity concept.",
      close_target_qname,
      period_start,
      period_end,
    )
    facts.append(
      ReportFact(
        element_id=_ANON_RE_ELEMENT_ID,
        element_qname=close_target_qname,
        element_name=_close_target_label(close_target_qname),
        classification="equity",
        balance_type="credit",
        value=prior_periods_net_income,
        period_start=period_start,
        period_end=period_end,
        period_type="instant",
        origin="derived",
        derivation={
          "computations": ["close_prior_periods_to_retained_earnings"],
          "amounts": {
            "close_prior_periods_to_retained_earnings": prior_periods_net_income
          },
        },
      )
    )
