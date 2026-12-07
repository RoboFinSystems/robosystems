"""Balance facts from the mapped trial balance, and the facts derived
from them: net income, subtotals, and PP&E net."""

from __future__ import annotations

from datetime import date

from sqlalchemy import text
from sqlalchemy.orm import Session

from robosystems.logger import logger
from robosystems.models.api.extensions import cents_to_dollars
from robosystems.operations.roboledger.entry_status import (
  landed_entry_bindparam,
)
from robosystems.operations.roboledger.line_dimensions import (
  LINE_SLICE_SQL,
  LineSlice,
  slice_params,
)
from robosystems.operations.roboledger.reports.calc_dag import (
  PPE_ACCUMULATED_DEPRECIATION_QNAME,
  PPE_GROSS_QNAME,
  PPE_NET_QNAME,
  load_rs_gaap_calculations,
  resolve_calc_dag,
  topo_sort_calculations,
)
from robosystems.operations.roboledger.reports.facts import (
  PeriodSpec,
  ReportFact,
  _Balance,
  _infer_classification,
  _infer_period_type,
  _natural_sign,
)
from robosystems.operations.roboledger.reports.retained_earnings import (
  _INCOME_SIGN,
  _close_prior_periods_to_retained_earnings,
  _close_target_label,
  _close_to_retained_earnings,
  _close_value,
)


def _period_balance_facts(
  session: Session,
  mapping_id: str,
  period_start: date,
  period_end: date,
  *,
  arc_type: str,
  close_target_qname: str,
  entity_id: str | None,
  line_slice: LineSlice | None = None,
) -> list[ReportFact]:
  """One column's mapped balances, with earnings closed to the Style's
  earnings home: instants through ``period_end``, durations over the period.
  A one-day column (``period_start == period_end``) is the balance sheet as of
  that day."""
  facts: list[ReportFact] = []
  balances = _read_mapped_balances(
    session,
    mapping_id,
    period_start,
    period_end,
    arc_type=arc_type,
    entity_id=entity_id,
    line_slice=line_slice,
  )
  for balance in balances.values():
    facts.append(
      ReportFact(
        element_id=balance.element_id,
        element_qname=balance.qname,
        element_name=balance.name,
        classification=balance.classification,
        balance_type=balance.balance_type,
        value=_natural_sign(balance.net_balance, balance.balance_type),
        period_start=period_start,
        period_end=period_end,
        period_type=balance.period_type or _infer_period_type(balance.classification),
        close_value=(
          _natural_sign(balance.close_net_balance, balance.balance_type)
          if balance.close_net_balance is not None
          else None
        ),
        source_values={
          source_id: _natural_sign(net, balance.balance_type)
          for source_id, net in balance.by_source.items()
        },
        origin="pivot",
      )
    )

  # Seed zero facts for mapped equity targets with no postings yet, so
  # the close finds the RE-shaped target instead of falling back to APIC.
  _append_empty_equity_facts(
    session,
    mapping_id,
    facts,
    period_start,
    period_end,
    arc_type=arc_type,
    close_target_qname=close_target_qname,
  )

  # No-op where real closing entries already zeroed rev/exp.
  _close_to_retained_earnings(
    facts, period_start, period_end, close_target_qname=close_target_qname
  )

  # Runs from inception: real closing entries already zeroed what they
  # closed, so cumulative rev - exp is only the still-unclosed portion.
  _close_prior_periods_to_retained_earnings(
    session,
    mapping_id,
    facts,
    period_start,
    period_end,
    arc_type=arc_type,
    close_target_qname=close_target_qname,
    entity_id=entity_id,
  )
  return facts


def _read_mapped_balances(
  session: Session,
  mapping_id: str,
  period_start: date,
  period_end: date,
  arc_type: str = "mapping",
  entity_id: str | None = None,
  line_slice: LineSlice | None = None,
) -> dict[str, _Balance]:
  """Mapped trial balance per reporting target (same join as /trial-balance/mapped),
  for one entity's entries when ``entity_id`` is given, and only one
  management dimension member's lines when ``line_slice`` is.

  Windowing keys off the target's ``period_type``, not its SFAC 6 trait
  (which can be NULL or contra-*): instant concepts load cumulatively
  through ``period_end``; duration concepts load only the period's activity.

  A source mapped to several targets contributes its full postings to each
  target's ``net_balance``, but its close contribution
  (``close_net_balance``) to exactly one primary target — trait-classified
  over inferred, qname tiebreak — so the RE/NI close counts each posting once.
  """
  result = session.execute(
    text(
      """
      SELECT
        source_elem.id AS source_id,
        target.id AS reporting_element_id,
        target.qname,
        target.name AS reporting_name,
        tcls.identifier AS classification,
        target.balance_type,
        target.period_type,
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
        AND (e.posting_date <= :end_date OR :end_date IS NULL)
        AND (
          target.period_type = 'instant'
          OR e.posting_date >= :start_date
          OR :start_date IS NULL
        )
        AND """
      + LINE_SLICE_SQL
      + """
      GROUP BY source_elem.id, target.id, target.qname, target.name,
               tcls.identifier, target.balance_type, target.period_type
      ORDER BY target.qname
    """
    ).bindparams(landed_entry_bindparam()),
    {
      "mapping_id": mapping_id,
      "arc_type": arc_type,
      "start_date": period_start,
      "end_date": period_end,
      "entity_id": entity_id,
      **slice_params(line_slice),
    },
  )

  # Pass 1 — group the per-(source, target) rows both ways.
  rows = list(result)
  by_source: dict[str, list] = {}
  for row in rows:
    by_source.setdefault(row.source_id, []).append(row)

  # Pass 2 — per source, pick the close-primary target.
  primary_pairs: set[tuple[str, str]] = set()
  for source_id, source_rows in by_source.items():
    ranked = sorted(source_rows, key=lambda r: (r.classification is None, r.qname))
    primary_pairs.add((source_id, ranked[0].reporting_element_id))

  # Pass 3 — full balance from every source, close balance from primaries.
  balances: dict[str, _Balance] = {}
  for row in rows:
    debits = cents_to_dollars(row.total_debits)
    credits = cents_to_dollars(row.total_credits)
    classification = row.classification or _infer_classification(
      row.qname, row.balance_type
    )
    balance = balances.get(row.reporting_element_id)
    if balance is None:
      balance = _Balance(
        element_id=row.reporting_element_id,
        qname=row.qname,
        name=row.reporting_name,
        classification=classification,
        balance_type=row.balance_type,
        period_type=row.period_type,
        total_debits=0.0,
        total_credits=0.0,
        net_balance=0.0,
        close_net_balance=0.0,
      )
      balances[row.reporting_element_id] = balance
    balance.total_debits += debits
    balance.total_credits += credits
    balance.net_balance += debits - credits
    balance.by_source[row.source_id] = (
      balance.by_source.get(row.source_id, 0.0) + debits - credits
    )
    if (row.source_id, row.reporting_element_id) in primary_pairs:
      assert balance.close_net_balance is not None
      balance.close_net_balance += debits - credits

  return balances


def _append_empty_equity_facts(
  session: Session,
  mapping_id: str,
  facts: list[ReportFact],
  period_start: date,
  period_end: date,
  arc_type: str = "mapping",
  close_target_qname: str = "rs-gaap:RetainedEarningsAccumulatedDeficit",
) -> None:
  """Append zero-balance facts for mapped equity targets without postings.

  The close needs ``close_target_qname`` (the Style's earnings home) present
  as a fact to route net income to it.
  """
  result = session.execute(
    text("""
      SELECT DISTINCT target.id, target.qname, target.name, target.balance_type,
             tcls.identifier AS classification
      FROM associations mapping
      JOIN elements target ON target.id = mapping.to_element_id
      LEFT JOIN (
        SELECT et.element_id, t.identifier
        FROM element_traits et
        JOIN traits t ON t.id = et.trait_id
        WHERE et.is_primary = TRUE
          AND t.category = 'elementsOfFinancialStatements'
      ) tcls ON tcls.element_id = target.id
      WHERE mapping.structure_id = :mapping_id
        AND mapping.association_type = :arc_type
        AND target.element_type = 'concept'
        AND target.is_abstract = false
    """),
    {"mapping_id": mapping_id, "arc_type": arc_type},
  )

  existing_ids = {
    f.element_id
    for f in facts
    if f.period_start == period_start and f.period_end == period_end
  }

  for row in result:
    if row.id in existing_ids:
      continue
    classification = row.classification or _infer_classification(
      row.qname, row.balance_type
    )
    if classification != "equity":
      continue
    facts.append(
      ReportFact(
        element_id=row.id,
        element_qname=row.qname,
        element_name=row.name,
        classification="equity",
        balance_type=row.balance_type,
        value=0.0,
        period_start=period_start,
        period_end=period_end,
        period_type="instant",
        source_values={},
        origin="pivot",
      )
    )

  # Materialize the close target even when nothing maps to it: earnings are
  # derived at render time (the QuickBooks / Xero pattern), and without it
  # net income would land on a fact no network renders.
  re_row = session.execute(
    text(
      """
      SELECT id, qname, name, balance_type
      FROM elements
      WHERE qname = :close_target
      LIMIT 1
      """
    ),
    {"close_target": close_target_qname},
  ).fetchone()
  if re_row is not None and re_row.id not in existing_ids:
    already_present = any(
      f.element_id == re_row.id
      and f.period_start == period_start
      and f.period_end == period_end
      for f in facts
    )
    if not already_present:
      facts.append(
        ReportFact(
          element_id=re_row.id,
          element_qname=re_row.qname,
          element_name=re_row.name or _close_target_label(close_target_qname),
          classification="equity",
          balance_type=re_row.balance_type or "credit",
          value=0.0,
          period_start=period_start,
          period_end=period_end,
          period_type="instant",
          source_values={},
          origin="pivot",
        )
      )


def _emit_net_income_facts(
  session: Session,
  facts: list[ReportFact],
  periods: list[PeriodSpec],
) -> None:
  """Append one ``rs-gaap:NetIncomeLoss`` fact per non-zero period.

  Sums close-eligible values (:func:`_close_value`) so multi-mapped
  accounts count once. A directly-mapped NetIncomeLoss fact wins.
  """
  ni_row = session.execute(
    text("SELECT id, balance_type FROM elements WHERE qname='rs-gaap:NetIncomeLoss'")
  ).fetchone()
  if ni_row is None:
    return
  ni_id, ni_balance_type = ni_row[0], ni_row[1] or "credit"

  for period in periods:
    already_present = any(
      f.element_id == ni_id
      and f.period_start == period.start
      and f.period_end == period.end
      for f in facts
    )
    if already_present:
      continue
    net_income = 0.0
    children: dict[str, float] = {}
    for f in facts:
      if f.period_start != period.start or f.period_end != period.end:
        continue
      sign = _INCOME_SIGN.get(f.classification or "")
      if sign is not None:
        net_income += sign * _close_value(f)
        children[f.element_qname] = float(sign)
    if net_income == 0.0:
      continue
    facts.append(
      ReportFact(
        element_id=ni_id,
        element_qname="rs-gaap:NetIncomeLoss",
        element_name="Net Income (Loss)",
        classification=None,
        balance_type=ni_balance_type,
        value=net_income,
        period_start=period.start,
        period_end=period.end,
        period_type="duration",
        origin="rollup",
        derivation={
          "rule": "net_income",
          "children": [{"qname": q, "weight": w} for q, w in children.items()],
        },
      )
    )


def _emit_subtotal_facts(
  session: Session,
  facts: list[ReportFact],
  periods: list[PeriodSpec],
) -> None:
  """Append one fact per rs-gaap calculation subtotal with any fact beneath
  it, per period — zero included, so a total whose children net to zero
  still states 0 beside them.

  Persisted so verification rules scoped to a subtotal can bind. Uses the
  same resolution as ``_build_rows`` (direct fact wins, else Σ child·weight),
  so the rendered number is identical. Must run after every leaf and
  derived fact is in place.
  """
  calculations = load_rs_gaap_calculations(session)
  if not calculations:
    return

  target_ids = list(calculations.keys())
  # The children too, so each subtotal can name the concepts it summed.
  child_ids = sorted({src for arcs in calculations.values() for src, _ in arcs})
  meta = {
    m.id: m
    for m in session.execute(
      text(
        "SELECT id, qname, name, balance_type, period_type "
        "FROM elements WHERE id = ANY(:ids)"
      ),
      {"ids": sorted({*target_ids, *child_ids})},
    ).fetchall()
  }

  order = topo_sort_calculations(calculations)

  for period in periods:
    balances: dict[str, float] = {}
    present: set[str] = set()
    for f in facts:
      if f.period_start == period.start and f.period_end == period.end:
        balances[f.element_id] = balances.get(f.element_id, 0.0) + f.value
        present.add(f.element_id)

    computed = resolve_calc_dag(balances, present, calculations, order)
    # ``order`` lists children before parents, so one pass propagates presence.
    reported = set(present)
    for elem_id in order:
      if any(src in reported for src, _ in calculations.get(elem_id, ())):
        reported.add(elem_id)

    for elem_id in target_ids:
      if elem_id in present or elem_id not in reported:
        continue
      value = computed.get(elem_id, 0.0)
      m = meta.get(elem_id)
      if m is None:
        continue
      facts.append(
        ReportFact(
          element_id=elem_id,
          element_qname=m.qname,
          element_name=m.name or m.qname,
          classification=None,  # subtotals aren't leaf revenue/expense
          balance_type=m.balance_type or "credit",
          value=value,
          period_start=period.start,
          period_end=period.end,
          period_type=m.period_type or "instant",
          origin="rollup",
          derivation={
            "rule": "calculation",
            "children": [
              {"qname": meta[src].qname, "weight": float(weight)}
              for src, weight in calculations.get(elem_id, ())
              if src in reported and src in meta
            ],
          },
        )
      )


def _mark_ppe_details_audit_only(
  facts: list[ReportFact],
  period: PeriodSpec,
  gross_id: str | None,
  ad_id: str | None,
) -> None:
  """Mark ``period``'s PP&E Gross + AD facts audit-only; PPE Net carries them."""
  detail_ids = {i for i in (gross_id, ad_id) if i is not None}
  for f in facts:
    if (
      f.element_id in detail_ids
      and f.period_start == period.start
      and f.period_end == period.end
    ):
      f.audit_only = True


def _ppe_details_outside_net(
  facts: list[ReportFact],
  period: PeriodSpec,
  net_fact: ReportFact,
  gross_id: str | None,
  ad_id: str | None,
) -> float:
  """Gross - AD from accounts not already counted in the direct Net fact.

  AD with no Gross beside it still nets: a chart mapping assets at cost to
  Net and their depreciation to AD reports cost - AD, not cost alone.
  """
  net_sources = set(net_fact.source_values or {})
  total = 0.0
  for f in facts:
    if f.period_start != period.start or f.period_end != period.end:
      continue
    if f.element_id not in (gross_id, ad_id) or f.source_values is None:
      continue
    outside = sum(v for s, v in f.source_values.items() if s not in net_sources)
    total += outside if f.element_id == gross_id else -outside
  return total


def _synthesize_ppe_net_facts(
  session: Session,
  facts: list[ReportFact],
  periods: list[PeriodSpec],
) -> None:
  """Append PPE Net = Gross - Accumulated Depreciation per period.

  For gross + contra mappings, which let CF Investing read ΔGross as
  purchases. Where a direct PPE Net fact exists, Gross - AD from accounts
  not also mapped to Net is added to it, so a chart mixing the two keeps
  every account on the balance sheet exactly once.
  """
  row = session.execute(
    text("SELECT id, balance_type FROM elements WHERE qname = :qname"),
    {"qname": PPE_NET_QNAME},
  ).fetchone()
  if row is None:
    return
  net_id, net_balance_type = row[0], row[1] or "debit"

  src_rows = session.execute(
    text("SELECT qname, id FROM elements WHERE qname = ANY(:qnames)"),
    {"qnames": [PPE_GROSS_QNAME, PPE_ACCUMULATED_DEPRECIATION_QNAME]},
  ).fetchall()
  src_ids = {row[0]: row[1] for row in src_rows}
  gross_id = src_ids.get(PPE_GROSS_QNAME)
  ad_id = src_ids.get(PPE_ACCUMULATED_DEPRECIATION_QNAME)
  if gross_id is None and ad_id is None:
    return  # Neither source mapped — nothing to synthesize.

  for period in periods:
    net_fact = next(
      (
        f
        for f in facts
        if f.element_id == net_id
        and f.period_start == period.start
        and f.period_end == period.end
      ),
      None,
    )
    if net_fact is not None:
      net_fact.value += _ppe_details_outside_net(
        facts, period, net_fact, gross_id, ad_id
      )
      # All-in-Net mapping: the BS is right, but CF capex (from ΔGross) is 0.
      if gross_id is not None and not any(
        f.element_id == gross_id
        and f.period_start == period.start
        and f.period_end == period.end
        for f in facts
      ):
        logger.warning(
          "_synthesize_ppe_net_facts: direct PropertyPlantAndEquipmentNet "
          "fact exists for period %s..%s but no PropertyPlantAndEquipmentGross "
          "fact — CF Investing's PaymentsToAcquirePropertyPlantAndEquipment "
          "will be 0. Migrate the mapping: route fixed-asset accounts to "
          "rs-gaap:PropertyPlantAndEquipmentGross and the accumulated-"
          "depreciation contra-account to "
          "rs-gaap:AccumulatedDepreciationDepletionAndAmortizationPropertyPlantAndEquipment.",
          period.start,
          period.end,
        )
      _mark_ppe_details_audit_only(facts, period, gross_id, ad_id)
      continue
    gross_value = 0.0
    ad_value = 0.0
    for f in facts:
      if f.period_start != period.start or f.period_end != period.end:
        continue
      if gross_id is not None and f.element_id == gross_id:
        gross_value += f.value
      elif ad_id is not None and f.element_id == ad_id:
        ad_value += f.value
    if gross_value == 0.0 and ad_value == 0.0:
      continue
    if gross_value == 0.0:
      logger.warning(
        "_synthesize_ppe_net_facts: AD fact present without Gross fact "
        "for period %s..%s — refusing to synthesize negative PPE Net. "
        "Verify the CoA maps a fixed-asset account to "
        "rs-gaap:PropertyPlantAndEquipmentGross.",
        period.start,
        period.end,
      )
      continue
    facts.append(
      ReportFact(
        element_id=net_id,
        element_qname=PPE_NET_QNAME,
        element_name="Property, Plant and Equipment, Net",
        classification="asset",
        balance_type=net_balance_type,
        value=gross_value - ad_value,
        period_start=period.start,
        period_end=period.end,
        period_type="instant",
        origin="derived",
        derivation={
          "computations": ["ppe_net"],
          "formula": "PropertyPlantAndEquipmentGross - AccumulatedDepreciation",
          "source_concepts": [
            "rs-gaap:PropertyPlantAndEquipmentGross",
            "rs-gaap:AccumulatedDepreciationDepletionAndAmortizationPropertyPlantAndEquipment",
          ],
        },
      )
    )
    # Still read by the CF derivation (capex = ΔGross), which ignores the flag.
    _mark_ppe_details_audit_only(facts, period, gross_id, ad_id)


def _count_unmapped(
  session: Session, mapping_id: str, arc_type: str = "mapping"
) -> int:
  """Count the CoA elements of the mapping's entity that have no association
  of the given arc-type in it."""
  from robosystems.models.extensions.roboledger import COA_SOURCES
  from robosystems.operations.roboledger.reads.accounts import (
    OWNED_ACCOUNT_SQL,
    mapping_account_scope,
  )

  result = session.execute(
    text(f"""
      SELECT COUNT(*) AS cnt
      FROM elements e
      WHERE e.source = ANY(:sources)
        AND (e.taxonomy_id IS NULL OR e.taxonomy_id IN (
          SELECT id FROM taxonomies WHERE taxonomy_type = 'chart_of_accounts'
        ))
        AND {OWNED_ACCOUNT_SQL.format(alias="e")}
        AND e.is_active = true
        AND NOT EXISTS (
          SELECT 1 FROM associations ea
          WHERE ea.from_element_id = e.id
            AND ea.association_type = :arc_type
            AND ea.structure_id = :mapping_id
        )
    """),
    {
      "sources": list(COA_SOURCES),
      "mapping_id": mapping_id,
      "arc_type": arc_type,
      **mapping_account_scope(session, mapping_id).params(),
    },
  )
  row = result.fetchone()
  return row.cnt if row else 0
