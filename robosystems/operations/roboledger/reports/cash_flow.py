"""Cash flow facts: flows read from the ledger, the indirect derivation,
non-cash and settlement lines, and the tie-out to cash."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta

from sqlalchemy import text
from sqlalchemy.orm import Session

from robosystems.logger import logger
from robosystems.models.api.extensions import cents_to_dollars
from robosystems.operations.roboledger.entry_status import (
  landed_entry_bindparam,
)
from robosystems.operations.roboledger.reports.balances import (
  _read_mapped_balances,
)
from robosystems.operations.roboledger.reports.calc_dag import (
  PPE_ACCUMULATED_DEPRECIATION_QNAME,
  load_rs_gaap_calculations,
  resolve_calc_dag,
  topo_sort_calculations,
)
from robosystems.operations.roboledger.reports.facts import (
  PeriodSpec,
  ReportFact,
  _infer_period_type,
  _mark_derived,
  _natural_sign,
)
from robosystems.operations.roboledger.reports.flow_activity import FLOW_ACTIVITIES_SQL

# Cash concepts for cash-flow attribution: a line on one of these is a cash
# line, and its debit - credit is that entry's cash flow. Curated by qname
# because trait coverage on cash concepts is incomplete.
_CASH_ANCHOR_QNAMES: frozenset[str] = frozenset(
  {
    "rs-gaap:CashCashEquivalentsAndShortTermInvestments",
    "rs-gaap:CashAndCashEquivalentsAtCarryingValue",
    "rs-gaap:Cash",
    "rs-gaap:CashAndCashEquivalents",
    # Part of the cash total the statement reconciles to (ASU 2016-18), not a
    # flow: its movement is in ΔCash, never in a section.
    "rs-gaap:RestrictedCashCurrent",
    "rs-gaap:RestrictedCashAndInvestmentsCurrent",
  }
)

# The total the statement opens and closes on (ASU 2016-18): the root of each
# cash flow network, summed by calc arc from the balance sheet's cash rows and
# never mapped to. Its column-end facts come from ``_emit_subtotal_facts``; the
# opening ones from ``_emit_opening_cash_facts``. Not an anchor: a line can't be
# on it, and ``_cash_by_date`` would count it beside the rows it sums.
_CASH_TOTAL_QNAME = (
  "rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents"
)
CASH_ROLLFORWARD_ROOTS: frozenset[str] = frozenset({_CASH_TOTAL_QNAME})

# The reconciling leaf is in both the CF calc DAG and the Indirect
# presentation, so the adjustment foots the subtotal and renders as a line.
_CF_NET_CHANGE_QNAME = "rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect"
_CF_RECONCILING_LEAF_QNAME = "rs-gaap:IncreaseDecreaseInOtherOperatingCapitalNet"
_CF_OPERATING_SUBTOTAL_QNAME = "rs-gaap:NetCashProvidedByUsedInOperatingActivities"

# A reconciling plug above this fraction of operating cash signals an
# un-itemized non-cash item or a misclassified flow. Shared with guard_rails.
_CF_PLUG_WARN_RATIO = 0.25


def cash_effect_sign(
  calculations: dict[str, list[tuple[str, float]]],
  parent_id: str | None,
  leaf_id: str,
) -> float:
  """The sign that turns a cash flow leaf's cash effect into its fact: its
  calculation weight into its subtotal. A liability's change states its cash
  effect (+1); an asset's change states the change in its balance, as the
  concept says, and the subtotal subtracts it (-1). Cash flow arcs are unit
  weights, so only the sign is read; a leaf with no arc states its cash
  effect."""
  for child, weight in calculations.get(parent_id or "", []):
    if child == leaf_id:
      return -1.0 if weight < 0 else 1.0
  return 1.0


_CF_FLOW_SECTION_QNAMES = (
  "rs-gaap:NetCashProvidedByUsedInInvestingActivities",
  "rs-gaap:NetCashProvidedByUsedInFinancingActivities",
)


def flow_fact_signs(
  session: Session,
  calculations: dict[str, list[tuple[str, float]]] | None = None,
) -> dict[str, float]:
  """The sign that turns each gross flow's cash effect into its fact, by
  element id: a payment or repayment states the flow, positive, and its
  section subtracts it (-1); proceeds state their cash effect (+1). Read from
  the investing and financing arcs, so a tenant's own row follows its weight;
  a flow with no arc states its cash effect."""
  if calculations is None:
    calculations = load_rs_gaap_calculations(session)
  sections = session.execute(
    text("SELECT id FROM elements WHERE qname = ANY(:qnames)"),
    {"qnames": list(_CF_FLOW_SECTION_QNAMES)},
  ).fetchall()
  signs: dict[str, float] = {}
  for (section_id,) in sections:
    for child, _ in calculations.get(str(section_id), []):
      signs[str(child)] = cash_effect_sign(calculations, str(section_id), child)
  return signs


def state_gross_flows(session: Session, facts: list[ReportFact]) -> None:
  """State each gross investing and financing flow as its concept names it:
  40,000 of equipment bought is 40,000, not -40,000, and its section
  subtracts it. Every step before this one reckons in cash effects (the two
  flow passes, the acquired cash, the settlement corrections, and the pivot
  of an account mapped straight to a payment concept, which nothing else
  touches), so the sign is applied here, once, and to all of them."""
  subtracted = {
    element_id for element_id, sign in flow_fact_signs(session).items() if sign < 0
  }
  if not subtracted:
    return
  for fact in facts:
    if fact.element_id not in subtracted or fact.period_type != "duration":
      continue
    fact.value = 0.0 - fact.value
    if fact.close_value is not None:
      fact.close_value = 0.0 - fact.close_value
    if fact.source_values:
      fact.source_values = {
        source: 0.0 - value for source, value in fact.source_values.items()
      }
    amounts = (fact.derivation or {}).get("amounts")
    if amounts:
      fact.derivation = {
        **(fact.derivation or {}),
        "amounts": {part: 0.0 - amount for part, amount in amounts.items()},
      }


def _primary_mapping(line: str) -> str:
  """A subquery giving the one target a line's account counts toward, for
  ``LEFT JOIN LATERAL (...) amap ON TRUE``. An account mapped to several
  targets (a tenant's disclosure member beside its statement concept) is
  read through the library concept the statements are built from, then a
  trait-classified one, qname last, so a per-line pass never counts a line
  twice or reads it as the member."""
  return f"""
    SELECT m.to_element_id
    FROM associations m
    JOIN elements mt ON mt.id = m.to_element_id
    LEFT JOIN taxonomies mtx ON mtx.id = mt.taxonomy_id
    LEFT JOIN element_traits pet
      ON pet.element_id = m.to_element_id AND pet.is_primary = TRUE
    LEFT JOIN traits pt
      ON pt.id = pet.trait_id AND pt.category = 'elementsOfFinancialStatements'
    WHERE m.from_element_id = {line}.element_id
      AND m.association_type = :arc_type
      AND m.structure_id = :mapping_id
    ORDER BY (mtx.taxonomy_type IS DISTINCT FROM 'reporting_standard'),
      (pt.id IS NULL), mt.qname
    LIMIT 1
  """


def _is_consolidation_entity(session: Session, entity_id: str | None) -> bool:
  """Whether the entity is the group's consolidation entity, whose entries
  only the consolidated statements read; a whole-graph pivot is not."""
  if entity_id is None:
    return False
  role = session.execute(
    text("SELECT entity_role FROM entities WHERE id = :id"), {"id": entity_id}
  ).scalar()
  return role == "consolidation"


def _emit_flow_facts(
  session: Session,
  facts: list[ReportFact],
  periods: list[PeriodSpec],
  mapping_id: str,
  arc_type: str,
  entity_id: str | None = None,
) -> set[str]:
  """Emit gross CF facts from per-line flows, per period.

  Pass 1 (explicit): the cash line carries ``flow_element_id``; its
  ``debit - credit`` is the flow's cash effect. Pass 2 (fallback, the path
  for QuickBooks data): each untagged non-cash line of a cash-moving entry
  whose cash line is untagged routes to its element's default flow via a
  ``derivation`` arc
  whose weight sign is the cash direction. The passes agree in sign because
  a balanced entry's cash side negates its non-cash side. A flow is any
  concept with an activity trait (``flow_activity``): investing and
  financing, and the operating receipts the indirect method cannot reach
  from net income and working capital. Replaces any existing fact for the
  leaf. Returns the ids of the flows emitted.

  The fact leaves here at its cash effect, as every step of the cash flow
  reckons; ``state_gross_flows`` then states it as its concept names it.

  The group's consolidation entity moves no cash: its eliminations carry,
  on the lines themselves, the flows the members' lines produced, so there
  every tagged line counts on its own, cash-effect signed (a credit is an
  inflow) — the debit that reverses a member's note nets the proceeds the
  member booked.
  """
  cash_qnames = list(_CASH_ANCHOR_QNAMES)

  explicit_sql = text(f"""
        SELECT
          COALESCE(fmap.to_element_id, li.flow_element_id) AS flow_id,
          rf.qname AS flow_qname,
          rf.name AS flow_name,
          rf.balance_type AS flow_balance_type,
          COALESCE(SUM(
            CASE WHEN COALESCE(racct.qname, acct.qname) = ANY(:cash_qnames)
              THEN li.debit_amount - li.credit_amount
              ELSE li.credit_amount - li.debit_amount
            END
          ), 0) AS value_cents
        FROM line_items li
        JOIN entries en ON en.id = li.entry_id
        JOIN elements acct ON acct.id = li.element_id
        LEFT JOIN LATERAL ({_primary_mapping("li")}) amap ON TRUE
        LEFT JOIN elements racct ON racct.id = amap.to_element_id
        LEFT JOIN associations fmap
          ON fmap.from_element_id = li.flow_element_id
          AND fmap.association_type = :arc_type
          AND fmap.structure_id = :mapping_id
        JOIN elements rf ON rf.id = COALESCE(fmap.to_element_id, li.flow_element_id)
        JOIN element_traits et ON et.element_id = rf.id
        JOIN traits t ON t.id = et.trait_id
          AND t.category = 'activityType'
          AND t.identifier IN {FLOW_ACTIVITIES_SQL}
        WHERE li.flow_element_id IS NOT NULL
          AND en.status IN :landed_entry_statuses
          AND en.type <> 'opening'
          AND (:entity_id IS NULL OR en.entity_id = :entity_id)
          AND en.posting_date BETWEEN :start AND :end
          AND (
            COALESCE(racct.qname, acct.qname) = ANY(:cash_qnames)
            -- the consolidation entity: every tagged line, cash or not
            OR :tags_count_without_cash = TRUE
          )
        GROUP BY flow_id, rf.qname, rf.name, rf.balance_type
      """).bindparams(landed_entry_bindparam())

  # Gated on the entry's untagged lines forming a balanced sub-entry that
  # moves cash: accruals don't leak in, a cash line Pass 1 owns is never
  # attributed twice, and an account line shared between a tagged and an
  # untagged cash line (nothing says how much of it the tag covers) stays
  # with the operating plug. A split's tagged parts post with their own cash
  # and account lines, so its untagged parts balance on their own and keep
  # their defaults.
  fallback_sql = text(f"""
        SELECT
          rf.id AS flow_id,
          rf.qname AS flow_qname,
          rf.name AS flow_name,
          rf.balance_type AS flow_balance_type,
          COALESCE(SUM(li.credit_amount - li.debit_amount), 0) AS value_cents
        FROM line_items li
        JOIN entries en ON en.id = li.entry_id
        JOIN elements acct ON acct.id = li.element_id
        LEFT JOIN LATERAL ({_primary_mapping("li")}) amap ON TRUE
        LEFT JOIN elements racct ON racct.id = amap.to_element_id
        JOIN associations darc
          ON darc.to_element_id = COALESCE(amap.to_element_id, li.element_id)
          AND darc.association_type = 'derivation'
          AND SIGN(darc.weight) = SIGN(li.credit_amount - li.debit_amount)
        JOIN elements rf ON rf.id = darc.from_element_id
        JOIN element_traits et ON et.element_id = rf.id
        JOIN traits t ON t.id = et.trait_id
          AND t.category = 'activityType'
          AND t.identifier IN {FLOW_ACTIVITIES_SQL}
        WHERE li.flow_element_id IS NULL
          AND en.status IN :landed_entry_statuses
          AND en.type <> 'opening'
          AND (:entity_id IS NULL OR en.entity_id = :entity_id)
          AND en.posting_date BETWEEN :start AND :end
          AND COALESCE(racct.qname, acct.qname) <> ALL(:cash_qnames)
          AND EXISTS (
            SELECT 1 FROM line_items cl
            JOIN elements ca ON ca.id = cl.element_id
            LEFT JOIN LATERAL ({_primary_mapping("cl")}) cmap ON TRUE
            LEFT JOIN elements cra ON cra.id = cmap.to_element_id
            WHERE cl.entry_id = en.id
              AND cl.flow_element_id IS NULL
              AND COALESCE(cra.qname, ca.qname) = ANY(:cash_qnames)
          )
          AND (
            SELECT COALESCE(SUM(ul.debit_amount - ul.credit_amount), 0)
            FROM line_items ul
            WHERE ul.entry_id = en.id AND ul.flow_element_id IS NULL
          ) = 0
        GROUP BY rf.id, rf.qname, rf.name, rf.balance_type
      """).bindparams(landed_entry_bindparam())

  emitted: set[str] = set()
  tags_count_without_cash = _is_consolidation_entity(session, entity_id)
  for period in periods:
    params = {
      "arc_type": arc_type,
      "mapping_id": mapping_id,
      "start": period.start,
      "end": period.end,
      "cash_qnames": cash_qnames,
      "entity_id": entity_id,
      "tags_count_without_cash": tags_count_without_cash,
    }
    # flow_id -> [qname, name, balance_type, summed_value]
    combined: dict[str, list] = {}
    for sql in (explicit_sql, fallback_sql):
      for row in session.execute(sql, params).fetchall():
        agg = combined.get(row.flow_id)
        if agg is None:
          agg = [row.flow_qname, row.flow_name, row.flow_balance_type or "debit", 0.0]
          combined[row.flow_id] = agg
        agg[3] += cents_to_dollars(row.value_cents)

    for flow_id, (qname, name, balance_type, value) in combined.items():
      if value == 0:
        continue
      emitted.add(flow_id)
      facts[:] = [
        f
        for f in facts
        if not (
          f.element_id == flow_id
          and f.period_start == period.start
          and f.period_end == period.end
        )
      ]
      facts.append(
        ReportFact(
          element_id=flow_id,
          element_qname=qname,
          element_name=name,
          classification=None,
          balance_type=balance_type,
          value=value,
          period_start=period.start,
          period_end=period.end,
          period_type="duration",
          origin="pivot",
          derivation={"posting_filter": {"flow_element": qname}},
        )
      )
  return emitted


def _opening_date(period: PeriodSpec) -> date:
  """The balance-sheet date a period's change is measured from."""
  return period.start - timedelta(days=1)


def _one_column_per_date(facts: list[ReportFact]) -> list[ReportFact]:
  """Keep one column's facts for each element and end date.

  Two columns can end on the same day (a 10-Q's three- and nine-month
  columns) and each carries the same balance-sheet facts; reading balances
  "as of a date" across both counts them twice.
  """
  start_by_key: dict[tuple[str, date], date | None] = {}
  for f in facts:
    key = (f.element_id, f.period_end)
    if key not in start_by_key:
      start_by_key[key] = f.period_start
      continue
    kept = start_by_key[key]
    # A fact with no start (a bare instant) sorts first.
    if kept is not None and (f.period_start is None or f.period_start < kept):
      start_by_key[key] = f.period_start
  return [
    f for f in facts if f.period_start == start_by_key[(f.element_id, f.period_end)]
  ]


def _load_opening_facts(
  session: Session,
  mapping_id: str,
  periods: list[PeriodSpec],
  arc_type: str,
  entity_id: str | None = None,
) -> list[ReportFact]:
  """Instant balances at each period's opening, where that isn't already
  another column's end. The earliest column needs one too, or its cash flow
  has nothing to move from."""
  ordered = sorted(periods, key=lambda p: p.end)
  loaded = {p.end for p in ordered}
  opening_facts: list[ReportFact] = []
  for current in ordered:
    opening = _opening_date(current)
    if opening in loaded:
      continue
    loaded.add(opening)
    balances = _read_mapped_balances(
      session, mapping_id, opening, opening, arc_type=arc_type, entity_id=entity_id
    )
    for balance in balances.values():
      opening_facts.append(
        ReportFact(
          element_id=balance.element_id,
          element_qname=balance.qname,
          element_name=balance.name,
          classification=balance.classification,
          balance_type=balance.balance_type,
          value=_natural_sign(balance.net_balance, balance.balance_type),
          period_start=opening,
          period_end=opening,
          period_type=balance.period_type or _infer_period_type(balance.classification),
          source_values={
            source_id: _natural_sign(net, balance.balance_type)
            for source_id, net in balance.by_source.items()
          },
          origin="pivot",
        )
      )
  return opening_facts


def _derive_cash_flow_facts(
  session: Session,
  facts: list[ReportFact],
  periods: list[PeriodSpec],
  opening_facts: list[ReportFact] | None = None,
) -> set[tuple[str, date, date]]:
  """Append operating CF facts from BS deltas (indirect method).

  Each ``derivation`` arc says "this CF leaf is the change in this BS
  element" with a signed weight (+1: the leaf states the change in the
  balance; its calculation arc carries the cash effect's sign). For each
  period, ``Σ weight * (BS_end - BS_opening)``, the opening being the day
  before the period starts. Zero values are skipped. Returns the
  ``(leaf, start, end)`` keys derived from deltas, zero or not; a leaf a
  direct fact owns is not among them.
  """

  # Periods arrive in presentation order (often newest-first).
  ordered = sorted(periods, key=lambda p: p.end)

  # Unscoped on purpose: derivation arcs are library-only (tenants can't
  # insert them). Tenant-authored derivations would need a scope here.
  # Flow arcs are excluded: net-delta can't present gross flows (an equity
  # investment's change is its income less its distributions);
  # _emit_flow_facts uses them as default-flow lookups instead.
  rows = session.execute(
    text(f"""
      SELECT a.from_element_id, a.to_element_id, a.weight
      FROM associations a
      WHERE a.association_type = 'derivation'
        AND NOT EXISTS (
          SELECT 1 FROM element_traits et
          JOIN traits t ON t.id = et.trait_id
          WHERE et.element_id = a.from_element_id
            AND t.category = 'activityType'
            AND t.identifier IN {FLOW_ACTIVITIES_SQL}
        )
    """)
  ).fetchall()
  derived: set[tuple[str, date, date]] = set()
  if not rows:
    return derived

  derivations: dict[str, list[tuple[str, float]]] = {}
  for cf_id, source_id, weight in rows:
    derivations.setdefault(cf_id, []).append((source_id, float(weight or 1.0)))

  cf_leaf_ids = list(derivations.keys())
  if not cf_leaf_ids:
    return derived
  meta_rows = session.execute(
    text("""
      SELECT id, qname, name, balance_type
      FROM elements
      WHERE id = ANY(:ids)
    """),
    {
      "ids": sorted(
        {*cf_leaf_ids, *(s for arcs in derivations.values() for s, _ in arcs)}
      )
    },
  ).fetchall()
  cf_meta: dict[str, tuple[str, str, str]] = {
    row[0]: (row[1], row[2], row[3] or "debit") for row in meta_rows
  }

  # Balances as of a date, from one column per date; sum on collision within
  # it, as _facts_to_balance_dict does.
  fact_index: dict[tuple[str, date], float] = {}
  for f in _one_column_per_date(facts):
    key = (f.element_id, f.period_end)
    fact_index[key] = fact_index.get(key, 0.0) + f.value
  opening_index: dict[tuple[str, date], float] = dict(fact_index)
  for f in opening_facts or ():
    key = (f.element_id, f.period_end)
    opening_index[key] = opening_index.get(key, 0.0) + f.value
  direct = {(f.element_id, f.period_start, f.period_end) for f in facts}

  for current in ordered:
    opening = _opening_date(current)
    for cf_leaf_id, sources in derivations.items():
      # A direct fact wins (e.g. DDA mapped from Depreciation Expense).
      if (cf_leaf_id, current.start, current.end) in direct:
        continue
      derived.add((cf_leaf_id, current.start, current.end))
      cf_value = 0.0
      for source_id, weight in sources:
        current_v = fact_index.get((source_id, current.end), 0.0)
        opening_v = opening_index.get((source_id, opening), 0.0)
        cf_value += weight * (current_v - opening_v)
      if cf_value == 0.0:
        continue
      meta = cf_meta.get(cf_leaf_id)
      if meta is None:
        continue
      qname, name, balance_type = meta
      facts.append(
        ReportFact(
          element_id=cf_leaf_id,
          element_qname=qname,
          element_name=name,
          classification=None,
          balance_type=balance_type,
          value=cf_value,
          period_start=current.start,
          period_end=current.end,
          period_type="duration",
          origin="derived",
          derivation={
            "computations": ["indirect_cash_flow"],
            "formula": "Σ weight × (balance at period end − balance at opening)",
            "source_concepts": sorted(
              cf_meta[s][0] for s, _ in sources if s in cf_meta
            ),
          },
        )
      )
  return derived


# Income-statement charges the cash flow presents from their own fact as an
# add-back. One booked on a disposal entry (the month's last depreciation,
# beside the write-off) is the period's charge, not part of the disposal.
_CF_PERIOD_CHARGE_QNAMES = frozenset(
  {
    "rs-gaap:DepreciationDepletionAndAmortization",
    "rs-gaap:DepreciationAndAmortization",
    "rs-gaap:Depreciation",
    "rs-gaap:DepreciationNonproduction",
    "rs-gaap:CostOfGoodsAndServicesSoldDepreciationAndAmortization",
    "rs-gaap:OtherDepreciationAndAmortization",
    "rs-gaap:AmortizationOfIntangibleAssets",
  }
)
_CF_OTHER_NONCASH_QNAME = "rs-gaap:OtherNoncashIncomeExpense"
_CF_CAPEX_UNPAID_QNAME = "rs-gaap:CapitalExpendituresIncurredButNotYetPaid"
_CF_NONCASH_ACQUISITION_QNAME = (
  "rs-gaap:NoncashOrPartNoncashAcquisitionValueOfAssetsAcquired1"
)
_CF_PAYABLES_LEAF_QNAME = "rs-gaap:IncreaseDecreaseInAccountsPayable"
_CF_RECEIVABLES_LEAF_QNAME = "rs-gaap:IncreaseDecreaseInAccountsReceivable"
# The proceeds row of a disposal gain, for cash the gain alone brings in:
# insurance on equipment already written off, or the sale of an asset no
# longer on the books. Tagging the cash line picks another row.
_CF_DISPOSAL_PROCEEDS: dict[str, str] = {
  "rs-gaap:GainLossOnSaleOfPropertyPlantEquipment": (
    "rs-gaap:ProceedsFromSaleOfPropertyPlantAndEquipment"
  ),
  "rs-gaap:GainLossOnDispositionOfAssets": (
    "rs-gaap:ProceedsFromSaleOfPropertyPlantAndEquipment"
  ),
}
_CF_INTEREST_PAID_QNAME = "rs-gaap:InterestPaidNet"
_CF_TAXES_PAID_QNAME = "rs-gaap:IncomeTaxesPaidNet"
# The expense concepts whose cash settlement is a supplemental disclosure.
# Taxes payable is curated out of tenants, so taxes paid reads the expense
# lines that an entry with cash, or a settled bill, carries.
_CF_PAID_ROWS: dict[str, str] = {
  "rs-gaap:InterestExpenseNonoperating": _CF_INTEREST_PAID_QNAME,
  "rs-gaap:InterestExpense": _CF_INTEREST_PAID_QNAME,
  "rs-gaap:InterestExpenseDebt": _CF_INTEREST_PAID_QNAME,
  "rs-gaap:IncomeTaxExpenseBenefit": _CF_TAXES_PAID_QNAME,
  "rs-gaap:CurrentIncomeTaxExpenseBenefit": _CF_TAXES_PAID_QNAME,
}


@dataclass
class _CfLine:
  kind: str  # cash | working | pnl | nonoperating
  concept_id: str
  debit: int
  credit: int
  tagged: bool
  qname: str | None = None

  @property
  def net(self) -> int:
    return self.debit - self.credit


@dataclass
class _Bill:
  """What a payable settles for one event, from its entries with no cash line
  that carry investing or financing lines. ``columns`` are the report's
  columns it was posted in; one posted before them has none."""

  posted: date
  payable: int
  capex: int
  columns: list[PeriodSpec]


def _cash_share(lines: list[_CfLine]) -> float:
  """The share of an entry's other side its cash settles: a payment of 100
  against 150 of debits (the rest added to a debt) settles two thirds."""
  cash = sum(ln.net for ln in lines if ln.kind == "cash")
  if cash < 0:
    other = sum(ln.debit for ln in lines if ln.kind != "cash")
  elif cash > 0:
    other = sum(ln.credit for ln in lines if ln.kind != "cash")
  else:
    return 0.0
  return min(1.0, abs(cash) / other) if other else 0.0


def _sign(value: float) -> int:
  return (value > 0) - (value < 0)


def _matched(amount: float, against: float) -> float:
  """The part of ``amount`` that ``against`` balances: opposite signs, the
  smaller magnitude."""
  if not amount or not against or _sign(amount) == _sign(against):
    return 0.0
  return _sign(amount) * min(abs(amount), abs(against))


def _cash_flow_reused_concepts(session: Session, entity_id: str | None) -> set[str]:
  """Income-statement concepts the entity's cash flow presents from their own
  fact (depreciation, a gain on disposal): their full amount is already out
  of operating."""
  from robosystems.operations.roboledger.entity_scope import resolve_entity_id
  from robosystems.operations.roboledger.reports.network_picker import (
    NoNetworkForStatementTypeError,
    get_render_network,
    load_entity_reporting_style,
    network_structure_ids,
  )

  try:
    style = load_entity_reporting_style(
      session, entity_id or resolve_entity_id(session)
    )
    network = get_render_network(session, style, "cash_flow_statement")
  except LookupError, NoNetworkForStatementTypeError:
    return set()
  rows = session.execute(
    text("""
      SELECT DISTINCT e.id
      FROM associations a
      JOIN elements e ON e.id = a.to_element_id
      WHERE a.structure_id = ANY(:sids)
        AND a.association_type = 'presentation'
        AND e.period_type = 'duration'
    """),
    {"sids": network_structure_ids(session, network.structure_id)},
  ).scalars()
  return {str(r) for r in rows}


def _emit_noncash_and_settlement_facts(
  session: Session,
  facts: list[ReportFact],
  periods: list[PeriodSpec],
  mapping_id: str,
  arc_type: str,
  entity_id: str | None,
  derived: set[tuple[str, date, date]],
) -> tuple[set[str], list[str]]:
  """The cash flow's non-cash and settlement corrections, per period.

  An entry with no cash line moves no cash, yet its income-statement lines
  reach net income and its working-capital lines reach their deltas. Where
  such an entry's other side is a non-operating account (an investment, a
  debt, equity, fixed assets):

  - the income-statement part is backed out on ``OtherNoncashIncomeExpense``,
    unless the concept is one the cash flow presents from its own fact;
  - the working-capital part is backed out of that account's delta;
  - an investing asset it acquires is disclosed: through payables, as capital
    expenditures incurred but not yet paid at the period's end; otherwise (on
    the card, in exchange for another asset) as a non-cash acquisition.

  A payment whose event discharges a bill (or a receipt an invoice) is
  looked through to that bill's entry: the share of the payment that settles
  investing or financing lines takes those lines' default flows, and comes
  out of the payable's delta. In a cash sale, a gain on a concept the cash
  flow presents joins the proceeds. A tagged entry's flow is the explicit
  pass's; its tagged working-capital lines come out of their deltas here.

  Cash paid for interest and income taxes is the expense lines an entry
  with a cash line carries, at the share its cash settles, and a settled
  bill's share of them; interest added to a debt with no cash moving is not
  paid. An expense accrued by journal entry and paid by a cash entry that
  links to nothing is not traced to the payment, so it is not disclosed.

  Returns the ids of the flows emitted, and a warning per period in which
  payments to payables carry no link while a bill with investing or
  financing lines is open: what those payments settled stays in operating.
  """
  if not periods:
    return set(), []

  derivation_rows = session.execute(
    text(f"""
      SELECT a.from_element_id, a.to_element_id, a.weight, fe.qname AS from_qname,
        (
          SELECT t.identifier FROM element_traits et
          JOIN traits t ON t.id = et.trait_id
          WHERE et.element_id = a.from_element_id
            AND t.category = 'activityType'
            AND t.identifier IN {FLOW_ACTIVITIES_SQL}
          LIMIT 1
        ) AS activity
      FROM associations a
      JOIN elements fe ON fe.id = a.from_element_id
      WHERE a.association_type = 'derivation'
    """)
  ).fetchall()
  working_leaf: dict[str, str] = {}
  payable_concepts: set[str] = set()
  receivable_concepts: set[str] = set()
  default_flows: dict[str, list[tuple[str, float, str]]] = {}
  for row in derivation_rows:
    concept = str(row.to_element_id)
    if row.activity:
      default_flows.setdefault(concept, []).append(
        (str(row.from_element_id), float(row.weight or 1.0), row.activity)
      )
    else:
      working_leaf.setdefault(concept, str(row.from_element_id))
      if row.from_qname == _CF_PAYABLES_LEAF_QNAME:
        payable_concepts.add(concept)
      elif row.from_qname == _CF_RECEIVABLES_LEAF_QNAME:
        receivable_concepts.add(concept)

  reused = _cash_flow_reused_concepts(session, entity_id)
  cash_qnames = _CASH_ANCHOR_QNAMES
  holds_no_cash = _is_consolidation_entity(session, entity_id)

  line_sql = text(f"""
    SELECT en.id AS entry_id, en.posting_date, en.triggered_by_event_id,
      ev.discharges_event_id, en.adjustment_kind, adj.left_on AS adjusts_left_on,
      li.debit_amount, li.credit_amount, li.flow_element_id,
      COALESCE(amap.to_element_id, li.element_id) AS concept_id,
      c.qname AS concept_qname, c.period_type AS concept_period_type
    FROM line_items li
    JOIN entries en ON en.id = li.entry_id
    LEFT JOIN LATERAL ({_primary_mapping("li")}) amap ON TRUE
    LEFT JOIN elements c ON c.id = COALESCE(amap.to_element_id, li.element_id)
    LEFT JOIN events ev ON ev.id = en.triggered_by_event_id
    LEFT JOIN entities adj ON adj.id = en.adjusts_entity_id
    WHERE en.status IN :landed_entry_statuses
      AND en.type <> 'opening'
      AND (:entity_id IS NULL OR en.entity_id = :entity_id)
      AND {{scope}}
  """)
  base = {"arc_type": arc_type, "mapping_id": mapping_id, "entity_id": entity_id}

  def _lines(scope: str, **params) -> list:
    return list(
      session.execute(
        text(line_sql.text.format(scope=scope)).bindparams(landed_entry_bindparam()),
        {**base, **params},
      ).fetchall()
    )

  def _classify(row) -> _CfLine | None:
    concept_id = str(row.concept_id)
    if row.concept_qname in cash_qnames:
      kind = "cash"
    elif concept_id in working_leaf:
      kind = "working"
    elif row.concept_period_type == "duration":
      kind = "pnl"
    elif row.concept_period_type == "instant":
      kind = "nonoperating"
    else:
      return None
    return _CfLine(
      kind,
      concept_id,
      int(row.debit_amount or 0),
      int(row.credit_amount or 0),
      row.flow_element_id is not None,
      row.concept_qname,
    )

  def _entries(rows) -> dict[str, list[_CfLine] | None]:
    """Lines per entry; None for an entry with a line nothing classifies."""
    out: dict[str, list[_CfLine] | None] = {}
    for row in rows:
      key = str(row.entry_id)
      line = _classify(row)
      if line is None:
        out[key] = None
      elif (lines := out.setdefault(key, [])) is not None:
        lines.append(line)
    return out

  window_start = min(p.start for p in periods)
  rows = _lines(
    "en.posting_date BETWEEN :start AND :end",
    start=window_start,
    end=max(p.end for p in periods),
  )
  dated: dict[str, date] = {}
  event_of: dict[str, str] = {}
  discharges: dict[str, str] = {}
  fallen_away: set[str] = set()
  for row in rows:
    key = str(row.entry_id)
    dated[key] = row.posting_date
    if (
      row.adjustment_kind == "elimination_intercompany"
      and row.adjusts_left_on is not None
      and row.posting_date > row.adjusts_left_on
    ):
      fallen_away.add(key)
    if row.triggered_by_event_id:
      event_of[key] = str(row.triggered_by_event_id)
    if row.discharges_event_id:
      discharges[key] = str(row.discharges_event_id)
  entries = _entries(rows)

  # What a payment settles: its allocation rows where it has them, else the
  # one obligation it links, whole.
  allocated: dict[str, list[tuple[str, int]]] = {}

  def _load_allocations(payment_events: set[str]) -> None:
    wanted = sorted(payment_events - allocated.keys())
    if not wanted:
      return
    for event_id in wanted:
      allocated[event_id] = []
    for row in session.execute(
      text(
        "SELECT payment_event_id, obligation_event_id, amount "
        "FROM event_discharges WHERE payment_event_id = ANY(:events) "
        "ORDER BY payment_event_id, obligation_event_id"
      ),
      {"events": wanted},
    ):
      allocated[str(row.payment_event_id)].append(
        (str(row.obligation_event_id), int(row.amount))
      )

  def _shares(
    event_id: str | None, link: str | None, event_paid: float
  ) -> list[tuple[str, float]]:
    """``(obligation, share of the payment)``. Allocations short of the
    payment leave the rest settling nothing; ones past it are scaled to it."""
    rows = allocated.get(event_id or "")
    if not rows:
      return [(link, 1.0)] if link else []
    base = max(sum(amount for _, amount in rows), abs(event_paid))
    return [(obligation, amount / base) for obligation, amount in rows]

  _load_allocations(set(event_of.values()))
  paid_by_event: dict[str, int] = {}
  for key, lines in entries.items():
    if lines and key in event_of:
      paid_by_event[event_of[key]] = paid_by_event.get(event_of[key], 0) + sum(
        ln.net for ln in lines if ln.kind == "working"
      )

  def _settles(entry_key: str) -> list[tuple[str, float]]:
    event_id = event_of.get(entry_key)
    return _shares(
      event_id, discharges.get(entry_key), paid_by_event.get(event_id or "", 0)
    )

  settled: dict[str, list[_CfLine]] = {}
  obligations = {obligation for key in event_of for obligation, _ in _settles(key)}
  if obligations:
    bill_rows = _lines(
      "en.triggered_by_event_id = ANY(:events)",
      events=sorted(obligations),
    )
    bill_event = {str(r.entry_id): str(r.triggered_by_event_id) for r in bill_rows}
    for entry_key, lines in _entries(bill_rows).items():
      if lines is not None:
        settled.setdefault(bill_event[entry_key], []).extend(lines)

  def _default_flow(
    concept_id: str, cash_effect: float, activity: str | None = None
  ) -> str | None:
    for flow_id, weight, flow_activity in default_flows.get(concept_id, ()):
      if _sign(weight) == _sign(cash_effect) and activity in (None, flow_activity):
        return flow_id
    return None

  element_ids = {
    row[0]: row[1]
    for row in session.execute(
      text("SELECT qname, id FROM elements WHERE qname = ANY(:q)"),
      {
        "q": [
          _CF_OTHER_NONCASH_QNAME,
          _CF_CAPEX_UNPAID_QNAME,
          _CF_NONCASH_ACQUISITION_QNAME,
          _CF_INTEREST_PAID_QNAME,
          _CF_TAXES_PAID_QNAME,
          *_CF_DISPOSAL_PROCEEDS.values(),
        ]
      },
    ).fetchall()
  }
  other_noncash_id = element_ids.get(_CF_OTHER_NONCASH_QNAME)
  acquisition_id = element_ids.get(_CF_NONCASH_ACQUISITION_QNAME)

  emitted_flows: set[str] = set()
  adjustments: dict[tuple[str, date, date], float] = {}
  bills: dict[str, _Bill] = {}
  unlinked: dict[tuple[date, date], list[int]] = {}

  def _disposes(line: _CfLine) -> bool:
    """A gain or loss the cash flow presents on its own row, or the
    depreciation a sale writes off. The period's charge booked on the same
    entry is neither: its expense is the add-back, and its credit to
    accumulated depreciation is no write-off."""
    return (
      line.kind == "pnl"
      and line.concept_id in reused
      and line.qname not in _CF_PERIOD_CHARGE_QNAMES
    ) or (
      line.kind == "working"
      and line.qname == PPE_ACCUMULATED_DEPRECIATION_QNAME
      and line.net > 0
    )

  def _on_account(lines: list[_CfLine]) -> tuple[float, list[_CfLine], float]:
    """The part of an investing or financing price an entry with cash left
    on a receivable or payable: ``(owed, those lines, their sum)``. Only an
    account on the cash's own side counts, so a payment that also clears an
    accrual or an old bill owes nothing."""
    cash = sum(ln.net for ln in lines if ln.kind == "cash")
    if not cash:
      return 0.0, [], 0.0
    disposal = [ln for ln in lines if _disposes(ln)]
    side = sum(ln.net for ln in lines if ln.kind in ("nonoperating", "cash"))
    side += sum(ln.net for ln in disposal)
    owing = [
      ln
      for ln in lines
      if ln.kind == "working"
      and ln not in disposal
      and ln.concept_id in payable_concepts | receivable_concepts
      and _sign(ln.net) == _sign(cash)
    ]
    working = sum(ln.net for ln in owing)
    return _matched(working, side), owing, working

  def _add(element_id: str, period: PeriodSpec, cents: float) -> None:
    key = (element_id, period.start, period.end)
    adjustments[key] = adjustments.get(key, 0.0) + cents

  def _add_paid(
    lines: list[_CfLine], columns: list[PeriodSpec], share: float = 1.0
  ) -> None:
    """Interest and income tax expense settled in cash, at ``share``."""
    for line in lines:
      row = _CF_PAID_ROWS.get(line.qname or "") if line.kind == "pnl" else None
      paid_id = element_ids.get(row) if row else None
      if paid_id is not None and line.net:
        for column in columns:
          _add(str(paid_id), column, line.net * share)

  def _hold_bill(
    event_id: str,
    lines: list[_CfLine],
    posted: date,
    columns: list[PeriodSpec],
    capex_share: float = 1.0,
  ) -> bool:
    """Record ``lines`` as (part of) a bill when a payable settles investing
    or financing lines; an event's entries accumulate."""
    payable = -sum(
      ln.net
      for ln in lines
      if ln.kind == "working" and ln.concept_id in payable_concepts and ln.net < 0
    )
    settles_flows = any(
      ln.kind == "nonoperating" and _default_flow(ln.concept_id, -ln.net)
      for ln in lines
    )
    if not payable or not settles_flows:
      return False
    capex = round(
      capex_share
      * sum(
        ln.net
        for ln in lines
        if ln.kind == "nonoperating"
        and ln.net > 0
        and _default_flow(ln.concept_id, -ln.net, "investingActivity")
      )
    )
    held = bills.get(event_id)
    if held is None:
      bills[event_id] = _Bill(posted, payable, capex, list(columns))
    else:
      held.posted = min(held.posted, posted)
      held.payable += payable
      held.capex += capex
      held.columns += [c for c in columns if c not in held.columns]
    return True

  for entry_key, lines in entries.items():
    if not lines:
      continue
    posted = dated[entry_key]
    columns = [p for p in periods if p.start <= posted <= p.end]
    if not columns:
      continue
    kinds = {line.kind for line in lines}
    untagged = not any(line.tagged for line in lines)

    if entry_key in fallen_away:
      # The elimination of what a member owed, or was owed, falls away once
      # it has left. No cash moved; the balance left standing is the other
      # entity's own, and collecting it is that entity's flow.
      for line in lines:
        if line.kind == "working":
          for column in columns:
            _add(working_leaf[line.concept_id], column, line.net)
      continue

    if "cash" not in kinds:
      # On the consolidation entity a tagged line is its own flow already;
      # offsetting it here as well would count it twice.
      nonoperating = sum(
        ln.net
        for ln in lines
        if ln.kind == "nonoperating" and not (holds_no_cash and ln.tagged)
      )
      if not nonoperating:
        continue
      # A disposal's gain and the depreciation it writes off belong to the
      # asset side, so a receivable for the proceeds is matched against all
      # of it and none of it reads as working capital.
      disposal = [ln for ln in lines if _disposes(ln)]
      side = nonoperating + sum(ln.net for ln in disposal)
      rest = [ln for ln in lines if ln not in disposal]
      pnl = sum(ln.net for ln in rest if ln.kind == "pnl")
      working = sum(ln.net for ln in rest if ln.kind == "working")
      pnl_matched = _matched(pnl, side)
      working_matched = _matched(working, side + pnl_matched)
      for line in rest:
        if line.kind == "pnl" and pnl_matched and line.concept_id not in reused:
          if other_noncash_id is not None:
            share = -line.net * pnl_matched / pnl
            for column in columns:
              _add(str(other_noncash_id), column, share)
        elif line.kind == "working" and working_matched:
          share = -line.net * working_matched / working
          for column in columns:
            _add(working_leaf[line.concept_id], column, -share)
      for line in disposal:
        if line.kind == "working":
          for column in columns:
            _add(working_leaf[line.concept_id], column, line.net)

      if entry_key in event_of and _hold_bill(
        event_of[entry_key], lines, posted, columns
      ):
        continue
      capex = sum(
        ln.net
        for ln in lines
        if ln.kind == "nonoperating"
        and ln.net > 0
        and _default_flow(ln.concept_id, -ln.net, "investingActivity")
      )
      # A consolidating entry moves balances between statements and buys nothing.
      if capex and acquisition_id is not None and not holds_no_cash:
        consideration = any(
          ln.net < 0 and ln.kind in ("working", "nonoperating") for ln in lines
        )
        if consideration:
          for column in columns:
            _add(str(acquisition_id), column, capex)
      continue

    # The supplemental rows read every cash entry, tagged or not: a tag picks
    # a flow, not whether interest was paid.
    _add_paid(lines, columns, _cash_share(lines))

    if not untagged:
      # The explicit pass already took the tagged cash into its flow, so a
      # payable or receivable it settles comes out of that account's delta;
      # otherwise the bill's back-out above leaves the payment counted twice.
      for line in lines:
        if line.tagged and line.kind == "working":
          for column in columns:
            _add(working_leaf[line.concept_id], column, line.net)
      continue

    targets = [
      (settled[obligation], share)
      for obligation, share in _settles(entry_key)
      if settled.get(obligation)
    ]
    if targets and "nonoperating" not in kinds:
      paid_lines = [ln for ln in lines if ln.kind == "working"]
      paid = sum(ln.net for ln in paid_lines)
      for bill, share in targets:
        portion = paid * share
        # Only the balance this payment settles: a disposal's written-off
        # depreciation is a working line of the bill, not part of what is owed.
        settles = {ln.concept_id for ln in paid_lines}
        owed = [ln for ln in bill if ln.kind == "working"]
        # Paid through clearing, the payment's line is on none of the bill's.
        if any(ln.concept_id in settles for ln in owed):
          owed = [ln for ln in owed if ln.concept_id in settles]
        payable = abs(sum(ln.net for ln in owed))
        if payable and portion:
          fraction = min(abs(portion), payable) / payable
          # A bill that took cash when it posted routed that part on its own
          # entry; the payments settle only what it left owing.
          if _on_account(bill)[0]:
            paid_on_posting = abs(sum(ln.net for ln in bill if ln.kind == "cash"))
            fraction *= payable / (payable + paid_on_posting)
          _add_paid(bill, columns, fraction)
          routed = 0.0
          bill_flows: set[str] = set()
          for line in bill:
            if line.kind != "nonoperating":
              continue
            flow_id = _default_flow(line.concept_id, -line.net)
            if flow_id is None:
              continue
            bill_flows.add(flow_id)
            routed += line.net * fraction
            emitted_flows.add(flow_id)
            for column in columns:
              _add(flow_id, column, -line.net * fraction)
          if routed and len(bill_flows) == 1:
            # The cash a disposal brought in, or a retirement paid, is the
            # asset or debt net of the gain and the depreciation written off.
            flow_id = bill_flows.pop()
            extra = sum(ln.net for ln in bill if _disposes(ln)) * fraction
            routed += extra
            for column in columns:
              _add(flow_id, column, -extra)
          if routed:
            for line in paid_lines:
              for column in columns:
                _add(working_leaf[line.concept_id], column, routed * line.net / paid)
      continue

    if not _settles(entry_key) and kinds <= {"cash", "working", "pnl"}:
      to_payables = sum(
        ln.net
        for ln in lines
        if ln.kind == "working" and ln.concept_id in payable_concepts and ln.net > 0
      )
      if to_payables:
        for column in columns:
          unlinked.setdefault((column.start, column.end), []).append(to_payables)

    # The depreciation a sale writes off moved no cash: the proceeds are the
    # asset's cost net of it and of the gain, and it is no depreciation of
    # the period.
    disposal = [ln for ln in lines if _disposes(ln)]
    flows = {
      _default_flow(ln.concept_id, -ln.net) for ln in lines if ln.kind == "nonoperating"
    }
    flows.discard(None)
    if not flows and kinds <= {"cash", "pnl"}:
      # No asset left with the cash, so the gain backed out of operating is
      # the proceeds of a disposal booked elsewhere, investing.
      for ln in disposal:
        proceeds_id = element_ids.get(_CF_DISPOSAL_PROCEEDS.get(ln.qname or "", ""))
        if proceeds_id is not None:
          emitted_flows.add(str(proceeds_id))
          for column in columns:
            _add(str(proceeds_id), column, -ln.net)
      continue
    if len(flows) != 1:
      continue
    flow_id = flows.pop()
    assert flow_id is not None
    # A receivable or payable for the rest of the price is no cash yet and no
    # working capital: it comes off the flow, which its settlement routes.
    owed, on_account, working = _on_account(lines)
    if not disposal and not owed:
      continue
    emitted_flows.add(flow_id)
    for column in columns:
      _add(flow_id, column, -sum(ln.net for ln in disposal) - owed)
      for ln in disposal:
        if ln.kind == "working":
          _add(working_leaf[ln.concept_id], column, ln.net)
      if owed:
        for ln in on_account:
          _add(working_leaf[ln.concept_id], column, ln.net * owed / working)
    priced = sum(ln.net for ln in lines if ln.kind == "nonoperating")
    priced += sum(ln.net for ln in disposal)
    if owed and priced and entry_key in event_of:
      # Its unpaid part is a bill like any other: capex left owing at period
      # end is disclosed, at the share of the price the payable carries.
      _hold_bill(
        event_of[entry_key],
        lines,
        posted,
        columns,
        capex_share=min(1.0, abs(owed) / abs(priced)),
      )

  # An unlinked payment may settle a bill posted before the window, so the
  # warning weighs those still open too. They are no acquisition of any
  # column: the disclosure is the period's own capex.
  if unlinked:
    earlier = _lines(
      "en.posting_date < :start AND en.triggered_by_event_id IS NOT NULL",
      start=window_start,
    )
    earlier_event = {str(r.entry_id): str(r.triggered_by_event_id) for r in earlier}
    earlier_posted = {str(r.entry_id): r.posting_date for r in earlier}
    for entry_key, lines in _entries(earlier).items():
      if lines and not any(ln.kind == "cash" for ln in lines):
        _hold_bill(earlier_event[entry_key], lines, earlier_posted[entry_key], [])

  # What each bill's linked payments settled, and when: only their payable
  # lines count (a payment through a clearing account carries another
  # working line), and one with no cash line settled the bill in kind.
  payments: dict[str, list[tuple[date, float, bool]]] = {}
  if bills:
    settling: dict[str, tuple[str, str | None, date, int, bool]] = {}
    for row in _lines(
      "(ev.discharges_event_id = ANY(:events) OR ev.id IN ("
      "SELECT payment_event_id FROM event_discharges "
      "WHERE obligation_event_id = ANY(:events)))",
      events=sorted(bills),
    ):
      line = _classify(row)
      if line is None:
        continue
      payment, link, posted, paid, cash = settling.get(
        str(row.entry_id),
        (
          str(row.triggered_by_event_id),
          str(row.discharges_event_id) if row.discharges_event_id else None,
          row.posting_date,
          0,
          False,
        ),
      )
      if line.kind == "working" and line.concept_id in payable_concepts:
        paid += line.net
      settling[str(row.entry_id)] = (
        payment,
        link,
        posted,
        paid,
        cash or line.kind == "cash",
      )
    _load_allocations({payment for payment, *_ in settling.values()})
    payment_paid: dict[str, int] = {}
    for payment, _, _, paid, _ in settling.values():
      payment_paid[payment] = payment_paid.get(payment, 0) + paid
    for payment, link, posted, paid, cash in settling.values():
      for obligation, share in _shares(payment, link, payment_paid[payment]):
        if obligation in bills:
          payments.setdefault(obligation, []).append((posted, paid * share, cash))

  def _unpaid(event_id: str, bill: _Bill, on: date) -> float:
    paid = sum(net for posted, net, _ in payments.get(event_id, ()) if posted <= on)
    return max(0.0, 1.0 - paid / bill.payable)

  capex_unpaid_id = element_ids.get(_CF_CAPEX_UNPAID_QNAME)
  for event_id, bill in bills.items():
    if not bill.capex:
      continue
    if capex_unpaid_id is not None:
      for column in bill.columns:
        _add(
          str(capex_unpaid_id),
          column,
          bill.capex * _unpaid(event_id, bill, column.end),
        )
    if acquisition_id is not None:
      for posted, paid, cash in payments.get(event_id, ()):
        if cash:
          continue
        for column in periods:
          if column.start <= posted <= column.end:
            _add(str(acquisition_id), column, bill.capex * paid / bill.payable)

  warnings: list[str] = []
  for column in periods:
    amounts = unlinked.get((column.start, column.end))
    if not amounts:
      continue
    open_bills = sum(
      bill.payable * _unpaid(event_id, bill, column.end)
      for event_id, bill in bills.items()
      if bill.posted <= column.end
    )
    if open_bills >= 1:
      warnings.append(
        f"[{column.label}] {len(amounts)} payment(s) to payables "
        f"({cents_to_dollars(sum(amounts)):,.2f}) carry no link to the bill "
        f"they settle, while bills with investing or financing lines "
        f"({cents_to_dollars(round(open_bills)):,.2f}) are unpaid; whatever "
        "capex or loan principal those payments settled is in operating cash. "
        "Link each payment to its bill."
      )

  if not adjustments:
    return emitted_flows, warnings

  meta = {
    str(r.id): r
    for r in session.execute(
      text("SELECT id, qname, name, balance_type FROM elements WHERE id = ANY(:ids)"),
      {"ids": sorted({element_id for element_id, _, _ in adjustments})},
    ).fetchall()
  }
  working_leaves = set(working_leaf.values())
  # A correction is reckoned as a cash effect; a leaf whose fact states the
  # change in an asset's balance takes it negated.
  signs: dict[str, float] = {}
  if working_leaves & {element_id for element_id, _, _ in adjustments}:
    calculations = load_rs_gaap_calculations(session)
    operating_id = session.execute(
      text("SELECT id FROM elements WHERE qname = :q"),
      {"q": _CF_OPERATING_SUBTOTAL_QNAME},
    ).scalar()
    signs = {
      leaf: cash_effect_sign(calculations, operating_id, leaf)
      for leaf in working_leaves
    }
  for (element_id, start, end), cents in adjustments.items():
    row = meta.get(element_id)
    if row is None or not round(cents):
      continue
    if element_id in working_leaves and (element_id, start, end) not in derived:
      continue
    value = cents_to_dollars(round(cents * signs.get(element_id, 1.0)))
    for f in facts:
      if f.element_id == element_id and f.period_start == start and f.period_end == end:
        # Marked before the addition: the mark keeps the value as it was.
        _mark_derived(f, "noncash_and_settlement", amount=value)
        f.value += value
        break
    else:
      facts.append(
        ReportFact(
          element_id=element_id,
          element_qname=row.qname,
          element_name=row.name,
          classification=None,
          balance_type=row.balance_type or "debit",
          value=value,
          period_start=start,
          period_end=end,
          period_type="duration",
          origin="derived",
          derivation={"computations": ["noncash_and_settlement"]},
        )
      )
  return emitted_flows, warnings


def _reconcile_operating_to_cash(
  session: Session,
  facts: list[ReportFact],
  periods: list[PeriodSpec],
  opening_facts: list[ReportFact] | None = None,
  *,
  holds_no_cash: bool = False,
) -> None:
  """Foot the indirect CF to the actual cash-balance movement.

  The consolidation entity (``holds_no_cash``) has no cash: its eliminations
  offset flows its members' own cash moved, so its statement nets to nothing,
  and an untagged elimination is booked here rather than moving the group's
  net change in cash.

  The indirect operating section reverses only depreciation among non-cash
  items, so gains/losses in net income leave the CF off from ΔCash. True
  operating cash is ``ΔCash - Investing - Financing``; the gap is booked as
  one adjustment on ``IncreaseDecreaseInOtherOperatingCapitalNet``.

  Tradeoff: this foots the CF by construction, silencing
  ``_check_cash_flow_tie_out``; a large plug relative to operating cash is
  logged as a warning instead. Skips periods with no cash-anchor balance.
  """

  id_rows = session.execute(
    text("SELECT id, qname, name, balance_type FROM elements WHERE qname = ANY(:q)"),
    {
      "q": [
        _CF_NET_CHANGE_QNAME,
        _CF_RECONCILING_LEAF_QNAME,
        _CF_OPERATING_SUBTOTAL_QNAME,
      ]
    },
  ).fetchall()
  by_qname = {r.qname: r for r in id_rows}
  net_change = by_qname.get(_CF_NET_CHANGE_QNAME)
  recon = by_qname.get(_CF_RECONCILING_LEAF_QNAME)
  operating = by_qname.get(_CF_OPERATING_SUBTOTAL_QNAME)
  operating_id = operating.id if operating is not None else None
  if net_change is None or recon is None:
    return
  net_change_id = net_change.id
  recon_leaf_id = recon.id

  calculations = load_rs_gaap_calculations(session)
  if not calculations:
    return
  order = topo_sort_calculations(calculations)

  cash_by_date = _cash_by_date(facts, opening_facts)

  ordered = sorted(periods, key=lambda p: p.end)
  for current in ordered:
    cash_end = cash_by_date.get(current.end)
    if cash_end is not None:
      cash_delta = cash_end - cash_by_date.get(_opening_date(current), 0.0)
    elif holds_no_cash:
      cash_delta = 0.0
    else:
      continue

    balances: dict[str, float] = {}
    present: set[str] = set()
    for f in facts:
      if f.period_start == current.start and f.period_end == current.end:
        balances[f.element_id] = balances.get(f.element_id, 0.0) + f.value
        present.add(f.element_id)
    computed = resolve_calc_dag(balances, present, calculations, order)
    derived_net_change = computed.get(net_change_id, 0.0)

    residual = cash_delta - derived_net_change
    if abs(residual) <= 0.005:
      continue
    # Basis is post-plug operating cash, floored by ΔCash so a near-zero
    # operating section can't divide by zero.
    derived_operating = computed.get(operating_id, 0.0) if operating_id else 0.0
    true_operating = derived_operating + residual
    denom = max(abs(true_operating), abs(cash_delta))
    large = denom > 0.005 and abs(residual) > _CF_PLUG_WARN_RATIO * denom
    suffix = (
      " — LARGE relative to operating cash (%.0f%%); review for an un-itemized "
      "non-cash item (gain/loss on disposal, …) or a flow misclassification."
      % (100 * abs(residual) / denom)
      if large
      else "; itemizing its components is a future enrichment."
    )
    (logger.warning if large else logger.info)(
      "CF reconciled to cash for period ending %s: non-cash operating "
      "adjustment %.2f (derived net change %.2f, actual cash movement %.2f). "
      "Booked to %s%s",
      current.end,
      residual,
      derived_net_change,
      cash_delta,
      _CF_RECONCILING_LEAF_QNAME,
      suffix,
    )
    facts.append(
      ReportFact(
        element_id=recon_leaf_id,
        element_qname=_CF_RECONCILING_LEAF_QNAME,
        element_name=recon.name or _CF_RECONCILING_LEAF_QNAME,
        classification=None,
        balance_type=recon.balance_type or "debit",
        value=residual * cash_effect_sign(calculations, operating_id, recon_leaf_id),
        period_start=current.start,
        period_end=current.end,
        period_type="duration",
        origin="derived",
        derivation={"computations": ["cash_reconciliation"]},
      )
    )


def _cash_by_date(
  facts: list[ReportFact], opening_facts: list[ReportFact] | None
) -> dict[date, float]:
  cash_by_date: dict[date, float] = {}
  for f in [*_one_column_per_date(facts), *(opening_facts or ())]:
    if f.period_type == "instant" and f.element_qname in _CASH_ANCHOR_QNAMES:
      cash_by_date[f.period_end] = cash_by_date.get(f.period_end, 0.0) + f.value
  return cash_by_date


def _check_cash_flow_tie_out(
  facts: list[ReportFact],
  periods: list[PeriodSpec],
  opening_facts: list[ReportFact] | None = None,
) -> None:
  """Warn when the CF net change in cash differs from the BS cash movement.

  A mismatch means investing/financing attribution is incomplete.
  """
  cash_by_date = _cash_by_date(facts, opening_facts)
  # Per column: two columns ending the same day carry different net changes.
  net_change_by_column: dict[tuple[date, date], float] = {}
  for f in facts:
    if f.element_qname == _CF_NET_CHANGE_QNAME:
      key = (f.period_start, f.period_end)
      net_change_by_column[key] = net_change_by_column.get(key, 0.0) + f.value

  ordered = sorted(periods, key=lambda p: p.end)
  for current in ordered:
    net_change = net_change_by_column.get((current.start, current.end))
    if net_change is None:
      continue
    cash_end = cash_by_date.get(current.end)
    if cash_end is None and abs(net_change) <= 0.01:
      # No cash moved and none is held (a consolidation entity's books):
      # there is nothing to tie.
      continue
    if cash_end is None:
      # "Couldn't check" must not look like "checked and tied".
      logger.warning(
        "CF tie-out could not run for period ending %s: net change in cash "
        "(%.2f) is present but no instant cash-balance fact was found (cash "
        "concept missing from _CASH_ANCHOR_QNAMES, or balance sheet not "
        "generated).",
        current.end,
        net_change,
      )
      continue
    # No opening balance means $0 at inception — flag, don't skip.
    cash_start = cash_by_date.get(_opening_date(current), 0.0)
    delta_cash = cash_end - cash_start
    residual = net_change - delta_cash
    if abs(residual) > 0.01:
      logger.warning(
        "CF tie-out mismatch for period ending %s: net change in cash (%.2f) "
        "≠ ΔCash from balance sheet (%.2f), residual %.2f. Investing/financing "
        "attribution is likely incomplete (flow concept off the render "
        "structure, or a coarse CoA mapping the gross default arcs can't "
        "resolve).",
        current.end,
        net_change,
        delta_cash,
        residual,
      )
