"""Equity and cash roll-forwards: opening balances and the movements
between them."""

from __future__ import annotations

from datetime import date

from sqlalchemy import text
from sqlalchemy.orm import Session

from robosystems.models.api.extensions import cents_to_dollars
from robosystems.operations.roboledger.entry_status import (
  landed_entry_bindparam,
)
from robosystems.operations.roboledger.reports.balances import (
  _period_balance_facts,
  _read_mapped_balances,
)
from robosystems.operations.roboledger.reports.calc_dag import (
  load_rs_gaap_calculations,
  resolve_calc_dag,
  topo_sort_calculations,
)
from robosystems.operations.roboledger.reports.cash_flow import (
  _CASH_ANCHOR_QNAMES,
  _CASH_TOTAL_QNAME,
  CASH_ROLLFORWARD_ROOTS,
  _opening_date,
  _primary_mapping,
)
from robosystems.operations.roboledger.reports.facts import (
  _EQUITY_FLOW_REDUCER_QNAMES,
  FactRow,
  PeriodSpec,
  ReportFact,
  _HierarchyNode,
  _infer_classification,
  _natural_sign,
  _unsigned_zero,
)

# ── Equity roll-forward ───────────────────────────────────────────────────

# The equity statement's change rows are their own concepts, not the cash
# flow's: an owner who pays a company liability directly has contributed
# capital and moved no company cash. Each roll-forward roots at the Style's
# capital concept; the corporate one sums its components through the calc DAG.
_CORPORATE_EQUITY_ROOT = "rs-gaap:StockholdersEquity"
_CAPITAL_ACCOUNT_ROOTS: frozenset[str] = frozenset(
  {"rs-gaap:PartnersCapital", "rs-gaap:MembersEquity"}
)
EQUITY_ROLLFORWARD_ROOTS: frozenset[str] = _CAPITAL_ACCOUNT_ROOTS | {
  _CORPORATE_EQUITY_ROOT
}

_CORPORATE_MOVEMENTS: dict[str, str] = {
  "contribution": "rs-gaap:StockIssuedDuringPeriodValueNewIssues",
  "repurchase": "rs-gaap:StockRepurchasedDuringPeriodValue",
  "distribution": "rs-gaap:Dividends",
  "share_based_compensation": (
    "rs-gaap:AdjustmentsToAdditionalPaidInCapitalSharebasedCompensationRequisiteServicePeriodRecognitionValue"
  ),
  "other": "rs-gaap:StockholdersEquityOther",
}
# The outside owners' share of a consolidated subsidiary, rolled forward
# beside the parent's capital on a group's statement: its share of income is
# the income statement's own line; the movements are read off the flow tags of
# the lines that move it.
_NCI_ROOT = "rs-gaap:MinorityInterest"
_NCI_SHARE_OF_INCOME = "rs-gaap:NetIncomeLossAttributableToNoncontrollingInterest"
_NCI_MOVEMENTS: dict[str, str] = {
  "contribution": "rs-gaap:NoncontrollingInterestIncreaseFromSubsidiaryEquityIssuance",
  "acquisition": "rs-gaap:NoncontrollingInterestIncreaseFromBusinessCombination",
  "distribution": (
    "rs-gaap:MinorityInterestDecreaseFromDistributionsToNoncontrollingInterestHolders"
  ),
  "deconsolidation": "rs-gaap:NoncontrollingInterestDecreaseFromDeconsolidation",
}
_NCI_FLOW_KIND: dict[str, str] = {
  "rs-gaap:ProceedsFromMinorityShareholders": "contribution",
  "rs-gaap:PaymentsToMinorityShareholders": "distribution",
  "rs-gaap:PaymentsOfDividendsMinorityInterest": "distribution",
}
ROLLFORWARD_ROOTS: frozenset[str] = EQUITY_ROLLFORWARD_ROOTS | {_NCI_ROOT}

# The roots a statement keeps at zero and rolls forward, by block type.
_ROLLFORWARD_ROOTS_BY_BLOCK: dict[str, frozenset[str]] = {
  "equity_statement": ROLLFORWARD_ROOTS,
  "cash_flow_statement": CASH_ROLLFORWARD_ROOTS,
}

# A redemption of units has no row of its own on the capital-account forms.
_CAPITAL_ACCOUNT_MOVEMENTS: dict[str, str] = {
  "contribution": "rs-gaap:PartnersCapitalAccountContributions",
  "repurchase": "rs-gaap:PartnersCapitalOther",
  "distribution": "rs-gaap:PartnersCapitalAccountDistributions",
  "share_based_compensation": "rs-gaap:PartnersCapitalAccountUnitBasedCompensation",
  "other": "rs-gaap:PartnersCapitalOther",
}

# The expense an equity award is recognized through. An entry that books it
# against equity is share-based compensation on the roll-forward, and the
# same fact is the cash flow's non-cash add-back.
_SHARE_BASED_COMPENSATION_QNAME = "rs-gaap:ShareBasedCompensation"

# The equity-side reading of a financing flow: a line tagged, or defaulting
# to, one of these is that kind of equity movement.
_FLOW_MOVEMENT_KIND: dict[str, str] = {
  **dict.fromkeys(
    (
      "rs-gaap:ProceedsFromIssuanceOfCommonStock",
      "rs-gaap:ProceedsFromIssuanceOfPreferredStockAndPreferenceStock",
      "rs-gaap:ProceedsFromContributedCapital",
      "rs-gaap:ProceedsFromPartnershipContribution",
      "rs-gaap:ProceedsFromSaleOfTreasuryStock",
    ),
    "contribution",
  ),
  **dict.fromkeys(
    (
      "rs-gaap:PaymentsForRepurchaseOfCommonStock",
      "rs-gaap:PaymentsForRepurchaseOfEquity",
      "rs-gaap:PaymentsForRepurchaseOfPreferredStockAndPreferenceStock",
    ),
    "repurchase",
  ),
  **dict.fromkeys(
    (
      "rs-gaap:PaymentsOfDividends",
      "rs-gaap:PaymentsOfDividendsCommonStock",
      "rs-gaap:PaymentsOfDividendsPreferredStockAndPreferenceStock",
      "rs-gaap:PaymentsOfOrdinaryDividends",
      "rs-gaap:PaymentsOfCapitalDistribution",
      "rs-gaap:DistributionsMade",
      "rs-gaap:DistributionsMadeToLimitedLiabilityCompanyLlcMember",
      "rs-gaap:DistributionMadeToLimitedLiabilityCompanyLLCMemberCashDistributionsPaid",
    ),
    "distribution",
  ),
}

# Classifications whose line, beside an equity line, makes the movement an
# exchange with an owner rather than an entry against income.
_BALANCE_SHEET_CLASSIFICATIONS = frozenset(
  {"asset", "liability", "contraAsset", "contraLiability", "temporaryEquity"}
)


def _equity_rollforward_form(close_target_qname: str) -> tuple[str, dict[str, str]]:
  """The roll-forward's root concept and movement rows for the Style whose
  earnings close to ``close_target_qname``."""
  if close_target_qname in _CAPITAL_ACCOUNT_ROOTS:
    return close_target_qname, _CAPITAL_ACCOUNT_MOVEMENTS
  return _CORPORATE_EQUITY_ROOT, _CORPORATE_MOVEMENTS


def _equity_descendant_weights(
  calculations: dict[str, list[tuple[str, float]]], root_id: str
) -> dict[str, float]:
  """Every concept the root sums, with the weight it enters the root at
  (the product along its calc path); the root itself at 1."""
  weights = {root_id: 1.0}
  pending = [root_id]
  while pending:
    parent = pending.pop()
    for child, weight in calculations.get(parent, ()):
      if child not in weights:
        weights[child] = weights[parent] * weight
        pending.append(child)
  return weights


def _leaves_the_group(line) -> bool:
  """A consolidation entity's line that belongs to a member's leaving: its
  deconsolidation entry, or the reversal of its investment elimination in
  the first month it is out, which the engine proposes untagged since it
  moves no cash. Read off the line's own date, so a column that spans the
  leaving reads it as one that starts after it does."""
  if line.adjustment_kind == "deconsolidation":
    return True
  return (
    line.adjustment_kind == "elimination_investment"
    and line.adjusts_left_on is not None
    and line.posting_date > line.adjusts_left_on
  )


def _joins_the_group(line, start: date, end: date) -> bool:
  """A consolidation entity's untagged line in the investment elimination
  of a member that joined within the column: the outside owners' interest
  in what it brought, which the engine proposes untagged since no cash
  moved. A member formed in the group has its contribution's tag instead."""
  return (
    line.adjustment_kind == "elimination_investment"
    and not line.tag_qname
    and line.adjusts_joined_on is not None
    and start <= line.adjusts_joined_on <= end
  )


def _emit_equity_movement_facts(
  session: Session,
  facts: list[ReportFact],
  periods: list[PeriodSpec],
  mapping_id: str,
  arc_type: str,
  entity_id: str | None,
  close_target_qname: str,
) -> None:
  """Append the equity statement's change rows, per period, from every
  landed line on an account the roll-forward's root sums — cash or not.

  A line's movement is, in order: its flow tag's; the reducer concept its
  account maps to (a distributions account mapped to ``PaymentsOfDividends``);
  share-based compensation, when the entry books that expense; its account's
  default financing flow, when the entry exchanges with an owner (moves cash,
  or settles or brings an asset or liability); otherwise other. So an owner
  paying the company card is a contribution, and equity booked against any
  other expense is other. Values are
  equity-effect signed, increases positive, as the cash flow's are
  cash-effect signed, so opening + net income + the rows is the closing
  balance by construction; the equity validator checks it.
  """
  root_qname, movement_qnames = _equity_rollforward_form(close_target_qname)
  meta = {
    row.qname: row
    for row in session.execute(
      text("SELECT id, qname, name, balance_type FROM elements WHERE qname = ANY(:q)"),
      {"q": [root_qname, close_target_qname, *movement_qnames.values()]},
    ).fetchall()
  }
  root = meta.get(root_qname)
  if root is None:
    return
  weights = _equity_descendant_weights(load_rs_gaap_calculations(session), root.id)
  # Reducers fold into the earnings home, so they move the root only when it
  # sums that home.
  close_target = meta.get(close_target_qname)
  reducer_qnames = (
    sorted(_EQUITY_FLOW_REDUCER_QNAMES)
    if close_target is not None and close_target.id in weights
    else []
  )

  line_sql = text(f"""
    SELECT
      li.entry_id,
      target.id AS target_id,
      target.qname AS target_qname,
      target.balance_type AS target_balance_type,
      li.debit_amount,
      li.credit_amount,
      tag.qname AS tag_qname,
      en.adjustment_kind,
      en.posting_date,
      adj.left_on AS adjusts_left_on,
      adj.joined_on AS adjusts_joined_on,
      (
        SELECT rf.qname
        FROM associations darc
        JOIN elements rf ON rf.id = darc.from_element_id
        WHERE darc.to_element_id = target.id
          AND darc.association_type = 'derivation'
          AND SIGN(darc.weight) = SIGN(li.credit_amount - li.debit_amount)
        ORDER BY rf.qname
        LIMIT 1
      ) AS default_flow_qname
    FROM line_items li
    JOIN entries en ON en.id = li.entry_id
    LEFT JOIN entities adj ON adj.id = en.adjusts_entity_id
    LEFT JOIN LATERAL ({_primary_mapping("li")}) amap ON TRUE
    JOIN elements target ON target.id = amap.to_element_id
    LEFT JOIN associations fmap
      ON fmap.from_element_id = li.flow_element_id
      AND fmap.association_type = :arc_type
      AND fmap.structure_id = :mapping_id
    LEFT JOIN elements tag ON tag.id = COALESCE(fmap.to_element_id, li.flow_element_id)
    WHERE en.status IN :landed_entry_statuses
      AND en.type <> 'opening'
      AND (:entity_id IS NULL OR en.entity_id = :entity_id)
      AND en.posting_date BETWEEN :start AND :end
      AND (target.id = ANY(:equity_ids) OR target.qname = ANY(:reducer_qnames))
  """).bindparams(landed_entry_bindparam())

  # What else each entry touches: cash, or a balance-sheet account other than
  # the root's own equity.
  counterpart_sql = text(f"""
    SELECT
      li.entry_id,
      target.id AS target_id,
      target.qname AS target_qname,
      target.balance_type AS target_balance_type,
      tcls.identifier AS classification
    FROM line_items li
    LEFT JOIN LATERAL ({_primary_mapping("li")}) amap ON TRUE
    JOIN elements target ON target.id = amap.to_element_id
    LEFT JOIN (
      SELECT et.element_id, t.identifier
      FROM element_traits et
      JOIN traits t ON t.id = et.trait_id
      WHERE et.is_primary = TRUE
        AND t.category = 'elementsOfFinancialStatements'
    ) tcls ON tcls.element_id = target.id
    WHERE li.entry_id = ANY(:entry_ids)
  """)

  for period in periods:
    lines = session.execute(
      line_sql,
      {
        "arc_type": arc_type,
        "mapping_id": mapping_id,
        "entity_id": entity_id,
        "start": period.start,
        "end": period.end,
        "equity_ids": list(weights),
        "reducer_qnames": reducer_qnames,
      },
    ).fetchall()
    if not lines:
      continue

    exchanges_with_owner: set[str] = set()
    books_share_based_compensation: set[str] = set()
    for row in session.execute(
      counterpart_sql,
      {
        "arc_type": arc_type,
        "mapping_id": mapping_id,
        "entry_ids": sorted({line.entry_id for line in lines}),
      },
    ):
      if row.target_id in weights or row.target_qname in reducer_qnames:
        continue
      if row.target_qname == _SHARE_BASED_COMPENSATION_QNAME:
        books_share_based_compensation.add(row.entry_id)
        continue
      classification = row.classification or _infer_classification(
        row.target_qname, row.target_balance_type
      )
      if (
        row.target_qname in _CASH_ANCHOR_QNAMES
        or classification in _BALANCE_SHEET_CLASSIFICATIONS
      ):
        exchanges_with_owner.add(row.entry_id)

    totals: dict[str, float] = {}
    for line in lines:
      net = cents_to_dollars(line.debit_amount - line.credit_amount)
      if line.target_qname in reducer_qnames:
        # The sign the close folds it in with.
        effect = _natural_sign(net, line.target_balance_type or "debit")
      else:
        effect = weights[line.target_id] * _natural_sign(
          net, line.target_balance_type or "credit"
        )
      # A member's leaving is no exchange with an owner: the reversal of its
      # elimination and the results put back are other movements, which net
      # against the capital that leaves with its books.
      # Nor is its joining: the elimination takes out the capital it brought,
      # which is no distribution to anyone.
      kind = (
        "other"
        if _leaves_the_group(line) or _joins_the_group(line, period.start, period.end)
        else None
      )
      if kind is None:
        kind = _FLOW_MOVEMENT_KIND.get(line.tag_qname or "")
      if kind is None and line.target_qname in reducer_qnames:
        kind = _FLOW_MOVEMENT_KIND.get(line.target_qname)
      if kind is None and line.entry_id in books_share_based_compensation:
        kind = "share_based_compensation"
      if kind is None and line.entry_id in exchanges_with_owner:
        kind = _FLOW_MOVEMENT_KIND.get(line.default_flow_qname or "")
      qname = movement_qnames[kind or "other"]
      totals[qname] = totals.get(qname, 0.0) + effect

    for qname, value in totals.items():
      concept = meta.get(qname)
      if concept is None or abs(value) < 0.005:
        continue
      facts.append(
        ReportFact(
          element_id=concept.id,
          element_qname=qname,
          element_name=concept.name or qname,
          classification=None,
          balance_type=concept.balance_type or "credit",
          value=value,
          period_start=period.start,
          period_end=period.end,
          period_type="duration",
          origin="derived",
          derivation={"computations": ["equity_movement"]},
        )
      )


def _emit_nci_movement_facts(
  session: Session,
  facts: list[ReportFact],
  periods: list[PeriodSpec],
  mapping_id: str,
  arc_type: str,
  entity_id: str | None,
) -> None:
  """Append the noncontrolling interest's movement rows, per period: a line
  on an account the interest sums, tagged with the outside owners' flow, is a
  contribution or a distribution, equity-effect signed; one in a member's
  deconsolidation entry, or in the reversal of its elimination once it has
  left, is the interest derecognized, and one untagged in the elimination of
  a member that joined within the column is the interest it brought. A line
  in an entry that books the interest's share of income is that income,
  which the income statement's own fact already carries; any other line has
  no row, so the roll-forward does not reach its ending balance and the
  validator says so."""
  meta = {
    row.qname: row
    for row in session.execute(
      text("SELECT id, qname, name, balance_type FROM elements WHERE qname = ANY(:q)"),
      {"q": [_NCI_ROOT, *_NCI_MOVEMENTS.values()]},
    ).fetchall()
  }
  root = meta.get(_NCI_ROOT)
  if root is None:
    return
  weights = _equity_descendant_weights(load_rs_gaap_calculations(session), root.id)

  line_sql = text(f"""
    SELECT
      target.id AS target_id,
      target.balance_type AS target_balance_type,
      li.debit_amount,
      li.credit_amount,
      tag.qname AS tag_qname,
      en.adjustment_kind,
      en.posting_date,
      adj.left_on AS adjusts_left_on,
      adj.joined_on AS adjusts_joined_on,
      EXISTS (
        SELECT 1
        FROM line_items other
        LEFT JOIN LATERAL ({_primary_mapping("other")}) omap ON TRUE
        JOIN elements oe ON oe.id = omap.to_element_id
        WHERE other.entry_id = li.entry_id AND oe.qname = :share_of_income
      ) AS books_share_of_income
    FROM line_items li
    JOIN entries en ON en.id = li.entry_id
    LEFT JOIN entities adj ON adj.id = en.adjusts_entity_id
    LEFT JOIN LATERAL ({_primary_mapping("li")}) amap ON TRUE
    JOIN elements target ON target.id = amap.to_element_id
    LEFT JOIN associations fmap
      ON fmap.from_element_id = li.flow_element_id
      AND fmap.association_type = :arc_type
      AND fmap.structure_id = :mapping_id
    LEFT JOIN elements tag ON tag.id = COALESCE(fmap.to_element_id, li.flow_element_id)
    WHERE en.status IN :landed_entry_statuses
      AND en.type <> 'opening'
      AND (:entity_id IS NULL OR en.entity_id = :entity_id)
      AND en.posting_date BETWEEN :start AND :end
      AND target.id = ANY(:nci_ids)
  """).bindparams(landed_entry_bindparam())

  for period in periods:
    totals: dict[str, float] = {}
    for line in session.execute(
      line_sql,
      {
        "arc_type": arc_type,
        "mapping_id": mapping_id,
        "entity_id": entity_id,
        "start": period.start,
        "end": period.end,
        "nci_ids": list(weights),
        "share_of_income": _NCI_SHARE_OF_INCOME,
      },
    ):
      if line.books_share_of_income:
        continue
      if _leaves_the_group(line):
        kind = "deconsolidation"
      elif _joins_the_group(line, period.start, period.end):
        kind = "acquisition"
      else:
        kind = _NCI_FLOW_KIND.get(line.tag_qname or "")
      if kind is None:
        continue
      net = cents_to_dollars(line.debit_amount - line.credit_amount)
      effect = weights[line.target_id] * _natural_sign(
        net, line.target_balance_type or "credit"
      )
      qname = _NCI_MOVEMENTS[kind]
      totals[qname] = totals.get(qname, 0.0) + effect

    for qname, value in totals.items():
      concept = meta.get(qname)
      if concept is None or abs(value) < 0.005:
        continue
      facts.append(
        ReportFact(
          element_id=concept.id,
          element_qname=qname,
          element_name=concept.name or qname,
          classification=None,
          balance_type=concept.balance_type or "credit",
          value=value,
          period_start=period.start,
          period_end=period.end,
          period_type="duration",
          origin="derived",
          derivation={"computations": ["nci_movement"]},
        )
      )


def _with_opening_balance(
  rows: list[FactRow],
  facts: list[ReportFact],
  periods: list[PeriodSpec],
  hierarchy: list[_HierarchyNode],
  *,
  roots: frozenset[str] = ROLLFORWARD_ROOTS,
  suffixes: tuple[str, str] = (", beginning balance", ", ending balance"),
  absent_as_none: bool = False,
) -> list[FactRow]:
  """Open each roll-forward on its root's balance the day before each column
  starts, so the statement reads beginning balance + changes = ending balance
  — the equity statement's capital, and on a group with outside owners the
  noncontrolling interest beside it; the cash flow's cash total above net
  change. The opening is another column's closing where one ends that day,
  else the instant ``_emit_opening_equity_facts`` / ``_emit_opening_cash_facts``
  stored; none is 0, or null under ``absent_as_none``."""
  # A root's subtree takes the positions just ahead of the root's own, so its
  # opening goes ahead of all of them — in every grid of the Style alike.
  subtree_size = {
    root.element_id: _subtree_size(root) - 1
    for root in hierarchy
    if root.qname in roots
  }
  closings = [
    r
    for r in rows
    if r.element_qname in roots and r.depth == 0 and r.element_id in subtree_size
  ]
  if not closings:
    return rows

  openings: list[FactRow] = []
  dropped: set[int] = set()
  for closing in closings:
    # (end, start) -> value. Two columns can end the same day; the earliest
    # start wins, as ``_one_column_per_date`` decides for the cash flow.
    by_context: dict[tuple[date, date | None], float] = {}
    for f in facts:
      if f.element_id != closing.element_id or f.period_type != "instant":
        continue
      if f.audit_only:
        continue
      key = (f.period_end, f.period_start)
      by_context[key] = by_context.get(key, 0.0) + f.value
    balance_on: dict[date, float] = {}
    for end, start in sorted(by_context, key=lambda k: (k[0], k[1] or date.min)):
      balance_on.setdefault(end, by_context[(end, start)])

    opening_values: list[float | None] = [
      None
      if absent_as_none and _opening_date(p) not in balance_on
      else _unsigned_zero(balance_on.get(_opening_date(p), 0.0))
      for p in periods
    ]
    first = closing.position - subtree_size[closing.element_id]
    if (
      not any(opening_values)
      and not any(closing.values)
      and not any(first <= r.position < closing.position for r in rows)
    ):
      # Kept only to place its opening: a roll-forward with nothing in it.
      dropped.add(id(closing))
      continue

    name = closing.element_name
    closing.element_name = f"{name}{suffixes[1]}"
    closing.period_role = "end"
    openings.append(
      FactRow(
        element_id=closing.element_id,
        element_qname=closing.element_qname,
        element_name=f"{name}{suffixes[0]}",
        classification=closing.classification,
        balance_type=closing.balance_type,
        values=opening_values,
        depth=closing.depth,
        period_role="start",
        position=first - 0.5,
      )
    )
  kept = [r for r in rows if id(r) not in dropped]
  return sorted([*openings, *kept], key=lambda r: r.position)


def _subtree_size(node: _HierarchyNode) -> int:
  return 1 + sum(_subtree_size(child) for child in node.children)


def _emit_opening_equity_facts(
  session: Session,
  facts: list[ReportFact],
  periods: list[PeriodSpec],
  mapping_id: str,
  arc_type: str,
  entity_id: str | None,
  close_target_qname: str,
  *,
  acquired_on: date | None = None,
) -> None:
  """Append each roll-forward root's balance the day before each column
  opens, where no other column ends that day — the earliest column's opening,
  or every column's on a YTD or rolling layout. It is the same balance the
  balance sheet would report that day, earnings closed to date, at an instant
  no column renders. The roots are the Style's capital and the
  noncontrolling interest.

  A group read's acquired member brought its capital with it: that was never
  the group's, so in the column it joins the capital is a movement, which its
  elimination (see ``_joins_the_group``) takes straight back out, and the
  group's opening stays the prior month's close."""
  capital_qname, movements = _equity_rollforward_form(close_target_qname)
  other = session.execute(
    text("SELECT id, qname, name, balance_type FROM elements WHERE qname = :q"),
    {"q": movements["other"]},
  ).fetchone()
  roots = session.execute(
    text("SELECT id, qname, name, balance_type FROM elements WHERE qname = ANY(:q)"),
    {"q": [capital_qname, _NCI_ROOT]},
  ).fetchall()
  if not roots:
    return
  calculations = load_rs_gaap_calculations(session)
  order = topo_sort_calculations(calculations)
  summed = {
    root.id: _equity_descendant_weights(calculations, root.id) for root in roots
  }

  column_ends = {p.end for p in periods}
  seen: set[date] = set()
  for period in sorted(periods, key=lambda p: p.end):
    opening = _opening_date(period)
    # On the eve as an opening, or as an earlier column's end that a group read
    # does not sum: the acquired capital is read either way.
    if opening in seen or (opening in column_ends and opening != acquired_on):
      continue
    seen.add(opening)
    day = _period_balance_facts(
      session,
      mapping_id,
      opening,
      opening,
      arc_type=arc_type,
      close_target_qname=close_target_qname,
      entity_id=entity_id,
    )
    balances: dict[str, float] = {}
    for f in day:
      if f.period_type == "instant":
        balances[f.element_id] = balances.get(f.element_id, 0.0) + f.value
    present = set(balances)
    computed = resolve_calc_dag(balances, present, calculations, order)
    for root in roots:
      if not present & summed[root.id].keys():
        continue
      if opening == acquired_on and root.qname == capital_qname and other is not None:
        for held in facts:
          if (
            held.element_id == root.id
            and held.period_type == "instant"
            and held.period_end == opening
          ):
            held.value = 0.0
        facts.append(
          ReportFact(
            element_id=other.id,
            element_qname=other.qname,
            element_name=other.name or other.qname,
            classification=None,
            balance_type=other.balance_type or "credit",
            value=computed.get(root.id, 0.0),
            period_start=period.start,
            period_end=period.end,
            period_type="duration",
            origin="derived",
            derivation={"computations": ["equity_movement"]},
          )
        )
        continue
      facts.append(
        ReportFact(
          element_id=root.id,
          element_qname=root.qname,
          element_name=root.name or root.qname,
          classification="equity",
          balance_type=root.balance_type or "credit",
          value=computed.get(root.id, 0.0),
          period_start=opening,
          period_end=opening,
          period_type="instant",
          origin="derived",
          derivation={"computations": ["opening_equity"]},
        )
      )


ACQUIRED_CASH_QNAME = "rs-gaap:PaymentsToAcquireBusinessesNetOfCashAcquired"


def _acquired_cash_as_a_flow(
  session: Session,
  facts: list[ReportFact],
  opening_facts: list[ReportFact],
  periods: list[PeriodSpec],
  acquired_on: date,
) -> None:
  """An acquired member's cash at acquisition, moved from the opening of the
  column it joins in to that column's investing section: the column measures
  its cash flow from none of it, and the cash acquired is a flow, cash-effect
  signed as the flow pass signs one."""
  joining = next((p for p in periods if _opening_date(p) == acquired_on), None)
  if joining is None:
    return
  # On the eve as an opening, or as an earlier column's end that a group read
  # does not sum.
  held = [
    f
    for f in opening_facts
    if f.period_end == acquired_on and f.element_qname in _CASH_ANCHOR_QNAMES
  ] or [
    f
    for f in facts
    if f.period_type == "instant"
    and f.period_end == acquired_on
    and f.element_qname in _CASH_ANCHOR_QNAMES
  ]
  acquired = 0.0
  for fact in held:
    acquired += fact.value
    fact.value = 0.0
    if fact.source_values:
      fact.source_values = dict.fromkeys(fact.source_values, 0.0)
  if not acquired:
    return
  row = session.execute(
    text("SELECT id, qname, name, balance_type FROM elements WHERE qname = :q"),
    {"q": ACQUIRED_CASH_QNAME},
  ).fetchone()
  if row is None:
    return
  facts.append(
    ReportFact(
      element_id=row.id,
      element_qname=row.qname,
      element_name=row.name or row.qname,
      classification=None,
      balance_type=row.balance_type or "credit",
      value=acquired,
      period_start=joining.start,
      period_end=joining.end,
      period_type="duration",
      origin="derived",
      derivation={"computations": ["cash_acquired"]},
    )
  )


DIVESTED_CASH_QNAME = (
  "rs-gaap:ProceedsFromDivestitureOfInterestInSubsidiariesAndAffiliates"
)


def _root_balance_at(
  session: Session,
  mapping_id: str,
  day: date,
  arc_type: str,
  entity_id: str | None,
  close_target_qname: str,
  root_qname: str,
) -> float | None:
  """A roll-forward root's balance on ``day``, earnings closed to date, as
  the opening-equity rows state it; None when the books hold nothing it
  sums."""
  root = session.execute(
    text("SELECT id FROM elements WHERE qname = :q"), {"q": root_qname}
  ).fetchone()
  if root is None:
    return None
  calculations = load_rs_gaap_calculations(session)
  summed = _equity_descendant_weights(calculations, root.id)
  balances: dict[str, float] = {}
  for f in _period_balance_facts(
    session,
    mapping_id,
    day,
    day,
    arc_type=arc_type,
    close_target_qname=close_target_qname,
    entity_id=entity_id,
  ):
    if f.period_type == "instant":
      balances[f.element_id] = balances.get(f.element_id, 0.0) + f.value
  present = set(balances)
  if not present & summed.keys():
    return None
  computed = resolve_calc_dag(
    balances, present, calculations, topo_sort_calculations(calculations)
  )
  return computed.get(root.id, 0.0)


def _leaving_member_facts(
  session: Session,
  facts: list[ReportFact],
  opening_facts: list[ReportFact],
  periods: list[PeriodSpec],
  left_on: date,
  *,
  mapping_id: str,
  arc_type: str,
  entity_id: str | None,
  close_target_qname: str,
) -> list[ReportFact]:
  """A member read for the column after it left the group, to let its cash
  and its capital go. The column's own facts are not the group's and are
  dropped, its balances at the column's end held at none; the cash it held
  on ``left_on`` is the group's cash divested — the divestiture row, net of
  cash divested, cash-effect signed as every flow is — and the capital it
  held then leaves on the equity statement's other-movements row, where the
  consolidation entity's reversal of its elimination and the results put
  back net against it. Returns the facts kept; the subtotals are computed
  over them afterwards."""
  leaving = [p for p in periods if _opening_date(p) == left_on]
  if not leaving:
    return facts
  columns = {(p.start, p.end) for p in leaving}
  ends = {p.end for p in leaving}
  kept: list[ReportFact] = []
  for f in facts:
    if f.period_type == "instant":
      if f.period_end in ends:
        f.value = 0.0
        if f.close_value is not None:
          f.close_value = 0.0
        if f.source_values:
          f.source_values = dict.fromkeys(f.source_values, 0.0)
      kept.append(f)
    elif (f.period_start, f.period_end) not in columns:
      kept.append(f)
  # On the eve as an opening, or as an earlier column's end.
  held = [
    f
    for f in opening_facts
    if f.period_end == left_on and f.element_qname in _CASH_ANCHOR_QNAMES
  ] or [
    f
    for f in kept
    if f.period_type == "instant"
    and f.period_end == left_on
    and f.element_qname in _CASH_ANCHOR_QNAMES
  ]
  divested = sum(f.value for f in held)
  capital_qname, movements = _equity_rollforward_form(close_target_qname)
  capital = _root_balance_at(
    session, mapping_id, left_on, arc_type, entity_id, close_target_qname, capital_qname
  )
  for qname, value, computation in (
    (DIVESTED_CASH_QNAME, -divested, "cash_divested"),
    (movements["other"], -(capital or 0.0), "capital_left_with_member"),
  ):
    if abs(value) < 0.005:
      continue
    row = session.execute(
      text("SELECT id, qname, name, balance_type FROM elements WHERE qname = :q"),
      {"q": qname},
    ).fetchone()
    if row is None:
      continue
    for column in leaving:
      kept.append(
        ReportFact(
          element_id=row.id,
          element_qname=row.qname,
          element_name=row.name or row.qname,
          classification=None,
          balance_type=row.balance_type or "debit",
          value=value,
          period_start=column.start,
          period_end=column.end,
          period_type="duration",
          origin="derived",
          derivation={"computations": [computation]},
        )
      )
  return kept


def _emit_opening_cash_facts(
  session: Session,
  facts: list[ReportFact],
  periods: list[PeriodSpec],
  mapping_id: str,
  arc_type: str,
  entity_id: str | None,
  *,
  acquired_on: date | None = None,
) -> None:
  """Append the cash total's balance the day before each column opens, where
  no other column ends that day, so the cash flow has a beginning-of-period
  row to open on. None on ``acquired_on``, whose cash is cash acquired. The
  same sum the column ends state through ``_emit_subtotal_facts``: the calc
  arcs from the total to the balance sheet's cash rows, over the mapped
  balances of that day."""
  total = session.execute(
    text("SELECT id, qname, name, balance_type FROM elements WHERE qname = :q"),
    {"q": _CASH_TOTAL_QNAME},
  ).fetchone()
  if total is None:
    return
  calculations = load_rs_gaap_calculations(session)
  summands = {src for src, _ in calculations.get(total.id, ())}
  if not summands:
    return
  order = topo_sort_calculations(calculations)

  column_ends = {p.end for p in periods}
  seen: set[date] = set()
  for period in sorted(periods, key=lambda p: p.end):
    opening = _opening_date(period)
    if opening in column_ends or opening in seen or opening == acquired_on:
      continue
    seen.add(opening)
    balances: dict[str, float] = {}
    for balance in _read_mapped_balances(
      session, mapping_id, opening, opening, arc_type=arc_type, entity_id=entity_id
    ).values():
      balances[balance.element_id] = balances.get(balance.element_id, 0.0) + (
        _natural_sign(balance.net_balance, balance.balance_type)
      )
    present = set(balances)
    if not present & summands:
      continue
    computed = resolve_calc_dag(balances, present, calculations, order)
    facts.append(
      ReportFact(
        element_id=total.id,
        element_qname=total.qname,
        element_name=total.name or total.qname,
        classification=None,
        balance_type=total.balance_type or "debit",
        value=computed.get(total.id, 0.0),
        period_start=opening,
        period_end=opening,
        period_type="instant",
        origin="derived",
        derivation={"computations": ["opening_cash"]},
      )
    )
