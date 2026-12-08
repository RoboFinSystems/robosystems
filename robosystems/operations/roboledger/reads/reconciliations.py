"""Reconciliation reads: every block's standing for a period."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import select
from sqlalchemy.orm import Session

from robosystems.models.api.extensions.reconciliations import (
  ReconciliationComponent,
  ReconciliationListResponse,
  ReconciliationRollForward,
  ReconciliationRow,
  ReconciliationStatus,
  ReconciliationSummary,
)
from robosystems.models.api.information_block import ReconciliationMechanics
from robosystems.models.extensions import (
  Element,
  Structure,
  VerificationResult,
)
from robosystems.models.extensions.roboledger import Event, Fact, FactSet
from robosystems.models.extensions.roboledger.fiscal_calendar import FiscalCalendar
from robosystems.operations.information_block.reconciliation import (
  RECONCILIATION_BLOCK_TYPE,
  RECONCILIATION_FACTSET_TYPE,
  own_rule_id,
)
from robosystems.operations.roboledger.entity_scope import find_entity_id
from robosystems.operations.roboledger.fiscal_calendar import period_date_range

_QNAME_PREFIX = "rs-rec:"


def _standing_review(sign_offs: list[Event], fact_set: FactSet | None) -> Event | None:
  """The latest sign-off that pinned the comparison as it stands. A change to
  any balance changes the digest, so a sign-off of other figures does not
  apply; one of these figures does, whatever was signed in between."""
  current = (fact_set.metadata_ or {}).get("balance_digest") if fact_set else None
  if not current:
    return None
  for sign_off in sign_offs:
    if (sign_off.metadata_ or {}).get("balance_digest") == current:
      return sign_off
  return None


def _status(
  result: VerificationResult | None, review: Event | None, *, stale: bool
) -> ReconciliationStatus:
  if result is None:
    return "not_started"
  if stale:
    return "stale"
  if result.status != "pass":
    return "unreconciled"
  return "reviewed" if review is not None else "reconciled"


def _stale_blocks(
  session: Session,
  period: str,
  structures: list[Structure],
  fact_sets: dict[str, FactSet],
  entity_id: str | None,
) -> set[str]:
  """The blocks whose recorded comparison no longer describes the books.

  A ledger-scope comparison keeps a fingerprint of the ledger balances it
  read; an account-scope one is compared again in full, since both its sides
  are local. Either way a comparison is only as good as the books it saw.

  Only an open period can go stale. A closed period's comparison is the
  record the close was made on, and the close itself moves landed balances
  by posting the period's drafts; reopening the period puts it back in play.
  """
  from robosystems.operations.roboledger.reads.fiscal_calendar import (
    get_fiscal_year_start_month,
  )
  from robosystems.operations.roboledger.reconciliations.blocks import (
    account_comparison,
    balance_digest,
  )
  from robosystems.operations.roboledger.reconciliations.engine import (
    compute_reconciliations,
    ledger_digest,
    reconciliation_window,
  )
  from robosystems.operations.roboledger.reconciliations.resolvers import (
    ScheduleRegisterResolver,
    StatementResolver,
  )

  compared = [s for s in structures if str(s.id) in fact_sets]
  if not compared:
    return set()
  closed_through = session.execute(
    select(FiscalCalendar.closed_through_period)
    .where(FiscalCalendar.entity_id == entity_id)
    .limit(1)
  ).scalar()
  if closed_through and period <= closed_through:
    return set()
  from robosystems.operations.roboledger.fiscal_calendar.qb_writeback import (
    shadow_books,
  )

  # The comparison was made under the books' policy, so it is recomputed
  # under it too: under shadow the ledger side is landed only.
  window = reconciliation_window(
    period,
    get_fiscal_year_start_month(session),
    entity_id,
    shadow=shadow_books(session, entity_id),
  )

  def _account_digests(method: str) -> dict[str, str]:
    element_ids = frozenset(
      str((s.artifact_mechanics or {}).get("element_id"))
      for s in compared
      if (s.artifact_mechanics or {}).get("method") == method
    )
    resolver = (
      StatementResolver(element_ids)
      if method == "statement"
      else ScheduleRegisterResolver(also_cover=element_ids)
    )
    comparison = compute_reconciliations(
      session, window=window, side=resolver.resolve(session, window), include_tied=True
    )
    return {
      str(row.element_id): balance_digest(account_comparison(comparison, row))
      for row in comparison.rows
    }

  stale: set[str] = set()
  ledger_now: str | None = None
  account_now: dict[str, dict[str, str]] = {}
  for structure in compared:
    recorded = fact_sets[str(structure.id)].metadata_ or {}
    mechanics = structure.artifact_mechanics or {}
    if mechanics.get("scope") == "ledger":
      if ledger_now is None:
        ledger_now = ledger_digest(session, window)
      current = ledger_now
      was = recorded.get("ledger_digest")
    else:
      method = str(mechanics.get("method"))
      if method not in account_now:
        account_now[method] = _account_digests(method)
      current = account_now[method].get(str(mechanics.get("element_id")))
      was = recorded.get("balance_digest")
    if not was or was != current:
      stale.add(str(structure.id))
  return stale


def _observed_at(provenance: dict | None) -> datetime | None:
  value = (provenance or {}).get("observed_at")
  return datetime.fromisoformat(value) if value else None


def list_reconciliations(
  session: Session, period: str, *, entity_id: str | None = None
) -> ReconciliationListResponse:
  """Each of an entity's active reconciliation blocks, with its standing at
  the period's last day. ``entity_id`` defaults to the group parent.

  A block with no comparison for the period is ``not_started``. Raises
  ``ValueError`` on a malformed period.
  """
  _, as_of = period_date_range(period)
  entity_id = find_entity_id(session, entity_id)
  structures = (
    session.execute(
      select(Structure)
      .where(
        Structure.block_type == RECONCILIATION_BLOCK_TYPE,
        Structure.is_active.is_(True),
        Structure.entity_id == entity_id,
      )
      .order_by(Structure.created_at.asc(), Structure.id.asc())
    )
    .scalars()
    .all()
  )
  structure_ids = [str(s.id) for s in structures]

  fact_sets: dict[str, FactSet] = {}
  if structure_ids:
    for fact_set in session.execute(
      select(FactSet)
      .where(
        FactSet.structure_id.in_(structure_ids),
        FactSet.factset_type == RECONCILIATION_FACTSET_TYPE,
        FactSet.period_end == as_of,
        FactSet.scenario_id.is_(None),
      )
      .order_by(FactSet.created_at.desc())
    ).scalars():
      fact_sets.setdefault(str(fact_set.structure_id), fact_set)
  fact_set_ids = [str(fs.id) for fs in fact_sets.values()]

  values: dict[tuple[str, str], float] = {}
  results: dict[str, VerificationResult] = {}
  if fact_set_ids:
    for fact_set_id, qname, value in session.execute(
      select(Fact.fact_set_id, Element.qname, Fact.value)
      .join(Element, Element.id == Fact.element_id)
      .where(Fact.fact_set_id.in_(fact_set_ids))
    ):
      values[(str(fact_set_id), str(qname).removeprefix(_QNAME_PREFIX))] = value
    # Only the block's own rule decides its status: a result another rule
    # stamped on this set says nothing about whether the ledger ties.
    for result in session.execute(
      select(VerificationResult)
      .join(FactSet, FactSet.id == VerificationResult.fact_set_id)
      .where(
        VerificationResult.fact_set_id.in_(fact_set_ids),
        VerificationResult.rule_id == own_rule_id(FactSet.structure_id),
      )
      .order_by(VerificationResult.evaluated_at.desc())
    ).scalars():
      results.setdefault(str(result.fact_set_id), result)

  # Function-level: the block module imports the rule engine, which this
  # read is imported by through the close gate.
  from robosystems.operations.roboledger.reconciliations.blocks import (
    standing_sign_offs,
  )

  sign_offs = standing_sign_offs(session, structure_ids, period)
  stale = _stale_blocks(session, period, list(structures), fact_sets, entity_id)

  def _count(fact_set_id: str, name: str) -> int | None:
    value = values.get((fact_set_id, name))
    return int(value) if value is not None else None

  summaries: list[ReconciliationSummary] = []
  for structure in structures:
    mechanics = ReconciliationMechanics.model_validate(structure.artifact_mechanics)
    fact_set = fact_sets.get(str(structure.id))
    fact_set_id = str(fact_set.id) if fact_set is not None else ""
    provenance = fact_set.provenance if fact_set is not None else None
    metadata = (fact_set.metadata_ or {}) if fact_set is not None else {}
    is_stale = str(structure.id) in stale
    # A sign-off covers the figures it saw, and nobody has seen these.
    review = (
      None
      if is_stale
      else _standing_review(sign_offs.get(str(structure.id), []), fact_set)
    )
    summaries.append(
      ReconciliationSummary(
        structure_id=str(structure.id),
        name=structure.name,
        scope=mechanics.scope,
        method=mechanics.method,
        element_id=mechanics.element_id,
        required_for_close=mechanics.required_for_close,
        materiality=mechanics.materiality,
        statement_cycle=(
          mechanics.statement_cycle or "monthly"
          if mechanics.method == "statement"
          else None
        ),
        period=period,
        as_of=as_of,
        status=_status(results.get(fact_set_id), review, stale=is_stale),
        unreconciled_difference=values.get((fact_set_id, "UnreconciledDifference")),
        accounts_compared=_count(fact_set_id, "AccountsCompared"),
        accounts_different=_count(fact_set_id, "AccountsDifferent"),
        ledger_balance=values.get((fact_set_id, "LedgerBalance")),
        independent_balance=values.get((fact_set_id, "IndependentBalance")),
        balance_as_of=metadata.get("balance_as_of"),
        components=[
          ReconciliationComponent.model_validate(component)
          for component in metadata.get("components") or []
        ],
        roll_forward=(
          ReconciliationRollForward.model_validate(metadata["roll_forward"])
          if metadata.get("roll_forward")
          else None
        ),
        source=(provenance or {}).get("source"),
        compared_at=_observed_at(provenance),
        fact_set_id=fact_set_id or None,
        compared_by=metadata.get("compared_by"),
        compared_via=metadata.get("compared_via"),
        review_required=mechanics.review_required,
        separate_reviewer=mechanics.separate_reviewer,
        reviewed_by=str(review.created_by) if review is not None else None,
        reviewed_at=review.occurred_at if review is not None else None,
        self_reviewed=(
          bool((review.metadata_ or {}).get("self_reviewed"))
          if review is not None
          else None
        ),
        differences=[
          ReconciliationRow.model_validate(row)
          for row in metadata.get("differences") or []
        ],
      )
    )

  return ReconciliationListResponse(
    period=period, as_of=as_of, reconciliations=summaries
  )


def ready_for_close(rec: ReconciliationSummary) -> bool:
  """Reconciled, and signed off too where the block asks for a review."""
  if rec.review_required:
    return rec.status == "reviewed"
  return rec.status in ("reconciled", "reviewed")


def unreconciled_for_close(
  session: Session, period: str, *, entity_id: str | None = None
) -> list[ReconciliationSummary]:
  """The reconciliations an entity's close of ``period`` waits on that are
  not ready for it, including any never compared."""
  return [
    rec
    for rec in list_reconciliations(
      session, period, entity_id=entity_id
    ).reconciliations
    if rec.required_for_close and not ready_for_close(rec)
  ]


def _released_by_policy(session: Session, structure_ids: list[str]) -> set[str]:
  """The blocks whose latest change to ``required_for_close`` released them:
  a person decided the close need not wait on the account. A block created
  not required is not released; nobody decided anything."""
  from robosystems.operations.roboledger.reconciliations.blocks import (
    POLICY_CHANGE_EVENT_TYPE,
  )

  if not structure_ids:
    return set()
  latest: dict[str, bool] = {}
  for event in session.execute(
    select(Event)
    .where(
      Event.event_type == POLICY_CHANGE_EVENT_TYPE,
      Event.metadata_["structure_id"].astext.in_(structure_ids),
    )
    .order_by(Event.occurred_at.asc(), Event.created_at.asc())
  ).scalars():
    metadata = event.metadata_ or {}
    change = (metadata.get("changes") or {}).get("required_for_close")
    if isinstance(change, dict) and "to" in change:
      latest[str(metadata["structure_id"])] = bool(change["to"])
  return {structure_id for structure_id, required in latest.items() if not required}


def schedule_mismatches_for_close(
  session: Session, period: str, *, entity_id: str
) -> list[ReconciliationRow]:
  """The accounts an entity's schedules carry a balance on whose ledger
  balance at the end of ``period`` differs from what the schedules say, to
  the cent: the comparison `preview-reconciliations` makes with
  ``method='schedule_register'``. The ledger side is the balance the close
  will leave, so an entry the close is about to post is no difference.

  An account with a schedule reconciliation block the close already waits on
  is left to that block (its materiality and review apply), and so is one a
  person released with `set-reconciliation-policy`. Writes nothing.
  """
  from robosystems.operations.roboledger.fiscal_calendar.qb_writeback import (
    closed_under_shadow,
  )
  from robosystems.operations.roboledger.reads.fiscal_calendar import (
    get_fiscal_year_start_month,
  )
  from robosystems.operations.roboledger.reconciliations import (
    ScheduleRegisterResolver,
    compute_reconciliations,
    reconciliation_window,
  )
  from robosystems.operations.roboledger.reconciliations.blocks import (
    account_reconciliations,
  )

  window = reconciliation_window(
    period,
    get_fiscal_year_start_month(session),
    entity_id,
    shadow=bool(closed_under_shadow(session, period, entity_id)),
  )
  side = ScheduleRegisterResolver().resolve(session, window)
  if not side.covered_element_ids:
    return []
  rows = compute_reconciliations(session, window=window, side=side).rows

  blocks = account_reconciliations(session, "schedule_register", entity_id)
  released = _released_by_policy(
    session, [str(structure.id) for structure in blocks.values()]
  )
  governed = {
    element_id
    for element_id, structure in blocks.items()
    if ReconciliationMechanics.model_validate(
      structure.artifact_mechanics
    ).required_for_close
    or str(structure.id) in released
  }
  return [row for row in rows if str(row.element_id) not in governed]
