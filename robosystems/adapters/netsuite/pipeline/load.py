"""NetSuite load asset: dbt DuckDB output → extensions PostgreSQL via OLTPLoader.

The same generic loader QuickBooks uses, under source ``netsuite``: elements,
agents and dimensions are upserted, each posting transaction is captured as
an event and auto-committed (its GL lines are posted in NetSuite already).
Then the change plan retracts what NetSuite deleted or voided, the sync is
recorded, and the watermark advances.
"""

from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path

from dagster import AssetExecutionContext, MaterializeResult, asset

from robosystems.logger import logger

from .changes import SOURCE, apply_changes, read_plan, stored_watermark
from .configs import NetSuiteSyncConfig
from .sync_state import record_failed_sync_result, release_sync_lock
from .utils import get_pipeline_work_dir


@asset(
  group_name="ns_pipeline",
  description="Load NetSuite ledger tables from DuckDB into extensions PostgreSQL",
  deps=["ns_transform"],
  kinds={"postgres"},
  metadata={
    "pipeline": "netsuite",
    "stage": "load",
  },
)
def ns_load(
  context: AssetExecutionContext,
  config: NetSuiteSyncConfig,
) -> MaterializeResult:
  """Always releases the per-connection sync lock, so the next sync need not
  wait out its TTL."""
  try:
    return _run_ns_load(context, config)
  finally:
    release_sync_lock(context, config)


def _run_ns_load(
  context: AssetExecutionContext,
  config: NetSuiteSyncConfig,
) -> MaterializeResult:
  from robosystems.operations.extensions.loader import OLTPLoader

  work_dir = get_pipeline_work_dir(config.graph_id, config.connection_id)
  duckdb_path = work_dir / "netsuite.duckdb"
  context.log.info(
    f"Loading NetSuite data for graph={config.graph_id}, duckdb={duckdb_path}"
  )

  # Books that hold nothing posted yet take NetSuite's history as their
  # baseline: it posts past any calendar already in place.
  baseline = _is_baseline_import(context, config.graph_id)
  if baseline:
    context.log.info(
      "Baseline import: no posted entry yet, history posts past the period fence"
    )

  try:
    result = OLTPLoader().load(
      graph_id=config.graph_id,
      source=SOURCE,
      connection_id=config.connection_id,
      duckdb_path=duckdb_path,
      created_by=config.user_id,
      full_rebuild=config.full_rebuild,
      since_date=config.since_date or None,
      baseline=baseline,
    )
  except Exception as exc:
    # last_sync is not advanced: the close gate reads it.
    record_failed_sync_result(context, config, exc)
    raise

  # After the upsert, in its own transaction: a transaction edited and then
  # deleted within one window ends deleted. A failure fails the sync and
  # the watermark stays put, so the next sync reads the changes again.
  try:
    changes = _apply_changes(context, config)
  except Exception as exc:
    record_failed_sync_result(context, config, exc)
    raise

  _update_last_sync(context, config, _sync_result_summary(config, result, changes))

  plan = read_plan(work_dir / "extract")
  watermark = stored_watermark(plan) if plan is not None else None
  if watermark is not None:
    _advance_watermark(context, config, watermark)
  else:
    context.log.warning("No watermark in the change plan; the watermark stays put")

  _bootstrap_fiscal_calendar_if_needed(context, config)
  _trigger_auto_map_if_needed(context, config)
  # QuickBooks also refreshes its reconciliation blocks here; their resolvers
  # read QuickBooks' own reports, so NetSuite has none yet.

  try:
    from robosystems.operations.extensions.staleness import mark_graph_stale

    mark_graph_stale(config.graph_id, "connector_sync")
  except Exception as e:
    context.log.warning(f"Failed to mark graph stale (non-fatal): {e}")

  for error in result.errors[:10]:
    context.log.warning(f"Load warning: {error}")
  context.log.info(
    f"Load complete: {result.elements} elements, {result.agents_inserted} agents "
    f"inserted, {result.events_captured} events captured, "
    f"{result.events_handler_dispatched} committed, {result.events_drift_detected} "
    f"drift flagged; dropped {result.dropped_unbalanced_entries} unbalanced "
    f"entries, {result.dropped_empty_transactions} empty transactions"
  )
  return MaterializeResult(
    metadata={
      "graph_id": config.graph_id,
      "elements": result.elements,
      "dimensions": result.dimensions,
      "agents_inserted": result.agents_inserted,
      "agents_updated": result.agents_updated,
      "events_captured": result.events_captured,
      "events_updated": result.events_updated,
      "events_committed": result.events_handler_dispatched,
      "events_dispatch_failed": result.events_dispatch_failed,
      "events_drift_detected": result.events_drift_detected,
      "dropped_unbalanced_entries": result.dropped_unbalanced_entries,
      "dropped_empty_transactions": result.dropped_empty_transactions,
      "voided": changes.get("voided", 0),
      "flagged": changes.get("flagged", 0),
      "total_rows": result.total_rows,
      "errors": len(result.errors),
    }
  )


def _apply_changes(context: AssetExecutionContext, config: NetSuiteSyncConfig) -> dict:
  plan = read_plan(
    get_pipeline_work_dir(config.graph_id, config.connection_id) / "extract"
  )
  if plan is None:
    return {"checked": False, "reason": "no_plan"}
  summary: dict = {
    "mode": plan.mode,
    "deletions_checked": plan.deletions_checked,
    "reason": plan.reason,
    "watermark": plan.watermark,
    "deletions_found": len(plan.deletions),
    "voids_found": len(plan.voids),
  }
  if not plan.deletions and not plan.voids:
    return summary
  from robosystems.db.extensions import extensions_session

  with extensions_session(config.graph_id, statement_timeout_ms=None) as session:
    applied = apply_changes(session, plan, connection_id=config.connection_id)
  summary.update(asdict(applied))
  context.log.info(f"NetSuite changes: {summary}")
  return summary


def _sync_result_summary(config: NetSuiteSyncConfig, result, changes: dict) -> dict:
  """Shape a LoadResult into the Connection.last_sync_result payload."""
  return {
    "status": "succeeded",
    "synced_at": datetime.now(UTC).isoformat(),
    "window": {
      "since_date": config.since_date or None,
      "full_rebuild": bool(config.full_rebuild),
    },
    "changes": changes,
    "counts": {
      "events_captured": result.events_captured,
      "events_updated": result.events_updated,
      "events_committed": result.events_handler_dispatched,
      "reconciling_items": result.events_drift_detected,
      "dispatch_failed": result.events_dispatch_failed,
      "skipped_same_version": result.events_skipped_same_sync_token,
      "skipped_stale_version": result.events_skipped_stale_sync_token,
      "dropped_unbalanced_entries": result.dropped_unbalanced_entries,
      "dropped_empty_transactions": result.dropped_empty_transactions,
      "elements": result.elements,
      "agents_inserted": result.agents_inserted,
      "agents_updated": result.agents_updated,
    },
    "errors": list(result.errors[:10]),
  }


def _update_last_sync(
  context: AssetExecutionContext, config: NetSuiteSyncConfig, summary: dict
) -> None:
  from robosystems.database import SessionFactory
  from robosystems.models.core.connection.connection import Connection

  try:
    session = SessionFactory()
    try:
      conn = Connection.get_by_id(config.connection_id, session)
      if conn:
        conn.update_last_sync(session, summary)
        context.log.info("Updated connection last_sync timestamp + result")
      else:
        context.log.warning(f"Connection {config.connection_id} not found")
    finally:
      session.close()
  except Exception as e:
    context.log.warning(f"Failed to update last_sync (non-fatal): {e}")


def _advance_watermark(
  context: AssetExecutionContext, config: NetSuiteSyncConfig, watermark: datetime
) -> None:
  """Best-effort: a failure only means the next sync reads more again."""
  from robosystems.database import SessionFactory
  from robosystems.models.core.connection.connection import Connection

  try:
    session = SessionFactory()
    try:
      conn = Connection.get_by_id(config.connection_id, session)
      if conn:
        conn.advance_cdc_watermark(watermark, session)
        context.log.info(f"Advanced the watermark to {watermark.isoformat()}")
      else:
        context.log.warning(f"Connection {config.connection_id} not found")
    finally:
      session.close()
  except Exception as e:
    context.log.warning(f"Failed to advance the watermark (non-fatal): {e}")


def _is_baseline_import(context: AssetExecutionContext, graph_id: str) -> bool:
  """True while the group parent's books hold no posted entry (see the
  QuickBooks load). A failure to tell keeps the fence."""
  from robosystems.db.extensions import extensions_session
  from robosystems.models.extensions.roboledger.entry import Entry
  from robosystems.operations.roboledger.entity_scope import (
    NoEntityError,
    resolve_entity_id,
  )

  try:
    with extensions_session(graph_id, statement_timeout_ms=None) as session:
      try:
        entity_id = resolve_entity_id(session)
      except NoEntityError:
        return True
      posted = (
        session.query(Entry.id)
        .filter(Entry.entity_id == entity_id, Entry.status == "posted")
        .first()
      )
      return posted is None
  except Exception as exc:
    context.log.warning(f"Could not tell whether this is a baseline import: {exc}")
    return False


def fiscal_year_start_month(extract_dir: Path) -> int:
  """The month the newest fiscal year starts, from NetSuite's accounting
  periods. January when there are none."""
  import pyarrow.parquet as pq

  path = extract_dir / "raw_accounting_periods.parquet"
  if not path.exists():
    return 1
  try:
    with open(path, "rb") as f:
      rows = pq.read_table(f, columns=["startdate", "isyear"]).to_pylist()
  except Exception:
    logger.warning(f"Could not read the fiscal year start from {path}", exc_info=True)
    return 1
  starts = sorted(
    str(r["startdate"]) for r in rows if r.get("isyear") == "T" and r.get("startdate")
  )
  if not starts:
    return 1
  return int(starts[-1][5:7])


def _bootstrap_fiscal_calendar_if_needed(
  context: AssetExecutionContext, config: NetSuiteSyncConfig
) -> None:
  """Initialize the fiscal calendar on the first sync, closed through the
  month before last, as for QuickBooks: NetSuite's history is closed
  upstream, so one period is queued for the first close. Later syncs only
  backfill missing FiscalPeriod rows."""
  from robosystems.db.extensions import extensions_session
  from robosystems.operations.roboledger.fiscal_calendar import (
    FiscalCalendarService,
    add_months,
    current_month_period,
    next_period,
    previous_period,
  )
  from robosystems.operations.roboledger.fiscal_calendar.service import (
    CalendarAlreadyInitializedError,
  )

  try:
    service = FiscalCalendarService()
    with extensions_session(config.graph_id, statement_timeout_ms=None) as session:
      existing = service.get(session, config.graph_id)
      current = current_month_period()
      start = add_months(current, -23)
      if existing is not None and existing.initialized_at is not None:
        closed_through = existing.closed_through_period
        if closed_through and closed_through < start:
          start = closed_through
        if service.ensure_fiscal_periods(
          session,
          config.graph_id,
          start_period=start,
          end_period=current,
          closed_through=closed_through,
        ):
          session.commit()
        return

      closed_through = previous_period(previous_period(current))
      start_month = fiscal_year_start_month(
        get_pipeline_work_dir(config.graph_id, config.connection_id) / "extract"
      )
      service.initialize(
        session,
        config.graph_id,
        closed_through=closed_through,
        fiscal_year_start_month=start_month,
        actor_id=config.user_id,
        actor_type="system",
        note="Auto-initialized on first NetSuite sync",
      )
      service.open_books_at(session, config.graph_id, next_period(closed_through))
      if closed_through < start:
        start = closed_through
      inserted = service.ensure_fiscal_periods(
        session,
        config.graph_id,
        start_period=start,
        end_period=current,
        closed_through=closed_through,
      )
      session.commit()
      context.log.info(
        f"Initialized fiscal calendar: closed_through={closed_through} "
        f"fiscal_year_start_month={start_month} ({inserted} periods seeded)"
      )
  except CalendarAlreadyInitializedError:
    context.log.info("Fiscal calendar already initialized (race); skipping bootstrap")
  except Exception as e:
    context.log.warning(f"Failed to bootstrap fiscal calendar (non-fatal): {e}")


def _trigger_auto_map_if_needed(
  context: AssetExecutionContext, config: NetSuiteSyncConfig
) -> None:
  """Enqueue the mapping operator when the book mapping has no associations
  yet, as the QuickBooks load does. Never for an unattended sync: the
  operator spends credits."""
  import asyncio

  if config.unattended:
    context.log.info("Unattended sync: the mapping operator is not enqueued")
    return

  from robosystems.db.extensions import extensions_session
  from robosystems.models.extensions import Association
  from robosystems.operations.roboledger.entity_scope import find_entity_id
  from robosystems.operations.taxonomy_block.coa_mappings import (
    BOOK_FRAMEWORK,
    find_entity_mapping,
  )

  try:
    with extensions_session(config.graph_id, statement_timeout_ms=None) as session:
      structure = find_entity_mapping(session, find_entity_id(session), BOOK_FRAMEWORK)
      if structure is None:
        context.log.info("No book mapping structure on graph; skipping auto-map")
        return
      mapped = (
        session.query(Association)
        .filter(
          Association.structure_id == structure.id,
          Association.association_type == "mapping",
        )
        .count()
      )
      if mapped:
        return
      mapping_id = str(structure.id)
  except Exception as e:
    context.log.warning(f"Failed to inspect mapping structure (non-fatal): {e}")
    return

  try:
    from robosystems.worker.client import enqueue_task

    result = asyncio.run(
      enqueue_task(
        task_type="operator",
        graph_id=config.graph_id,
        user_id=config.user_id,
        params={"operator_type": "mapping", "mapping_id": mapping_id},
      )
    )
    context.log.info(f"Auto-map task: operation_id={result.get('operation_id')}")
  except Exception as e:
    context.log.warning(f"Failed to enqueue auto-map task (non-fatal): {e}")
