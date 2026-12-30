"""esef_processed_filings: one batch of ESEF report packages to parquet part files.

The shape is the SEC lane's: pending SourceFiles of one quarter are processed
one at a time into parquet on local disk, then one part file per table is
uploaded and the filings are marked success. There is no per-filing cache
here; the batch is flushed every few filings instead, so a run that dies
loses at most that many.
"""

import gc
import shutil
import tempfile
import time
import uuid
from pathlib import Path

from dagster import (
  AssetExecutionContext,
  BackfillPolicy,
  MaterializeResult,
  asset,
)
from sqlalchemy import and_

from robosystems.adapters.esef import ESEF_GRAPH_ID
from robosystems.adapters.esef.processing import process_esef_filing
from robosystems.adapters.sec.pipeline.configs import ERROR_RETRY_MAX_ATTEMPTS
from robosystems.adapters.sec.pipeline.process import recover_stale_processing
from robosystems.adapters.sec.pipeline.sensors import requeue_failed_files
from robosystems.adapters.sec.processors import (
  atomic_s3_upload,
  consolidate_parquet_from_disk,
)
from robosystems.config import env
from robosystems.config.storage.shared import DataSourceType, get_processed_key
from robosystems.dagster.resources import DatabaseResource, S3Resource
from robosystems.models.core import SourceFile

from .configs import ESEFProcessConfig, esef_quarter_partitions


def get_part_key(quarter: str, table_key: str) -> str:
  """Processed key of one new part file of a table (``nodes/Fact``)."""
  entity_type, table_name = table_key.split("/", 1)
  return get_processed_key(
    DataSourceType.ESEF,
    "processed",
    f"filed={quarter}",
    entity_type,
    table_name,
    f"part_{uuid.uuid4().hex[:12]}.parquet",
  )


def start_filing(session, storage_key: str) -> None:
  """Mark a filing as the one being processed."""
  sf = SourceFile.get_by_storage_key(storage_key, session)
  if sf:
    sf.mark_processing(session)


def park_filing(session, storage_key: str) -> None:
  """Return a filing whose parquet is written but not yet uploaded to
  ``pending``.

  A filing is ``processing`` only while it is being processed, so when a run
  dies the one left ``processing`` is the one it died on. A filing that waits
  for the flush is not that one: if the flush fails, it is processed again,
  and no filing is blamed for a failure that was the bucket's.
  """
  sf = SourceFile.get_by_storage_key(storage_key, session)
  if sf:
    sf.status = "pending"
    session.commit()


def _pending(session, quarter_prefix: str):
  return session.query(SourceFile).filter(
    and_(
      SourceFile.graph_id == ESEF_GRAPH_ID,
      SourceFile.status == "pending",
      SourceFile.partition_key.like(f"{quarter_prefix}%"),
    )
  )


def failed_to_retry(session, quarter_prefix: str) -> int:
  """How many of the quarter's failed filings a later run will try again."""
  return (
    session.query(SourceFile)
    .filter(
      SourceFile.graph_id == ESEF_GRAPH_ID,
      SourceFile.partition_key.like(f"{quarter_prefix}%"),
      SourceFile.status == "error",
      SourceFile.attempts < ERROR_RETRY_MAX_ATTEMPTS,
    )
    .count()
  )


@asset(
  group_name="esef_pipeline",
  description="Process ESEF report packages into parquet files",
  kinds={"transform"},
  partitions_def=esef_quarter_partitions,
  deps=["esef_raw_filings"],
  metadata={"pipeline": "esef", "graph_id": ESEF_GRAPH_ID, "stage": "process"},
  backfill_policy=BackfillPolicy.single_run(),
)
def esef_processed_filings(
  context: AssetExecutionContext,
  config: ESEFProcessConfig,
  s3: S3Resource,
  db: DatabaseResource,
) -> MaterializeResult:
  """Process up to ``batch_size`` pending filings of one quarter and exit.

  Run it again while ``remaining_pending`` is not zero, and an hour later while
  ``failed_to_retry`` is not: a failed filing is tried again only by a later
  run, and the graph is built without it until then. Part files are named
  by UUID, so a filing processed twice writes its rows twice and the staging
  build drops the copies. One run at a time: a second would return the
  first's in-flight filing to ``pending`` and process it again (the job's
  ``esef_process`` tag is limited to one in the run queue).
  """
  quarter = context.partition_key
  quarter_prefix = f"{quarter}_"
  raw_bucket = env.SHARED_RAW_BUCKET
  processed_bucket = env.SHARED_PROCESSED_BUCKET

  with db.get_session() as session:
    reset, set_aside = recover_stale_processing(
      session, quarter_prefix, lambda sf: False, graph_id=ESEF_GRAPH_ID
    )
    if reset:
      context.log.info(f"Reset {reset} stale 'processing' files to 'pending'")
    if set_aside is not None:
      context.log.error(
        f"Set aside {set_aside.partition_key}: {set_aside.error_reason}"
      )

    # A failure can be the bucket's or a taxonomy host's: tried again a
    # bounded number of times, an hour apart, by the runs that follow.
    requeued = requeue_failed_files(session, quarter=quarter, graph_id=ESEF_GRAPH_ID)
    if requeued:
      context.log.info(f"Trying {requeued} failed filings again")

  with db.get_session() as session:
    files = [
      {
        "id": sf.id,
        "storage_key": sf.storage_key,
        "partition_key": sf.partition_key or sf.storage_key,
      }
      for sf in _pending(session, quarter_prefix)
      .order_by(SourceFile.discovered_at.asc())
      .limit(config.batch_size)
      .all()
    ]

  if not files:
    context.log.info(f"No pending files for {quarter}")
    return MaterializeResult(
      metadata={
        "quarter": quarter,
        "status": "no_pending_files",
        "filings_processed": 0,
      }
    )
  context.log.info(f"{quarter}: processing a batch of {len(files)} filings")

  work_dir = Path(tempfile.mkdtemp(prefix=f"esef_processing_{quarter}_"))
  succeeded = failed = flushed = tables_uploaded = 0
  failed_ids: list[str] = []
  pending_flush: list[dict] = []

  def flush() -> None:
    """Upload one part file per table from the disk buffer, then mark the
    filings success. A crash between the two leaves them pending and their
    rows written; the re-run writes them again and staging drops the copies."""
    nonlocal flushed, tables_uploaded
    if not pending_flush:
      return
    table_keys = {
      f"{path.relative_to(work_dir).parts[0]}/{path.relative_to(work_dir).parts[1]}"
      for path in work_dir.rglob("*.parquet")
    }
    for table_key in sorted(table_keys):
      consolidated = consolidate_parquet_from_disk(work_dir, table_key)
      if not consolidated:
        continue
      atomic_s3_upload(
        s3_client=s3.client,
        bucket=processed_bucket,
        final_key=get_part_key(quarter, table_key),
        data=consolidated,
      )
      tables_uploaded += 1
      del consolidated
      gc.collect()
    with db.get_session() as session:
      for file_info in pending_flush:
        sf = SourceFile.get_by_storage_key(file_info["storage_key"], session)
        if sf:
          sf.mark_success(session)
        else:
          context.log.warning(
            f"No SourceFile for {file_info['storage_key']}: its rows are written "
            "but it is not marked success"
          )
    flushed += len(pending_flush)
    context.log.info(f"Flushed {len(pending_flush)} filings ({flushed} so far)")
    for item in work_dir.iterdir():
      shutil.rmtree(item) if item.is_dir() else item.unlink()
    pending_flush.clear()

  try:
    for i, file_info in enumerate(files):
      label = f"[{i + 1}/{len(files)}] {file_info['partition_key']}"
      started = time.time()
      with db.get_session() as session:
        start_filing(session, file_info["storage_key"])

      result = process_esef_filing(
        storage_key=file_info["storage_key"],
        partition_key=file_info["partition_key"],
        source_file_id=file_info["id"],
        s3_client=s3.client,
        raw_bucket=raw_bucket,
      )
      if result.success:
        for table_key, parquet_bytes in result.tables.items():
          table_dir = work_dir / table_key
          table_dir.mkdir(parents=True, exist_ok=True)
          (table_dir / f"{file_info['id']}.parquet").write_bytes(parquet_bytes)
        with db.get_session() as session:
          park_filing(session, file_info["storage_key"])
        succeeded += 1
        pending_flush.append(file_info)
        context.log.info(
          f"{label}: {len(result.tables)} tables in {time.time() - started:.1f}s"
        )
      else:
        with db.get_session() as session:
          sf = SourceFile.get_by_storage_key(file_info["storage_key"], session)
          if sf:
            sf.mark_error(session, result.error or "Unknown error")
        failed += 1
        failed_ids.append(file_info["id"])
        context.log.warning(f"{label}: failed: {result.error}")
        if not config.continue_on_error:
          break

      if len(pending_flush) >= config.flush_every:
        flush()
    flush()
  finally:
    shutil.rmtree(work_dir, ignore_errors=True)

  with db.get_session() as session:
    remaining = _pending(session, quarter_prefix).count()
    to_retry = failed_to_retry(session, quarter_prefix)
  context.log.info(
    f"{quarter}: {succeeded} succeeded, {failed} failed, "
    f"{tables_uploaded} table files uploaded, {remaining} still pending, "
    f"{to_retry} failed to try again in an hour"
  )
  return MaterializeResult(
    metadata={
      "quarter": quarter,
      "status": "success" if failed == 0 else "partial",
      "filings_processed": len(files),
      "filings_succeeded": succeeded,
      "filings_failed": failed,
      "filings_flushed": flushed,
      "failed_source_file_ids": failed_ids[:20],
      "tables_uploaded": tables_uploaded,
      "remaining_pending": remaining,
      "failed_to_retry": to_retry,
    }
  )
