"""SEC pipeline sensors and schedules.

All start STOPPED; enable them in the Dagster UI. Nightly chain (every run
tagged ``mode=incremental``): download → process (batched) → graph build →
replica refresh. The text indexes and the filer catalog start beside the build,
and the 8-K earnings releases after the download.

Intraday (``mode=intraday``) stops short of the graph: download of the last
days → process → filer catalog, so a filing is readable from its public folder
the day it is filed, and the nightly chain builds it into the graph with the
rest. The 8-K capture has its own intraday schedule.
``sec_processing_sensor`` is the separate backfill driver.
"""

import json
import re
from datetime import UTC, datetime, timedelta

from dagster import (
  DagsterRunStatus,
  DefaultScheduleStatus,
  DefaultSensorStatus,
  RunRequest,
  RunsFilter,
  RunStatusSensorContext,
  SensorEvaluationContext,
  SkipReason,
  run_status_sensor,
  schedule,
  sensor,
)

from robosystems.config import env
from robosystems.dagster.jobs.shared_repository import shared_replicas_refresh_job

from .configs import (
  ERROR_RETRY_BACKOFF_SECONDS,
  ERROR_RETRY_MAX_ATTEMPTS,
  SEC_HISTORICAL_FORM_TYPES,
  SEC_PRIMARY_START_YEAR,
)
from .jobs import (
  SPOT_RUN_TASK_KWARGS,
  published_build_config,
  sec_current_reports_job,
  sec_download_job,
  sec_filing_catalog_job,
  sec_graph_build_job,
  sec_ixbrl_index_job,
  sec_narratives_index_job,
  sec_process_job,
)


def requeue_failed_files(
  session, quarter: str | None = None, graph_id: str = "sec"
) -> int:
  """Move a repository's failed files whose backoff has passed back to pending, a bounded
  number of times: an EDGAR read that was incomplete is retried, never kept.

  ``quarter`` (``YYYY-QN``) limits it to one partition. Commits.
  """
  from robosystems.models.core import SourceFile

  retry_before = datetime.now(UTC) - timedelta(seconds=ERROR_RETRY_BACKOFF_SECONDS)
  query = session.query(SourceFile).filter(
    SourceFile.graph_id == graph_id,
    SourceFile.status == "error",
    SourceFile.attempts < ERROR_RETRY_MAX_ATTEMPTS,
    (SourceFile.last_attempt_at.is_(None))
    | (SourceFile.last_attempt_at < retry_before),
  )
  if quarter is not None:
    query = query.filter(SourceFile.partition_key.like(f"{quarter}_%"))
  requeued = query.update({SourceFile.status: "pending"}, synchronize_session=False)
  session.commit()
  return requeued


@sensor(
  job=sec_process_job,
  minimum_interval_seconds=300,
  default_status=DefaultSensorStatus.STOPPED,
  description="Discover quarters with pending SourceFiles and trigger batch processing runs",
)
def sec_processing_sensor(context: SensorEvaluationContext):
  """Trigger one batch run per quarter with pending SourceFiles.

  The single recovery path for sec_process: a quarter is re-triggered every
  tick while it has pending files and no active run. No run_key, so a quarter
  can be re-triggered after a failure; the active-run check is what prevents
  concurrent runs.
  """

  from sqlalchemy import func

  from robosystems.database import session as SessionLocal
  from robosystems.models.core import SourceFile

  # SourceFile.partition_key is "YYYY-QN_cik_accession".
  quarter_pattern = re.compile(r"^(\d{4}-Q[1-4])_")

  if env.STACK_ENVIRONMENT == "dev":
    yield SkipReason("Skipped in dev - use Dagster UI to trigger sec_process manually")
    return

  session = None
  try:
    session = SessionLocal()

    requeued = requeue_failed_files(session)
    if requeued:
      context.log.info(f"Requeued {requeued} failed SEC files for retry")

    pending_files = (
      session.query(SourceFile.partition_key)
      .filter(
        SourceFile.graph_id == "sec",
        SourceFile.status == "pending",
        SourceFile.partition_key.isnot(None),
      )
      .all()
    )

    quarters_with_pending: set[str] = set()
    for (partition_key,) in pending_files:
      if partition_key:
        match = quarter_pattern.match(partition_key)
        if match:
          quarters_with_pending.add(match.group(1))

    error_count = (
      session.query(func.count(SourceFile.id))
      .filter(SourceFile.graph_id == "sec", SourceFile.status == "error")
      .scalar()
    )

  except Exception as e:
    context.log.error(f"Database query failed: {e}")
    yield SkipReason(f"Database error: {e}")
    return
  finally:
    if session:
      session.close()

  if not quarters_with_pending:
    if error_count > 0:
      yield SkipReason(f"No pending quarters ({error_count} files in error state)")
    else:
      yield SkipReason("No quarters with pending files")
    return

  context.log.info(
    f"Found {len(quarters_with_pending)} quarters with pending files, "
    f"{error_count} total files in error state. "
    f"Quarters: {sorted(quarters_with_pending)}"
  )

  for quarter in sorted(quarters_with_pending):
    active_runs = context.instance.get_runs(
      filters=RunsFilter(
        job_name="sec_process",
        statuses=[DagsterRunStatus.STARTED, DagsterRunStatus.QUEUED],
        tags={"quarter": quarter},
      ),
      limit=1,
    )
    if active_runs:
      context.log.info(f"Skipping {quarter} - already has an active run")
      continue

    # Pre-2024 (historical) quarters process annual reports only.
    partition_year = int(quarter.split("-")[0])
    run_config: dict = {}
    if partition_year < SEC_PRIMARY_START_YEAR:
      run_config = {
        "ops": {
          "sec_processed_filings": {
            "config": {"form_types": SEC_HISTORICAL_FORM_TYPES},
          }
        }
      }
      context.log.info(
        f"Triggering {quarter} for processing (annual-only: {SEC_HISTORICAL_FORM_TYPES})"
      )
    else:
      context.log.info(f"Triggering {quarter} for processing")

    yield RunRequest(
      partition_key=quarter,
      run_config=run_config,
      tags={
        "quarter": quarter,
        "pipeline": "sec",
        "phase": "process",
        # Backfills are the long loads: Spot, over the job's on-demand default.
        # A run retry copies the tag, so it stays on Spot.
        "ecs/run_task_kwargs": json.dumps(SPOT_RUN_TASK_KWARGS),
      },
    )


# The nightly chain. Keep it stopped during backfills.

NIGHTLY_MODE = "incremental"
INTRADAY_MODE = "intraday"
PIPELINE_MODES = (NIGHTLY_MODE, INTRADAY_MODE)

# What the scheduled downloads fetch.
SCHEDULED_FORM_TYPES = ["10-K", "10-Q", "20-F", "40-F", "DEF 14A", "S-1"]

# An intraday pass discovers today and this many days before it, within the
# quarter. That finds a filing dated after the previous day's last pass; what a
# weekend or a quarter's first day puts out of reach is the nightly run's,
# which reads the whole quarter.
INTRADAY_LOOKBACK_DAYS = 2


def _get_quarters_to_scan(now: datetime | None = None) -> list[str]:
  """The one quarter for the nightly download, keyed off Eastern time.

  Pass the schedule's ``scheduled_execution_time``: the last-day-of-quarter
  run (21:00 ET) is already the next day in UTC.
  """
  from robosystems.adapters.sec import get_quarters_to_scan

  return get_quarters_to_scan(now)


@schedule(
  job=sec_download_job,
  cron_schedule="0 21 * * 1-5",
  default_status=DefaultScheduleStatus.STOPPED,
  execution_timezone="America/New_York",
)
def sec_incremental_download_schedule(context):
  """Nightly download of the current quarter, weekdays at 9pm ET."""
  from robosystems.adapters.sec.pipeline.configs import SECDownloadConfig

  quarters = _get_quarters_to_scan(context.scheduled_execution_time)
  context.log.info(f"Incremental download for quarter: {quarters[0]}")

  # Ties together every run descended from this tick.
  batch_id = context.scheduled_execution_time.strftime("%Y%m%d-%H")

  for partition_key in quarters:
    yield RunRequest(
      run_key=f"sec-incremental-{partition_key}-{batch_id}",
      partition_key=partition_key,
      run_config={
        "ops": {
          "sec_raw_filings": {
            "config": SECDownloadConfig(
              skip_existing=True,
              form_types=SCHEDULED_FORM_TYPES,
            ).model_dump(),
          },
        }
      },
      tags={
        "pipeline": "sec",
        "phase": "download",
        "mode": NIGHTLY_MODE,
        "batch_id": batch_id or "",
      },
    )


@schedule(
  job=sec_download_job,
  # After the pre-market filings, in the early afternoon, and after the 17:30
  # ET cut-off for a same-day filing date. The nightly run takes what is later.
  cron_schedule="45 9,13,17 * * 1-5",
  default_status=DefaultScheduleStatus.STOPPED,
  execution_timezone="America/New_York",
)
def sec_intraday_download_schedule(context):
  """Same-day pickup of new filings: download → process → filer catalog.

  Tagged ``mode=intraday``, which the chain sensor ends at the catalog: no
  graph is built. The download
  reads only its look-back, so it refreshes the filers of those days rather
  than every filer of the quarter.
  """
  from robosystems.adapters.sec.pipeline.configs import SECDownloadConfig

  quarters = _get_quarters_to_scan(context.scheduled_execution_time)
  batch_id = context.scheduled_execution_time.strftime("%Y%m%d-%H%M")

  for partition_key in quarters:
    yield RunRequest(
      run_key=f"sec-intraday-{partition_key}-{batch_id}",
      partition_key=partition_key,
      run_config={
        "ops": {
          "sec_raw_filings": {
            "config": SECDownloadConfig(
              skip_existing=True,
              form_types=SCHEDULED_FORM_TYPES,
              since_days=INTRADAY_LOOKBACK_DAYS,
            ).model_dump(),
          },
        }
      },
      tags={
        "pipeline": "sec",
        "phase": "download",
        "mode": INTRADAY_MODE,
        "batch_id": batch_id,
      },
    )


def _request_graph_build(
  context: RunStatusSensorContext, partition_key: str, batch_id: str | None
):
  """The nightly build of the whole sec graph, unless one is on its way.

  Only another nightly build stands in for this one: a trial, or a build of
  another graph, launched by hand does not, and the ``graph_build`` run-queue
  limit runs them one after the other.
  """
  active_runs = context.instance.get_runs(
    filters=RunsFilter(
      job_name="sec_graph_build",
      # A build already under way read the filings before this night's were
      # there, so only one still waiting to start covers them.
      statuses=[DagsterRunStatus.QUEUED],
      tags={"mode": NIGHTLY_MODE},
    ),
    limit=1,
  )
  if active_runs:
    context.log.info(
      f"Graph build already queued (run_id={active_runs[0].run_id}), skipping"
    )
    return
  yield RunRequest(
    run_key=f"sec-graph-build-chain-{partition_key}-{context.dagster_run.run_id[:8]}",
    job_name="sec_graph_build",
    run_config=published_build_config(),
    # No `quarter` tag: its run-queue limit would hold every process run of the
    # quarter behind hours of build.
    tags={
      "pipeline": "sec",
      "phase": "graph_build",
      "mode": NIGHTLY_MODE,
      "batch_id": batch_id or "",
    },
  )


def _request_partition_readers(
  context: RunStatusSensorContext, partition_key: str, mode: str, batch_id: str | None
):
  """The runs that read one partition's processed filings: the filer catalog,
  and on the nightly chain the two text indexes, where the deployment runs the
  OpenSearch they write to."""
  readers = {"sec_catalog": ("sec_filing_catalog", "catalog")}
  if mode == NIGHTLY_MODE and env.OPENSEARCH_ENABLED:
    readers["sec_narratives_index"] = ("sec_narratives_indexed", "text_index")
    readers["sec_ixbrl_index"] = ("sec_ixbrl_disclosures_indexed", "text_index")
  for job_name, (asset_name, phase) in readers.items():
    active_runs = context.instance.get_runs(
      filters=RunsFilter(
        job_name=job_name,
        statuses=[DagsterRunStatus.STARTED, DagsterRunStatus.QUEUED],
      ),
      limit=1,
    )
    if active_runs:
      context.log.info(
        f"{job_name} already running (run_id={active_runs[0].run_id}), skipping"
      )
      continue
    yield RunRequest(
      run_key=f"{job_name}-chain-{partition_key}-{context.dagster_run.run_id[:8]}",
      job_name=job_name,
      partition_key=partition_key,
      run_config={"ops": {asset_name: {"config": {"graph_id": "sec"}}}},
      tags={
        "pipeline": "sec",
        "phase": phase,
        "mode": mode,
        "batch_id": batch_id or "",
      },
    )


@run_status_sensor(
  run_status=DagsterRunStatus.SUCCESS,
  monitored_jobs=[sec_download_job, sec_process_job],
  request_jobs=[
    sec_process_job,
    sec_graph_build_job,
    sec_narratives_index_job,
    sec_ixbrl_index_job,
    sec_filing_catalog_job,
  ],
  default_status=DefaultSensorStatus.STOPPED,
  minimum_interval_seconds=60,
  description=(
    "Chain: download → process (batched) → graph build, text indexes and filer "
    "catalog on the nightly run, → filer catalog alone on an intraday one."
  ),
)
def sec_incremental_pipeline_sensor(context: RunStatusSensorContext):
  """Chain download → process batches → what reads the processed filings.

  After a download, or a process batch that leaves files pending in its
  partition, trigger the next batch. Once the partition is drained, a nightly
  chain starts the graph build, the text indexes and the filer catalog side by
  side; an intraday chain ends at the catalog, leaving the graph to the night.
  """

  from robosystems.database import session as SessionLocal
  from robosystems.models.core import SourceFile

  if env.STACK_ENVIRONMENT == "dev":
    context.log.info("Skipping chain sensor in dev environment")
    return

  dagster_run = context.dagster_run

  run_tags = dagster_run.tags or {}
  mode = run_tags.get("mode")
  if mode not in PIPELINE_MODES:
    context.log.info("Skipping - not a nightly or intraday pipeline run")
    return

  partition_key = dagster_run.tags.get("dagster/partition")
  if not partition_key:
    context.log.warning("No partition key found on completed run")
    return

  batch_id = run_tags.get("batch_id")

  if dagster_run.job_name == "sec_process":
    session = None
    try:
      session = SessionLocal()
      # This partition's alone: files another one was left with by a failed run
      # are drained by nothing here, and waiting on them would end the chain.
      pending_in_partition = (
        session.query(SourceFile)
        .filter(
          SourceFile.graph_id == "sec",
          SourceFile.status == "pending",
          SourceFile.partition_key.startswith(f"{partition_key}_", autoescape=True),
        )
        .count()
      )

    except Exception as e:
      context.log.error(f"Database query failed: {e}")
      return
    finally:
      if session:
        session.close()

    if pending_in_partition > 0:
      context.log.info(
        f"Process batch completed for {partition_key}, "
        f"{pending_in_partition} files still pending, triggering next batch"
      )
    else:
      context.log.info(f"{partition_key} fully processed")
      if mode == NIGHTLY_MODE:
        yield from _request_graph_build(context, partition_key, batch_id)
      yield from _request_partition_readers(context, partition_key, mode, batch_id)
      return
  elif mode == INTRADAY_MODE:
    # Most intraday passes find little or nothing. With nothing pending there
    # is nothing to process and no reason to rewrite the catalog; failed files
    # are left to the nightly chain's retry so a bad day does not spend their
    # attempts.
    session = None
    pending = None
    try:
      session = SessionLocal()
      pending = (
        session.query(SourceFile)
        .filter(
          SourceFile.graph_id == "sec",
          SourceFile.status == "pending",
          SourceFile.partition_key.startswith(f"{partition_key}_", autoescape=True),
        )
        .count()
      )
    except Exception as e:
      context.log.error(f"Pending-file count failed, processing anyway: {e}")
    finally:
      if session:
        session.close()
    if pending == 0:
      context.log.info(f"Intraday download found nothing new for {partition_key}")
      return
    context.log.info(
      f"Intraday download completed for {partition_key}, triggering processing"
    )
  else:
    context.log.info(f"Download completed for {partition_key}, triggering processing")
    # The nightly chain's retry: the backfill sensor that also requeues is
    # stopped in steady state, and nothing else moves a failed file back.
    session = None
    try:
      session = SessionLocal()
      requeued = requeue_failed_files(session, quarter=partition_key)
      if requeued:
        context.log.info(f"Requeued {requeued} failed SEC files in {partition_key}")
    except Exception as e:
      context.log.error(f"Requeue of failed SEC files failed: {e}")
    finally:
      if session:
        session.close()

  # A run of the other mode does not stand in for this chain's: its success
  # would end at the wrong place (an intraday run builds no graph). The
  # `quarter` run-queue limit holds this one behind it, and by then it finds
  # the quarter drained.
  active_runs = context.instance.get_runs(
    filters=RunsFilter(
      job_name="sec_process",
      statuses=[DagsterRunStatus.STARTED, DagsterRunStatus.QUEUED],
      tags={"dagster/partition": partition_key, "mode": mode},
    ),
    limit=1,
  )
  if active_runs:
    context.log.info(f"Process job already running for {partition_key}, skipping")
    return

  yield RunRequest(
    run_key=f"sec-process-chain-{partition_key}-{dagster_run.run_id[:8]}",
    job_name="sec_process",
    partition_key=partition_key,
    tags={
      "pipeline": "sec",
      "phase": "process",
      "mode": mode,
      "quarter": partition_key,
      "batch_id": batch_id or "",
    },
  )


# The nightly 8-K pass looks back a week, which covers a weekend and a missed
# night; a zip already captured is not fetched again. An intraday pass reads
# today and the two days before.
CURRENT_REPORTS_NIGHTLY_LOOKBACK_DAYS = 7
CURRENT_REPORTS_INTRADAY_LOOKBACK_DAYS = 2


@run_status_sensor(
  run_status=DagsterRunStatus.SUCCESS,
  monitored_jobs=[sec_download_job],
  request_job=sec_current_reports_job,
  default_status=DefaultSensorStatus.STOPPED,
  minimum_interval_seconds=60,
  description="Chain: download → 8-K earnings releases",
)
def sec_current_reports_sensor(context: RunStatusSensorContext):
  """After the nightly XBRL download, capture the week's 8-K earnings
  releases.

  Chained off the download rather than scheduled beside it so the two EDGAR
  pulls run one after the other (the ``edgar`` run-queue limit holds that for
  manual launches too).
  """
  if env.STACK_ENVIRONMENT == "dev":
    context.log.info("Skipping chain sensor in dev environment")
    return

  dagster_run = context.dagster_run
  run_tags = dagster_run.tags or {}
  if run_tags.get("mode") != "incremental":
    context.log.info("Skipping - not an incremental pipeline run")
    return

  partition_key = run_tags.get("dagster/partition")
  if not partition_key:
    context.log.warning("No partition key found on completed run")
    return

  job_name, phase = "sec_current_reports_capture", "current_reports"
  run_config = {
    "ops": {
      "sec_current_reports": {
        "config": {"since_days": CURRENT_REPORTS_NIGHTLY_LOOKBACK_DAYS}
      }
    }
  }

  # An intraday capture in the queue does not stand in for this one: it reads
  # two days back, and this is the pass that covers a weekend or a missed
  # night. The `edgar` run-queue limit runs them one after the other.
  active_runs = context.instance.get_runs(
    filters=RunsFilter(
      job_name=job_name,
      statuses=[DagsterRunStatus.STARTED, DagsterRunStatus.QUEUED],
      tags={"mode": NIGHTLY_MODE},
    ),
    limit=1,
  )
  if active_runs:
    context.log.info(f"{job_name} already running, skipping")
    return

  yield RunRequest(
    run_key=f"sec-{phase}-chain-{partition_key}-{dagster_run.run_id[:8]}",
    job_name=job_name,
    partition_key=partition_key,
    run_config=run_config,
    tags={
      "pipeline": "sec",
      "phase": phase,
      "mode": "incremental",
      "batch_id": run_tags.get("batch_id", ""),
    },
  )


@schedule(
  job=sec_current_reports_job,
  # EDGAR accepts filings from 06:00 to 22:00 ET on business days. The last
  # tick is 20:30: from 21:00 the nightly download holds the `edgar` slot and
  # its own week-long capture follows it.
  cron_schedule="*/30 6-20 * * 1-5",
  default_status=DefaultScheduleStatus.STOPPED,
  execution_timezone="America/New_York",
)
def sec_current_reports_intraday_schedule(context):
  """8-K earnings releases through the day, every half hour until the
  nightly chain takes over.

  A run pages the 8-Ks of its look-back and reads the manifest of each one it
  wants, then fetches and lists only what is new: most ticks fetch nothing
  from EDGAR but those pages. The ``edgar`` run-queue limit holds one behind a
  download in flight; a tick that finds a capture still queued or running is
  skipped rather than stacked behind it.
  """
  job_name = "sec_current_reports_capture"
  active_runs = context.instance.get_runs(
    filters=RunsFilter(
      job_name=job_name,
      statuses=[DagsterRunStatus.STARTED, DagsterRunStatus.QUEUED],
    ),
    limit=1,
  )
  if active_runs:
    yield SkipReason(f"{job_name} is still queued or running")
    return

  partition_key = _get_quarters_to_scan(context.scheduled_execution_time)[0]
  batch_id = context.scheduled_execution_time.strftime("%Y%m%d-%H%M")
  yield RunRequest(
    run_key=f"sec-current-reports-intraday-{partition_key}-{batch_id}",
    partition_key=partition_key,
    run_config={
      "ops": {
        "sec_current_reports": {
          "config": {"since_days": CURRENT_REPORTS_INTRADAY_LOOKBACK_DAYS}
        }
      }
    },
    tags={
      "pipeline": "sec",
      "phase": "current_reports",
      "mode": INTRADAY_MODE,
      "batch_id": batch_id,
    },
  )


@run_status_sensor(
  run_status=DagsterRunStatus.SUCCESS,
  monitored_jobs=[sec_graph_build_job],
  request_job=shared_replicas_refresh_job,
  default_status=DefaultSensorStatus.STOPPED,
  minimum_interval_seconds=60,
  description="Chain: nightly graph build → replica refresh",
)
def sec_graph_refresh_sensor(context: RunStatusSensorContext):
  """Have the replicas boot from the graph file the nightly build published.

  A build launched by hand carries no ``mode`` and refreshes nothing: a trial
  leaves the published file alone, and one that replaced it is put in service
  by running shared_replicas_refresh.
  """
  if env.STACK_ENVIRONMENT == "dev":
    context.log.info("Skipping chain sensor in dev environment")
    return

  dagster_run = context.dagster_run
  run_tags = dagster_run.tags or {}
  if run_tags.get("mode") != NIGHTLY_MODE:
    context.log.info("Skipping - not a nightly pipeline run")
    return

  active_runs = context.instance.get_runs(
    filters=RunsFilter(
      job_name="shared_replicas_refresh",
      statuses=[DagsterRunStatus.STARTED, DagsterRunStatus.QUEUED],
    ),
    limit=1,
  )
  if active_runs:
    context.log.info(
      f"Replica refresh already running (run_id={active_runs[0].run_id}), skipping"
    )
    return

  yield RunRequest(
    run_key=f"sec-replica-refresh-chain-{dagster_run.run_id[:8]}",
    tags={
      "pipeline": "sec",
      "phase": "replica_refresh",
      "mode": NIGHTLY_MODE,
      "batch_id": run_tags.get("batch_id", ""),
    },
  )
