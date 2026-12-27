"""esef_raw_filings: download a quarter's report packages to S3.

Reads the index snapshot (esef_filing_index), never the index's listing. Each
package is fetched once, checked against the SHA-256 the index publishes, and
stored with the index's account of it beside it.
"""

import json
import tempfile
from pathlib import Path
from typing import Any

from dagster import (
  AssetExecutionContext,
  BackfillPolicy,
  MaterializeResult,
  asset,
)

from robosystems.adapters.esef import ESEF_GRAPH_ID
from robosystems.config import env
from robosystems.config.storage.shared import DataSourceType, get_raw_key
from robosystems.dagster.resources import DatabaseResource, S3Resource
from robosystems.models.core import Graph, SourceFile

from .configs import ESEFDownloadConfig, esef_quarter_partitions
from .index import index_client, load_snapshot

FILE_TYPE = "xbrl_filing"


def get_package_key(quarter: str, lei: str, fxo_id: str) -> str:
  """Raw key of one filing's package, under the year the index added it."""
  return get_raw_key(DataSourceType.ESEF, f"year={quarter[:4]}", lei, f"{fxo_id}.zip")


def get_index_record_key(quarter: str, lei: str, fxo_id: str) -> str:
  """Raw key of the index's account of one filing, beside its package."""
  return get_raw_key(DataSourceType.ESEF, f"year={quarter[:4]}", lei, f"{fxo_id}.json")


def get_partition_key(quarter: str, lei: str, fxo_id: str) -> str:
  """The SourceFile partition key. The quarter prefix is what a processing
  run selects by; neither an LEI nor an index id contains an underscore."""
  return f"{quarter}_{lei}_{fxo_id}"


def select_filings(
  snapshot: dict[str, Any], quarter: str, leis: list[str] | None = None
) -> list[dict[str, Any]]:
  """The quarter's filings to mirror: one per distinct package, oldest first."""
  wanted = {lei.upper() for lei in leis or []}
  rows = [
    row
    for row in snapshot.get("filings", {}).values()
    if row.get("quarter") == quarter
    and not row.get("duplicate_of")
    and (not wanted or row["lei"] in wanted)
  ]
  return sorted(rows, key=lambda row: (row.get("date_added") or "", row["fxo_id"]))


def _filing_record(row: dict[str, Any]) -> Any:
  """A snapshot row as the xbrlkit record its download takes."""
  from xbrlkit.filings_org.client import EntityRecord, FilingRecord

  return FilingRecord(
    fxo_id=row["fxo_id"],
    country=row.get("country") or "",
    period_end=row.get("period_end") or "",
    package_url=row.get("package_url") or "",
    report_url=row.get("report_url") or "",
    json_url=row.get("json_url") or "",
    entity=EntityRecord(identifier=row["lei"], name=row.get("name") or ""),
    sha256=row.get("sha256") or "",
    published=row.get("published") or "",
    date_added=row.get("date_added") or "",
  )


def _held_size(s3_client: Any, bucket: str, key: str) -> int | None:
  """The stored package's size, or ``None`` when the bucket does not hold it.

  Only a missing key means "not held". A throttled or refused request is an
  error: reading it as absence would download the package again over a copy
  that is already there.
  """
  from botocore.exceptions import ClientError

  try:
    head = s3_client.head_object(Bucket=bucket, Key=key)
  except ClientError as exc:
    if exc.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
      return None
    raise
  return int(head.get("ContentLength") or 0)


def mirror_filing(
  row: dict[str, Any],
  quarter: str,
  *,
  s3_client: Any,
  bucket: str,
  client: Any,
  skip_existing: bool = True,
) -> dict[str, Any]:
  """Store one filing's package and index record, and return its SourceFile
  fields with ``fetched`` saying whether the package was downloaded now.

  A package already in the bucket is not fetched again; it still returns its
  fields, so a lost SourceFile row is recreated.
  """
  from xbrlkit.filings_org import download_filing

  key = get_package_key(quarter, row["lei"], row["fxo_id"])
  fields = {
    "storage_key": key,
    "source_id": row["fxo_id"],
    "partition_key": get_partition_key(quarter, row["lei"], row["fxo_id"]),
  }
  if skip_existing:
    held = _held_size(s3_client, bucket, key)
    if held is not None:
      return {**fields, "file_size_bytes": held, "fetched": False}

  with tempfile.TemporaryDirectory(prefix="esef-") as tmp:
    package = download_filing(client, _filing_record(row), Path(tmp))
    data = package.read_bytes()
  # The index record first: a package is never in the bucket without the
  # account of it that the process stage reads.
  s3_client.put_object(
    Bucket=bucket,
    Key=get_index_record_key(quarter, row["lei"], row["fxo_id"]),
    Body=json.dumps(row, sort_keys=True).encode(),
    ContentType="application/json",
  )
  s3_client.put_object(Bucket=bucket, Key=key, Body=data, ContentType="application/zip")
  return {**fields, "file_size_bytes": len(data), "fetched": True}


@asset(
  group_name="esef_pipeline",
  description="Download ESEF report packages from filings.xbrl.org to S3",
  kinds={"download"},
  partitions_def=esef_quarter_partitions,
  deps=["esef_filing_index"],
  metadata={"pipeline": "esef", "graph_id": ESEF_GRAPH_ID, "stage": "download"},
  backfill_policy=BackfillPolicy.single_run(),
)
def esef_raw_filings(
  context: AssetExecutionContext,
  config: ESEFDownloadConfig,
  s3: S3Resource,
  db: DatabaseResource,
) -> MaterializeResult:
  """Download the packages the index added in one quarter and register them
  as SourceFiles. One quarter per run."""
  partition_keys = context.partition_keys
  if len(partition_keys) > 1:
    raise ValueError(
      "Multi-partition backfill not supported. Please select one quarter at a "
      f"time. Selected: {partition_keys}"
    )
  quarter = partition_keys[0]
  bucket = env.SHARED_RAW_BUCKET

  snapshot = load_snapshot(s3.client, bucket)
  if not snapshot.get("filings"):
    raise ValueError(
      "The index snapshot is empty: run esef_filing_index before a download."
    )
  rows = select_filings(snapshot, quarter, config.leis)
  if config.max_filings and len(rows) > config.max_filings:
    context.log.info(f"Limiting to {config.max_filings} of {len(rows)} filings")
    rows = rows[: config.max_filings]
  context.log.info(f"{quarter}: {len(rows)} packages to mirror")

  if config.dry_run:
    for row in rows[:10]:
      context.log.info(f"  - {row['fxo_id']} ({row.get('name')})")
    return MaterializeResult(
      metadata={"quarter": quarter, "filings_found": len(rows), "dry_run": True}
    )

  client = index_client()
  records: list[dict[str, Any]] = []
  downloaded = cached = failed = 0
  failures: list[str] = []
  for row in rows:
    try:
      record = mirror_filing(
        row,
        quarter,
        s3_client=s3.client,
        bucket=bucket,
        client=client,
        skip_existing=config.skip_existing,
      )
    except Exception as exc:
      # One filing the index cannot serve does not end the quarter; it has no
      # SourceFile, so the next run tries it again.
      failed += 1
      failures.append(row["fxo_id"])
      context.log.warning(f"{row['fxo_id']}: {type(exc).__name__}: {exc}")
      continue
    downloaded += record["fetched"]
    cached += not record["fetched"]
    records.append(record)
    if (downloaded + cached) % 100 == 0:
      context.log.info(f"  {downloaded} downloaded, {cached} already held")

  created = existed = 0
  if records:
    with db.get_session() as session:
      # SourceFile has an FK to graphs.
      Graph.find_or_create_repository(
        graph_id=ESEF_GRAPH_ID,
        graph_name="ESEF Annual Financial Reports",
        repository_type=ESEF_GRAPH_ID,
        session=session,
        data_source_type="xbrl_filings_index",
        data_source_url="https://filings.xbrl.org",
        sync_frequency="daily",
      )
      for record in records:
        _, was_created = SourceFile.get_or_create(
          graph_id=ESEF_GRAPH_ID,
          storage_key=record["storage_key"],
          file_type=FILE_TYPE,
          session=session,
          file_size_bytes=record.get("file_size_bytes"),
          source_id=record["source_id"],
          partition_key=record["partition_key"],
          commit=False,
        )
        created += was_created
        existed += not was_created
      session.commit()

  context.log.info(
    f"{quarter}: {downloaded} downloaded, {cached} already held, {failed} failed; "
    f"SourceFiles {created} created, {existed} existed"
  )
  return MaterializeResult(
    metadata={
      "quarter": quarter,
      "filings_found": len(rows),
      "filings_downloaded": downloaded,
      "filings_cached": cached,
      "errors": failed,
      "failed_filings": ", ".join(failures[:20]),
      "source_files_created": created,
      "source_files_existed": existed,
      "dry_run": False,
    }
  )
