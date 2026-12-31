"""Where a shared repository's files are published, and the R2 snapshot.

S3 holds the .lbdb the replica fleet pulls on boot and the .duckdb it was built
from, both written by the repository's own build asset; R2 holds a compressed
copy of that .lbdb for subscriber downloads (zero egress).
"""

import json
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from dagster import AssetExecutionContext, MaterializeResult

from robosystems.config import env
from robosystems.config.storage.graph import (
  GRAPH_DB_SUFFIX,
  get_r2_download_key,
  get_shared_repo_database_key,
)

# Written beside the R2 archive: the snapshot's counts, read by the HF publish.
SNAPSHOT_STATS_EXTENSION = ".stats.json"

R2_ZSTD_LEVEL = 15
R2_MULTIPART_CHUNKSIZE = 100 * 1024 * 1024  # 100 MB
R2_MAX_CONCURRENCY = 8


# Repositories we build and publish that are not in the shared repository
# registry, so nobody can subscribe to them. Their R2 copy gets no backup
# record, which is what would list it as a subscriber download.
UNREGISTERED_REPOSITORIES = frozenset({"esef"})


def _validate_shared_graph_id(graph_id: str) -> None:
  """Raise ValueError if graph_id is not a shared repository or subgraph of one."""
  from robosystems.middleware.graph.utils import MultiTenantUtils
  from robosystems.middleware.graph.utils.subgraph import parse_subgraph_id

  if graph_id in UNREGISTERED_REPOSITORIES:
    return
  if MultiTenantUtils.is_shared_repository(graph_id):
    return
  subgraph_info = parse_subgraph_id(graph_id)
  if not subgraph_info or not MultiTenantUtils.is_shared_repository(
    subgraph_info.parent_graph_id
  ):
    raise ValueError(f"{graph_id} is not a shared repository or subgraph of one")


def _build_duckdb_s3_destination(graph_id: str) -> dict[str, str]:
  """Build S3 bucket/key/uri for a DuckDB staging database."""
  import boto3

  sts = boto3.client("sts", region_name=env.AWS_REGION)
  account_id = sts.get_caller_identity()["Account"]
  bucket = f"robosystems-{account_id}-user-{env.ENVIRONMENT}"
  s3_key = get_shared_repo_database_key(graph_id, ".duckdb")
  s3_uri = f"s3://{bucket}/{s3_key}"
  return {"bucket": bucket, "s3_key": s3_key, "s3_uri": s3_uri}


def _build_s3_destination(graph_id: str) -> dict[str, str]:
  """Build S3 bucket/key/uri for a shared repository."""
  import boto3

  sts = boto3.client("sts", region_name=env.AWS_REGION)
  account_id = sts.get_caller_identity()["Account"]
  bucket = f"robosystems-{account_id}-user-{env.ENVIRONMENT}"
  s3_key = get_shared_repo_database_key(graph_id, GRAPH_DB_SUFFIX)
  s3_uri = f"s3://{bucket}/{s3_key}"
  return {"bucket": bucket, "s3_key": s3_key, "s3_uri": s3_uri}


# =============================================================================
# R2 Publish Helpers (zero-egress subscriber downloads)
# =============================================================================


def compress_for_download(database: Path) -> Path:
  """Compress a database file with zstd, beside it; the archive's path.

  Level 15: at this file's ~2.2x compressibility, higher levels cost about as
  much compute as they save in transfer. The --long window stays at 128MB so
  subscribers can decompress with a plain ``zstd -d``.
  """
  archive = database.with_name(f"{database.name}.zst")
  try:
    subprocess.run(
      [
        "zstd",
        "-T0",
        "--long",
        f"-{R2_ZSTD_LEVEL}",
        "--force",
        str(database),
        "-o",
        str(archive),
      ],
      check=True,
      capture_output=True,
      text=True,
    )
  except subprocess.CalledProcessError as e:
    raise RuntimeError(f"zstd could not compress {database.name}: {e.stderr}") from e
  return archive


def publish_to_r2(
  context: AssetExecutionContext,
  graph_id: str,
  archive: Path,
  original_size: int,
  db_resource,
  stats: dict[str, Any] | None = None,
) -> MaterializeResult:
  """Upload a shared repository's compressed .lbdb to R2 for subscriber downloads.

  Creates/updates a GraphBackup record (via ``db_resource``) so the file appears
  in the backup list and can be downloaded via presigned URL with zero egress
  fees. An unregistered repository has no subscribers and gets no record.

  ``original_size`` is the size of the file ``archive`` was made from. ``stats``,
  counted from that file by the caller, is written beside the archive only once
  the upload has succeeded, paired to it by size.
  """
  import boto3
  from boto3.s3.transfer import TransferConfig

  _validate_shared_graph_id(graph_id)

  r2_info = _build_r2_destination(graph_id)
  bucket = r2_info["bucket"]
  r2_key = r2_info["r2_key"]
  r2_uri = r2_info["r2_uri"]
  r2_config = env.get_r2_config()
  if not r2_config:
    raise RuntimeError("R2 not configured: set R2_ENDPOINT_URL and R2 credentials")

  context.log.info(f"Uploading to {r2_uri}")
  r2_client = boto3.client("s3", **r2_config)
  archive_size = archive.stat().st_size
  r2_client.upload_file(
    str(archive),
    bucket,
    r2_key,
    Config=TransferConfig(
      multipart_chunksize=R2_MULTIPART_CHUNKSIZE,
      multipart_threshold=R2_MULTIPART_CHUNKSIZE,
      max_concurrency=R2_MAX_CONCURRENCY,
    ),
    ExtraArgs={
      "Metadata": {
        "backup_type": "r2_download",
        "created_at": datetime.now(UTC).isoformat(),
        "original_size": str(original_size),
        "compression": "zstd",
        "compression_level": str(R2_ZSTD_LEVEL),
      },
    },
  )
  head = r2_client.head_object(Bucket=bucket, Key=r2_key)
  compressed_size = int(head["ContentLength"])
  if compressed_size != archive_size:
    raise RuntimeError(
      f"{r2_uri} holds {compressed_size} bytes of {archive_size} uploaded"
    )
  last_modified = head["LastModified"]
  compression_ratio = compressed_size / max(original_size, 1)

  context.log.info(
    f"Database published to R2: {r2_uri} "
    f"(original: {original_size / (1024**3):.2f}GB, "
    f"compressed: {compressed_size / (1024**3):.2f}GB, "
    f"ratio: {compression_ratio:.1%}, modified: {last_modified})"
  )

  if graph_id not in UNREGISTERED_REPOSITORIES:
    _upsert_r2_backup_record(
      graph_id=graph_id,
      bucket=bucket,
      key=r2_key,
      original_size=original_size,
      compressed_size=compressed_size,
      backup_type="r2_download",
      db_resource=db_resource,
      dagster_run_id=context.run_id,
    )

  stats_key = None
  if stats is not None:
    stats_key = get_r2_download_key(graph_id, SNAPSHOT_STATS_EXTENSION)
    r2_client.put_object(
      Bucket=bucket,
      Key=stats_key,
      Body=json.dumps(
        {
          "graph_id": graph_id,
          "archive_key": r2_key,
          "compressed_size_bytes": compressed_size,
          "original_size_bytes": original_size,
          "snapshot_at": last_modified.isoformat(),
          "stats": stats,
        },
        indent=2,
      ),
      ContentType="application/json",
    )
    context.log.info(f"Snapshot stats written to r2://{bucket}/{stats_key}")

  return MaterializeResult(
    metadata={
      "r2_uri": r2_uri,
      "stats_key": stats_key or "",
      "r2_bucket": bucket,
      "r2_key": r2_key,
      # As text: files this size are past what an integer metadata entry holds.
      "original_size_bytes": str(original_size),
      "compressed_size_bytes": str(compressed_size),
      "compression_ratio": round(compression_ratio, 3),
      "file_size_gb": round(compressed_size / (1024**3), 2),
      "last_modified": last_modified.isoformat(),
      "graph_id": graph_id,
      "published_at": datetime.now(UTC).isoformat(),
    }
  )


def _build_r2_destination(graph_id: str) -> dict[str, str]:
  """Build R2 bucket/key/uri for a subscriber download."""
  bucket = env.R2_BUCKET_NAME
  if not bucket:
    raise RuntimeError("R2_BUCKET_NAME not configured")
  r2_key = get_r2_download_key(graph_id, f"{GRAPH_DB_SUFFIX}.zst")
  r2_uri = f"r2://{bucket}/{r2_key}"
  return {"bucket": bucket, "r2_key": r2_key, "r2_uri": r2_uri}


def _upsert_r2_backup_record(
  graph_id: str,
  bucket: str,
  key: str,
  original_size: int,
  compressed_size: int,
  backup_type: str,
  db_resource,
  dagster_run_id: str = "",
) -> None:
  """Create or update a GraphBackup record for an R2 download.

  Uses a fixed R2 key (overwritten each publish), so we update the existing
  record if one exists rather than creating a new one each time.
  """
  from robosystems.middleware.graph.utils import MultiTenantUtils
  from robosystems.models.core.graph.graph_backup import GraphBackup

  database_name = MultiTenantUtils.get_database_name(graph_id)
  now = datetime.now(UTC)

  with db_resource.get_session() as session:
    existing = GraphBackup.get_latest_successful(graph_id, backup_type, session)

    if existing:
      existing.completed_at = now
      existing.original_size_bytes = original_size
      existing.compressed_size_bytes = compressed_size
      existing.s3_bucket = bucket
      existing.s3_key = key
      existing.backup_metadata = {
        "storage": "r2",
        "format": "zstd",
        "dagster_run_id": dagster_run_id,
      }
      existing.updated_at = now
      session.commit()
    else:
      backup = GraphBackup.create(
        graph_id=graph_id,
        database_name=database_name,
        backup_type=backup_type,
        s3_bucket=bucket,
        s3_key=key,
        session=session,
        compression_enabled=True,
        encryption_enabled=False,
      )
      backup.complete_backup(
        session=session,
        original_size=original_size,
        compressed_size=compressed_size,
        checksum="",
        metadata={
          "storage": "r2",
          "format": "zstd",
          "dagster_run_id": dagster_run_id,
        },
      )
