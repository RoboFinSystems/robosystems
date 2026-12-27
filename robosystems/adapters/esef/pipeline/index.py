"""esef_filing_index: a snapshot of the filings.xbrl.org index, kept in S3.

The index is slow, so the pipeline asks it what exists once and keeps the
answer. Each walk reads what the index added since the last complete walk and
merges it into the snapshot; the download stage reads the snapshot and never
lists the index itself.
"""

import json
import re
from datetime import UTC, date, datetime, timedelta
from typing import Any

from dagster import AssetExecutionContext, MaterializeResult, asset

from robosystems.adapters.esef import ESEF_GRAPH_ID
from robosystems.config import env
from robosystems.config.storage.shared import DataSourceType, get_raw_key
from robosystems.dagster.resources import S3Resource

from .configs import ESEFIndexConfig

SNAPSHOT_VERSION = 1

_LEI = re.compile(r"^[A-Z0-9]{20}$")

# Why an index entry is left out of the mirror.
NOT_LEI = "not_lei"  # a national identifier, not an LEI (Ukraine's regime)
NO_PACKAGE = "no_package"  # a bare report that needs its taxonomy from the network
EXCLUDED_COUNTRY = "excluded_country"

# Ukraine's filings sit in the index under a national regime, not ESEF. They
# carry no LEI and no package, and are left out by country as well so that a
# change in how the index lists them cannot bring them in.
EXCLUDED_COUNTRIES = frozenset({"UA"})


def get_index_snapshot_key() -> str:
  return get_raw_key(DataSourceType.ESEF, "index", "filings.json")


def quarter_of(timestamp: str) -> str | None:
  """The ``YYYY-QN`` an index timestamp (``2026-12-17 19:12:08…``) falls in."""
  try:
    day = date.fromisoformat(timestamp.strip()[:10])
  except ValueError:
    return None
  return f"{day.year}-Q{(day.month - 1) // 3 + 1}"


def exclusion_reason(lei: str, country: str, package_url: str) -> str | None:
  """Why an entry is not mirrored, or ``None`` when it is."""
  if country.upper() in EXCLUDED_COUNTRIES:
    return EXCLUDED_COUNTRY
  if not _LEI.match(lei.upper()):
    return NOT_LEI
  if not package_url:
    return NO_PACKAGE
  return None


def snapshot_row(record: Any) -> dict[str, Any]:
  """One index entry (xbrlkit's ``FilingRecord``) as the snapshot keeps it."""
  lei = record.entity_identifier
  return {
    "fxo_id": record.fxo_id,
    "lei": lei,
    "name": record.entity.name if record.entity else "",
    "country": record.country,
    "period_end": record.period_end,
    "published": record.published,
    "date_added": record.date_added,
    "processed": record.processed,
    "quarter": quarter_of(record.date_added),
    "sha256": record.sha256.lower(),
    "package_url": record.package_url,
    "report_url": record.report_url,
    "json_url": record.json_url,
    "error_count": record.error_count,
    "warning_count": record.warning_count,
    "inconsistency_count": record.inconsistency_count,
  }


def mark_duplicates(filings: dict[str, dict[str, Any]]) -> int:
  """Set ``duplicate_of`` on every entry whose package another entry already
  holds, and return how many there are.

  The index lists one report once per authority it was submitted to, with the
  same package and so the same SHA-256. The copy the index added first is the
  one kept; a tie goes to the lower id, so the choice does not depend on the
  order the entries were read in.
  """
  first: dict[str, str] = {}
  ordered = sorted(
    filings.values(), key=lambda row: (row.get("date_added") or "", row["fxo_id"])
  )
  duplicates = 0
  for row in ordered:
    digest = row.get("sha256") or ""
    keeper = first.setdefault(digest, row["fxo_id"]) if digest else row["fxo_id"]
    row["duplicate_of"] = None if keeper == row["fxo_id"] else keeper
    duplicates += row["duplicate_of"] is not None
  return duplicates


def walk_cursor(newest_date_added: str | None) -> str | None:
  """Where the next walk stops: the day before the newest entry already held.

  The index's timestamps are compared as text, and two entries can share one.
  Stopping a day early reads a few entries twice, which the merge ignores,
  and misses none.
  """
  if not newest_date_added:
    return None
  try:
    day = date.fromisoformat(newest_date_added[:10])
  except ValueError:
    return None
  return (day - timedelta(days=1)).isoformat()


def empty_snapshot() -> dict[str, Any]:
  return {
    "version": SNAPSHOT_VERSION,
    "graph_id": ESEF_GRAPH_ID,
    "walked_at": None,
    "newest_date_added": None,
    "excluded": {},
    "filings": {},
  }


def merge_walk(
  snapshot: dict[str, Any],
  records: list[Any],
  *,
  advances_cursor: bool,
  walked_at: str,
) -> dict[str, int]:
  """Merge one walk's entries into the snapshot, in place.

  An entry already held is replaced by the index's current account of it. An
  entry that is not mirrored is kept by id with the reason, so the counts stay
  exact however often an entry is read. The cursor moves only for a walk that
  covered the whole index.
  """
  filings: dict[str, dict[str, Any]] = snapshot["filings"]
  excluded: dict[str, str] = snapshot.setdefault("excluded", {})
  added = updated = left_out = 0
  newest = snapshot.get("newest_date_added") or ""
  for record in records:
    if record.date_added > newest:
      newest = record.date_added
    reason = exclusion_reason(
      record.entity_identifier, record.country, record.package_url
    )
    if reason is not None:
      left_out += 1
      excluded[record.fxo_id] = reason
      filings.pop(record.fxo_id, None)
      continue
    excluded.pop(record.fxo_id, None)
    if record.fxo_id in filings:
      updated += 1
    else:
      added += 1
    filings[record.fxo_id] = snapshot_row(record)
  duplicates = mark_duplicates(filings)
  if advances_cursor:
    snapshot["newest_date_added"] = newest or None
    snapshot["walked_at"] = walked_at
  return {
    "read": len(records),
    "added": added,
    "updated": updated,
    "left_out": left_out,
    "held": len(filings),
    "duplicates": duplicates,
    "not_mirrored": len(excluded),
  }


def load_snapshot(s3_client: Any, bucket: str) -> dict[str, Any]:
  """The stored snapshot, or an empty one before the first walk."""
  from botocore.exceptions import ClientError

  try:
    body = s3_client.get_object(Bucket=bucket, Key=get_index_snapshot_key())["Body"]
  except ClientError as exc:
    if exc.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
      return empty_snapshot()
    raise
  return json.loads(body.read())


def save_snapshot(s3_client: Any, bucket: str, snapshot: dict[str, Any]) -> None:
  s3_client.put_object(
    Bucket=bucket,
    Key=get_index_snapshot_key(),
    Body=json.dumps(snapshot, separators=(",", ":"), sort_keys=True).encode(),
    ContentType="application/json",
  )


def index_client() -> Any:
  """xbrlkit's client for the index, under the platform's user agent."""
  from xbrlkit.filings_org import FilingsOrgClient

  from robosystems.adapters.sec.config import xbrlkit_config

  return FilingsOrgClient(config=xbrlkit_config())


@asset(
  group_name="esef_pipeline",
  description="Snapshot the filings.xbrl.org index to S3",
  kinds={"download"},
  metadata={"pipeline": "esef", "graph_id": ESEF_GRAPH_ID, "stage": "index"},
)
def esef_filing_index(
  context: AssetExecutionContext,
  config: ESEFIndexConfig,
  s3: S3Resource,
) -> MaterializeResult:
  """Read what the index added since the last complete walk and merge it into
  the snapshot. Nothing is written unless the walk finishes."""
  import itertools

  bucket = env.SHARED_RAW_BUCKET
  snapshot = load_snapshot(s3.client, bucket)
  whole_index = not config.countries and not config.max_filings
  since = None if config.full else walk_cursor(snapshot.get("newest_date_added"))
  if config.countries:
    since = None  # the cursor describes the whole index, not one country
  context.log.info(
    f"Walking the index: {len(snapshot['filings'])} entries held, "
    f"reading {'everything' if since is None else f'entries added after {since}'}"
    + (f", countries {config.countries}" if config.countries else "")
  )

  client = index_client()
  records: list[Any] = []
  for country in config.countries or [None]:
    walk = client.iter_filings(
      country=country, added_since=since, page_size=config.page_size
    )
    if config.max_filings:
      walk = itertools.islice(walk, config.max_filings - len(records))
    for record in walk:
      records.append(record)
      if len(records) % 2000 == 0:
        context.log.info(f"  {len(records)} entries read")

  counts = merge_walk(
    snapshot,
    records,
    advances_cursor=whole_index,
    walked_at=datetime.now(UTC).isoformat(timespec="seconds"),
  )
  context.log.info(
    f"Index walk: {counts['read']} read, {counts['added']} new, "
    f"{counts['updated']} updated, {counts['left_out']} left out; "
    f"{counts['held']} held ({counts['duplicates']} duplicates), "
    f"{counts['not_mirrored']} not mirrored"
  )
  if not config.dry_run:
    save_snapshot(s3.client, bucket, snapshot)

  return MaterializeResult(
    metadata={
      **counts,
      "since": since or "the beginning",
      "newest_date_added": snapshot.get("newest_date_added") or "",
      "cursor_advanced": whole_index and not config.dry_run,
      "dry_run": config.dry_run,
    }
  )
