"""What a NetSuite sync reads, and what changed that rows alone cannot say.

NetSuite stamps every transaction with ``lastmodifieddate``, so once a sync
has a watermark it reads exactly the transactions modified since, whatever
their date: an edit to an old period arrives like any other, with no extra
date windows to plan. What a modified-since read cannot see is a deleted
transaction; those come from the ``deletedrecord`` table, and a failure to
read it is recorded on the plan rather than failing the sync. A void keeps
its row and arrives as ``voided = 'T'``; the plan lists it so the load can
retract what it loaded before.

The watermark is NetSuite's own rendering of a timestamp, in the account's
time zone, and is only ever compared with another NetSuite timestamp. It is
taken from the newest ``lastmodifieddate`` before the sync reads anything,
less ``WATERMARK_SKEW``.

``apply_changes`` finishes the plan after the load: it retracts deleted and
directly voided transactions the way QuickBooks' deletions are retracted.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from robosystems.adapters.netsuite.client.suiteql import (
  PY_TIMESTAMP_FORMAT,
  parse_timestamp,
)
from robosystems.adapters.netsuite.queries import Window
from robosystems.logger import logger
from robosystems.models.extensions.roboledger.event import Event

PLAN_FILE = "change_plan.json"
SOURCE = "netsuite"

# Wide enough for a DST fall-back, when an account's local hour repeats and
# a later edit can carry an earlier stamp. Re-reading the overlap is cheap:
# the load is an upsert.
WATERMARK_SKEW = timedelta(minutes=70)

# The deletions read reaches a day further back than the watermark until the
# precision of ``deleteddate`` is observed in a sandbox. A deletion applied
# twice is a no-op.
DELETION_LOOKBACK = timedelta(days=1)


@dataclass
class ChangePlan:
  """What the extract learned, for the load to finish."""

  mode: str
  window_start: str | None = None
  # The watermark this sync read from, and the one the next sync reads from;
  # None leaves the stored watermark where it is.
  watermark: str | None = None
  next_watermark: str | None = None
  deletions_checked: bool = False
  reason: str | None = None
  # ``{"id", "type", "deleted_at"}`` per deleted record.
  deletions: list[dict[str, Any]] = field(default_factory=list)
  # ``{"id", "type", "last_modified"}`` per voided transaction.
  voids: list[dict[str, Any]] = field(default_factory=list)

  def to_dict(self) -> dict[str, Any]:
    return asdict(self)

  @classmethod
  def from_dict(cls, data: dict[str, Any]) -> ChangePlan:
    return cls(
      mode=str(data.get("mode") or ""),
      window_start=data.get("window_start"),
      watermark=data.get("watermark"),
      next_watermark=data.get("next_watermark"),
      deletions_checked=bool(data.get("deletions_checked")),
      reason=data.get("reason"),
      deletions=list(data.get("deletions") or []),
      voids=list(data.get("voids") or []),
    )


def plan_window(
  *,
  full_rebuild: bool,
  since_date: str,
  lookback_days: int,
  watermark: datetime | None,
  today: date,
) -> Window:
  """Which transactions this sync reads.

  A full rebuild reads everything and a ``since_date`` reads from that day,
  whatever the watermark. Otherwise a watermark reads what changed since it,
  and a first sync reads the lookback window by transaction date.
  """
  if full_rebuild:
    return Window("all")
  if since_date:
    return Window("trandate", since_date=date.fromisoformat(since_date))
  if watermark is not None:
    return Window("modified", modified_since=_naive(watermark))
  return Window("trandate", since_date=today - timedelta(days=lookback_days))


def next_watermark(latest: str | None) -> str | None:
  """Where the next sync reads from, given the newest ``lastmodifieddate``
  NetSuite held before this one read anything. None when it holds none."""
  if not latest:
    return None
  return (parse_timestamp(latest) - WATERMARK_SKEW).strftime(PY_TIMESTAMP_FORMAT)


def deletions_since(watermark: datetime) -> datetime:
  return _naive(watermark) - DELETION_LOOKBACK


def window_start(window: Window) -> str | None:
  if window.since_date is not None:
    return window.since_date.isoformat()
  if window.modified_since is not None:
    return window.modified_since.strftime(PY_TIMESTAMP_FORMAT)
  return None


def stored_watermark(plan: ChangePlan) -> datetime | None:
  """The next watermark as the connection stores it: naive, NetSuite's text."""
  return parse_timestamp(plan.next_watermark) if plan.next_watermark else None


def format_watermark(watermark: datetime | None) -> str | None:
  return None if watermark is None else _naive(watermark).strftime(PY_TIMESTAMP_FORMAT)


def _naive(value: datetime) -> datetime:
  """The stored watermark is NetSuite's wall-clock text, kept naive; a zone
  attached on the way through storage is dropped, not converted."""
  return value.replace(tzinfo=None)


def write_plan(extract_dir: Path, plan: ChangePlan) -> Path:
  extract_dir.mkdir(parents=True, exist_ok=True)
  path = extract_dir / PLAN_FILE
  path.write_text(json.dumps(plan.to_dict()))
  return path


def read_plan(extract_dir: Path) -> ChangePlan | None:
  path = extract_dir / PLAN_FILE
  if not path.exists():
    return None
  return ChangePlan.from_dict(json.loads(path.read_text()))


VOID_REASON = "deleted_in_netsuite"
VOIDED_REASON = "voided_in_netsuite"


@dataclass
class ApplyResult:
  voided: int = 0
  flagged: int = 0
  skipped: int = 0
  already_applied: int = 0
  unmatched: int = 0
  # Voids by reversing journal: the reversal is its own transaction.
  reversed_upstream: int = 0
  # Journals RoboLedger wrote to NetSuite that were deleted or zero-voided there.
  published_deleted: int = 0


def apply_changes(
  session: Session,
  plan: ChangePlan,
  *,
  now: datetime | None = None,
  connection_id: str | None = None,
) -> ApplyResult:
  """Retract what NetSuite deleted or voided, after the load's upsert, by
  the event's status, the way QuickBooks' deletions are retracted.

  An unposted event is voided with the reason. A posted one becomes a
  reconciling item whose accepted payload carries no entry. One already
  retracted, or already carrying this change, is left as it is, so a plan
  applied twice applies once. A transaction's internal id is its event's
  external id: NetSuite numbers every transaction type from one sequence.

  With ``connection_id``, a journal that write-back sent through that
  connection and NetSuite then deleted, or voided without a reversing
  journal, is retracted on the event that published it, which records the
  journal's internal id (see `netsuite.writeback`).
  """
  from robosystems.adapters.quickbooks.pipeline.cdc import CdcApplyResult, _retract

  result = ApplyResult()
  stamp = (now or datetime.now(UTC)).isoformat()
  reasons: dict[str, str] = {}
  for deletion in plan.deletions:
    reasons[str(deletion["id"])] = VOID_REASON
  for void in plan.voids:
    if void.get("reversed"):
      result.reversed_upstream += 1
      continue
    reasons.setdefault(str(void["id"]), VOIDED_REASON)
  if not reasons:
    return result

  applied = CdcApplyResult()
  published_hits: set[str] = set()
  if connection_id:
    for event in _published_here(session, connection_id):
      recorded = {
        part
        for part in str((event.metadata_ or {}).get("qb_external_id") or "").split(",")
        if part
      }
      hit = sorted(recorded & set(reasons), key=int)
      if not hit:
        continue
      published_hits.update(hit)
      before = applied.voided + applied.flagged
      _retract(
        event,
        hit,
        applied,
        stamp=stamp,
        published=True,
        void_reason=reasons[hit[0]],
      )
      result.published_deleted += applied.voided + applied.flagged - before

  events = (
    session.execute(
      select(Event)
      .where(Event.source == SOURCE, Event.external_id.in_(sorted(reasons)))
      .order_by(Event.id)
      .with_for_update()
    )
    .scalars()
    .all()
  )
  for event in events:
    ext_id = str(event.external_id)
    _retract(
      event,
      [ext_id],
      applied,
      stamp=stamp,
      published=False,
      void_reason=reasons[ext_id],
    )
  result.voided = applied.voided
  result.flagged = applied.flagged
  result.skipped = applied.skipped
  result.already_applied = applied.already_applied
  result.unmatched = len(set(reasons) - published_hits) - len(events)
  session.flush()
  logger.info(
    f"NetSuite changes applied: {result.voided} voided, {result.flagged} flagged, "
    f"{result.already_applied} already applied, {result.skipped} already "
    f"retracted, {result.unmatched} never synced, {result.reversed_upstream} "
    f"reversed by journal, {result.published_deleted} written-back journal(s) "
    "deleted"
  )
  return result


def _published_here(session: Session, connection_id: str) -> list[Event]:
  """Events whose entries write-back sent to NetSuite through this
  connection; each records the internal ids NetSuite gave them."""
  from robosystems.operations.event_block.qb_writeback import PUBLISHED_TO_KEY
  from robosystems.operations.roboledger.fiscal_calendar.qb_writeback import (
    WRITEBACK_EVENT_SOURCES,
  )

  return list(
    session.execute(
      select(Event)
      .where(
        Event.source.in_(WRITEBACK_EVENT_SOURCES),
        Event.metadata_[PUBLISHED_TO_KEY].astext == SOURCE,
        Event.metadata_[("routed_via", "connection_id")].astext == connection_id,
        Event.metadata_["qb_external_id"].astext.isnot(None),
      )
      .order_by(Event.id)
      .with_for_update()
    )
    .scalars()
    .all()
  )
