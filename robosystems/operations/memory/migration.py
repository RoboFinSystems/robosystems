"""Copy a graph's semantic memory from LanceDB rows into ``semantic_memories``.

The one writer of the table until the release that makes Postgres the live
store. A sync is a full one: every exported row is upserted on its id, and
rows the export no longer has are deleted, which is safe only because nothing
else writes the table. Vectors are copied as stored, never re-embedded, so
recall ranks exactly as it did.
"""

from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from sqlalchemy import delete, func, select
from sqlalchemy.dialects.postgresql import insert

from robosystems.db.results import rowcount
from robosystems.models.core.graph.graph import Graph, GraphStatus
from robosystems.models.core.memory import EMBEDDING_DIM, SemanticMemory

if TYPE_CHECKING:
  from sqlalchemy.orm import Session

_MEMORY_ID_RE = re.compile(r"^mem_[0-9a-f]{32}$")
_UPSERT_BATCH = 200

SYNCED = "synced"
MISMATCH = "mismatch"
NO_GRAPH = "no_graph"
IN_SYNC = "in_sync"
DIFFERS = "differs"
REMOVED = "removed"


@dataclass
class GraphMemorySync:
  """What one graph's sync did, or (a dry run) would find."""

  graph_id: str
  lancedb_rows: int
  postgres_rows: int
  copied: int = 0
  deleted: int = 0
  status: str = SYNCED
  detail: str | None = None

  def as_dict(self) -> dict[str, Any]:
    return asdict(self)


def postgres_counts(session: Session) -> dict[str, int]:
  """Rows in ``semantic_memories`` per graph."""
  counts = session.execute(
    select(SemanticMemory.graph_id, func.count()).group_by(SemanticMemory.graph_id)
  )
  return dict(counts.tuples().all())


def compare_graph_memories(
  session: Session, graph_id: str, lancedb_rows: int
) -> GraphMemorySync:
  """Counts only: what a sync would start from. Writes nothing."""
  postgres_rows = _count(session, graph_id)
  return GraphMemorySync(
    graph_id=graph_id,
    lancedb_rows=lancedb_rows,
    postgres_rows=postgres_rows,
    status=IN_SYNC if postgres_rows == lancedb_rows else DIFFERS,
  )


def remove_departed_graph_memories(
  session: Session, graph_id: str, *, dry_run: bool = False
) -> GraphMemorySync | None:
  """Delete the rows of a graph that has been deprovisioned, and commit.

  For a graph no writer lists any more. Its LanceDB store went with its
  database, so the rows have nothing to be compared with and nothing can
  reach them. Returns None when the graph is still live: rows for a live
  graph that no writer holds are a real difference, for the caller to report.
  """
  graph = session.get(Graph, graph_id)
  if graph is not None and str(graph.status) != GraphStatus.DEPROVISIONED.value:
    return None

  postgres_rows = _count(session, graph_id)
  if dry_run:
    return GraphMemorySync(
      graph_id=graph_id,
      lancedb_rows=0,
      postgres_rows=postgres_rows,
      status=DIFFERS,
      detail="the graph is deprovisioned; a sync removes its rows",
    )
  deleted = (
    rowcount(
      session.execute(delete(SemanticMemory).where(SemanticMemory.graph_id == graph_id))
    )
    or 0
  )
  session.commit()
  return GraphMemorySync(
    graph_id=graph_id,
    lancedb_rows=0,
    postgres_rows=0,
    deleted=deleted,
    status=REMOVED,
    detail="the graph is deprovisioned",
  )


def sync_graph_memories(
  session: Session, graph_id: str, rows: list[dict[str, Any]]
) -> GraphMemorySync:
  """Make Postgres hold exactly ``rows`` for this graph, and commit.

  A graph with no row in ``graphs`` is left alone (``no_graph``): its memories
  belong to nothing an account can reach. Equal counts afterwards is
  ``synced``; anything else is ``mismatch``, with the reason.
  """
  if session.get(Graph, graph_id) is None:
    return GraphMemorySync(
      graph_id=graph_id,
      lancedb_rows=len(rows),
      postgres_rows=0,
      status=NO_GRAPH,
      detail="no row in graphs; its LanceDB directory is left as it is",
    )

  values = {row["id"]: _to_values(graph_id, row) for row in rows}
  ordered = list(values.values())
  for start in range(0, len(ordered), _UPSERT_BATCH):
    batch = ordered[start : start + _UPSERT_BATCH]
    statement = insert(SemanticMemory).values(batch)
    statement = statement.on_conflict_do_update(
      index_elements=[SemanticMemory.id],
      set_={
        column: statement.excluded[column]
        for column in batch[0]
        if column not in ("id", "graph_id")
      },
      # An id held by another graph is not this graph's to overwrite; the
      # count check below reports it.
      where=SemanticMemory.graph_id == statement.excluded.graph_id,
    )
    session.execute(statement)

  stale = delete(SemanticMemory).where(SemanticMemory.graph_id == graph_id)
  if values:
    stale = stale.where(SemanticMemory.id.notin_(list(values)))
  deleted = rowcount(session.execute(stale)) or 0
  session.commit()

  postgres_rows = _count(session, graph_id)
  result = GraphMemorySync(
    graph_id=graph_id,
    lancedb_rows=len(rows),
    postgres_rows=postgres_rows,
    copied=len(values),
    deleted=deleted,
  )
  if postgres_rows != len(rows):
    result.status = MISMATCH
    result.detail = (
      f"{len(rows) - len(values)} duplicate id(s) in LanceDB"
      if len(values) != len(rows)
      else "an id is held by another graph"
    )
  return result


def _count(session: Session, graph_id: str) -> int:
  return (
    session.execute(
      select(func.count())
      .select_from(SemanticMemory)
      .where(SemanticMemory.graph_id == graph_id)
    ).scalar()
    or 0
  )


def _to_values(graph_id: str, row: dict[str, Any]) -> dict[str, Any]:
  memory_id = row.get("id")
  if not isinstance(memory_id, str) or not _MEMORY_ID_RE.fullmatch(memory_id):
    raise ValueError(f"{graph_id}: a stored row has an invalid memory id")
  vector = row.get("vector")
  if not isinstance(vector, list) or len(vector) != EMBEDDING_DIM:
    raise ValueError(f"{graph_id}: {memory_id} has no {EMBEDDING_DIM}-float vector")
  return {
    "id": memory_id,
    "graph_id": graph_id,
    "embedding": vector,
    "text": row.get("text") or "",
    "created_at": _ms_to_dt(row.get("created_at_ms")),
    "updated_at": _ms_to_dt(row.get("updated_at_ms")),
    "created_by": row.get("created_by"),
    "source": row.get("source"),
    "memory_type": row.get("memory_type"),
    "tags": row.get("tags"),
    "source_ref": row.get("source_ref"),
    "provenance": _load_provenance(row.get("provenance")),
  }


def _ms_to_dt(ms: int | None) -> datetime | None:
  return datetime.fromtimestamp(ms / 1000, tz=UTC) if ms is not None else None


def _load_provenance(value: Any) -> dict[str, Any] | None:
  """LanceDB keeps provenance as a JSON string; the table keeps the object."""
  if isinstance(value, dict):
    return value
  if isinstance(value, str) and value:
    try:
      parsed = json.loads(value)
    except ValueError:
      return None
    return parsed if isinstance(parsed, dict) else None
  return None
