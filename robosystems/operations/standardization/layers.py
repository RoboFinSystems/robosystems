"""The fixes as files: one parquet file a batch, read back as one table.

A batch is whatever one run proposed (a rule, a model pass, a person's edits),
written once and never edited: ``<root>/overrides/<batch>.parquet`` for mapping
fixes and ``<root>/adjustments/<batch>.parquet`` for adjustments. Reading is a
glob over the folder, so curating is adding, replacing or deleting files, and a
batch can be made anywhere that can write the columns below.

Every row says what proposed it and whether the totals accepted it. Rejected
rows are kept, so a later pass can see what was tried, and are never applied.
Where two batches hold an accepted fix for the same line, the later one wins.
A rejected row cancels nothing: an accepted fix is withdrawn by deleting its
batch, or by a later accepted fix for the same line.

A file is a proposal, not a fact: whatever reads the fixes applies them and
checks the totals again, since the styles and the code move on after a batch
is written.
"""

from __future__ import annotations

import glob
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from robosystems.operations.standardization.types import Adjustment, Override

SCHEMA_VERSION = 1
OVERRIDES, ADJUSTMENTS = "overrides", "adjustments"


@dataclass(frozen=True)
class OverrideRecord:
  filing: str  # the filing's accession number, or a report's id
  statement: str
  fix: Override
  proposed_by: str  # "rule:<name>", "model:<id>" or "person:<who>"
  reason: str = ""
  evidence: str = ""  # what the totals did: which failed, which hold now
  accepted: bool = True


@dataclass(frozen=True)
class AdjustmentRecord:
  filing: str
  statement: str
  fix: Adjustment
  proposed_by: str
  # Where the number came from: "computed" by code from the report's own
  # figures, or a "fact" the report states elsewhere. Never a model's own.
  basis: str = "computed"
  reason: str = ""
  evidence: str = ""
  accepted: bool = True


_COMMON = [
  ("schema_version", "INTEGER"),
  ("batch", "VARCHAR"),
  ("written_at", "VARCHAR"),
  ("style", "VARCHAR"),
  ("filing", "VARCHAR"),
  ("statement", "VARCHAR"),
  ("line", "VARCHAR"),
]
_TAIL = [
  ("proposed_by", "VARCHAR"),
  ("reason", "VARCHAR"),
  ("evidence", "VARCHAR"),
  ("accepted", "BOOLEAN"),
]
# table -> its columns in order, with their DuckDB types
_COLUMNS = {
  OVERRIDES: [*_COMMON, ("move", "VARCHAR"), ("row", "VARCHAR"), *_TAIL],
  ADJUSTMENTS: [
    *_COMMON,
    ("type", "VARCHAR"),
    ("factor", "DOUBLE"),
    ("amount", "DOUBLE"),
    ("parent", "VARCHAR"),
    ("sources", "VARCHAR[]"),
    ("basis", "VARCHAR"),
    *_TAIL,
  ],
}


def _write(path: Path, kind: str, rows: list[dict]) -> None:
  columns = _COLUMNS[kind]
  declared = ", ".join(f'"{name}" {kind_of}' for name, kind_of in columns)
  with duckdb.connect() as con:
    con.execute(f"CREATE TABLE batch ({declared})")
    con.executemany(
      f"INSERT INTO batch VALUES ({', '.join('?' for _ in columns)})",
      [[row[name] for name, _ in columns] for row in rows],
    )
    con.execute("COPY batch TO ? (FORMAT parquet)", [str(path)])


def write_batch(
  root: Path,
  batch: str,
  style: str,
  overrides: Sequence[OverrideRecord] = (),
  adjustments: Sequence[AdjustmentRecord] = (),
  written_at: datetime | None = None,
) -> list[Path]:
  """Write one batch. A batch name already used is refused: a batch is
  replaced by deleting its files, never by writing over them."""
  stamp = (written_at or datetime.now(UTC)).isoformat()

  def common(record: OverrideRecord | AdjustmentRecord) -> dict:
    return {
      "schema_version": SCHEMA_VERSION,
      "batch": batch,
      "written_at": stamp,
      "style": style,
      "filing": record.filing,
      "statement": record.statement,
      "line": record.fix.line,
      "proposed_by": record.proposed_by,
      "reason": record.reason,
      "evidence": record.evidence,
      "accepted": record.accepted,
    }

  tables = {
    OVERRIDES: [{**common(r), "move": r.fix.move, "row": r.fix.row} for r in overrides],
    ADJUSTMENTS: [
      {
        **common(r),
        "type": r.fix.type,
        "factor": r.fix.factor,
        "amount": r.fix.amount,
        "parent": r.fix.parent,
        "sources": list(r.fix.sources),
        "basis": r.basis,
      }
      for r in adjustments
    ],
  }
  # Refused before anything is written, whichever table the name is taken in:
  # a batch is whole or absent.
  for kind in tables:
    if (root / kind / f"{batch}.parquet").exists():
      raise FileExistsError(f"batch {batch} is already written under {root / kind}")
  written: list[Path] = []
  for kind, rows in tables.items():
    if not rows:
      continue
    path = root / kind / f"{batch}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    # Written beside its name and moved into place, so a reader's glob never
    # meets a file half written.
    partial = path.with_suffix(".partial")
    _write(partial, kind, rows)
    partial.rename(path)
    written.append(path)
  return written


@dataclass(frozen=True)
class Fixes:
  """The accepted fixes for one statement of one filing."""

  overrides: tuple[Override, ...] = ()
  adjustments: tuple[Adjustment, ...] = ()


def _latest(root: Path, kind: str, style: str, key: str) -> list[dict]:
  """The accepted rows of one table, the latest batch's where several fix the
  same thing."""
  if not any((root / kind).glob("*.parquet")):
    return []
  files = str(Path(glob.escape(str(root / kind))) / "*.parquet")
  with duckdb.connect() as con:
    found = con.execute(
      f"""
      SELECT * FROM read_parquet(?, union_by_name = true)
      WHERE accepted AND style = ? AND schema_version <= ?
      QUALIFY row_number() OVER (
        PARTITION BY filing, statement, {key} ORDER BY written_at DESC, batch DESC
      ) = 1
      ORDER BY filing, statement, written_at, line
      """,
      [files, style, SCHEMA_VERSION],
    )
    columns = [column[0] for column in found.description]
    return [dict(zip(columns, row, strict=True)) for row in found.fetchall()]


def read_fixes(root: Path, style: str) -> dict[tuple[str, str], Fixes]:
  """(filing, statement) -> the accepted fixes for a style, from every batch
  in the folder."""
  overrides: dict[tuple[str, str], list[Override]] = {}
  adjustments: dict[tuple[str, str], list[Adjustment]] = {}
  for row in _latest(root, OVERRIDES, style, "line"):
    overrides.setdefault((row["filing"], row["statement"]), []).append(
      Override(line=row["line"], move=row["move"], row=row["row"])
    )
  for row in _latest(root, ADJUSTMENTS, style, "line, type"):
    adjustments.setdefault((row["filing"], row["statement"]), []).append(
      Adjustment(
        type=row["type"],
        line=row["line"],
        factor=row["factor"],
        amount=row["amount"],
        parent=row["parent"],
        sources=tuple(row.get("sources") or ()),
      )
    )
  return {
    key: Fixes(tuple(overrides.get(key, ())), tuple(adjustments.get(key, ())))
    for key in overrides.keys() | adjustments.keys()
  }
