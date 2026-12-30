"""Standardize a staging file: read every annual and quarterly report in it
into its filer's reporting style, and add the result to its tables.

Four stages, each over the whole corpus:

1. the face statements of every 10-K and 10-Q, out of the staging tables
2. each filing read, placed and rolled up, with the accepted fixes applied
3. each filer's quarters derived from what its filings state
4. all of it projected into the graph's tables and added to the staging file

Every run computes everything. A filing takes milliseconds, so the corpus is a
few minutes on the machine that then loads the graph for hours, and in return
there is nothing to keep between runs and nothing that can go stale: a changed
rule, style or fix reaches every filing in the next build. For the same reason
the file standardized is a copy about to be loaded and thrown away, never the
one that is published. What a filing states is the only thing kept.

Stages 2 and 3 run in parts, in processes of their own: the reader holds each
report it reads as Python objects, so a part bounds the memory and the parts
are what the machine's CPUs share out.
"""

from __future__ import annotations

import multiprocessing
import os
import shutil
import sys
import time
from collections import Counter
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import ProcessPoolExecutor, as_completed
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb

import robosystems

FORMS = ("10-K", "10-Q")
# The reports a worker holds at once.
PART_SIZE = 500
# A worker takes under a gigabyte. A machine may report more CPUs than a task
# on it was given, and a worker for each would not fit in the task's memory.
MAX_WORKERS = 8
# A filer's quarters are derived together, so these are shares of the filers.
QUARTER_PARTS = 16
# Nodes a filing may already have brought: a calendar period, for one.
SHARED_NODES = frozenset(
  {"Association", "Element", "Period", "Structure", "Taxonomy", "Unit"}
)
STANDARDIZED_SETS = "factset_type IN ('standardized', 'corrected')"


@dataclass
class Standardized:
  """What a run added and what it met."""

  rows: dict[str, int] = field(default_factory=dict)
  filings: int = 0
  # How each checked total of the standardized reading came out.
  checks: dict[str, int] = field(default_factory=dict)
  counts: dict[str, int] = field(default_factory=dict)
  seconds: dict[str, int] = field(default_factory=dict)


# What a worker process reads with: opened once a process, not once a part.
_worker: dict[str, Any] = {}


@contextmanager
def _workers(count: int, **settings: Any) -> Iterator[ProcessPoolExecutor]:
  """A pool of processes started fresh, that can import this package.

  Fresh, because one forked from this would inherit DuckDB's threads, which a
  fork does not carry over. A fresh process imports by this one's search path,
  and Dagster has the package on that only while it loads the code.
  """
  root = str(Path(robosystems.__file__).parent.parent)
  missing = root not in sys.path
  if missing:
    sys.path.append(root)
  try:
    with ProcessPoolExecutor(
      count, mp_context=multiprocessing.get_context("spawn"), **settings
    ) as pool:
      yield pool
  finally:
    if missing:
      sys.path.remove(root)


def _open_worker(fixes: str | None) -> None:
  from robosystems.operations.standardization.styles import read_style
  from robosystems.taxonomy.scripts.ask_leftover_lines import SHAPES
  from robosystems.taxonomy.scripts.compile_standardized import read_kept

  _worker["styles"] = {name: read_style(name) for name in SHAPES}
  _worker["kept"] = read_kept(Path(fixes) if fixes else None)


def _compile_part(part: str, folder: str) -> tuple[str, Counter[str]]:
  from robosystems.taxonomy.scripts.compile_standardized import compile_reports, write
  from robosystems.taxonomy.scripts.generate_filer_styles import Corpus

  corpus = Corpus(Path(part))
  # A worker's queries are small, and there is a worker for each CPU.
  corpus.con.execute("SET threads = 1")
  tables, counts = compile_reports(corpus, _worker["styles"], _worker["kept"])
  corpus.con.close()
  shutil.rmtree(part)
  out = Path(folder)
  out.mkdir(parents=True, exist_ok=True)
  for name, rows in tables.items():
    write(out, name, rows)
  return folder, counts


def _derive_part(
  compiled: Sequence[str], out: str, part: int, parts: int
) -> Counter[str]:
  from robosystems.taxonomy.scripts.derive_quarters import derive_folders, write

  rows, counts = derive_folders([Path(folder) for folder in compiled], part, parts)
  write(Path(out) / f"quarters-{part:03d}.parquet", rows)
  return counts


def _filings(compiled: Sequence[Path]) -> int:
  con = duckdb.connect()
  try:
    row = con.execute(
      "SELECT count(*) FROM read_parquet(?)",
      [[str(folder / "filings.parquet") for folder in compiled]],
    ).fetchone()
    return int(row[0]) if row else 0
  finally:
    con.close()


def _checks(compiled: Sequence[Path]) -> dict[str, int]:
  con = duckdb.connect()
  try:
    found = con.execute(
      'SELECT "check", count(*) FROM read_parquet(?) '
      "WHERE reading = 'standardized' AND \"check\" IS NOT NULL GROUP BY 1 ORDER BY 1",
      [[str(folder / "values.parquet") for folder in compiled]],
    ).fetchall()
    return {name: int(count) for name, count in found}
  finally:
    con.close()


def standardize_staging(
  staging: Path,
  work: Path,
  fixes: Path | None,
  *,
  forms: Sequence[str] = FORMS,
  workers: int | None = None,
  memory_limit: str | None = None,
  log: Callable[[str], Any] = print,
) -> Standardized:
  """Add the standardized statements of a staging file's filings to it.

  ``work`` is a folder this makes and removes, on a disk with room for the
  corpus's face statements (a tenth of the staging file is ample). A staging
  file already standardized is refused: its rows would be there twice.
  """
  from robosystems.taxonomy.scripts.project_standardized import project
  from robosystems.taxonomy.scripts.stage_filer_corpus import split, stage

  refuse_standardized(staging)
  if work.exists():
    raise FileExistsError(f"{work} is already there; a run starts on a new folder")
  work.mkdir(parents=True)
  workers = workers or min(MAX_WORKERS, os.cpu_count() or 1)
  outcome = Standardized()
  counts: Counter[str] = Counter()
  started = time.monotonic()

  def done(name: str, said: str) -> None:
    nonlocal started
    now = time.monotonic()
    outcome.seconds[name] = round(now - started)
    started = now
    log(f"Standardizing: {said} ({outcome.seconds[name]}s)")

  try:
    corpus = work / "corpus.duckdb"
    staged = stage(staging, corpus, forms, memory_limit=memory_limit, threads=workers)
    if not staged["rep"]:
      raise ValueError(f"{staging} holds no {' or '.join(forms)} to standardize")
    done("read", f"read {staged['rep']:,} reports, {staged['facts']:,} facts")

    parts = split(
      corpus, work / "parts", PART_SIZE, memory_limit=memory_limit, threads=workers
    )
    corpus.unlink()
    done("split", f"split them into {len(parts)} parts")

    compiled: list[Path] = []
    with _workers(
      workers,
      initializer=_open_worker,
      initargs=(str(fixes) if fixes else None,),
    ) as pool:
      jobs = [
        pool.submit(_compile_part, str(part), str(work / "compiled" / part.name))
        for part in parts
      ]
      for job in as_completed(jobs):
        folder, met = job.result()
        compiled.append(Path(folder))
        counts.update(met)
    compiled.sort()
    outcome.filings = _filings(compiled)
    outcome.checks = _checks(compiled)
    done("compile", f"compiled them; totals {outcome.checks}")

    quarters = work / "quarters"
    quarters.mkdir()
    with _workers(workers) as pool:
      folders = [str(folder) for folder in compiled]
      for job in as_completed(
        [
          pool.submit(_derive_part, folders, str(quarters), part, QUARTER_PARTS)
          for part in range(QUARTER_PARTS)
        ]
      ):
        counts.update(job.result())
    done("quarters", "derived the filers' quarters")

    graph = work / "graph"
    project(graph, compiled, quarters, memory_limit=memory_limit, threads=workers)
    done("project", "projected into the graph's tables")

    outcome.rows = add_tables(staging, graph, memory_limit=memory_limit)
    done("add", f"added {sum(outcome.rows.values()):,} rows to the staging file")
  finally:
    shutil.rmtree(work, ignore_errors=True)
  outcome.counts = dict(sorted(counts.items()))
  return outcome


def refuse_standardized(staging: Path) -> None:
  """Raise on a staging file that already holds standardized statements."""
  con = duckdb.connect(str(staging), read_only=True)
  try:
    row = con.execute(
      f"SELECT count(*) FROM FactSet WHERE {STANDARDIZED_SETS}"
    ).fetchone()
  finally:
    con.close()
  if row and row[0]:
    raise ValueError(
      f"{staging} already holds {row[0]:,} standardized statements; standardize a "
      "file that holds only what was filed"
    )


def _quoted(name: str | None) -> str:
  if name is None:
    raise ValueError("a table or column with no name")
  return '"' + name.replace('"', '""') + '"'


def add_tables(
  staging: Path, graph: Path, *, memory_limit: str | None = None
) -> dict[str, int]:
  """Add projected tables to a staging file; returns the rows added to each.

  A table or a column the file does not have yet is made. A node a filing
  already brought is left as it is, and every other row is added.
  """
  con = duckdb.connect(str(staging))
  added: dict[str, int] = {}
  try:
    if memory_limit:
      con.execute(f"SET memory_limit = '{memory_limit}'")
    con.execute("SET preserve_insertion_order = false")
    have: dict[str, set[str]] = {}
    for table, column in con.execute(
      "SELECT table_name, column_name FROM information_schema.columns "
      "WHERE table_schema = 'main'"
    ).fetchall():
      have.setdefault(table, set()).add(column)
    files = [
      *sorted((graph / "nodes").glob("*.parquet")),
      *sorted((graph / "relationships").glob("*.parquet")),
    ]
    for file in files:
      table = file.stem
      at = "'" + file.as_posix().replace("'", "''") + "'"
      # The staging tables name a relationship's ends as the engine loads them.
      ends = {"from": "src", "to": "dst"} if file.parent.name == "relationships" else {}
      columns = [
        (name, ends.get(name, name), kind)
        for name, kind, *_ in con.execute(f"DESCRIBE SELECT * FROM {at}").fetchall()
      ]
      if table not in have:
        made = ", ".join(f"{_quoted(name)} {kind}" for _, name, kind in columns)
        con.execute(f"CREATE TABLE {_quoted(table)} ({made})")
      else:
        for _, name, kind in columns:
          if name not in have[table]:
            con.execute(
              f"ALTER TABLE {_quoted(table)} ADD COLUMN {_quoted(name)} {kind}"
            )
      picked = ", ".join(
        f"p.{_quoted(source)} AS {_quoted(name)}" for source, name, _ in columns
      )
      new = (
        f" ANTI JOIN {_quoted(table)} t ON t.identifier = p.identifier"
        if table in SHARED_NODES
        else ""
      )
      row = con.execute(
        f"INSERT INTO {_quoted(table)} BY NAME SELECT {picked} FROM {at} p{new}"
      ).fetchone()
      added[table] = int(row[0]) if row else 0
    con.execute("CHECKPOINT")
  finally:
    con.close()
  return added
