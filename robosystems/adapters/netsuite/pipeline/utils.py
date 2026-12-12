"""NetSuite pipeline utilities: the work directory and the raw parquet."""

from __future__ import annotations

import tempfile
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from robosystems.adapters.netsuite import queries

# Raw table name -> the columns it keeps, in order. Every column is a string,
# as SuiteQL returns them; the transform casts. A NULL arrives as an absent
# key and is written as a null.
RAW_TABLES: dict[str, tuple[str, ...]] = {
  "raw_subsidiaries": queries.SUBSIDIARY_COLUMNS,
  "raw_account_types": queries.ACCOUNT_TYPE_COLUMNS,
  "raw_accounts": queries.ACCOUNT_COLUMNS,
  "raw_accounting_periods": queries.ACCOUNTING_PERIOD_COLUMNS,
  "raw_customers": queries.CUSTOMER_COLUMNS,
  "raw_vendors": queries.VENDOR_COLUMNS,
  "raw_employees": queries.EMPLOYEE_COLUMNS,
  "raw_departments": queries.SEGMENT_COLUMNS,
  "raw_classes": queries.SEGMENT_COLUMNS,
  "raw_locations": queries.SEGMENT_COLUMNS,
  "raw_transactions": queries.TRANSACTION_COLUMNS,
  "raw_transaction_lines": queries.TRANSACTION_LINE_COLUMNS,
}


DBT_PROJECT_DIR = Path(__file__).resolve().parents[1] / "dbt"

# dbt ledger tables the loader reads, plus the entity's own row.
NS_LEDGER_TABLES = [
  "elements",
  "agents",
  "transactions",
  "entries",
  "line_items",
  "dimensions",
  "company_info",
]


def get_pipeline_work_dir(graph_id: str, connection_id: str) -> Path:
  """Deterministic per-connection directory the pipeline's assets share in
  place of a Dagster IO manager. Per connection, not per graph, so two
  companies syncing into one graph never write over each other's extract."""
  base = Path(tempfile.gettempdir()) / "ns_pipeline" / graph_id / connection_id
  base.mkdir(parents=True, exist_ok=True)
  return base


def raw_table(columns: Sequence[str], rows: Iterable[Mapping[str, Any]]) -> pa.Table:
  """``rows`` as an all-string table with exactly ``columns``; other keys
  are dropped. An empty table still carries its columns, which DuckDB needs."""
  values: dict[str, list[str | None]] = {name: [] for name in columns}
  for row in rows:
    for name in columns:
      value = row.get(name)
      values[name].append(None if value is None else str(value))
  return pa.table({name: pa.array(values[name], type=pa.string()) for name in columns})


def write_raw_tables(
  output_dir: Path, tables: Mapping[str, Sequence[Mapping[str, Any]]]
) -> dict[str, int]:
  """One parquet per raw table, every table in ``RAW_TABLES`` written (empty
  when absent from ``tables``). Returns the row count per table."""
  unknown = set(tables) - set(RAW_TABLES)
  if unknown:
    raise ValueError(f"Unknown raw tables: {sorted(unknown)}")
  output_dir.mkdir(parents=True, exist_ok=True)
  counts: dict[str, int] = {}
  for name, columns in RAW_TABLES.items():
    table = raw_table(columns, tables.get(name, ()))
    # Through an open handle, never a path: the QuickBooks writer's note on
    # pyarrow's LocalFileSystem once networkit has loaded its own libarrow.
    with open(output_dir / f"{name}.parquet", "wb") as f:
      pq.write_table(table, f)
    counts[name] = table.num_rows
  return counts
