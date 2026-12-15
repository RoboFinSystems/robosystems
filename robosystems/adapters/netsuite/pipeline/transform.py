"""NetSuite transform asset: dbt build over the extract parquet, into DuckDB."""

import json
import os
import subprocess
from pathlib import Path
from typing import Any

from dagster import AssetExecutionContext, MaterializeResult, asset

from robosystems.adapters.netsuite.client.suiteql import id_literal

from .configs import NetSuiteSyncConfig
from .sync_state import end_failed_sync
from .utils import DBT_PROJECT_DIR, NS_LEDGER_TABLES, get_pipeline_work_dir


class DbtBuildError(RuntimeError):
  """dbt build exited non-zero; its output is in the run log."""


@asset(
  group_name="ns_pipeline",
  description="Transform NetSuite data via dbt-duckdb into ledger tables",
  deps=["ns_extract"],
  kinds={"dbt", "duckdb"},
  metadata={
    "pipeline": "netsuite",
    "stage": "transform",
  },
)
def ns_transform(
  context: AssetExecutionContext,
  config: NetSuiteSyncConfig,
) -> MaterializeResult:
  try:
    return _run_ns_transform(context, config)
  except BaseException as exc:
    # BaseException: a stopped run raises DagsterExecutionInterruptedError.
    end_failed_sync(context, config, exc)
    raise


def run_dbt(
  extract_dir: Path,
  duckdb_path: Path,
  target_path: Path,
  *,
  subsidiary_id: str = "",
  log: Any = None,
) -> dict[str, int]:
  """``dbt build`` over ``extract_dir`` into ``duckdb_path``; the row count
  of each ledger table."""
  dbt_vars = json.dumps(
    {
      "ns_extract_path": str(extract_dir),
      # Spliced into SQL by the company_info model, so only an id passes.
      "subsidiary_id": id_literal(subsidiary_id) if subsidiary_id else "",
    }
  )
  result = subprocess.run(
    [
      "dbt",
      "build",
      "--profiles-dir",
      str(DBT_PROJECT_DIR),
      "--project-dir",
      str(DBT_PROJECT_DIR),
      "--target-path",
      str(target_path),
      "--vars",
      dbt_vars,
    ],
    capture_output=True,
    text=True,
    cwd=str(DBT_PROJECT_DIR),
    env={
      **os.environ,
      "DBT_DUCKDB_PATH": str(duckdb_path),
    },
  )
  if log is not None and result.stdout:
    for line in result.stdout.strip().split("\n")[-20:]:
      log.info(f"dbt: {line.strip()}")
  if result.returncode != 0:
    if log is not None and result.stderr:
      log.error(f"dbt stderr:\n{result.stderr[-1000:]}")
    raise DbtBuildError(
      f"dbt build failed (exit code {result.returncode}): {result.stdout[-500:]}"
    )

  import duckdb

  counts: dict[str, int] = {}
  con = duckdb.connect(str(duckdb_path), read_only=True)
  try:
    existing = {row[0] for row in con.execute("SHOW TABLES").fetchall()}
    for table in NS_LEDGER_TABLES:
      if table in existing:
        row = con.execute(f"SELECT count(*) FROM {table}").fetchone()
        counts[table] = row[0] if row else 0
  finally:
    con.close()
  return counts


def _run_ns_transform(
  context: AssetExecutionContext,
  config: NetSuiteSyncConfig,
) -> MaterializeResult:
  work_dir = get_pipeline_work_dir(config.graph_id, config.connection_id)
  duckdb_path = work_dir / "netsuite.duckdb"
  context.log.info(f"Transform: extract_dir={work_dir / 'extract'}")
  counts = run_dbt(
    work_dir / "extract",
    duckdb_path,
    work_dir / "dbt_target",
    subsidiary_id=config.subsidiary_id,
    log=context.log,
  )
  context.log.info(f"Ledger tables: {counts}")
  return MaterializeResult(
    metadata={
      "duckdb_path": str(duckdb_path),
      "graph_id": config.graph_id,
      "tables": len(counts),
      "total_rows": sum(counts.values()),
      **{f"rows_{k}": v for k, v in counts.items()},
    }
  )
