"""The load and transform assets' bookkeeping, with the loader patched out."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from dagster import build_asset_context

from robosystems.adapters.netsuite.pipeline import get_dagster_components
from robosystems.adapters.netsuite.pipeline.changes import PLAN_FILE
from robosystems.adapters.netsuite.pipeline.jobs import ns_sync_job
from robosystems.adapters.netsuite.pipeline.load import (
  fiscal_year_start_month,
  ns_load,
)
from robosystems.adapters.netsuite.pipeline.transform import ns_transform
from robosystems.operations.extensions.loader import LoadResult
from tests.adapters.netsuite.pipeline.conftest import sync_config

_LOAD = "robosystems.adapters.netsuite.pipeline.load"
_PATCH_LOADER = "robosystems.operations.extensions.loader.OLTPLoader"


def _plan(extract_dir: Path, **fields) -> None:
  extract_dir.mkdir(parents=True, exist_ok=True)
  plan = {"mode": "modified", "next_watermark": "2026-12-04 22:05:00", **fields}
  (extract_dir / PLAN_FILE).write_text(json.dumps(plan))


@pytest.fixture
def steps(tmp_path):
  """The load's side steps, patched; yields them by name."""
  names = (
    "_is_baseline_import",
    "_apply_changes",
    "_update_last_sync",
    "_advance_watermark",
    "_bootstrap_fiscal_calendar_if_needed",
    "_trigger_auto_map_if_needed",
    "record_failed_sync_result",
    "release_sync_lock",
    "get_pipeline_work_dir",
  )
  patches = {n: patch(f"{_LOAD}.{n}") for n in names}
  mocks = {n: p.start() for n, p in patches.items()}
  mocks["get_pipeline_work_dir"].return_value = tmp_path
  mocks["_is_baseline_import"].return_value = False
  mocks["_apply_changes"].return_value = {"voided": 1, "flagged": 0}
  yield mocks
  for p in patches.values():
    p.stop()


@pytest.mark.unit
class TestLoadAsset:
  def test_success_advances_the_watermark_and_releases_the_lock(self, steps, tmp_path):
    _plan(tmp_path / "extract")
    with patch(_PATCH_LOADER) as Loader:
      Loader.return_value.load.return_value = LoadResult(
        graph_id="kg_test123", source="netsuite", connection_id="conn_ns"
      )
      result = ns_load(build_asset_context(), sync_config())

    kwargs = Loader.return_value.load.call_args.kwargs
    assert kwargs["source"] == "netsuite"
    assert kwargs["duckdb_path"] == tmp_path / "netsuite.duckdb"
    steps["_advance_watermark"].assert_called_once()
    assert steps["_advance_watermark"].call_args.args[2] == datetime(2026, 12, 4, 22, 5)
    summary = steps["_update_last_sync"].call_args.args[2]
    assert summary["status"] == "succeeded"
    assert summary["changes"] == {"voided": 1, "flagged": 0}
    assert result.metadata["voided"] == 1
    steps["release_sync_lock"].assert_called_once()
    steps["record_failed_sync_result"].assert_not_called()

  def test_no_watermark_in_the_plan_leaves_it(self, steps, tmp_path):
    _plan(tmp_path / "extract", next_watermark=None)
    with patch(_PATCH_LOADER) as Loader:
      Loader.return_value.load.return_value = LoadResult(
        graph_id="g", source="netsuite", connection_id="c"
      )
      ns_load(build_asset_context(), sync_config())
    steps["_advance_watermark"].assert_not_called()

  def test_a_failed_load_records_it_and_still_releases(self, steps):
    with patch(_PATCH_LOADER) as Loader:
      Loader.return_value.load.side_effect = RuntimeError("boom")
      with pytest.raises(RuntimeError, match="boom"):
        ns_load(build_asset_context(), sync_config())
    steps["record_failed_sync_result"].assert_called_once()
    steps["_update_last_sync"].assert_not_called()
    steps["_advance_watermark"].assert_not_called()
    steps["release_sync_lock"].assert_called_once()

  def test_a_failed_apply_keeps_the_watermark(self, steps, tmp_path):
    _plan(tmp_path / "extract")
    steps["_apply_changes"].side_effect = RuntimeError("apply")
    with patch(_PATCH_LOADER) as Loader:
      Loader.return_value.load.return_value = LoadResult(
        graph_id="g", source="netsuite", connection_id="c"
      )
      with pytest.raises(RuntimeError, match="apply"):
        ns_load(build_asset_context(), sync_config())
    steps["record_failed_sync_result"].assert_called_once()
    steps["_advance_watermark"].assert_not_called()


@pytest.mark.unit
class TestTransformAsset:
  def test_a_failed_build_ends_the_sync(self, tmp_path):
    with (
      patch(
        "robosystems.adapters.netsuite.pipeline.transform.get_pipeline_work_dir",
        return_value=tmp_path,
      ),
      patch(
        "robosystems.adapters.netsuite.pipeline.transform.end_failed_sync"
      ) as end_failed,
      pytest.raises(RuntimeError, match="dbt build failed"),
    ):
      ns_transform(build_asset_context(), sync_config())
    end_failed.assert_called_once()


@pytest.mark.unit
class TestFiscalYear:
  def _periods(self, extract_dir: Path, rows: list[dict]) -> None:
    extract_dir.mkdir(parents=True, exist_ok=True)
    table = pa.table(
      {
        "startdate": pa.array([r["startdate"] for r in rows], type=pa.string()),
        "isyear": pa.array([r["isyear"] for r in rows], type=pa.string()),
      }
    )
    with open(extract_dir / "raw_accounting_periods.parquet", "wb") as f:
      pq.write_table(table, f)

  def test_the_newest_year_names_the_month(self, tmp_path):
    self._periods(
      tmp_path,
      [
        {"startdate": "2025-07-01", "isyear": "T"},
        {"startdate": "2026-07-01", "isyear": "T"},
        {"startdate": "2026-08-01", "isyear": "F"},
      ],
    )
    assert fiscal_year_start_month(tmp_path) == 7

  def test_january_without_years(self, tmp_path):
    assert fiscal_year_start_month(tmp_path) == 1
    self._periods(tmp_path, [{"startdate": "2026-03-01", "isyear": "F"}])
    assert fiscal_year_start_month(tmp_path) == 1


@pytest.mark.unit
class TestJob:
  def test_the_job_runs_the_three_assets(self):
    components = get_dagster_components()
    assert components["jobs"] == [ns_sync_job]
    keys = {a.key.to_user_string() for a in components["assets"]}
    assert keys == {"ns_extract", "ns_transform", "ns_load"}
    assert ns_sync_job.name == "ns_sync"
