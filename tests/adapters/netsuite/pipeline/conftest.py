"""Pipeline fixtures: the synthetic books read through the fake account into
an extract directory, and built by dbt into ledger tables."""

from __future__ import annotations

from collections.abc import Callable
from datetime import date, datetime
from pathlib import Path

import pytest

from robosystems.adapters.netsuite.client import NetSuiteClient
from robosystems.adapters.netsuite.pipeline.configs import NetSuiteSyncConfig
from robosystems.adapters.netsuite.pipeline.extract import (
  ExtractResult,
  run_extract,
)
from robosystems.adapters.netsuite.pipeline.transform import run_dbt
from tests.adapters.netsuite.conftest import ACCOUNT_ID
from tests.adapters.netsuite.fake_netsuite import FakeNetSuite
from tests.adapters.netsuite.fake_suiteql import FakeSuiteQL, synthetic_books

TODAY = date(2026, 12, 5)

Extract = Callable[..., ExtractResult]
Build = Callable[..., Path]


def sync_config(**overrides) -> NetSuiteSyncConfig:
  values = {
    "graph_id": "kg_test123",
    "connection_id": "conn_ns",
    "user_id": "user_xyz",
    "account_id": ACCOUNT_ID,
  }
  return NetSuiteSyncConfig(**{**values, **overrides})


@pytest.fixture
def books(fake: FakeNetSuite) -> FakeSuiteQL:
  fake.suiteql_db = synthetic_books()
  return fake.suiteql_db


@pytest.fixture
def extract(tba_client: NetSuiteClient, tmp_path: Path) -> Extract:
  """Runs the extract into ``tmp_path/extract`` with a sync's config."""

  def run(*, watermark: datetime | None = None, **config) -> ExtractResult:
    return run_extract(
      tba_client,
      sync_config(**config),
      watermark=watermark,
      extract_dir=tmp_path / "extract",
      today=TODAY,
    )

  return run


@pytest.fixture
def build(tmp_path: Path) -> Build:
  """Runs dbt over ``tmp_path/extract``; returns the DuckDB path."""

  def run(*, subsidiary_id: str = "") -> Path:
    duckdb_path = tmp_path / "netsuite.duckdb"
    duckdb_path.unlink(missing_ok=True)
    run_dbt(
      tmp_path / "extract",
      duckdb_path,
      tmp_path / "dbt_target",
      subsidiary_id=subsidiary_id,
    )
    return duckdb_path

  return run
