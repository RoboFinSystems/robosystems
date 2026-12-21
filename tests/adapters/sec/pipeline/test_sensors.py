"""Tests for SEC pipeline sensors (incremental pipeline chain).

The sec_processing_sensor is covered in test_sec.py.
This file covers the incremental pipeline chain sensors:
- sec_incremental_pipeline_sensor (download → process loop → graph build, indexes)
- sec_graph_refresh_sensor (graph build → replica refresh)
- sec_incremental_download_schedule
"""

from datetime import UTC, datetime
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import pytest
from dagster import (
  DagsterRunStatus,
  DefaultScheduleStatus,
  RunRequest,
  SkipReason,
  build_schedule_context,
)

from robosystems.adapters.sec.pipeline.sensors import (
  CURRENT_REPORTS_INTRADAY_LOOKBACK_DAYS,
  CURRENT_REPORTS_NIGHTLY_LOOKBACK_DAYS,
  INTRADAY_LOOKBACK_DAYS,
  _get_quarters_to_scan,
  sec_current_reports_intraday_schedule,
  sec_current_reports_sensor,
  sec_graph_refresh_sensor,
  sec_incremental_download_schedule,
  sec_incremental_pipeline_sensor,
  sec_intraday_download_schedule,
)


def _build_run_status_context(
  sensor_name,
  tags=None,
  run_id="run-123",
  job_name="sec_download",
  instance=None,
  get_runs_return=None,
):
  """Build a RunStatusSensorContext with a DagsterEvent for run_status_sensors."""
  from dagster import DagsterInstance, DagsterRun
  from dagster._core.events import DagsterEvent, DagsterEventType

  dagster_run = DagsterRun(
    job_name=job_name,
    run_id=run_id,
    tags=tags or {},
    status=DagsterRunStatus.SUCCESS,
  )

  dagster_event = DagsterEvent(
    event_type_value=DagsterEventType.RUN_SUCCESS.value,
    job_name=job_name,
  )

  from dagster import build_run_status_sensor_context

  if instance is None:
    instance = DagsterInstance.ephemeral()

  if get_runs_return is not None:
    instance.get_runs = lambda **kwargs: get_runs_return

  context = build_run_status_sensor_context(
    sensor_name=sensor_name,
    dagster_event=dagster_event,
    dagster_run=dagster_run,
    dagster_instance=instance,
  )
  return context


@pytest.mark.unit
class TestSecIncrementalPipelineSensor:
  """Tests for sec_incremental_pipeline_sensor.

  This sensor orchestrates: download → process (batched loop) → stage.
  """

  @patch("robosystems.adapters.sec.pipeline.sensors.env")
  def test_skips_in_dev_environment(self, mock_env):
    """Test sensor skips in dev environment."""
    mock_env.ENVIRONMENT = "dev"
    mock_env.STACK_ENVIRONMENT = "dev"

    context = _build_run_status_context(
      sensor_name="sec_incremental_pipeline_sensor",
      tags={"mode": "incremental", "dagster/partition": "2025-Q1"},
    )

    result = list(sec_incremental_pipeline_sensor(context))
    assert len(result) == 0

  @patch("robosystems.adapters.sec.pipeline.sensors.env")
  def test_skips_non_incremental_runs(self, mock_env):
    """Test sensor skips non-incremental pipeline runs."""
    mock_env.ENVIRONMENT = "prod"
    mock_env.STACK_ENVIRONMENT = "prod"

    context = _build_run_status_context(
      sensor_name="sec_incremental_pipeline_sensor",
      tags={"mode": "backfill", "dagster/partition": "2025-Q1"},
    )

    result = list(sec_incremental_pipeline_sensor(context))
    assert len(result) == 0

  @patch("robosystems.adapters.sec.pipeline.sensors.env")
  def test_skips_when_no_partition_key(self, mock_env):
    """Test sensor skips when no partition key in tags."""
    mock_env.ENVIRONMENT = "prod"
    mock_env.STACK_ENVIRONMENT = "prod"

    context = _build_run_status_context(
      sensor_name="sec_incremental_pipeline_sensor",
      tags={"mode": "incremental"},
    )

    result = list(sec_incremental_pipeline_sensor(context))
    assert len(result) == 0

  @patch("robosystems.adapters.sec.pipeline.sensors.env")
  def test_download_triggers_process(self, mock_env):
    """Test download success triggers first process batch."""
    mock_env.ENVIRONMENT = "prod"
    mock_env.STACK_ENVIRONMENT = "prod"

    from dagster import DagsterInstance

    with DagsterInstance.ephemeral() as instance:
      context = _build_run_status_context(
        sensor_name="sec_incremental_pipeline_sensor",
        job_name="sec_download",
        run_id="run-abc123",
        tags={
          "mode": "incremental",
          "dagster/partition": "2025-Q1",
          "batch_id": "20250225-21",
        },
        instance=instance,
        get_runs_return=[],
      )

      result = list(sec_incremental_pipeline_sensor(context))

    assert len(result) == 1
    assert isinstance(result[0], RunRequest)
    assert result[0].job_name == "sec_process"
    assert result[0].partition_key == "2025-Q1"
    assert result[0].tags["mode"] == "incremental"
    assert result[0].tags["batch_id"] == "20250225-21"

  @patch("robosystems.adapters.sec.pipeline.sensors.env")
  def test_skips_when_process_already_running(self, mock_env):
    """Test sensor skips when process job already running for partition."""
    mock_env.ENVIRONMENT = "prod"
    mock_env.STACK_ENVIRONMENT = "prod"

    from dagster import DagsterInstance

    active_run = MagicMock()
    active_run.run_id = "active-run"

    with DagsterInstance.ephemeral() as instance:
      context = _build_run_status_context(
        sensor_name="sec_incremental_pipeline_sensor",
        job_name="sec_download",
        run_id="run-abc123",
        tags={
          "mode": "incremental",
          "dagster/partition": "2025-Q1",
        },
        instance=instance,
        get_runs_return=[active_run],
      )

      result = list(sec_incremental_pipeline_sensor(context))

    assert len(result) == 0

  @patch("robosystems.database.session")
  @patch("robosystems.adapters.sec.pipeline.sensors.env")
  def test_process_retriggers_when_pending_remain(self, mock_env, mock_session_factory):
    """Test process success re-triggers another batch when pending files remain."""
    mock_env.ENVIRONMENT = "prod"
    mock_env.STACK_ENVIRONMENT = "prod"

    # Mock SourceFile query returning pending files for the partition
    mock_session = MagicMock()
    mock_query = MagicMock()
    mock_query.filter.return_value = mock_query
    mock_query.count.return_value = 2
    mock_session.query.return_value = mock_query
    mock_session_factory.return_value = mock_session

    from dagster import DagsterInstance

    with DagsterInstance.ephemeral() as instance:
      context = _build_run_status_context(
        sensor_name="sec_incremental_pipeline_sensor",
        job_name="sec_process",
        run_id="run-proc-001",
        tags={
          "mode": "incremental",
          "dagster/partition": "2025-Q1",
          "quarter": "2025-Q1",
          "batch_id": "20250225-21",
        },
        instance=instance,
        get_runs_return=[],
      )

      result = list(sec_incremental_pipeline_sensor(context))

    assert len(result) == 1
    assert isinstance(result[0], RunRequest)
    assert result[0].job_name == "sec_process"
    assert result[0].partition_key == "2025-Q1"

  @patch("robosystems.database.session")
  @patch("robosystems.adapters.sec.pipeline.sensors.env")
  def test_handles_database_error(self, mock_env, mock_session_factory):
    """Test sensor handles database errors gracefully on process completion."""
    mock_env.ENVIRONMENT = "prod"
    mock_env.STACK_ENVIRONMENT = "prod"
    mock_session_factory.side_effect = Exception("DB connection refused")

    context = _build_run_status_context(
      sensor_name="sec_incremental_pipeline_sensor",
      job_name="sec_process",
      run_id="run-proc-001",
      tags={
        "mode": "incremental",
        "dagster/partition": "2025-Q1",
        "quarter": "2025-Q1",
      },
    )

    result = list(sec_incremental_pipeline_sensor(context))
    assert len(result) == 0  # Returns nothing on DB error


NIGHTLY_TAGS = {
  "mode": "incremental",
  "dagster/partition": "2025-Q1",
  "quarter": "2025-Q1",
  "batch_id": "20250225-21",
}


@pytest.mark.unit
class TestNightlyFanOut:
  """A drained partition starts the graph build, the two text indexes and the
  filer catalog side by side."""

  def _drained(self, get_runs=lambda **kwargs: []):
    from dagster import DagsterInstance

    with (
      patch("robosystems.adapters.sec.pipeline.sensors.env") as mock_env,
      patch("robosystems.database.session") as session,
      DagsterInstance.ephemeral() as instance,
    ):
      mock_env.STACK_ENVIRONMENT = "prod"
      _pending(session, count=0)
      context = _build_run_status_context(
        sensor_name="sec_incremental_pipeline_sensor",
        job_name="sec_process",
        run_id="run-proc-final",
        tags=NIGHTLY_TAGS,
        instance=instance,
        get_runs_return=[],
      )
      instance.get_runs = get_runs
      return {r.job_name: r for r in sec_incremental_pipeline_sensor(context)}

  def test_everything_that_reads_the_processed_filings_starts(self):
    from robosystems.adapters.sec.pipeline.jobs import published_build_config

    requests = self._drained()

    assert set(requests) == {
      "sec_graph_build",
      "sec_catalog",
      "sec_narratives_index",
      "sec_ixbrl_index",
    }
    build = requests.pop("sec_graph_build")
    assert build.run_config == published_build_config()
    assert build.partition_key is None
    # The `quarter` run-queue limit would hold the quarter's process runs
    # behind the build.
    assert "quarter" not in build.tags
    for request in requests.values():
      assert request.partition_key == "2025-Q1"
      ((_, op),) = request.run_config["ops"].items()
      assert op == {"config": {"graph_id": "sec"}}
    assert build.tags["mode"] == "incremental"
    assert all(r.tags["batch_id"] == "20250225-21" for r in requests.values())

  def test_the_requests_do_not_share_run_keys(self):
    keys = [r.run_key for r in self._drained().values()]
    assert len(keys) == len(set(keys)) == 4

  def test_one_already_running_does_not_hold_the_others(self):
    def get_runs(filters=None, **kwargs):
      return [MagicMock()] if filters.job_name == "sec_ixbrl_index" else []

    assert set(self._drained(get_runs)) == {
      "sec_graph_build",
      "sec_catalog",
      "sec_narratives_index",
    }

  def test_only_a_nightly_build_still_queued_stands_in_for_this_one(self):
    asked = []

    def get_runs(filters=None, **kwargs):
      if filters.job_name != "sec_graph_build":
        return []
      asked.append((filters.statuses, filters.tags))
      return [MagicMock()]

    assert "sec_graph_build" not in self._drained(get_runs)
    # One already started read the filings before this night's were there, and
    # one launched by hand carries no mode.
    assert asked == [([DagsterRunStatus.QUEUED], {"mode": "incremental"})]


@pytest.mark.unit
class TestSecGraphRefreshSensor:
  def _run(self, tags, environment="prod", active=()):
    with patch("robosystems.adapters.sec.pipeline.sensors.env") as mock_env:
      mock_env.STACK_ENVIRONMENT = environment
      context = _build_run_status_context(
        sensor_name="sec_graph_refresh_sensor",
        job_name="sec_graph_build",
        run_id="run-build-1",
        tags=tags,
        get_runs_return=list(active),
      )
      return list(sec_graph_refresh_sensor(context))

  def test_a_nightly_build_refreshes_the_replicas(self):
    [request] = self._run({"mode": "incremental", "batch_id": "b"})
    assert request.tags["phase"] == "replica_refresh"
    assert request.tags["batch_id"] == "b"

  def test_a_build_launched_by_hand_does_not(self):
    assert self._run({"graph_build": "sec"}) == []

  def test_a_refresh_under_way_is_not_doubled(self):
    assert self._run({"mode": "incremental"}, active=[MagicMock()]) == []

  def test_nothing_is_refreshed_in_development(self):
    assert self._run({"mode": "incremental"}, environment="dev") == []


@pytest.mark.unit
class TestSecIncrementalDownloadSchedule:
  """Tests for sec_incremental_download_schedule."""

  @patch("robosystems.adapters.sec.pipeline.sensors._get_quarters_to_scan")
  def test_yields_run_requests_per_quarter(self, mock_quarters):
    """Test schedule yields one RunRequest per quarter."""
    mock_quarters.return_value = ["2025-Q1"]

    context = build_schedule_context(
      scheduled_execution_time=datetime(2025, 2, 25, 21, 0, tzinfo=UTC)
    )

    result = list(sec_incremental_download_schedule(context))

    assert len(result) == 1
    assert isinstance(result[0], RunRequest)
    assert result[0].partition_key == "2025-Q1"
    assert result[0].tags["mode"] == "incremental"

  @patch("robosystems.adapters.sec.pipeline.sensors._get_quarters_to_scan")
  def test_yields_single_quarter_keyed_off_et_tick(self, mock_quarters):
    """Hard cut-over: one RunRequest, quarter derived from the ET tick time."""
    mock_quarters.return_value = ["2026-Q2"]

    # 2026-06-30 21:00 ET is already 2026-07-01 in UTC; the schedule must key
    # the quarter off the ET scheduled time, not the container UTC clock.
    sched = datetime(2026, 6, 30, 21, 0, tzinfo=ZoneInfo("America/New_York"))
    context = build_schedule_context(scheduled_execution_time=sched)

    result = list(sec_incremental_download_schedule(context))

    assert len(result) == 1
    assert result[0].partition_key == "2026-Q2"
    mock_quarters.assert_called_once_with(sched)

  @patch("robosystems.adapters.sec.pipeline.sensors._get_quarters_to_scan")
  def test_run_keys_include_batch_id(self, mock_quarters):
    """Test run keys include the batch_id for tracking."""
    mock_quarters.return_value = ["2025-Q1"]

    context = build_schedule_context(
      scheduled_execution_time=datetime(2025, 2, 25, 21, 0, tzinfo=UTC)
    )

    result = list(sec_incremental_download_schedule(context))

    assert result[0].run_key is not None
    assert "sec-incremental" in result[0].run_key
    assert result[0].tags.get("batch_id") is not None

  @patch("robosystems.adapters.sec.pipeline.sensors._get_quarters_to_scan")
  def test_includes_skip_existing_config(self, mock_quarters):
    """Test schedule includes skip_existing=True in config."""
    mock_quarters.return_value = ["2025-Q1"]

    context = build_schedule_context(
      scheduled_execution_time=datetime(2025, 2, 25, 21, 0, tzinfo=UTC)
    )

    result = list(sec_incremental_download_schedule(context))

    run_config = result[0].run_config
    filing_config = run_config["ops"]["sec_raw_filings"]["config"]
    assert filing_config["skip_existing"] is True


@pytest.mark.unit
class TestGetQuartersToScan:
  """Tests for _get_quarters_to_scan helper."""

  @patch("robosystems.adapters.sec.get_quarters_to_scan")
  def test_delegates_to_adapter(self, mock_get_quarters):
    """Test _get_quarters_to_scan delegates to the SEC adapter."""
    mock_get_quarters.return_value = ["2025-Q1"]

    result = _get_quarters_to_scan()

    assert result == ["2025-Q1"]
    mock_get_quarters.assert_called_once()

  @patch("robosystems.adapters.sec.get_quarters_to_scan")
  def test_returns_single_partition_key(self, mock_get_quarters):
    """Hard cut-over: exactly one properly formatted partition key."""
    mock_get_quarters.return_value = ["2026-Q2"]

    result = _get_quarters_to_scan()

    assert isinstance(result, list)
    assert len(result) == 1
    parts = result[0].split("-Q")
    assert len(parts) == 2


@pytest.mark.unit
class TestQuarterSelectionEasternHardCutover:
  """Regression tests for the ET-keyed, single-quarter hard cut-over.

  The bug: quarter was computed from the container's UTC clock, so the 21:00 ET
  run on a quarter's last day (already next-day in UTC) rolled to the next
  quarter and also fired a spurious previous-quarter overlap run.
  """

  def test_last_evening_of_q2_stays_q2(self):
    from robosystems.adapters.sec import get_current_quarter, get_quarters_to_scan

    # 2026-06-30 21:00 ET == 2026-07-01 01:00 UTC — must resolve to Q2, not Q3.
    now = datetime(2026, 6, 30, 21, 0, tzinfo=ZoneInfo("America/New_York"))
    assert get_current_quarter(now) == (2026, 2)
    assert get_quarters_to_scan(now) == ["2026-Q2"]

  def test_first_evening_of_q3_is_q3_only(self):
    from robosystems.adapters.sec import get_quarters_to_scan

    # First day of Q3 — no previous-quarter (Q2) overlap under hard cut-over.
    now = datetime(2026, 7, 1, 21, 0, tzinfo=ZoneInfo("America/New_York"))
    assert get_quarters_to_scan(now) == ["2026-Q3"]

  def test_always_single_quarter(self):
    from robosystems.adapters.sec import get_quarters_to_scan

    # A few days into a new quarter — still exactly one quarter (no overlap).
    now = datetime(2026, 7, 3, 21, 0, tzinfo=ZoneInfo("America/New_York"))
    assert get_quarters_to_scan(now) == ["2026-Q3"]


@pytest.mark.unit
class TestSensorRequestJobsDeclared:
  """Every job a sensor yields must be declared in its ``request_jobs``, or
  Dagster rejects the RunRequest at tick time. Calling the sensor function
  directly (as the other tests do) does NOT exercise that validation, so these
  assert the declaration explicitly.
  """

  def test_pipeline_sensor_declares_all_it_yields(self):
    assert {j.name for j in sec_incremental_pipeline_sensor.jobs} == {
      "sec_process",
      "sec_graph_build",
      "sec_catalog",
      "sec_narratives_index",
      "sec_ixbrl_index",
    }

  def test_refresh_sensor_declares_the_refresh(self):
    names = {j.name for j in sec_graph_refresh_sensor.jobs}
    assert names == {"shared_replicas_refresh"}


@pytest.mark.unit
class TestSecCurrentReportsSensor:
  """download → 8-K capture, a week's look-back."""

  TAGS = {"mode": "incremental", "dagster/partition": "2025-Q4", "batch_id": "b1"}

  def _run(self, job_name, tags=None, active=None):
    from dagster import DagsterInstance

    with DagsterInstance.ephemeral() as instance:
      context = _build_run_status_context(
        sensor_name="sec_current_reports_sensor",
        job_name=job_name,
        run_id="run-abcdef12",
        tags=self.TAGS if tags is None else tags,
        instance=instance,
        get_runs_return=active or [],
      )
      return list(sec_current_reports_sensor(context))

  @patch("robosystems.adapters.sec.pipeline.sensors.env")
  def test_download_triggers_the_capture_with_a_look_back(self, mock_env):
    mock_env.ENVIRONMENT = "prod"
    mock_env.STACK_ENVIRONMENT = "prod"
    [request] = self._run("sec_download")
    assert request.job_name == "sec_current_reports_capture"
    assert request.partition_key == "2025-Q4"
    assert request.tags["mode"] == "incremental"
    assert request.run_config == {
      "ops": {
        "sec_current_reports": {
          "config": {"since_days": CURRENT_REPORTS_NIGHTLY_LOOKBACK_DAYS}
        }
      }
    }

  @patch("robosystems.adapters.sec.pipeline.sensors.env")
  def test_manual_runs_do_not_chain(self, mock_env):
    mock_env.ENVIRONMENT = "prod"
    mock_env.STACK_ENVIRONMENT = "prod"
    assert self._run("sec_download", tags={"dagster/partition": "2025-Q4"}) == []

  @patch("robosystems.adapters.sec.pipeline.sensors.env")
  def test_skips_while_the_next_job_runs(self, mock_env):
    mock_env.ENVIRONMENT = "prod"
    mock_env.STACK_ENVIRONMENT = "prod"
    assert self._run("sec_download", active=[MagicMock()]) == []

  @patch("robosystems.adapters.sec.pipeline.sensors.env")
  def test_an_intraday_capture_in_the_queue_does_not_displace_it(self, mock_env):
    # The intraday capture reads two days back; this is the pass that covers
    # a weekend or a missed night, so it is still asked for.
    mock_env.ENVIRONMENT = "prod"
    mock_env.STACK_ENVIRONMENT = "prod"
    from dagster import DagsterInstance

    def get_runs(filters=None, **kwargs):
      wants_nightly = (filters.tags or {}).get("mode") == "incremental"
      return [] if wants_nightly else [MagicMock()]

    with DagsterInstance.ephemeral() as instance:
      context = _build_run_status_context(
        sensor_name="sec_current_reports_sensor",
        job_name="sec_download",
        run_id="run-abcdef12",
        tags=self.TAGS,
        instance=instance,
        get_runs_return=[],
      )
      instance.get_runs = get_runs
      [request] = list(sec_current_reports_sensor(context))
    assert request.run_config["ops"]["sec_current_reports"]["config"] == {
      "since_days": CURRENT_REPORTS_NIGHTLY_LOOKBACK_DAYS
    }

  @patch("robosystems.adapters.sec.pipeline.sensors.env")
  def test_skips_in_dev(self, mock_env):
    mock_env.ENVIRONMENT = "dev"
    mock_env.STACK_ENVIRONMENT = "dev"
    assert self._run("sec_download") == []


def _pending(session_factory, *, count=None, raises=None):
  """How many files the chain sensor finds pending in the run's partition."""
  if raises is not None:
    session_factory.side_effect = raises
    return
  query = MagicMock()
  query.filter.return_value = query
  query.count.return_value = count
  session = MagicMock()
  session.query.return_value = query
  session_factory.return_value = session


@pytest.mark.unit
class TestIntradayChain:
  """mode=intraday: download → process → filer catalog, and never the graph."""

  TAGS = {"mode": "intraday", "dagster/partition": "2026-Q4", "batch_id": "b-0930"}

  def _run(self, job_name, get_runs=None, tags=None):
    from dagster import DagsterInstance

    with DagsterInstance.ephemeral() as instance:
      context = _build_run_status_context(
        sensor_name="sec_incremental_pipeline_sensor",
        job_name=job_name,
        run_id="run-intra001",
        tags=self.TAGS if tags is None else tags,
        instance=instance,
        get_runs_return=[],
      )
      if get_runs is not None:
        instance.get_runs = get_runs
      return list(sec_incremental_pipeline_sensor(context))

  @patch("robosystems.database.session")
  @patch("robosystems.adapters.sec.pipeline.sensors.env")
  def test_a_download_with_new_files_processes_them(self, mock_env, session):
    mock_env.ENVIRONMENT = "prod"
    mock_env.STACK_ENVIRONMENT = "prod"
    _pending(session, count=3)
    [request] = self._run("sec_download")
    assert request.job_name == "sec_process"
    assert request.partition_key == "2026-Q4"
    assert request.tags["mode"] == "intraday"
    assert request.tags["quarter"] == "2026-Q4"

  @patch("robosystems.database.session")
  @patch("robosystems.adapters.sec.pipeline.sensors.env")
  def test_a_download_with_nothing_new_ends_the_pass(self, mock_env, session):
    mock_env.ENVIRONMENT = "prod"
    mock_env.STACK_ENVIRONMENT = "prod"
    _pending(session, count=0)
    assert self._run("sec_download") == []

  @patch("robosystems.database.session")
  @patch("robosystems.adapters.sec.pipeline.sensors.env")
  def test_an_unreadable_queue_is_processed_rather_than_dropped(
    self, mock_env, session
  ):
    mock_env.ENVIRONMENT = "prod"
    mock_env.STACK_ENVIRONMENT = "prod"
    _pending(session, raises=RuntimeError("database is away"))
    [request] = self._run("sec_download")
    assert request.job_name == "sec_process"

  @patch("robosystems.database.session")
  @patch("robosystems.adapters.sec.pipeline.sensors.env")
  def test_a_drained_pass_ends_at_the_catalog_alone(self, mock_env, session):
    mock_env.ENVIRONMENT = "prod"
    mock_env.STACK_ENVIRONMENT = "prod"
    _pending(session, count=0)
    [request] = self._run("sec_process")
    assert request.job_name == "sec_catalog"
    assert request.partition_key == "2026-Q4"
    assert request.tags["mode"] == "intraday"
    assert request.run_config == {
      "ops": {"sec_filing_catalog": {"config": {"graph_id": "sec"}}}
    }

  @patch("robosystems.database.session")
  @patch("robosystems.adapters.sec.pipeline.sensors.env")
  def test_files_still_pending_get_another_batch(self, mock_env, session):
    mock_env.ENVIRONMENT = "prod"
    mock_env.STACK_ENVIRONMENT = "prod"
    _pending(session, count=1)
    [request] = self._run("sec_process")
    assert request.job_name == "sec_process"
    assert request.tags["mode"] == "intraday"

  @patch("robosystems.database.session")
  @patch("robosystems.adapters.sec.pipeline.sensors.env")
  def test_a_catalog_already_running_is_not_doubled(self, mock_env, session):
    mock_env.ENVIRONMENT = "prod"
    mock_env.STACK_ENVIRONMENT = "prod"
    _pending(session, count=0)
    assert self._run("sec_process", get_runs=lambda **kwargs: [MagicMock()]) == []

  @patch("robosystems.database.session")
  @patch("robosystems.adapters.sec.pipeline.sensors.env")
  def test_an_intraday_process_does_not_stand_in_for_the_nightly_one(
    self, mock_env, session
  ):
    # Its success would end at the catalog, and the night's graph build would
    # never start. The nightly download asks for its own run, which the
    # `quarter` run-queue limit holds behind the intraday one.
    mock_env.ENVIRONMENT = "prod"
    mock_env.STACK_ENVIRONMENT = "prod"
    _pending(session, count=0)

    def get_runs(filters=None, **kwargs):
      mode = (getattr(filters, "tags", None) or {}).get("mode")
      return [MagicMock()] if mode == "intraday" else []

    [request] = self._run(
      "sec_download",
      get_runs=get_runs,
      tags={"mode": "incremental", "dagster/partition": "2026-Q4", "batch_id": "n"},
    )
    assert request.job_name == "sec_process"
    assert request.tags["mode"] == "incremental"


@pytest.mark.unit
class TestSecIntradayDownloadSchedule:
  TICK = datetime(2026, 10, 5, 13, 45, tzinfo=ZoneInfo("America/New_York"))

  @patch("robosystems.adapters.sec.pipeline.sensors._get_quarters_to_scan")
  def test_asks_for_the_look_back_only(self, mock_quarters):
    mock_quarters.return_value = ["2026-Q4"]
    context = build_schedule_context(scheduled_execution_time=self.TICK)
    [request] = list(sec_intraday_download_schedule(context))
    assert request.partition_key == "2026-Q4"
    assert request.tags["mode"] == "intraday"
    assert request.run_key == "sec-intraday-2026-Q4-20261005-1345"
    config = request.run_config["ops"]["sec_raw_filings"]["config"]
    assert config["since_days"] == INTRADAY_LOOKBACK_DAYS
    assert config["skip_existing"] is True

  def test_runs_three_times_a_weekday_and_ships_stopped(self):
    schedule = sec_intraday_download_schedule
    assert schedule.cron_schedule == "45 9,13,17 * * 1-5"
    assert schedule.execution_timezone == "America/New_York"
    assert schedule.default_status == DefaultScheduleStatus.STOPPED

  @patch("robosystems.adapters.sec.pipeline.sensors._get_quarters_to_scan")
  def test_the_nightly_download_still_reads_the_whole_quarter(self, mock_quarters):
    mock_quarters.return_value = ["2026-Q4"]
    context = build_schedule_context(
      scheduled_execution_time=datetime(2026, 10, 5, 21, 0, tzinfo=UTC)
    )
    [request] = list(sec_incremental_download_schedule(context))
    config = request.run_config["ops"]["sec_raw_filings"]["config"]
    assert config["since_days"] is None


@pytest.mark.unit
class TestSecCurrentReportsIntradaySchedule:
  TICK = datetime(2026, 10, 5, 16, 30, tzinfo=ZoneInfo("America/New_York"))

  def _tick(self, active):
    from dagster import DagsterInstance

    # A schedule context rebuilds its instance from a reference, which an
    # ephemeral instance does not have and a patched object would not survive.
    # Entering the context closes that rebuilt instance; left open, it stays
    # Dagster's current instance after the test and breaks later loads.
    with (
      DagsterInstance.local_temp() as instance,
      patch.object(DagsterInstance, "get_runs", return_value=active),
      build_schedule_context(
        instance=instance, scheduled_execution_time=self.TICK
      ) as context,
    ):
      return list(sec_current_reports_intraday_schedule(context))

  @patch("robosystems.adapters.sec.pipeline.sensors._get_quarters_to_scan")
  def test_asks_for_a_short_look_back(self, mock_quarters):
    mock_quarters.return_value = ["2026-Q4"]
    [request] = self._tick(active=[])
    assert isinstance(request, RunRequest)
    assert request.partition_key == "2026-Q4"
    assert request.tags["mode"] == "intraday"
    assert request.run_key == "sec-current-reports-intraday-2026-Q4-20261005-1630"
    assert request.run_config == {
      "ops": {
        "sec_current_reports": {
          "config": {"since_days": CURRENT_REPORTS_INTRADAY_LOOKBACK_DAYS}
        }
      }
    }

  @patch("robosystems.adapters.sec.pipeline.sensors._get_quarters_to_scan")
  def test_a_tick_behind_a_capture_in_flight_is_skipped(self, mock_quarters):
    mock_quarters.return_value = ["2026-Q4"]
    [skipped] = self._tick(active=[MagicMock()])
    assert isinstance(skipped, SkipReason)

  def test_stops_before_the_nightly_hour_and_ships_stopped(self):
    # From 21:00 the nightly download and its week-long capture have the
    # `edgar` slot; a tick then would queue in front of that capture.
    schedule = sec_current_reports_intraday_schedule
    assert schedule.cron_schedule == "*/30 6-20 * * 1-5"
    assert schedule.execution_timezone == "America/New_York"
    assert schedule.default_status == DefaultScheduleStatus.STOPPED
    assert schedule.job_name == "sec_current_reports_capture"
