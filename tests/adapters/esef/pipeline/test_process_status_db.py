"""Which ESEF filing a dead run is blamed on.

Against a real Postgres session. A filing is ``processing`` only while it is
being processed; one that is finished and waiting for the flush is back to
``pending``. So a failed flush blames no filing, and a run that dies inside a
filing leaves exactly that one to be judged.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from robosystems.adapters.esef import ESEF_GRAPH_ID
from robosystems.adapters.esef.pipeline.process import (
  failed_to_retry,
  park_filing,
  start_filing,
)
from robosystems.adapters.sec.pipeline.configs import ERROR_RETRY_MAX_ATTEMPTS
from robosystems.adapters.sec.pipeline.process import recover_stale_processing
from robosystems.adapters.sec.pipeline.sensors import requeue_failed_files
from robosystems.models.core import Graph, SourceFile

pytestmark = pytest.mark.unit

QUARTER = "2031-Q1"
LEI = "529900ABCDEFGHIJKL12"


def _file(session) -> SourceFile:
  if Graph.get_by_id(ESEF_GRAPH_ID, session) is None:
    Graph.create(
      graph_id=ESEF_GRAPH_ID,
      org_id=None,
      graph_name="ESEF",
      graph_type="repository",
      session=session,
    )
  fxo_id = f"{LEI}-2030-12-31-ESEF-FR-{uuid4().hex[:6]}"
  return SourceFile.create(
    graph_id=ESEF_GRAPH_ID,
    storage_key=f"esef/year=2031/{LEI}/{fxo_id}.zip",
    file_type="xbrl_filing",
    session=session,
    partition_key=f"{QUARTER}_{LEI}_{fxo_id}",
    status="pending",
  )


def _recover(session):
  return recover_stale_processing(
    session, f"{QUARTER}_", lambda sf: False, graph_id=ESEF_GRAPH_ID
  )


def _status(session, row: SourceFile) -> str:
  return session.get(SourceFile, row.id).status


def test_a_failed_flush_blames_no_filing(test_db):
  """Every filing of the group finished; the upload is what failed, run after
  run. None of them is left ``processing``, so none is set aside."""
  rows = [_file(test_db) for _ in range(3)]
  for _ in range(ERROR_RETRY_MAX_ATTEMPTS + 1):
    for row in rows:
      start_filing(test_db, row.storage_key)
      park_filing(test_db, row.storage_key)
    assert _recover(test_db) == (0, None)
  assert [_status(test_db, row) for row in rows] == ["pending"] * 3


def test_the_filing_a_run_died_inside_is_the_one_judged(test_db):
  finished, poison = _file(test_db), _file(test_db)
  for _ in range(ERROR_RETRY_MAX_ATTEMPTS):
    start_filing(test_db, finished.storage_key)
    park_filing(test_db, finished.storage_key)
    start_filing(test_db, poison.storage_key)  # the run dies here
    reset, set_aside = _recover(test_db)
  assert set_aside is not None and set_aside.id == poison.id
  assert _status(test_db, poison) == "error"
  assert _status(test_db, finished) == "pending"


def test_recovery_leaves_the_sec_lane_s_files_alone(test_db):
  mine = _file(test_db)
  start_filing(test_db, mine.storage_key)
  # The default repository is sec: an esef filing is not its to reset.
  assert recover_stale_processing(test_db, f"{QUARTER}_", lambda sf: False) == (0, None)
  assert _status(test_db, mine) == "processing"


def test_a_failed_filing_is_tried_again_a_bounded_number_of_times(test_db):
  row = _file(test_db)
  hours_ago = datetime.now(UTC) - timedelta(hours=2)
  for attempt in range(1, ERROR_RETRY_MAX_ATTEMPTS + 1):
    start_filing(test_db, row.storage_key)
    row = test_db.get(SourceFile, row.id)
    row.mark_error(test_db, "the bucket was busy")
    left = 1 if attempt < ERROR_RETRY_MAX_ATTEMPTS else 0
    assert failed_to_retry(test_db, f"{QUARTER}_") == left
    # Not at once, and never by the sec lane.
    assert requeue_failed_files(test_db, QUARTER, ESEF_GRAPH_ID) == 0
    row.last_attempt_at = hours_ago
    test_db.commit()
    assert requeue_failed_files(test_db, QUARTER) == 0
    again = requeue_failed_files(test_db, QUARTER, ESEF_GRAPH_ID)
    assert again == left
  assert _status(test_db, row) == "error"
