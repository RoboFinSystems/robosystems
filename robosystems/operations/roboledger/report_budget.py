"""A received report's budget: how much work one report may cost.

Reading, converting and laying out a report costs memory and time that no
count of its parts bounds, so the work is rehearsed first in a process of
its own (``report_work``) under a ceiling on both. A report that passes is
then loaded here, where the same work is known to fit; one that does not is
refused as too large, whichever part of it grew.
"""

from __future__ import annotations

import json
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psutil

from robosystems.logger import logger
from robosystems.operations.roboledger import report_work
from robosystems.operations.roboledger.report_work import ReportImportRefusedError

# Resident memory of the rehearsal, interpreter included. A large annual
# filing takes about a fifth of this.
MAX_REHEARSAL_BYTES = 400 * 1024 * 1024
MAX_REHEARSAL_SECONDS = 30.0
# The rehearsal is stopped when its memory in use passes the ceiling above.
# Its address space is capped as well, at this much room, by the kernel
# (on Linux, which is what the platform runs on; elsewhere only the watch).
_ADDRESS_SPACE_ROOM = 2 * MAX_REHEARSAL_BYTES
# One rehearsal at a time in a process, and two reports loading, so their
# memory never adds up to more than the process has. The wait for a turn is
# short, so a call that waits and then runs still answers inside a load
# balancer's idle timeout.
SLOT_WAIT_SECONDS = 10.0
_POLL_SECONDS = 0.05

_slot = threading.BoundedSemaphore(1)
_loading = threading.BoundedSemaphore(2)
_WORKER = Path(report_work.__file__)


@dataclass(frozen=True)
class Rehearsal:
  """A report that fits the budget: the holon to load, and the number of
  values it was built from when it was built here."""

  holon_text: str
  built_facts: int | None


def _too_large(detail: str) -> ReportImportRefusedError:
  return ReportImportRefusedError(
    [
      {
        "code": "too_large",
        "message": f"The report is too large to load: {detail}",
      }
    ]
  )


def _busy() -> ReportImportRefusedError:
  return ReportImportRefusedError(
    [
      {
        "code": "busy",
        "message": "Other reports are being loaded. Try again in a moment.",
      }
    ]
  )


@contextmanager
def loading() -> Iterator[None]:
  """Hold one of the places a report loads in: a report that passed its
  rehearsal is read again here, and only so many are held at once."""
  if not _loading.acquire(timeout=SLOT_WAIT_SECONDS):
    raise _busy()
  try:
    yield
  finally:
    _loading.release()


def rehearse(
  *,
  holon: str | None = None,
  tavi: str | None = None,
  rows: dict[str, Any] | None = None,
  limits: dict[str, int] | None = None,
  check: dict[str, Any] | None = None,
) -> Rehearsal:
  """Run the report's work under the budget and return the holon to load.

  Give one of ``holon``, ``tavi`` (with the ``limits`` on its counts) or
  ``rows``. ``check`` carries the options the import will check with, or None
  when it will not check. Raises ``ReportImportRefusedError`` for a report that
  cannot be read or built, or that costs more than one report may.
  """
  if holon is not None and len(holon.encode("utf-8")) > report_work.MAX_HOLON_BYTES:
    raise ReportImportRefusedError(
      [
        {
          "code": "too_large",
          "message": (
            "The file is larger than "
            f"{report_work.MAX_HOLON_BYTES // (1024 * 1024)} MB."
          ),
        }
      ]
    )
  job = json.dumps(
    {
      "holon": holon,
      "tavi": tavi,
      "rows": rows,
      "limits": limits,
      "check": check,
      "address_space": _ADDRESS_SPACE_ROOM,
    }
  ).encode("utf-8")
  if not _slot.acquire(timeout=SLOT_WAIT_SECONDS):
    raise _busy()
  try:
    result = _run(job)
  finally:
    _slot.release()
  if "refused" in result:
    raise ReportImportRefusedError(result["refused"])
  if result["rows"] > report_work.MAX_REPORT_ROWS:
    raise _too_large(
      f"it would write {result['rows']} rows, counting each value on every "
      "section that presents it, and a report writes at most "
      f"{report_work.MAX_REPORT_ROWS}."
    )
  built = result["holon"]
  return Rehearsal(
    holon_text=built if built is not None else (holon or ""),
    built_facts=result["facts"],
  )


def _run(job: bytes) -> dict[str, Any]:
  """One rehearsal in its own process, stopped at the memory or time ceiling."""
  # -I: no environment, no user site and no script directory on the path. The
  # empty environment keeps every credential out of a process that reads a
  # caller's file.
  process = subprocess.Popen(
    [sys.executable, "-I", str(_WORKER)],
    stdin=subprocess.PIPE,
    stdout=subprocess.PIPE,
    stderr=subprocess.PIPE,
    env={},
  )
  deadline = time.monotonic() + MAX_REHEARSAL_SECONDS
  stopped: str | None = None
  try:
    watched = psutil.Process(process.pid)
    pending: bytes | None = job
    while True:
      try:
        out, err = process.communicate(pending, timeout=_POLL_SECONDS)
        break
      except subprocess.TimeoutExpired:
        # The input is taken on the first call; a retry only waits.
        pending = None
      if stopped is None:
        if time.monotonic() > deadline:
          stopped = f"reading it takes longer than {MAX_REHEARSAL_SECONDS:.0f} seconds."
        elif _resident(watched) > MAX_REHEARSAL_BYTES:
          stopped = (
            "reading it takes more than "
            f"{MAX_REHEARSAL_BYTES // (1024 * 1024)} MB of memory."
          )
        if stopped is not None:
          process.kill()
  finally:
    # Whatever ended the wait, the process does not outlive it.
    if process.poll() is None:
      process.kill()
      process.communicate()
  if stopped is not None:
    raise _too_large(stopped)
  if process.returncode == report_work.OUT_OF_MEMORY:
    raise _too_large("reading it takes more memory than one report may.")
  if process.returncode != 0:
    logger.error(
      f"Report rehearsal exited {process.returncode}: "
      f"{err.decode('utf-8', 'replace')[-2000:]}"
    )
    raise RuntimeError("The report could not be read.")
  return json.loads(out)


def _resident(process: psutil.Process) -> int:
  try:
    return process.memory_info().rss
  except psutil.Error:
    return 0
