"""How fast the disk under a graph build is, in a few minutes.

A graph load is mostly small reads all over a large file, and one that is
waiting on its disk takes hours to say so. This runs in the build's own task,
on the build's disk and on the task's own beside it, before a build is trusted
to a disk that has not carried one.
"""

import os
import random
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory, gettempdir
from typing import Any

from dagster import Config, OpExecutionContext, op

from robosystems.config import env

CHUNK = 8 * 1024**2
PAGE = 4096
READERS = 64


class DiskTestConfig(Config):
  """``gigabytes`` is written once to each disk; the task's own holds 21 GB."""

  gigabytes: float = 8
  seconds: float = 20


def _forget(handle: int) -> None:
  """Have the reads that follow come from the disk, not from memory."""
  advise = getattr(os, "posix_fadvise", None)
  if advise:
    advise(handle, 0, 0, os.POSIX_FADV_DONTNEED)


def _write(path: Path, size: int) -> float:
  """MiB a second, to the disk and not only to memory."""
  chunk = os.urandom(CHUNK)
  start = time.perf_counter()
  with path.open("wb", buffering=0) as out:
    for _ in range(size // CHUNK):
      out.write(chunk)
    os.fsync(out.fileno())
  return size / 1024**2 / (time.perf_counter() - start)


def _random_reads(path: Path, size: int, readers: int, seconds: float) -> float:
  """Reads of one page a second, by that many readers at once."""
  handle = os.open(path, os.O_RDONLY)
  advise = getattr(os, "posix_fadvise", None)
  if advise:
    # Without this the kernel reads ahead, and counts for more than was asked.
    advise(handle, 0, 0, os.POSIX_FADV_RANDOM)
  _forget(handle)
  start = time.perf_counter()
  end = start + seconds

  def read(seed: int) -> int:
    pick, done = random.Random(seed), 0
    while time.perf_counter() < end:
      os.pread(handle, PAGE, pick.randrange(size // PAGE) * PAGE)
      done += 1
    return done

  try:
    with ThreadPoolExecutor(readers) as pool:
      total = sum(pool.map(read, range(readers)))
    return total / (time.perf_counter() - start)
  finally:
    os.close(handle)


def measure(folder: Path, size: int, seconds: float) -> dict[str, float]:
  """What a new file in this folder is written and read at."""
  folder.mkdir(parents=True, exist_ok=True)
  size = max(size // CHUNK, 1) * CHUNK
  with TemporaryDirectory(dir=folder) as scratch:
    path = Path(scratch) / "disk-test"
    return {
      "write_mib_per_second": round(_write(path, size), 1),
      "reads_per_second_one_reader": round(_random_reads(path, size, 1, seconds)),
      f"reads_per_second_{READERS}_readers": round(
        _random_reads(path, size, READERS, seconds)
      ),
    }


@op
def measure_build_disks(
  context: OpExecutionContext, config: DiskTestConfig
) -> dict[str, Any]:
  """Measure the build's disk, then the task's own."""
  size = int(config.gigabytes * 1024**3)
  found = {}
  for name, folder in (
    ("build", Path(env.DUCKDB_STAGING_PATH)),
    ("own", Path(gettempdir())),
  ):
    found[name] = measure(folder, size, config.seconds)
    context.log.info(f"{name} disk, {folder}: {found[name]}")
  context.add_output_metadata(found)
  return found
