"""Where the ESEF process stage writes, and what it reuses from the SEC lane."""

import pytest

from robosystems.adapters.esef.pipeline.configs import ESEFProcessConfig
from robosystems.adapters.esef.pipeline.process import get_part_key


@pytest.mark.unit
def test_part_files_land_under_the_esef_processed_prefix_by_quarter():
  key = get_part_key("2026-Q2", "nodes/Fact")
  assert key.startswith("esef/processed/filed=2026-Q2/nodes/Fact/part_")
  assert key.endswith(".parquet")
  # Each part file has its own name, so a second run never overwrites a first.
  assert key != get_part_key("2026-Q2", "nodes/Fact")


@pytest.mark.unit
def test_a_batch_is_flushed_in_smaller_groups_than_it_is_read_in():
  config = ESEFProcessConfig()
  assert 0 < config.flush_every < config.batch_size
