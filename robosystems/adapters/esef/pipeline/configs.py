"""Partitions and run configs for the ESEF pipeline."""

from datetime import UTC, datetime

from dagster import Config, StaticPartitionsDefinition

# The index opened in 2021. A filing belongs to the quarter the index added
# it in: the one date every index entry has, and one that never changes.
ESEF_START_YEAR = 2021

# Through next year's Q4, computed at import, so a deploy keeps accepting new
# partition keys past Jan 1.
_current_year = datetime.now(UTC).year
ESEF_QUARTERS = [
  f"{year}-Q{q}"
  for year in range(ESEF_START_YEAR, _current_year + 2)
  for q in range(1, 5)
]
esef_quarter_partitions = StaticPartitionsDefinition(ESEF_QUARTERS)


class ESEFIndexConfig(Config):
  """One walk of the index.

  The default walk reads only what the index added since the last complete
  walk. A first walk reads every entry and runs to hours.
  """

  # Read every entry again instead of stopping at the last walk's newest.
  full: bool = False
  # Walk only these countries (ISO codes). Such a walk adds to the snapshot
  # but cannot say what is newest in the whole index, so it leaves the cursor
  # where it was.
  countries: list[str] = []
  page_size: int = 500
  max_filings: int = 0  # stop after this many entries (0 = no limit); for tests
  dry_run: bool = False  # walk and count, write nothing


class ESEFProcessConfig(Config):
  """One batch of one quarter's packages to parquet."""

  batch_size: int = 100
  # Upload and mark success after this many filings, so a run that dies loses
  # no more than these.
  flush_every: int = 25
  continue_on_error: bool = True


class ESEFDownloadConfig(Config):
  """Download one quarter's packages, as the index snapshot lists them."""

  skip_existing: bool = True
  leis: list[str] = []  # only these filers (empty = all)
  max_filings: int = 0  # 0 = no limit
  dry_run: bool = False  # list what would be downloaded, fetch nothing
