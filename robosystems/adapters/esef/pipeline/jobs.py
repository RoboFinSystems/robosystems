"""Dagster ESEF pipeline jobs.

Two stages so far: the index snapshot (one walk of filings.xbrl.org's listing)
and the download (one quarter's packages, read from the snapshot). Both are
started by hand; nothing schedules them yet.
"""

from dagster import AssetSelection, define_asset_job

from .configs import esef_quarter_partitions
from .download import esef_raw_filings
from .index import esef_filing_index

# The index is one slow host: the run queue admits one job that reads it at a
# time when this tag is given a limit (tag_concurrency_limits).
INDEX_PULL_TAGS = {"filings_index": "pull"}

esef_index_job = define_asset_job(
  name="esef_index",
  description="Snapshot the filings.xbrl.org index to S3.",
  selection=AssetSelection.assets(esef_filing_index),
  tags={"pipeline": "esef", "phase": "index", **INDEX_PULL_TAGS},
)

esef_download_job = define_asset_job(
  name="esef_download",
  description="Download one quarter's ESEF report packages to S3.",
  selection=AssetSelection.assets(esef_raw_filings),
  partitions_def=esef_quarter_partitions,
  tags={"pipeline": "esef", "phase": "download", **INDEX_PULL_TAGS},
)
