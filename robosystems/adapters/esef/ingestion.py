"""Staging and materialization for the ESEF graph.

The SEC lane's two ingestion stages, read from this corpus's Parquet. What the
SEC stager adds from EDGAR (the catalog's tickers, the industry classification
keyed on CIK) has nothing to say about a filer identified by an LEI, so those
two steps are left out.
"""

from typing import Any

from robosystems.adapters.esef import ESEF_GRAPH_ID
from robosystems.adapters.sec.processors.ingestion import XBRLDuckDBGraphProcessor
from robosystems.config.storage.shared import DataSourceType, get_processed_key

ESEF_SOURCE_PREFIX = get_processed_key(DataSourceType.ESEF, "processed")


class ESEFDuckDBGraphProcessor(XBRLDuckDBGraphProcessor):
  """Both ingestion stages, over ``esef/processed``."""

  def __init__(
    self,
    graph_id: str = ESEF_GRAPH_ID,
    source_prefix: str | None = None,
    staging_client: Any = None,
  ):
    super().__init__(
      graph_id=graph_id,
      source_prefix=source_prefix or ESEF_SOURCE_PREFIX,
      staging_client=staging_client,
    )

  async def stamp_entity_identity(self, client: Any, log_progress: Any = None) -> int:
    """No catalog of tickers covers these filers; nothing is stamped."""
    return 0

  async def stamp_entity_industry(
    self, client: Any, log_progress: Any = None
  ) -> tuple[int, int]:
    """The industry classification is keyed on CIK; no filer here has one."""
    return 0, 0
