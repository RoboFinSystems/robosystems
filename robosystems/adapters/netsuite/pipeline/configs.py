"""NetSuite pipeline configuration."""

from dagster import Config


class NetSuiteSyncConfig(Config):
  """Configuration for the NetSuite sync pipeline."""

  graph_id: str
  connection_id: str
  user_id: str
  # The account id (``1234567`` or ``1234567_SB1``); empty takes the
  # connection's ``realm_id``.
  account_id: str = ""
  # A OneWorld subsidiary to load alone; empty loads every subsidiary, which
  # must then all keep their books in USD.
  subsidiary_id: str = ""
  # The accounting book to read; empty reads the only one, and refuses an
  # account where lines arrive from more than one (Multi-Book Accounting).
  accounting_book_id: str = ""
  full_rebuild: bool = False
  lookback_days: int = 60
  since_date: str = ""
  # Lock token acquired by the API; the load releases it. Empty when Valkey
  # was down at acquire time.
  sync_lock_id: str = ""
  # A scheduled sync nobody asked for (see QBSyncConfig.unattended).
  unattended: bool = False
