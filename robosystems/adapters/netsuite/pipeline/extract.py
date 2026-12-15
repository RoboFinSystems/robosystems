"""NetSuite extract asset: SuiteQL → raw parquet and a change plan.

Reference tables (subsidiaries, accounts, periods, parties, segments) are
read whole each sync. Transaction headers are read for the sync's window
(see ``changes.plan_window``) by keyset on ``id``, and their posting GL
lines by chunks of header ids. Amounts come from
``transactionaccountingline``, so they are already in the subsidiary's base
currency, whatever currency a transaction was entered in.

No ``from __future__ import annotations`` here: Dagster resolves the asset's
config annotation at decoration time.
"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from dagster import AssetExecutionContext, MaterializeResult, asset

from robosystems.adapters.netsuite import queries
from robosystems.adapters.netsuite.client import (
  NetSuiteClient,
  NetSuiteError,
  NetSuiteRequestError,
)
from robosystems.adapters.netsuite.client.suiteql import chunks, iter_keyset
from robosystems.adapters.netsuite.credentials import credential_source_for
from robosystems.logger import logger

from .changes import (
  PLAN_FILE,
  ChangePlan,
  deletions_since,
  format_watermark,
  next_watermark,
  plan_window,
  window_start,
  write_plan,
)
from .configs import NetSuiteSyncConfig
from .sync_state import end_failed_sync
from .utils import get_pipeline_work_dir, write_raw_tables

# Header ids per lines query: keeps the IN list short and each chunk's line
# count far below any offset limit.
LINE_CHUNK_SIZE = 100

_SEGMENT_TABLES: dict[str, queries.Segment] = {
  "raw_departments": "department",
  "raw_classes": "classification",
  "raw_locations": "location",
}


class MultiCurrencyNotSupportedError(Exception):
  """The ledger mapping is USD-only, as QuickBooks' is: books kept in another
  base currency would load silently wrong, so they are refused."""


class SubsidiaryRequiredError(Exception):
  """A OneWorld account with more than one subsidiary, and a connection that
  names none. A synced ledger keeps the group parent's books only; summing
  every subsidiary would count intercompany balances with no eliminations,
  so the sync refuses until the connection names one."""


class MultipleAccountingBooksError(Exception):
  """Lines arrived from more than one accounting book; reading them all would
  count every amount once per book."""


@dataclass
class ExtractResult:
  plan: ChangePlan
  counts: dict[str, int]
  subsidiaries_in_scope: list[str]


def run_extract(
  client: NetSuiteClient,
  config: NetSuiteSyncConfig,
  *,
  watermark: datetime | None,
  extract_dir: Path,
  today: date,
  log: Any = logger,
) -> ExtractResult:
  """Read one sync's worth of NetSuite into ``extract_dir``."""
  # A plan is written last; the previous sync's must not outlive a failed
  # extract into the next load.
  (extract_dir / PLAN_FILE).unlink(missing_ok=True)

  subsidiaries, in_scope = check_base_currency(client, config.subsidiary_id, log=log)

  # Taken before anything is read: whatever changes during the read is
  # newer, and the next sync reads it again.
  latest = _first(client.suiteql(queries.latest_modified())).get("latest")

  window = plan_window(
    full_rebuild=config.full_rebuild,
    since_date=config.since_date,
    lookback_days=config.lookback_days,
    watermark=watermark,
    today=today,
  )
  log.info(
    f"NetSuite extract: window={window.kind} from {window_start(window) or 'start'}"
  )

  tables: dict[str, list[dict[str, Any]]] = {
    "raw_subsidiaries": subsidiaries,
    "raw_account_types": client.suiteql(queries.account_types()),
    "raw_accounts": _keyset(client, queries.accounts),
    "raw_accounting_periods": _keyset(client, queries.accounting_periods),
    "raw_customers": _keyset(client, queries.customers),
    "raw_vendors": _keyset(client, queries.vendors),
    "raw_employees": _keyset(client, queries.employees),
  }
  for name, table in _SEGMENT_TABLES.items():
    tables[name] = _keyset(client, lambda after, t=table: queries.segment(t, after))

  headers = _keyset(client, lambda after: queries.transactions(window, after))
  tables["raw_transactions"] = headers
  tables["raw_transaction_lines"] = fetch_lines(
    client,
    [str(h["id"]) for h in headers],
    accounting_book_id=config.accounting_book_id,
    subsidiary_id=config.subsidiary_id,
  )

  plan = ChangePlan(
    mode=window.kind,
    window_start=window_start(window),
    watermark=format_watermark(watermark),
    next_watermark=next_watermark(latest),
    voids=[
      {
        "id": str(h["id"]),
        "type": h.get("type"),
        "last_modified": h.get("lastmodifieddate"),
        # A void with a reversal link was undone by a reversing journal,
        # which syncs as its own transaction; only a zero void is retracted.
        "reversed": bool(h.get("reversal")),
      }
      for h in headers
      if h.get("voided") == "T"
    ],
  )
  _plan_deletions(client, plan, watermark, log=log)

  counts = write_raw_tables(extract_dir, tables)
  write_plan(extract_dir, plan)
  log.info(
    f"NetSuite extract complete: {counts['raw_transactions']} transactions, "
    f"{counts['raw_transaction_lines']} lines, {len(plan.voids)} voided, "
    f"{len(plan.deletions)} deleted → {extract_dir}"
  )
  return ExtractResult(plan=plan, counts=counts, subsidiaries_in_scope=in_scope)


_SINGLE_CURRENCY_WARNING = (
  "NetSuite currency table not readable (Multiple Currencies is off, or the "
  "role lacks the Currency permission); loading the books as USD without "
  "checking"
)


def check_base_currency(
  client: NetSuiteClient, subsidiary_id: str, *, log: Any = logger
) -> tuple[list[dict[str, Any]], list[str]]:
  """The subsidiaries, and the id of the one this sync loads, once it is
  known to keep its books in USD. That is the connection's ``subsidiary_id``,
  or the account's only non-elimination subsidiary; an account with more
  than one and no choice is refused (`SubsidiaryRequiredError`).

  An account that refuses the subsidiary table has its single base currency
  checked instead. An account with Multiple Currencies off has no currency
  table at all: its books are in one currency whose symbol SuiteQL can't
  show, so the sync goes ahead with a warning.
  """
  try:
    subsidiaries = client.suiteql(queries.subsidiaries())
  except NetSuiteRequestError as exc:
    log.info(f"No subsidiary table ({exc.code}); checking the base currency")
    try:
      rows = client.suiteql(queries.base_currency())
    except NetSuiteRequestError:
      log.warning(_SINGLE_CURRENCY_WARNING)
      return [], []
    base = sorted({str(r.get("symbol") or "") for r in rows})
    if base != ["USD"]:
      raise MultiCurrencyNotSupportedError(
        f"NetSuite account base currency is {', '.join(base) or 'unknown'}; "
        "only USD books are supported."
      ) from exc
    return [], []

  if subsidiary_id:
    in_scope = [s for s in subsidiaries if str(s.get("id")) == subsidiary_id]
    if not in_scope:
      raise ValueError(f"NetSuite subsidiary {subsidiary_id} not found")
  else:
    in_scope = [s for s in subsidiaries if s.get("iselimination") != "T"]
    if len(in_scope) > 1:
      ids = ", ".join(str(s.get("id")) for s in in_scope)
      raise SubsidiaryRequiredError(
        f"NetSuite account has {len(in_scope)} subsidiaries ({ids}); set "
        "subsidiary_id on the connection to load one. Loading them together "
        "would sum intercompany balances without eliminations."
      )

  currency_ids = sorted({str(s["currency"]) for s in in_scope if s.get("currency")})
  symbols: dict[str, str] = {}
  if currency_ids:
    try:
      rows = client.suiteql(queries.currencies(currency_ids))
    except NetSuiteRequestError:
      # One subsidiary is loaded at most, so one currency is in play.
      log.warning(_SINGLE_CURRENCY_WARNING)
      return subsidiaries, [str(s.get("id")) for s in in_scope]
    symbols = {str(r.get("id")): str(r.get("symbol") or "") for r in rows}
  for s in subsidiaries:
    s["currency_symbol"] = symbols.get(str(s.get("currency")))

  offending = sorted(
    f"{s.get('name') or s.get('id')} ({s.get('currency_symbol') or 'unknown'})"
    for s in in_scope
    if s.get("currency_symbol") != "USD"
  )
  if offending:
    raise MultiCurrencyNotSupportedError(
      f"NetSuite subsidiaries keep books in non-USD currencies: "
      f"{', '.join(offending)}. Only USD books are supported."
    )
  return subsidiaries, [str(s.get("id")) for s in in_scope]


def fetch_lines(
  client: NetSuiteClient,
  transaction_ids: list[str],
  *,
  accounting_book_id: str = "",
  subsidiary_id: str = "",
) -> list[dict[str, Any]]:
  """The posting lines of ``transaction_ids``; refuses lines from more than
  one accounting book unless one was chosen."""
  lines: list[dict[str, Any]] = []
  for chunk in chunks(transaction_ids, LINE_CHUNK_SIZE):
    lines.extend(
      client.iter_suiteql(
        queries.transaction_lines(
          list(chunk),
          accounting_book_id=accounting_book_id,
          subsidiary_id=subsidiary_id,
        )
      )
    )
  if not accounting_book_id:
    books = {
      str(book) for line in lines if (book := line.get("accountingbook")) is not None
    }
    if len(books) > 1:
      raise MultipleAccountingBooksError(
        f"NetSuite lines arrived from accounting books {sorted(books)}; set "
        "accounting_book_id to the primary book."
      )
  return lines


def _plan_deletions(
  client: NetSuiteClient,
  plan: ChangePlan,
  watermark: datetime | None,
  *,
  log: Any,
) -> None:
  """Deleted records since the watermark, even on a full rebuild. A failure
  is recorded on the plan, not raised: the rest of the sync still stands."""
  if watermark is None:
    plan.reason = "no_watermark"
    return
  try:
    rows = client.suiteql(queries.deleted_records(deletions_since(watermark)))
  except NetSuiteError as exc:
    log.warning(f"Could not read NetSuite deletions: {exc}")
    plan.reason = f"deleted_records_unavailable: {exc.code or exc.status}"
    return
  candidates = [r for r in rows if r.get("recordid") is not None]
  # Record ids repeat across record types (a customer and a transaction can
  # share one), so a deletion counts only once no transaction holds its id.
  ids = sorted({str(r["recordid"]) for r in candidates}, key=int)
  still_there: set[str] = set()
  for chunk in chunks(ids, LINE_CHUNK_SIZE):
    still_there.update(
      str(r.get("id")) for r in client.suiteql(queries.transaction_ids(list(chunk)))
    )
  plan.deletions_checked = True
  plan.deletions = [
    {
      "id": str(r["recordid"]),
      "type": r.get("type"),
      "deleted_at": r.get("deleteddate"),
    }
    for r in candidates
    if str(r["recordid"]) not in still_there
  ]
  if still_there:
    log.info(
      f"{len(still_there)} deleted record id(s) still name a live transaction; "
      "those deletions were of other record types"
    )


def _keyset(
  client: NetSuiteClient, build_sql: Callable[[str], str]
) -> list[dict[str, Any]]:
  # The whole table in memory: fine for a first version, but a full rebuild
  # of a large account holds every header and line at once. Streaming the
  # pages into the Parquet writer is a follow-up.
  return list(iter_keyset(client, build_sql))


def _first(rows: list[dict[str, Any]]) -> dict[str, Any]:
  return rows[0] if rows else {}


@asset(
  group_name="ns_pipeline",
  description="Extract data from NetSuite (SuiteQL) to parquet files",
  kinds={"netsuite"},
  metadata={
    "pipeline": "netsuite",
    "stage": "extract",
  },
)
def ns_extract(
  context: AssetExecutionContext,
  config: NetSuiteSyncConfig,
) -> MaterializeResult:
  try:
    return _run_ns_extract(context, config)
  except BaseException as exc:
    # BaseException: a stopped run raises DagsterExecutionInterruptedError.
    end_failed_sync(context, config, exc)
    raise


def _run_ns_extract(
  context: AssetExecutionContext,
  config: NetSuiteSyncConfig,
) -> MaterializeResult:
  from robosystems.database import SessionFactory
  from robosystems.models.core.connection.connection import Connection
  from robosystems.models.core.connection.connection_credentials import (
    ConnectionCredentials,
  )

  with SessionFactory() as session:
    creds = ConnectionCredentials.get_by_connection_id(config.connection_id, session)
    if not creds:
      raise ValueError(f"No credentials found for connection {config.connection_id}")
    stored = creds.get_credentials()
    connection = Connection.get_by_id(config.connection_id, session)
    watermark = connection.last_cdc_watermark if connection is not None else None
    account_id = config.account_id or (
      str(connection.realm_id or "") if connection is not None else ""
    )

  if not account_id:
    raise ValueError("account_id is required for NetSuite extraction")

  context.log.info(
    f"Extracting NetSuite data for graph={config.graph_id}, "
    f"connection={config.connection_id}, account={account_id}, "
    f"full_rebuild={config.full_rebuild}"
  )
  extract_dir = get_pipeline_work_dir(config.graph_id, config.connection_id) / "extract"
  credentials = credential_source_for(
    account_id, stored, connection_id=config.connection_id
  )
  with NetSuiteClient(credentials) as client:
    result = run_extract(
      client,
      config,
      watermark=watermark,
      extract_dir=extract_dir,
      today=datetime.now(UTC).date(),
      log=context.log,
    )

  plan = result.plan
  return MaterializeResult(
    metadata={
      "extract_path": str(extract_dir),
      "graph_id": config.graph_id,
      "account_id": account_id,
      "mode": plan.mode,
      "window_start": plan.window_start or "",
      "deletions_checked": plan.deletions_checked,
      "deletions_reason": plan.reason or "",
      "deletions": len(plan.deletions),
      "voids": len(plan.voids),
      "subsidiaries": ",".join(result.subsidiaries_in_scope),
      "full_rebuild": config.full_rebuild,
      **result.counts,
    }
  )
