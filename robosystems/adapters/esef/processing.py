"""Process one ESEF report package into in-memory parquet tables.

The package is loaded with xbrlkit, which reads a report package as filed: the
report under ``reports/``, the filer's own taxonomy beside it. What EDGAR would
say about a filing comes here from the index's record of it, stored beside the
package by the download stage.
"""

import gc
import json
import os
import tempfile
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING, Any

from robosystems.adapters.sec.processors.processing import ProcessedFilingResult
from robosystems.adapters.sec.processors.xbrl_graph import XBRLGraphProcessor
from robosystems.logger import logger

if TYPE_CHECKING:
  from xbrlkit.serialize.lpg import GraphTables

FILINGS_BASE_URL = "https://filings.xbrl.org"

# The same tables the SEC lane writes: the reporting schema.
SCHEMA_CONFIG = {
  "name": "ESEF Database Schema",
  "description": "Complete financial reporting schema with XBRL taxonomy support",
  "base_schema": "base",
  "extensions": ["roboledger"],
}

_PRIMARY_STATEMENTS = frozenset(
  {"balance_sheet", "income_statement", "cash_flow_statement", "equity_statement"}
)


def index_record_key(storage_key: str) -> str:
  """The raw key of the index's record of a filing, beside its package."""
  return storage_key.removesuffix(".zip") + ".json"


def filing_system(fxo_id: str) -> str | None:
  """The filing system an index id names: ``…-2025-12-31-ESEF-GB-0`` is an
  ESEF report. The id ends ``-<system>-<country>-<sequence>``."""
  parts = fxo_id.rsplit("-", 3)
  return parts[1] if len(parts) == 4 and parts[1] else None


def _iso_day(value: str | None) -> date | None:
  try:
    return date.fromisoformat((value or "").strip()[:10])
  except ValueError:
    return None


def filing_day(record: dict[str, Any]) -> tuple[date | None, str | None]:
  """The day a report was filed, and where that day comes from.

  The index knows when some reports were published. For the rest, the day the
  index added the report is the nearest thing it records, and it is later
  than the filing by however long the index took to find it.
  """
  published = _iso_day(record.get("published"))
  if published is not None:
    return published, "published"
  added = _iso_day(record.get("date_added"))
  return (added, "date_added") if added is not None else (None, None)


def apply_index_identity(model: Any, record: dict[str, Any], lei: str) -> None:
  """Give a loaded report the identity the index holds for it, in place.

  A package says nothing of when it was filed or what the index calls it, and
  as loaded its address is a temporary path. The graph keys the report, its
  facts and its dimensions on that address, so it is set to the report's own
  address on the index: the same on every run.
  """
  filing, entity = model.filing, model.entity
  fxo_id = str(record["fxo_id"])
  filing.accession = fxo_id
  filing.cik = lei
  report_path = record.get("report_url") or record.get("package_url") or f"/{fxo_id}"
  filing.report_uri = (
    report_path
    if str(report_path).startswith("http")
    else f"{FILINGS_BASE_URL}{report_path}"
  )
  filing.form = filing.form or filing_system(fxo_id)
  period_end = _iso_day(record.get("period_end"))
  if period_end is not None:
    filing.report_date = period_end
    filing.fiscal_year_focus = filing.fiscal_year_focus or str(period_end.year)
    filing.fiscal_year_end_month = filing.fiscal_year_end_month or str(period_end.month)
  filed, _ = filing_day(record)
  if filed is not None:
    filing.filing_date = filed
  name = record.get("name") or None
  if name:
    entity.name = entity.name or name
    entity.legal_name = entity.legal_name or name


def scope_own_taxonomy(tables: GraphTables, namespace: str | None, lei: str) -> None:
  """Make the filer's own taxonomy and elements its own nodes, in place.

  xbrlkit derives an element's id from its namespace and name, which takes the
  namespace to be the filer's. In this corpus it may not be: filing software
  leaves its template's namespace in place, so companies with nothing to do
  with each other share one, and their elements would become one node under
  whichever prefix loaded last. The id of anything in the filer's namespace
  takes the LEI as well. The URI is left as filed.
  """
  if not namespace:
    return
  from xbrlkit.serialize.lpg import graph_id

  own: dict[str, str] = {}
  for kind, rows, mine in (
    ("element", tables.nodes["Element"], lambda uri: uri.startswith(f"{namespace}#")),
    ("taxonomy", tables.nodes["Taxonomy"], lambda uri: uri == namespace),
  ):
    for row in rows:
      uri = str(row["uri"] or "")
      if mine(uri):
        scoped = graph_id(kind, f"{lei}:{uri}")
        own[row["identifier"]] = scoped
        row["identifier"] = scoped
  for rows in tables.relationships.values():
    for row in rows:
      row["from"] = own.get(row["from"], row["from"])
      row["to"] = own.get(row["to"], row["to"])


class ESEFGraphProcessor(XBRLGraphProcessor):
  """The SEC lane's processor, from the parsed model on."""

  def _bind_tables(self, tables: GraphTables) -> None:
    assert self.model is not None and self.entityId
    scope_own_taxonomy(tables, self.model.filing.extension_namespace, self.entityId)
    super()._bind_tables(tables)

  def classify_structures(self) -> None:
    """Type each primary statement.

    A filer that writes its role definitions the SEC's way ("1003 -
    Statement - Consolidated balance sheet") is read by the same title rule
    the SEC lane uses. Most do not, and write them in their own language, so
    the rest fall to xbrlkit's network classifier, whose last step reads the
    presentation tree's root concept: IFRS names it the same in every
    language. No embedding model is loaded.
    """
    from xbrlkit.serialize.classify import classify_network, root_qname

    from robosystems.adapters.sec.structure_classification import classify_statement

    structures = getattr(self, "structures_df", None)
    if structures is None or structures.empty or self.model is None:
      return

    by_role: dict[str, str] = {}
    for network in self.model.networks:
      if network.kind != "presentation" or network.role_uri in by_role:
        continue
      kind = classify_network(
        network.role_uri, network.definition, root_qname(network.arcs)
      )
      if kind in _PRIMARY_STATEMENTS:
        by_role[network.role_uri] = kind

    canonical: list[str | None] = []
    types: list[Any] = []
    for _, row in structures.iterrows():
      kind = (
        classify_statement(row.get("definition", ""))
        if row.get("type") == "Statement"
        else None
      ) or by_role.get(str(row.get("network_uri") or ""))
      canonical.append(kind)
      # A primary statement is a Statement whatever its role definition says.
      types.append(row.get("type") or ("Statement" if kind else row.get("type")))
    structures["canonical_type"] = canonical
    structures["type"] = types
    logger.info(
      f"Structure classification complete: "
      f"{sum(1 for kind in canonical if kind)}/{len(structures)} classified"
    )


def split_partition_key(partition_key: str) -> tuple[str, str, str] | None:
  """``(quarter, lei, fxo_id)`` from a SourceFile partition key, or None."""
  parts = partition_key.split("_", 2)
  return (parts[0], parts[1], parts[2]) if len(parts) == 3 and all(parts) else None


def process_esef_filing(
  storage_key: str,
  partition_key: str,
  source_file_id: str,
  s3_client: Any,
  raw_bucket: str,
) -> ProcessedFilingResult:
  """Process one package into parquet bytes in memory.

  Writes nothing to the processed bucket and leaves SourceFile status to the
  caller. Never raises: a filing that cannot be processed comes back with
  ``success=False`` and the reason.
  """

  def failure(error: str, filing_date: str | None = None) -> ProcessedFilingResult:
    return ProcessedFilingResult(
      success=False,
      source_file_id=source_file_id,
      partition_key=partition_key,
      tables={},
      filing_date=filing_date,
      error=error,
    )

  parts = split_partition_key(partition_key)
  if parts is None:
    return failure(f"Invalid partition key: {partition_key}")
  _, lei, fxo_id = parts

  from xbrlkit.serve import FilingSession, SourceError

  from robosystems.adapters.sec.client.arelle import arelle_cache_dir
  from robosystems.adapters.sec.config import xbrlkit_config

  session = None
  processor = None
  try:
    with tempfile.TemporaryDirectory(prefix="esef-") as tmpdir:
      try:
        body = s3_client.get_object(
          Bucket=raw_bucket, Key=index_record_key(storage_key)
        )
        record = json.loads(body["Body"].read())
      except Exception as e:
        return failure(f"Index record unavailable: {e}")
      if record.get("fxo_id") != fxo_id:
        return failure(
          f"Index record names {record.get('fxo_id')!r}, not this filing ({fxo_id})"
        )

      package = Path(tmpdir) / f"{fxo_id}.zip"
      try:
        s3_client.download_file(raw_bucket, storage_key, str(package))
      except Exception as e:
        return failure(f"Download failed: {e}")

      # The schema cache the image is built with, as the SEC load uses it.
      # xbrlkit takes the directory from the environment alone.
      os.environ.setdefault("XBRLKIT_ARELLE_CACHE_DIR", str(arelle_cache_dir()))
      session = FilingSession(config=xbrlkit_config())
      try:
        loaded = session.load(str(package))
      except SourceError as e:
        return failure(f"Load failed: {e}")
      model = loaded.model
      if not model.facts:
        return failure("The report holds no XBRL facts")
      apply_index_identity(model, record, lei)
      filing_date = (
        model.filing.filing_date.isoformat() if model.filing.filing_date else None
      )

      output_dir = os.path.join(tmpdir, "out")
      processor = ESEFGraphProcessor(
        report_uri=model.filing.report_uri,
        entityId=lei,
        sec_filer={"entity_name": model.entity.name},
        sec_report={"accessionNumber": fxo_id},
        output_dir=output_dir,
        schema_config=SCHEMA_CONFIG,
      )
      processor.project(model)

      tables: dict[str, bytes] = {}
      for entity_type in ("nodes", "relationships"):
        entity_dir = os.path.join(output_dir, entity_type)
        if not os.path.isdir(entity_dir):
          continue
        for parquet_file in os.listdir(entity_dir):
          if parquet_file.endswith(".parquet"):
            table_name = parquet_file.removesuffix(".parquet")
            with open(os.path.join(entity_dir, parquet_file), "rb") as f:
              tables[f"{entity_type}/{table_name}"] = f.read()

      if "nodes/Fact" not in tables:
        return failure("XBRL processing produced zero facts", filing_date)
      return ProcessedFilingResult(
        success=True,
        source_file_id=source_file_id,
        partition_key=partition_key,
        tables=tables,
        filing_date=filing_date,
      )
  except Exception as e:
    return failure(str(e))
  finally:
    if session is not None:
      session.close()
    if processor is not None:
      del processor
    gc.collect()
