"""Per-filing structure fact sets, built in a temporary embedded LadybugDB.

One FactSet per Structure: every fact on any element the structure touches.
Results are DataFrames for the parquet pipeline.
"""

from __future__ import annotations

import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from robosystems.logger import logger
from robosystems.models.api.fact_provenance import FiledProvenance
from robosystems.utils.uuid import generate_uuid7


@dataclass(frozen=True)
class FilingMeta:
  """Filing coordinates for FactSet ``filed`` provenance and REPORT_HAS_FACT_SET.

  Passed in from the processor because the temporary database has no Report
  properties to read them from.
  """

  report_id: str | None = None
  accession: str | None = None
  filing_date: str | None = None
  form: str | None = None
  filer_cik: str | None = None


def _generate_ddl() -> list[str]:
  """Minimal DDL with only the columns the fact sets read.

  Hardcoded rather than derived from the full schema so parquet files missing
  columns still load.
  """
  return [
    """CREATE NODE TABLE IF NOT EXISTS Association (
      identifier STRING,
      arcrole STRING,
      order_value DOUBLE,
      association_type STRING,
      weight DOUBLE,
      root STRING,
      preferred_label STRING,
      PRIMARY KEY (identifier)
    )""",
    """CREATE NODE TABLE IF NOT EXISTS Element (
      identifier STRING,
      uri STRING,
      qname STRING,
      name STRING,
      period_type STRING,
      classification STRING,
      balance STRING,
      PRIMARY KEY (identifier)
    )""",
    """CREATE NODE TABLE IF NOT EXISTS Structure (
      identifier STRING,
      PRIMARY KEY (identifier)
    )""",
    """CREATE NODE TABLE IF NOT EXISTS Fact (
      identifier STRING,
      PRIMARY KEY (identifier)
    )""",
    "CREATE REL TABLE IF NOT EXISTS ASSOCIATION_HAS_FROM_ELEMENT (FROM Association TO Element)",
    "CREATE REL TABLE IF NOT EXISTS ASSOCIATION_HAS_TO_ELEMENT (FROM Association TO Element)",
    "CREATE REL TABLE IF NOT EXISTS STRUCTURE_HAS_ASSOCIATION (FROM Structure TO Association, association_context STRING)",
    "CREATE REL TABLE IF NOT EXISTS FACT_HAS_ELEMENT (FROM Fact TO Element)",
  ]


class TempLadybugContext:
  """Temporary embedded LadybugDB for per-filing Cypher analysis; removed on exit."""

  def __init__(self, ddl_statements: list[str] | None = None):
    self._tmpdir: str | None = None
    self._db = None
    self._conn = None
    self._ddl = ddl_statements or _generate_ddl()

  def __enter__(self) -> TempLadybugContext:
    import ladybug as lbug

    self._tmpdir = tempfile.mkdtemp(prefix="lbug_classify_")
    db_path = str(Path(self._tmpdir) / "classify.lbdb")

    self._db = lbug.Database(
      db_path,
      read_only=False,
      auto_checkpoint=True,
      checkpoint_threshold=67108864,  # 64MB — small single-filing DB
    )
    self._conn = lbug.Connection(self._db)

    for stmt in self._ddl:
      try:
        self._conn.execute(stmt)
      except Exception as e:
        logger.debug(f"DDL statement skipped: {e}")

    return self

  def __exit__(self, exc_type, exc_val, exc_tb) -> None:
    self.close()

  def execute(self, cypher: str, params: dict[str, Any] | None = None) -> list[dict]:
    if self._conn is None:
      raise RuntimeError("TempLadybugContext is not open")

    if params:
      result = self._conn.execute(cypher, params)
    else:
      result = self._conn.execute(cypher)

    if result is None:
      return []
    if isinstance(result, list):
      result = result[0]

    columns = result.get_column_names()
    rows = []
    while result.has_next():
      row_values = result.get_next()
      rows.append(dict(zip(columns, row_values, strict=True)))
    return rows

  def load_parquet(self, table_name: str, parquet_path: Path) -> None:
    """COPY a parquet file into a table, projected and reordered to the DDL columns."""
    if self._conn is None:
      raise RuntimeError("TempLadybugContext is not open")

    if not parquet_path.exists():
      logger.debug(f"Parquet file not found, skipping: {parquet_path}")
      return

    try:
      # All parquet I/O uses file handles (not paths) to avoid pyarrow
      # LocalFileSystem registration conflicts when DuckDB is in-process.
      import pyarrow.parquet as pq

      # LadybugDB COPY FROM is positional, so columns must match the DDL order.
      schema_cols = self._get_table_columns(table_name)
      if not schema_cols:
        # Relationship tables with no properties — direct COPY FROM
        with open(parquet_path, "rb") as f:
          table = pq.read_table(f)
        if table.num_rows == 0:
          return
        tmp_path = self._tmp_root() / f"{table_name}_copy.parquet"
        with open(tmp_path, "wb") as f:
          pq.write_table(table, f)
        self._conn.execute(f'COPY {table_name} FROM "{tmp_path}"')
        logger.debug(f"Loaded {table_name} from {parquet_path}")
        return

      with open(parquet_path, "rb") as f:
        pf = pq.ParquetFile(f)
        available_cols = pf.schema_arrow.names

      # Relationship tables with properties: table_info returns only property
      # columns, but COPY FROM expects from, to, then properties.
      is_rel_with_props = "from" in available_cols and "to" in available_cols
      if is_rel_with_props:
        schema_cols = ["from", "to", *schema_cols]

      cols_to_read = [c for c in schema_cols if c in available_cols]
      if not cols_to_read:
        logger.debug(f"No matching columns for {table_name}, skipping")
        return

      with open(parquet_path, "rb") as f:
        table = pq.read_table(f, columns=cols_to_read)
      df = table.to_pandas()
      for col in schema_cols:
        if col not in df.columns:
          df[col] = None
      df = df[schema_cols]

      tmp_path = self._tmp_root() / f"{table_name}_ordered.parquet"
      import pyarrow as pa

      out_table = pa.Table.from_pandas(df, preserve_index=False)
      with open(tmp_path, "wb") as f:
        pq.write_table(out_table, f)
      self._conn.execute(f'COPY {table_name} FROM "{tmp_path}"')
      logger.debug(f"Loaded {table_name} from {parquet_path} ({len(df)} rows)")
    except Exception as e:
      logger.warning(f"Failed to load {table_name} from {parquet_path}: {e}")

  def _tmp_root(self) -> Path:
    if self._tmpdir is None:
      raise RuntimeError("The classifier database is not open")
    return Path(self._tmpdir)

  def _get_table_columns(self, table_name: str) -> list[str]:
    if self._conn is None:
      return []
    try:
      result = self._conn.execute(f"CALL table_info('{table_name}') RETURN name")
      if isinstance(result, list):
        result = result[0]
      cols = []
      while result.has_next():
        row: Any = result.get_next()
        cols.append(row[0])
      return cols
    except Exception:
      return []

  def close(self) -> None:
    try:
      if self._conn is not None:
        self._conn.close()
        self._conn = None
      if self._db is not None:
        self._db.close()
        self._db = None
    finally:
      if self._tmpdir is not None:
        try:
          shutil.rmtree(self._tmpdir, ignore_errors=True)
        except Exception as e:
          logger.debug(f"Failed to remove temp directory {self._tmpdir}: {e}")
        self._tmpdir = None


class StructureFactSetBuilder:
  """Builds a filing's structure FactSets from its written parquet."""

  @dataclass
  class Result:
    factsets_df: pd.DataFrame
    structure_factset_rels_df: pd.DataFrame
    factset_fact_rels_df: pd.DataFrame
    report_factset_rels_df: pd.DataFrame

  def build(self, output_dir: Path, filing_meta: FilingMeta | None = None) -> Result:
    """Build from a filing's parquet output (``output_dir`` holds nodes/ and relationships/)."""
    nodes_dir = output_dir / "nodes"
    rels_dir = output_dir / "relationships"

    assoc_path = nodes_dir / "Association.parquet"
    elem_path = nodes_dir / "Element.parquet"

    if not assoc_path.exists() or not elem_path.exists():
      logger.debug("Association or Element parquet not found, skipping fact sets")
      return self.Result(pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), pd.DataFrame())

    with TempLadybugContext() as ctx:
      ctx.load_parquet("Association", assoc_path)
      ctx.load_parquet("Element", elem_path)
      ctx.load_parquet(
        "ASSOCIATION_HAS_FROM_ELEMENT",
        rels_dir / "ASSOCIATION_HAS_FROM_ELEMENT.parquet",
      )
      ctx.load_parquet(
        "ASSOCIATION_HAS_TO_ELEMENT", rels_dir / "ASSOCIATION_HAS_TO_ELEMENT.parquet"
      )
      ctx.load_parquet("Structure", nodes_dir / "Structure.parquet")
      ctx.load_parquet(
        "STRUCTURE_HAS_ASSOCIATION", rels_dir / "STRUCTURE_HAS_ASSOCIATION.parquet"
      )
      ctx.load_parquet("Fact", nodes_dir / "Fact.parquet")
      ctx.load_parquet("FACT_HAS_ELEMENT", rels_dir / "FACT_HAS_ELEMENT.parquet")

      result = self.Result(
        *self._build_structure_factsets(ctx, filing_meta or FilingMeta())
      )

    if not result.factsets_df.empty:
      logger.info(
        f"Structure FactSets: {len(result.factsets_df)} sets, "
        f"{len(result.factset_fact_rels_df)} fact links"
      )
    return result

  def _build_structure_factsets(
    self, ctx: TempLadybugContext, filing_meta: FilingMeta
  ) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """One FactSet per Structure: every fact on any element the structure touches.

    Returns (factsets, structure→factset, factset→fact, report→factset) frames.
    """
    factsets: list[dict] = []
    structure_factset_rels: list[dict] = []
    factset_fact_rels: list[dict] = []
    report_factset_rels: list[dict] = []

    report_ids: list[str] = [filing_meta.report_id] if filing_meta.report_id else []

    try:
      structure_elements = ctx.execute(
        """
        MATCH (s:Structure)-[:STRUCTURE_HAS_ASSOCIATION]->(a:Association)-[:ASSOCIATION_HAS_TO_ELEMENT]->(e:Element)
        WITH s.identifier AS structure_id, COLLECT(DISTINCT e.identifier) AS to_elements
        RETURN structure_id, to_elements
        """
      )
    except Exception as e:
      logger.debug(f"FactSet structure query failed: {e}")
      return (
        pd.DataFrame(),
        pd.DataFrame(),
        pd.DataFrame(),
        pd.DataFrame(),
      )

    try:
      from_elements = ctx.execute(
        """
        MATCH (s:Structure)-[:STRUCTURE_HAS_ASSOCIATION]->(a:Association)-[:ASSOCIATION_HAS_FROM_ELEMENT]->(e:Element)
        WITH s.identifier AS structure_id, COLLECT(DISTINCT e.identifier) AS from_elements
        RETURN structure_id, from_elements
        """
      )
    except Exception:
      from_elements = []

    # JSON-encoded to match the tenant materializer's FactSet.provenance.
    provenance_json = FiledProvenance(
      source="sec_edgar",
      accession=filing_meta.accession,
      filing_date=filing_meta.filing_date,
      form=filing_meta.form,
      filer_cik=filing_meta.filer_cik,
    ).model_dump_json()

    from_by_struct = {
      row["structure_id"]: set(row["from_elements"]) for row in from_elements
    }

    for row in structure_elements:
      structure_id = row["structure_id"]
      element_ids = set(row["to_elements"])
      element_ids.update(from_by_struct.get(structure_id, set()))

      if not element_ids:
        continue

      try:
        facts = ctx.execute(
          """
          MATCH (f:Fact)-[:FACT_HAS_ELEMENT]->(e:Element)
          WHERE e.identifier IN $element_ids
          RETURN DISTINCT f.identifier AS fact_id
          """,
          {"element_ids": list(element_ids)},
        )
      except Exception as e:
        logger.debug(f"FactSet fact query failed for {structure_id}: {e}")
        continue

      if not facts:
        continue

      # Column order matches the graph FactSet schema; LadybugDB COPY is positional.
      fs_id = generate_uuid7()
      factsets.append(
        {
          "identifier": fs_id,
          "factset_type": "report",
          "provenance": provenance_json,
        }
      )
      structure_factset_rels.append({"from": structure_id, "to": fs_id})
      for report_id in report_ids:
        report_factset_rels.append({"from": report_id, "to": fs_id})

      for fact_row in facts:
        fact_id = fact_row.get("fact_id")
        if fact_id:
          factset_fact_rels.append({"from": fs_id, "to": fact_id})

    factsets_df = pd.DataFrame(factsets) if factsets else pd.DataFrame()
    struct_fs_df = (
      pd.DataFrame(structure_factset_rels) if structure_factset_rels else pd.DataFrame()
    )
    fs_fact_df = (
      pd.DataFrame(factset_fact_rels) if factset_fact_rels else pd.DataFrame()
    )
    report_fs_df = (
      pd.DataFrame(report_factset_rels) if report_factset_rels else pd.DataFrame()
    )

    return factsets_df, struct_fs_df, fs_fact_df, report_fs_df
