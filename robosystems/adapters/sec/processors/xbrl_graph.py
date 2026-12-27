"""One XBRL filing to graph parquet, on xbrlkit's model and projection.

xbrlkit loads, parses and projects the filing (so its rows match
``xbrlkit build --format lpg``); this module adds the platform steps on top:
text-block externalization to the CDN, structure classification, the schema-aware
parquet writer, and the structure fact sets.
"""

import gc
import os
from datetime import date, datetime
from pathlib import Path
from typing import Any

import pandas as pd
from arelle.UrlUtil import IXDS_DOC_SEPARATOR, IXDS_SURROGATE
from xbrlkit.model import EntityIdentity, FilingMeta, XbrlModel
from xbrlkit.parse import to_xbrl_model
from xbrlkit.schema import NODE_TABLES, REL_TABLES
from xbrlkit.serialize.lpg import (
  XBRL_GRAPH_PROCESSOR_VERSION,
  GraphTables,
  to_graph_tables,
)

from robosystems.adapters.sec.client.arelle import close_filing, load_filing
from robosystems.adapters.sec.config import (
  XBRL_COLUMN_STANDARDIZATION,
  XBRL_EXTERNALIZATION_THRESHOLD,
  XBRL_EXTERNALIZE_LARGE_VALUES,
  XBRL_FILING_ARTIFACTS,
  XBRL_KEEP_TEXTBLOCKS_INLINE,
  XBRL_SKIP_TEXTBLOCK_FACTS,
  XBRL_STANDARDIZED_FILENAMES,
  XBRL_STRUCTURE_CLASSIFICATION,
  XBRL_TYPE_PREFIXES,
)
from robosystems.adapters.sec.processors.artifacts import FilingArtifactWriter
from robosystems.adapters.sec.processors.dataframe import DataFrameManager
from robosystems.adapters.sec.processors.parquet import ParquetWriter
from robosystems.adapters.sec.processors.schema import (
  XBRLSchemaAdapter,
  XBRLSchemaConfigGenerator,
)
from robosystems.adapters.sec.processors.textblock import TextBlockExternalizer
from robosystems.config import env
from robosystems.logger import logger
from robosystems.operations.aws.s3 import S3Client

__all__ = ["XBRL_GRAPH_PROCESSOR_VERSION", "XBRLGraphProcessor"]


class XBRLGraphProcessor:
  """Process one filing into the graph's parquet files under ``output_dir``.

  ``sec_filer`` and ``sec_report`` are the EDGAR submissions header and the
  filing's record from it, as ``SECMetadataLoader`` returns them; they become
  the model's ``EntityIdentity`` and ``FilingMeta``. ``report_uri`` is the
  primary document's EDGAR URL, the stem every report-scoped id is folded on.
  """

  # Set by name when a filing's tables load; absent until then.
  elements_df: pd.DataFrame
  structures_df: pd.DataFrame
  structure_associations_df: pd.DataFrame
  association_to_elements_df: pd.DataFrame

  def __init__(
    self,
    report_uri,
    entityId=None,
    sec_filer=None,
    sec_report=None,
    output_dir="./data/output",
    schema_config=None,
    local_file_path=None,
    classifier=None,
  ):
    logger.debug(f"Initializing XBRL processor for report URI: {report_uri}")
    self.report_uri = report_uri
    self.local_file_path = local_file_path
    self.entityId = entityId
    self.sec_filer = sec_filer
    self.sec_report = sec_report
    self.output_dir = Path(output_dir)
    self.version = XBRL_GRAPH_PROCESSOR_VERSION
    self.instance_path: str | None = None
    self.failed = False

    # Set by process(): the parsed model, and the filer's Entity row and the
    # Report row as the projection wrote them (the externalizer and the
    # classifier read the filing's coordinates from these).
    self.model: XbrlModel | None = None
    self.entity_data: dict[str, Any] | None = None
    self.report_data: dict[str, Any] | None = None

    s3_client = None
    if (
      XBRL_EXTERNALIZE_LARGE_VALUES or XBRL_FILING_ARTIFACTS
    ) and env.PUBLIC_DATA_BUCKET:
      try:
        s3_client = S3Client()
      except Exception as e:
        logger.warning(f"Failed to initialize S3 client for the public bucket: {e}")

    self.textblock_externalizer = TextBlockExternalizer(
      s3_client=s3_client,
      bucket=env.PUBLIC_DATA_BUCKET,
      cdn_url=env.PUBLIC_DATA_CDN_URL,
      threshold=XBRL_EXTERNALIZATION_THRESHOLD,
      enabled=XBRL_EXTERNALIZE_LARGE_VALUES,
      keep_inline=XBRL_KEEP_TEXTBLOCKS_INLINE,
    )
    self.filing_artifacts = FilingArtifactWriter(
      s3_client=s3_client,
      bucket=env.PUBLIC_DATA_BUCKET,
      cdn_url=env.PUBLIC_DATA_CDN_URL,
      enabled=XBRL_FILING_ARTIFACTS,
    )

    self.enable_standardized_filenames = XBRL_STANDARDIZED_FILENAMES
    self.enable_type_prefixes = XBRL_TYPE_PREFIXES
    self.enable_column_standardization = XBRL_COLUMN_STANDARDIZATION

    # Structure classification (a shared classifier avoids reloading the model per filing)
    self.enable_structure_classification = XBRL_STRUCTURE_CLASSIFICATION
    self._classifier = classifier

    if not schema_config:
      raise ValueError(
        "Schema configuration is required for XBRL processing. "
        "Please provide a valid schema_config parameter."
      )

    logger.debug("Initializing schema adapters for schema-driven DataFrame creation")
    self.schema_adapter = XBRLSchemaAdapter(schema_config)
    self.schema_adapter.print_schema_summary()
    self.ingest_adapter = XBRLSchemaConfigGenerator(schema_config)

    self.df_manager = DataFrameManager(
      self.schema_adapter, self.ingest_adapter, self.enable_column_standardization
    )
    # The classification and parquet steps read the tables as
    # plain attributes (self.elements_df, self.facts_df, …); bind each one
    # empty here and fill them from the projection in process().
    for df_attr_name, df in self.df_manager.initialize_all_dataframes().items():
      setattr(self, df_attr_name, df)
    self.schema_to_dataframe_mapping = (
      self.df_manager.create_dynamic_dataframe_mapping()
    )

    self.parquet_writer = ParquetWriter(
      self.output_dir,
      self.schema_adapter,
      self.ingest_adapter,
      self.df_manager,
      self.enable_standardized_filenames,
      self.enable_type_prefixes,
      self.enable_column_standardization,
      self.sec_filer,
      self.sec_report,
    )

    logger.debug(
      f"XBRL processor initialized with version {self.version} "
      f"for output directory {self.output_dir}"
    )

  def process(self):
    """Load, parse, project, classify and write the filing.

    A filing whose instance document cannot be found is marked ``failed`` and
    produces no parquet, so no phantom relationships reach the graph; the
    caller sees the missing ``nodes/Fact`` table and records the error.
    """
    logger.info(f"Starting XBRL processing for report: {self.report_uri}")

    self.instance_path = self._resolve_instance_path()
    if self.instance_path is None:
      self.failed = True
      logger.warning("Not outputting parquet files for failed report")
      return

    model_xbrl = None
    try:
      logger.debug("Loading the filing through Arelle")
      model_xbrl = load_filing(self.instance_path)

      logger.info("Parsing the filing into the xbrlkit model")
      model = to_xbrl_model(
        model_xbrl, self._filing_meta(), entity=self._entity_identity()
      )
      self.project(model)

      logger.info("XBRL processing completed successfully")
    except Exception as e:
      logger.error(f"Error processing XBRL: {e}")
      import traceback

      logger.error(f"Traceback: {traceback.format_exc()}")
      raise
    finally:
      # ModelXbrl and the controller accumulate memory across filings.
      close_filing(model_xbrl)
      # Release Arelle's C extension objects.
      gc.collect()

  def project(self, model: XbrlModel) -> None:
    """Everything after the parse: project the model into graph tables, move
    large values out, publish the artifacts, classify and write the parquet.

    ``process`` calls it with the model it parsed. A source that is not an
    EDGAR filing parses its own way and hands its model here.
    """
    # The public artifacts carry the whole filing, text blocks included,
    # whatever the graph keeps.
    full_model = model
    if XBRL_SKIP_TEXTBLOCK_FACTS:
      model = _without_textblock_facts(model)
    self.model = model

    logger.info("Projecting the model into graph tables")
    self._bind_tables(to_graph_tables(model))

    self._externalize_large_values()
    self._write_filing_artifacts(full_model)

    if self.enable_structure_classification:
      logger.info("Classifying structures")
      self.classify_structures()

    logger.info("Outputting parquet files")
    self.output_parquet_files()

    self.build_fact_sets()

  async def process_async(self):
    """Runs ``process`` synchronously; nothing in it awaits."""
    logger.info(f"Starting async XBRL processing for report: {self.report_uri}")

    self.process()

  def output_parquet_files(self):
    """Write every DataFrame to ``nodes/`` and ``relationships/``."""
    self.parquet_writer.write_all_dataframes(self.schema_to_dataframe_mapping, self)

  def build_fact_sets(self):
    """Add each structure's FactSet to the written parquet.

    Runs after parquet output; failures are logged, never raised.
    """
    try:
      from robosystems.adapters.sec.processors.factsets import (
        FilingMeta,
        StructureFactSetBuilder,
      )

      filing_meta = FilingMeta(
        report_id=self.report_data.get("identifier") if self.report_data else None,
        accession=self.report_data.get("accession_number")
        if self.report_data
        else None,
        filing_date=self.report_data.get("filing_date") if self.report_data else None,
        form=self.report_data.get("form") if self.report_data else None,
        filer_cik=self.entity_data.get("cik") if self.entity_data else None,
      )
      result = StructureFactSetBuilder().build(self.output_dir, filing_meta)

      if not result.factsets_df.empty:
        self.parquet_writer.write_dataframe(result.factsets_df, "nodes/FactSet.parquet")
        self.parquet_writer.write_dataframe(
          result.structure_factset_rels_df,
          "relationships/STRUCTURE_HAS_FACT_SET.parquet",
        )
        self.parquet_writer.write_dataframe(
          result.factset_fact_rels_df,
          "relationships/FACT_SET_CONTAINS_FACT.parquet",
        )
        if not result.report_factset_rels_df.empty:
          self.parquet_writer.write_dataframe(
            result.report_factset_rels_df,
            "relationships/REPORT_HAS_FACT_SET.parquet",
          )
        logger.info(
          f"Wrote {len(result.factsets_df)} structure FactSets "
          f"with {len(result.factset_fact_rels_df)} fact links"
        )

    except Exception as e:
      logger.warning(f"Structure fact sets failed (non-critical): {e}")

  def classify_structures(self):
    """Give each Structure its canonical type.

    A Statement is typed from its title; one the title rule cannot read falls
    back to an embedding, computed transiently and never persisted. A
    Disclosure is typed only by the cover-page rule and the balance sheet
    roll-up rule, both read from its elements."""
    from robosystems.adapters.sec.structure_classification import (
      StructureClassifier,
      classify_statement,
      compose_structure_text,
      parse_structure_definition,
    )

    if hasattr(self, "structures_df") and not self.structures_df.empty:
      logger.info(f"Classifying {len(self.structures_df)} structures")

      # The fastembed model loads on first embed, so a filing whose statements
      # all match the title rule never loads it.
      if self._classifier is None:
        self._classifier = StructureClassifier()
      classifier = self._classifier

      if "canonical_type" not in self.structures_df.columns:
        self.structures_df["canonical_type"] = None

      # Re-parse definitions to fill names the stored row left empty.
      texts = []
      parsed_names = []
      for _, row in self.structures_df.iterrows():
        _, _, parsed_name = parse_structure_definition(row.get("definition", ""))
        parsed_names.append(parsed_name)
        text = compose_structure_text(parsed_name, row.get("definition", ""))
        texts.append(text)

      for idx, name in enumerate(parsed_names):
        if name and not self.structures_df.iloc[idx].get("name"):
          self.structures_df.iloc[idx, self.structures_df.columns.get_loc("name")] = (
            name
          )

      rows = [row for _, row in self.structures_df.iterrows()]
      titled = [
        classify_statement(row.get("definition", ""))
        if row.get("type") == "Statement"
        else None
        for row in rows
      ]

      # Only a Statement the title rule missed reads an embedding.
      needs_embedding = [
        idx
        for idx, row in enumerate(rows)
        if titled[idx] is None and row.get("type") == "Statement" and texts[idx].strip()
      ]
      embeddings: dict[int, list[float]] = {}
      if needs_embedding:
        embedded = classifier.embed_batch([texts[i] for i in needs_embedding])
        embeddings = dict(zip(needs_embedding, embedded, strict=True))

      structure_elements = self._structure_element_qnames()

      canonical_types: list[str | None] = []
      for idx, row in enumerate(rows):
        block_type = row.get("type")
        canonical_type = titled[idx]
        if canonical_type is None and block_type == "Statement":
          if idx in embeddings:
            canonical_type = classifier.match_structure_canonical(embeddings[idx])
        elif canonical_type is None and block_type == "Disclosure":
          elements = structure_elements.get(str(row.get("identifier")), [])
          if elements:
            canonical_type = classifier.detect_dei_structure(
              elements
            ) or classifier.detect_balance_sheet_rollup(elements)
        canonical_types.append(canonical_type)

      self.structures_df["canonical_type"] = canonical_types

      classified = sum(1 for c in canonical_types if c is not None)
      logger.info(
        f"Structure classification complete: {classified}/{len(self.structures_df)} classified"
      )

  def _structure_element_qnames(self) -> dict[str, list[str]]:
    """Structure id → the qnames its associations lead from."""
    for name in (
      "structure_associations_df",
      "association_to_elements_df",
      "elements_df",
    ):
      if not hasattr(self, name) or getattr(self, name).empty:
        return {}

    element_qnames: dict[str, str] = {}
    for _, row in self.elements_df.iterrows():
      identifier, qname = row.get("identifier"), row.get("qname")
      if identifier and qname:
        element_qnames[identifier] = qname

    association_qnames: dict[str, str] = {}
    for _, row in self.association_to_elements_df.iterrows():
      association_id, element_id = row.get("from"), row.get("to")
      if association_id and element_id in element_qnames:
        association_qnames[association_id] = element_qnames[element_id]

    by_structure: dict[str, list[str]] = {}
    for _, row in self.structure_associations_df.iterrows():
      structure_id, association_id = row.get("from"), row.get("to")
      if structure_id and association_id in association_qnames:
        by_structure.setdefault(structure_id, []).append(
          association_qnames[association_id]
        )
    return by_structure

  # ---- the filing's coordinates ------------------------------------------

  def _resolve_instance_path(self) -> str | None:
    """The instance document to load, or None (logged) when it is missing.

    An inline XBRL document set arrives as a surrogate path joining its
    member files; each member is checked rather than the surrogate itself.
    """
    if self.local_file_path:
      path = self.local_file_path
      logger.info(f"Using local file path: {path}")
    elif self.report_uri.startswith("file://"):
      path = self.report_uri.removeprefix("file://")
    else:
      logger.error("No local file path provided and report_uri is not a file:// URL")
      return None

    if IXDS_DOC_SEPARATOR in path:
      members = path.partition(IXDS_SURROGATE)[2].split(IXDS_DOC_SEPARATOR)
      exists = bool(members) and all(os.path.exists(p) for p in members)
    else:
      exists = os.path.exists(path)

    if not exists:
      logger.error(f"XBRL instance file not found: {path}")
      return None
    return path

  def _normalized_cik(self) -> str:
    """The filer's CIK, zero-padded to ten digits.

    ``sec_filer["cik"]`` wins over ``entityId`` — the submissions header is
    the authoritative source — and either form (padded or not) yields the
    same identifier.
    """
    raw = (self.sec_filer or {}).get("cik") or self.entityId
    if raw is None or raw == "":
      raise ValueError(
        "XBRLGraphProcessor needs the filer's CIK (entityId or sec_filer['cik'])"
      )
    return str(raw).lstrip("0").zfill(10)

  def _filing_meta(self) -> FilingMeta:
    """The filing's ``FilingMeta`` from its EDGAR record.

    The fiscal context (``fiscal_year_focus`` and friends) is left for the
    parse to read off the DEI cover-page facts.
    """
    report = self.sec_report or {}
    acceptance = _text(report.get("acceptanceDateTime"))
    if acceptance and _iso_date(acceptance[:10], "acceptanceDateTime") is None:
      acceptance = None
    return FilingMeta(
      accession=_text(report.get("accessionNumber")) or "",
      cik=self._normalized_cik(),
      form=_text(report.get("form")),
      filing_date=_iso_date(report.get("filingDate"), "filingDate"),
      report_date=_iso_date(report.get("reportDate"), "reportDate"),
      acceptance_datetime=acceptance,
      is_inline_xbrl=bool(report.get("isInlineXBRL", False)),
      primary_document=_text(report.get("primaryDocument")),
      report_uri=self.report_uri,
    )

  def _entity_identity(self) -> EntityIdentity:
    """The filer's ``EntityIdentity`` from the EDGAR submissions header.

    Empty header strings are kept as written (the graph stores them as
    ``""``); only the website falls through to ``investorWebsite`` and then
    to null. The EIN is padded to nine digits by the projection.
    """
    filer = self.sec_filer or {}
    name = _text(filer.get("entity_name") or filer.get("name"))
    ein = filer.get("ein")
    return EntityIdentity(
      cik=self._normalized_cik(),
      name=name,
      legal_name=name,
      ein=None if ein is None or ein == "" else str(ein),
      ticker=_text(filer.get("ticker")),
      exchange=_text(filer.get("exchange")),
      sic=_text(filer.get("sic")),
      sic_description=_text(filer.get("sicDescription")),
      category=_text(filer.get("category")),
      state_of_incorporation=_text(filer.get("stateOfIncorporation")),
      fiscal_year_end=_text(filer.get("fiscalYearEnd")),
      entity_type=_text(filer.get("entityType")),
      website=_text(filer.get("website") or filer.get("investorWebsite")) or None,
      phone=_text(filer.get("phone")),
    )

  # ---- the projected rows ---------------------------------------------------

  def _bind_tables(self, tables: GraphTables) -> None:
    """Fill the per-table DataFrames from the projection's rows.

    Columns follow xbrlkit's schema order, which is the platform's (the two
    are asserted equal in ``tests/schemas``); a table the schema config does
    not declare is skipped.
    """
    for spec, rows in (
      *((t, tables.nodes[t.name]) for t in NODE_TABLES),
      *((t, tables.relationships[t.name]) for t in REL_TABLES),
    ):
      attr = self.schema_to_dataframe_mapping.get(spec.name)
      if attr is None:
        logger.debug(f"Schema config declares no {spec.name} table, skipping")
        continue
      setattr(self, attr, pd.DataFrame(rows, columns=pd.Index(list(spec.columns))))

    entities = tables.nodes["Entity"]
    reports = tables.nodes["Report"]
    self.entity_data = dict(entities[0]) if entities else None
    self.report_data = dict(reports[0]) if reports else None
    logger.info(
      "Projected "
      + ", ".join(f"{name}={count}" for name, count in tables.counts().items())
    )

  def _externalize_large_values(self) -> None:
    """Replace oversized or HTML fact values with their CDN URL.

    Uploads are queued while the Fact rows are rewritten and sent in one
    batch at the end; a value the externalizer cannot queue stays inline.
    """
    attr = self.schema_to_dataframe_mapping.get("Fact")
    externalizer = self.textblock_externalizer
    if attr is None or not externalizer.enabled:
      return
    facts: pd.DataFrame = getattr(self, attr)
    if facts.empty:
      return

    values: list[Any] = []
    value_types: list[str] = []
    content_types: list[str | None] = []
    externalized = 0
    for identifier, value in zip(facts["identifier"], facts["value"], strict=True):
      if value and externalizer.should_externalize(value):
        result = externalizer.queue_value_for_s3(
          value, identifier, self.entity_data, self.report_data
        )
        if result:
          values.append(result["stored_value"])
          value_types.append(result["value_type"])
          content_types.append(result["content_type"])
          externalized += 1
          continue
        logger.warning(f"Failed to queue large value for {identifier}, storing inline")
      values.append(value)
      value_types.append("inline")
      content_types.append(None)

    facts["value"] = values
    facts["value_type"] = value_types
    facts["content_type"] = content_types
    if externalized:
      logger.info(f"Externalized {externalized} large fact values")
    externalizer.process_batch_uploads()

  def _write_filing_artifacts(self, model: XbrlModel) -> None:
    """Publish the filing's portable representations beside its text blocks.

    Runs after externalization so the holon can carry each moved text
    block's CDN URL the way the Fact row does. Never fails the filing: the
    parquet is the product and these are a projection of the same parse; a
    filing whose artifacts failed has no manifest, so the catalog lists it
    without representations until it is reprocessed.
    """
    writer = self.filing_artifacts
    if not writer.enabled:
      return
    try:
      external: dict[str, str] = {}
      attr = self.schema_to_dataframe_mapping.get("Fact")
      facts: pd.DataFrame | None = getattr(self, attr) if attr else None
      if facts is not None and not facts.empty and "value_type" in facts.columns:
        moved = facts[facts["value_type"] == "external"]
        external = dict(zip(moved["identifier"], moved["value"], strict=True))
      result = writer.write(
        model,
        report_id=self.report_data.get("identifier") if self.report_data else None,
        instance_path=self.instance_path,
        external_values=external,
        processor_version=self.version,
      )
      if result is not None:
        logger.info(
          f"Filing artifacts: {len(result.representations)} representations "
          f"under {result.prefix}"
          + (f", {len(result.errors)} errors" if result.errors else "")
        )
    except Exception as e:
      logger.error(f"Filing artifacts failed (non-fatal for the filing): {e}")


def _without_textblock_facts(model: XbrlModel) -> XbrlModel:
  """The model minus its text-block facts (``XBRL_SKIP_TEXTBLOCK_FACTS``)."""
  kept = [
    fact
    for fact in model.facts
    if not (
      (concept := model.concepts.get(fact.concept_qname)) and concept.is_textblock
    )
  ]
  dropped = len(model.facts) - len(kept)
  if dropped:
    logger.info(f"Skipping {dropped} textblock facts (XBRL_SKIP_TEXTBLOCK_FACTS)")
  return model.model_copy(update={"facts": kept})


def _text(value: Any) -> str | None:
  return None if value is None else str(value)


def _iso_date(value: Any, field: str) -> date | None:
  """A ``YYYY-MM-DD`` EDGAR date, or None (logged) when it does not parse."""
  if value is None or value == "":
    return None
  try:
    return datetime.strptime(str(value), "%Y-%m-%d").date()
  except ValueError:
    logger.warning(f"Invalid {field} format: {value}")
    return None
