"""Tests for the structure fact sets built in an embedded LadybugDB:
the TempLadybugContext lifecycle and StructureFactSetBuilder.
"""

import json
from pathlib import Path

import pandas as pd

from robosystems.adapters.sec.processors.factsets import (
  FilingMeta,
  StructureFactSetBuilder,
  TempLadybugContext,
  _generate_ddl,
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _write_parquet(df: pd.DataFrame, path: Path) -> None:
  """Write a DataFrame to parquet, creating parent dirs.

  Uses pyarrow directly with file handle to avoid LocalFileSystem
  registration conflicts when DuckDB tests run in the same process.
  """
  import pyarrow as pa
  import pyarrow.parquet as pq

  path.parent.mkdir(parents=True, exist_ok=True)
  table = pa.Table.from_pandas(df, preserve_index=False)
  with open(path, "wb") as f:
    pq.write_table(table, f)


def _make_test_data(
  tmp_path: Path,
  associations: list[dict],
  elements: list[dict],
  from_rels: list[dict],
  to_rels: list[dict],
  structures: list[dict] | None = None,
  struct_assoc_rels: list[dict] | None = None,
  facts: list[dict] | None = None,
  reports: list[dict] | None = None,
  fact_element_rels: list[dict] | None = None,
  report_fact_rels: list[dict] | None = None,
) -> Path:
  """Write test parquet files and return the output directory."""
  output_dir = tmp_path / "output"

  _write_parquet(
    pd.DataFrame(associations),
    output_dir / "nodes" / "Association.parquet",
  )
  _write_parquet(
    pd.DataFrame(elements),
    output_dir / "nodes" / "Element.parquet",
  )
  # Only write relationship parquets if they have data (empty parquets have no schema)
  if from_rels:
    _write_parquet(
      pd.DataFrame(from_rels),
      output_dir / "relationships" / "ASSOCIATION_HAS_FROM_ELEMENT.parquet",
    )
  if to_rels:
    _write_parquet(
      pd.DataFrame(to_rels),
      output_dir / "relationships" / "ASSOCIATION_HAS_TO_ELEMENT.parquet",
    )
  if structures:
    _write_parquet(
      pd.DataFrame(structures),
      output_dir / "nodes" / "Structure.parquet",
    )
  if struct_assoc_rels:
    _write_parquet(
      pd.DataFrame(struct_assoc_rels),
      output_dir / "relationships" / "STRUCTURE_HAS_ASSOCIATION.parquet",
    )
  if facts:
    _write_parquet(
      pd.DataFrame(facts),
      output_dir / "nodes" / "Fact.parquet",
    )
  if reports:
    _write_parquet(
      pd.DataFrame(reports),
      output_dir / "nodes" / "Report.parquet",
    )
  if fact_element_rels:
    _write_parquet(
      pd.DataFrame(fact_element_rels),
      output_dir / "relationships" / "FACT_HAS_ELEMENT.parquet",
    )
  if report_fact_rels:
    _write_parquet(
      pd.DataFrame(report_fact_rels),
      output_dir / "relationships" / "REPORT_HAS_FACT.parquet",
    )
  return output_dir


# ---------------------------------------------------------------------------
# TempLadybugContext tests
# ---------------------------------------------------------------------------


class TestTempLadybugContext:
  def test_context_lifecycle(self):
    """Context creates and cleans up temp directory."""
    ddl = _generate_ddl()
    assert len(ddl) > 0

    with TempLadybugContext(ddl) as ctx:
      assert ctx._tmpdir is not None
      tmpdir = ctx._tmpdir
      assert Path(tmpdir).exists()

    # After exit, temp dir should be cleaned up
    assert not Path(tmpdir).exists()

  def test_execute_returns_results(self):
    """Can execute Cypher and get results."""
    with TempLadybugContext() as ctx:
      # Just verify the schema was installed (tables exist)
      results = ctx.execute("MATCH (a:Association) RETURN count(a) AS cnt")
      assert results == [{"cnt": 0}]

  def test_cleanup_on_error(self):
    """Temp directory cleaned up even on exception."""
    tmpdir = None
    try:
      with TempLadybugContext() as ctx:
        tmpdir = ctx._tmpdir
        raise ValueError("test error")
    except ValueError:
      pass

    assert tmpdir is not None
    assert not Path(tmpdir).exists()


# ---------------------------------------------------------------------------
# DDL generation tests
# ---------------------------------------------------------------------------


class TestDDLGeneration:
  def test_generates_node_tables(self):
    """DDL includes Association and Element node tables."""
    ddl = _generate_ddl()
    ddl_text = " ".join(ddl)
    assert "Association" in ddl_text
    assert "Element" in ddl_text

  def test_generates_relationship_tables(self):
    """DDL includes from/to element relationship tables."""
    ddl = _generate_ddl()
    ddl_text = " ".join(ddl)
    assert "ASSOCIATION_HAS_FROM_ELEMENT" in ddl_text
    assert "ASSOCIATION_HAS_TO_ELEMENT" in ddl_text

  def test_generates_structure_tables(self):
    """DDL includes Structure node and STRUCTURE_HAS_ASSOCIATION relationship."""
    ddl = _generate_ddl()
    ddl_text = " ".join(ddl)
    assert "Structure" in ddl_text
    assert "STRUCTURE_HAS_ASSOCIATION" in ddl_text


def _asset_elements():
  """Three asset elements for a structure with no facts."""
  return [
    {
      "identifier": "elem_assets",
      "qname": "us-gaap:Assets",
      "name": "Assets",
      "period_type": "instant",
      "classification": None,
      "balance": "debit",
      "uri": "http://example.com#Assets",
    },
    {
      "identifier": "elem_current",
      "qname": "us-gaap:AssetsCurrent",
      "name": "AssetsCurrent",
      "period_type": "instant",
      "classification": None,
      "balance": "debit",
      "uri": "http://example.com#AssetsCurrent",
    },
    {
      "identifier": "elem_noncurrent",
      "qname": "us-gaap:AssetsNoncurrent",
      "name": "AssetsNoncurrent",
      "period_type": "instant",
      "classification": None,
      "balance": "debit",
      "uri": "http://example.com#AssetsNoncurrent",
    },
  ]


# ---------------------------------------------------------------------------
# Structure FactSet tests
# ---------------------------------------------------------------------------


class TestStructureFactSets:
  def test_missing_parquets_returns_empty(self, tmp_path):
    """No Association or Element parquet: four empty frames, no error."""
    (tmp_path / "nodes").mkdir()
    (tmp_path / "relationships").mkdir()

    result = StructureFactSetBuilder().build(tmp_path)

    assert result.factsets_df.empty
    assert result.structure_factset_rels_df.empty
    assert result.factset_fact_rels_df.empty
    assert result.report_factset_rels_df.empty

  def test_factset_created_per_structure(self, tmp_path):
    """Each structure gets its own FactSet containing matching facts."""
    elements = [
      {
        "identifier": "elem_rev",
        "qname": "us-gaap:Revenues",
        "name": "Revenues",
        "period_type": "duration",
        "classification": None,
        "balance": "credit",
        "uri": "http://example.com#Revenues",
      },
      {
        "identifier": "elem_cogs",
        "qname": "us-gaap:CostOfGoodsSold",
        "name": "CostOfGoodsSold",
        "period_type": "duration",
        "classification": None,
        "balance": "debit",
        "uri": "http://example.com#CostOfGoodsSold",
      },
    ]
    associations = [
      {
        "identifier": "assoc1",
        "arcrole": "http://www.xbrl.org/2003/arcrole/parent-child",
        "order_value": 1.0,
        "association_type": "Presentation",
        "weight": None,
        "root": "True",
        "preferred_label": None,
      },
    ]
    structures = [{"identifier": "struct_is"}]
    struct_assoc_rels = [
      {"from": "struct_is", "to": "assoc1", "association_context": "pres"},
    ]
    to_rels = [{"from": "assoc1", "to": "elem_rev"}]
    from_rels = [{"from": "assoc1", "to": "elem_cogs"}]
    facts = [
      {"identifier": "fact_rev"},
      {"identifier": "fact_cogs"},
      {"identifier": "fact_unrelated"},
    ]
    reports = [{"identifier": "report1"}]
    fact_element_rels = [
      {"from": "fact_rev", "to": "elem_rev"},
      {"from": "fact_cogs", "to": "elem_cogs"},
      {"from": "fact_unrelated", "to": "elem_rev"},  # same element, different fact
    ]
    report_fact_rels = [
      {"from": "report1", "to": "fact_rev"},
      {"from": "report1", "to": "fact_cogs"},
      {"from": "report1", "to": "fact_unrelated"},
    ]

    output_dir = _make_test_data(
      tmp_path,
      associations,
      elements,
      from_rels,
      to_rels,
      structures=structures,
      struct_assoc_rels=struct_assoc_rels,
      facts=facts,
      reports=reports,
      fact_element_rels=fact_element_rels,
      report_fact_rels=report_fact_rels,
    )

    builder = StructureFactSetBuilder()
    result = builder.build(output_dir)

    # Should have one FactSet
    assert not result.factsets_df.empty
    assert len(result.factsets_df) == 1

    # Structure linked to FactSet
    assert not result.structure_factset_rels_df.empty
    assert result.structure_factset_rels_df.iloc[0]["from"] == "struct_is"

    # FactSet should contain all 3 facts (rev, cogs, and unrelated — all reference structure elements)
    assert len(result.factset_fact_rels_df) == 3

  def test_filing_meta_stamps_provenance_and_report_edges(self, tmp_path):
    """FilingMeta populates FactSet `filed` provenance detail + REPORT_HAS_FACT_SET.

    Regression for the provenance-sourcing fix: coordinates come from the
    passed-in FilingMeta (the temporary database can't read them from its
    identifier-only Report table), and report_id drives the one-to-many
    report → block-FactSet edges.
    """
    elements = [
      {
        "identifier": "elem_rev",
        "qname": "us-gaap:Revenues",
        "name": "Revenues",
        "period_type": "duration",
        "classification": None,
        "balance": "credit",
        "uri": "http://example.com#Revenues",
      },
    ]
    associations = [
      {
        "identifier": "assoc1",
        "arcrole": "http://www.xbrl.org/2003/arcrole/parent-child",
        "order_value": 1.0,
        "association_type": "Presentation",
        "weight": None,
        "root": "True",
        "preferred_label": None,
      },
    ]
    structures = [{"identifier": "struct_is"}]
    struct_assoc_rels = [
      {"from": "struct_is", "to": "assoc1", "association_context": "pres"},
    ]
    to_rels = [{"from": "assoc1", "to": "elem_rev"}]
    facts = [{"identifier": "fact_rev"}]
    fact_element_rels = [{"from": "fact_rev", "to": "elem_rev"}]

    output_dir = _make_test_data(
      tmp_path,
      associations,
      elements,
      from_rels=[],
      to_rels=to_rels,
      structures=structures,
      struct_assoc_rels=struct_assoc_rels,
      facts=facts,
      fact_element_rels=fact_element_rels,
    )

    filing_meta = FilingMeta(
      report_id="report1",
      accession="0001045810-25-000023",
      filing_date="2025-02-26",
      form="10-K",
      filer_cik="0001045810",
    )
    result = StructureFactSetBuilder().build(output_dir, filing_meta)

    # One FactSet, with fully-populated `filed` provenance detail.
    assert len(result.factsets_df) == 1
    provenance = json.loads(result.factsets_df.iloc[0]["provenance"])
    assert provenance["origin"] == "filed"
    assert provenance["source"] == "sec_edgar"
    assert provenance["accession"] == "0001045810-25-000023"
    assert provenance["filing_date"] == "2025-02-26"
    assert provenance["form"] == "10-K"
    assert provenance["filer_cik"] == "0001045810"

    # Report → FactSet edge (one-to-many report→block containment).
    assert len(result.report_factset_rels_df) == 1
    edge = result.report_factset_rels_df.iloc[0]
    assert edge["from"] == "report1"
    assert edge["to"] == result.factsets_df.iloc[0]["identifier"]

  def test_no_filing_meta_yields_null_provenance_no_report_edges(self, tmp_path):
    """Without FilingMeta, FactSets still build — detail-null provenance and no
    REPORT_HAS_FACT_SET edges — a graceful, non-crashing fallback."""
    elements = [
      {
        "identifier": "elem_rev",
        "qname": "us-gaap:Revenues",
        "name": "Revenues",
        "period_type": "duration",
        "classification": None,
        "balance": "credit",
        "uri": "http://example.com#Revenues",
      },
    ]
    associations = [
      {
        "identifier": "assoc1",
        "arcrole": "http://www.xbrl.org/2003/arcrole/parent-child",
        "order_value": 1.0,
        "association_type": "Presentation",
        "weight": None,
        "root": "True",
        "preferred_label": None,
      },
    ]
    structures = [{"identifier": "struct_is"}]
    struct_assoc_rels = [
      {"from": "struct_is", "to": "assoc1", "association_context": "pres"},
    ]
    to_rels = [{"from": "assoc1", "to": "elem_rev"}]
    facts = [{"identifier": "fact_rev"}]
    fact_element_rels = [{"from": "fact_rev", "to": "elem_rev"}]

    output_dir = _make_test_data(
      tmp_path,
      associations,
      elements,
      from_rels=[],
      to_rels=to_rels,
      structures=structures,
      struct_assoc_rels=struct_assoc_rels,
      facts=facts,
      fact_element_rels=fact_element_rels,
    )

    result = StructureFactSetBuilder().build(output_dir)

    assert len(result.factsets_df) == 1
    provenance = json.loads(result.factsets_df.iloc[0]["provenance"])
    assert provenance["origin"] == "filed"
    assert provenance["accession"] is None
    assert result.report_factset_rels_df.empty

  def test_two_structures_separate_factsets(self, tmp_path):
    """Two structures in same report get independent FactSets."""
    elements = [
      {
        "identifier": "elem_a",
        "qname": "us-gaap:Assets",
        "name": "Assets",
        "period_type": "instant",
        "classification": None,
        "balance": "debit",
        "uri": "http://example.com#Assets",
      },
      {
        "identifier": "elem_rev",
        "qname": "us-gaap:Revenues",
        "name": "Revenues",
        "period_type": "duration",
        "classification": None,
        "balance": "credit",
        "uri": "http://example.com#Revenues",
      },
    ]
    associations = [
      {
        "identifier": "assoc_bs",
        "arcrole": "http://www.xbrl.org/2003/arcrole/parent-child",
        "order_value": 1.0,
        "association_type": "Presentation",
        "weight": None,
        "root": "True",
        "preferred_label": None,
      },
      {
        "identifier": "assoc_is",
        "arcrole": "http://www.xbrl.org/2003/arcrole/parent-child",
        "order_value": 1.0,
        "association_type": "Presentation",
        "weight": None,
        "root": "True",
        "preferred_label": None,
      },
    ]
    structures = [
      {"identifier": "struct_bs"},
      {"identifier": "struct_is"},
    ]
    struct_assoc_rels = [
      {"from": "struct_bs", "to": "assoc_bs", "association_context": "pres"},
      {"from": "struct_is", "to": "assoc_is", "association_context": "pres"},
    ]
    to_rels = [
      {"from": "assoc_bs", "to": "elem_a"},
      {"from": "assoc_is", "to": "elem_rev"},
    ]
    facts = [
      {"identifier": "fact_assets"},
      {"identifier": "fact_rev"},
    ]
    reports = [{"identifier": "report1"}]
    fact_element_rels = [
      {"from": "fact_assets", "to": "elem_a"},
      {"from": "fact_rev", "to": "elem_rev"},
    ]
    report_fact_rels = [
      {"from": "report1", "to": "fact_assets"},
      {"from": "report1", "to": "fact_rev"},
    ]

    output_dir = _make_test_data(
      tmp_path,
      associations,
      elements,
      [],
      to_rels,
      structures=structures,
      struct_assoc_rels=struct_assoc_rels,
      facts=facts,
      reports=reports,
      fact_element_rels=fact_element_rels,
      report_fact_rels=report_fact_rels,
    )

    builder = StructureFactSetBuilder()
    result = builder.build(output_dir)

    # Two FactSets
    assert len(result.factsets_df) == 2

    # Each structure linked to its own FactSet
    assert len(result.structure_factset_rels_df) == 2
    struct_ids = set(result.structure_factset_rels_df["from"].tolist())
    assert struct_ids == {"struct_bs", "struct_is"}

    # Each FactSet has 1 fact
    fs_ids = set(result.factsets_df["identifier"].tolist())
    for fs_id in fs_ids:
      facts_in_set = result.factset_fact_rels_df[
        result.factset_fact_rels_df["from"] == fs_id
      ]
      assert len(facts_in_set) == 1

  def test_no_facts_no_factset(self, tmp_path):
    """Structure with no matching facts gets no FactSet."""
    elements = _asset_elements()
    associations = [
      {
        "identifier": "assoc1",
        "arcrole": "http://www.xbrl.org/2003/arcrole/parent-child",
        "order_value": 1.0,
        "association_type": "Presentation",
        "weight": None,
        "root": "True",
        "preferred_label": None,
      },
    ]
    structures = [{"identifier": "struct1"}]
    struct_assoc_rels = [
      {"from": "struct1", "to": "assoc1", "association_context": "pres"},
    ]
    to_rels = [{"from": "assoc1", "to": "elem_assets"}]

    # No facts or reports
    output_dir = _make_test_data(
      tmp_path,
      associations,
      elements,
      [],
      to_rels,
      structures=structures,
      struct_assoc_rels=struct_assoc_rels,
    )

    builder = StructureFactSetBuilder()
    result = builder.build(output_dir)

    # No FactSets since no facts exist
    assert result.factsets_df.empty
