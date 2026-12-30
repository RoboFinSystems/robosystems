"""A Taxonomy Block read a page at a time, and listed without its rows.

Against the extensions database with a throwaway tenant provisioned from the
library, so the block is one a create wrote and the statements counted are the
ones the read really sends.
"""

from __future__ import annotations

import re

import pytest
from sqlalchemy import create_engine, event, select, text
from sqlalchemy.exc import OperationalError

from robosystems.config import env
from robosystems.db.extensions import extensions_session
from robosystems.models.api.taxonomy_block import (
  CreateTaxonomyBlockRequest,
  TaxonomyBlockAssociationRequest,
  TaxonomyBlockElementRequest,
  TaxonomyBlockRuleRequest,
  TaxonomyBlockStructureRequest,
)
from robosystems.models.extensions import Entity, Taxonomy
from robosystems.operations.taxonomy_block import reads, reporting_extension
from robosystems.operations.taxonomy_block.envelope import SECTIONS
from tests.tenant_schema import claim_provisioned_schema, release_tenant_schema

pytestmark = pytest.mark.integration

GRAPH = "kgdddddddddddddddd92"
PARENT = "ent_envelope_parent"
REVENUE = "rs-gaap:RevenueFromContractWithCustomerExcludingAssessedTax"
COST = "rs-gaap:CostOfGoodsAndServicesSold"
METRICS = ["GrossMargin", "CostShare", "Markup", "Yield", "Turnover"]
COUNTS = {
  "elements": "element_count",
  "structures": "structure_count",
  "associations": "association_count",
  "rules": "rule_count",
}


@pytest.fixture()
def session():
  url = env.EXTENSIONS_DATABASE_URL
  if not url:
    pytest.skip("EXTENSIONS_DATABASE_URL not configured")
  engine = create_engine(url)
  try:
    with engine.connect() as probe:
      probe.execute(text("SELECT 1"))
  except OperationalError as exc:
    engine.dispose()
    pytest.skip(f"extensions database unreachable: {exc.orig}")
  try:
    claim_provisioned_schema(GRAPH)
    with extensions_session(GRAPH) as session:
      session.add(
        Entity(
          id=PARENT,
          name="Envelope Corp",
          entity_type="corporation",
          is_parent=True,
          created_by="usr_1",
        )
      )
      session.flush()
      yield session
  finally:
    with engine.begin() as conn:
      release_tenant_schema(conn, GRAPH)
    engine.dispose()


def _derive(name: str) -> TaxonomyBlockRuleRequest:
  return TaxonomyBlockRuleRequest(
    name=f"derive-{name}",
    rule_category="ReportingSystemSpecificRule",
    rule_pattern="Derive",
    expression=f"${name} = (($Revenue - $Cost) / $Revenue)",
    variables=[
      {"variable_name": name, "variable_qname": f"house:{name}"},
      {"variable_name": "Revenue", "variable_qname": REVENUE},
      {"variable_name": "Cost", "variable_qname": COST},
    ],
    severity="info",
    target_element_qname=f"house:{name}",
  )


@pytest.fixture()
def block(session) -> str:
  """An extension of rs-gaap: six elements, two sections, arcs that end in the
  library, and a rule on each metric."""
  library_id = str(
    session.execute(
      select(Taxonomy.id).where(Taxonomy.standard == "rs-gaap")
    ).scalar_one()
  )
  sections = ("House Metrics", "House Sources")
  taxonomy_id = reporting_extension.create(
    session,
    CreateTaxonomyBlockRequest(
      name="House Metrics",
      taxonomy_type="reporting_extension",
      parent_taxonomy_id=library_id,
      elements=[
        TaxonomyBlockElementRequest(
          qname="house:MetricsAbstract",
          name="House Metrics",
          element_type="abstract",
          period_type="duration",
          is_monetary=False,
        ),
        *(
          TaxonomyBlockElementRequest(
            qname=f"house:{name}",
            name=name,
            period_type="duration",
            is_monetary=False,
            item_type="ratio",
          )
          for name in METRICS
        ),
      ],
      structures=[
        TaxonomyBlockStructureRequest(
          name=name, block_type="metric", concept_arrangement="arithmetic"
        )
        for name in sections
      ],
      associations=[
        *(
          TaxonomyBlockAssociationRequest(
            structure_ref=sections[0],
            from_ref="house:MetricsAbstract",
            to_ref=f"house:{name}",
            association_type="presentation",
            order_value=float(len(METRICS) - position),
          )
          for position, name in enumerate(METRICS)
        ),
        *(
          TaxonomyBlockAssociationRequest(
            structure_ref=sections[1],
            from_ref="house:MetricsAbstract",
            to_ref=qname,
            association_type="presentation",
            order_value=float(position + 1),
          )
          for position, qname in enumerate((REVENUE, COST))
        ),
      ],
      rules=[_derive(name) for name in METRICS],
    ),
    "usr_1",
  )
  session.flush()
  return taxonomy_id


def _whole(session, taxonomy_id: str) -> dict:
  envelope = reporting_extension.build_envelope(session, taxonomy_id)
  assert envelope is not None
  return envelope.model_dump(mode="json")


def _statements(session):
  """Every SELECT the session sends while the block is open, lower-cased."""
  sent: list[str] = []

  def record(conn, cursor, statement, parameters, context, executemany):
    sent.append(re.sub(r"\s+", " ", statement).lower())

  bind = session.get_bind()
  event.listen(bind, "before_cursor_execute", record)
  return sent, lambda: event.remove(bind, "before_cursor_execute", record)


def _reads_rows_of(statements: list[str], table: str) -> list[str]:
  """Statements that read through ``table``: its own columns in the select
  list, which a count or a subquery that only filters by it does not have.
  Naming the ends of a page of arcs is not one: it fetches the few elements
  that page points at, by id."""
  return [
    statement
    for statement in statements
    if re.match(rf"select (distinct )?{table}\.", statement)
    and f"where {table}.id in (" not in statement
  ]


def test_the_block_has_something_in_every_section(session, block):
  whole = _whole(session, block)
  assert len(whole["elements"]) == 6
  assert len(whole["structures"]) == 2
  assert len(whole["associations"]) == 7
  assert len(whole["rules"]) >= len(METRICS)
  assert whole["rule_count"] == len(whole["rules"])


@pytest.mark.parametrize("size", [1, 2, 5, 1000])
def test_the_pages_of_a_section_join_into_the_whole(session, block, size):
  whole = _whole(session, block)
  joined: dict[str, list] = {name: [] for name in SECTIONS}
  offset = 0
  while True:
    page = reads.get_taxonomy_block(session, block, limit=size, offset=offset)
    assert page is not None
    rows = page.model_dump(mode="json")
    for name in SECTIONS:
      assert len(rows[name]) <= size
      joined[name].extend(rows[name])
      # The counts are the whole block's on every page, the last included.
      assert rows[COUNTS[name]] == len(whole[name])
    if all(len(rows[name]) < size for name in SECTIONS):
      break
    offset += size
  assert joined == {name: whole[name] for name in SECTIONS}


def test_a_page_past_the_end_is_empty_and_still_counts(session, block):
  page = reads.get_taxonomy_block(session, block, limit=10, offset=500)
  assert page is not None
  assert (page.elements, page.structures, page.associations, page.rules) == (
    [],
    [],
    [],
    [],
  )
  assert page.element_count == 6
  assert page.association_count == 7


@pytest.mark.parametrize("asked", SECTIONS)
def test_only_the_section_asked_for_is_read(session, block, asked):
  session.flush()
  sent, stop = _statements(session)
  try:
    page = reads.get_taxonomy_block(session, block, sections=[asked], limit=3)
  finally:
    stop()
  assert page is not None
  rows = page.model_dump(mode="json")
  for name in SECTIONS:
    assert bool(rows[name]) == (name == asked)
    if name != asked:
      assert _reads_rows_of(sent, name) == []
  # What it did not read it still counted.
  assert rows["element_count"] == 6
  assert rows["structure_count"] == 2
  assert rows["association_count"] == 7


def test_a_page_of_arcs_names_both_ends_without_the_elements(session, block):
  """An arc's ends are named from the page's own rows: the block's elements
  are not read to name them, and an end in the library is named too."""
  page = reads.get_taxonomy_block(session, block, sections=["associations"], limit=50)
  assert page is not None
  ends = {(arc.from_element_qname, arc.to_element_qname) for arc in page.associations}
  assert ("house:MetricsAbstract", REVENUE) in ends
  assert ("house:MetricsAbstract", "house:Yield") in ends
  assert all(source and target for source, target in ends)


def test_arcs_come_a_section_at_a_time_in_their_order(session, block):
  page = reads.get_taxonomy_block(session, block, sections=["associations"])
  assert page is not None
  arcs = page.associations
  sections = [arc.structure_id for arc in arcs]
  assert sections == sorted(sections)
  for structure_id in set(sections):
    order = [arc.order_value for arc in arcs if arc.structure_id == structure_id]
    assert order == sorted(order)


def test_a_rule_on_an_element_names_it_on_any_page(session, block):
  page = reads.get_taxonomy_block(session, block, sections=["rules"], limit=1000)
  assert page is not None
  targets = {rule.target_ref for rule in page.rules if rule.target_kind == "element"}
  assert targets == {f"house:{name}" for name in METRICS}


def test_the_list_counts_a_block_and_reads_none_of_its_rows(session, block):
  whole = _whole(session, block)
  session.flush()
  sent, stop = _statements(session)
  try:
    listed = reads.list_taxonomy_blocks(session, taxonomy_type="reporting_extension")
  finally:
    stop()

  summary = next(row for row in listed if row.id == block)
  assert summary.model_dump(mode="json") == {
    key: value for key, value in whole.items() if key in type(summary).model_fields
  }
  assert (summary.element_count, summary.structure_count) == (6, 2)
  assert (summary.association_count, summary.rule_count) == (7, len(whole["rules"]))
  assert not hasattr(summary, "elements")
  for table in ("elements", "structures", "associations", "rules"):
    assert _reads_rows_of(sent, table) == []


def _counting(statements: list[str]) -> list[str]:
  return [
    statement for statement in statements if statement.startswith("select count(")
  ]


def test_a_count_is_counted_only_when_asked(session, block):
  session.flush()
  sent, stop = _statements(session)
  try:
    page = reads.get_taxonomy_block(
      session, block, sections=["elements"], limit=2, counts=["element_count"]
    )
  finally:
    stop()
  assert page is not None
  assert page.element_count == 6
  assert (page.structure_count, page.association_count, page.rule_count) == (0, 0, 0)
  counted = _counting(sent)
  assert len(counted) == 1
  assert "from elements" in counted[0]

  sent, stop = _statements(session)
  try:
    bare = reads.get_taxonomy_block(session, block, sections=[], counts=[])
  finally:
    stop()
  assert bare is not None
  assert bare.name == "House Metrics"
  assert _counting(sent) == []
  for table in ("elements", "structures", "associations", "rules"):
    assert _reads_rows_of(sent, table) == []


def test_the_list_counts_only_what_is_asked(session, block):
  session.flush()
  sent, stop = _statements(session)
  try:
    listed = reads.list_taxonomy_blocks(
      session, taxonomy_type="reporting_extension", counts=frozenset()
    )
  finally:
    stop()
  summary = next(row for row in listed if row.id == block)
  assert summary.name == "House Metrics"
  assert summary.element_count == 0
  assert _counting(sent) == []


def test_a_count_that_is_not_one_is_refused(session, block):
  with pytest.raises(ValueError):
    reads.get_taxonomy_block(session, block, counts=["fact_count"])


def test_rows_that_tie_page_in_one_order(session):
  """Lines with one name and no code tie on everything but their id: the
  pages still join into the whole, in the same order on every read."""
  library_id = str(
    session.execute(
      select(Taxonomy.id).where(Taxonomy.standard == "rs-gaap")
    ).scalar_one()
  )
  taxonomy_id = reporting_extension.create(
    session,
    CreateTaxonomyBlockRequest(
      name="Ties",
      taxonomy_type="reporting_extension",
      parent_taxonomy_id=library_id,
      elements=[
        TaxonomyBlockElementRequest(
          qname="ties:Head",
          name="Same",
          element_type="abstract",
          period_type="duration",
          is_monetary=False,
        ),
        *(
          TaxonomyBlockElementRequest(
            qname=f"ties:L{n}",
            name="Same",
            period_type="duration",
            is_monetary=False,
            item_type="ratio",
          )
          for n in range(7)
        ),
      ],
      structures=[
        TaxonomyBlockStructureRequest(
          name="Ties", block_type="metric", concept_arrangement="arithmetic"
        )
      ],
      associations=[
        TaxonomyBlockAssociationRequest(
          structure_ref="Ties",
          from_ref="ties:Head",
          to_ref=f"ties:L{n}",
          association_type="presentation",
          order_value=1.0,
        )
        for n in range(7)
      ],
    ),
    "usr_1",
  )
  session.flush()
  whole = _whole(session, taxonomy_id)
  assert [e["id"] for e in whole["elements"]] == sorted(
    e["id"] for e in whole["elements"]
  )
  assert [a["id"] for a in whole["associations"]] == sorted(
    a["id"] for a in whole["associations"]
  )
  for _ in range(2):
    joined: dict[str, list] = {"elements": [], "associations": []}
    for offset in range(0, 9, 2):
      page = reads.get_taxonomy_block(session, taxonomy_id, limit=2, offset=offset)
      assert page is not None
      rows = page.model_dump(mode="json")
      for name in joined:
        joined[name].extend(rows[name])
    assert joined == {name: whole[name] for name in joined}
