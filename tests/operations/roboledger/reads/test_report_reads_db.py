"""Report reads on real Postgres: the sections a report holds, the entity a
received report names, and the label a group parent's own report carries.

A report's statements live in the presentation taxonomy while the report
records the reporting standard, so its sections are read through its fact
sets, never by taxonomy. A report shared in keeps the sender's entity id on
its facts, which is no row of this graph: a read maps it to the linked row.
"""

from __future__ import annotations

from datetime import date
from unittest.mock import patch

import pytest

from robosystems.models.api.information_block import (
  ArtifactResponse,
  FactSetLite,
  InformationBlockEnvelope,
  InformationModelResponse,
  StatementMechanics,
)
from robosystems.models.extensions import Entity, Structure, Taxonomy
from robosystems.models.extensions.roboledger import Fact, FactSet, Report
from robosystems.operations.information_block.reads import (
  list_information_block_summaries,
)
from robosystems.operations.roboledger.entity_scope import EntityNotInGraphError
from robosystems.operations.roboledger.reads.entity import get_entity, list_entities
from robosystems.operations.roboledger.reads.reports import (
  get_report,
  get_report_package,
  list_reports,
)

pytestmark = pytest.mark.unit

SENDER_GRAPH = "kg_cadence"
SENDER_ENTITY = "entity_kg_cadence"


@pytest.fixture()
def books(two_entities):
  """The reporting standard, the presentation taxonomy holding its
  statements, and a taxonomy for what reports bring with them."""
  s = two_entities.session
  s.add_all(
    [
      Taxonomy(
        id="tax_std",
        name="rs-gaap v1",
        taxonomy_type="reporting_standard",
        standard="rs-gaap",
      ),
      Taxonomy(id="tax_pres", name="rs-gaap-presentation v1", taxonomy_type="mapping"),
      Taxonomy(id="tax_recv", name="Received", taxonomy_type="reporting"),
    ]
  )
  s.flush()
  s.add_all(
    [
      Structure(
        id="st_bs",
        name="Balance Sheet",
        block_type="balance_sheet",
        taxonomy_id="tax_pres",
      ),
      Structure(
        id="st_is",
        name="Income Statement",
        block_type="income_statement",
        taxonomy_id="tax_pres",
      ),
      Structure(
        id="st_cf",
        name="Cash Flow Statement",
        block_type="cash_flow_statement",
        taxonomy_id="tax_pres",
      ),
      Structure(
        id="st_note",
        name="Revenue note",
        block_type="regulatory_disclosure",
        taxonomy_id="tax_recv",
      ),
    ]
  )
  s.flush()
  return two_entities


def _report(s, report_id: str, **kw) -> Report:
  row = Report(
    id=report_id,
    name=f"Report {report_id}",
    taxonomy_id=kw.pop("taxonomy_id", "tax_std"),
    period_start=date(2026, 1, 1),
    period_end=date(2026, 3, 31),
    created_by="usr_1",
    generation_status="published",
    **kw,
  )
  s.add(row)
  s.flush()
  return row


def _fact_set(s, fs_id: str, report_id: str, structure_id: str, entity_id: str):
  s.add(
    FactSet(
      id=fs_id,
      structure_id=structure_id,
      period_start=date(2026, 1, 1),
      period_end=date(2026, 3, 31),
      factset_type="report",
      entity_id=entity_id,
      report_id=report_id,
      provenance={"origin": "pivot", "mapping_id": "m", "period": "2026-03"},
    )
  )
  s.flush()


def _linked_sender(s) -> Entity:
  row = Entity(
    name="Cadence Labs, Inc.",
    is_parent=False,
    source="linked",
    created_by="usr_1",
    metadata_={"source_graph_id": SENDER_GRAPH, "source_entity_id": SENDER_ENTITY},
  )
  s.add(row)
  s.flush()
  return row


def _shared_report(s) -> Report:
  report = _report(
    s, "rpt_shared", origin="shared", source_graph_id=SENDER_GRAPH, entity_id=None
  )
  _fact_set(s, "fs_s_bs", report.id, "st_bs", SENDER_ENTITY)
  _fact_set(s, "fs_s_note", report.id, "st_note", SENDER_ENTITY)
  return report


class TestReportStructures:
  def test_an_authored_report_lists_the_statements_it_holds(self, books):
    s = books.session
    report = _report(s, "rpt_own", entity_id=books.parent.id)
    _fact_set(s, "fs_bs", report.id, "st_bs", books.parent.id)
    _fact_set(s, "fs_is", report.id, "st_is", books.parent.id)

    got = get_report(s, report.id)

    assert got is not None
    # Its own two statements in statement order, never the cash flow it lacks.
    assert [(x.id, x.block_type) for x in got.structures] == [
      ("st_bs", "balance_sheet"),
      ("st_is", "income_statement"),
    ]
    listed = {r.id: r for r in list_reports(s).reports}
    assert [x.id for x in listed[report.id].structures] == ["st_bs", "st_is"]

  def test_a_shared_in_report_lists_its_sections(self, books):
    s = books.session
    _linked_sender(s)
    report = _shared_report(s)

    got = get_report(s, report.id)

    assert got is not None
    assert [x.id for x in got.structures] == ["st_bs", "st_note"]

  def test_a_file_lists_every_section_it_brought(self, books):
    s = books.session
    linked = _linked_sender(s)
    report = _report(
      s,
      "rpt_file",
      origin="uploaded",
      entity_id=linked.id,
      taxonomy_id="tax_recv",
      metadata_={"import": {"structure_ids": ["st_note"]}},
    )
    _fact_set(s, "fs_f_bs", report.id, "st_bs", linked.id)

    got = get_report(s, report.id)

    assert got is not None
    # The statement it carries figures for, and the note it brought without.
    assert [x.id for x in got.structures] == ["st_bs", "st_note"]


def _envelope(session, fact_set_id: str) -> InformationBlockEnvelope:
  fs = session.get(FactSet, fact_set_id)
  return InformationBlockEnvelope(
    id=fs.structure_id,
    block_type="balance_sheet",
    name="block",
    display_name="Balance Sheet",
    category="Reporting",
    entity_id=fs.entity_id,
    fact_set=FactSetLite(
      id=fs.id,
      structure_id=fs.structure_id,
      period_start=fs.period_start,
      period_end=fs.period_end,
      factset_type=fs.factset_type,
      entity_id=fs.entity_id,
      report_id=fs.report_id,
    ),
    information_model=InformationModelResponse(concept_arrangement="roll_up"),
    artifact=ArtifactResponse(mechanics=StatementMechanics(kind="statement_renderer")),
  )


class TestReceivedReportEntity:
  def test_a_listed_counterparty_resolves_by_id(self, books):
    s = books.session
    linked = _linked_sender(s)
    assert linked.id in {e.id for e in list_entities(s)}

    got = get_entity(s, linked.id)

    assert got is not None
    assert (got.id, got.source) == (linked.id, "linked")

  def test_the_consolidation_entity_resolves_as_itself(self, books):
    """The consolidation entity was always one of the graph's own: naming it
    returns it, never the group parent it posts for."""
    s = books.session
    consolidation = Entity(
      name="Consolidation Adjustments",
      is_parent=False,
      source="native",
      entity_role="consolidation",
      parent_entity_id=books.parent.id,
      created_by="usr_1",
    )
    s.add(consolidation)
    s.flush()

    got = get_entity(s, consolidation.id)

    assert got is not None
    assert (got.id, got.entity_role) == (consolidation.id, "consolidation")

  def test_no_id_still_means_the_group_parent(self, books):
    _linked_sender(books.session)

    got = get_entity(books.session)

    assert got is not None
    assert got.id == books.parent.id

  def test_an_unknown_id_is_still_not_in_the_graph(self, books):
    with pytest.raises(EntityNotInGraphError):
      get_entity(books.session, "ent_nowhere")

  def test_the_package_names_the_linked_row_not_the_senders_id(self, books):
    s = books.session
    linked = _linked_sender(s)
    report = _shared_report(s)

    with patch(
      "robosystems.operations.information_block.reads.get_information_block_for_fact_set",
      side_effect=_envelope,
    ):
      package = get_report_package(s, report.id)

    assert package is not None
    assert len(package.items) == 2
    for item in package.items:
      assert item.block.entity_id == linked.id
      assert item.block.fact_set is not None
      assert item.block.fact_set.entity_id == linked.id

  def test_an_authored_package_keeps_its_own_entity(self, books):
    s = books.session
    # Filed: a read leaves a filed report's columns as they are.
    report = _report(s, "rpt_own", entity_id=books.parent.id, filing_status="filed")
    _fact_set(s, "fs_bs", report.id, "st_bs", books.parent.id)

    with patch(
      "robosystems.operations.information_block.reads.get_information_block_for_fact_set",
      side_effect=_envelope,
    ):
      package = get_report_package(s, report.id)

    assert package is not None
    assert [i.block.entity_id for i in package.items] == [books.parent.id]

  def test_block_summaries_read_as_a_counterparty(self, books):
    s = books.session
    linked = _linked_sender(s)
    _shared_report(s)
    # A shared-in fact names its block only through its set.
    s.add_all(
      [
        Fact(
          element_id=element,
          value=10,
          unit="USD",
          period_start=date(2026, 1, 1),
          period_end=date(2026, 3, 31),
          period_type="duration",
          entity_id=SENDER_ENTITY,
          structure_id=None,
          fact_set_id=fact_set,
        )
        for element, fact_set in [
          ("el_cash", "fs_s_bs"),
          ("el_ar", "fs_s_bs"),
          ("el_note", "fs_s_note"),
        ]
      ]
    )
    s.flush()

    rows = list_information_block_summaries(s, entity_id=linked.id)

    counts = {r.id: (r.entity_id, r.fact_count) for r in rows}
    # The counterparty's, counting each block's figures shared in for it.
    assert counts["st_bs"] == (linked.id, 2)
    assert counts["st_is"] == (linked.id, 0)


class TestParentCompanyOnly:
  def test_a_group_parents_own_report_says_parent_company_only(self, books):
    s = books.session
    report = _report(s, "rpt_parent", entity_id=books.parent.id)

    got = get_report(s, report.id)

    assert got is not None
    assert got.entity_name == "Harbor Holdings (parent company only)"
    # The stored name is untouched.
    assert s.get(Entity, books.parent.id).name == "Harbor Holdings"

  @pytest.mark.parametrize(
    ("joined_on", "left_on"),
    [(date(2026, 4, 1), None), (None, date(2025, 12, 31))],
    ids=["joined-after", "left-before"],
  )
  def test_a_parent_with_no_member_in_the_period_keeps_its_name(
    self, books, joined_on, left_on
  ):
    """Its books for a quarter with no subsidiary are the whole group's."""
    s = books.session
    sub = s.get(Entity, books.sub.id)
    sub.joined_on, sub.left_on = joined_on, left_on
    s.flush()
    report = _report(
      s, "rpt_parent_alone", entity_id=books.parent.id, comparative=False
    )

    got = get_report(s, report.id)

    assert got is not None
    assert got.entity_name == "Harbor Holdings"

  def test_a_subsidiarys_report_keeps_its_name(self, books):
    s = books.session
    report = _report(s, "rpt_sub", entity_id=books.sub.id)

    got = get_report(s, report.id)

    assert got is not None
    assert got.entity_name == "Maple Court LLC"

  def test_a_company_with_no_group_keeps_its_name(self, tenant_session):
    s = tenant_session
    s.add(Taxonomy(id="tax_std", name="rs-gaap v1", taxonomy_type="reporting_standard"))
    solo = Entity(name="Solo Co", is_parent=True, source="native", created_by="usr_1")
    s.add(solo)
    s.flush()
    report = _report(s, "rpt_solo", entity_id=solo.id)

    got = get_report(s, report.id)

    assert got is not None
    assert got.entity_name == "Solo Co"
