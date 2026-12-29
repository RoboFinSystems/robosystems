"""The received-reports writer leaves the rows the authored-taxonomy command
leaves, and holds a report to the same rules.

The command (``reporting_extension.update``) is the reference for what a
received report's vocabulary looks like. Each scenario here runs twice in one
tenant, once through the writer and once through the command the way the
importer called it before, and the rows are compared with ids and timestamps
set aside. The one intended difference is the structural auto rules, which a
received section no longer gets.
"""

from __future__ import annotations

from collections.abc import Collection
from typing import Any, cast
from unittest.mock import patch

import pytest
from sqlalchemy import (
  create_engine,
  delete,
  exists,
  func,
  literal_column,
  or_,
  select,
  text,
  update,
)
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, aliased

from robosystems.config import env
from robosystems.db.extensions import extensions_session
from robosystems.models.api.taxonomy_block import (
  CreateTaxonomyBlockRequest,
  DeleteTaxonomyBlockRequest,
  TaxonomyBlockAssociationRequest,
  TaxonomyBlockElementRequest,
  TaxonomyBlockStructureRequest,
  UpdateTaxonomyBlockRequest,
)
from robosystems.models.extensions import (
  Association,
  Element,
  Fact,
  LineItem,
  Report,
  Rule,
  Structure,
  Taxonomy,
  VerificationResult,
)
from robosystems.models.extensions.dimension import Dimension
from robosystems.models.extensions.entity import Entity
from robosystems.models.extensions.roboledger.dimension_junctions import (
  fact_dimensions,
)
from robosystems.models.extensions.roboledger.fact_set import FactSet
from robosystems.operations.roboledger.commands import (
  received_vocabulary,
  report_import,
)
from robosystems.operations.roboledger.commands.report_import import import_report
from robosystems.operations.roboledger.commands.reports import delete_report
from robosystems.operations.roboledger.line_dimensions import REPORT_DIMENSION_TYPES
from robosystems.operations.taxonomy_block import reporting_extension
from robosystems.operations.taxonomy_block.commands import (
  create_taxonomy_block,
  delete_taxonomy_block,
  update_taxonomy_block,
)
from robosystems.operations.taxonomy_block.validators import (
  TaxonomyBlockValidationError,
)
from tests.operations.roboledger.commands.test_report_import_db import _holon
from tests.tenant_schema import claim_provisioned_schema, release_tenant_schema

pytestmark = pytest.mark.integration

GRAPH = "kgdddddddddddddddd74"
ACME = "ent_issuer_acme"
BOLT = "ent_issuer_bolt"
_S3 = "robosystems.operations.roboledger.commands.report_import.S3Client"
_DELETE_ARTIFACTS = (
  "robosystems.operations.roboledger.commands.reports.delete_report_artifacts"
)


@pytest.fixture()
def tenant():
  url = env.EXTENSIONS_DATABASE_URL
  if not url:
    pytest.skip("EXTENSIONS_DATABASE_URL not configured")
  db = create_engine(url)
  try:
    with db.connect() as probe:
      probe.execute(text("SELECT 1"))
  except OperationalError as exc:
    db.dispose()
    pytest.skip(f"extensions database unreachable: {exc.orig}")
  try:
    claim_provisioned_schema(GRAPH)
    with (
      patch(_S3) as s3,
      patch(_DELETE_ARTIFACTS),
      extensions_session(GRAPH) as session,
    ):
      s3.return_value.upload_string.return_value = True
      for entity_id, name in ((ACME, "Acme Co"), (BOLT, "Bolt Co")):
        session.add(
          Entity(
            id=entity_id,
            name=name,
            source="linked",
            is_parent=False,
            status="active",
            created_by="usr_1",
          )
        )
      session.flush()
      yield session
  finally:
    with db.begin() as conn:
      release_tenant_schema(conn, GRAPH)
    db.dispose()


# ── The reference: the importer's calls into the authored-taxonomy command,
# as they were before received reports had a writer of their own. ──────────


def _reference_apply(
  session: Session,
  extension: Taxonomy,
  load: received_vocabulary.Load,
  *,
  element_ids: dict[str, str],
  remove_structure_ids: Collection[str],
  created_by: str,
) -> dict[str, str]:
  live = set(
    session.execute(
      select(Structure.id).where(
        Structure.taxonomy_id == extension.id,
        Structure.id.in_(list(remove_structure_ids)),
      )
    ).scalars()
  )
  # The command resolves a concept in its own vocabulary or in the library.
  # One the graph holds elsewhere was linked by hand once the sections existed.
  home = {str(extension.id), str(extension.parent_taxonomy_id)}
  foreign = {
    str(qname)
    for qname, taxonomy_id in session.execute(
      select(Element.qname, Element.taxonomy_id).where(
        Element.qname.in_(list(element_ids))
      )
    ).all()
    if str(taxonomy_id) not in home
  }
  through_command = [
    a for a in load.arcs if a.from_qname not in foreign and a.to_qname not in foreign
  ]
  placed_here = [
    a for a in load.arcs if a.from_qname in foreign or a.to_qname in foreign
  ]
  # The command knows a section by its name; the writer by its key.
  name_of = {received_vocabulary.section_key(s): s.name for s in load.sections}
  reporting_extension.update(
    session,
    UpdateTaxonomyBlockRequest(
      taxonomy_id=str(extension.id),
      elements_to_add=load.concepts,
      structures_to_add=load.sections,
      structures_to_remove=sorted(str(s) for s in live),
      associations_to_add=[
        TaxonomyBlockAssociationRequest(
          structure_ref=name_of[arc.section],
          from_ref=arc.from_qname,
          to_ref=arc.to_qname,
          association_type=cast("Any", arc.kind),
          order_value=arc.order_value,
          arcrole=arc.arcrole,
          weight=arc.weight,
          metadata=arc.metadata,
        )
        for arc in through_command
      ],
    ),
    created_by,
  )
  session.flush()
  added = [str(c.qname) for c in load.concepts]
  if added:
    session.execute(
      update(Element)
      .where(Element.taxonomy_id == extension.id, Element.qname.in_(added))
      .values(source=received_vocabulary.RECEIVED_ELEMENT_SOURCE)
    )
    session.flush()
  names = [s.name for s in load.sections]
  by_name = {
    str(name): str(structure_id)
    for name, structure_id in session.execute(
      select(Structure.name, Structure.id).where(
        Structure.taxonomy_id == extension.id, Structure.name.in_(names)
      )
    ).all()
  }
  section_ids = {key: by_name[name] for key, name in name_of.items()}
  if placed_here:
    ids = report_import._element_ids(
      session, {q for a in placed_here for q in (a.from_qname, a.to_qname)}
    )
    for arc in placed_here:
      session.add(
        Association(
          structure_id=section_ids[arc.section],
          from_element_id=ids[arc.from_qname],
          to_element_id=ids[arc.to_qname],
          association_type=arc.kind,
          order_value=arc.order_value,
          arcrole=arc.arcrole,
          weight=arc.weight,
          metadata_=dict(arc.metadata),
          created_by=created_by,
        )
      )
    session.flush()
  return section_ids


def _reference_remove_sections(
  session: Session, extension: Taxonomy, structure_ids: Collection[str]
) -> None:
  ids = sorted(str(s) for s in structure_ids)
  if ids:
    reporting_extension.update(
      session,
      UpdateTaxonomyBlockRequest(
        taxonomy_id=str(extension.id), structures_to_remove=ids
      ),
      "usr_1",
    )


def _reference_remove_unused_dimensions(
  session: Session, dimension_ids: Collection[str]
) -> int:
  """Every report breakdown no fact names, whichever report named it."""
  unused = (
    session.execute(
      select(Dimension.id).where(
        Dimension.dimension_type.in_(REPORT_DIMENSION_TYPES),
        ~exists().where(fact_dimensions.c.dimension_id == Dimension.id),
      )
    )
    .scalars()
    .all()
  )
  if unused:
    session.execute(delete(Dimension).where(Dimension.id.in_(unused)))
    session.flush()
  return len(unused)


def _reference_remove_unused_concepts(
  session: Session, extension: Taxonomy, element_ids: Collection[str]
) -> list[str]:
  """Every concept of the vocabulary nothing uses, through the command."""
  child = aliased(Element)
  named = {
    str(element_id)
    for metadata in session.execute(
      select(Dimension.metadata_).where(
        Dimension.dimension_type.in_(REPORT_DIMENSION_TYPES)
      )
    ).scalars()
    for element_id in (
      (metadata or {}).get("axis_element_id"),
      (metadata or {}).get("member_element_id"),
    )
    if element_id
  }
  qnames = [
    str(q)
    for q in session.execute(
      select(Element.qname)
      .where(
        Element.taxonomy_id == extension.id,
        Element.id.not_in(named),
        ~exists().where(Fact.element_id == Element.id),
        ~exists().where(LineItem.element_id == Element.id),
        ~exists().where(child.parent_id == Element.id),
        ~exists().where(
          or_(
            Association.from_element_id == Element.id,
            Association.to_element_id == Element.id,
          )
        ),
      )
      .order_by(Element.qname)
    ).scalars()
    if q
  ]
  if qnames:
    reporting_extension.update(
      session,
      UpdateTaxonomyBlockRequest(
        taxonomy_id=str(extension.id), elements_to_remove=qnames
      ),
      "usr_1",
    )
  return qnames


def _through_the_command():
  """Patch the importer back onto the authored-taxonomy command."""
  return (
    patch.object(report_import, "_apply_vocabulary", _reference_apply),
    patch.object(received_vocabulary, "remove_sections", _reference_remove_sections),
    patch.object(
      received_vocabulary,
      "remove_unused_dimensions",
      _reference_remove_unused_dimensions,
    ),
    patch.object(
      received_vocabulary,
      "remove_unused_concepts",
      _reference_remove_unused_concepts,
    ),
  )


# ── What a graph holds, with ids and timestamps set aside. ─────────────────


def _ordered(rows) -> list[Any]:
  """Rows in a fixed order; ``repr`` so an empty value sorts beside a text."""
  return sorted(rows, key=repr)


def _snapshot(session: Session) -> dict[str, Any]:
  session.flush()
  session.expire_all()
  extension = report_import._received_taxonomy(session)
  if extension is None:
    return {"extension": None}
  qname = {
    str(i): str(q)
    for i, q in session.execute(select(Element.id, Element.qname)).all()
    if q
  }
  section = {
    str(i): str(n)
    for i, n in session.execute(
      select(Structure.id, Structure.name).where(Structure.taxonomy_id == extension.id)
    ).all()
  }
  names = {**qname, **section}

  def named(value: Any) -> Any:
    """``value`` with every id of a concept or a section replaced by its name."""
    if isinstance(value, dict):
      return {k: named(v) for k, v in sorted(value.items(), key=repr)}
    if isinstance(value, list):
      return [named(v) for v in value]
    return names.get(value, value) if isinstance(value, str) else value

  elements = _ordered(
    (
      str(e.qname),
      e.name,
      e.description,
      e.code,
      e.balance_type,
      e.period_type,
      e.element_type,
      e.is_abstract,
      e.is_monetary,
      e.item_type,
      e.source,
      e.is_active,
      qname.get(str(e.parent_id)) if e.parent_id else None,
      repr(sorted((e.metadata_ or {}).items())),
      e.created_by,
    )
    for e in session.execute(
      select(Element).where(Element.taxonomy_id == extension.id)
    ).scalars()
  )
  structures = _ordered(
    (
      s.name,
      s.description,
      s.block_type,
      s.concept_arrangement,
      s.is_active,
      repr(sorted((s.metadata_ or {}).items())),
      s.created_by,
    )
    for s in session.execute(
      select(Structure).where(Structure.taxonomy_id == extension.id)
    ).scalars()
  )
  associations = _ordered(
    (
      section[str(a.structure_id)],
      a.association_type,
      qname[str(a.from_element_id)],
      qname[str(a.to_element_id)],
      a.order_value,
      a.arcrole,
      a.weight,
      repr(sorted((a.metadata_ or {}).items(), key=repr)),
      a.created_by,
    )
    for a in session.execute(
      select(Association).where(Association.structure_id.in_(list(section)))
    ).scalars()
  )
  rules = session.execute(
    select(Rule).where(Rule.taxonomy_id == extension.id)
  ).scalars()
  own_rules, auto_on_sections = [], 0
  for rule in rules:
    if rule.rule_origin == "auto":
      auto_on_sections += 1 if rule.target_structure_id else 0
      continue
    own_rules.append(
      (
        section.get(str(rule.target_structure_id)),
        rule.target_kind,
        rule.rule_origin,
        rule.rule_category,
        rule.rule_pattern,
        rule.rule_expression,
        rule.rule_severity,
        rule.rule_message,
        repr(named(rule.rule_variables or [])),
        repr(named(rule.metadata_ or {})),
      )
    )
  results = _ordered(
    (section.get(str(structure_id)), status, count)
    for structure_id, status, count in session.execute(
      select(
        VerificationResult.structure_id,
        VerificationResult.status,
        func.count(VerificationResult.id),
      ).group_by(VerificationResult.structure_id, VerificationResult.status)
    ).all()
  )
  facts = _ordered(
    (
      section.get(str(structure_id)),
      qname[str(element_id)],
      str(period_end),
      value,
      string_value,
      unit,
      decimals,
      breakdowns,
    )
    for (
      structure_id,
      element_id,
      period_end,
      value,
      string_value,
      unit,
      decimals,
      breakdowns,
    ) in session.execute(
      select(
        FactSet.structure_id,
        Fact.element_id,
        Fact.period_end,
        Fact.value,
        Fact.string_value,
        Fact.unit,
        Fact.decimals,
        select(
          func.string_agg(
            Dimension.value, literal_column("'|' ORDER BY dimensions.value")
          )
        )
        .select_from(fact_dimensions)
        .join(Dimension, Dimension.id == fact_dimensions.c.dimension_id)
        .where(fact_dimensions.c.fact_id == Fact.id)
        .scalar_subquery(),
      ).join(FactSet, FactSet.id == Fact.fact_set_id)
    ).all()
  )
  # What a delete goes by: each report's vocabulary and the sections it brought.
  reports = _ordered(
    (
      r.name,
      r.entity_id,
      r.origin,
      str(r.taxonomy_id) == str(extension.id),
      sorted(
        section.get(sid, f"missing {sid}")
        for sid in report_import._brought_structure_ids(r)
      ),
    )
    for r in session.execute(select(Report)).scalars()
  )
  marked = [
    t
    for t in session.execute(select(Taxonomy)).scalars()
    if received_vocabulary.is_received_vocabulary(t)
  ]
  # Arcs outside the vocabulary that name one of its concepts.
  vocabulary_element_ids = [
    str(i)
    for i in session.execute(
      select(Element.id).where(Element.taxonomy_id == extension.id)
    ).scalars()
  ]
  outside_arcs = session.execute(
    select(func.count(Association.id)).where(
      Association.structure_id.not_in(list(section)),
      or_(
        Association.from_element_id.in_(vocabulary_element_ids),
        Association.to_element_id.in_(vocabulary_element_ids),
      ),
    )
  ).scalar_one()
  taxonomy_rules = _ordered(
    (r.rule_origin, r.rule_check_kind, r.target_kind)
    for r in session.execute(
      select(Rule).where(
        Rule.taxonomy_id == extension.id, Rule.target_structure_id.is_(None)
      )
    ).scalars()
  )
  dimensions = _ordered(
    (
      str(kind),
      str(value),
      qname.get(str((metadata or {}).get("axis_element_id"))),
      qname.get(str((metadata or {}).get("member_element_id"))),
      used,
    )
    for kind, value, metadata, used in session.execute(
      select(
        Dimension.dimension_type,
        Dimension.value,
        Dimension.metadata_,
        select(func.count())
        .select_from(fact_dimensions)
        .where(fact_dimensions.c.dimension_id == Dimension.id)
        .scalar_subquery(),
      ).where(Dimension.dimension_type.in_(REPORT_DIMENSION_TYPES))
    ).all()
  )
  return {
    "extension": (extension.name, extension.taxonomy_type),
    "elements": elements,
    "structures": structures,
    "associations": associations,
    "own_rules": sorted(own_rules, key=repr),
    "auto_rules_on_sections": auto_on_sections,
    "results": results,
    "facts": facts,
    "dimensions": dimensions,
    "reports": reports,
    "marked_taxonomies": len(marked),
    "outside_arcs": outside_arcs,
    "taxonomy_rules": taxonomy_rules,
  }


def _load(session: Session, entity_id: str, **holon: Any):
  return import_report(
    session, GRAPH, holon_text=_holon(**holon), entity_id=entity_id, created_by="usr_1"
  )


def _scenario(session: Session) -> list[dict[str, Any]]:
  """A load into an empty graph, a second report beside it, a replace that
  drops a breakdown, and both deletes, with the graph read after each."""
  seen: list[dict[str, Any]] = []
  # A firm's own extension already names one KPI, so each report's arcs to it
  # reach a concept that is neither the library's nor the vocabulary's.
  library = session.execute(
    select(Taxonomy).where(Taxonomy.standard == "rs-gaap")
  ).scalar_one()
  firm = Taxonomy(
    name="Firm KPIs",
    taxonomy_type="reporting_extension",
    parent_taxonomy_id=library.id,
    created_by="usr_1",
  )
  session.add(firm)
  session.flush()
  session.add(
    Element(
      qname="kpi:Headcount",
      name="Headcount",
      period_type="instant",
      is_monetary=False,
      taxonomy_id=firm.id,
      source="linked",
      created_by="usr_1",
    )
  )
  session.flush()
  first = _load(session, ACME, with_breakdown=True)
  seen.append(_snapshot(session))
  beside = _load(session, BOLT, headcount=7)
  seen.append(_snapshot(session))
  replacement = _load(session, ACME, headcount=45)
  assert replacement.replaced_report_ids == [first.report_id]
  seen.append(_snapshot(session))
  # The delete operation's own step, without its commit: the scenario runs
  # twice in one transaction.
  report_import.delete_received_reports(session, [beside.report_id], "usr_1")
  seen.append(_snapshot(session))
  report_import.delete_received_reports(session, [replacement.report_id], "usr_1")
  seen.append(_snapshot(session))
  return seen


def test_the_writer_leaves_the_rows_the_command_leaves(tenant):
  session = tenant
  attempt = session.begin_nested()
  written = _scenario(session)
  attempt.rollback()
  session.expire_all()

  attempt = session.begin_nested()
  patches = _through_the_command()
  for p in patches:
    p.start()
  try:
    reference = _scenario(session)
  finally:
    for p in patches:
      p.stop()
  attempt.rollback()

  assert len(written) == len(reference) == 5
  steps = ("first load", "second report", "replace", "delete one", "delete the last")
  for step, ours, theirs in zip(steps, written, reference, strict=True):
    # The command writes three structural rules a section; the writer none.
    assert ours.pop("auto_rules_on_sections") == 0, step
    held = len(theirs["structures"])
    assert theirs.pop("auto_rules_on_sections") == 3 * held, step
    for table in theirs:
      assert ours[table] == theirs[table], f"{step}: {table}"
  # The scenario wrote something to compare, and took all of it away again.
  assert len(written[0]["elements"]) >= 4 and written[0]["dimensions"]
  # The firm's KPI stayed the firm's: linked to, never copied in.
  assert "kpi:Headcount" not in {e[0] for e in written[0]["elements"]}
  assert any("kpi:Headcount" in (a[2], a[3]) for a in written[0]["associations"])
  assert all(
    len(step["reports"]) == n for step, n in zip(written, (1, 2, 2, 1, 0), strict=True)
  )
  assert len(written[1]["structures"]) == 6
  assert written[2]["dimensions"] == []
  assert (written[4]["elements"], written[4]["structures"], written[4]["facts"]) == (
    [],
    [],
    [],
  )


# ── The rules the command's validator holds a received report to, each fed
# to the writer as a load that breaks it against stored state. ─────────────


def _extension(session: Session) -> Taxonomy:
  _load(session, ACME)
  extension = report_import._received_taxonomy(session)
  assert extension is not None
  return extension


def _concept(qname: str, **fields: Any) -> TaxonomyBlockElementRequest:
  return TaxonomyBlockElementRequest(
    qname=qname, name=qname.rpartition(":")[2], **fields
  )


def _section(name: str, role_uri: str | None = None) -> TaxonomyBlockStructureRequest:
  return TaxonomyBlockStructureRequest(
    name=name, block_type=cast("Any", "regulatory_disclosure"), role_uri=role_uri
  )


def _codes(session: Session, extension: Taxonomy, load: received_vocabulary.Load):
  ids = report_import._element_ids(
    session,
    {q for arc in load.arcs for q in (arc.from_qname, arc.to_qname)},
  )
  before = _snapshot(session)
  with pytest.raises(TaxonomyBlockValidationError) as refused:
    received_vocabulary.write(
      session, extension, load, element_ids=ids, created_by="usr_1"
    )
  # A refused load writes nothing.
  assert _snapshot(session) == before
  return sorted({issue.code for issue in refused.value.issues})


def _arcs_by_section(session: Session, extension: Taxonomy, name: str):
  """Each section of that name with the concepts its arcs end on."""
  rows = session.execute(
    select(Structure.id, Element.qname)
    .join(Association, Association.structure_id == Structure.id)
    .join(Element, Element.id == Association.to_element_id)
    .where(Structure.taxonomy_id == extension.id, Structure.name == name)
  ).all()
  found: dict[str, set[str]] = {}
  for structure_id, qname in rows:
    found.setdefault(str(structure_id), set()).add(str(qname))
  return found


def test_two_sections_of_one_report_may_share_a_title(tenant):
  # A filer splits one disclosure over two roles and titles both alike. Each
  # is its own section with its own lines.
  extension = _extension(tenant)
  load = received_vocabulary.Load(
    sections=[
      _section("Debt (Details)", "http://acme.example/role/DebtDetails"),
      _section("Debt (Details)", "http://acme.example/role/DebtDetails_1"),
    ],
    arcs=[
      received_vocabulary.Arc(
        "http://acme.example/role/DebtDetails",
        "presentation",
        "rs-gaap:Liabilities",
        "rs-gaap:Cash",
      ),
      received_vocabulary.Arc(
        "http://acme.example/role/DebtDetails_1",
        "presentation",
        "rs-gaap:Liabilities",
        "rs-gaap:Assets",
      ),
    ],
  )
  ids = report_import._element_ids(
    tenant, {"rs-gaap:Liabilities", "rs-gaap:Cash", "rs-gaap:Assets"}
  )
  created = received_vocabulary.write(
    tenant, extension, load, element_ids=ids, created_by="usr_1"
  )

  assert len(set(created.values())) == 2
  by_section = _arcs_by_section(tenant, extension, "Debt (Details)")
  assert by_section == {
    created["http://acme.example/role/DebtDetails"]: {"rs-gaap:Cash"},
    created["http://acme.example/role/DebtDetails_1"]: {"rs-gaap:Assets"},
  }


def test_a_section_may_be_named_as_one_the_vocabulary_already_holds(tenant):
  extension = _extension(tenant)
  held = tenant.execute(
    select(Structure.name).where(Structure.taxonomy_id == extension.id).limit(1)
  ).scalar_one()
  load = received_vocabulary.Load(
    sections=[_section(held, "http://other.example/role/Same")]
  )
  received_vocabulary.write(tenant, extension, load, element_ids={}, created_by="u")

  named = tenant.execute(
    select(Structure.id).where(
      Structure.taxonomy_id == extension.id, Structure.name == held
    )
  ).all()
  assert len(named) == 2


def test_a_role_stated_twice_in_one_load_is_refused(tenant):
  extension = _extension(tenant)
  role = "http://acme.example/role/Twice"
  load = received_vocabulary.Load(
    sections=[_section("One", role), _section("Two", role)]
  )
  assert _codes(tenant, extension, load) == ["duplicate_structure_name"]


def test_two_sections_with_no_role_and_one_name_are_refused(tenant):
  # Nothing tells them apart, so nothing could say whose an arc is.
  extension = _extension(tenant)
  load = received_vocabulary.Load(sections=[_section("Twice"), _section("Twice")])
  assert _codes(tenant, extension, load) == ["duplicate_structure_name"]


def test_an_arc_to_a_concept_nobody_holds_is_refused(tenant):
  extension = _extension(tenant)
  load = received_vocabulary.Load(
    sections=[_section("Note")],
    arcs=[
      received_vocabulary.Arc("Note", "presentation", "rs-gaap:Assets", "kpi:Nowhere"),
      received_vocabulary.Arc("Note", "presentation", "kpi:Nobody", "rs-gaap:Cash"),
    ],
  )
  assert _codes(tenant, extension, load) == ["phantom_from_ref", "phantom_to_ref"]


def test_an_arc_on_a_section_the_load_does_not_bring_is_refused(tenant):
  extension = _extension(tenant)
  held = tenant.execute(
    select(Structure.name).where(Structure.taxonomy_id == extension.id).limit(1)
  ).scalar_one()
  # Another report's section is not this load's to write on.
  load = received_vocabulary.Load(
    arcs=[
      received_vocabulary.Arc(held, "presentation", "rs-gaap:Assets", "rs-gaap:Cash")
    ],
  )
  assert _codes(tenant, extension, load) == ["phantom_structure_ref"]


@pytest.mark.parametrize("kind", ["presentation", "calculation"])
def test_a_section_whose_arcs_go_round_is_refused(tenant, kind):
  extension = _extension(tenant)
  load = received_vocabulary.Load(
    sections=[_section("Loop")],
    arcs=[
      received_vocabulary.Arc("Loop", kind, "rs-gaap:Assets", "rs-gaap:Cash"),
      received_vocabulary.Arc("Loop", kind, "rs-gaap:Cash", "rs-gaap:Assets"),
    ],
  )
  assert _codes(tenant, extension, load) == ["cycle_detected"]


def test_a_new_concept_under_a_library_prefix_is_refused(tenant):
  extension = _extension(tenant)
  load = received_vocabulary.Load(concepts=[_concept("rs-gaap:MadeUpHere")])
  assert _codes(tenant, extension, load) == ["library_namespace_reserved"]


def test_a_new_concept_that_claims_to_be_the_librarys_is_refused(tenant):
  extension = _extension(tenant)
  load = received_vocabulary.Load(
    concepts=[_concept("kpi:Borrowed", metadata={"origin": "library"})]
  )
  assert _codes(tenant, extension, load) == ["library_origin_smuggled"]


def test_a_concept_declared_twice_is_refused(tenant):
  extension = _extension(tenant)
  load = received_vocabulary.Load(
    concepts=[_concept("kpi:Twice"), _concept("kpi:Twice")]
  )
  assert _codes(tenant, extension, load) == ["duplicate_element_qname"]


def test_a_section_a_filed_report_stands_on_is_not_removed(tenant):
  session = tenant
  result = _load(session, ACME)
  extension = report_import._received_taxonomy(session)
  assert extension is not None
  report = session.get(Report, result.report_id)
  assert report is not None
  report.filing_status = "filed"
  session.flush()
  section_ids = report_import._brought_structure_ids(report)

  with pytest.raises(TaxonomyBlockValidationError) as refused:
    received_vocabulary.remove_sections(session, extension, section_ids)

  assert [issue.code for issue in refused.value.issues] == ["protected_facts"]
  assert session.execute(
    select(func.count(Structure.id)).where(Structure.id.in_(section_ids))
  ).scalar_one() == len(section_ids)


def test_a_section_of_another_vocabulary_is_left_alone(tenant):
  session = tenant
  extension = _extension(session)
  library_section = session.execute(
    select(Structure.id).where(Structure.taxonomy_id != extension.id).limit(1)
  ).scalar_one()

  received_vocabulary.remove_sections(session, extension, [str(library_section)])

  assert session.get(Structure, library_section) is not None


def test_a_concept_still_in_use_is_never_swept(tenant):
  """Each thing that keeps a concept: a fact, an arc, a breakdown that names
  it. Handed every concept of the vocabulary, the sweep takes none."""
  session = tenant
  _load(session, ACME, with_breakdown=True)
  extension = report_import._received_taxonomy(session)
  assert extension is not None
  held = {
    str(i): str(q)
    for i, q in session.execute(
      select(Element.id, Element.qname).where(Element.taxonomy_id == extension.id)
    ).all()
  }
  assert {"kpi:Headcount", "kpi:RegionAxis", "kpi:East"} <= set(held.values())

  assert received_vocabulary.remove_unused_concepts(session, extension, held) == []
  # A library concept is not a candidate even when it is handed in unused.
  library_concept = session.execute(
    select(Element.id)
    .where(
      Element.created_by == received_vocabulary.LIBRARY_SEEDER,
      ~exists().where(Fact.element_id == Element.id),
    )
    .limit(1)
  ).scalar_one()
  assert (
    received_vocabulary.remove_unused_concepts(
      session, extension, [str(library_concept)]
    )
    == []
  )
  assert session.get(Element, library_concept) is not None


def test_a_delete_leaves_what_another_report_still_names(tenant):
  """Two reports name the same concepts and the same breakdown; deleting one
  takes its sections and facts and leaves everything the other still uses."""
  session = tenant
  first = _load(session, ACME, with_breakdown=True)
  _load(session, BOLT, with_breakdown=True)
  before = _snapshot(session)

  assert delete_report(session, first.report_id, acting_user_id="usr_1") is True

  after = _snapshot(session)
  assert after["elements"] == before["elements"]
  assert [d[:4] for d in after["dimensions"]] == [d[:4] for d in before["dimensions"]]
  assert len(after["structures"]) == len(before["structures"]) // 2
  assert all(name.startswith("Bolt Co") for name, *_ in after["structures"])


def test_a_received_section_gets_no_structural_rule(tenant):
  session = tenant
  _load(session, ACME)
  extension = report_import._received_taxonomy(session)
  assert extension is not None
  origins = session.execute(
    select(Rule.rule_origin, func.count(Rule.id))
    .where(Rule.target_structure_id.isnot(None), Rule.taxonomy_id == extension.id)
    .group_by(Rule.rule_origin)
  ).all()
  assert origins and "auto" not in {origin for origin, _ in origins}


def test_the_received_vocabulary_is_not_edited_through_the_update_operation(tenant):
  session = tenant
  extension = _extension(session)
  before = _snapshot(session)

  with pytest.raises(ValueError, match="received reports"):
    update_taxonomy_block(
      session,
      UpdateTaxonomyBlockRequest(
        taxonomy_id=str(extension.id), structures_to_add=[_section("By hand")]
      ),
      "usr_1",
      GRAPH,
    )

  assert _snapshot(session) == before


def test_an_authored_block_cannot_take_the_received_vocabularys_marker(tenant):
  """The importer finds the vocabulary it writes by a metadata key. A block
  someone authors may not carry it, or the next load would write there."""
  session = tenant
  library = session.execute(
    select(Taxonomy).where(Taxonomy.standard == "rs-gaap")
  ).scalar_one()

  with pytest.raises(ValueError, match="received reports"):
    create_taxonomy_block(
      session,
      CreateTaxonomyBlockRequest(
        name="Mine",
        taxonomy_type="reporting_extension",
        parent_taxonomy_id=str(library.id),
        metadata={received_vocabulary.RECEIVED_TAXONOMY_KEY: True},
      ),
      "usr_1",
      GRAPH,
    )

  assert report_import._received_taxonomy(session) is None


def test_the_received_vocabulary_is_not_deleted_through_the_delete_operation(tenant):
  """Deleting the vocabulary whole would leave its reports naming sections
  and concepts that are gone."""
  session = tenant
  extension = _extension(session)
  before = _snapshot(session)

  with pytest.raises(ValueError, match="cannot be deleted"):
    delete_taxonomy_block(
      session,
      DeleteTaxonomyBlockRequest(
        taxonomy_id=str(extension.id), cascade_facts=True, reason="by hand"
      ),
      "usr_1",
    )

  assert _snapshot(session) == before
