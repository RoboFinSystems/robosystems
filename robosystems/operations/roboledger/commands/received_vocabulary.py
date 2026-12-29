"""The received-reports vocabulary, written one report at a time.

A graph keeps one reporting extension that every received report adds to. A
load writes what its report brings, and a delete removes what its report
brought. Neither reads what the other reports hold: what a write asks of
stored state is asked by name or by id (the concepts the report cites, the
section names it is about to use, the sections it removes).

The authored-taxonomy command (``reporting_extension.update``) stays the
reference for what a row looks like. A concept and a section are built by the
functions it uses, a removal runs its own apply step, and each rule its
validator holds a received report to is checked here against the report's
own rows (``_check``). It is not called: it validates a taxonomy as one
document being edited, which this vocabulary is not.

A received section gets no structural auto rule. Its totals are checked by
the roll-up rules the importer writes for it.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Collection
from dataclasses import dataclass, field
from typing import Any

from sqlalchemy import delete, exists, literal_column, or_, select
from sqlalchemy.orm import Session, aliased

from robosystems.models.api.taxonomy_block import (
  TaxonomyBlockElementRequest,
  TaxonomyBlockStructureRequest,
  UpdateTaxonomyBlockRequest,
)
from robosystems.models.extensions import (
  Association,
  Element,
  Fact,
  FactSet,
  LineItem,
  Structure,
  Taxonomy,
)
from robosystems.models.extensions.dimension import Dimension
from robosystems.models.extensions.roboledger.dimension_junctions import (
  fact_dimensions,
)
from robosystems.operations.roboledger.line_dimensions import (
  REPORT_DIMENSION_TYPES,
)
from robosystems.operations.taxonomy_block._helpers import structure_from_request
from robosystems.operations.taxonomy_block.immutability import (
  find_protected_fact_sets,
)
from robosystems.operations.taxonomy_block.reporting_extension import (
  element_from_request,
)
from robosystems.operations.taxonomy_block.update_apply import (
  apply_elements_to_remove,
  apply_structures_to_remove,
)
from robosystems.operations.taxonomy_block.update_validator import (
  protected_facts_issue,
)
from robosystems.operations.taxonomy_block.validators import (
  TaxonomyBlockValidationError,
  ValidationIssue,
  detect_cycle,
  load_library_prefixes,
)

RECEIVED_ELEMENT_SOURCE = "linked"
RECEIVED_TAXONOMY_NAME = "Received Reports"
RECEIVED_TAXONOMY_KEY = "received_reports"
# The author the library seed writes on every row it owns.
LIBRARY_SEEDER = "library-seeder"

_ARC_KINDS = frozenset({"presentation", "calculation"})
# The element a breakdown's axis and member are, as the dimension row keeps
# them. Written out so the two expression indexes on ``dimensions`` match.
_AXIS_ELEMENT = literal_column("dimensions.metadata->>'axis_element_id'")
_MEMBER_ELEMENT = literal_column("dimensions.metadata->>'member_element_id'")


def _payload(**lists: Any) -> UpdateTaxonomyBlockRequest:
  """The lists an apply step reads, in the request it takes. Built without
  the request's own validation: that bounds what one caller may send, and a
  report's sections and concepts are bounded as a report."""
  return UpdateTaxonomyBlockRequest.model_construct(**lists)


def is_received_vocabulary(taxonomy: Taxonomy) -> bool:
  """Whether ``taxonomy`` is the graph's received-reports vocabulary."""
  metadata = taxonomy.metadata_
  return isinstance(metadata, dict) and bool(metadata.get(RECEIVED_TAXONOMY_KEY))


@dataclass(frozen=True)
class Arc:
  """One arc of a section: the section by its key (``section_key``), the ends
  by the names the report gives them."""

  section: str
  kind: str
  from_qname: str
  to_qname: str
  order_value: float | None = None
  arcrole: str | None = None
  weight: float | None = None
  metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class Load:
  """What one report brings: the concepts the graph has never seen, its
  sections, and their arcs.

  A section is told apart by its role, not its name: a report may give two
  of its sections one title, and two reports may name a section alike.
  """

  concepts: list[TaxonomyBlockElementRequest] = field(default_factory=list)
  sections: list[TaxonomyBlockStructureRequest] = field(default_factory=list)
  arcs: list[Arc] = field(default_factory=list)


@dataclass
class Leaving:
  """What the reports being removed named, collected before their rows go:
  the only concepts and breakdowns their removal can leave unused."""

  element_ids: set[str] = field(default_factory=set)
  dimension_ids: set[str] = field(default_factory=set)


def section_key(section: TaxonomyBlockStructureRequest) -> str:
  """What a load's arcs call one of its sections: the role URI the report
  states for it, or its name when it states none."""
  return str(section.role_uri or section.name)


def write(
  session: Session,
  extension: Taxonomy,
  load: Load,
  *,
  element_ids: dict[str, str],
  remove_structure_ids: Collection[str] = (),
  created_by: str,
) -> dict[str, str]:
  """Write one report's vocabulary and return its sections' ids by key
  (``section_key``).

  ``element_ids`` is every concept the report cites that the graph already
  holds, by qname. ``remove_structure_ids`` are the sections of the report
  this one replaces; they go first. The caller holds the vocabulary lock.
  """
  remove_sections(session, extension, remove_structure_ids)
  _check(session, extension, load, element_ids)

  added: dict[str, Element] = {}
  for request in load.concepts:
    element, qname = element_from_request(request, extension, created_by)
    # Not an account of this graph: ``linked`` keeps it out of the chart of
    # accounts and gives the graph its qname as written.
    element.source = RECEIVED_ELEMENT_SOURCE
    session.add(element)
    added[qname] = element
  session.flush()
  resolved = {**element_ids, **{q: str(e.id) for q, e in added.items()}}

  sections: dict[str, Structure] = {}
  for request in load.sections:
    structure = structure_from_request(
      request, taxonomy_id=str(extension.id), created_by=created_by
    )
    session.add(structure)
    sections[section_key(request)] = structure
  session.flush()
  section_ids = {key: str(structure.id) for key, structure in sections.items()}

  for arc in load.arcs:
    session.add(
      Association(
        structure_id=section_ids[arc.section],
        from_element_id=resolved[arc.from_qname],
        to_element_id=resolved[arc.to_qname],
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


def _check(
  session: Session, extension: Taxonomy, load: Load, element_ids: dict[str, str]
) -> None:
  """Hold the load to what the authored-taxonomy validator holds a received
  report to, on the load's own rows. Raises with every issue found."""
  issues: list[ValidationIssue] = []

  qnames = [str(c.qname) for c in load.concepts]
  for request in load.concepts:
    if not request.qname:
      raise ValueError("a received concept is named by its qname.")
    if request.parent_ref:
      raise ValueError(
        f"received concept {request.qname!r} names a parent; a received "
        "concept is written as the report states it."
      )
    if (request.metadata or {}).get("origin") == "library":
      issues.append(
        ValidationIssue(
          phase="library_origin_respect",
          code="library_origin_smuggled",
          message=(
            f"element {request.qname!r} declares origin='library' in metadata; "
            "tenants cannot author library rows through the envelope."
          ),
          context={"element_qname": request.qname},
        )
      )
  for qname, count in Counter(qnames).items():
    if count > 1 or qname in element_ids:
      issues.append(
        ValidationIssue(
          phase="uniqueness",
          code="duplicate_element_qname",
          message=f"element qname {qname!r} is declared more than once.",
          context={"qname": qname, "count": count},
        )
      )
  if qnames:
    reserved = load_library_prefixes(session)
    for qname in qnames:
      prefix = qname.split(":", 1)[0] if ":" in qname else ""
      if prefix in reserved:
        issues.append(
          ValidationIssue(
            phase="namespace_protection",
            code="library_namespace_reserved",
            message=(
              f"element {qname!r} declares under the library-owned prefix "
              f"{prefix!r}; author elements in your own extension namespace "
              f"and anchor to library concepts via arcs or parent_ref."
            ),
            context={"element_qname": qname, "prefix": prefix},
          )
        )

  for section in load.sections:
    if section.extends_network:
      raise ValueError(
        f"received section {section.name!r} extends a library network; a "
        "received section is the report's own."
      )
  # A section's title is the report's to choose: two sections of one report
  # may share it, and so may two reports. What a load may not do is state
  # one role twice, since its arcs could not be told apart. The issue keeps
  # the validator's code; its ``structure_name`` is the section's key here.
  titles = {section_key(s): s.name for s in load.sections}
  for key, count in Counter(section_key(s) for s in load.sections).items():
    if count > 1:
      issues.append(
        ValidationIssue(
          phase="uniqueness",
          code="duplicate_structure_name",
          message=f"structure {key!r} appears {count} times in the envelope.",
          context={"structure_name": key, "count": count},
        )
      )

  declared = set(titles)
  known = set(element_ids) | set(qnames)
  by_network: dict[tuple[str, str], list[tuple[str, str]]] = defaultdict(list)
  for arc in load.arcs:
    if arc.kind not in _ARC_KINDS:
      raise ValueError(
        f"a received section holds presentation and calculation arcs, not {arc.kind!r}."
      )
    if arc.section not in declared:
      issues.append(
        ValidationIssue(
          phase="reference_resolution",
          code="phantom_structure_ref",
          message=(
            f"association references structure {arc.section!r} "
            f"which was not declared in this envelope."
          ),
          context={"structure_ref": arc.section},
        )
      )
    for code, label, ref in (
      ("phantom_from_ref", "from_ref", arc.from_qname),
      ("phantom_to_ref", "to_ref", arc.to_qname),
    ):
      if ref not in known:
        issues.append(
          ValidationIssue(
            phase="reference_resolution",
            code=code,
            message=f"association {label} {ref!r} does not resolve.",
            context={label: ref},
          )
        )
    by_network[(arc.section, arc.kind)].append((arc.from_qname, arc.to_qname))
  # No arc joins two reports' sections, so nothing stored can close a cycle.
  for (section, kind), arcs in by_network.items():
    cycle = detect_cycle(arcs)
    if cycle is not None:
      issues.append(
        ValidationIssue(
          phase="structural_integrity",
          code="cycle_detected",
          message=(
            f"cycle detected in {kind!r} arcs of structure "
            f"{titles.get(section, section)!r}: {' → '.join(cycle)}"
          ),
          context={
            "structure_ref": section,
            "association_type": kind,
            "cycle_path": cycle,
          },
        )
      )

  if issues:
    raise TaxonomyBlockValidationError(issues)


def remove_sections(
  session: Session, extension: Taxonomy, structure_ids: Collection[str]
) -> None:
  """Remove sections of the vocabulary with their arcs, their rules and those
  rules' results. An id that is not a section of this vocabulary is left
  alone; a section a filed report or a closed month still stands on is
  refused."""
  wanted = sorted({str(s) for s in structure_ids})
  if not wanted:
    return
  ids = sorted(
    str(s)
    for s in session.execute(
      select(Structure.id).where(
        Structure.taxonomy_id == extension.id, Structure.id.in_(wanted)
      )
    ).scalars()
  )
  if not ids:
    return
  protected = find_protected_fact_sets(session, structure_ids=ids)
  if protected.any:
    raise TaxonomyBlockValidationError(
      [protected_facts_issue(protected, {"structure_ids": ids})]
    )
  apply_structures_to_remove(
    session,
    extension,
    _payload(taxonomy_id=str(extension.id), structures_to_remove=ids),
  )


def leaving(
  session: Session, report_ids: Collection[str], structure_ids: Collection[str]
) -> Leaving:
  """What these reports and their sections name. Call before their fact sets
  are deleted."""
  reports = sorted({str(r) for r in report_ids})
  sections = sorted({str(s) for s in structure_ids})
  found = Leaving()
  if reports:
    found.element_ids.update(
      str(e)
      for e in session.execute(
        select(Fact.element_id)
        .join(FactSet, FactSet.id == Fact.fact_set_id)
        .where(FactSet.report_id.in_(reports))
        .distinct()
      ).scalars()
      if e
    )
    found.dimension_ids.update(
      str(d)
      for d in session.execute(
        select(fact_dimensions.c.dimension_id)
        .join(Fact, Fact.id == fact_dimensions.c.fact_id)
        .join(FactSet, FactSet.id == Fact.fact_set_id)
        .where(FactSet.report_id.in_(reports))
        .distinct()
      ).scalars()
    )
  if found.dimension_ids:
    for metadata in session.execute(
      select(Dimension.metadata_).where(Dimension.id.in_(found.dimension_ids))
    ).scalars():
      for key in ("axis_element_id", "member_element_id"):
        element_id = (metadata or {}).get(key)
        if element_id:
          found.element_ids.add(str(element_id))
  if sections:
    for from_id, to_id in session.execute(
      select(Association.from_element_id, Association.to_element_id).where(
        Association.structure_id.in_(sections)
      )
    ).all():
      found.element_ids.update(str(e) for e in (from_id, to_id) if e)
  return found


def remove_unused_dimensions(session: Session, dimension_ids: Collection[str]) -> int:
  """Of these breakdowns, drop the ones no fact names any more. Returns how
  many went."""
  candidates = sorted({str(d) for d in dimension_ids})
  if not candidates:
    return 0
  unused = (
    session.execute(
      select(Dimension.id).where(
        Dimension.id.in_(candidates),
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


def remove_unused_concepts(
  session: Session, extension: Taxonomy, element_ids: Collection[str]
) -> list[str]:
  """Of these concepts, drop the ones nothing uses any more, and return
  their qnames.

  Only a concept of this vocabulary that the library did not seed is a
  candidate, and only one with no fact, no line, no child, no arc in any
  section and no breakdown stated by it. The selection is the guard: what it
  returns is removed, under the vocabulary lock the caller holds, so nothing
  it found in use is touched.
  """
  candidates = sorted({str(e) for e in element_ids})
  if not candidates:
    return []
  child = aliased(Element)
  rows = session.execute(
    select(Element.qname, Element.id)
    .where(
      Element.id.in_(candidates),
      Element.taxonomy_id == extension.id,
      Element.created_by != LIBRARY_SEEDER,
      ~exists().where(Fact.element_id == Element.id),
      ~exists().where(LineItem.element_id == Element.id),
      ~exists().where(child.parent_id == Element.id),
      ~exists().where(
        or_(
          Association.from_element_id == Element.id,
          Association.to_element_id == Element.id,
        )
      ),
      ~exists().where(
        Dimension.dimension_type.in_(REPORT_DIMENSION_TYPES),
        or_(Element.id == _AXIS_ELEMENT, Element.id == _MEMBER_ELEMENT),
      ),
    )
    .order_by(Element.qname)
  ).all()
  unused = {str(qname): str(element_id) for qname, element_id in rows if qname}
  if unused:
    apply_elements_to_remove(
      session,
      extension,
      _payload(taxonomy_id=str(extension.id), elements_to_remove=sorted(unused)),
      unused,
    )
  return sorted(unused)


__all__ = [
  "LIBRARY_SEEDER",
  "RECEIVED_ELEMENT_SOURCE",
  "RECEIVED_TAXONOMY_KEY",
  "RECEIVED_TAXONOMY_NAME",
  "Arc",
  "Leaving",
  "Load",
  "is_received_vocabulary",
  "leaving",
  "remove_sections",
  "remove_unused_concepts",
  "remove_unused_dimensions",
  "section_key",
  "write",
]
