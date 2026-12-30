"""One reader for every Taxonomy Block envelope.

A block is a header, four counts and four sections (elements, structures,
associations, rules). A count is counted and a page is cut in SQL, and
neither is read unless it is asked for, so a read builds no more rows than it
returns. A graph's received reports share one block that grows with every
report loaded: there a count is a scan of that block's index, and a page
costs its own rows and those before it.

A block type differs from the next only by its :class:`Shape`.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable
from dataclasses import dataclass
from typing import Literal

from sqlalchemy import ColumnElement, Select, func, or_, select
from sqlalchemy.orm import Session

from robosystems.models.api.taxonomy_block import (
  TaxonomyBlockAssociation,
  TaxonomyBlockElement,
  TaxonomyBlockEnvelope,
  TaxonomyBlockRule,
  TaxonomyBlockStructure,
  TaxonomyBlockSummary,
)
from robosystems.models.extensions import (
  Association,
  Element,
  ElementTrait,
  Rule,
  Structure,
  Taxonomy,
  Trait,
)
from robosystems.operations.taxonomy_block.coa_mappings import (
  COA_MAPPING_BLOCK_TYPE,
  in_block,
  mapping_frameworks,
)
from robosystems.operations.taxonomy_block.rule_reads import project_rule

SECTIONS = ("elements", "structures", "associations", "rules")
COUNTS = ("element_count", "structure_count", "association_count", "rule_count")

# The most rows of one section a single read returns.
PAGE_MAX = 1000

_STATEMENT_TRAITS = "elementsOfFinancialStatements"


@dataclass(frozen=True)
class Shape:
  """How one block type projects its rows."""

  block_type: str
  display_name: str
  category: str
  owned_mappings: bool = False
  """Structures of the mapping taxonomies the block owns are its own (a chart)."""
  traits: bool = True
  """Elements carry their primary financial-statement trait."""
  foreign_qnames: bool = False
  """A parent or an arc end in another taxonomy is named, not left blank."""
  origin: Literal["library", "tenant"] | None = None
  """Every element's origin; ``None`` reads it from the taxonomy's lock."""
  sections: bool = True
  """``False`` for a container: a structure count and nothing else."""


@dataclass(frozen=True)
class Page:
  """Which sections of a block to read, and which rows of each."""

  limit: int = PAGE_MAX
  offset: int = 0
  sections: frozenset[str] = frozenset(SECTIONS)
  counts: frozenset[str] = frozenset(COUNTS)
  """The counts to count; one left out comes back 0 and costs nothing."""

  def __post_init__(self) -> None:
    if not 1 <= self.limit <= PAGE_MAX:
      raise ValueError(f"limit must be between 1 and {PAGE_MAX}")
    if self.offset < 0:
      raise ValueError("offset must be 0 or greater")
    if self.sections - set(SECTIONS):
      raise ValueError(f"sections must be drawn from {list(SECTIONS)}")
    if self.counts - set(COUNTS):
      raise ValueError(f"counts must be drawn from {list(COUNTS)}")


def page_of(
  sections: Collection[str] | None = None,
  *,
  limit: int = PAGE_MAX,
  offset: int = 0,
  counts: Collection[str] | None = None,
) -> Page:
  return Page(
    limit=limit,
    offset=offset,
    sections=frozenset(SECTIONS if sections is None else sections),
    counts=frozenset(COUNTS if counts is None else counts),
  )


def _structures_of(taxonomy_id: str, shape: Shape) -> ColumnElement[bool]:
  if shape.owned_mappings:
    return in_block(taxonomy_id)
  return Structure.taxonomy_id == taxonomy_id


def _structure_ids(taxonomy_id: str, shape: Shape) -> Select[tuple[str]]:
  return select(Structure.id).where(_structures_of(taxonomy_id, shape))


def _rules_of(taxonomy_id: str, shape: Shape) -> ColumnElement[bool]:
  """Rules that target the taxonomy, one of its structures or one of its
  elements. A rule that targets an association is not part of an envelope."""
  return or_(
    Rule.target_taxonomy_id == taxonomy_id,
    Rule.target_structure_id.in_(_structure_ids(taxonomy_id, shape)),
    Rule.target_element_id.in_(
      select(Element.id).where(Element.taxonomy_id == taxonomy_id)
    ),
  )


def _count(session: Session, source: type, where: ColumnElement[bool]) -> int:
  return int(
    session.execute(select(func.count()).select_from(source).where(where)).scalar_one()
  )


def _cut[T: tuple](statement: Select[T], page: Page | None) -> Select[T]:
  if page is None:
    return statement
  return statement.limit(page.limit).offset(page.offset)


def _name(
  session: Session,
  taxonomy_id: str,
  shape: Shape,
  known: dict[str, str | None],
  ids: Iterable[str | None],
) -> None:
  """Add to ``known`` the qname of each of ``ids`` it does not hold yet."""
  missing = {i for i in ids if i is not None and i not in known}
  if not missing:
    return
  query = select(Element.id, Element.qname).where(Element.id.in_(missing))
  if not shape.foreign_qnames:
    query = query.where(Element.taxonomy_id == taxonomy_id)
  for element_id, qname in session.execute(query):
    known[element_id] = qname


def _elements(
  session: Session,
  taxonomy: Taxonomy,
  shape: Shape,
  page: Page | None,
  known: dict[str, str | None],
) -> list[TaxonomyBlockElement]:
  taxonomy_id = str(taxonomy.id)
  rows = session.execute(
    _cut(
      select(
        Element.id,
        Element.qname,
        Element.name,
        Element.balance_type,
        Element.period_type,
        Element.element_type,
        Element.is_monetary,
        Element.item_type,
        Element.parent_id,
        Element.depth,
      )
      .where(Element.taxonomy_id == taxonomy_id)
      .order_by(Element.code, Element.name, Element.id),
      page,
    )
  ).all()
  for row in rows:
    known[row.id] = row.qname
  _name(session, taxonomy_id, shape, known, (row.parent_id for row in rows))

  trait_of: dict[str, str] = {}
  if shape.traits and rows:
    trait_of = dict(
      session.execute(
        select(ElementTrait.element_id, Trait.identifier)
        .join(Trait, ElementTrait.trait_id == Trait.id)
        .where(
          ElementTrait.element_id.in_([row.id for row in rows]),
          ElementTrait.is_primary.is_(True),
          Trait.category == _STATEMENT_TRAITS,
        )
      )
      .tuples()
      .all()
    )

  origin = shape.origin or ("library" if taxonomy.is_locked else "tenant")
  return [
    TaxonomyBlockElement(
      id=row.id,
      qname=row.qname,
      name=row.name,
      trait=trait_of.get(row.id),
      balance_type=row.balance_type,
      period_type=row.period_type,
      element_type=row.element_type,
      is_monetary=row.is_monetary,
      item_type=row.item_type,
      parent_qname=known.get(row.parent_id) if row.parent_id else None,
      depth=row.depth,
      origin=origin,
    )
    for row in rows
  ]


def _structures(
  session: Session, taxonomy_id: str, shape: Shape, page: Page | None
) -> list[TaxonomyBlockStructure]:
  rows = session.execute(
    _cut(
      select(Structure.id, Structure.name, Structure.block_type, Structure.description)
      .where(_structures_of(taxonomy_id, shape))
      .order_by(Structure.name, Structure.id),
      page,
    )
  ).all()
  framework_of: dict[str, str] = {}
  if shape.owned_mappings:
    framework_of = mapping_frameworks(
      session,
      [str(row.id) for row in rows if row.block_type == COA_MAPPING_BLOCK_TYPE],
    )
  return [
    TaxonomyBlockStructure(
      id=row.id,
      name=row.name,
      block_type=row.block_type,
      description=row.description,
      role_uri=None,
      target_framework=framework_of.get(str(row.id)),
    )
    for row in rows
  ]


def _associations(
  session: Session,
  taxonomy_id: str,
  shape: Shape,
  page: Page | None,
  known: dict[str, str | None],
) -> list[TaxonomyBlockAssociation]:
  # A structure's arcs together and in their order: the one order the
  # structure index serves, so a page costs its own rows and those before it.
  rows = session.execute(
    _cut(
      select(
        Association.id,
        Association.structure_id,
        Association.from_element_id,
        Association.to_element_id,
        Association.association_type,
        Association.order_value,
        Association.arcrole,
        Association.weight,
      )
      .where(Association.structure_id.in_(_structure_ids(taxonomy_id, shape)))
      .order_by(Association.structure_id, Association.order_value, Association.id),
      page,
    )
  ).all()
  _name(
    session,
    taxonomy_id,
    shape,
    known,
    (end for row in rows for end in (row.from_element_id, row.to_element_id)),
  )
  return [
    TaxonomyBlockAssociation(
      id=row.id,
      structure_id=row.structure_id,
      from_element_qname=known.get(row.from_element_id) or "",
      to_element_qname=known.get(row.to_element_id) or "",
      association_type=row.association_type,
      order_value=row.order_value,
      arcrole=row.arcrole,
      weight=row.weight,
    )
    for row in rows
  ]


def _rules(
  session: Session,
  taxonomy_id: str,
  shape: Shape,
  page: Page | None,
  known: dict[str, str | None],
) -> list[TaxonomyBlockRule]:
  rows = (
    session.execute(
      _cut(
        select(Rule)
        .where(_rules_of(taxonomy_id, shape))
        .order_by(Rule.created_at, Rule.id),
        page,
      )
    )
    .scalars()
    .all()
  )
  _name(session, taxonomy_id, shape, known, (row.target_element_id for row in rows))
  return [project_rule(row, known) for row in rows]


def _parent_name(session: Session, taxonomy: Taxonomy, shape: Shape) -> str | None:
  if not shape.sections or not taxonomy.parent_taxonomy_id:
    return None
  parent = session.get(Taxonomy, taxonomy.parent_taxonomy_id)
  return str(parent.name) if parent is not None else None


def _header(session: Session, taxonomy: Taxonomy, shape: Shape) -> dict[str, object]:
  return {
    "id": taxonomy.id,
    "name": taxonomy.name,
    "taxonomy_type": taxonomy.taxonomy_type,
    "display_name": shape.display_name,
    "category": shape.category,
    "parent_taxonomy_id": taxonomy.parent_taxonomy_id,
    "parent_taxonomy_name": _parent_name(session, taxonomy, shape),
    "version": taxonomy.version,
    "standard": taxonomy.standard,
    "namespace_uri": taxonomy.namespace_uri,
    "is_locked": taxonomy.is_locked,
  }


def _counts(
  session: Session,
  taxonomy_id: str,
  shape: Shape,
  wanted: Collection[str] = COUNTS,
) -> dict[str, int]:
  """Each count in ``wanted``, counted in SQL. A container has only its
  structure count."""
  counted: dict[str, int] = {}
  if "structure_count" in wanted:
    counted["structure_count"] = _count(
      session, Structure, _structures_of(taxonomy_id, shape)
    )
  if not shape.sections:
    return counted
  if "element_count" in wanted:
    counted["element_count"] = _count(
      session, Element, Element.taxonomy_id == taxonomy_id
    )
  if "association_count" in wanted:
    counted["association_count"] = _count(
      session,
      Association,
      Association.structure_id.in_(_structure_ids(taxonomy_id, shape)),
    )
  if "rule_count" in wanted:
    counted["rule_count"] = _count(session, Rule, _rules_of(taxonomy_id, shape))
  return counted


def summarize(
  session: Session,
  taxonomy: Taxonomy,
  shape: Shape,
  counts: Collection[str] = COUNTS,
) -> TaxonomyBlockSummary:
  """A block's header and the ``counts`` asked for, with none of its rows
  read."""
  return TaxonomyBlockSummary.model_validate(
    {
      **_header(session, taxonomy, shape),
      **_counts(session, str(taxonomy.id), shape, counts),
    }
  )


def build(
  session: Session, taxonomy_id: str, shape: Shape, page: Page | None = None
) -> TaxonomyBlockEnvelope | None:
  """A block's envelope, or ``None`` when the taxonomy is missing or of
  another type.

  With a ``page``, only the sections it names are read, ``limit`` rows of
  each from ``offset``, and the counts it names say how many rows each
  section holds. Without one every section is read whole: what a write
  answers with.
  """
  taxonomy = session.get(Taxonomy, taxonomy_id)
  if taxonomy is None or taxonomy.taxonomy_type != shape.block_type:
    return None
  header = _header(session, taxonomy, shape)
  if not shape.sections:
    asked = COUNTS if page is None else page.counts
    return TaxonomyBlockEnvelope.model_validate(
      {**header, **_counts(session, taxonomy_id, shape, asked)}
    )

  wanted = frozenset(SECTIONS) if page is None else page.sections
  known: dict[str, str | None] = {}
  elements = (
    _elements(session, taxonomy, shape, page, known) if "elements" in wanted else []
  )
  structures = (
    _structures(session, taxonomy_id, shape, page) if "structures" in wanted else []
  )
  associations = (
    _associations(session, taxonomy_id, shape, page, known)
    if "associations" in wanted
    else []
  )
  rules = _rules(session, taxonomy_id, shape, page, known) if "rules" in wanted else []

  counts = (
    {
      "element_count": len(elements),
      "structure_count": len(structures),
      "association_count": len(associations),
      "rule_count": len(rules),
    }
    if page is None
    else _counts(session, taxonomy_id, shape, page.counts)
  )
  return TaxonomyBlockEnvelope.model_validate(
    {
      **header,
      **counts,
      "elements": elements,
      "structures": structures,
      "associations": associations,
      "rules": rules,
    }
  )


__all__ = [
  "COUNTS",
  "PAGE_MAX",
  "SECTIONS",
  "Page",
  "Shape",
  "build",
  "page_of",
  "summarize",
]
