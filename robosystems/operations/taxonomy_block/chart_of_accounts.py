"""Handlers for ``taxonomy_type='chart_of_accounts'``: the tenant declares the
full envelope and every atom is written in one transaction."""

from __future__ import annotations

import re

from sqlalchemy import delete as sql_delete
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from robosystems.db.integrity import violates
from robosystems.models.api.taxonomy_block import (
  CreateTaxonomyBlockRequest,
  DeleteTaxonomyBlockRequest,
  TaxonomyBlockAssociation,
  TaxonomyBlockElement,
  TaxonomyBlockEnvelope,
  TaxonomyBlockStructure,
  UpdateTaxonomyBlockRequest,
)
from robosystems.models.extensions import (
  Association,
  Element,
  ElementTrait,
  Entity,
  EntityTaxonomy,
  Structure,
  Taxonomy,
  Trait,
)
from robosystems.operations.roboledger.entity_scope import (
  find_entity_id,
  is_group_parent,
)
from robosystems.operations.taxonomy_block._helpers import qname_for
from robosystems.operations.taxonomy_block.auto_rules import (
  emit_auto_rules,
  refresh_auto_rules,
)
from robosystems.operations.taxonomy_block.cascade import (
  cascade_delete_taxonomy,
  preflight_delete,
)
from robosystems.operations.taxonomy_block.coa_mappings import (
  BOOK_FRAMEWORK,
  COA_MAPPING_BLOCK_TYPE,
  create_mapping_structure,
  in_block,
  mapping_frameworks,
)
from robosystems.operations.taxonomy_block.rule_persistence import (
  persist_tenant_rules,
)
from robosystems.operations.taxonomy_block.rule_reads import project_rules
from robosystems.operations.taxonomy_block.update_apply import (
  apply_associations_to_add,
  apply_associations_to_remove,
  apply_elements_to_add,
  apply_elements_to_remove,
  apply_elements_to_update,
  apply_rules_to_add,
  apply_rules_to_remove,
  apply_structures_to_add,
  apply_structures_to_remove,
  apply_structures_to_update,
  apply_top_level_fields,
)
from robosystems.operations.taxonomy_block.update_validator import (
  validate_update_envelope,
)
from robosystems.operations.taxonomy_block.validators import (
  TaxonomyBlockValidationError,
  validate_create_envelope,
)

COA_BLOCK_TYPE = "chart_of_accounts"
COA_DISPLAY_NAME = "Chart of Accounts"
COA_DISPLAY_PLURAL = "Charts of Accounts"
COA_CATEGORY = "Chart"

# Stock concepts (balance-sheet) — always point-in-time.
_INSTANT_CLASSIFICATIONS = frozenset(
  {
    "asset",
    "contraAsset",
    "liability",
    "contraLiability",
    "equity",
    "contraEquity",
    "temporaryEquity",
  }
)


def _derive_period_type(trait: str | None, explicit: str | None) -> str:
  """Force ``'instant'`` for stock concepts; pass ``explicit`` through otherwise."""
  if trait in _INSTANT_CLASSIFICATIONS:
    return "instant"
  return explicit or "duration"


def _assign_efs_classification(
  session: Session, element_id: str, identifier: str
) -> None:
  """Link an element to the matching FASB ``elementsOfFinancialStatements`` trait.

  No-op when the Trait row is missing (library not seeded)."""
  row = session.execute(
    select(Trait).where(
      Trait.category == "elementsOfFinancialStatements",
      Trait.identifier == identifier,
    )
  ).scalar_one_or_none()
  if row is None:
    return
  session.add(
    ElementTrait(
      element_id=element_id,
      trait_id=row.id,
      is_primary=True,
    )
  )


def _update_efs_classification(
  session: Session, element_id: str, identifier: str
) -> None:
  """Re-assign an element's EFS trait — clears existing EFS rows, then adds."""
  session.execute(
    sql_delete(ElementTrait)
    .where(
      ElementTrait.element_id == element_id,
      ElementTrait.trait_id.in_(
        select(Trait.id).where(Trait.category == "elementsOfFinancialStatements")
      ),
    )
    .execution_options(synchronize_session=False)
  )
  _assign_efs_classification(session, element_id, identifier)


_DEFAULT_NAMESPACE = "coa"


def chart_namespace(session: Session, entity_id: str | None) -> str | None:
  """The qname prefix a new chart's accounts take when its author names none.

  Account qnames are unique across the graph, so two entities starting from
  the same template cannot both mint ``coa:1000``. The group parent's chart
  keeps the plain prefix (None here, the handler's default); a sibling's gets
  one of its own, from its ticker or name.
  """
  if entity_id is None or is_group_parent(session, entity_id):
    return None
  entity = session.get(Entity, entity_id)
  label = (entity.ticker or entity.name or "") if entity is not None else ""
  slug = re.sub(r"[^a-z0-9]", "", str(label).lower())[:12] or entity_id[-6:].lower()
  base = f"{_DEFAULT_NAMESPACE}-{slug}"
  candidate, suffix = base, 1
  while _namespace_taken(session, candidate):
    suffix += 1
    candidate = f"{base}{suffix}"
  return candidate


def _namespace_taken(session: Session, namespace: str) -> bool:
  return (
    session.execute(
      select(Taxonomy.id).where(Taxonomy.standard == namespace).limit(1)
    ).first()
    is not None
    or session.execute(
      select(Element.id).where(Element.qname.like(f"{namespace}:%")).limit(1)
    ).first()
    is not None
  )


def _auto_link_entity(
  session: Session, taxonomy_id: str, entity_id: str | None
) -> None:
  """Link the chart to the entity that keeps its books in it: as its primary
  chart_of_accounts when it has none, else beside the primary, which a new
  chart never displaces (`link-entity-taxonomy` is how a primary changes).

  No-op without an entity. Promotes an existing non-primary link only when
  the entity has no primary.
  """
  if entity_id is None:
    return

  has_primary = session.execute(
    select(EntityTaxonomy.taxonomy_id).where(
      EntityTaxonomy.entity_id == entity_id,
      EntityTaxonomy.basis == "chart_of_accounts",
      EntityTaxonomy.is_primary.is_(True),
      EntityTaxonomy.taxonomy_id != taxonomy_id,
    )
  ).first()
  if has_primary is not None:
    if (
      session.execute(
        select(EntityTaxonomy.id).where(
          EntityTaxonomy.entity_id == entity_id,
          EntityTaxonomy.taxonomy_id == taxonomy_id,
          EntityTaxonomy.basis == "chart_of_accounts",
        )
      ).first()
      is None
    ):
      session.add(
        EntityTaxonomy(
          entity_id=entity_id,
          taxonomy_id=taxonomy_id,
          basis="chart_of_accounts",
          is_primary=False,
        )
      )
      session.flush()
    return

  existing = session.execute(
    select(EntityTaxonomy).where(
      EntityTaxonomy.entity_id == entity_id,
      EntityTaxonomy.taxonomy_id == taxonomy_id,
      EntityTaxonomy.basis == "chart_of_accounts",
    )
  ).scalar_one_or_none()

  if existing:
    if existing.is_primary:
      return
    existing.is_primary = True
    session.query(EntityTaxonomy).filter(
      EntityTaxonomy.entity_id == entity_id,
      EntityTaxonomy.basis == "chart_of_accounts",
      EntityTaxonomy.is_primary.is_(True),
      EntityTaxonomy.taxonomy_id != taxonomy_id,
    ).update({"is_primary": False}, synchronize_session=False)
    session.flush()
    return

  session.query(EntityTaxonomy).filter(
    EntityTaxonomy.entity_id == entity_id,
    EntityTaxonomy.basis == "chart_of_accounts",
    EntityTaxonomy.is_primary.is_(True),
  ).update({"is_primary": False}, synchronize_session=False)
  session.flush()

  session.add(
    EntityTaxonomy(
      entity_id=entity_id,
      taxonomy_id=taxonomy_id,
      basis="chart_of_accounts",
      is_primary=True,
    )
  )
  try:
    session.flush()
  except IntegrityError as exc:
    # A concurrent CoA create linked the entity between the clear above and
    # this insert (`idx_entity_taxonomies_primary`). Two CoA creates racing
    # is a caller conflict, not a fault: say so.
    if not violates(exc, "idx_entity_taxonomies_primary", "uq_entity_taxonomy_combo"):
      raise
    raise ValueError(
      "Another chart of accounts was linked to the entity concurrently; "
      "retry after it completes."
    ) from exc


def create(
  session: Session,
  payload: CreateTaxonomyBlockRequest,
  created_by: str,
  *,
  entity_id: str | None = None,
) -> str:
  """Create an entity's CoA taxonomy + its elements, structures, and
  associations. ``entity_id`` defaults to the group parent.

  Returns the new taxonomy_id. Parents are filled in a second pass, so
  element order in the envelope doesn't matter.
  """
  if payload.taxonomy_type != COA_BLOCK_TYPE:
    raise ValueError(
      f"chart_of_accounts handler received payload with taxonomy_type="
      f"{payload.taxonomy_type!r}"
    )

  owner_id = find_entity_id(session, entity_id or payload.entity_id)
  if payload.standard is None:
    namespace = chart_namespace(session, owner_id)
    if namespace is not None:
      payload = payload.model_copy(update={"standard": namespace})

  issues = validate_create_envelope(payload, session)
  if issues:
    raise TaxonomyBlockValidationError(issues)

  taxonomy = Taxonomy(
    name=payload.name,
    description=payload.description,
    taxonomy_type=COA_BLOCK_TYPE,
    version=payload.version,
    standard=payload.standard,
    namespace_uri=payload.namespace_uri,
    is_shared=False,
    is_active=True,
    is_locked=False,
    metadata_=dict(payload.metadata),
    created_by=created_by,
  )
  session.add(taxonomy)
  session.flush()

  elements_by_qname: dict[str, Element] = {}
  parent_refs: dict[str, str | None] = {}

  classifications_to_assign: list[tuple[str, str]] = []
  for req in payload.elements:
    qname = req.qname or qname_for(payload.standard, "coa", req.code, req.name)
    element = Element(
      code=req.code,
      name=req.name,
      description=req.description,
      qname=qname,
      balance_type=req.balance_type or "debit",
      period_type=_derive_period_type(req.trait, req.period_type),
      element_type=req.element_type,
      is_abstract=req.element_type == "abstract",
      is_monetary=req.is_monetary,
      item_type=req.item_type,
      taxonomy_id=taxonomy.id,
      source="native",
      is_active=True,
      metadata_=dict(req.metadata),
      created_by=created_by,
    )
    session.add(element)
    elements_by_qname[qname] = element
    parent_refs[qname] = req.parent_ref
    if req.trait:
      classifications_to_assign.append((qname, req.trait))

  session.flush()

  for qname, identifier in classifications_to_assign:
    _assign_efs_classification(session, elements_by_qname[qname].id, identifier)

  for qname, parent_ref in parent_refs.items():
    if not parent_ref:
      continue
    parent = elements_by_qname.get(parent_ref)
    if parent is None:
      raise ValueError(
        f"element {qname!r} references parent_ref {parent_ref!r} but no "
        f"such element was declared in this envelope."
      )
    elements_by_qname[qname].parent_id = parent.id

  structures_by_name: dict[str, Structure] = {}
  for req in payload.structures:
    if req.block_type == COA_MAPPING_BLOCK_TYPE:
      structure = create_mapping_structure(
        session,
        chart_id=str(taxonomy.id),
        framework=req.target_framework or BOOK_FRAMEWORK,
        name=req.name,
        description=req.description,
        concept_arrangement=req.concept_arrangement,
        metadata=req.metadata,
        created_by=created_by,
      )
    else:
      structure = Structure(
        name=req.name,
        description=req.description,
        block_type=req.block_type,
        taxonomy_id=taxonomy.id,
        is_active=True,
        metadata_=dict(req.metadata),
        created_by=created_by,
      )
      session.add(structure)
    structures_by_name[req.name] = structure

  session.flush()

  for req in payload.associations:
    structure = structures_by_name.get(req.structure_ref)
    if structure is None:
      raise ValueError(
        f"association references structure {req.structure_ref!r} which "
        f"was not declared in this envelope."
      )
    from_element = elements_by_qname.get(req.from_ref)
    to_element = elements_by_qname.get(req.to_ref)
    if from_element is None:
      raise ValueError(
        f"association from_ref {req.from_ref!r} is not an envelope-local element qname."
      )
    if to_element is None:
      raise ValueError(
        f"association to_ref {req.to_ref!r} is not an envelope-local element qname."
      )
    association = Association(
      structure_id=structure.id,
      from_element_id=from_element.id,
      to_element_id=to_element.id,
      association_type=req.association_type,
      order_value=req.order_value,
      arcrole=req.arcrole,
      weight=req.weight,
      metadata_=dict(req.metadata),
      created_by=created_by,
    )
    session.add(association)

  session.flush()

  emit_auto_rules(
    session,
    taxonomy,
    list(structures_by_name.values()),
    created_by=created_by,
  )

  if payload.rules:
    persist_tenant_rules(
      session,
      taxonomy,
      payload.rules,
      elements_by_qname,
      structures_by_name,
      created_by,
    )
    session.flush()

  _auto_link_entity(session, taxonomy.id, owner_id)

  return taxonomy.id


def _element_factory(req, taxonomy: Taxonomy, updated_by: str) -> tuple[Element, str]:
  qname = req.qname or qname_for(taxonomy.standard, "coa", req.code, req.name)
  element = Element(
    code=req.code,
    name=req.name,
    description=req.description,
    qname=qname,
    balance_type=req.balance_type or "debit",
    period_type=_derive_period_type(req.trait, req.period_type),
    element_type=req.element_type,
    is_abstract=req.element_type == "abstract",
    is_monetary=req.is_monetary,
    item_type=req.item_type,
    taxonomy_id=taxonomy.id,
    source="native",
    is_active=True,
    metadata_=dict(req.metadata),
    created_by=updated_by,
  )
  return element, qname


def update(
  session: Session,
  payload: UpdateTaxonomyBlockRequest,
  updated_by: str,
) -> str:
  taxonomy = session.get(Taxonomy, payload.taxonomy_id)
  if taxonomy is None or taxonomy.taxonomy_type != COA_BLOCK_TYPE:
    raise ValueError(
      f"taxonomy {payload.taxonomy_id!r} is not a chart_of_accounts taxonomy."
    )

  issues = validate_update_envelope(session, taxonomy, payload)
  if issues:
    raise TaxonomyBlockValidationError(issues)

  element_id_by_qname: dict[str, str] = {
    str(qname): str(eid)
    for eid, qname in session.execute(
      select(Element.id, Element.qname).where(Element.taxonomy_id == taxonomy.id)
    ).all()
    if qname
  }

  apply_top_level_fields(taxonomy, payload)
  apply_elements_to_update(
    session,
    taxonomy,
    payload,
    updated_by,
    update_classification=_update_efs_classification,
  )
  new_elements = apply_elements_to_add(
    session, taxonomy, payload, updated_by, element_factory=_element_factory
  )
  for req in payload.elements_to_add:
    if req.trait:
      qname = req.qname or qname_for(taxonomy.standard, "coa", req.code, req.name)
      element = new_elements.get(qname)
      if element is not None:
        _assign_efs_classification(session, str(element.id), req.trait)

  apply_structures_to_update(session, taxonomy, payload, updated_by)
  new_structures = apply_structures_to_add(session, taxonomy, payload, updated_by)
  session.flush()
  apply_associations_to_add(
    session, taxonomy, new_elements, new_structures, payload, updated_by
  )
  apply_associations_to_remove(session, taxonomy, payload)
  apply_structures_to_remove(session, taxonomy, payload)
  apply_elements_to_remove(session, taxonomy, payload, element_id_by_qname)
  apply_rules_to_remove(session, taxonomy, payload)
  apply_rules_to_add(
    session, taxonomy, payload, new_elements, new_structures, updated_by
  )
  refresh_auto_rules(session, taxonomy, payload, updated_by=updated_by)
  session.flush()
  return taxonomy.id


def delete(
  session: Session,
  payload: DeleteTaxonomyBlockRequest,
  deleted_by: str,
) -> int:
  taxonomy = session.get(Taxonomy, payload.taxonomy_id)
  if taxonomy is None or taxonomy.taxonomy_type != COA_BLOCK_TYPE:
    raise ValueError(
      f"taxonomy {payload.taxonomy_id!r} is not a chart_of_accounts taxonomy."
    )
  if taxonomy.is_locked:
    raise ValueError("library taxonomies cannot be deleted via the envelope.")

  preflight = preflight_delete(session, str(taxonomy.id))
  if preflight.fact_count > 0 and not payload.cascade_facts:
    raise ValueError(
      f"taxonomy {taxonomy.id!r} has {preflight.fact_count} live facts; "
      f"pass cascade_facts=true to delete them, or clear them first."
    )
  if preflight.line_item_count > 0:
    raise ValueError(
      f"taxonomy {taxonomy.id!r} has {preflight.line_item_count} journal "
      f"line items referencing its elements; clear them before deleting."
    )
  if preflight.cross_taxonomy_mapping_count > 0:
    raise ValueError(
      f"taxonomy {taxonomy.id!r} is referenced by "
      f"{preflight.cross_taxonomy_mapping_count} mapping associations "
      f"from other taxonomies; clear those before deleting."
    )

  return cascade_delete_taxonomy(
    session, str(taxonomy.id), cascade_facts=payload.cascade_facts
  )


def build_envelope(session: Session, taxonomy_id: str) -> TaxonomyBlockEnvelope | None:
  """Read a CoA taxonomy and pack the envelope.

  Returns None when the taxonomy row doesn't exist or isn't of type
  ``chart_of_accounts`` (the dispatcher treats both the same way)."""
  taxonomy = session.get(Taxonomy, taxonomy_id)
  if taxonomy is None or taxonomy.taxonomy_type != COA_BLOCK_TYPE:
    return None

  elements_rows = (
    session.execute(
      select(Element)
      .where(Element.taxonomy_id == taxonomy_id)
      .order_by(Element.code, Element.name)
    )
    .scalars()
    .all()
  )
  structures_rows = (
    session.execute(
      select(Structure).where(in_block(taxonomy_id)).order_by(Structure.name)
    )
    .scalars()
    .all()
  )
  framework_by_structure = mapping_frameworks(
    session,
    [str(s.id) for s in structures_rows if s.block_type == COA_MAPPING_BLOCK_TYPE],
  )

  structure_ids = [s.id for s in structures_rows]
  associations_rows: list[Association] = []
  if structure_ids:
    associations_rows = list(
      session.execute(
        select(Association)
        .where(Association.structure_id.in_(structure_ids))
        .order_by(Association.order_value)
      )
      .scalars()
      .all()
    )

  element_qname_by_id = {e.id: e.qname for e in elements_rows}
  parent_qname_by_id = {
    e.id: element_qname_by_id.get(e.parent_id) if e.parent_id else None
    for e in elements_rows
  }
  origin = "library" if taxonomy.is_locked else "tenant"

  trait_by_element: dict[str, str] = {}
  element_ids = [e.id for e in elements_rows]
  if element_ids:
    rows = session.execute(
      select(ElementTrait, Trait)
      .join(Trait, ElementTrait.trait_id == Trait.id)
      .where(
        ElementTrait.element_id.in_(element_ids),
        ElementTrait.is_primary.is_(True),
        Trait.category == "elementsOfFinancialStatements",
      )
    ).all()
    for et, t in rows:
      trait_by_element[et.element_id] = t.identifier

  elements = [
    TaxonomyBlockElement(
      id=e.id,
      qname=e.qname,
      name=e.name,
      trait=trait_by_element.get(e.id),
      balance_type=e.balance_type,
      period_type=e.period_type,
      element_type=e.element_type,
      is_monetary=e.is_monetary,
      item_type=e.item_type,
      parent_qname=parent_qname_by_id.get(e.id),
      depth=e.depth,
      origin=origin,
    )
    for e in elements_rows
  ]
  structures = [
    TaxonomyBlockStructure(
      id=s.id,
      name=s.name,
      block_type=s.block_type,
      description=s.description,
      role_uri=None,
      target_framework=framework_by_structure.get(str(s.id)),
    )
    for s in structures_rows
  ]
  associations = [
    TaxonomyBlockAssociation(
      id=a.id,
      structure_id=a.structure_id,
      from_element_qname=element_qname_by_id.get(a.from_element_id) or "",
      to_element_qname=element_qname_by_id.get(a.to_element_id) or "",
      association_type=a.association_type,
      order_value=a.order_value,
      arcrole=a.arcrole,
      weight=a.weight,
    )
    for a in associations_rows
  ]

  parent_taxonomy_name: str | None = None
  if taxonomy.parent_taxonomy_id:
    parent = session.get(Taxonomy, taxonomy.parent_taxonomy_id)
    if parent is not None:
      parent_taxonomy_name = str(parent.name)

  rules = project_rules(
    session,
    taxonomy.id,
    element_ids=[e.id for e in elements_rows],
    structure_ids=[s.id for s in structures_rows],
    qname_by_element_id=element_qname_by_id,
  )

  return TaxonomyBlockEnvelope(
    id=taxonomy.id,
    name=taxonomy.name,
    taxonomy_type=taxonomy.taxonomy_type,
    display_name=COA_DISPLAY_NAME,
    category=COA_CATEGORY,
    parent_taxonomy_id=taxonomy.parent_taxonomy_id,
    parent_taxonomy_name=parent_taxonomy_name,
    version=taxonomy.version,
    standard=taxonomy.standard,
    namespace_uri=taxonomy.namespace_uri,
    is_locked=taxonomy.is_locked,
    elements=elements,
    structures=structures,
    associations=associations,
    rules=rules,
    verification_results=[],
    element_count=len(elements),
    structure_count=len(structures),
    association_count=len(associations),
  )
