"""Handlers for ``taxonomy_type='custom_ontology'`` — tenant free-form ontology.

The CoA handler without accounting discipline: no EFS classification and no
instant-period forcing. Structural rules are enforced by the shared
create-envelope validator.
"""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.orm import Session

from robosystems.models.api.taxonomy_block import (
  CreateTaxonomyBlockRequest,
  DeleteTaxonomyBlockRequest,
  TaxonomyBlockEnvelope,
  UpdateTaxonomyBlockRequest,
)
from robosystems.models.extensions import (
  Association,
  Element,
  Structure,
  Taxonomy,
)
from robosystems.operations.taxonomy_block._helpers import (
  qname_for,
  structure_from_request,
)
from robosystems.operations.taxonomy_block.auto_rules import (
  emit_auto_rules,
  refresh_auto_rules,
)
from robosystems.operations.taxonomy_block.cascade import (
  cascade_delete_taxonomy,
  preflight_delete,
)
from robosystems.operations.taxonomy_block.coa_mappings import is_chart_mapping
from robosystems.operations.taxonomy_block.envelope import Page, Shape, build
from robosystems.operations.taxonomy_block.rule_persistence import (
  persist_tenant_rules,
)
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

CUSTOM_ONTOLOGY_BLOCK_TYPE = "custom_ontology"
DISPLAY_NAME = "Custom Ontology"
DISPLAY_PLURAL = "Custom Ontologies"
CATEGORY = "Custom"


def create(
  session: Session,
  payload: CreateTaxonomyBlockRequest,
  created_by: str,
) -> str:
  """Create a custom_ontology taxonomy + its elements/structures/associations.

  Returns the new taxonomy_id. ``parent_ref`` resolves against
  envelope-local qnames only (no library fallback).
  """
  if payload.taxonomy_type != CUSTOM_ONTOLOGY_BLOCK_TYPE:
    raise ValueError(
      f"custom_ontology handler received payload with taxonomy_type="
      f"{payload.taxonomy_type!r}"
    )

  issues = validate_create_envelope(payload, session)
  if issues:
    raise TaxonomyBlockValidationError(issues)

  taxonomy = Taxonomy(
    name=payload.name,
    description=payload.description,
    taxonomy_type=CUSTOM_ONTOLOGY_BLOCK_TYPE,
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

  for req in payload.elements:
    qname = req.qname or qname_for(payload.standard, "custom", req.code, req.name)
    element = Element(
      code=req.code,
      name=req.name,
      description=req.description,
      qname=qname,
      balance_type=req.balance_type,
      period_type=req.period_type,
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

  session.flush()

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
    is_chart_mapping(taxonomy, req.block_type)
    structure = structure_from_request(
      req, taxonomy_id=taxonomy.id, created_by=created_by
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

  return taxonomy.id


def _element_factory(req, taxonomy: Taxonomy, updated_by: str) -> tuple[Element, str]:
  qname = req.qname or qname_for(taxonomy.standard, "custom", req.code, req.name)
  element = Element(
    code=req.code,
    name=req.name,
    description=req.description,
    qname=qname,
    balance_type=req.balance_type,
    period_type=req.period_type,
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
  if taxonomy is None or taxonomy.taxonomy_type != CUSTOM_ONTOLOGY_BLOCK_TYPE:
    raise ValueError(
      f"taxonomy {payload.taxonomy_id!r} is not a custom_ontology taxonomy."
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
  apply_elements_to_update(session, taxonomy, payload, updated_by)
  new_elements = apply_elements_to_add(
    session, taxonomy, payload, updated_by, element_factory=_element_factory
  )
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
  if taxonomy is None or taxonomy.taxonomy_type != CUSTOM_ONTOLOGY_BLOCK_TYPE:
    raise ValueError(
      f"taxonomy {payload.taxonomy_id!r} is not a custom_ontology taxonomy."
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


ENVELOPE_SHAPE = Shape(
  block_type=CUSTOM_ONTOLOGY_BLOCK_TYPE,
  display_name=DISPLAY_NAME,
  category=CATEGORY,
  traits=False,
  origin="tenant",
)


def build_envelope(
  session: Session, taxonomy_id: str, page: Page | None = None
) -> TaxonomyBlockEnvelope | None:
  """The block's envelope: whole, or the ``page`` asked for."""
  return build(session, taxonomy_id, ENVELOPE_SHAPE, page)
