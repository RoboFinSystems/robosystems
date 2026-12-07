"""Shared apply-delta helpers for the update-taxonomy-block handlers.

Type-specific behavior (element construction, library parent lookup) is
passed in as callbacks.
"""

from __future__ import annotations

from collections.abc import Callable

from sqlalchemy import ColumnElement, delete, or_, select, update
from sqlalchemy.orm import Session

from robosystems.models.api.taxonomy_block import UpdateTaxonomyBlockRequest
from robosystems.models.extensions import (
  Association,
  AssociationClassification,
  Element,
  ElementLabel,
  ElementReference,
  ElementTrait,
  FactSet,
  Rule,
  Structure,
  Taxonomy,
  VerificationResult,
)
from robosystems.models.extensions.roboledger.fact import Fact
from robosystems.operations.roboledger.commands.taxonomies import (
  assert_mapping_leaf,
)
from robosystems.operations.roboledger.reports.calc_dag import EXTENDS_NETWORK_KEY
from robosystems.operations.taxonomy_block._helpers import (
  structure_from_request,
  structure_metadata,
)
from robosystems.operations.taxonomy_block.coa_mappings import (
  BOOK_FRAMEWORK,
  COA_MAPPING_BLOCK_TYPE,
  MAPPING_TAXONOMY_TYPE,
  create_mapping_structure,
  in_block,
  is_chart_mapping,
  prune_empty_mapping_taxonomies,
)
from robosystems.operations.taxonomy_block.immutability import (
  assert_history_undisturbed,
)
from robosystems.operations.taxonomy_block.rule_persistence import (
  persist_tenant_rules,
)


def apply_top_level_fields(
  taxonomy: Taxonomy,
  payload: UpdateTaxonomyBlockRequest,
) -> None:
  """Mutate the taxonomy row's simple fields in place."""
  if payload.name is not None:
    taxonomy.name = payload.name
  if payload.description is not None:
    taxonomy.description = payload.description
  if payload.version is not None:
    taxonomy.version = payload.version


def apply_elements_to_add(
  session: Session,
  taxonomy: Taxonomy,
  payload: UpdateTaxonomyBlockRequest,
  updated_by: str,
  *,
  element_factory: Callable[..., tuple[Element, str]],
  library_parent_lookup: Callable[[set[str]], dict[str, str]] | None = None,
) -> dict[str, Element]:
  """Insert new elements built by the handler-supplied factory.

  ``library_parent_lookup`` resolves ``parent_ref``s not found locally
  (qname→id); when None, an unresolved parent_ref raises ValueError.
  """
  if not payload.elements_to_add:
    return {}

  existing_elements_by_qname: dict[str, Element] = {
    str(e.qname): e
    for e in session.execute(select(Element).where(Element.taxonomy_id == taxonomy.id))
    .scalars()
    .all()
    if e.qname
  }

  new_elements_by_qname: dict[str, Element] = {}
  parent_refs_for_resolution: dict[str, str | None] = {}

  for req in payload.elements_to_add:
    element, qname = element_factory(req, taxonomy, updated_by)
    session.add(element)
    new_elements_by_qname[qname] = element
    parent_refs_for_resolution[qname] = req.parent_ref

  session.flush()

  library_qname_to_id: dict[str, str] = {}
  if library_parent_lookup is not None:
    needed_library_qnames = {
      ref
      for ref in parent_refs_for_resolution.values()
      if ref
      and ref not in new_elements_by_qname
      and ref not in existing_elements_by_qname
    }
    if needed_library_qnames:
      library_qname_to_id = library_parent_lookup(needed_library_qnames)

  for qname, parent_ref in parent_refs_for_resolution.items():
    if not parent_ref:
      continue
    local = new_elements_by_qname.get(parent_ref) or existing_elements_by_qname.get(
      parent_ref
    )
    if local is not None:
      new_elements_by_qname[qname].parent_id = local.id
      continue
    library_id = library_qname_to_id.get(parent_ref)
    if library_id is None:
      raise ValueError(
        f"element {qname!r} parent_ref {parent_ref!r} did not resolve in "
        f"the taxonomy or parent library."
      )
    new_elements_by_qname[qname].parent_id = library_id

  return new_elements_by_qname


def apply_structures_to_add(
  session: Session,
  taxonomy: Taxonomy,
  payload: UpdateTaxonomyBlockRequest,
  updated_by: str,
) -> dict[str, Structure]:
  """Insert new structures; return name→Structure lookup of just the new ones."""
  new_structures_by_name: dict[str, Structure] = {}
  for req in payload.structures_to_add:
    if is_chart_mapping(taxonomy, req.block_type):
      metadata = structure_metadata(req)
      structure = create_mapping_structure(
        session,
        chart_id=str(taxonomy.id),
        framework=req.target_framework or BOOK_FRAMEWORK,
        name=req.name,
        description=req.description,
        concept_arrangement=req.concept_arrangement,
        metadata=metadata,
        created_by=updated_by,
      )
    else:
      structure = structure_from_request(
        req, taxonomy_id=taxonomy.id, created_by=updated_by
      )
      session.add(structure)
    new_structures_by_name[req.name] = structure
  if new_structures_by_name:
    session.flush()
  return new_structures_by_name


def apply_associations_to_add(
  session: Session,
  taxonomy: Taxonomy,
  new_elements_by_qname: dict[str, Element],
  new_structures_by_name: dict[str, Structure],
  payload: UpdateTaxonomyBlockRequest,
  updated_by: str,
  *,
  library_ref_lookup: Callable[[set[str]], dict[str, str]] | None = None,
) -> None:
  """Insert new associations, resolving refs via current-state symbol tables."""
  if not payload.associations_to_add:
    return

  existing_elements_by_qname: dict[str, str] = {
    str(e.qname): str(e.id)
    for e in session.execute(select(Element).where(Element.taxonomy_id == taxonomy.id))
    .scalars()
    .all()
    if e.qname
  }
  existing_structures_by_name: dict[str, str] = {
    str(s.name): str(s.id)
    for s in session.execute(select(Structure).where(in_block(str(taxonomy.id))))
    .scalars()
    .all()
  }

  library_refs: set[str] = set()
  if library_ref_lookup is not None:
    for req in payload.associations_to_add:
      if (
        req.from_ref not in new_elements_by_qname
        and req.from_ref not in existing_elements_by_qname
      ):
        library_refs.add(req.from_ref)
      if (
        req.to_ref not in new_elements_by_qname
        and req.to_ref not in existing_elements_by_qname
      ):
        library_refs.add(req.to_ref)
  library_ref_to_id: dict[str, str] = (
    library_ref_lookup(library_refs)
    if library_refs and library_ref_lookup is not None
    else {}
  )

  def _resolve_element(ref: str) -> str | None:
    local_new = new_elements_by_qname.get(ref)
    if local_new is not None:
      return local_new.id
    return existing_elements_by_qname.get(ref) or library_ref_to_id.get(ref)

  def _resolve_structure(name: str) -> str | None:
    new = new_structures_by_name.get(name)
    if new is not None:
      return new.id
    return existing_structures_by_name.get(name)

  for req in payload.associations_to_add:
    structure_id = _resolve_structure(req.structure_ref)
    if structure_id is None:
      raise ValueError(
        f"association structure_ref {req.structure_ref!r} did not resolve."
      )
    from_id = _resolve_element(req.from_ref)
    to_id = _resolve_element(req.to_ref)
    if from_id is None:
      raise ValueError(f"association from_ref {req.from_ref!r} did not resolve.")
    if to_id is None:
      raise ValueError(f"association to_ref {req.to_ref!r} did not resolve.")
    if req.association_type == "mapping":
      assert_mapping_leaf(session, to_id, structure_id)
    assoc = Association(
      structure_id=structure_id,
      from_element_id=from_id,
      to_element_id=to_id,
      association_type=req.association_type,
      order_value=req.order_value,
      arcrole=req.arcrole,
      weight=req.weight,
      metadata_=dict(req.metadata),
      created_by=updated_by,
    )
    session.add(assoc)


def apply_elements_to_update(
  session: Session,
  taxonomy: Taxonomy,
  payload: UpdateTaxonomyBlockRequest,
  updated_by: str,
  *,
  update_classification: Callable[[Session, str, str], None] | None = None,
  library_parent_lookup: Callable[[set[str]], dict[str, str]] | None = None,
) -> None:
  """Mutate existing elements in place per each ``ElementUpdatePatch``.

  Non-None fields overwrite (``metadata`` replaces wholesale); an empty
  ``parent_ref`` clears the parent. ``update_classification`` runs when
  ``trait`` is set.
  """
  if not payload.elements_to_update:
    return

  qnames = [p.qname for p in payload.elements_to_update]
  existing_rows = (
    session.execute(
      select(Element).where(
        Element.taxonomy_id == taxonomy.id, Element.qname.in_(qnames)
      )
    )
    .scalars()
    .all()
  )
  element_by_qname = {str(e.qname): e for e in existing_rows if e.qname}

  all_elements_by_qname = {
    str(e.qname): e
    for e in session.execute(select(Element).where(Element.taxonomy_id == taxonomy.id))
    .scalars()
    .all()
    if e.qname
  }

  library_qnames_needed: set[str] = set()
  if library_parent_lookup is not None:
    for patch in payload.elements_to_update:
      if (
        patch.parent_ref is not None
        and patch.parent_ref
        and patch.parent_ref not in all_elements_by_qname
      ):
        library_qnames_needed.add(patch.parent_ref)
  library_qname_to_id = (
    library_parent_lookup(library_qnames_needed)
    if library_qnames_needed and library_parent_lookup is not None
    else {}
  )

  for patch in payload.elements_to_update:
    element = element_by_qname.get(patch.qname)
    if element is None:
      continue
    if patch.name is not None:
      element.name = patch.name
    if patch.description is not None:
      element.description = patch.description
    if patch.balance_type is not None:
      element.balance_type = patch.balance_type
    if patch.period_type is not None:
      element.period_type = patch.period_type
    if patch.is_monetary is not None:
      element.is_monetary = patch.is_monetary
    if patch.code is not None:
      element.code = patch.code
    if patch.metadata is not None:
      element.metadata_ = dict(patch.metadata)
    if patch.is_active is not None:
      element.is_active = patch.is_active
    if patch.parent_ref is not None:
      if patch.parent_ref == "":
        element.parent_id = None
      else:
        local = all_elements_by_qname.get(patch.parent_ref)
        if local is not None:
          element.parent_id = local.id
        else:
          library_id = library_qname_to_id.get(patch.parent_ref)
          if library_id is None:
            raise ValueError(
              f"element {patch.qname!r} parent_ref {patch.parent_ref!r} did "
              f"not resolve in this taxonomy or the parent library."
            )
          element.parent_id = library_id
    if patch.trait is not None and update_classification is not None:
      update_classification(session, str(element.id), patch.trait)

  session.flush()


def apply_elements_to_remove(
  session: Session,
  taxonomy: Taxonomy,
  payload: UpdateTaxonomyBlockRequest,
  element_id_by_qname: dict[str, str],
) -> None:
  """Delete elements + their side-tables + any in-taxonomy associations.

  The self-referential ``parent_id`` FK has no ON DELETE (NO ACTION);
  parent links inside the removal set are NULL-cleared before the batch
  DELETE. The validator already rejected removals that would orphan a
  remaining child.
  """
  if not payload.elements_to_remove:
    return

  element_ids = [
    element_id_by_qname[q]
    for q in payload.elements_to_remove
    if q in element_id_by_qname
  ]
  if not element_ids:
    return

  session.execute(
    update(Element)
    .where(Element.id.in_(element_ids), Element.parent_id.in_(element_ids))
    .values(parent_id=None)
    .execution_options(synchronize_session=False)
  )

  # Rules and association classifications FK these rows with no ON DELETE.
  association_ids = (
    session.execute(
      select(Association.id).where(
        or_(
          Association.from_element_id.in_(element_ids),
          Association.to_element_id.in_(element_ids),
        )
      )
    )
    .scalars()
    .all()
  )
  rule_filters = [Rule.target_element_id.in_(element_ids)]
  if association_ids:
    rule_filters.append(Rule.target_association_id.in_(association_ids))
  rule_ids = session.execute(select(Rule.id).where(or_(*rule_filters))).scalars().all()
  if rule_ids:
    session.execute(
      delete(VerificationResult).where(VerificationResult.rule_id.in_(rule_ids))
    )
    session.execute(delete(Rule).where(Rule.id.in_(rule_ids)))
  if association_ids:
    session.execute(
      delete(AssociationClassification).where(
        AssociationClassification.association_id.in_(association_ids)
      )
    )
    session.execute(delete(Association).where(Association.id.in_(association_ids)))

  session.execute(delete(ElementTrait).where(ElementTrait.element_id.in_(element_ids)))
  session.execute(delete(ElementLabel).where(ElementLabel.element_id.in_(element_ids)))
  session.execute(
    delete(ElementReference).where(ElementReference.element_id.in_(element_ids))
  )

  session.execute(delete(Element).where(Element.id.in_(element_ids)))
  session.flush()


def apply_structures_to_update(
  session: Session,
  taxonomy: Taxonomy,
  payload: UpdateTaxonomyBlockRequest,
  updated_by: str,
) -> None:
  """Mutate existing structures — name / description / role_uri /
  concept_arrangement / metadata."""
  if not payload.structures_to_update:
    return

  ids = [p.structure_id for p in payload.structures_to_update]
  rows = session.execute(select(Structure).where(Structure.id.in_(ids))).scalars().all()
  by_id = {str(s.id): s for s in rows}

  for patch in payload.structures_to_update:
    structure = by_id.get(patch.structure_id)
    if structure is None:
      continue
    if patch.name is not None:
      structure.name = patch.name
      if structure.block_type == COA_MAPPING_BLOCK_TYPE:
        mapping_taxonomy = session.get(Taxonomy, structure.taxonomy_id)
        if (
          mapping_taxonomy is not None
          and mapping_taxonomy.taxonomy_type == MAPPING_TAXONOMY_TYPE
        ):
          mapping_taxonomy.name = patch.name
    if patch.description is not None:
      structure.description = patch.description
    if patch.concept_arrangement is not None:
      structure.concept_arrangement = patch.concept_arrangement
    if patch.metadata is not None:
      extends = (structure.metadata_ or {}).get(EXTENDS_NETWORK_KEY)
      metadata = {k: v for k, v in patch.metadata.items() if k != EXTENDS_NETWORK_KEY}
      if extends is not None:
        metadata[EXTENDS_NETWORK_KEY] = extends
      structure.metadata_ = metadata
    if patch.role_uri is not None:
      metadata = dict(structure.metadata_ or {})
      metadata["role_uri"] = patch.role_uri
      structure.metadata_ = metadata

  session.flush()


def apply_structures_to_remove(
  session: Session,
  taxonomy: Taxonomy,
  payload: UpdateTaxonomyBlockRequest,
) -> None:
  """Delete structures + their derived rows, in FK-dependency order.

  The dependents FK their referents with no ON DELETE, so each goes first.
  Facts stamped to the structures or inside their fact sets go with them.
  """
  if not payload.structures_to_remove:
    return

  ids = list(payload.structures_to_remove)
  # Filed snapshots and closed-month canonical sets are immutable against
  # curation; the validator reports the same condition, this is the backstop.
  assert_history_undisturbed(session, structure_ids=ids)
  association_ids = (
    session.execute(select(Association.id).where(Association.structure_id.in_(ids)))
    .scalars()
    .all()
  )
  rule_filters: list[ColumnElement[bool]] = [
    (Rule.target_kind == "structure") & Rule.target_structure_id.in_(ids)
  ]
  if association_ids:
    rule_filters.append(Rule.target_association_id.in_(association_ids))
  rule_ids = session.execute(select(Rule.id).where(or_(*rule_filters))).scalars().all()

  vr_filters = [VerificationResult.structure_id.in_(ids)]
  if rule_ids:
    vr_filters.append(VerificationResult.rule_id.in_(rule_ids))
  session.execute(delete(VerificationResult).where(or_(*vr_filters)))

  session.execute(delete(Fact).where(Fact.structure_id.in_(ids)))
  # Facts still inside these sets cascade at the DB level
  # (facts.fact_set_id is ON DELETE CASCADE).
  session.execute(delete(FactSet).where(FactSet.structure_id.in_(ids)))

  if rule_ids:
    session.execute(delete(Rule).where(Rule.id.in_(rule_ids)))
  if association_ids:
    session.execute(
      delete(AssociationClassification).where(
        AssociationClassification.association_id.in_(association_ids)
      )
    )
  session.execute(delete(Association).where(Association.structure_id.in_(ids)))
  session.execute(delete(Structure).where(Structure.id.in_(ids)))
  if str(taxonomy.taxonomy_type) == "chart_of_accounts":
    prune_empty_mapping_taxonomies(session, str(taxonomy.id))
  session.flush()


def apply_associations_to_remove(
  session: Session,
  taxonomy: Taxonomy,
  payload: UpdateTaxonomyBlockRequest,
) -> None:
  """Delete individual associations by id — validator scope-checked already."""
  if not payload.associations_to_remove:
    return
  session.execute(
    delete(Association).where(Association.id.in_(payload.associations_to_remove))
  )
  session.flush()


def apply_rules_to_remove(
  session: Session,
  taxonomy: Taxonomy,
  payload: UpdateTaxonomyBlockRequest,
) -> None:
  """Delete rules by id — validator already rejected auto-origin."""
  if not payload.rules_to_remove:
    return
  session.execute(
    delete(Rule)
    .where(Rule.id.in_(payload.rules_to_remove))
    .execution_options(synchronize_session=False)
  )


def apply_rules_to_add(
  session: Session,
  taxonomy: Taxonomy,
  payload: UpdateTaxonomyBlockRequest,
  new_elements_by_qname: dict[str, Element],
  new_structures_by_name: dict[str, Structure],
  updated_by: str,
) -> None:
  """Persist new tenant rules. Resolves refs against current + new state."""
  if not payload.rules_to_add:
    return

  elements_by_qname: dict[str, Element] = dict(new_elements_by_qname)
  for e in (
    session.execute(select(Element).where(Element.taxonomy_id == taxonomy.id))
    .scalars()
    .all()
  ):
    if e.qname and e.qname not in elements_by_qname:
      elements_by_qname[e.qname] = e

  structures_by_name: dict[str, Structure] = dict(new_structures_by_name)
  for s in (
    session.execute(select(Structure).where(in_block(str(taxonomy.id)))).scalars().all()
  ):
    if s.name not in structures_by_name:
      structures_by_name[s.name] = s

  persist_tenant_rules(
    session,
    taxonomy,
    payload.rules_to_add,
    elements_by_qname,
    structures_by_name,
    updated_by,
  )


__all__ = [
  "apply_associations_to_add",
  "apply_associations_to_remove",
  "apply_elements_to_add",
  "apply_elements_to_remove",
  "apply_elements_to_update",
  "apply_rules_to_add",
  "apply_rules_to_remove",
  "apply_structures_to_add",
  "apply_structures_to_remove",
  "apply_structures_to_update",
  "apply_top_level_fields",
]
