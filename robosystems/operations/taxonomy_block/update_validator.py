"""Update-path validator: projects the post-delta taxonomy as a virtual
:class:`CreateTaxonomyBlockRequest` and runs the create-time phases on it,
then the delta-specific guards (library immutability, live facts and line
items, cross-taxonomy mappings, orphaned children).
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, cast

from sqlalchemy import select
from sqlalchemy.orm import Session

from robosystems.models.api.taxonomy_block import (
  CreateTaxonomyBlockRequest,
  TaxonomyBlockAssociationRequest,
  TaxonomyBlockElementRequest,
  TaxonomyBlockStructureRequest,
  UpdateTaxonomyBlockRequest,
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
from robosystems.models.extensions.roboledger.fact import Fact
from robosystems.models.extensions.roboledger.line_item import LineItem
from robosystems.operations.taxonomy_block.coa_mappings import in_block
from robosystems.operations.taxonomy_block.immutability import (
  ProtectedFactSets,
  find_protected_fact_sets,
)
from robosystems.operations.taxonomy_block.validators import (
  ValidationIssue,
  validate_create_envelope,
)

_LIBRARY_SEEDER = "library-seeder"


def validate_update_envelope(
  session: Session,
  taxonomy: Taxonomy,
  payload: UpdateTaxonomyBlockRequest,
) -> list[ValidationIssue]:
  """Project post-update state + run create phases against it."""
  issues: list[ValidationIssue] = []

  current_elements = (
    session.execute(select(Element).where(Element.taxonomy_id == taxonomy.id))
    .scalars()
    .all()
  )
  current_structures = (
    session.execute(select(Structure).where(in_block(str(taxonomy.id)))).scalars().all()
  )
  current_structure_ids = [s.id for s in current_structures]
  taxonomy_structure_id_set = set(current_structure_ids)
  current_associations: list[Association] = []
  if current_structure_ids:
    current_associations = list(
      session.execute(
        select(Association).where(Association.structure_id.in_(current_structure_ids))
      )
      .scalars()
      .all()
    )

  structure_name_by_id = {s.id: s.name for s in current_structures}
  qname_by_element_id = {e.id: e.qname for e in current_elements}
  element_id_by_qname = {e.qname: e.id for e in current_elements if e.qname}
  trait_by_element_id = _load_efs_traits(session, current_elements)

  # Elements without a qname can't be projected; report them once and
  # exclude them and their arcs so the rest still validates. (Adapter
  # elements get their qname at connection sync, so a re-sync heals them.)
  missing_qname_element_ids = {str(e.id) for e in current_elements if not e.qname}
  if missing_qname_element_ids:
    unnamed = [e for e in current_elements if not e.qname]
    issues.append(
      ValidationIssue(
        phase="projection",
        code="element_missing_qname",
        message=(
          f"{len(unnamed)} element(s) in this taxonomy have no qname and "
          "cannot be addressed or projected for update validation. "
          "Adapter-loaded elements receive their qname during connection "
          "sync — re-run the sync to heal them, then retry this update."
        ),
        context={
          "count": len(unnamed),
          "element_ids": [str(e.id) for e in unnamed[:20]],
          "element_names": [str(e.name) for e in unnamed[:20]],
        },
      )
    )

  elsewhere = _resolve_foreign_element_qnames(
    session, qname_by_element_id, current_elements, current_associations, taxonomy
  )

  structures_to_remove = set(payload.structures_to_remove or [])
  elements_to_remove_qnames = set(payload.elements_to_remove or [])
  associations_to_remove_ids = set(payload.associations_to_remove or [])

  element_patches_by_qname = {p.qname: p for p in payload.elements_to_update}
  structure_patches_by_id = {p.structure_id: p for p in payload.structures_to_update}

  for sid, patch in structure_patches_by_id.items():
    if sid in structure_name_by_id and patch.name is not None:
      structure_name_by_id[sid] = patch.name

  virtual_elements: list[TaxonomyBlockElementRequest] = []
  for e in current_elements:
    if str(e.id) in missing_qname_element_ids:
      continue  # reported once via element_missing_qname above
    qname = str(e.qname) if e.qname else ""
    if qname in elements_to_remove_qnames:
      continue
    patch = element_patches_by_qname.get(qname)
    if patch is None:
      virtual_elements.append(
        TaxonomyBlockElementRequest(
          qname=qname,
          name=str(e.name),
          trait=trait_by_element_id.get(str(e.id)),
          balance_type=str(e.balance_type) if e.balance_type else None,
          period_type=str(e.period_type) if e.period_type else None,
          element_type=str(e.element_type) if e.element_type else "concept",
          is_monetary=bool(e.is_monetary),
          description=str(e.description) if e.description else None,
          code=str(e.code) if e.code else None,
          parent_ref=(qname_by_element_id.get(e.parent_id) if e.parent_id else None),
          metadata={},
        )
      )
      continue
    current_parent_ref = qname_by_element_id.get(e.parent_id) if e.parent_id else None
    virtual_elements.append(
      TaxonomyBlockElementRequest(
        qname=qname,
        name=patch.name if patch.name is not None else str(e.name),
        trait=(
          patch.trait if patch.trait is not None else trait_by_element_id.get(str(e.id))
        ),
        balance_type=(
          patch.balance_type
          if patch.balance_type is not None
          else (str(e.balance_type) if e.balance_type else None)
        ),
        period_type=(
          patch.period_type
          if patch.period_type is not None
          else (str(e.period_type) if e.period_type else None)
        ),
        element_type=str(e.element_type) if e.element_type else "concept",
        is_monetary=(
          patch.is_monetary if patch.is_monetary is not None else bool(e.is_monetary)
        ),
        description=(
          patch.description
          if patch.description is not None
          else (str(e.description) if e.description else None)
        ),
        code=(
          patch.code if patch.code is not None else (str(e.code) if e.code else None)
        ),
        parent_ref=(
          patch.parent_ref if patch.parent_ref is not None else current_parent_ref
        ),
        metadata={},
      )
    )
  virtual_elements.extend(payload.elements_to_add)

  virtual_structures: list[TaxonomyBlockStructureRequest] = []
  for s in current_structures:
    if s.id in structures_to_remove:
      continue
    patch = structure_patches_by_id.get(s.id)
    virtual_structures.append(
      TaxonomyBlockStructureRequest(
        name=patch.name if patch and patch.name is not None else str(s.name),
        block_type=cast("Any", str(s.block_type)),
        description=(
          patch.description
          if patch and patch.description is not None
          else (str(s.description) if s.description else None)
        ),
      )
    )
  virtual_structures.extend(payload.structures_to_add)

  # Arcs to concepts outside the taxonomy (e.g. a chart's mapping arcs) are
  # owned by the mapping commands. Without a parent taxonomy the create
  # validator can't resolve them, so they're left out of the projection.
  current_element_ids = {str(e.id) for e in current_elements}
  resolves_foreign = taxonomy.parent_taxonomy_id is not None

  virtual_associations: list[TaxonomyBlockAssociationRequest] = []
  for a in current_associations:
    if a.id in associations_to_remove_ids:
      continue
    if a.structure_id in structures_to_remove:
      continue
    if not resolves_foreign and (
      str(a.from_element_id) not in current_element_ids
      or str(a.to_element_id) not in current_element_ids
    ):
      continue
    if (
      str(a.from_element_id) in missing_qname_element_ids
      or str(a.to_element_id) in missing_qname_element_ids
    ):
      continue  # endpoint reported via element_missing_qname above
    if a.from_element_id in elsewhere or a.to_element_id in elsewhere:
      # An arc to a concept of a third taxonomy was written by the command
      # that owns it (a received report naming a concept another extension
      # holds); the create phases resolve only this taxonomy and its parent.
      continue
    from_qname = qname_by_element_id.get(a.from_element_id, "") or ""
    to_qname = qname_by_element_id.get(a.to_element_id, "") or ""
    if from_qname in elements_to_remove_qnames:
      continue
    if to_qname in elements_to_remove_qnames:
      continue
    virtual_associations.append(
      TaxonomyBlockAssociationRequest(
        structure_ref=structure_name_by_id.get(a.structure_id, ""),
        from_ref=from_qname,
        to_ref=to_qname,
        association_type=cast("Any", str(a.association_type)),
        order_value=float(a.order_value) if a.order_value is not None else None,
        arcrole=str(a.arcrole) if a.arcrole else None,
        weight=float(a.weight) if a.weight is not None else None,
      )
    )
  virtual_associations.extend(payload.associations_to_add)

  # Built without the create request's size caps: they bound what one caller
  # may send, and the stored extension grows past them one update at a time.
  projection = CreateTaxonomyBlockRequest.model_construct(
    name=str(taxonomy.name),
    taxonomy_type=str(taxonomy.taxonomy_type),
    parent_taxonomy_id=(
      str(taxonomy.parent_taxonomy_id) if taxonomy.parent_taxonomy_id else None
    ),
    version=str(taxonomy.version) if taxonomy.version else None,
    description=str(taxonomy.description) if taxonomy.description else None,
    standard=str(taxonomy.standard) if taxonomy.standard else None,
    namespace_uri=str(taxonomy.namespace_uri) if taxonomy.namespace_uri else None,
    elements=virtual_elements,
    structures=virtual_structures,
    associations=virtual_associations,
    rules=payload.rules_to_add,
    metadata={},
  )

  issues.extend(validate_create_envelope(projection, session))

  issues.extend(_validate_rules_to_remove(session, taxonomy, payload))
  issues.extend(
    _validate_elements_to_update(session, taxonomy, payload, element_id_by_qname)
  )
  issues.extend(
    _validate_elements_to_remove(session, taxonomy, payload, element_id_by_qname)
  )
  issues.extend(
    _validate_structures_to_update(
      session, taxonomy, payload, taxonomy_structure_id_set
    )
  )
  issues.extend(
    _validate_structures_to_remove(
      session, taxonomy, payload, taxonomy_structure_id_set
    )
  )
  judged, remap_issues = _judge_remaps(session, payload, element_id_by_qname)
  issues.extend(remap_issues)
  issues.extend(
    _validate_associations_to_remove(
      session, taxonomy, payload, taxonomy_structure_id_set, judged_accounts=judged
    )
  )
  issues.extend(
    _validate_associations_to_add(
      session, taxonomy, payload, element_id_by_qname, judged_accounts=judged
    )
  )

  return issues


# The CoA→target arc the statement pivot reads through
# (`reports/fact_grid._arc_type_for_taxonomy`). Adding or removing one for
# an account with landed history in a closed month restates that month at
# read time while its stamp keeps the old answer.
_MAPPING_ARC_TYPE = "mapping"


def _protected_facts_issue(
  protected: ProtectedFactSets, context: dict[str, Any], message: str | None = None
) -> ValidationIssue:
  return ValidationIssue(
    phase="delta_validation",
    code="protected_facts",
    message=message or str(protected.to_error()),
    context={
      **context,
      "filed_report_fact_set_ids": list(protected.filed_report_fact_set_ids),
      "closed_period_fact_set_ids": list(protected.closed_period_fact_set_ids),
      "disturbed_fact_set_ids": list(protected.disturbed_fact_set_ids),
      "closed_periods": list(protected.closed_period_names),
    },
  )


def _resolve_foreign_element_qnames(
  session: Session,
  qname_by_element_id: dict,
  current_elements: Sequence[Element],
  current_associations: list[Association],
  taxonomy: Taxonomy,
) -> set:
  """Fold library-element qnames into the projection's id→qname map.

  Extend-mode taxonomies arc to and parent under library concepts, which
  would otherwise project as ``""`` and fail reference resolution. Mutates
  ``qname_by_element_id`` in place, and returns the ids of the elements that
  belong to neither this taxonomy nor its parent.
  """
  foreign_ids = {
    eid
    for a in current_associations
    for eid in (a.from_element_id, a.to_element_id)
    if eid and eid not in qname_by_element_id
  } | {
    e.parent_id
    for e in current_elements
    if e.parent_id and e.parent_id not in qname_by_element_id
  }
  if not foreign_ids:
    return set()
  home = {taxonomy.id, taxonomy.parent_taxonomy_id}
  elsewhere = set()
  for eid, qname, taxonomy_id in session.execute(
    select(Element.id, Element.qname, Element.taxonomy_id).where(
      Element.id.in_(foreign_ids)
    )
  ).all():
    if qname:
      qname_by_element_id[eid] = qname
    if taxonomy.parent_taxonomy_id is not None and taxonomy_id not in home:
      elsewhere.add(eid)
  return elsewhere


def _load_efs_traits(
  session: Session, current_elements: Sequence[Element]
) -> dict[str, str]:
  """Primary EFS trait identifier per element id, from the junction table.

  The CoA create phase rejects any element with ``trait=None``, so existing
  rows must carry their classification into the projection.
  """
  return _load_efs_traits_by_id(session, [e.id for e in current_elements])


def _load_efs_traits_by_id(session: Session, element_ids: list[str]) -> dict[str, str]:
  if not element_ids:
    return {}
  return {
    str(element_id): str(identifier)
    for element_id, identifier in session.execute(
      select(ElementTrait.element_id, Trait.identifier)
      .join(Trait, Trait.id == ElementTrait.trait_id)
      .where(
        ElementTrait.element_id.in_(element_ids),
        ElementTrait.is_primary.is_(True),
        Trait.category == "elementsOfFinancialStatements",
      )
    ).all()
  }


def _validate_rules_to_remove(
  session: Session,
  taxonomy: Taxonomy,
  payload: UpdateTaxonomyBlockRequest,
) -> list[ValidationIssue]:
  issues: list[ValidationIssue] = []
  if not payload.rules_to_remove:
    return issues

  rows = (
    session.execute(select(Rule).where(Rule.id.in_(payload.rules_to_remove)))
    .scalars()
    .all()
  )
  found_by_id = {r.id: r for r in rows}

  for rule_id in payload.rules_to_remove:
    rule = found_by_id.get(rule_id)
    if rule is None:
      issues.append(
        ValidationIssue(
          phase="delta_validation",
          code="unknown_rule_id",
          message=f"rule {rule_id!r} does not exist.",
          context={"rule_id": rule_id},
        )
      )
      continue
    if rule.taxonomy_id != taxonomy.id and rule.target_taxonomy_id != taxonomy.id:
      issues.append(
        ValidationIssue(
          phase="delta_validation",
          code="rule_not_in_taxonomy",
          message=(
            f"rule {rule_id!r} does not belong to taxonomy {taxonomy.id!r} "
            f"and cannot be removed from this envelope."
          ),
          context={"rule_id": rule_id},
        )
      )
      continue
    if rule.rule_origin == "auto":
      issues.append(
        ValidationIssue(
          phase="delta_validation",
          code="auto_rule_immutable",
          message=(
            f"rule {rule_id!r} was auto-generated (rule_origin='auto') "
            f"and cannot be removed via update."
          ),
          context={"rule_id": rule_id},
        )
      )

  return issues


def _validate_elements_to_update(
  session: Session,
  taxonomy: Taxonomy,
  payload: UpdateTaxonomyBlockRequest,
  element_id_by_qname: dict[str, str],
) -> list[ValidationIssue]:
  issues: list[ValidationIssue] = []
  if not payload.elements_to_update:
    return issues

  qnames = [p.qname for p in payload.elements_to_update]
  rows = session.execute(
    select(
      Element.id,
      Element.qname,
      Element.created_by,
      Element.balance_type,
      Element.period_type,
    ).where(Element.taxonomy_id == taxonomy.id, Element.qname.in_(qnames))
  ).all()
  seeder_qnames = {
    qname for _eid, qname, created_by, _bt, _pt in rows if created_by == _LIBRARY_SEEDER
  }
  current_by_qname = {qname: (str(eid), bt, pt) for eid, qname, _cb, bt, pt in rows}

  for patch in payload.elements_to_update:
    if patch.qname not in element_id_by_qname:
      issues.append(
        ValidationIssue(
          phase="delta_validation",
          code="unknown_element_qname",
          message=(
            f"element {patch.qname!r} is not in taxonomy {taxonomy.id!r} "
            f"and cannot be updated."
          ),
          context={"qname": patch.qname},
        )
      )
      continue
    if patch.qname in seeder_qnames:
      issues.append(
        ValidationIssue(
          phase="delta_validation",
          code="library_element_immutable",
          message=(
            f"element {patch.qname!r} was seeded by the library "
            f"(created_by='library-seeder') and cannot be updated via envelope."
          ),
          context={"qname": patch.qname},
        )
      )

  changed = _semantically_changed_element_ids(
    session, payload, current_by_qname, seeder_qnames
  )
  if changed:
    protected = find_protected_fact_sets(session, semantic_element_ids=changed)
    if protected.any:
      issues.append(_protected_facts_issue(protected, {"element_ids": changed}))

  return issues


def _semantically_changed_element_ids(
  session: Session,
  payload: UpdateTaxonomyBlockRequest,
  current_by_qname: dict[str, tuple[str, Any, Any]],
  seeder_qnames: set[str],
) -> list[str]:
  """Elements whose ``balance_type`` / ``period_type`` / trait a patch changes.

  Sign, period window and statement placement are what a closed month's
  stamp was computed through. A rename, a code, ``is_active`` (retire is
  the ordinary post-close verb) or a re-parent leaves the stamp meaning
  what it meant, and a patch that restates the current value changes
  nothing.
  """
  candidates = [
    p
    for p in payload.elements_to_update
    if p.qname in current_by_qname
    and p.qname not in seeder_qnames
    and (p.balance_type is not None or p.period_type is not None or p.trait is not None)
  ]
  if not candidates:
    return []
  trait_by_id: dict[str, str] = {}
  if any(p.trait is not None for p in candidates):
    trait_by_id = _load_efs_traits_by_id(
      session, [current_by_qname[p.qname][0] for p in candidates]
    )
  changed: list[str] = []
  for p in candidates:
    eid, balance_type, period_type = current_by_qname[p.qname]
    if (
      (p.balance_type is not None and p.balance_type != _text(balance_type))
      or (p.period_type is not None and p.period_type != _text(period_type))
      or (p.trait is not None and p.trait != trait_by_id.get(eid))
    ):
      changed.append(eid)
  return changed


def _text(value: Any) -> str | None:
  return str(value) if value else None


def _validate_elements_to_remove(
  session: Session,
  taxonomy: Taxonomy,
  payload: UpdateTaxonomyBlockRequest,
  element_id_by_qname: dict[str, str],
) -> list[ValidationIssue]:
  issues: list[ValidationIssue] = []
  if not payload.elements_to_remove:
    return issues

  removal_qnames = list(payload.elements_to_remove)
  rows = session.execute(
    select(Element.qname, Element.id, Element.created_by).where(
      Element.taxonomy_id == taxonomy.id, Element.qname.in_(removal_qnames)
    )
  ).all()
  found_by_qname = {qname: (eid, created_by) for qname, eid, created_by in rows}
  removal_ids = [found_by_qname[q][0] for q in removal_qnames if q in found_by_qname]

  for qname in removal_qnames:
    found = found_by_qname.get(qname)
    if found is None:
      issues.append(
        ValidationIssue(
          phase="delta_validation",
          code="unknown_element_qname",
          message=(
            f"element {qname!r} is not in taxonomy {taxonomy.id!r} and "
            f"cannot be removed."
          ),
          context={"qname": qname},
        )
      )
      continue
    element_id, created_by = found
    if created_by == _LIBRARY_SEEDER:
      issues.append(
        ValidationIssue(
          phase="delta_validation",
          code="library_element_immutable",
          message=(
            f"element {qname!r} was seeded by the library "
            f"(created_by='library-seeder') and cannot be removed via envelope."
          ),
          context={"qname": qname},
        )
      )
      continue

    fact_count = len(
      session.execute(select(Fact.id).where(Fact.element_id == element_id))
      .scalars()
      .all()
    )
    if fact_count > 0:
      issues.append(
        ValidationIssue(
          phase="delta_validation",
          code="element_has_facts",
          message=(
            f"element {qname!r} has {fact_count} live fact(s); clear them "
            f"before removing the element."
          ),
          context={"qname": qname, "fact_count": fact_count},
        )
      )
      continue

    line_item_count = len(
      session.execute(select(LineItem.id).where(LineItem.element_id == element_id))
      .scalars()
      .all()
    )
    if line_item_count > 0:
      issues.append(
        ValidationIssue(
          phase="delta_validation",
          code="element_has_line_items",
          message=(
            f"element {qname!r} has {line_item_count} journal line item(s) "
            f"referencing it; clear them before removing the element."
          ),
          context={"qname": qname, "line_item_count": line_item_count},
        )
      )
      continue

    cross_mapping_count = len(
      session.execute(
        select(Association.id)
        .join(Structure, Association.structure_id == Structure.id)
        .where(
          ~in_block(str(taxonomy.id)),
          (
            (Association.from_element_id == element_id)
            | (Association.to_element_id == element_id)
          ),
        )
      )
      .scalars()
      .all()
    )
    if cross_mapping_count > 0:
      issues.append(
        ValidationIssue(
          phase="delta_validation",
          code="element_has_cross_taxonomy_mappings",
          message=(
            f"element {qname!r} is referenced by {cross_mapping_count} "
            f"mapping association(s) from other taxonomies; clear those "
            f"before removing the element."
          ),
          context={"qname": qname, "mapping_count": cross_mapping_count},
        )
      )
      continue

    orphan_child_ids = (
      session.execute(
        select(Element.id).where(
          Element.parent_id == element_id,
          ~Element.id.in_(removal_ids),
        )
      )
      .scalars()
      .all()
    )
    if orphan_child_ids:
      issues.append(
        ValidationIssue(
          phase="delta_validation",
          code="element_has_children",
          message=(
            f"element {qname!r} has {len(orphan_child_ids)} child element(s) "
            f"not included in the removal set; include them or re-parent them "
            f"first."
          ),
          context={"qname": qname, "child_count": len(orphan_child_ids)},
        )
      )

  return issues


def _validate_structures_to_update(
  session: Session,
  taxonomy: Taxonomy,
  payload: UpdateTaxonomyBlockRequest,
  taxonomy_structure_ids: set[str],
) -> list[ValidationIssue]:
  issues: list[ValidationIssue] = []
  if not payload.structures_to_update:
    return issues

  for patch in payload.structures_to_update:
    if patch.structure_id not in taxonomy_structure_ids:
      issues.append(
        ValidationIssue(
          phase="delta_validation",
          code="unknown_structure_id",
          message=(
            f"structure {patch.structure_id!r} is not in taxonomy "
            f"{taxonomy.id!r} and cannot be updated."
          ),
          context={"structure_id": patch.structure_id},
        )
      )

  return issues


def _validate_structures_to_remove(
  session: Session,
  taxonomy: Taxonomy,
  payload: UpdateTaxonomyBlockRequest,
  taxonomy_structure_ids: set[str],
) -> list[ValidationIssue]:
  issues: list[ValidationIssue] = []
  if not payload.structures_to_remove:
    return issues

  for sid in payload.structures_to_remove:
    if sid not in taxonomy_structure_ids:
      issues.append(
        ValidationIssue(
          phase="delta_validation",
          code="unknown_structure_id",
          message=(
            f"structure {sid!r} is not in taxonomy {taxonomy.id!r} and "
            f"cannot be removed."
          ),
          context={"structure_id": sid},
        )
      )

  # Removing a structure cascades its FactSets. A filed report's snapshot
  # and a closed month's canonical sets are immutable against curation.
  in_scope = [s for s in payload.structures_to_remove if s in taxonomy_structure_ids]
  if in_scope:
    protected = find_protected_fact_sets(session, structure_ids=in_scope)
    if protected.any:
      issues.append(_protected_facts_issue(protected, {"structure_ids": in_scope}))

  return issues


def _judge_remaps(
  session: Session,
  payload: UpdateTaxonomyBlockRequest,
  element_id_by_qname: dict[str, str],
) -> tuple[frozenset[str], list[ValidationIssue]]:
  """An account whose mapping arc the envelope removes and replaces in the
  same write is judged as a move, not as a removal and an addition: within
  its primary statement it is a reclassification the closed months allow;
  across one, a restatement they refuse. Returns the accounts judged either
  way, so the single-sided checks leave them alone, and the refusals."""
  if not payload.associations_to_remove or not payload.associations_to_add:
    return frozenset(), []
  from robosystems.operations.taxonomy_block.reclassification import (
    ReclassificationRefusedError,
    judge_remap,
  )

  removed_target: dict[str, str] = {}
  for from_id, to_id in session.execute(
    select(Association.from_element_id, Association.to_element_id).where(
      Association.id.in_(payload.associations_to_remove),
      Association.association_type == _MAPPING_ARC_TYPE,
    )
  ).all():
    removed_target[str(from_id)] = str(to_id)
  if not removed_target:
    return frozenset(), []

  added = [
    a
    for a in payload.associations_to_add
    if a.association_type == _MAPPING_ARC_TYPE
    and element_id_by_qname.get(a.from_ref) in removed_target
  ]
  if not added:
    return frozenset(), []
  # Targets are library concepts, outside the taxonomy's own qname map.
  target_ids = dict(element_id_by_qname)
  missing = sorted({a.to_ref for a in added if a.to_ref not in target_ids})
  if missing:
    for qname, element_id in session.execute(
      select(Element.qname, Element.id).where(Element.qname.in_(missing))
    ).all():
      target_ids[str(qname)] = str(element_id)
  taxonomy_by_account = {
    str(element_id): str(taxonomy_id)
    for element_id, taxonomy_id in session.execute(
      select(Element.id, Element.taxonomy_id).where(
        Element.id.in_(sorted({element_id_by_qname[a.from_ref] for a in added}))
      )
    ).all()
  }

  judged: set[str] = set()
  issues: list[ValidationIssue] = []
  for a in added:
    account_id = element_id_by_qname[a.from_ref]
    new_target_id = target_ids.get(a.to_ref)
    if new_target_id is None:
      continue
    # Every arc the account gains is judged, not only its first.
    judged.add(account_id)
    try:
      judge_remap(
        session,
        account_id=account_id,
        account_taxonomy_id=taxonomy_by_account.get(account_id, ""),
        account_qname=a.from_ref,
        old_target_id=removed_target[account_id],
        new_target_id=new_target_id,
      )
    except ReclassificationRefusedError as exc:
      issues.append(
        _protected_facts_issue(
          exc.protected, {"account_ids": [account_id]}, message=str(exc)
        )
      )
  return frozenset(judged), issues


def _validate_associations_to_remove(
  session: Session,
  taxonomy: Taxonomy,
  payload: UpdateTaxonomyBlockRequest,
  taxonomy_structure_ids: set[str],
  *,
  judged_accounts: frozenset[str] = frozenset(),
) -> list[ValidationIssue]:
  issues: list[ValidationIssue] = []
  if not payload.associations_to_remove:
    return issues

  rows = session.execute(
    select(
      Association.id,
      Association.structure_id,
      Association.association_type,
      Association.from_element_id,
    ).where(Association.id.in_(payload.associations_to_remove))
  ).all()
  found_by_id = {aid: (sid, arc_type, from_id) for aid, sid, arc_type, from_id in rows}

  remapped_accounts: list[str] = []
  for aid in payload.associations_to_remove:
    found = found_by_id.get(aid)
    if found is None:
      issues.append(
        ValidationIssue(
          phase="delta_validation",
          code="unknown_association_id",
          message=f"association {aid!r} does not exist.",
          context={"association_id": aid},
        )
      )
      continue
    sid, arc_type, from_id = found
    if sid not in taxonomy_structure_ids:
      issues.append(
        ValidationIssue(
          phase="delta_validation",
          code="association_not_in_taxonomy",
          message=(
            f"association {aid!r} belongs to a structure outside taxonomy "
            f"{taxonomy.id!r} and cannot be removed from this envelope."
          ),
          context={"association_id": aid},
        )
      )
      continue
    if arc_type == _MAPPING_ARC_TYPE and str(from_id) not in judged_accounts:
      remapped_accounts.append(str(from_id))

  # Checked here rather than at apply: the orchestrators remove arcs before
  # structures, so an apply-time refusal would land after the first delete.
  if remapped_accounts:
    protected = find_protected_fact_sets(session, account_ids=remapped_accounts)
    if protected.any:
      issues.append(
        _protected_facts_issue(protected, {"account_ids": remapped_accounts})
      )

  return issues


def _validate_associations_to_add(
  session: Session,
  taxonomy: Taxonomy,
  payload: UpdateTaxonomyBlockRequest,
  element_id_by_qname: dict[str, str],
  *,
  judged_accounts: frozenset[str] = frozenset(),
) -> list[ValidationIssue]:
  """A new mapping arc for an account with landed history in a closed month.

  The projection above checks the arc's shape; this checks what it would
  reach. The account was unmapped (or mapped elsewhere) when the month was
  stamped, so the arc moves its balance into a statement line the stamp
  never held. An account whose old arc the same envelope removes was judged
  as a move already (``_judge_remaps``).
  """
  accounts = sorted(
    {
      element_id_by_qname[a.from_ref]
      for a in payload.associations_to_add
      if a.association_type == _MAPPING_ARC_TYPE
      and a.from_ref in element_id_by_qname
      and element_id_by_qname[a.from_ref] not in judged_accounts
    }
  )
  if not accounts:
    return []
  protected = find_protected_fact_sets(session, account_ids=accounts)
  if not protected.any:
    return []
  return [_protected_facts_issue(protected, {"account_ids": accounts})]


__all__ = [
  "validate_update_envelope",
]
