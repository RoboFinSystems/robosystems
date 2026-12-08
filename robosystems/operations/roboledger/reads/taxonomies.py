"""Taxonomy / structure / mapping / element read operations."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date

from sqlalchemy import false, func, or_, select, text
from sqlalchemy.orm import Session

from robosystems.models.api.common import create_pagination_info
from robosystems.models.api.extensions import cents_to_dollars
from robosystems.models.api.extensions.taxonomies import (
  AssociationResponse,
  ElementListResponse,
  ElementResponse,
  FlowCandidate,
  MappedTrialBalanceResponse,
  MappedTrialBalanceRow,
  MappingCoverageResponse,
  MappingDetailResponse,
  StructureListResponse,
  StructureResponse,
  SuggestedTarget,
  TaxonomyListResponse,
  TaxonomyResponse,
  UnmappedElementResponse,
  UnreachableMapping,
)
from robosystems.models.extensions import (
  Association,
  Element,
  ElementTrait,
  Structure,
  Taxonomy,
  Trait,
)
from robosystems.models.extensions.element import UNLISTED_ELEMENT_SOURCES
from robosystems.operations.library.reads import (
  efs_trait_by_element,
  liquidity_by_element,
)
from robosystems.operations.roboledger.entity_scope import (
  NoEntityError,
  find_entity_id,
  resolve_entity_id,
)
from robosystems.operations.roboledger.entry_status import (
  landed_entry_bindparam,
)
from robosystems.operations.roboledger.reads.accounts import (
  account_scope,
  entity_accounts_clause,
  mapping_account_scope,
)
from robosystems.operations.taxonomy_block.coa_mappings import (
  BOOK_FRAMEWORK,
  in_block,
  mapping_frameworks,
  mapping_owner_ids,
)


class MappingNotFoundError(LookupError):
  """Raised when a mapping structure is not found."""


# ── Taxonomies ────────────────────────────────────────────────────────────


def _taxonomy_to_response(row: Taxonomy) -> TaxonomyResponse:
  return TaxonomyResponse(
    id=row.id,
    name=row.name,
    description=row.description,
    taxonomy_type=row.taxonomy_type,
    version=row.version,
    standard=row.standard,
    namespace_uri=row.namespace_uri,
    is_shared=row.is_shared,
    is_active=row.is_active,
    is_locked=row.is_locked,
    source_taxonomy_id=row.source_taxonomy_id,
    target_taxonomy_id=row.target_taxonomy_id,
  )


def list_taxonomies(
  session: Session, taxonomy_type: str | None = None
) -> TaxonomyListResponse:
  """List all active taxonomies, optionally filtered by type."""
  query = select(Taxonomy).where(
    Taxonomy.is_active.is_(True),
    or_(
      Taxonomy.standard.is_(None),
      Taxonomy.standard.not_in(UNLISTED_ELEMENT_SOURCES),
    ),
  )
  if taxonomy_type:
    query = query.where(Taxonomy.taxonomy_type == taxonomy_type)
  rows = session.execute(query.order_by(Taxonomy.name)).scalars().all()
  return TaxonomyListResponse(taxonomies=[_taxonomy_to_response(r) for r in rows])


def get_reporting_taxonomy(session: Session) -> TaxonomyResponse | None:
  """Return the locked US GAAP reporting taxonomy, or None if absent."""
  row = session.execute(
    select(Taxonomy).where(
      Taxonomy.standard == "us-gaap",
      Taxonomy.taxonomy_type == "reporting_standard",
      Taxonomy.is_locked.is_(True),
    )
  ).scalar_one_or_none()
  if row is None:
    return None
  return _taxonomy_to_response(row)


# ── Elements ──────────────────────────────────────────────────────────────


_efs_by_element = efs_trait_by_element
_liquidity_by_element = liquidity_by_element


def element_to_response(row: Element, trait: str | None = None) -> ElementResponse:
  """Batch callers should load traits once with ``_efs_by_element`` and pass
  ``trait`` in, avoiding an N+1."""
  return ElementResponse(
    id=row.id,
    code=row.code,
    name=row.name,
    description=row.description,
    qname=row.qname,
    namespace=row.namespace,
    trait=trait,
    balance_type=row.balance_type,
    period_type=row.period_type,
    is_abstract=row.is_abstract,
    element_type=row.element_type,
    source=row.source,
    taxonomy_id=row.taxonomy_id,
    parent_id=row.parent_id,
    depth=row.depth,
    is_active=row.is_active,
    external_id=row.external_id,
    external_source=row.external_source,
  )


def list_elements(
  session: Session,
  *,
  taxonomy_id: str | None = None,
  source: str | None = None,
  trait: str | None = None,
  is_abstract: bool | None = None,
  include_inactive: bool = False,
  limit: int = 100,
  offset: int = 0,
) -> ElementListResponse:
  """List elements, active only unless ``include_inactive``; ``trait`` is the
  FASB elementsOfFinancialStatements trait."""
  query = select(Element)
  count_query = select(func.count()).select_from(Element)
  if not include_inactive:
    query = query.where(Element.is_active.is_(True))
    count_query = count_query.where(Element.is_active.is_(True))

  if taxonomy_id:
    query = query.where(Element.taxonomy_id == taxonomy_id)
    count_query = count_query.where(Element.taxonomy_id == taxonomy_id)
  if source:
    query = query.where(Element.source == source)
    count_query = count_query.where(Element.source == source)
  elif not taxonomy_id:
    query = query.where(Element.source.not_in(UNLISTED_ELEMENT_SOURCES))
    count_query = count_query.where(Element.source.not_in(UNLISTED_ELEMENT_SOURCES))
  if trait:
    subquery = (
      select(ElementTrait.element_id)
      .join(Trait, Trait.id == ElementTrait.trait_id)
      .where(
        Trait.category == "elementsOfFinancialStatements",
        Trait.identifier == trait,
      )
    )
    query = query.where(Element.id.in_(subquery))
    count_query = count_query.where(Element.id.in_(subquery))
  if is_abstract is not None:
    query = query.where(Element.is_abstract == is_abstract)
    count_query = count_query.where(Element.is_abstract == is_abstract)

  total = session.execute(count_query).scalar() or 0
  rows = (
    session.execute(
      query.order_by(Element.depth, Element.code, Element.qname)
      .offset(offset)
      .limit(limit)
    )
    .scalars()
    .all()
  )

  efs_map = _efs_by_element(session, [r.id for r in rows])
  return ElementListResponse(
    elements=[element_to_response(r, efs_map.get(r.id)) for r in rows],
    pagination=create_pagination_info(total, limit, offset),
  )


def count_coa_elements(session: Session, *, entity_id: str | None = None) -> int:
  """Count one entity's active, non-abstract Chart-of-Accounts elements,
  default the group parent's."""
  return (
    session.execute(
      select(func.count())
      .select_from(Element)
      .where(
        entity_accounts_clause(account_scope(session, entity_id)),
        Element.is_active.is_(True),
        Element.is_abstract.is_(False),
      )
    ).scalar()
    or 0
  )


def get_element(session: Session, element_id: str) -> ElementResponse | None:
  """Return a single element by id, or None if missing."""
  row = session.execute(
    select(Element).where(Element.id == element_id)
  ).scalar_one_or_none()
  if row is None:
    return None
  efs = _efs_by_element(session, [row.id]).get(row.id)
  return element_to_response(row, efs)


def suggest_mapping_candidates(
  session: Session,
  trait: str | None = None,
  element_id: str | None = None,
  reporting_style_id: str | None = None,
  liquidity: str | None = None,
) -> list[ElementResponse]:
  """rs-gaap mapping candidates for a CoA element with EFS ``trait``, narrowed
  by ``liquidity`` when supplied.

  Restricted to concepts that render under the Reporting Style
  (``_load_renderable_concepts``), falling back to the wider
  rs-gaap-presentation set when no style is given, and excluding rollups whose
  value comes from rendering rather than a leaf fact. ``element_id`` is unused.
  """
  del element_id  # reserved for future per-element narrowing
  if trait is None:
    return []

  from robosystems.operations.operators.implementations.mapping.constants import (
    RS_GAAP_SYNTHESIZED_DETAIL_ALLOW,
  )

  if reporting_style_id:
    presentation_set = _load_renderable_concepts(session, reporting_style_id)
  else:
    presentation_set = _load_rs_gaap_presentation_set(session)

  # A tenant concept is a candidate once an extension network places it on
  # one of the Style's statements; library concepts come from rs-gaap.
  rows = (
    session.execute(
      select(Element)
      .where(
        or_(
          Element.source == "rs-gaap",
          Element.id.in_(presentation_set) if presentation_set else false(),
        ),
        Element.is_active.is_(True),
        Element.id.in_(
          select(ElementTrait.element_id)
          .join(Trait, Trait.id == ElementTrait.trait_id)
          .where(
            Trait.category == "elementsOfFinancialStatements",
            Trait.identifier == trait,
          )
        ),
      )
      .order_by(Element.depth, Element.name)
    )
    .scalars()
    .all()
  )

  # Drop candidates whose liquidity contradicts the element's; a candidate
  # with no liquidity trait is not a contradiction.
  if liquidity:
    candidate_liquidity = _liquidity_by_element(session, [r.id for r in rows])
    rows = [r for r in rows if candidate_liquidity.get(r.id) in (None, liquidity)]

  # Same rule as the mapping write path (``assert_leaf_target``).
  from robosystems.operations.roboledger.reports.network_picker import (
    DEFAULT_STYLE_ID,
  )

  subtotals = load_subtotal_concepts(session, reporting_style_id or DEFAULT_STYLE_ID)

  def _denied(r) -> bool:
    return is_subtotal_target(r, subtotals)

  # PP&E gross and accumulated depreciation are absorbed into a synthesized
  # PP&E Net at render, but are the right grain for fixed-asset and contra
  # accounts (CF Investing reads ΔGross as capex), so admit them.
  filtered = [
    r
    for r in rows
    if not _denied(r)
    and (
      not presentation_set
      or r.id in presentation_set
      or r.qname in RS_GAAP_SYNTHESIZED_DETAIL_ALLOW
    )
  ]

  efs_map = _efs_by_element(session, [r.id for r in filtered])
  return [element_to_response(r, efs_map.get(r.id)) for r in filtered]


# In statement order; a flow carrying two activities is listed under the first.
_FLOW_ACTIVITIES = {
  "operatingActivity": "operating",
  "investingActivity": "investing",
  "financingActivity": "financing",
}


def list_flow_candidates(
  session: Session, reporting_style_id: str, *, entity_id: str | None = None
) -> list[FlowCandidate]:
  """The flows a line may be tagged with under this Reporting Style: the leaf
  rows of its cash flow statement that carry an activity, the set the write
  path accepts (``bank_feed.resolve_flows``). Given the entity, the flows its
  lines may carry, which for the consolidation entity are every group
  entity's rows. With no cash flow network composed, every flow concept
  carrying an activity, which is what the write path then checks by. By
  section (operating, investing, financing) and by name within each: a
  picker's order, not the statement's row order. A flow carrying two
  activities is listed under the first.
  """
  from robosystems.operations.roboledger.reports.network_picker import (
    entity_taggable_flows,
    taggable_flow_qnames,
  )

  stmt = (
    select(Element.id, Element.qname, Element.name, Trait.identifier)
    .join(ElementTrait, ElementTrait.element_id == Element.id)
    .join(Trait, Trait.id == ElementTrait.trait_id)
    .where(
      Trait.category == "activityType",
      Trait.identifier.in_(tuple(_FLOW_ACTIVITIES)),
      Element.is_active.is_(True),
    )
  )
  qnames = (
    entity_taggable_flows(session, entity_id)
    if entity_id
    else taggable_flow_qnames(session, reporting_style_id)
  )
  if qnames:
    stmt = stmt.where(Element.qname.in_(sorted(qnames)))
  rows = session.execute(stmt).all()
  order = {activity: rank for rank, activity in enumerate(_FLOW_ACTIVITIES.values())}
  candidates: dict[str, FlowCandidate] = {}
  for element_id, qname, name, identifier in sorted(
    rows, key=lambda r: (order[_FLOW_ACTIVITIES[str(r[3])]], str(r[2]))
  ):
    candidates.setdefault(
      str(element_id),
      FlowCandidate(
        element_id=str(element_id),
        qname=str(qname),
        name=str(name),
        activity=_FLOW_ACTIVITIES[str(identifier)],
      ),
    )
  return list(candidates.values())


def list_entity_flow_candidates(
  session: Session, entity_id: str | None = None
) -> list[FlowCandidate]:
  """``list_flow_candidates`` under the entity's own Reporting Style, default
  the group parent; a graph with no entity yet reads the default style."""
  from robosystems.operations.roboledger.reports.network_picker import (
    DEFAULT_STYLE_ID,
    load_entity_reporting_style,
  )

  try:
    resolved = resolve_entity_id(session, entity_id)
    reporting_style_id = load_entity_reporting_style(session, resolved)
  except NoEntityError:
    resolved, reporting_style_id = None, DEFAULT_STYLE_ID
  return list_flow_candidates(session, reporting_style_id, entity_id=resolved)


def list_unmapped_elements(
  session: Session,
  mapping_id: str | None = None,
  *,
  entity_id: str | None = None,
) -> list[UnmappedElementResponse]:
  """List an entity's CoA elements not yet mapped to the reporting taxonomy.

  A ``mapping_id`` names the entity itself: the one whose chart it maps from.
  Without one, ``entity_id`` does, default the group parent.
  """
  scope = (
    mapping_account_scope(session, mapping_id)
    if mapping_id
    else account_scope(session, entity_id)
  )
  coa_query = select(Element).where(
    entity_accounts_clause(scope),
    Element.is_active.is_(True),
    Element.is_abstract.is_(False),
  )
  coa_elements = session.execute(coa_query).scalars().all()

  mapping_arcs = [Association.association_type == "mapping"]
  if mapping_id:
    mapping_arcs.append(Association.structure_id == mapping_id)
  mapped_ids = set(
    session.execute(select(Association.from_element_id).where(*mapping_arcs))
    .scalars()
    .all()
  )

  unmapped = [e for e in coa_elements if e.id not in mapped_ids]
  unmapped_ids = [e.id for e in unmapped]
  efs_map = _efs_by_element(session, unmapped_ids)
  liquidity_map = _liquidity_by_element(session, unmapped_ids)
  nets_against = _gross_sibling_targets(
    session,
    coa_elements,
    [e for e in unmapped if efs_map.get(e.id) == _CONTRA_ASSET],
    mapping_arcs,
  )

  return [
    UnmappedElementResponse(
      id=e.id,
      code=e.code,
      name=e.name,
      trait=efs_map.get(e.id),
      liquidity=liquidity_map.get(e.id),
      balance_type=e.balance_type,
      external_source=e.external_source,
      nets_against=nets_against.get(e.id),
    )
    for e in unmapped
  ]


_ASSET = "asset"
_CONTRA_ASSET = "contraAsset"


def _gross_sibling_targets(
  session: Session,
  chart: Sequence[Element],
  contras: list[Element],
  mapping_arcs: list,
) -> dict[str, SuggestedTarget]:
  """Each contra-asset account's gross sibling's concept: the one asset
  account under the same parent, when it is mapped. A name cannot say what an
  accumulated amortization reduces; the chart's structure can."""
  parents = {e.parent_id for e in contras if e.parent_id}
  if not parents:
    return {}
  children: dict[str, list[Element]] = {}
  for e in chart:
    if e.parent_id in parents:
      children.setdefault(str(e.parent_id), []).append(e)
  efs = _efs_by_element(session, [e.id for kids in children.values() for e in kids])
  gross = {
    parent: [e for e in kids if efs.get(e.id) == _ASSET]
    for parent, kids in children.items()
  }
  sibling_of = {
    contra.id: gross[str(contra.parent_id)][0].id
    for contra in contras
    if contra.parent_id and len(gross.get(str(contra.parent_id), [])) == 1
  }
  if not sibling_of:
    return {}
  # Read across every mapping, a sibling can map to two concepts; then there
  # is nothing to offer.
  concepts_of: dict[str, set[str]] = {}
  # A sibling arc nobody has approved carries its confidence to the contra: a
  # guess about the gross account is no firmer for the account that nets it.
  unreviewed: dict[str, float] = {}
  for sibling_id, concept_id, confidence, approved_by in session.execute(
    select(
      Association.from_element_id,
      Association.to_element_id,
      Association.confidence,
      Association.approved_by,
    ).where(
      *mapping_arcs,
      Association.from_element_id.in_(set(sibling_of.values())),
    )
  ).all():
    concepts_of.setdefault(sibling_id, set()).add(concept_id)
    if confidence is not None and approved_by is None:
      unreviewed[sibling_id] = float(confidence)
  targets = {
    sibling_id: next(iter(ids))
    for sibling_id, ids in concepts_of.items()
    if len(ids) == 1
  }
  concepts = {
    e.id: e
    for e in session.execute(
      select(Element).where(Element.id.in_(set(targets.values())))
    ).scalars()
  }
  return {
    contra_id: SuggestedTarget(
      element_id=concept.id,
      qname=concept.qname or "",
      name=concept.name,
      confidence=unreviewed.get(sibling_id),
    )
    for contra_id, sibling_id in sibling_of.items()
    if (concept := concepts.get(targets.get(sibling_id, "")))
  }


_RS_GAAP_PRESENTATION_SET_ATTR = "_rs_gaap_presentation_set_cache"
_RENDERABLE_CONCEPTS_ATTR_PREFIX = "_renderable_concepts_cache_"


def _load_renderable_concepts(
  session: Session,
  reporting_style_id: str,
) -> set[str]:
  """Element ids on either end of a ``presentation`` arc in the Style's
  rendering structures: exactly what ``generate_report_facts`` walks.

  Empty means "no filter" (Style not provisioned yet). Cached on the session
  per style id.
  """
  cache_attr = f"{_RENDERABLE_CONCEPTS_ATTR_PREFIX}{reporting_style_id}"
  cached = getattr(session, cache_attr, None)
  if isinstance(cached, set):
    return cached

  # Lazy: the picker's import chain pulls commands code into the reads layer.
  from robosystems.operations.roboledger.reports.network_picker import (
    style_structures_cte,
  )

  rows = session.execute(
    text(f"""
      WITH {style_structures_cte()}
      SELECT DISTINCT a.to_element_id AS element_id
      FROM style_structures ss
      JOIN associations a ON a.structure_id = ss.structure_id
      WHERE a.association_type = 'presentation'
        AND a.to_element_id IS NOT NULL
      UNION
      SELECT DISTINCT a.from_element_id AS element_id
      FROM style_structures ss
      JOIN associations a ON a.structure_id = ss.structure_id
      WHERE a.association_type = 'presentation'
        AND a.from_element_id IS NOT NULL
    """),
    {"rsid": reporting_style_id},
  ).fetchall()
  result = {r.element_id for r in rows}
  try:
    setattr(session, cache_attr, result)
  except AttributeError, TypeError:
    pass
  return result


_ROLLUP_CONCEPTS_ATTR_PREFIX = "_rollup_concepts_cache_"


def _load_rollup_concepts(
  session: Session,
  reporting_style_id: str,
) -> set[str]:
  """Element ids that are the parent of a ``presentation`` arc on the Style's
  rendering structures, i.e. summed at render; mapping a CoA account to one
  would double-count. A roll-forward's parent is the balance its flows move,
  not their sum (``PartnersCapital``, ``MembersEquity``), so it doesn't count.

  Empty means no Style seeded (callers use the static denylist). Cached on
  the session per style id.
  """
  cache_attr = f"{_ROLLUP_CONCEPTS_ATTR_PREFIX}{reporting_style_id}"
  cached = getattr(session, cache_attr, None)
  if isinstance(cached, set):
    return cached

  # Lazy: the picker's import chain pulls commands code into the reads layer.
  from robosystems.operations.roboledger.reports.network_picker import (
    style_structures_cte,
  )

  rows = session.execute(
    text(f"""
      WITH {style_structures_cte()}
      SELECT DISTINCT a.from_element_id AS element_id
      FROM style_structures ss
      JOIN associations a ON a.structure_id = ss.structure_id
      JOIN reporting_style_networks rsn
        ON rsn.reporting_style_id = :rsid
        AND rsn.statement_type = ss.statement_type
      JOIN structures st ON st.id = rsn.network_id
      WHERE a.association_type = 'presentation'
        AND a.from_element_id IS NOT NULL
        AND a.to_element_id IS NOT NULL
        AND st.concept_arrangement IS DISTINCT FROM 'roll_forward'
    """),
    {"rsid": reporting_style_id},
  ).fetchall()
  result = {r.element_id for r in rows}
  try:
    setattr(session, cache_attr, result)
  except AttributeError, TypeError:
    pass
  return result


_SUBTOTAL_CONCEPTS_ATTR_PREFIX = "_subtotal_concepts_cache_"

# The renderer emits net income itself (``balances._emit_net_income_facts``),
# whether or not a calculation arc names it.
_NET_INCOME_QNAME = "rs-gaap:NetIncomeLoss"


def load_subtotal_concepts(session: Session, reporting_style_id: str) -> set[str]:
  """Element ids a statement computes rather than reads: presentation parents
  on the Style's networks, and parents of any rs-gaap calculation arc. A direct
  fact on either overrides the computed value, so neither is a mapping target.

  Empty means nothing is seeded (callers use the static denylist). Cached on
  the session per style id.
  """
  from robosystems.operations.roboledger.reports.calc_dag import (
    load_rs_gaap_calculations,
  )

  cache_attr = f"{_SUBTOTAL_CONCEPTS_ATTR_PREFIX}{reporting_style_id}"
  cached = getattr(session, cache_attr, None)
  if isinstance(cached, set):
    return cached
  result = _load_rollup_concepts(session, reporting_style_id) | set(
    load_rs_gaap_calculations(session)
  )
  try:
    setattr(session, cache_attr, result)
  except AttributeError, TypeError:
    pass
  return result


def is_subtotal_target(element: Element, subtotals: set[str]) -> bool:
  """Whether mapping an account to ``element`` would override a computed total."""
  from robosystems.operations.operators.implementations.mapping.constants import (
    RS_GAAP_SUBTOTAL_DENYLIST,
  )

  if subtotals:
    return element.id in subtotals or element.qname == _NET_INCOME_QNAME
  return element.qname in RS_GAAP_SUBTOTAL_DENYLIST


def _load_rs_gaap_presentation_set(session: Session) -> set[str]:
  """Element ids in any ``rs-gaap-presentation`` structure: the wider fallback
  when no Reporting Style is available. Empty means "no filter". Cached on the
  session (the library set is immutable per tenant).
  """
  # isinstance, not a None check: getattr on a MagicMock session returns a mock.
  cached = getattr(session, _RS_GAAP_PRESENTATION_SET_ATTR, None)
  if isinstance(cached, set):
    return cached

  rows = session.execute(
    text("""
      SELECT DISTINCT a.from_element_id AS element_id
      FROM associations a
      JOIN structures s ON s.id = a.structure_id
      JOIN taxonomies t ON t.id = s.taxonomy_id
      WHERE t.standard = 'rs-gaap-presentation'
      UNION
      SELECT DISTINCT a.to_element_id AS element_id
      FROM associations a
      JOIN structures s ON s.id = a.structure_id
      JOIN taxonomies t ON t.id = s.taxonomy_id
      WHERE t.standard = 'rs-gaap-presentation'
    """),
  ).fetchall()
  result = {r.element_id for r in rows}
  try:
    setattr(session, _RS_GAAP_PRESENTATION_SET_ATTR, result)
  except AttributeError, TypeError:
    # Some test sessions reject attribute writes.
    pass
  return result


# ── Structures ────────────────────────────────────────────────────────────


def _structure_to_response(
  row: Structure, framework: str | None = None, entity_id: str | None = None
) -> StructureResponse:
  return StructureResponse(
    id=row.id,
    name=row.name,
    description=row.description,
    block_type=row.block_type,
    taxonomy_id=row.taxonomy_id,
    is_active=row.is_active,
    framework=framework,
    entity_id=entity_id,
  )


def list_structures(
  session: Session,
  *,
  taxonomy_id: str | None = None,
  block_type: str | None = None,
) -> StructureListResponse:
  """List active structures, optionally filtered by taxonomy + type. A
  chart's structures include the mappings it owns."""
  query = select(Structure).where(Structure.is_active.is_(True))
  if taxonomy_id:
    query = query.where(in_block(taxonomy_id))
  if block_type:
    query = query.where(Structure.block_type == block_type)
  rows = session.execute(query.order_by(Structure.name)).scalars().all()
  frameworks = mapping_frameworks(
    session, [str(r.id) for r in rows if r.block_type == "coa_mapping"]
  )
  return StructureListResponse(
    structures=[_structure_to_response(r, frameworks.get(str(r.id))) for r in rows]
  )


# ── Mappings ──────────────────────────────────────────────────────────────


def list_mappings(
  session: Session, entity_id: str | None = None
) -> StructureListResponse:
  """List active ``coa_mapping`` structures, the book mapping first, each with
  the entity whose chart it maps from. ``entity_id`` keeps that entity's
  mappings only; a named entity outside the graph raises
  :class:`EntityNotInGraphError`."""
  rows = (
    session.execute(
      select(Structure)
      .where(
        Structure.block_type == "coa_mapping",
        Structure.is_active.is_(True),
      )
      .order_by(Structure.name)
    )
    .scalars()
    .all()
  )
  mapping_ids = [str(r.id) for r in rows]
  frameworks = mapping_frameworks(session, mapping_ids)
  # A chart no entity owns is the group parent's.
  parent_id = find_entity_id(session)
  owners = mapping_owner_ids(session, mapping_ids)
  owner_of = {mid: owners.get(mid, parent_id) for mid in mapping_ids}
  if entity_id:
    wanted = resolve_entity_id(session, entity_id)
    rows = [r for r in rows if owner_of[str(r.id)] == wanted]
  ordered = sorted(rows, key=lambda r: frameworks.get(str(r.id)) != BOOK_FRAMEWORK)
  return StructureListResponse(
    structures=[
      _structure_to_response(r, frameworks.get(str(r.id)), owner_of[str(r.id)])
      for r in ordered
    ]
  )


def _reclassification(association: Association) -> dict:
  return (association.metadata_ or {}).get("reclassification") or {}


def get_mapping_detail(
  session: Session, mapping_id: str
) -> MappingDetailResponse | None:
  """Return a mapping structure with all its associations, or None."""
  structure = session.execute(
    select(Structure).where(Structure.id == mapping_id)
  ).scalar_one_or_none()
  if structure is None:
    return None

  from_elem = Element.__table__.alias("from_elem")
  to_elem = Element.__table__.alias("to_elem")

  assoc_rows = session.execute(
    select(
      Association,
      from_elem.c.name.label("from_name"),
      from_elem.c.qname.label("from_qname"),
      to_elem.c.name.label("to_name"),
      to_elem.c.qname.label("to_qname"),
    )
    .join(from_elem, Association.from_element_id == from_elem.c.id)
    .join(to_elem, Association.to_element_id == to_elem.c.id)
    .where(Association.structure_id == mapping_id)
    .order_by(Association.order_value)
  ).all()

  associations = [
    AssociationResponse(
      id=a.id,
      structure_id=a.structure_id,
      from_element_id=a.from_element_id,
      from_element_name=from_name,
      from_element_qname=from_qname,
      to_element_id=a.to_element_id,
      to_element_name=to_name,
      to_element_qname=to_qname,
      association_type=a.association_type,
      order_value=a.order_value,
      weight=a.weight,
      confidence=a.confidence,
      suggested_by=a.suggested_by,
      approved_by=a.approved_by,
      # The record the remap kept on the arc, so the move reads back after
      # the write that made it.
      replaced_association_id=_reclassification(a).get("replaces"),
      reclassified_periods=list(_reclassification(a).get("closed_periods") or []),
    )
    for a, from_name, from_qname, to_name, to_qname in assoc_rows
  ]

  return MappingDetailResponse(
    id=structure.id,
    name=structure.name,
    block_type=structure.block_type,
    taxonomy_id=structure.taxonomy_id,
    associations=associations,
    total_associations=len(associations),
  )


def unmapped_accounts_with_postings(
  session: Session, entity_id: str, *, through: date
) -> list[tuple[str | None, str]]:
  """The accounts in ``entity_id``'s chart that landed lines have posted to
  through ``through`` and that no active book mapping maps to a concept:
  ``(code, name)`` pairs, by code. Every statement and every consolidating
  entry reads an account through its concept, so such an account's balances
  are in none of them. The chart set is the accounts read's own — for the
  group parent that includes a chart from before charts were linked to an
  entity, and accounts filed under none — and an arc counts only when it
  sits in an active chart-of-accounts mapping into the book framework and
  names a target."""
  from robosystems.models.extensions import Association, Structure, Taxonomy
  from robosystems.models.extensions.roboledger.entry import Entry
  from robosystems.models.extensions.roboledger.line_item import LineItem
  from robosystems.operations.roboledger.entry_status import LANDED_ENTRY_STATUSES
  from robosystems.operations.roboledger.reads.accounts import (
    account_scope,
    entity_accounts_clause,
  )
  from robosystems.operations.taxonomy_block.coa_mappings import (
    BOOK_FRAMEWORK,
    COA_MAPPING_BLOCK_TYPE,
    MAPPING_TAXONOMY_TYPE,
  )

  posted = (
    select(LineItem.id)
    .join(Entry, Entry.id == LineItem.entry_id)
    .where(
      LineItem.element_id == Element.id,
      Entry.entity_id == entity_id,
      Entry.status.in_(LANDED_ENTRY_STATUSES),
      Entry.posting_date <= through,
    )
    .exists()
  )
  target = Taxonomy.__table__.alias("mapping_target")
  mapped = (
    select(Association.id)
    .join(Structure, Structure.id == Association.structure_id)
    .join(Taxonomy, Taxonomy.id == Structure.taxonomy_id)
    .join(target, Taxonomy.target_taxonomy_id == target.c.id)
    .where(
      Association.from_element_id == Element.id,
      Association.association_type == "mapping",
      Association.to_element_id.is_not(None),
      Structure.block_type == COA_MAPPING_BLOCK_TYPE,
      Structure.is_active.is_(True),
      Taxonomy.taxonomy_type == MAPPING_TAXONOMY_TYPE,
      Taxonomy.is_active.is_(True),
      target.c.standard == BOOK_FRAMEWORK,
    )
    .exists()
  )
  rows = session.execute(
    select(Element.code, Element.name)
    .where(
      entity_accounts_clause(account_scope(session, entity_id)),
      Element.is_abstract.is_not(True),
      posted,
      ~mapped,
    )
    .order_by(Element.code.nulls_last(), Element.name)
  ).all()
  return [(row.code, row.name or "") for row in rows]


def get_mapping_coverage(session: Session, mapping_id: str) -> MappingCoverageResponse:
  """Mapping coverage stats (total, mapped, unmapped, confidence).

  Raises ``MappingStructureNotFoundError`` for an unknown id rather than
  reporting 0% coverage.
  """
  from robosystems.operations.roboledger.commands.taxonomies import (
    MappingStructureNotFoundError,
  )

  structure = session.execute(
    select(Structure).where(Structure.id == mapping_id)
  ).scalar_one_or_none()
  if structure is None:
    raise MappingStructureNotFoundError(mapping_id)

  total_coa = (
    session.execute(
      select(func.count())
      .select_from(Element)
      .where(
        entity_accounts_clause(mapping_account_scope(session, mapping_id)),
        Element.is_active.is_(True),
        Element.is_abstract.is_(False),
      )
    ).scalar()
    or 0
  )

  mapping_assocs = (
    session.execute(
      select(Association).where(
        Association.structure_id == mapping_id,
        Association.association_type == "mapping",
      )
    )
    .scalars()
    .all()
  )

  # Bands count CoA elements, not arcs: an element mapped more than once
  # takes the highest confidence among its arcs, so the four bands sum to
  # mapped_count.
  element_confidence: dict[str, float | None] = {}
  for a in mapping_assocs:
    current = element_confidence.get(a.from_element_id)
    if current is None or (a.confidence is not None and a.confidence > current):
      element_confidence[a.from_element_id] = a.confidence

  mapped_count = len(element_confidence)
  unmapped_count = total_coa - mapped_count

  scores = element_confidence.values()
  # 0.90 is the mapping operator's auto-approve threshold, so it is high.
  high = sum(1 for c in scores if c is not None and c >= 0.90)
  medium = sum(1 for c in scores if c is not None and 0.70 <= c < 0.90)
  low = sum(1 for c in scores if c is not None and c < 0.70)
  manual = sum(1 for c in scores if c is None)

  unreachable = check_mapping_reachability(session, mapping_assocs)

  return MappingCoverageResponse(
    mapping_id=mapping_id,
    total_coa_elements=total_coa,
    mapped_count=mapped_count,
    unmapped_count=unmapped_count,
    coverage_percent=((mapped_count / total_coa * 100) if total_coa > 0 else 0.0),
    high_confidence=high,
    medium_confidence=medium,
    low_confidence=low,
    manual_confidence=manual,
    unreachable_count=len(unreachable),
    unreachable=unreachable,
  )


# Canonical roots of the rs-gaap reporting layer. A mapping target is
# "reachable" if it traces up through the rs-gaap calc DAG to one of
# these — otherwise it lives on a dead branch and never renders.
_CANONICAL_ROOTS: tuple[str, ...] = (
  "rs-gaap:Assets",
  "rs-gaap:LiabilitiesAndStockholdersEquity",
  "rs-gaap:NetIncomeLoss",
  "rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect",
)


def is_target_reachable(
  session: Session,
  target_element_id: str,
  *,
  _calc_parents: dict[str, set[str]] | None = None,
  _root_ids: set[str] | None = None,
) -> bool:
  """True if ``target_element_id`` walks up the calc DAG to a canonical
  rs-gaap root, i.e. renders. The underscore parameters let a batch check
  share one calc-DAG snapshot."""
  if _calc_parents is None:
    _calc_parents = _load_calc_parents(session)
  if _root_ids is None:
    _root_ids = _resolve_root_ids(session)

  if target_element_id in _root_ids:
    return True

  visited: set[str] = set()
  frontier: set[str] = {target_element_id}
  while frontier:
    next_frontier: set[str] = set()
    for node in frontier:
      if node in visited:
        continue
      visited.add(node)
      if node in _root_ids:
        return True
      next_frontier.update(_calc_parents.get(node, set()))
    frontier = next_frontier - visited
  return False


def check_mapping_reachability(
  session: Session,
  mapping_assocs: Sequence[Association],
) -> list[UnreachableMapping]:
  """The mapping associations whose targets don't reach a root."""
  if not mapping_assocs:
    return []

  calc_parents = _load_calc_parents(session)
  root_ids = _resolve_root_ids(session)

  target_ids = {a.to_element_id for a in mapping_assocs}
  source_ids = {a.from_element_id for a in mapping_assocs}
  element_lookup: dict[str, Element] = {
    str(e.id): e
    for e in session.execute(
      select(Element).where(Element.id.in_(target_ids | source_ids))
    )
    .scalars()
    .all()
  }

  unreachable: list[UnreachableMapping] = []
  cache: dict[str, bool] = {}
  for assoc in mapping_assocs:
    target_id = assoc.to_element_id
    if target_id not in cache:
      cache[target_id] = is_target_reachable(
        session, target_id, _calc_parents=calc_parents, _root_ids=root_ids
      )
    if cache[target_id]:
      continue
    target = element_lookup.get(target_id)
    source = element_lookup.get(assoc.from_element_id)
    unreachable.append(
      UnreachableMapping(
        coa_element_id=assoc.from_element_id,
        coa_qname=source.qname if source else None,
        coa_code=source.code if source else None,
        coa_name=source.name if source else None,
        target_element_id=target_id,
        target_qname=target.qname if target else None,
        target_name=target.name if target else None,
      )
    )
  return unreachable


def _load_calc_parents(session: Session) -> dict[str, set[str]]:
  """``child_element_id → {parent_element_id, …}`` over all calc arcs (the
  inverse of their declared direction), plus the parents the renderer
  synthesizes (``SYNTHESIZED_PARENTS``). Cached on the session."""
  cached = session.info.get("_calc_parents_cache")
  if isinstance(cached, dict):
    return cached
  rows = session.execute(
    text("""
      SELECT from_element_id, to_element_id
      FROM associations
      WHERE association_type = 'calculation'
    """)
  ).fetchall()
  parents: dict[str, set[str]] = {}
  for parent_id, child_id in rows:
    parents.setdefault(child_id, set()).add(parent_id)

  from robosystems.operations.roboledger.reports.calc_dag import SYNTHESIZED_PARENTS

  qname_ids = {
    row[0]: row[1]
    for row in session.execute(
      text("SELECT qname, id FROM elements WHERE qname = ANY(:qnames)"),
      {"qnames": list(set(SYNTHESIZED_PARENTS) | set(SYNTHESIZED_PARENTS.values()))},
    ).fetchall()
  }
  for child_qname, parent_qname in SYNTHESIZED_PARENTS.items():
    child_id, parent_id = qname_ids.get(child_qname), qname_ids.get(parent_qname)
    if child_id is not None and parent_id is not None:
      parents.setdefault(child_id, set()).add(parent_id)
  session.info["_calc_parents_cache"] = parents
  return parents


def _resolve_root_ids(session: Session) -> set[str]:
  """Element ids of the canonical rs-gaap roots. Cached on the session."""
  cached = session.info.get("_root_ids_cache")
  if isinstance(cached, set):
    return cached
  rows = session.execute(
    text("SELECT id FROM elements WHERE qname = ANY(:qnames)"),
    {"qnames": list(_CANONICAL_ROOTS)},
  ).fetchall()
  root_ids = {row[0] for row in rows}
  session.info["_root_ids_cache"] = root_ids
  return root_ids


# ── Mapped Trial Balance ──────────────────────────────────────────────────


# An account may map to an anchor concept and to the tenant's disaggregation
# of it, a calculation descendant of the anchor. The descendant's arc is a
# part of the anchor's: the totals leave it out, and the concept's row names
# the anchor in ``part_of``. One row per concept, holding every account mapped
# to it; ``counted_*`` is the share the totals count.
#
# ``mapping_parts`` is shared with the account rollups: each mapping arc whose
# account also maps to a calculation ancestor of the arc's concept, with that
# ancestor (the first by qname).
MAPPING_PARTS_CTE = """
  RECURSIVE mapped_concepts AS (
      SELECT DISTINCT to_element_id AS element_id
      FROM associations
      WHERE structure_id = :mapping_id AND association_type = 'mapping'
  ),
  calc_descendants AS (
      SELECT calc.from_element_id AS ancestor_id, calc.to_element_id AS descendant_id
      FROM associations calc
      JOIN mapped_concepts ON mapped_concepts.element_id = calc.from_element_id
      WHERE calc.association_type = 'calculation'
      UNION
      SELECT walk.ancestor_id, calc.to_element_id
      FROM calc_descendants walk
      JOIN associations calc
          ON calc.from_element_id = walk.descendant_id
          AND calc.association_type = 'calculation'
  ),
  mapping_parts AS (
      SELECT DISTINCT ON (member.id) member.id AS arc_id, anchor.qname AS part_of
      FROM associations member
      JOIN associations sibling
          ON sibling.structure_id = member.structure_id
          AND sibling.association_type = 'mapping'
          AND sibling.from_element_id = member.from_element_id
          AND sibling.to_element_id <> member.to_element_id
      JOIN calc_descendants closure
          ON closure.ancestor_id = sibling.to_element_id
          AND closure.descendant_id = member.to_element_id
      JOIN elements anchor ON anchor.id = sibling.to_element_id
      WHERE member.structure_id = :mapping_id
        AND member.association_type = 'mapping'
      ORDER BY member.id, anchor.qname
  )
"""

_MAPPED_TRIAL_BALANCE_SQL = text(
  "WITH"
  + MAPPING_PARTS_CTE
  + """,
  arcs AS (
      SELECT
          mapping.to_element_id AS target_id,
          mapping_parts.part_of,
          COALESCE(SUM(li.debit_amount), 0) AS debits,
          COALESCE(SUM(li.credit_amount), 0) AS credits
      FROM elements source_elem
      JOIN line_items li ON li.element_id = source_elem.id
      JOIN entries e ON e.id = li.entry_id
      JOIN associations mapping
          ON mapping.from_element_id = source_elem.id
          AND mapping.association_type = 'mapping'
          AND mapping.structure_id = :mapping_id
      LEFT JOIN mapping_parts ON mapping_parts.arc_id = mapping.id
      WHERE e.status IN :landed_entry_statuses
          AND (e.posting_date >= :start_date OR :start_date IS NULL)
          AND (e.posting_date <= :end_date OR :end_date IS NULL)
      GROUP BY mapping.id, mapping.to_element_id, mapping_parts.part_of
  )
  SELECT
      target.id AS reporting_element_id,
      target.qname,
      target.name AS reporting_name,
      tt.identifier AS trait,
      target.balance_type,
      MIN(arcs.part_of) AS part_of,
      SUM(arcs.debits) AS total_debits,
      SUM(arcs.credits) AS total_credits,
      SUM(CASE WHEN arcs.part_of IS NULL THEN arcs.debits ELSE 0 END)
          AS counted_debits,
      SUM(CASE WHEN arcs.part_of IS NULL THEN arcs.credits ELSE 0 END)
          AS counted_credits
  FROM arcs
  JOIN elements target ON target.id = arcs.target_id
  LEFT JOIN (
      SELECT et.element_id, t.identifier
      FROM element_traits et
      JOIN traits t ON t.id = et.trait_id
      WHERE et.is_primary = TRUE
        AND t.category = 'elementsOfFinancialStatements'
  ) tt ON tt.element_id = target.id
  GROUP BY target.id, target.qname, target.name, tt.identifier, target.balance_type
  ORDER BY target.qname
"""
).bindparams(landed_entry_bindparam())


def mapping_exists(session: Session, mapping_id: str) -> bool:
  """Whether ``mapping_id`` is one of this graph's chart-of-accounts mapping
  structures; ``get_mapped_trial_balance`` answers no rows for any other id."""
  return (
    session.execute(
      select(Structure.id).where(
        Structure.id == mapping_id, Structure.block_type == "coa_mapping"
      )
    ).first()
    is not None
  )


def get_mapped_trial_balance(
  session: Session,
  mapping_id: str,
  start_date: date | str | None = None,
  end_date: date | str | None = None,
) -> MappedTrialBalanceResponse:
  """Trial balance rolled up to reporting concepts via mapping associations.
  Dates may be `date` objects or ISO strings."""
  result = session.execute(
    _MAPPED_TRIAL_BALANCE_SQL,
    {
      "mapping_id": mapping_id,
      "start_date": start_date,
      "end_date": end_date,
    },
  )

  rows: list[MappedTrialBalanceRow] = []
  # Each account once, at its anchor: a part is already in its anchor's row.
  grand_debits = 0
  grand_credits = 0
  for row in result:
    debits = int(row.total_debits)
    credits = int(row.total_credits)
    grand_debits += int(row.counted_debits)
    grand_credits += int(row.counted_credits)
    rows.append(
      MappedTrialBalanceRow(
        reporting_element_id=row.reporting_element_id,
        qname=row.qname,
        reporting_name=row.reporting_name,
        trait=row.trait,
        balance_type=row.balance_type,
        total_debits=cents_to_dollars(debits),
        total_credits=cents_to_dollars(credits),
        net_balance=cents_to_dollars(debits - credits),
        part_of=row.part_of,
      )
    )

  return MappedTrialBalanceResponse(
    mapping_id=mapping_id,
    rows=rows,
    total_debits=cents_to_dollars(grand_debits),
    total_credits=cents_to_dollars(grand_credits),
  )
