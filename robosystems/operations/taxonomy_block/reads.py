"""Read operations for Taxonomy Blocks: one block a page at a time, and the
list of blocks as summaries.

Rows whose ``taxonomy_type`` isn't registered (notably ``'mapping'``) have no
envelope and surface as ``None``.
"""

from __future__ import annotations

from collections.abc import Collection

from sqlalchemy import select
from sqlalchemy.orm import Session

from robosystems.models.api.taxonomy_block import (
  TaxonomyBlockEnvelope,
  TaxonomyBlockSummary,
)
from robosystems.models.extensions import Taxonomy
from robosystems.operations.taxonomy_block import registry as registry_module
from robosystems.operations.taxonomy_block.envelope import (
  COUNTS,
  PAGE_MAX,
  page_of,
  summarize,
)


def get_taxonomy_block(
  session: Session,
  taxonomy_id: str,
  *,
  sections: Collection[str] | None = None,
  limit: int = PAGE_MAX,
  offset: int = 0,
  counts: Collection[str] | None = None,
) -> TaxonomyBlockEnvelope | None:
  """Fetch one taxonomy block by id, dispatching via its ``taxonomy_type``.

  Reads ``limit`` rows from ``offset`` of each of ``sections`` (all four when
  omitted). The envelope's counts are the whole block's; ``counts`` names the
  ones to count (all four when omitted), and one left out is 0. A page out of
  range raises :class:`ValueError`.

  Returns ``None`` when the taxonomy doesn't exist or its type isn't
  registered — callers map that to a GraphQL null / REST 404.
  """
  page = page_of(sections, limit=limit, offset=offset, counts=counts)
  taxonomy = session.get(Taxonomy, taxonomy_id)
  if taxonomy is None:
    return None
  try:
    entry = registry_module.get(taxonomy.taxonomy_type)
  except KeyError:
    return None
  return entry.dispatch_build_envelope(session, taxonomy_id, page)


def list_taxonomy_blocks(
  session: Session,
  *,
  taxonomy_type: str | None = None,
  parent_taxonomy_id: str | None = None,
  category: str | None = None,
  limit: int = 50,
  offset: int = 0,
  library_sentinel: bool = False,
  counts: Collection[str] = COUNTS,
) -> list[TaxonomyBlockSummary]:
  """List taxonomy blocks with optional filters + pagination: each block's
  header and the ``counts`` asked for (all four by default), with none of its
  rows read.

  ``library_sentinel`` (the ``library`` graph) restricts results to types
  with ``surfaces_in_library``. An unregistered ``taxonomy_type`` raises
  :class:`ValueError`.
  """
  if taxonomy_type is not None:
    try:
      entry = registry_module.get(taxonomy_type)
    except KeyError as exc:
      raise ValueError(str(exc)) from exc
    if library_sentinel and not entry.surfaces_in_library:
      return []
    if category is not None and entry.category != category:
      return []
    candidate_ids: list[str] = [entry.id]
  else:
    entries = registry_module.list_registered()
    if library_sentinel:
      entries = [e for e in entries if e.surfaces_in_library]
    if category is not None:
      entries = [e for e in entries if e.category == category]
    candidate_ids = [e.id for e in entries]

  if not candidate_ids:
    return []

  # Tenant-authored blocks first, so library rows don't swamp the page.
  query = (
    select(Taxonomy)
    .where(Taxonomy.taxonomy_type.in_(candidate_ids))
    .where(Taxonomy.is_active.is_(True))
    .order_by(
      (Taxonomy.created_by == "library-seeder").asc(),
      Taxonomy.taxonomy_type,
      Taxonomy.name,
      Taxonomy.id,
    )
    .limit(limit)
    .offset(offset)
  )
  if parent_taxonomy_id is not None:
    query = query.where(Taxonomy.parent_taxonomy_id == parent_taxonomy_id)

  rows = session.execute(query).scalars().all()

  summaries: list[TaxonomyBlockSummary] = []
  for taxonomy in rows:
    try:
      entry = registry_module.get(taxonomy.taxonomy_type)
    except KeyError:
      continue
    summaries.append(summarize(session, taxonomy, entry.envelope_shape, counts))
  return summaries


__all__ = [
  "get_taxonomy_block",
  "list_taxonomy_blocks",
]
