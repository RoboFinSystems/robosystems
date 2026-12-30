"""Taxonomy Block GraphQL resolver: cross-domain, always composed, read-only.

Same session model as the Information Block resolver.
"""

from __future__ import annotations

import strawberry
from strawberry.types import Info

from robosystems.db.extensions import LIBRARY_GRAPH_ID
from robosystems.graphql.context import GraphQLContext, require_graph_id
from robosystems.graphql.resolvers._common import (
  open_library_session as _open_session,
)
from robosystems.graphql.resolvers._common import (
  resolve_pagination as _resolve_pagination,
)
from robosystems.graphql.resolvers._common import selects
from robosystems.graphql.types.taxonomy_block import (
  TaxonomyBlock,
  TaxonomyBlockSummary,
)
from robosystems.operations.taxonomy_block.envelope import PAGE_MAX, SECTIONS
from robosystems.operations.taxonomy_block.reads import (
  get_taxonomy_block,
  list_taxonomy_blocks,
)


def _asked_sections(info: Info[GraphQLContext, None]) -> frozenset[str]:
  """The sections of a block the query selects, through any fragment."""
  return frozenset(name for name in SECTIONS if selects(info, name))


_COUNT_FIELDS = {
  "elementCount": "element_count",
  "structureCount": "structure_count",
  "associationCount": "association_count",
  "ruleCount": "rule_count",
}


def _asked_counts(info: Info[GraphQLContext, None]) -> frozenset[str]:
  """The counts the query selects: a count is a read of its own."""
  return frozenset(
    count for field, count in _COUNT_FIELDS.items() if selects(info, field)
  )


@strawberry.type
class TaxonomyBlockQuery:
  """Query root for the Taxonomy Block read surface.

  Both fields open a library-session so they work on the library
  sentinel AND on per-graph tenant endpoints. On a tenant graph_id the
  session's `search_path` includes the tenant schema, so
  tenant-created blocks surface alongside chained library rows. On the
  library sentinel, only block types with `surfaces_in_library=True`
  appear — today that's just `reporting_standard`.
  """

  @strawberry.field
  def taxonomy_block(
    self,
    info: Info[GraphQLContext, None],
    id: strawberry.ID,
    limit: int | None = None,
    offset: int | None = None,
  ) -> TaxonomyBlock | None:
    """Fetch a single Taxonomy Block envelope by id, a page at a time.

    `limit` and `offset` cut each of `elements`, `structures`, `associations`
    and `rules` that the query selects; a section it does not select is not
    read. With no `limit`, each selected section returns its first 1000 rows.
    `elementCount`, `structureCount`, `associationCount` and `ruleCount` are
    the whole block's, so a section with more rows than came back has another
    page at `offset` + `limit`. Each count is counted only when selected, and
    a page costs its own rows and those before it: on a very large block,
    select the counts once and not on every page.

    Args:
      id: The taxonomy block's id, which is its taxonomy's id.
    """
    limit, offset = _resolve_pagination(limit, offset, default_limit=PAGE_MAX)
    sections = _asked_sections(info)
    counts = _asked_counts(info)
    with _open_session(info) as session:
      envelope = get_taxonomy_block(
        session,
        str(id),
        sections=sections,
        limit=limit,
        offset=offset,
        counts=counts,
      )
      return TaxonomyBlock.from_pydantic(envelope) if envelope else None

  @strawberry.field
  def taxonomy_blocks(
    self,
    info: Info[GraphQLContext, None],
    taxonomy_type: str | None = None,
    parent_taxonomy_id: strawberry.ID | None = None,
    category: str | None = None,
    limit: int | None = None,
    offset: int | None = None,
  ) -> list[TaxonomyBlockSummary]:
    """List Taxonomy Blocks with optional filters: each block's header and
    counts. Read one block's rows with `taxonomyBlock`.

    `taxonomyType` narrows to one registered type (e.g.
    `'chart_of_accounts'`). `parentTaxonomyId` narrows to extensions
    of a specific library taxonomy. `category` filters on the registry
    entry's category label (`'Chart'`, `'Reporting'`, `'Library'`,
    `'Custom'`, `'Close'`). Filters combine as AND.

    Args:
      taxonomy_type: Filter to one registered type, e.g. `chart_of_accounts`.
      parent_taxonomy_id: Filter to extensions of a specific library taxonomy.
      category: Filter on the registry entry's category label: `Chart`, `Reporting`,
        `Library`, `Custom` or `Close`.
    """
    limit, offset = _resolve_pagination(limit, offset, default_limit=50)
    graph_id = require_graph_id(info)
    counts = _asked_counts(info)
    with _open_session(info) as session:
      rows = list_taxonomy_blocks(
        session,
        taxonomy_type=taxonomy_type,
        parent_taxonomy_id=str(parent_taxonomy_id)
        if parent_taxonomy_id is not None
        else None,
        category=category,
        limit=limit,
        offset=offset,
        library_sentinel=(graph_id == LIBRARY_GRAPH_ID),
        counts=counts,
      )
      return [TaxonomyBlockSummary.from_pydantic(r) for r in rows]


__all__ = [
  "TaxonomyBlockQuery",
]
