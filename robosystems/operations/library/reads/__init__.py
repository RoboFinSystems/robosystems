"""Library reads — query the public-schema taxonomy library.

Pure functions that take an open SQLAlchemy `Session` bound to the
`public` schema and return Pydantic response models (or `None`).
Callers own the session lifetime.
"""

from __future__ import annotations

from robosystems.operations.library.reads.elements import (
  ElementTreeTooLargeError,
  efs_trait_by_element,
  get_element,
  get_element_arcs,
  get_element_by_qname,
  get_element_equivalents,
  get_element_traits,
  get_element_tree,
  liquidity_by_element,
  list_elements,
  primary_trait_by_element,
  search_elements,
)
from robosystems.operations.library.reads.structures import (
  get_structure,
  list_structures,
)
from robosystems.operations.library.reads.taxonomies import (
  count_taxonomy_arcs,
  get_taxonomy,
  list_taxonomies,
  list_taxonomy_arcs,
)

__all__ = [
  "ElementTreeTooLargeError",
  "count_taxonomy_arcs",
  "efs_trait_by_element",
  "get_element",
  "get_element_arcs",
  "get_element_by_qname",
  "get_element_equivalents",
  "get_element_traits",
  "get_element_tree",
  "get_structure",
  "get_taxonomy",
  "liquidity_by_element",
  "list_elements",
  "list_structures",
  "list_taxonomies",
  "list_taxonomy_arcs",
  "primary_trait_by_element",
  "search_elements",
]
