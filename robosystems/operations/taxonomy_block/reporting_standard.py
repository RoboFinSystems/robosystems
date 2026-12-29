"""Handlers for ``taxonomy_type='reporting_standard'`` — library taxonomies.

Library taxonomies are seeded by ``library_creator``; the write handlers here
raise :class:`NotImplementedError`. The envelope mirrors the CoA projection
with ``origin='library'``.
"""

from __future__ import annotations

from sqlalchemy.orm import Session

from robosystems.models.api.taxonomy_block import (
  CreateTaxonomyBlockRequest,
  DeleteTaxonomyBlockRequest,
  TaxonomyBlockEnvelope,
  UpdateTaxonomyBlockRequest,
)
from robosystems.operations.taxonomy_block.envelope import Page, Shape, build

REPORTING_STANDARD_BLOCK_TYPE = "reporting_standard"
DISPLAY_NAME = "Reporting Standard"
DISPLAY_PLURAL = "Reporting Standards"
CATEGORY = "Library"


_ADMIN_ONLY_MESSAGE = (
  "reporting_standard taxonomies are library-origin and cannot be authored "
  "through the public envelope. Library seeding uses the admin-only "
  "robosystems/operations/taxonomy_block/library_creator.py path "
  "(JSON-LD → create_library_taxonomy_elements / create_library_arcs / "
  "create_library_rules)."
)


def create(
  session: Session,
  payload: CreateTaxonomyBlockRequest,
  created_by: str,
) -> str:
  """Intentionally not exposed; admin-only via library_creator."""
  raise NotImplementedError(_ADMIN_ONLY_MESSAGE)


def update(
  session: Session,
  payload: UpdateTaxonomyBlockRequest,
  updated_by: str,
) -> str:
  """Intentionally not exposed; admin-only via library_creator."""
  raise NotImplementedError(_ADMIN_ONLY_MESSAGE)


def delete(
  session: Session,
  payload: DeleteTaxonomyBlockRequest,
  deleted_by: str,
) -> str:
  """Intentionally not exposed; admin-only via library_creator."""
  raise NotImplementedError(_ADMIN_ONLY_MESSAGE)


ENVELOPE_SHAPE = Shape(
  block_type=REPORTING_STANDARD_BLOCK_TYPE,
  display_name=DISPLAY_NAME,
  category=CATEGORY,
)


def build_envelope(
  session: Session, taxonomy_id: str, page: Page | None = None
) -> TaxonomyBlockEnvelope | None:
  """The block's envelope: whole, or the ``page`` asked for."""
  return build(session, taxonomy_id, ENVELOPE_SHAPE, page)
