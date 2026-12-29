"""Handlers for ``taxonomy_type='schedule'`` — container for Schedule info blocks.

A name-and-description grouping container; the Schedule Information Blocks
link to it via ``structures.taxonomy_id``. Any atoms in the envelope are
ignored.
"""

from __future__ import annotations

from sqlalchemy.orm import Session

from robosystems.models.api.taxonomy_block import (
  CreateTaxonomyBlockRequest,
  DeleteTaxonomyBlockRequest,
  TaxonomyBlockEnvelope,
  UpdateTaxonomyBlockRequest,
)
from robosystems.models.extensions import Taxonomy
from robosystems.operations.taxonomy_block.envelope import Page, Shape, build

SCHEDULE_BLOCK_TYPE = "schedule"
SCHEDULE_DISPLAY_NAME = "Schedule Container"
SCHEDULE_DISPLAY_PLURAL = "Schedule Containers"
SCHEDULE_CATEGORY = "Close"


def create(
  session: Session,
  payload: CreateTaxonomyBlockRequest,
  created_by: str,
) -> str:
  if payload.taxonomy_type != SCHEDULE_BLOCK_TYPE:
    raise ValueError(
      f"schedule container handler received payload with taxonomy_type="
      f"{payload.taxonomy_type!r}"
    )
  taxonomy = Taxonomy(
    name=payload.name,
    description=payload.description,
    taxonomy_type=SCHEDULE_BLOCK_TYPE,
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
  return taxonomy.id


_ADMIN_ONLY_MESSAGE = (
  "Schedule-container update/delete are not exposed. Change the Schedule "
  "Information Blocks it groups through that surface instead."
)


def update(
  session: Session,
  payload: UpdateTaxonomyBlockRequest,
  updated_by: str,
) -> str:
  """Intentionally not exposed."""
  raise NotImplementedError(_ADMIN_ONLY_MESSAGE)


def delete(
  session: Session,
  payload: DeleteTaxonomyBlockRequest,
  deleted_by: str,
) -> str:
  """Intentionally not exposed."""
  raise NotImplementedError(_ADMIN_ONLY_MESSAGE)


ENVELOPE_SHAPE = Shape(
  block_type=SCHEDULE_BLOCK_TYPE,
  display_name=SCHEDULE_DISPLAY_NAME,
  category=SCHEDULE_CATEGORY,
  sections=False,
)


def build_envelope(
  session: Session, taxonomy_id: str, page: Page | None = None
) -> TaxonomyBlockEnvelope | None:
  """The block's envelope: whole, or the ``page`` asked for."""
  return build(session, taxonomy_id, ENVELOPE_SHAPE, page)
