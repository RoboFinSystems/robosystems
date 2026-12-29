"""Create/update/delete Taxonomy Block commands, routed by ``taxonomy_type``.

The authoring gate lives here, at the dispatch chokepoint, so it covers both
the REST operations and the MCP tools. ``TAXONOMY_AUTHORING_ENABLED`` opens
both gated types everywhere; with it off, a graph that holds an investor's
books and no ledger may still author a ``custom_ontology``.
"""

from __future__ import annotations

from sqlalchemy.orm import Session

from robosystems.config import env
from robosystems.models.api.taxonomy_block import (
  CreateTaxonomyBlockRequest,
  DeleteTaxonomyBlockRequest,
  DeleteTaxonomyBlockResponse,
  TaxonomyBlockEnvelope,
  UpdateTaxonomyBlockRequest,
)
from robosystems.operations.taxonomy_block import registry as registry_module

# Framework-shaped block types: authoring these creates tenant-owned taxonomy
# content that anchors into the library and must survive future library
# evolution. chart_of_accounts is the core product path and is never gated;
# schedule is closing-book machinery; reporting_standard is read-only.
GATED_TAXONOMY_TYPES = frozenset({"reporting_extension", "custom_ontology"})

# An investor's own framework is a custom_ontology. On a graph with no ledger
# it has nothing to anchor into, so it is allowed there whatever the flag says.
_INVESTOR_FRAMEWORK_TYPE = "custom_ontology"


class TaxonomyAuthoringDisabledError(PermissionError):
  """Framework authoring is disabled in this environment.

  Raised on create/update of a gated taxonomy type when
  ``TAXONOMY_AUTHORING_ENABLED`` is off. Delete is deliberately not
  gated — removing gated content must always be possible.
  """


def _graph_extensions(graph_id: str) -> tuple[str, ...]:
  """The extensions provisioned on a graph; empty for a graph that does not
  exist. A database failure is raised, never read as a refusal."""
  from robosystems.database import SessionFactory
  from robosystems.models.core import Graph

  session = SessionFactory()
  try:
    graph = Graph.get_by_id(graph_id, session)
    return tuple(graph.schema_extensions or []) if graph is not None else ()
  finally:
    session.close()


def _is_investor_only_graph(graph_id: str | None) -> bool:
  if not graph_id:
    return False
  extensions = _graph_extensions(graph_id)
  return "roboinvestor" in extensions and "roboledger" not in extensions


def _check_authoring_enabled(taxonomy_type: str, graph_id: str | None = None) -> None:
  if taxonomy_type not in GATED_TAXONOMY_TYPES or env.TAXONOMY_AUTHORING_ENABLED:
    return
  if taxonomy_type == _INVESTOR_FRAMEWORK_TYPE and _is_investor_only_graph(graph_id):
    return
  raise TaxonomyAuthoringDisabledError(
    f"authoring {taxonomy_type!r} taxonomy blocks is disabled in this "
    f"environment (TAXONOMY_AUTHORING_ENABLED is off)"
  )


def _get_entry_or_422(taxonomy_type: str):
  """Registry lookup with ``KeyError → ValueError`` for uniform 422 mapping."""
  try:
    return registry_module.get(taxonomy_type)
  except KeyError as exc:
    raise ValueError(str(exc)) from exc


def create_taxonomy_block(
  session: Session,
  body: CreateTaxonomyBlockRequest,
  created_by: str,
  graph_id: str | None = None,
) -> TaxonomyBlockEnvelope:
  """Create a taxonomy block and return its full envelope.

  Unknown types raise :class:`ValueError`. ``graph_id`` lets the authoring
  gate see which graph it is deciding for; without it only the flag counts.
  """
  from robosystems.operations.roboledger.commands.received_vocabulary import (
    RECEIVED_TAXONOMY_KEY,
  )

  if isinstance(body.metadata, dict) and RECEIVED_TAXONOMY_KEY in body.metadata:
    # The importer finds the vocabulary it writes by this key; a block that
    # carried it would be taken for that vocabulary.
    raise ValueError(
      f"metadata key {RECEIVED_TAXONOMY_KEY!r} marks the vocabulary this "
      "graph's received reports are written to; a taxonomy block cannot "
      "carry it."
    )

  entry = _get_entry_or_422(body.taxonomy_type)
  _check_authoring_enabled(body.taxonomy_type, graph_id)
  taxonomy_id = entry.dispatch_create(session, body, created_by)

  envelope = entry.dispatch_build_envelope(session, taxonomy_id)
  if envelope is None:
    raise RuntimeError(
      f"dispatch_build_envelope returned None for freshly-created "
      f"{body.taxonomy_type} block {taxonomy_id}"
    )
  return envelope


def update_taxonomy_block(
  session: Session,
  body: UpdateTaxonomyBlockRequest,
  created_by: str,
  graph_id: str | None = None,
) -> TaxonomyBlockEnvelope:
  """Mutate a taxonomy block and return the refreshed envelope.

  Dispatches on the stored row's ``taxonomy_type``; immutable types raise
  :class:`NotImplementedError`.
  """
  from robosystems.models.extensions import Taxonomy
  from robosystems.operations.locking import lock_by_id

  # One update per taxonomy at a time: the apply steps delete-then-recreate
  # and check-then-insert, which race under READ COMMITTED.
  taxonomy = lock_by_id(
    session,
    Taxonomy,
    body.taxonomy_id,
    detail=f"taxonomy {body.taxonomy_id!r} is being updated by another request",
  )
  if taxonomy is None:
    raise ValueError(f"taxonomy_id {body.taxonomy_id!r} not found")
  if taxonomy.is_locked:
    raise ValueError(f"taxonomy {body.taxonomy_id!r} is locked and cannot be updated.")
  from robosystems.operations.roboledger.commands.received_vocabulary import (
    is_received_vocabulary,
  )

  if is_received_vocabulary(taxonomy):
    raise ValueError(
      f"taxonomy {body.taxonomy_id!r} holds what this graph's received reports "
      "brought. It changes when a report is loaded, replaced or deleted, and "
      "cannot be updated by hand."
    )

  entry = _get_entry_or_422(taxonomy.taxonomy_type)
  _check_authoring_enabled(taxonomy.taxonomy_type, graph_id)
  taxonomy_id = entry.dispatch_update(session, body, created_by)

  envelope = entry.dispatch_build_envelope(session, taxonomy_id)
  if envelope is None:
    raise RuntimeError(
      f"dispatch_build_envelope returned None for just-updated "
      f"{taxonomy.taxonomy_type} block {taxonomy_id}"
    )
  return envelope


def delete_taxonomy_block(
  session: Session,
  body: DeleteTaxonomyBlockRequest,
  created_by: str,
) -> DeleteTaxonomyBlockResponse:
  """Delete a taxonomy block and return a thin confirmation response."""
  from robosystems.models.extensions import Taxonomy

  taxonomy = session.get(Taxonomy, body.taxonomy_id)
  if taxonomy is None:
    raise ValueError(f"taxonomy_id {body.taxonomy_id!r} not found")
  from robosystems.operations.roboledger.commands.received_vocabulary import (
    is_received_vocabulary,
  )

  if is_received_vocabulary(taxonomy):
    # Its reports would be left naming sections and concepts that are gone.
    raise ValueError(
      f"taxonomy {body.taxonomy_id!r} holds what this graph's received reports "
      "brought, and cannot be deleted. Delete the reports; each takes what it "
      "brought with it."
    )

  entry = _get_entry_or_422(taxonomy.taxonomy_type)
  captured_name = taxonomy.name
  result = entry.dispatch_delete(session, body, created_by)
  facts_deleted = int(result) if isinstance(result, int) else 0

  return DeleteTaxonomyBlockResponse(
    taxonomy_id=body.taxonomy_id,
    name=captured_name,
    facts_deleted=facts_deleted,
    cascade_applied=body.cascade_facts,
  )


__all__ = [
  "GATED_TAXONOMY_TYPES",
  "TaxonomyAuthoringDisabledError",
  "create_taxonomy_block",
  "delete_taxonomy_block",
  "update_taxonomy_block",
]
