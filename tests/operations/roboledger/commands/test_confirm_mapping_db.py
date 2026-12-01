"""Confirming a mapping edge, on a real Postgres: a person's confirmation
stamps the edge and clears it from review, in a closed month too; an AI
client cannot confirm."""

from __future__ import annotations

import pytest

from robosystems.models.api.extensions.taxonomies import (
  ConfirmMappingAssociationOperation,
)
from robosystems.models.extensions import Association, Structure, Taxonomy
from robosystems.operations.roboledger.commands._guards import LibraryImmutableError
from robosystems.operations.roboledger.commands.event_handler import (
  ApprovalNotAllowedError,
)
from robosystems.operations.roboledger.commands.taxonomies import (
  AssociationNotFoundError,
  confirm_mapping_association,
)
from tests.closed_books import ext_schema_session, reclassification_books

pytestmark = pytest.mark.unit


@pytest.fixture()
def ext_session():
  yield from ext_schema_session()


@pytest.fixture()
def flagged(ext_session):
  """The card, mapped by the AI at 0.75 and flagged for review, with history
  in a closed month."""
  s = ext_session
  books = reclassification_books(s)
  mapping_taxonomy = Taxonomy(
    name="Mapping", taxonomy_type="mapping", source_taxonomy_id=books["chart"].id
  )
  s.add(mapping_taxonomy)
  s.flush()
  mapping = Structure(
    name="CoA mapping", block_type="coa_mapping", taxonomy_id=mapping_taxonomy.id
  )
  s.add(mapping)
  s.flush()
  arc = Association(
    structure_id=mapping.id,
    from_element_id=books["card"].id,
    to_element_id=books["debt"].id,
    association_type="mapping",
    confidence=0.75,
    suggested_by="ai",
    created_by="usr_ai",
  )
  s.add(arc)
  s.commit()
  return {"mapping": mapping, "arc": arc}


def _confirm(session, flagged, surface="rest", association_id=None):
  return confirm_mapping_association(
    session,
    ConfirmMappingAssociationOperation(
      mapping_id=flagged["mapping"].id,
      association_id=association_id or flagged["arc"].id,
    ),
    created_by="usr_person",
    surface=surface,
  )


def test_a_person_confirms_an_edge_in_a_closed_month(ext_session, flagged):
  confirmed = _confirm(ext_session, flagged)
  ext_session.commit()

  assert confirmed.approved_by == "usr_person"
  assert confirmed.confidence == 0.75
  arc = ext_session.get(Association, flagged["arc"].id)
  assert arc.approved_by == "usr_person"
  assert arc.approved_at is not None
  assert str(arc.to_element_id) == str(flagged["arc"].to_element_id)


def test_an_ai_client_cannot_confirm(ext_session, flagged):
  with pytest.raises(ApprovalNotAllowedError):
    _confirm(ext_session, flagged, surface="mcp")

  assert ext_session.get(Association, flagged["arc"].id).approved_by is None


def test_an_edge_outside_the_mapping_is_not_found(ext_session, flagged):
  with pytest.raises(AssociationNotFoundError):
    _confirm(ext_session, flagged, association_id="assoc_nope")


def test_a_library_edge_cannot_be_confirmed(ext_session, flagged):
  from robosystems.operations.roboledger.commands._guards import _LIBRARY_SEEDER

  ext_session.get(Association, flagged["arc"].id).created_by = _LIBRARY_SEEDER
  ext_session.flush()
  with pytest.raises(LibraryImmutableError):
    _confirm(ext_session, flagged)
