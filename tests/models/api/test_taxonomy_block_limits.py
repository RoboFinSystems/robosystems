"""The list limits on `update-taxonomy-block`, the same as the create request's."""

import pytest
from pydantic import ValidationError

from robosystems.models.api.taxonomy_block import (
  CreateTaxonomyBlockRequest,
  UpdateTaxonomyBlockRequest,
)

pytestmark = pytest.mark.unit

LIMITS = {
  "elements_to_add": 5000,
  "elements_to_update": 5000,
  "elements_to_remove": 5000,
  "structures_to_add": 100,
  "structures_to_update": 100,
  "structures_to_remove": 100,
  "associations_to_add": 20000,
  "associations_to_remove": 20000,
  "rules_to_add": 500,
  "rules_to_remove": 500,
}
REMOVALS = sorted(name for name in LIMITS if name.endswith("_to_remove"))


def _max_items(model, field: str) -> int | None:
  return model.model_json_schema()["properties"][field].get("maxItems")


@pytest.mark.parametrize("field", sorted(LIMITS))
def test_every_list_states_its_limit_in_the_schema(field):
  assert _max_items(UpdateTaxonomyBlockRequest, field) == LIMITS[field]


@pytest.mark.parametrize(
  ("created", "updated"),
  [
    ("elements", "elements_to_add"),
    ("structures", "structures_to_add"),
    ("associations", "associations_to_add"),
    ("rules", "rules_to_add"),
  ],
)
def test_an_update_adds_no_more_than_a_create_holds(created, updated):
  assert _max_items(UpdateTaxonomyBlockRequest, updated) == _max_items(
    CreateTaxonomyBlockRequest, created
  )


@pytest.mark.parametrize("field", REMOVALS)
def test_a_list_at_its_limit_is_taken(field):
  ids = [f"id_{n}" for n in range(LIMITS[field])]
  request = UpdateTaxonomyBlockRequest(taxonomy_id="tax_1", **{field: ids})
  assert len(getattr(request, field)) == LIMITS[field]


@pytest.mark.parametrize("field", REMOVALS)
def test_a_list_past_its_limit_is_refused(field):
  ids = [f"id_{n}" for n in range(LIMITS[field] + 1)]
  with pytest.raises(ValidationError) as refused:
    UpdateTaxonomyBlockRequest(taxonomy_id="tax_1", **{field: ids})
  assert [error["type"] for error in refused.value.errors()] == ["too_long"]


def test_too_many_sections_to_add_are_refused():
  sections = [{"name": f"Section {n}", "block_type": "custom"} for n in range(101)]
  with pytest.raises(ValidationError) as refused:
    UpdateTaxonomyBlockRequest(taxonomy_id="tax_1", structures_to_add=sections)
  assert [error["type"] for error in refused.value.errors()] == ["too_long"]


def test_a_request_built_unvalidated_is_not_bounded():
  # The importer removes a legacy report's sections this way: one report can
  # bring more sections than a public request may name.
  ids = [f"str_{n}" for n in range(250)]
  request = UpdateTaxonomyBlockRequest.model_construct(
    taxonomy_id="tax_1", structures_to_remove=ids
  )
  assert request.structures_to_remove == ids
  assert request.elements_to_add == []
