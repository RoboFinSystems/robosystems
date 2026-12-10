"""Tests for the TAXONOMY_AUTHORING_ENABLED environment gate.

The gate lives at the taxonomy-block command dispatch chokepoint so one
check covers both the REST operations and the auto-generated MCP tools.
Gated types: ``reporting_extension`` + ``custom_ontology`` (framework
authoring). ``chart_of_accounts`` is never gated (core product path) and
delete stays open (content removal reduces liability). With the flag off, a
graph that carries ``roboinvestor`` and no ledger may still author a
``custom_ontology``: an investor's own framework.
"""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

from robosystems.operations.taxonomy_block import commands as commands_mod
from robosystems.operations.taxonomy_block.commands import (
  GATED_TAXONOMY_TYPES,
  TaxonomyAuthoringDisabledError,
  create_taxonomy_block,
  delete_taxonomy_block,
  update_taxonomy_block,
)

FLAG = "robosystems.config.env.TAXONOMY_AUTHORING_ENABLED"
EXTENSIONS = "robosystems.operations.taxonomy_block.commands._graph_extensions"


def _entry() -> MagicMock:
  entry = MagicMock()
  entry.dispatch_create.return_value = "tax_new"
  entry.dispatch_update.return_value = "tax_upd"
  entry.dispatch_delete.return_value = 0
  entry.dispatch_build_envelope.return_value = MagicMock()
  return entry


def _create_body(taxonomy_type: str) -> MagicMock:
  body = MagicMock()
  body.taxonomy_type = taxonomy_type
  return body


def _taxonomy(taxonomy_type: str) -> MagicMock:
  taxonomy = MagicMock()
  taxonomy.taxonomy_type = taxonomy_type
  taxonomy.name = "Tenant Framework"
  taxonomy.is_locked = False
  return taxonomy


class TestGateScope:
  def test_gated_set_is_exactly_the_framework_types(self) -> None:
    assert {"reporting_extension", "custom_ontology"} == GATED_TAXONOMY_TYPES


class TestFlagOff:
  @pytest.mark.parametrize("taxonomy_type", sorted(GATED_TAXONOMY_TYPES))
  def test_create_gated_type_raises_before_dispatch(
    self, monkeypatch: pytest.MonkeyPatch, taxonomy_type: str
  ) -> None:
    monkeypatch.setattr(FLAG, False)
    entry = _entry()
    with patch.object(commands_mod.registry_module, "get", return_value=entry):
      with pytest.raises(TaxonomyAuthoringDisabledError, match=taxonomy_type):
        create_taxonomy_block(MagicMock(), _create_body(taxonomy_type), "usr_1")
    entry.dispatch_create.assert_not_called()

  @pytest.mark.parametrize("taxonomy_type", sorted(GATED_TAXONOMY_TYPES))
  def test_update_gated_type_raises_before_dispatch(
    self, monkeypatch: pytest.MonkeyPatch, taxonomy_type: str
  ) -> None:
    monkeypatch.setattr(FLAG, False)
    entry = _entry()
    session = MagicMock()
    session.get.return_value = _taxonomy(taxonomy_type)
    body = MagicMock()
    body.taxonomy_id = "tax_1"
    with patch.object(commands_mod.registry_module, "get", return_value=entry):
      with pytest.raises(TaxonomyAuthoringDisabledError):
        update_taxonomy_block(session, body, "usr_1")
    entry.dispatch_update.assert_not_called()

  def test_create_chart_of_accounts_still_dispatches(
    self, monkeypatch: pytest.MonkeyPatch
  ) -> None:
    monkeypatch.setattr(FLAG, False)
    entry = _entry()
    with patch.object(commands_mod.registry_module, "get", return_value=entry):
      envelope = create_taxonomy_block(
        MagicMock(), _create_body("chart_of_accounts"), "usr_1"
      )
    entry.dispatch_create.assert_called_once()
    assert envelope is entry.dispatch_build_envelope.return_value

  def test_delete_gated_type_still_dispatches(
    self, monkeypatch: pytest.MonkeyPatch
  ) -> None:
    monkeypatch.setattr(FLAG, False)
    entry = _entry()
    session = MagicMock()
    session.get.return_value = _taxonomy("reporting_extension")
    body = MagicMock()
    body.taxonomy_id = "tax_1"
    body.cascade_facts = False
    with patch.object(commands_mod.registry_module, "get", return_value=entry):
      response = delete_taxonomy_block(session, body, "usr_1")
    entry.dispatch_delete.assert_called_once()
    assert response.taxonomy_id == "tax_1"


class TestInvestorGraphWithFlagOff:
  """The flag stays off; the graph decides for ``custom_ontology`` alone."""

  def _create(self, taxonomy_type: str, extensions: tuple[str, ...]) -> MagicMock:
    entry = _entry()
    with (
      patch.object(commands_mod.registry_module, "get", return_value=entry),
      patch(EXTENSIONS, return_value=extensions),
    ):
      create_taxonomy_block(
        MagicMock(), _create_body(taxonomy_type), "usr_1", graph_id="kg1"
      )
    return entry

  def test_investor_graph_creates_its_own_framework(
    self, monkeypatch: pytest.MonkeyPatch
  ) -> None:
    monkeypatch.setattr(FLAG, False)
    entry = self._create("custom_ontology", ("roboinvestor",))
    entry.dispatch_create.assert_called_once()

  def test_investor_graph_updates_its_own_framework(
    self, monkeypatch: pytest.MonkeyPatch
  ) -> None:
    monkeypatch.setattr(FLAG, False)
    entry = _entry()
    session = MagicMock()
    session.get.return_value = _taxonomy("custom_ontology")
    body = MagicMock()
    body.taxonomy_id = "tax_1"
    with (
      patch.object(commands_mod.registry_module, "get", return_value=entry),
      patch(EXTENSIONS, return_value=("roboinvestor",)),
    ):
      update_taxonomy_block(session, body, "usr_1", graph_id="kg1")
    entry.dispatch_update.assert_called_once()

  @pytest.mark.parametrize(
    "extensions",
    [("roboledger",), ("roboledger", "roboinvestor"), ()],
    ids=["ledger", "ledger-and-investor", "unreadable-graph"],
  )
  def test_any_other_graph_is_still_refused(
    self, monkeypatch: pytest.MonkeyPatch, extensions: tuple[str, ...]
  ) -> None:
    monkeypatch.setattr(FLAG, False)
    with pytest.raises(TaxonomyAuthoringDisabledError):
      self._create("custom_ontology", extensions)

  def test_a_reporting_extension_is_still_refused_on_an_investor_graph(
    self, monkeypatch: pytest.MonkeyPatch
  ) -> None:
    monkeypatch.setattr(FLAG, False)
    with pytest.raises(TaxonomyAuthoringDisabledError):
      self._create("reporting_extension", ("roboinvestor",))

  def test_without_a_graph_only_the_flag_counts(
    self, monkeypatch: pytest.MonkeyPatch
  ) -> None:
    monkeypatch.setattr(FLAG, False)
    entry = _entry()
    with (
      patch.object(commands_mod.registry_module, "get", return_value=entry),
      patch(EXTENSIONS, return_value=("roboinvestor",)) as extensions,
    ):
      with pytest.raises(TaxonomyAuthoringDisabledError):
        create_taxonomy_block(MagicMock(), _create_body("custom_ontology"), "usr_1")
    extensions.assert_not_called()

  def test_the_graph_is_not_read_when_the_flag_is_on(
    self, monkeypatch: pytest.MonkeyPatch
  ) -> None:
    monkeypatch.setattr(FLAG, True)
    entry = _entry()
    with (
      patch.object(commands_mod.registry_module, "get", return_value=entry),
      patch(EXTENSIONS) as extensions,
    ):
      create_taxonomy_block(
        MagicMock(), _create_body("custom_ontology"), "usr_1", graph_id="kg1"
      )
    extensions.assert_not_called()


class TestFlagOn:
  @pytest.mark.parametrize("taxonomy_type", sorted(GATED_TAXONOMY_TYPES))
  def test_create_gated_type_dispatches(
    self, monkeypatch: pytest.MonkeyPatch, taxonomy_type: str
  ) -> None:
    monkeypatch.setattr(FLAG, True)
    entry = _entry()
    with patch.object(commands_mod.registry_module, "get", return_value=entry):
      envelope = create_taxonomy_block(
        MagicMock(), _create_body(taxonomy_type), "usr_1"
      )
    entry.dispatch_create.assert_called_once()
    assert envelope is entry.dispatch_build_envelope.return_value


class TestErrorMapWiring:
  def test_create_and_update_specs_map_disabled_to_403(self) -> None:
    # Importing the package is what registers roboledger's specs; each
    # operation module owns a registrar of its own, so the specs are
    # collected across all of them rather than read off a single one.
    from robosystems.middleware.extensions import OperationRegistrar
    from robosystems.routers.extensions.roboledger import operations as ops

    assert ops.router.routes
    specs = {
      spec.name: spec
      for _reg, spec in OperationRegistrar.specs_for_extension("roboledger")
    }
    for name in ("create-taxonomy-block", "update-taxonomy-block"):
      assert specs[name].error_map.get(TaxonomyAuthoringDisabledError) == 403
      # The gate decides per graph, so the command is handed the graph.
      assert specs[name].requires_graph_id
    assert (
      TaxonomyAuthoringDisabledError not in specs["delete-taxonomy-block"].error_map
    )
