"""Tests for the extensions feature gate.

Covers `require_graph_extension` and `load_graph_metadata` in
`robosystems/middleware/extensions.py`. Locks in the auth-layer
contract that lets command writes never land on:

- graphs whose `schema_extensions` doesn't list the required extension
- repository graphs (shared repos like SEC) — ingestion pipelines are
  the only legitimate write path there

Missing graph rows surface as 403 (not 404) to preserve the
enumeration-safe posture already used in `check_graph_access`.
"""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest
from fastapi import HTTPException

from robosystems.middleware.extensions import (
  GraphExtensionContext,
  load_graph_metadata,
  require_graph_extension,
)

MODULE = "robosystems.middleware.extensions"
GRAPH_ID = "kg01234567890abcdef"


def _run(dep, graph_id: str, session: MagicMock) -> GraphExtensionContext:
  """Call the dependency with `session` standing in for the short-lived
  session it opens for itself."""
  with patch("robosystems.database.SessionFactory", return_value=session):
    return dep(graph_id=graph_id)


def _graph(
  *,
  graph_type: str = "entity",
  schema_extensions: list[str] | None = None,
  is_repository: bool = False,
) -> MagicMock:
  """Build a stub Graph row with just the fields the gate reads."""
  stub = MagicMock()
  stub.graph_type = graph_type
  stub.schema_extensions = schema_extensions if schema_extensions is not None else []
  stub.is_repository = is_repository
  return stub


# ---------------------------------------------------------------------------
# load_graph_metadata
# ---------------------------------------------------------------------------


class TestLoadGraphMetadata:
  def test_entity_graph_returns_context(self) -> None:
    session = MagicMock()
    with patch(
      f"{MODULE}.Graph.get_by_id",
      return_value=_graph(
        graph_type="entity",
        schema_extensions=["roboledger", "roboinvestor"],
      ),
    ) as mock_get:
      meta = load_graph_metadata(GRAPH_ID, session)

    mock_get.assert_called_once_with(GRAPH_ID, session)
    assert meta.graph_type == "entity"
    assert meta.schema_extensions == ("roboledger", "roboinvestor")
    assert meta.is_repository is False

  def test_repository_graph_flags_is_repository(self) -> None:
    with patch(
      f"{MODULE}.Graph.get_by_id",
      return_value=_graph(
        graph_type="repository",
        schema_extensions=["roboledger"],
        is_repository=True,
      ),
    ):
      meta = load_graph_metadata("sec", MagicMock())

    assert meta.is_repository is True
    assert meta.graph_type == "repository"

  def test_generic_graph_has_empty_extensions(self) -> None:
    with patch(
      f"{MODULE}.Graph.get_by_id",
      return_value=_graph(graph_type="generic", schema_extensions=[]),
    ):
      meta = load_graph_metadata(GRAPH_ID, MagicMock())

    assert meta.graph_type == "generic"
    assert meta.schema_extensions == ()

  def test_missing_graph_raises_403_not_404(self) -> None:
    """Enumeration-safe: never leak "graph exists but you can't see it"
    vs. "graph doesn't exist" — both are 403."""
    with patch(f"{MODULE}.Graph.get_by_id", return_value=None):
      with pytest.raises(HTTPException) as exc_info:
        load_graph_metadata("kgdoesnotexist00", MagicMock())

    assert exc_info.value.status_code == 403
    assert "Access denied" in str(exc_info.value.detail)

  def test_none_schema_extensions_normalized_to_empty_tuple(self) -> None:
    """Legacy rows may store None; callers should always see a tuple."""
    graph = _graph(graph_type="entity")
    graph.schema_extensions = None
    with patch(f"{MODULE}.Graph.get_by_id", return_value=graph):
      meta = load_graph_metadata(GRAPH_ID, MagicMock())

    assert meta.schema_extensions == ()


# ---------------------------------------------------------------------------
# require_graph_extension
# ---------------------------------------------------------------------------


class TestRequireGraphExtension:
  def _call_dep(self, extension: str, graph: MagicMock | None) -> GraphExtensionContext:
    """Invoke the inner dependency with mocks for session + graph loader.

    The lifecycle/subscription gate the dependency runs last is bypassed here
    (it has its own tests in tests/middleware/billing/test_enforcement.py);
    `TestRequireGraphExtensionLifecycle` covers the wiring."""
    session = MagicMock()
    dep = require_graph_extension(extension)
    with (
      patch(f"{MODULE}.Graph.get_by_id", return_value=graph),
      patch(f"{MODULE}.require_graph_access", return_value=None),
    ):
      return _run(dep, GRAPH_ID, session)

  def test_passes_on_entity_graph_with_extension(self) -> None:
    meta = self._call_dep(
      "roboledger",
      _graph(graph_type="entity", schema_extensions=["roboledger"]),
    )
    assert meta.graph_type == "entity"
    assert "roboledger" in meta.schema_extensions

  def test_any_one_of_several_extensions_is_enough(self) -> None:
    session = MagicMock()
    dep = require_graph_extension("roboledger", "roboinvestor")
    with (
      patch(
        f"{MODULE}.Graph.get_by_id",
        return_value=_graph(graph_type="entity", schema_extensions=["roboinvestor"]),
      ),
      patch(f"{MODULE}.require_graph_access", return_value=None),
    ):
      meta = _run(dep, GRAPH_ID, session)
    assert meta.schema_extensions == ("roboinvestor",)

  def test_a_gate_on_no_extension_is_a_mistake_caught_at_import(self) -> None:
    with pytest.raises(ValueError):
      require_graph_extension()

  def test_none_of_several_extensions_is_refused(self) -> None:
    dep = require_graph_extension("roboledger", "roboinvestor")
    with (
      patch(
        f"{MODULE}.Graph.get_by_id",
        return_value=_graph(graph_type="entity", schema_extensions=[]),
      ),
      patch(f"{MODULE}.require_graph_access", return_value=None),
    ):
      with pytest.raises(HTTPException) as exc_info:
        _run(dep, GRAPH_ID, MagicMock())
    assert exc_info.value.status_code == 403
    assert "roboledger or roboinvestor" in str(exc_info.value.detail)

  def test_passes_on_entity_graph_with_multiple_extensions(self) -> None:
    meta = self._call_dep(
      "roboinvestor",
      _graph(
        graph_type="entity",
        schema_extensions=["roboledger", "roboinvestor"],
      ),
    )
    assert "roboinvestor" in meta.schema_extensions

  def test_rejects_repository_graph_even_when_extension_present(self) -> None:
    """SEC has roboledger in its manifest, but commands still reject.
    Shared repos are never writable via the extensions surface."""
    with pytest.raises(HTTPException) as exc_info:
      self._call_dep(
        "roboledger",
        _graph(
          graph_type="repository",
          schema_extensions=["roboledger"],
          is_repository=True,
        ),
      )
    assert exc_info.value.status_code == 403
    assert "repository graphs" in str(exc_info.value.detail)

  def test_rejects_repository_graph_flagged_by_is_repository_only(self) -> None:
    """Defense-in-depth: `is_repository=True` alone is enough to reject."""
    with pytest.raises(HTTPException) as exc_info:
      self._call_dep(
        "roboledger",
        _graph(
          graph_type="entity",  # inconsistent, but reject anyway
          schema_extensions=["roboledger"],
          is_repository=True,
        ),
      )
    assert exc_info.value.status_code == 403
    assert "repository graphs" in str(exc_info.value.detail)

  def test_rejects_generic_graph(self) -> None:
    """Custom-schema graphs have no extensions and must 403."""
    with pytest.raises(HTTPException) as exc_info:
      self._call_dep(
        "roboledger",
        _graph(graph_type="generic", schema_extensions=[]),
      )
    assert exc_info.value.status_code == 403
    assert "not provisioned" in str(exc_info.value.detail)

  def test_rejects_subgraph_ids_before_loading_metadata(self) -> None:
    """A subgraph has no tenant schema. The route pattern admits
    `{parent}_{name}` ids, so the dependency refuses them up front (403, the
    GraphQL endpoint's answer) instead of letting the session factory reject
    the id inside a handler as a 404 or a 500."""
    dep = require_graph_extension("roboledger")
    with patch(f"{MODULE}.Graph.get_by_id") as get_by_id:
      with pytest.raises(HTTPException) as exc_info:
        _run(dep, f"{GRAPH_ID}_dev", MagicMock())
    assert exc_info.value.status_code == 403
    assert "target the parent graph" in str(exc_info.value.detail)
    get_by_id.assert_not_called()

  def test_rejects_entity_graph_without_extension(self) -> None:
    """Entity graph with empty schema_extensions → 403."""
    with pytest.raises(HTTPException) as exc_info:
      self._call_dep(
        "roboledger",
        _graph(graph_type="entity", schema_extensions=[]),
      )
    assert exc_info.value.status_code == 403
    assert "roboledger is not provisioned" in str(exc_info.value.detail)

  def test_rejects_entity_graph_with_other_extension_only(self) -> None:
    """Ledger-only graph calling roboinvestor ops → 403."""
    with pytest.raises(HTTPException) as exc_info:
      self._call_dep(
        "roboinvestor",
        _graph(graph_type="entity", schema_extensions=["roboledger"]),
      )
    assert exc_info.value.status_code == 403
    assert "roboinvestor is not provisioned" in str(exc_info.value.detail)

  def test_rejects_missing_graph_as_403(self) -> None:
    """Missing graph → 403, same as check_graph_access enumeration posture."""
    with pytest.raises(HTTPException) as exc_info:
      self._call_dep("roboledger", None)
    assert exc_info.value.status_code == 403
    assert "Access denied" in str(exc_info.value.detail)

  def test_factory_produces_independent_deps_per_extension(self) -> None:
    """Each factory call binds its own extension name."""
    ledger_dep = require_graph_extension("roboledger")
    investor_dep = require_graph_extension("roboinvestor")

    graph_ledger_only = _graph(graph_type="entity", schema_extensions=["roboledger"])
    with (
      patch(f"{MODULE}.Graph.get_by_id", return_value=graph_ledger_only),
      patch(f"{MODULE}.require_graph_access", return_value=None),
    ):
      # Ledger passes
      _run(ledger_dep, GRAPH_ID, MagicMock())
      # Investor rejects on the same graph
      with pytest.raises(HTTPException):
        _run(investor_dep, GRAPH_ID, MagicMock())


class TestRequireGraphExtensionSession:
  """The dependency reads on a session of its own and closes it before the
  handler runs, so a command never holds a platform connection while it waits
  for a runner slot or does its work."""

  def test_takes_no_session_from_the_request(self) -> None:
    import inspect

    dep = require_graph_extension("roboledger")
    assert list(inspect.signature(dep).parameters) == ["graph_id"]

  def test_closes_its_session_on_success(self) -> None:
    session = MagicMock()
    dep = require_graph_extension("roboledger")
    graph = _graph(graph_type="entity", schema_extensions=["roboledger"])
    with (
      patch(f"{MODULE}.Graph.get_by_id", return_value=graph),
      patch(f"{MODULE}.require_graph_access", return_value=None),
    ):
      _run(dep, GRAPH_ID, session)
    session.close.assert_called_once_with()

  def test_closes_its_session_on_refusal(self) -> None:
    session = MagicMock()
    dep = require_graph_extension("roboledger")
    with patch(f"{MODULE}.Graph.get_by_id", return_value=None):
      with pytest.raises(HTTPException):
        _run(dep, GRAPH_ID, session)
    session.close.assert_called_once_with()


class TestRequireGraphExtensionLifecycle:
  """Every extensions route (reads, views, commands) passes through this
  dependency, so a suspended or expired graph is closed on the whole surface
  from one place — after the provisioning checks, at read strength."""

  def test_gate_runs_after_provisioning_checks(self) -> None:
    session = MagicMock()
    dep = require_graph_extension("roboledger")
    graph = _graph(graph_type="entity", schema_extensions=["roboledger"])
    with (
      patch(f"{MODULE}.Graph.get_by_id", return_value=graph),
      patch(f"{MODULE}.require_graph_access", return_value=None) as gate,
    ):
      _run(dep, GRAPH_ID, session)
    gate.assert_called_once_with(GRAPH_ID, session, require_write=False)

  def test_unprovisioned_graph_never_reaches_the_gate(self) -> None:
    session = MagicMock()
    dep = require_graph_extension("roboinvestor")
    graph = _graph(graph_type="entity", schema_extensions=["roboledger"])
    with (
      patch(f"{MODULE}.Graph.get_by_id", return_value=graph),
      patch(f"{MODULE}.require_graph_access", return_value=None) as gate,
    ):
      with pytest.raises(HTTPException) as exc_info:
        _run(dep, GRAPH_ID, session)
    assert exc_info.value.status_code == 403
    gate.assert_not_called()

  def test_closed_graph_is_refused(self) -> None:
    session = MagicMock()
    dep = require_graph_extension("roboledger")
    graph = _graph(graph_type="entity", schema_extensions=["roboledger"])
    with (
      patch(f"{MODULE}.Graph.get_by_id", return_value=graph),
      patch(
        f"{MODULE}.require_graph_access",
        side_effect=HTTPException(status_code=403, detail="Subscription has ended."),
      ),
    ):
      with pytest.raises(HTTPException) as exc_info:
        _run(dep, GRAPH_ID, session)
    assert exc_info.value.status_code == 403
