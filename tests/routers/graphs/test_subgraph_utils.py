"""Tests for the subgraph router's parent-graph access check and fork guard."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException

from robosystems.routers.graphs.subgraphs.utils import verify_parent_graph_access

UTILS = "robosystems.routers.graphs.subgraphs.utils"


@pytest.mark.unit
@pytest.mark.parametrize(
  ("required_role", "require_write"), [("read", False), ("admin", True)]
)
def test_write_gate_follows_required_role(required_role, require_write):
  user = MagicMock()
  with (
    patch(
      "robosystems.middleware.billing.enforcement.require_graph_access"
    ) as require_access,
    patch(f"{UTILS}.GraphUser") as graph_user,
  ):
    graph_user.user_has_access.return_value = True
    graph_user.user_has_admin_access.return_value = True
    verify_parent_graph_access("kg0123456789abcdef", user, MagicMock(), required_role)

  assert require_access.call_args.kwargs["require_write"] is require_write


class TestCreateSubgraphForkGuard:
  """A fork copies into the parent's tables, so a subgraph that starts
  without them is refused before anything is queued."""

  @pytest.mark.asyncio
  @pytest.mark.parametrize("subgraph_type", ["knowledge", "empty"])
  async def test_fork_refused_without_the_parents_tables(self, subgraph_type):
    from robosystems.models.api.graphs.subgraphs import CreateSubgraphRequest
    from robosystems.routers.graphs.subgraphs import main

    request = CreateSubgraphRequest(
      name="work",
      display_name="Work",
      subgraph_type=subgraph_type,
      fork_parent=True,
    )
    enqueue = AsyncMock()
    with (
      patch.object(main, "handle_circuit_breaker_check"),
      patch.object(main, "verify_parent_graph_access"),
      patch.object(main, "verify_subgraph_tier_support"),
      patch.object(main, "verify_parent_graph_active"),
      patch.object(main, "check_subgraph_quota", return_value=(0, 3, [])),
      patch.object(main, "validate_subgraph_name_unique"),
      patch.object(main, "get_subgraph_service") as service,
      patch("robosystems.worker.client.enqueue_task", new=enqueue),
      pytest.raises(HTTPException) as refused,
    ):
      await main.create_subgraph(
        request, "kg1a2b3c4d5e6f7a8b", MagicMock(), MagicMock()
      )

    assert refused.value.status_code == 400
    assert subgraph_type in refused.value.detail
    enqueue.assert_not_called()
    service.assert_not_called()
