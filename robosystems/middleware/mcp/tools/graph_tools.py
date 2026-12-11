"""Graph lifecycle and connection MCP tools.

A subset of `POST /v1/graphs/{graph_id}/operations/*` plus the platform-DB
connection tools. Hand-written rather than registrar-generated: they use the
platform DB, their auth rules differ per op, and several dispatch async jobs.
`change-tier` (a destructive, billed EBS migration) and restore (operator-run)
are deliberately absent.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from typing import Any

from pydantic import ValidationError

from robosystems.exceptions import GraphAllocationError
from robosystems.logger import logger

# Raw exception text can carry SQL, parameters and internal paths. A pydantic
# ValidationError is a ValueError and echoes its input, so it is caught first.
_UNEXPECTED = "{} failed unexpectedly; see server logs"

# ══════════════════════════════════════════════════════════════════════════
# Shared helpers
# ══════════════════════════════════════════════════════════════════════════


def _open_platform_session():
  """Return ``(session, close)`` for an independent platform-DB session.

  Not the scoped session: the tool runs inside the request's contextvars, so
  that would resolve to the endpoint's own Session and closing it here would
  tear it down mid-request.
  """
  from robosystems.database import SessionFactory

  session = SessionFactory()

  def close():
    session.close()

  return session, close


def _require_user(client) -> Any | None:
  user = getattr(client, "user", None)
  if user is None:
    return None
  return user


def _user_missing_err() -> dict[str, Any]:
  return {
    "error": "authentication_required",
    "message": "User context required for this operation.",
  }


def _block_shared_repo(graph_id: str) -> dict[str, Any] | None:
  from robosystems.config.shared_repositories import is_shared_repository_or_subgraph

  if is_shared_repository_or_subgraph(graph_id):
    return {
      "error": "not_allowed_on_shared_repo",
      "message": (
        f"This operation is not available on shared repository graphs ({graph_id})."
      ),
    }
  return None


def _verify_admin_on_graph(user, graph_id: str, session) -> dict[str, Any] | None:
  from robosystems.models.core.graph.graph_user import GraphUser

  if not GraphUser.user_has_admin_access(user.id, graph_id, session):
    return {
      "error": "insufficient_permissions",
      "message": f"Admin access to graph '{graph_id}' required for this operation.",
    }
  return None


# ══════════════════════════════════════════════════════════════════════════
# create-subgraph
# ══════════════════════════════════════════════════════════════════════════


def _subgraph_credential_hint(parent_graph_id: str) -> str:
  """Which credential reaches a subgraph from this connector. An OAuth grant
  is bound to one URL; reusing its token would 401-and-refresh loop."""
  from robosystems.security.request_context import current_principal

  principal = current_principal()
  if principal is not None and principal.auth_method == "oauth":
    return (
      "This connector is authorized with OAuth, and an OAuth grant is bound "
      "to exactly one URL — its token does not reach the subgraph. Add "
      "connector_url as a new connector and authorize it; the consent screen "
      "shows the subgraph locked in. No API key is involved."
    )
  return (
    "Reuse this connector's API key — a key scoped to "
    f"'{parent_graph_id}' covers its subgraphs. No new key needed."
  )


class CreateSubgraphTool:
  """Create an isolated subgraph (workspace) under the current parent graph."""

  def __init__(self, graph_client):
    self.client = graph_client

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "create-subgraph",
      "description": (
        "Create an isolated subgraph under this parent graph: a workspace "
        "with its own tables and rows, kept apart from the main graph. Use "
        "for experiments, scratch work, staging data, or a knowledge graph "
        "of your own design.\n\n"
        "**WHEN TO USE:**\n"
        "- Creating an experimentation sandbox that won't pollute the main graph\n"
        "- Staging data before promoting to the primary graph\n"
        "- Building a graph with tables you define yourself\n\n"
        "**PARAMETERS:**\n"
        "- name: Alphanumeric only, 1-20 chars (no hyphens or underscores)\n"
        "- subgraph_type: which tables it starts with.\n"
        "  - `static` (default): this graph's own tables, empty. Choose it to "
        "work with the same shape of data as the parent.\n"
        "  - `knowledge`: the Concept / Observation / Session tables only.\n"
        "  - `empty`: no tables. Choose it to define your own, with the table "
        "tools the new subgraph serves.\n"
        "- fork_parent: Copy all parent data into the new subgraph. `static` "
        "only: the other two types start without the parent's tables and are "
        "refused.\n\n"
        "**RETURNS:** `subgraph_id` (format: `{parent_graph_id}_{name}`) and "
        "`connector_url`. A subgraph is a graph of its own with its own tools, "
        "not a mode of this one. A connection to this graph's URL cannot reach "
        "it: add an MCP connector for `connector_url`. A connection that serves "
        "many graphs (its tools take a `graph` argument) reaches it by passing "
        "`subgraph_id` as `graph`. Credential: a key-based connector reuses its "
        "key as-is (a key scoped to the parent covers its subgraphs); an "
        "OAuth connector authorizes the new URL when adding it, because an "
        "OAuth grant is bound to exactly one URL — the consent screen shows "
        "the subgraph locked in. The result's `credential` field says which "
        "applies to this connector. When `fork_parent` was asked for, `fork` "
        "reports what the copy did (`status`, `row_count`, and `tables_copied` "
        "as a count); a failed copy leaves the subgraph in place with its "
        "tables empty."
      ),
      "inputSchema": {
        "type": "object",
        "properties": {
          "name": {
            "type": "string",
            "description": "Subgraph name (alphanumeric, 1-20 chars).",
          },
          "description": {
            "type": "string",
            "maxLength": 500,
            "description": (
              "Optional description of the subgraph's purpose (up to 500 "
              "characters). The subgraph is listed under its name."
            ),
          },
          "fork_parent": {
            "type": "boolean",
            "description": "Copy data from the parent graph (default false).",
            "default": False,
          },
          "subgraph_type": {
            "type": "string",
            "enum": ["static", "knowledge", "empty"],
            "default": "static",
          },
        },
        "required": ["name"],
        "additionalProperties": False,
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> dict[str, Any]:
    from robosystems.operations.graph.subgraph_service import SubgraphService

    name = arguments.get("name") or ""
    description = arguments.get("description") or None
    fork_parent = bool(arguments.get("fork_parent", False))
    subgraph_type = arguments.get("subgraph_type", "static")

    from robosystems.middleware.graph.utils.subgraph import validate_subgraph_name

    # ASCII-only; str.isalnum() would admit "café".
    if not validate_subgraph_name(name):
      return {
        "error": "invalid_name",
        "message": (
          "Subgraph name must be alphanumeric only, 1-20 characters "
          "(no hyphens or underscores)."
        ),
        "valid_examples": ["dev", "staging", "test1"],
      }
    if description is not None and len(description) > 500:
      return {
        "error": "invalid_description",
        "message": "Description must be 500 characters or fewer.",
      }

    from robosystems.operations.graph.subgraph_service import fork_refusal

    refusal = fork_refusal(subgraph_type, fork_parent)
    if refusal:
      return {"error": "fork_requires_static", "message": refusal}

    user = _require_user(self.client)
    if user is None:
      return _user_missing_err()

    parent_graph_id = self.client.graph_id
    repo_err = _block_shared_repo(parent_graph_id)
    if repo_err:
      return repo_err

    session, close = _open_platform_session()
    try:
      # The same gate helpers as the REST route, so neither entry point
      # bypasses the other's checks.
      from fastapi import HTTPException

      from robosystems.config import env
      from robosystems.routers.graphs.subgraphs.utils import (
        check_subgraph_quota,
        validate_subgraph_name_unique,
        verify_parent_graph_access,
        verify_parent_graph_active,
        verify_subgraph_tier_support,
      )

      if not env.SUBGRAPH_CREATION_ENABLED:
        return {
          "error": "subgraph_creation_disabled",
          "message": "Subgraph creation is currently disabled.",
        }
      try:
        parent = verify_parent_graph_access(parent_graph_id, user, session, "admin")
        verify_subgraph_tier_support(parent)
        verify_parent_graph_active(parent)
        _count, _max, existing = check_subgraph_quota(parent, session)
        validate_subgraph_name_unique(name, existing, parent_graph_id)
      except HTTPException as gate_error:
        if gate_error.status_code == 404:
          return {
            "error": "parent_not_found",
            "message": f"Parent graph {parent_graph_id} not found.",
          }
        detail = str(gate_error.detail)
        if gate_error.status_code == 409:
          return {"error": "name_taken", "message": detail}
        if gate_error.status_code == 400:
          return {"error": "invalid_name", "message": detail}
        lowered = detail.lower()
        is_role_denial = "admin access" in lowered or "access denied" in lowered
        return {
          "error": "insufficient_permissions"
          if is_role_denial
          else "subgraph_not_allowed",
          "message": detail,
        }

      service = SubgraphService()
      try:
        result = await service.create_subgraph(
          parent_graph=parent,
          user=user,
          name=name,
          description=description,
          subgraph_type=subgraph_type,
          metadata={},
          fork_parent=fork_parent,
          fork_options=None,
        )
      except ValidationError as exc:
        logger.error(
          "create-subgraph failed for %s: %s", parent_graph_id, exc, exc_info=True
        )
        return {
          "error": "create_failed",
          "message": _UNEXPECTED.format("create-subgraph"),
        }
      except (ValueError, GraphAllocationError) as exc:
        # The service's own refusals: written for the caller to read.
        logger.error("create-subgraph failed for %s: %s", parent_graph_id, exc)
        return {"error": "create_failed", "message": str(exc)}
      except Exception as exc:
        logger.error(
          "create-subgraph failed for %s: %s", parent_graph_id, exc, exc_info=True
        )
        return {
          "error": "create_failed",
          "message": _UNEXPECTED.format("create-subgraph"),
        }

      # A remote connector is URL-anchored, so hand back the address and the
      # credential answer.
      subgraph_id = result.get("graph_id")
      # What the copy did, never what was asked: a failed fork still leaves
      # the subgraph in place.
      fork = result.get("fork_status") if fork_parent else None
      forked = bool(fork) and fork.get("status") != "failed"
      response: dict[str, Any] = {
        "subgraph_id": subgraph_id,
        "name": name,
        "parent_graph_id": parent_graph_id,
        "description": description,
        "forked_from_parent": forked,
        "subgraph_type": subgraph_type,
        "operation_id": result.get("operation_id"),
        "connector_url": f"{env.ROBOSYSTEMS_API_URL}/v1/graphs/{subgraph_id}/mcp",
        "credential": _subgraph_credential_hint(parent_graph_id),
        "next_step": (
          "On a connection to this graph's URL, add an MCP connector for "
          "connector_url: this one cannot switch to the new subgraph. On a "
          "connection that serves many graphs, pass subgraph_id as `graph`."
        ),
      }
      if fork_parent:
        fork = fork or {"status": "failed", "error": "The copy did not run."}
        response["fork"] = {
          "status": fork.get("status"),
          "row_count": fork.get("row_count", 0),
          "tables_copied": len(fork.get("tables_copied") or []),
          **({"error": fork["error"]} if fork.get("error") else {}),
        }
      return response
    finally:
      close()


# ══════════════════════════════════════════════════════════════════════════
# delete-subgraph
# ══════════════════════════════════════════════════════════════════════════


class DeleteSubgraphTool:
  """Delete a subgraph (admin on parent)."""

  def __init__(self, graph_client):
    self.client = graph_client

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "delete-subgraph",
      "description": (
        "Hard-delete a subgraph and all its data.\n\n"
        "**WHEN TO USE:**\n"
        "- To permanently remove a subgraph that is no longer needed\n"
        "- Requires admin role on the parent, and cannot target the parent "
        "graph itself\n\n"
        "**RETURNS:** Confirmation of the deletion with `backup_created`, and "
        "when a backup was taken its `backup_location` and `backup_id`.\n\n"
        "**PARAMETERS:**\n"
        "- subgraph_id: Full id like `{parent_id}_{name}`\n"
        "- force: Delete even if the subgraph contains data (default false)\n"
        "- backup_first: Take a full backup of the subgraph first (default "
        "true). It is registered on the parent graph's backup list, so it "
        "stays listable and downloadable after the subgraph is gone. If the "
        "backup fails, nothing is deleted.\n\n"
        "**NOTES:** The deletion itself is irreversible; only a backup taken "
        "here (or earlier via `create-backup` on the subgraph id) preserves "
        "the data."
      ),
      "inputSchema": {
        "type": "object",
        "properties": {
          "subgraph_id": {
            "type": "string",
            "description": "Subgraph id, e.g. `kg123_dev`.",
          },
          "force": {"type": "boolean", "default": False},
          "backup_first": {"type": "boolean", "default": True},
        },
        "required": ["subgraph_id"],
        "additionalProperties": False,
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> dict[str, Any]:
    from robosystems.middleware.graph.utils import parse_subgraph_id
    from robosystems.models.core.graph import Graph
    from robosystems.operations.graph.subgraph_service import SubgraphService

    subgraph_id = arguments.get("subgraph_id") or ""
    force = bool(arguments.get("force", False))
    backup_first = bool(arguments.get("backup_first", True))

    info = parse_subgraph_id(subgraph_id)
    if info is None:
      return {
        "error": "invalid_subgraph_id",
        "message": f"{subgraph_id!r} is not a valid subgraph identifier.",
      }

    # Prevents a cross-tenant delete via a mismatched subgraph_id.
    current_parent = self.client.graph_id
    if info.parent_graph_id != current_parent:
      return {
        "error": "authorization_failed",
        "message": (
          f"Subgraph {subgraph_id} does not belong to graph {current_parent}."
        ),
      }

    # Defense in depth: the manager doesn't register writes on shared repos.
    repo_err = _block_shared_repo(current_parent)
    if repo_err:
      return repo_err

    user = _require_user(self.client)
    if user is None:
      return _user_missing_err()

    session, close = _open_platform_session()
    try:
      subgraph = session.query(Graph).filter(Graph.graph_id == subgraph_id).first()
      if subgraph is None or not subgraph.is_subgraph:
        return {
          "error": "subgraph_not_found",
          "message": f"Subgraph {subgraph_id} not found.",
        }

      admin_err = _verify_admin_on_graph(user, info.parent_graph_id, session)
      if admin_err:
        return admin_err

      service = SubgraphService()
      try:
        deletion_result = await service.delete_subgraph_database(
          subgraph_id=subgraph_id,
          force=force,
          create_backup=backup_first,
        )
      except Exception as exc:
        logger.error("delete-subgraph failed for %s: %s", subgraph_id, exc)
        hint = None
        if "contains data" in str(exc).lower():
          hint = "Subgraph contains data. Set force=true to delete anyway."
        return {
          "error": "deletion_failed",
          "message": str(exc),
          "hint": hint,
        }

      from robosystems.config import env
      from robosystems.operations.graph.deprovision_service import (
        GraphDeprovisionService,
      )

      await GraphDeprovisionService(env.STACK_ENVIRONMENT).release_subgraph_records(
        subgraph_id, session
      )
      session.delete(subgraph)
      session.commit()
      return {
        "deleted": True,
        "subgraph_id": subgraph_id,
        # What happened, not what was asked.
        "backup_created": bool(deletion_result.get("backup_created")),
        "backup_location": deletion_result.get("backup_location"),
        "backup_id": deletion_result.get("backup_id"),
      }
    finally:
      close()


# ══════════════════════════════════════════════════════════════════════════
# list-subgraphs
# ══════════════════════════════════════════════════════════════════════════


class ListSubgraphsTool:
  """List the parent graph and its subgraphs, from the parent or any of them."""

  def __init__(self, graph_client):
    self.client = graph_client

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "list-subgraphs",
      "description": (
        "List the parent graph, as the `primary` entry, and every subgraph "
        "under it. Called on a subgraph, it lists the same family, the parent "
        "first, with the calling graph marked `current`.\n\n"
        "**WHEN TO USE:**\n"
        "- To discover what subgraphs exist and how to reach each one\n"
        "- Before working in a subgraph, to get its id and `connector_url`\n\n"
        "**RETURNS:** `primary_graph_id`, `current_graph_id`, and one row per "
        "graph — the parent as `primary` plus each subgraph — each with its "
        "`subgraph_id`, `parent_graph_id` (null on the parent), `current` and "
        "`connector_url`, the MCP endpoint that serves that graph.\n\n"
        "**NOTES:**\n"
        "Each graph has its own tools, which answer only for that graph. A "
        "connection to one graph's URL cannot be retargeted: another graph is "
        "reached by connecting its `connector_url`. A connection that serves "
        "many graphs (its tools take a `graph` argument) reaches one by "
        "passing its `subgraph_id` as `graph`.\n\n"
        "**Credential:** the result's `credential` field says how this "
        "connection authenticates. A key scoped to a parent graph also "
        "covers its subgraphs. An OAuth grant covers exactly one URL. From a "
        "subgraph, the parent or a sibling needs its own authorization or a "
        "key from the app's MCP page (/connect)."
      ),
      "inputSchema": {
        "type": "object",
        "properties": {},
        "additionalProperties": False,
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> dict[str, Any]:
    from robosystems.config import env
    from robosystems.middleware.graph.utils.subgraph import parse_subgraph_id
    from robosystems.models.core.graph import Graph

    current_id = self.client.graph_id
    # From a subgraph, the family is its parent's.
    info = parse_subgraph_id(current_id)
    parent_id = info.parent_graph_id if info else current_id

    def connector_url(gid: str) -> str:
      return f"{env.ROBOSYSTEMS_API_URL}/v1/graphs/{gid}/mcp"

    session, close = _open_platform_session()
    try:
      subgraphs = (
        session.query(Graph)
        .filter(Graph.parent_graph_id == parent_id)
        .order_by(Graph.created_at.desc())
        .all()
      )

      out: list[dict[str, Any]] = []
      parent = session.query(Graph).filter(Graph.graph_id == parent_id).first()
      out.append(
        {
          "subgraph_id": parent_id,
          "name": "main",
          "description": parent.graph_name if parent else "Primary graph",
          "type": "primary",
          "parent_graph_id": None,
          "current": parent_id == current_id,
          "connector_url": connector_url(parent_id),
        }
      )
      for sg in subgraphs:
        out.append(
          {
            "subgraph_id": sg.graph_id,
            "name": sg.subgraph_name or sg.graph_name,
            "description": sg.graph_name,
            "type": "subgraph",
            "parent_graph_id": parent_id,
            "current": sg.graph_id == current_id,
            "created_at": sg.created_at.isoformat() if sg.created_at else None,
            "connector_url": connector_url(sg.graph_id),
          }
        )

      return {
        "primary_graph_id": parent_id,
        "current_graph_id": current_id,
        "total_subgraphs": len(out) - 1,
        "credential": _subgraph_credential_hint(parent_id),
        "subgraphs": out,
      }
    finally:
      close()


# ══════════════════════════════════════════════════════════════════════════
# materialize
# ══════════════════════════════════════════════════════════════════════════


class MaterializeTool:
  """Rebuild the graph database (LadybugDB) from OLTP or staging tables."""

  def __init__(self, graph_client):
    self.client = graph_client

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "materialize",
      "description": (
        "Rebuild LadybugDB for this graph from its source data — either "
        "staged DuckDB tables (for file uploads) or the extensions OLTP "
        "database (roboledger / roboinvestor writes).\n\n"
        "**WHEN TO USE:**\n"
        "- After significant OLTP writes, to refresh the queryable graph\n"
        "- After uploading and staging new files\n"
        "- When `get-graph-sync-status` reports `stale`\n"
        "- When the user asks to rebuild or refresh the graph\n\n"
        "**PARAMETERS:**\n"
        "- source: `extensions` (OLTP) or `staged` (DuckDB). Auto-detected from\n"
        "  graph_type if omitted.\n"
        "- dry_run: Validate without writing (returns a preview synchronously).\n"
        "- rebuild: Drop existing data and rebuild from scratch (staged).\n"
        "  An extensions graph that already exists is always rebuilt\n"
        "  alongside and swapped in, regardless of this flag.\n"
        "- force: Materialize even if the graph is already up-to-date.\n"
        "- materialize_embeddings: Generate vector embeddings during rebuild.\n\n"
        "**RETURNS:** `operation_id` — subscribe to "
        "`/v1/operations/{operation_id}/stream` for progress events. For "
        "`dry_run`, returns a synchronous preview."
      ),
      "inputSchema": {
        "type": "object",
        "properties": {
          "source": {"type": "string", "enum": ["staged", "extensions"]},
          "dry_run": {"type": "boolean", "default": False},
          "rebuild": {"type": "boolean", "default": False},
          "force": {"type": "boolean", "default": False},
          "materialize_embeddings": {"type": "boolean", "default": False},
        },
        "additionalProperties": False,
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> dict[str, Any]:
    from robosystems.models.api.graphs.operations import MaterializeOp
    from robosystems.operations.graph.commands.materialize import materialize_cmd

    user = _require_user(self.client)
    if user is None:
      return _user_missing_err()

    graph_id = self.client.graph_id
    repo_err = _block_shared_repo(graph_id)
    if repo_err:
      return repo_err

    try:
      body = MaterializeOp.model_validate(arguments)
    except Exception as exc:
      return {"error": "invalid_arguments", "message": str(exc)}

    session, close = _open_platform_session()
    try:
      try:
        result = await materialize_cmd(graph_id, body, user, session)
      except Exception as exc:
        detail = getattr(exc, "detail", None) or str(exc)
        status_code = getattr(exc, "status_code", None)
        if status_code:
          return {
            "error": "materialize_rejected",
            "status": status_code,
            "message": str(detail),
          }
        logger.error("materialize failed for %s: %s", graph_id, exc)
        return {"error": "command_failed", "message": str(detail)}

      if isinstance(result, dict):
        return result
      return result.model_dump(mode="json")
    finally:
      close()


# ══════════════════════════════════════════════════════════════════════════
# create-backup
# ══════════════════════════════════════════════════════════════════════════


class CreateBackupTool:
  """Enqueue a full-dump backup of the graph (admin)."""

  def __init__(self, graph_client):
    self.client = graph_client

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "create-backup",
      "description": (
        "Enqueue a full-dump backup of this graph. Async — returns an "
        "`operation_id`; subscribe to the SSE endpoint for progress.\n\n"
        "**WHEN TO USE:**\n"
        "- Before a destructive operation (tier change, restore, schema wipe)\n"
        "- On a scheduled basis for disaster-recovery hygiene\n"
        "- Before running large agent-driven workflows\n\n"
        "**PARAMETERS:**\n"
        "- retention_days: How long to keep the backup (default 30, capped at "
        "tier max).\n\n"
        "**RETURNS:** An `operation_id` to track the enqueued backup."
      ),
      "inputSchema": {
        "type": "object",
        "properties": {
          "retention_days": {
            "type": "integer",
            "minimum": 1,
            "maximum": 90,
            "default": 30,
          },
        },
        "additionalProperties": False,
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> dict[str, Any]:
    from robosystems.config import env
    from robosystems.config.graph_tier import GraphTierConfig
    from robosystems.middleware.sse import build_graph_job_config
    from robosystems.models.core import Graph
    from robosystems.worker.client import enqueue_task

    user = _require_user(self.client)
    if user is None:
      return _user_missing_err()

    graph_id = self.client.graph_id
    repo_err = _block_shared_repo(graph_id)
    if repo_err:
      return repo_err

    if not env.BACKUP_CREATION_ENABLED:
      return {
        "error": "backup_disabled",
        "message": "Backup creation is currently disabled.",
      }

    retention_days = int(arguments.get("retention_days", 30))

    session, close = _open_platform_session()
    try:
      admin_err = _verify_admin_on_graph(user, graph_id, session)
      if admin_err:
        return admin_err

      # Always clamp, as REST does (unknown tier = smallest cap): the S3
      # lifecycle rule deletes at 90 days whatever `expires_at` says.
      graph_record = Graph.get_by_id(graph_id, session)
      backup_tier = (
        str(graph_record.graph_tier)
        if graph_record and graph_record.graph_tier
        else "ladybug-standard"
      )
      backup_limits = GraphTierConfig.get_backup_limits(backup_tier)
      tier_max = backup_limits.get("backup_retention_days", 7)
      retention_days = min(retention_days, tier_max)

      # Daily limit, reserved up front as REST does so concurrent requests
      # can't all pass a row count. Negative means unlimited.
      from fastapi import HTTPException

      from robosystems.routers.graphs.operations import (
        _release_backup_slot,
        _reserve_backup_slot,
      )

      max_per_day = backup_limits.get("max_backups_per_day", 2)
      try:
        reservation_id = _reserve_backup_slot(
          graph_id=graph_id,
          user_id=str(user.id),
          max_per_day=max_per_day,
          backup_tier=backup_tier,
          retention_days=retention_days,
          db=session,
        )
      except HTTPException as limit_error:
        return {
          "error": "daily_backup_limit_reached",
          "message": limit_error.detail,
        }

      run_config = build_graph_job_config(
        "backup_graph_job",
        graph_id=graph_id,
        user_id=str(user.id),
        backup_type="full",
        backup_format="full_dump",
        retention_days=retention_days,
        compression=True,
        initiated_by="user",
        backup_id=reservation_id,
      )
      try:
        response = await enqueue_task(
          task_type="dagster_job_monitor",
          graph_id=graph_id,
          user_id=str(user.id),
          params={"job_name": "backup_graph_job", "run_config": run_config},
        )
      except Exception:
        _release_backup_slot(reservation_id, session)
        raise
      operation_id = response["operation_id"]
      return {
        "status": "accepted",
        "operation_id": operation_id,
        "retention_days": retention_days,
        "message": (
          f"Backup started. Monitor via /v1/operations/{operation_id}/stream"
        ),
      }
    finally:
      close()


# ══════════════════════════════════════════════════════════════════════════
# get-graph-sync-status
# ══════════════════════════════════════════════════════════════════════════


class GetGraphSyncStatusTool:
  """Check whether the LadybugDB graph is stale vs its OLTP source."""

  def __init__(self, graph_client):
    self.client = graph_client

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "get-graph-sync-status",
      "description": (
        "Check data freshness on BOTH sync edges: source system → OLTP "
        "(per-connection health + last sync outcome) and OLTP → LadybugDB "
        "graph (staleness / materialization).\n\n"
        "**WHEN TO USE:**\n"
        "- Before querying financial data, to verify the graph is current\n"
        "- After OLTP writes, to check if rematerialization is needed\n"
        "- After sync-connection, to verify the sync finished and see what "
        "it did (captured / updated / reconciling_items / dispatch_failed "
        "counts)\n"
        "- When the user asks about data freshness or a connection's health\n\n"
        "**RETURNS:** sync_status (`fresh`/`stale`), stale_since, "
        "stale_reason, stale_duration_minutes, last_materialized_at, "
        "hours_since_materialization, materialization_count, and "
        "`connections`: per source connection — provider, status "
        "(`connected` / `needs_reauth` = operator must re-OAuth / `error`), "
        "last_sync_at, and last_sync_result (the most recent attempt's "
        "outcome summary: status, window, counts, errors — `failed` status "
        "means the last attempt raised and last_sync_at did NOT advance)."
      ),
      "inputSchema": {
        "type": "object",
        "properties": {},
        "additionalProperties": False,
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> dict[str, Any]:
    from robosystems.models.core import Graph
    from robosystems.models.core.connection.connection import Connection

    graph_id = self.client.graph_id
    session, close = _open_platform_session()
    try:
      graph = Graph.get_by_id(graph_id, session)
      if graph is None:
        return {"error": "graph_not_found", "message": f"Graph {graph_id} not found."}

      # Source → OLTP edge.
      connections = [
        {
          "connection_id": conn.id,
          "provider": conn.provider,
          "status": conn.status,
          "last_sync_at": conn.last_sync.isoformat() if conn.last_sync else None,
          "last_sync_result": conn.last_sync_result,
        }
        for conn in session.query(Connection)
        .filter(
          Connection.graph_id == graph_id,
          Connection.deleted_at.is_(None),
        )
        .all()
      ]

      is_stale = bool(graph.graph_stale)
      stale_reason = graph.graph_stale_reason
      # The onset, not the latest write: graph_stale_at moves on every write.
      stale_at = graph.graph_stale_since or graph.graph_stale_at

      metadata = graph.graph_metadata or {}
      last_materialized_at = metadata.get("last_materialized_at")
      materialization_count = metadata.get("materialization_count", 0)

      stale_duration_minutes = None
      if is_stale and stale_at:
        stale_dt = stale_at
        if stale_dt.tzinfo is None:
          stale_dt = stale_dt.replace(tzinfo=UTC)
        stale_duration_minutes = round(
          (datetime.now(UTC) - stale_dt).total_seconds() / 60, 1
        )

      hours_since_materialization = None
      if last_materialized_at:
        try:
          from dateutil import parser as date_parser

          last_mat = date_parser.isoparse(last_materialized_at)
          hours_since_materialization = round(
            (datetime.now(UTC) - last_mat).total_seconds() / 3600, 1
          )
        except Exception as exc:
          logger.warning(
            "Could not parse last_materialized_at %r: %s", last_materialized_at, exc
          )

      return {
        "sync_status": "stale" if is_stale else "fresh",
        "stale_since": stale_at.isoformat() if stale_at else None,
        "stale_duration_minutes": stale_duration_minutes,
        "stale_reason": stale_reason,
        "last_materialized_at": last_materialized_at,
        "hours_since_materialization": hours_since_materialization,
        "materialization_count": materialization_count,
        "connections": connections,
      }
    finally:
      close()


# ══════════════════════════════════════════════════════════════════════════
# sync-connection
# ══════════════════════════════════════════════════════════════════════════


class SyncConnectionTool:
  """Trigger a provider resync; shares `dispatch_connection_sync` with REST."""

  def __init__(self, graph_client):
    self.client = graph_client

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "sync-connection",
      "description": (
        "Pull fresh data from this graph's connected source system "
        "(e.g. QuickBooks) into the ledger. Async — dispatches the "
        "provider's sync pipeline and returns immediately.\n\n"
        "**WHEN TO USE:**\n"
        "- Before a period close when `get-fiscal-calendar` reports the "
        "`sync_stale` blocker (source sync older than period end) — sync "
        "first instead of passing `allow_stale_sync=true`\n"
        "- When the user says the source system has new transactions\n"
        "- After a code-level chart-of-accounts / mapping change that must "
        "back-propagate: set `full_rebuild=true`\n\n"
        "**PARAMETERS:**\n"
        "- connection_id: Omit to auto-resolve the graph's single sync "
        "connection; needed only when the graph has several (the error "
        "lists them).\n"
        "- provider: Optional auto-resolution filter (e.g. 'quickbooks').\n"
        "- full_rebuild: EXPENSIVE — re-ingests the entire source history "
        "and resets captured/classified state. Use only after a code-level "
        "CoA/mapping change that must back-propagate; the default "
        "incremental refresh is the common case.\n"
        "- since_date: Bounded incremental window (YYYY-MM-DD); ignored "
        "when full_rebuild=true.\n\n"
        "**RETURNS:** `status: accepted` with a `task_id` once dispatched; "
        "the sync runs in the background. A push-based connection has "
        "nothing to pull and returns `status: no_op` with a null `task_id` "
        "— that is a normal answer, not a failure, and there is nothing to "
        "poll for.\n\n"
        "**NOTES:** After a dispatch, poll `get-fiscal-calendar` until "
        "`last_sync_at` advances past the dispatch time (and any "
        "`sync_stale` blocker clears) before proceeding with a close. A "
        "`sync_in_progress` error means a sync is already running — wait "
        "and poll rather than retrying. A bank feed never captures a line "
        "dated in a closed period; `last_sync_result` counts them under "
        "`skipped.closed_period`. To bring one in, reopen the period, then "
        "sync with `since_date` set to its first day."
      ),
      "inputSchema": {
        "type": "object",
        "properties": {
          "connection_id": {"type": "string"},
          "provider": {"type": "string"},
          "full_rebuild": {"type": "boolean", "default": False},
          "since_date": {"type": "string", "format": "date"},
        },
        "additionalProperties": False,
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> dict[str, Any]:
    from robosystems.operations.connection_service import (
      AmbiguousSyncConnectionError,
      ConnectionNotFoundError,
      NoSyncConnectionError,
      ProviderUnavailableError,
      SyncInProgressError,
      dispatch_connection_sync,
      resolve_sync_connection,
    )

    user = _require_user(self.client)
    if user is None:
      return _user_missing_err()

    graph_id = self.client.graph_id
    repo_err = _block_shared_repo(graph_id)
    if repo_err:
      return repo_err

    connection_id = arguments.get("connection_id") or None
    provider = arguments.get("provider") or None
    full_rebuild = bool(arguments.get("full_rebuild", False))
    since_date = None
    since_date_raw = arguments.get("since_date") or None
    if since_date_raw:
      try:
        since_date = date.fromisoformat(since_date_raw)
      except ValueError:
        return {
          "error": "invalid_arguments",
          "message": f"since_date must be YYYY-MM-DD, got {since_date_raw!r}.",
        }

    try:
      if connection_id is None:
        connection = await resolve_sync_connection(
          graph_id, str(user.id), provider=provider
        )
        connection_id = connection["connection_id"]
      result = await dispatch_connection_sync(
        graph_id=graph_id,
        connection_id=connection_id,
        user_id=str(user.id),
        full_rebuild=full_rebuild,
        since_date=since_date,
        dispatch_timeout=120,
      )
    except NoSyncConnectionError as exc:
      return {"error": "no_sync_connection", "message": str(exc)}
    except AmbiguousSyncConnectionError as exc:
      return {
        "error": "ambiguous_sync_connection",
        "message": str(exc),
        "candidates": exc.candidates,
      }
    except ConnectionNotFoundError as exc:
      return {"error": "connection_not_found", "message": str(exc)}
    except SyncInProgressError as exc:
      return {
        "error": "sync_in_progress",
        "message": str(exc),
        "holder_id": exc.holder_id,
        "ttl_remaining_seconds": exc.ttl_remaining,
      }
    except ProviderUnavailableError as exc:
      return {"error": "provider_unavailable", "message": str(exc)}
    except TimeoutError:
      return {
        "error": "dispatch_timeout",
        "message": (
          "Sync dispatch timed out; the job may not have started. "
          "Check get-fiscal-calendar before retrying."
        ),
      }
    except Exception as exc:
      logger.error("sync-connection failed for %s: %s", graph_id, exc, exc_info=True)
      return {
        "error": "command_failed",
        "message": _UNEXPECTED.format("sync-connection"),
      }

    if not result.get("dispatched"):
      # Nothing to poll for; saying otherwise would start a wait that never ends.
      return {
        "status": "no_op",
        **result,
        "message": (
          f"{result.get('message')} Nothing was dispatched and there is "
          "nothing to poll for — this connection's data does not arrive by "
          "a platform-run sync."
        ),
      }

    return {
      "status": "accepted",
      **result,
      "message": (
        "Sync dispatched. Poll get-fiscal-calendar until last_sync_at "
        "advances past this dispatch (and any sync_stale blocker clears) "
        "before closing."
      ),
    }


# ══════════════════════════════════════════════════════════════════════════
# set-write-policy
# ══════════════════════════════════════════════════════════════════════════


class SetWritePolicyTool:
  """Set a connection's source-of-truth write policy (the write-back opt-in)."""

  def __init__(self, graph_client):
    self.client = graph_client

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "set-write-policy",
      "description": (
        "Set whether a connection writes back to its source system — the "
        "explicit opt-in for outbound write-back.\n\n"
        "**NOTES:**\n"
        "- `qb_authoritative` (the default): QuickBooks is the book of record. "
        "RoboSystems-originated entries publish to QuickBooks when executed "
        "(`execute-event-block`) or at period close, then post locally.\n"
        "- `shadow`: QuickBooks is the book of record and nothing is written "
        "to it; the close posts nothing locally either, its drafts become "
        "shadowed expectations and its gates are findings.\n"
        "- `native` is not a choice here: it is what severing leaves, books "
        "kept in RoboSystems with no connection to write to.\n\n"
        "**WHEN TO USE:** Flip a QuickBooks connection to `shadow` to run the "
        "close beside the customer's own without posting; back to "
        "`qb_authoritative` when it may post.\n\n"
        "**RETURNS:** the updated connection (including `write_policy`)."
      ),
      "inputSchema": {
        "type": "object",
        "properties": {
          "connection_id": {
            "type": "string",
            "description": "Connection to update (must belong to this graph).",
          },
          "write_policy": {
            "type": "string",
            "enum": ["qb_authoritative", "shadow"],
            "description": (
              "New write policy. 'shadow' keeps QuickBooks the book of record "
              "with nothing written to it: the close posts nothing, its drafts "
              "become shadowed expectations, and its gates are findings."
            ),
          },
        },
        "required": ["connection_id", "write_policy"],
        "additionalProperties": False,
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> dict[str, Any]:
    from robosystems.operations.connection_service import ConnectionService

    user = _require_user(self.client)
    if user is None:
      return _user_missing_err()

    graph_id = self.client.graph_id
    repo_err = _block_shared_repo(graph_id)
    if repo_err:
      return repo_err

    connection_id = arguments.get("connection_id") or ""
    write_policy = arguments.get("write_policy") or ""
    if not connection_id:
      return {"error": "invalid_arguments", "message": "connection_id is required."}
    if write_policy not in ("qb_authoritative", "shadow"):
      return {
        "error": "invalid_arguments",
        "message": "write_policy must be 'qb_authoritative' or 'shadow'.",
      }

    try:
      connection = await ConnectionService.set_write_policy(
        connection_id=connection_id,
        write_policy=write_policy,
        user_id=str(user.id),
        graph_id=graph_id,
      )
    except ValidationError as exc:
      logger.error(
        "set-write-policy failed for %s: %s", connection_id, exc, exc_info=True
      )
      return {
        "error": "command_failed",
        "message": _UNEXPECTED.format("set-write-policy"),
      }
    except ValueError as exc:
      # The service's own refusals: written for the caller to read.
      return {"error": "command_failed", "message": str(exc)}
    except Exception as exc:
      logger.error(
        "set-write-policy failed for %s: %s", connection_id, exc, exc_info=True
      )
      return {
        "error": "command_failed",
        "message": _UNEXPECTED.format("set-write-policy"),
      }

    if connection is None:
      return {
        "error": "connection_not_found",
        "message": (
          f"Connection {connection_id} not found in graph {graph_id} "
          "(or not accessible)."
        ),
      }

    return {
      "connection_id": connection["connection_id"],
      "provider": connection["provider"],
      "status": connection["status"],
      "write_policy": connection.get("write_policy"),
    }
