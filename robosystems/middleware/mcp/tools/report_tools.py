"""Report tools: list-reports, list-report-shares, delete-report and
get-report-bundle.

delete-report is hand-written because after the rows commit it removes the
report's published artifacts from the object store, which the registrar
runner cannot do (it only marks the graph stale). list-reports,
list-report-shares and get-report-bundle are reads the registrar does not
generate: the report list, the record of where reports were shared, and a
presigned link to a published report's serialization.
"""

from typing import Any

from sqlalchemy.exc import SQLAlchemyError

from robosystems.db.extensions import extensions_session
from robosystems.logger import logger
from robosystems.middleware.auth.dependencies import user_is_graph_admin
from robosystems.middleware.operations import run_off_loop
from robosystems.models.api.extensions.reports import ReportLifecycle
from robosystems.operations.extensions.staleness import mark_graph_stale
from robosystems.operations.locking import RowLockedError
from robosystems.operations.roboledger.commands.reports import (
  NotAuthorizedError,
  ReportHasActiveSharesError,
  ReportNotFiledError,
  delete_report,
  delete_report_artifacts,
)
from robosystems.operations.roboledger.entity_scope import EntityNotInGraphError
from robosystems.operations.roboledger.reads import (
  report_shares as reads_report_shares,
)
from robosystems.operations.roboledger.reads import reports as reads_reports
from robosystems.operations.serialization.flavors import RdfFlavor, XbrlFlavor

from ._arguments import bounded_int, invalid, optional_bool, unexpected
from ._errors import database_failure
from .document_tools import _check_graph_access, _resolve_acting_user

_LIFECYCLES = tuple(lifecycle.value for lifecycle in ReportLifecycle)

# The bounds the GraphQL list fields apply (`resolve_pagination`).
_SHARES_DEFAULT_LIMIT = 100
_SHARES_MAX_LIMIT = 1000
_SHARES_MAX_OFFSET = 1_000_000


class ListReportsTool:
  """One entity's report definitions, newest first."""

  def __init__(self, graph_client, *, ledger: bool = True):
    self.client = graph_client
    # A graph without the ledger holds only reports it received: it neither
    # creates nor regenerates one.
    self.ledger = ledger

  def get_tool_definition(self) -> dict[str, Any]:
    if self.ledger:
      find = "reading, regenerating or deleting it"
      related = """- create-report / regenerate-report — generate a report, or re-run one against the latest ledger
- disclosures — a report's sections, read by its id"""
    else:
      find = "reading or deleting it"
      related = "- disclosures — a report's sections, read by its id"
    return {
      "name": "list-reports",
      "description": f"""List one entity's reports, newest first: each report's id, name, periods and where it stands.

**WHEN TO USE:**
- "What reports do we have?", or finding a report's id before {find}
- Checking whether a report finished generating, or has been filed

**PARAMETERS:**
- lifecycle (optional, default `current`): `current` leaves out archived reports, `archived` returns only those, `all` returns every report
- entity_id (optional): omit for the group parent, whose list also carries reports shared in from other graphs

**RETURNS:**
`reports`: each with `id`, `name`, `taxonomy_id`, `generation_status` (`generating`, `published`, `failed`), `filing_status` (`draft`, `under_review`, `filed`, `archived`), `period_type`, `period_start`, `period_end`, `periods`, `entity_id` and `entity_name`, and when it was created and last generated. The renderable structures each report's taxonomy offers are left out.

**RELATED TOOLS:**
{related}""",
      "inputSchema": {
        "type": "object",
        "properties": {
          "lifecycle": {
            "type": "string",
            "enum": list(_LIFECYCLES),
            "default": ReportLifecycle.CURRENT.value,
          },
          "entity_id": {
            "type": "string",
            "description": "The entity whose reports to list. Omit for the group parent.",
          },
        },
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> Any:
    return await run_off_loop(self._execute_sync, arguments)

  def _execute_sync(self, arguments: dict[str, Any]) -> Any:
    lifecycle = arguments.get("lifecycle") or ReportLifecycle.CURRENT.value
    if lifecycle not in _LIFECYCLES:
      return {
        "error": "invalid_input",
        "message": f"lifecycle must be one of {', '.join(_LIFECYCLES)}",
      }
    try:
      with extensions_session(self.client.graph_id) as session:
        response = reads_reports.list_reports(
          session,
          lifecycle=ReportLifecycle(lifecycle),
          entity_id=arguments.get("entity_id") or None,
          sections=False,
        )
    except EntityNotInGraphError as e:
      return {"error": "entity_not_found", "message": str(e)}
    except SQLAlchemyError as e:
      return database_failure("list-reports", e)
    except Exception:
      return unexpected("list-reports")
    # A report's sections are read through `disclosures`, so the list neither
    # reads nor returns them.
    return response.model_dump(
      mode="json", exclude={"reports": {"__all__": {"structures"}}}
    )


class ListReportSharesTool:
  """Where this graph's reports have been shared, newest first."""

  def __init__(self, graph_client):
    self.client = graph_client

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "list-report-shares",
      "description": """Where this graph's reports have been shared: each recipient graph, when, by whom, how many facts it received, and whether the share was revoked. Newest first.

**WHEN TO USE:**
- "Who has our Q3 report?", or "Which graphs did we send reports to?"
- Checking that a share reached its recipient, or that a revoked copy is gone

**PARAMETERS:**
- report_id (optional): one report's shares; omit for every share this graph has made
- include_revoked (optional, default false): also list revoked shares, as history. Without it the list is the copies recipients still hold
- limit (optional, default 100, 1 to 1000) and offset (optional, default 0): one page

**RETURNS:**
`report_shares`: each with `id`, `report_id`, `target_graph_id` and `target_graph_name` (the recipient; the name is null where it is not known), `shared_by` (the user id), `shared_at` (when it was shared, or last shared again), `revoked_at` (null while the recipient holds the copy) and `fact_count`. A recipient shared to, revoked and shared to again has two rows. `pagination` gives the total and whether more follow.

**RELATED TOOLS:**
- list-reports — a report's id and where it stands""",
      "inputSchema": {
        "type": "object",
        "properties": {
          "report_id": {
            "type": "string",
            "description": "One report's shares, by id. Omit for every share.",
          },
          "include_revoked": {"type": "boolean", "default": False},
          "limit": {
            "type": "integer",
            "minimum": 1,
            "maximum": _SHARES_MAX_LIMIT,
            "default": _SHARES_DEFAULT_LIMIT,
          },
          "offset": {
            "type": "integer",
            "minimum": 0,
            "maximum": _SHARES_MAX_OFFSET,
            "default": 0,
          },
        },
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> Any:
    return await run_off_loop(self._execute_sync, arguments)

  def _execute_sync(self, arguments: dict[str, Any]) -> Any:
    try:
      include_revoked = optional_bool(arguments, "include_revoked") or False
      limit = bounded_int(
        arguments,
        "limit",
        default=_SHARES_DEFAULT_LIMIT,
        low=1,
        high=_SHARES_MAX_LIMIT,
      )
      offset = bounded_int(
        arguments, "offset", default=0, low=0, high=_SHARES_MAX_OFFSET
      )
    except ValueError as e:
      return invalid(str(e))
    try:
      with extensions_session(self.client.graph_id) as session:
        return reads_report_shares.list_report_shares(
          session,
          report_id=arguments.get("report_id") or None,
          include_revoked=include_revoked,
          limit=limit,
          offset=offset,
        ).model_dump(mode="json")
    except SQLAlchemyError as e:
      return database_failure("list-report-shares", e)
    except Exception:
      return unexpected("list-report-shares")


class DeleteReportTool:
  """Delete a draft or under-review report and its generated facts."""

  def __init__(self, graph_client, *, ledger: bool = True):
    self.client = graph_client
    # A graph without the ledger holds only reports it received: it neither
    # creates nor regenerates one.
    self.ledger = ledger

  def get_tool_definition(self) -> dict[str, Any]:
    if self.ledger:
      when = """- To remove a draft or under-review report that is wrong or no longer needed
- To clear an abandoned draft before creating a new report for the same period"""
      generated = """
- A generated draft can be deleted; generation does not lock a report, filing does
- A report's open columns follow the ledger on their own; to change its periods, use regenerate-report instead"""
    else:
      when = "- To remove a received report that is wrong or no longer needed"
      generated = ""
    return {
      "name": "delete-report",
      "description": f"""Delete a report that has not been filed, with its generated facts.

**WHEN TO USE:**
{when}

**NOTES:**
- Refused for a filed or archived report: filing makes it a record, and a record is archived, not deleted. Archiving and unarchiving are done by a person{generated}
- Refused while the report is shared to other graphs; revoke the shares first
- Only the report's author can delete it

**RETURNS:** `deleted: true` and the report id.
""",
      "inputSchema": {
        "type": "object",
        "properties": {
          "report_id": {
            "type": "string",
            "description": "The report to delete",
          },
        },
        "required": ["report_id"],
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> Any:
    return await run_off_loop(self._execute_sync, arguments)

  def _execute_sync(self, arguments: dict[str, Any]) -> Any:
    graph_id = self.client.graph_id

    report_id = arguments.get("report_id")
    if not isinstance(report_id, str) or not report_id:
      return {"error": "invalid_input", "message": "report_id is required"}

    access_error = _check_graph_access(graph_id, require_write=True)
    if access_error:
      return access_error

    user_id = _resolve_acting_user(self.client, graph_id)
    if not user_id:
      return {
        "error": "access_denied",
        "message": f"No user found with access to graph {graph_id}",
      }

    try:
      with extensions_session(graph_id) as session:
        deleted = delete_report(
          session,
          report_id,
          user_id,
          acting_user_is_graph_admin=user_is_graph_admin(user_id, graph_id),
        )
    except ReportNotFiledError as e:
      return {"error": "not_allowed", "message": str(e)}
    except NotAuthorizedError:
      return {
        "error": "access_denied",
        "message": "Not authorized to delete this report.",
      }
    except (ReportHasActiveSharesError, RowLockedError) as e:
      return {"error": "conflict", "message": str(e)}
    except SQLAlchemyError as e:
      return database_failure("delete-report", e)
    except Exception as e:
      logger.error(f"delete-report failed for graph_id={graph_id}: {e}")
      return {"error": "command_failed", "message": "delete-report failed"}

    if not deleted:
      return {"error": "not_found", "message": f"Report '{report_id}' not found."}

    # The rows have committed; artifacts go after, never before.
    mark_graph_stale(graph_id, "report_deleted")
    delete_report_artifacts(graph_id, [report_id])
    return {"deleted": True, "report_id": report_id}


_BUNDLE_FORMATS = (
  RdfFlavor.HOLON_JSONLD.value,
  RdfFlavor.HOLON_JSONLD_LINEAGE.value,
  RdfFlavor.DATABOOK.value,
  RdfFlavor.WORKBOOK.value,
  XbrlFlavor.TAVI.value,
  XbrlFlavor.XBRL_2_1.value,
)


class GetReportBundleTool:
  """Presigned link to a published report's serialization bundle."""

  def __init__(self, graph_client, *, ledger: bool = True):
    self.client = graph_client
    # A graph without the ledger holds only reports it received: it neither
    # creates nor regenerates one.
    self.ledger = ledger

  def get_tool_definition(self) -> dict[str, Any]:
    regenerate = "\n  - regenerate-report produces one" if self.ledger else ""
    return {
      "name": "get-report-bundle",
      "description": f"""Get a short-lived download link for a published report, as a file another tool can open.

**WHEN TO USE:**
- To open a report in a local XBRL reader or report viewer that loads a file by URL
- To hand a report to a tool outside this graph as a standards-form document
- To give a person the report as a document they can read (`databook`) or a spreadsheet they can open (`workbook`)

**PARAMETERS:**
- `report_id`: the report. `list-reports` lists them with their `generation_status`
- `format`: `holon-jsonld` (default) is the JSON-LD holon; `holon-jsonld-lineage` the same holon with its `#lineage` graph — the ledger lines, entries and events behind every frozen figure, for this graph's own members, never shared to another graph; `databook` the report as a Markdown document to read, each value linked to its fact in the holon, with the holon named as its source; `workbook` the report as an Excel file, a sheet per section with each line's breakdowns beneath it, every number the reported fact and no formulas; `tavi` the report as Tavi JSON, XBRL International's Project Tavi format; `xbrl-2.1` the XBRL 2.1 package

**RETURNS:** `download_url`, `expires_at`, `content_type`, `format`, and `omitted_content` — what the report carries that this format does not.

**NOTES:**
- The link carries its own credential and expires in five minutes. Pass it straight to a tool that fetches it on this machine, and fetch a new one when it lapses
- Never place the link inside another URL, a browser address, or a message: anyone holding it can download the report until it expires
- Only a report whose generation has finished has a bundle; one still generating, or whose generation failed, is refused{regenerate}
""",
      "inputSchema": {
        "type": "object",
        "properties": {
          "report_id": {
            "type": "string",
            "description": "The published report to link",
          },
          "format": {
            "type": "string",
            "enum": list(_BUNDLE_FORMATS),
            "description": "Serialization to link. Defaults to holon-jsonld.",
          },
        },
        "required": ["report_id"],
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> Any:
    return await run_off_loop(self._execute_sync, arguments)

  def _execute_sync(self, arguments: dict[str, Any]) -> Any:
    graph_id = self.client.graph_id

    report_id = arguments.get("report_id")
    if not isinstance(report_id, str) or not report_id:
      return {"error": "invalid_input", "message": "report_id is required"}
    flavor = arguments.get("format") or RdfFlavor.HOLON_JSONLD.value
    if flavor not in _BUNDLE_FORMATS:
      return {
        "error": "invalid_input",
        "message": f"format must be one of {', '.join(_BUNDLE_FORMATS)}",
      }

    access_error = _check_graph_access(graph_id)
    if access_error:
      return access_error

    try:
      with extensions_session(graph_id) as session:
        response = reads_reports.get_report_download_url(
          session,
          graph_id,
          report_id,
          flavor=flavor,
          actor_id=_resolve_acting_user(self.client, graph_id),
        )
    except reads_reports.ReportBundleNotAvailableError as e:
      return {"error": "not_available", "message": str(e)}
    except reads_reports.BundleSigningError:
      return {
        "error": "command_failed",
        "message": "The report bundle could not be signed; try again.",
      }
    except SQLAlchemyError as e:
      return database_failure("get-report-bundle", e)
    except Exception as e:
      logger.error(f"get-report-bundle failed for graph_id={graph_id}: {e}")
      return {"error": "command_failed", "message": "get-report-bundle failed"}

    if response is None:
      return {"error": "not_found", "message": f"Report '{report_id}' not found."}
    return {"report_id": report_id, **response.model_dump(mode="json")}
