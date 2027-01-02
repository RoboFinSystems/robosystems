"""RoboInvestor operation routes, all declared on one `OperationRegistrar`
(which also generates the MCP tools).

Portfolio and position writes go only through the Portfolio Block envelope
ops; securities are master-data CRUD.
"""

from __future__ import annotations

from typing import cast

from fastapi import APIRouter, Depends, HTTPException

from robosystems.db.extensions import extensions_session
from robosystems.middleware.auth.dependencies import get_current_user_with_graph
from robosystems.middleware.extensions import (
  OperationRegistrar,
  OperationSpec,
)
from robosystems.middleware.graph.types import GRAPH_OR_SUBGRAPH_ID_PATTERN
from robosystems.middleware.operations import (
  IdempotencyCache,
  IdempotencyKeyConflictError,
  OperationContext,
  OperationEnvelope,
  execute_operation,
  fingerprint_body,
)
from robosystems.middleware.rate_limits import subscription_aware_rate_limit_dependency
from robosystems.models.api.extensions.investor import (
  AdjustReportRequest,
  AdjustReportResponse,
  CreateIssuerRequest,
  CreatePortfolioBlockRequest,
  CreateReportUploadRequest,
  CreateReportUploadResponse,
  CreateSecurityRequest,
  DeletePortfolioBlockOperation,
  DeletePortfolioBlockResponse,
  DeleteResult,
  DeleteSecurityOperation,
  DisposeCheckRequest,
  DisposeCheckResponse,
  IngestReportRequest,
  IngestReportResponse,
  IssuerResponse,
  PortfolioBlockEnvelope,
  PreviewReportMappingRequest,
  PreviewReportMappingResponse,
  ReportMappingResponse,
  ReviewReportMappingRequest,
  ReviewReportMappingResponse,
  SecurityResponse,
  SetReportMappingRequest,
  StandardizeReportRequest,
  StandardizeReportResponse,
  UpdatePortfolioBlockOperation,
  UpdateSecurityOperation,
)
from robosystems.operations.roboinvestor.commands.adjust import (
  adjust_report as cmd_adjust_report,
)
from robosystems.operations.roboinvestor.commands.dispositions import (
  DispositionError,
)
from robosystems.operations.roboinvestor.commands.dispositions import (
  dispose_check as cmd_dispose_check,
)
from robosystems.operations.roboinvestor.commands.portfolio_block import (
  ActivePositionsRequireConfirmationError,
  DuplicateActivePositionError,
  PortfolioNotFoundError,
  PositionNotFoundError,
  PositionPortfolioMismatchError,
  SecurityNotFoundError,
)
from robosystems.operations.roboinvestor.commands.portfolio_block import (
  create_portfolio_block as cmd_create_portfolio_block,
)
from robosystems.operations.roboinvestor.commands.portfolio_block import (
  delete_portfolio_block as cmd_delete_portfolio_block,
)
from robosystems.operations.roboinvestor.commands.portfolio_block import (
  update_portfolio_block as cmd_update_portfolio_block,
)
from robosystems.operations.roboinvestor.commands.report_sources import (
  ReportSourceError,
  ReportSourceNotFoundError,
)
from robosystems.operations.roboinvestor.commands.report_sources import (
  begin_report_upload as cmd_create_report_upload,
)
from robosystems.operations.roboinvestor.commands.reports import (
  IngestRequestError,
  IssuerAlreadyExistsError,
  ReportAlreadyHeldError,
)
from robosystems.operations.roboinvestor.commands.reports import (
  create_issuer as cmd_create_issuer,
)
from robosystems.operations.roboinvestor.commands.reports import (
  ingest_report as cmd_ingest_report,
)
from robosystems.operations.roboinvestor.commands.review import (
  preview_report_mapping as cmd_preview_report_mapping,
)
from robosystems.operations.roboinvestor.commands.review import (
  review_report_mapping as cmd_review_report_mapping,
)
from robosystems.operations.roboinvestor.commands.securities import (
  EntityNotFoundError,
)
from robosystems.operations.roboinvestor.commands.securities import (
  SecurityNotFoundError as SecurityMasterNotFoundError,
)
from robosystems.operations.roboinvestor.commands.securities import (
  create_security as cmd_create_security,
)
from robosystems.operations.roboinvestor.commands.securities import (
  soft_delete_security as cmd_soft_delete_security,
)
from robosystems.operations.roboinvestor.commands.securities import (
  update_security as cmd_update_security,
)
from robosystems.operations.roboinvestor.commands.standardize import (
  ReviewedMappingError,
  ReviewedReportError,
  StandardizeError,
)
from robosystems.operations.roboinvestor.commands.standardize import (
  set_report_mapping as cmd_set_report_mapping,
)
from robosystems.operations.roboinvestor.commands.standardize import (
  standardize_report as cmd_standardize_report,
)
from robosystems.operations.roboledger.commands.report_import import (
  ReportImportEntityNotFoundError,
  ReportImportRefusedError,
)
from robosystems.operations.taxonomy_block.validators import (
  TaxonomyBlockValidationError,
)

router = APIRouter()

# One tag per job, in the order a fund does them.
_OP_TAG = "RoboInvestor: Portfolios"
_REPORTS_TAG = "RoboInvestor: Received Reports"
_STANDARDIZATION_TAG = "RoboInvestor: Standardization"
_RATE_LIMIT = Depends(subscription_aware_rate_limit_dependency)


def _not_initialized_404() -> HTTPException:
  """Registrar surfaces this when the extensions schema hasn't materialized."""
  return HTTPException(status_code=404, detail="Investor module not initialized.")


def _ctx(
  *,
  graph_id: str,
  user_id: str,
  op: str,
  idempotency_key: str | None,
  body: object,
) -> OperationContext:
  return OperationContext(
    domain="roboinvestor",
    operation_name=op,
    graph_id=graph_id,
    user_id=user_id,
    idempotency_key=idempotency_key,
    body_fingerprint=fingerprint_body(body),
  )


async def _dispatch(
  ctx: OperationContext,
  runner,
  cache: IdempotencyCache,
  on_fresh_success=None,
) -> OperationEnvelope:
  """Run `execute_operation` and translate idempotency conflicts to 409."""
  try:
    return await execute_operation(
      ctx, runner, idempotency_cache=cache, on_fresh_success=on_fresh_success
    )
  except IdempotencyKeyConflictError as exc:
    raise HTTPException(status_code=409, detail=str(exc))


_registrar = OperationRegistrar(
  router=router,
  domain="roboinvestor",
  tag=_OP_TAG,
  rate_limit_dep=_RATE_LIMIT,
  ctx_builder=_ctx,
  dispatcher=_dispatch,
  session_factory=extensions_session,
  schema_missing_404=_not_initialized_404,
  user_dep=get_current_user_with_graph,
  graph_id_pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN,
  extension="roboinvestor",
)


# ── Portfolio Block ───────────────────────────────────────────────────────

create_portfolio_block_op = _registrar.register(
  OperationSpec(
    name="create-portfolio-block",
    summary="Create Portfolio Block",
    description=(
      "Create a portfolio with optional initial positions in a single "
      "atomic envelope. Each position references an existing security; "
      "this operation never mints securities (use `create-security`). "
      "Whole envelope validates before any write."
    ),
    command=cmd_create_portfolio_block,
    request_model=CreatePortfolioBlockRequest,
    result_type=PortfolioBlockEnvelope,
    error_map={
      SecurityNotFoundError: (404, lambda e: f"Security not found: {e}"),
      DuplicateActivePositionError: (409, str),
    },
    mark_stale_reason="portfolio_block_created",
  )
)

update_portfolio_block_op = _registrar.register(
  OperationSpec(
    name="update-portfolio-block",
    summary="Update Portfolio Block",
    description=(
      "Patch portfolio fields and apply position deltas (`add` / "
      "`update` / `dispose`) atomically. Partial failures roll back."
    ),
    command=cmd_update_portfolio_block,
    request_model=UpdatePortfolioBlockOperation,
    result_type=PortfolioBlockEnvelope,
    error_map={
      PortfolioNotFoundError: (404, lambda _e: "Portfolio not found."),
      PositionNotFoundError: (404, lambda e: f"Position not found: {e}"),
      PositionPortfolioMismatchError: (409, str),
      SecurityNotFoundError: (404, lambda e: f"Security not found: {e}"),
      DuplicateActivePositionError: (409, str),
    },
    mark_stale_reason="portfolio_block_updated",
  )
)

delete_portfolio_block_op = _registrar.register(
  OperationSpec(
    name="delete-portfolio-block",
    summary="Delete Portfolio Block",
    description=(
      "Cascade-delete the portfolio plus all of its positions. When "
      "active positions exist, the request must include "
      "`confirm_active_positions: true` — safety belt to prevent "
      "accidental cascade. Disposed-only portfolios delete without "
      "the flag."
    ),
    command=cmd_delete_portfolio_block,
    request_model=DeletePortfolioBlockOperation,
    result_type=DeletePortfolioBlockResponse,
    error_map={
      PortfolioNotFoundError: (404, lambda _e: "Portfolio not found."),
      ActivePositionsRequireConfirmationError: (
        409,
        lambda e: (
          f"Portfolio has "
          f"{cast(ActivePositionsRequireConfirmationError, e).active_count} "
          "active position(s); set confirm_active_positions=true to cascade-delete."
        ),
      ),
    },
    mark_stale_reason="portfolio_block_deleted",
    requires_created_by=False,
  )
)


# ── Security (Master Data CRUD) ───────────────────────────────────────────

create_security_op = _registrar.register(
  OperationSpec(
    name="create-security",
    summary="Create Security",
    description=(
      "Register a security (common stock, preferred stock, warrant, "
      "convertible note, etc.) in this graph's registry. Its `entity_id` "
      "is the issuer, not the holder; a portfolio's `entity_id` is the "
      "owner. Optionally cross-links to the issuer's own graph via "
      "`source_graph_id` for mutual-handshake attribution."
    ),
    command=cmd_create_security,
    request_model=CreateSecurityRequest,
    result_type=SecurityResponse,
    error_map={EntityNotFoundError: (404, lambda _e: "Entity not found.")},
    mark_stale_reason="security_created",
  )
)

update_security_op = _registrar.register(
  OperationSpec(
    name="update-security",
    summary="Update Security",
    description=(
      "Update mutable fields on a security (name, type, subtype, terms, "
      "share counts, entity linkage). Unset fields are ignored."
    ),
    command=cmd_update_security,
    request_model=UpdateSecurityOperation,
    result_type=SecurityResponse,
    error_map={SecurityMasterNotFoundError: (404, lambda _e: "Security not found.")},
    mark_stale_reason="security_updated",
    requires_created_by=False,
  )
)

delete_security_op = _registrar.register(
  OperationSpec(
    name="delete-security",
    summary="Delete Security",
    description=(
      "Soft-delete the security (`is_active=false`). Historical positions "
      "referencing it remain valid."
    ),
    command=cmd_soft_delete_security,
    request_model=DeleteSecurityOperation,
    result_type=DeleteResult,
    error_map={SecurityMasterNotFoundError: (404, lambda _e: "Security not found.")},
    mark_stale_reason="security_deleted",
    requires_created_by=False,
  )
)


# ── Issuers and received reports ──────────────────────────────────────────


def _amount(value: object) -> str:
  if not isinstance(value, (int, float)):
    return str(value)
  return f"{value:,.0f}" if float(value).is_integer() else f"{value:,.2f}"


def _reason(problem: dict) -> str:
  """One refusal reason as a sentence, with its amounts written out."""
  if problem.get("code") == "does_not_foot":
    column = ", ".join(
      f"{axis} {member}" for axis, member in (problem.get("breakdown") or {}).items()
    )
    at = ", ".join(str(part) for part in (problem.get("when"), column) if part)
    when = f" ({at})" if at else ""
    terms = "".join(
      f" {'+' if (term.get('weight') or 0) >= 0 else '-'} {term.get('concept')} "
      f"{_amount(term.get('value'))}"
      for term in problem.get("terms") or []
    )
    return (
      f"{problem.get('concept')}{when} is reported as "
      f"{_amount(problem.get('reported'))} and its terms sum to "
      f"{_amount(problem.get('computed'))}{':' + terms if terms else ''}."
    )
  if problem.get("code") == "does_not_balance":
    return (
      f"Total assets are {_amount(problem.get('assets'))} and total liabilities "
      f"and equity are {_amount(problem.get('liabilities_and_equity'))}."
    )
  return str(problem.get("message"))


_PERIODS_NAMED = 4


def _refusal(exc: ReportImportRefusedError) -> str:
  """Every reason once. A total that fails in several periods is written out
  for its latest one, with the others named: a report with history would
  otherwise repeat the same sentence per period. A column is its own total: a
  budget that fails is not another period of the actual."""
  groups: dict[object, list[dict]] = {}
  for index, problem in enumerate(exc.problems):
    by_total = problem.get("code") == "does_not_foot" and problem.get("concept")
    column = tuple(sorted((problem.get("breakdown") or {}).items()))
    key = (problem["concept"], column) if by_total else index
    groups.setdefault(key, []).append(problem)
  reasons = []
  for problems in groups.values():
    latest = max(problems, key=lambda p: str(p.get("when") or ""))
    reason = _reason(latest)
    others = sorted(
      str(p["when"]) for p in problems if p is not latest and p.get("when")
    )
    if others:
      # Name a few; a total that fails everywhere is one mistake, not many.
      named = f": {', '.join(others)}" if len(others) <= _PERIODS_NAMED else ""
      reason += f" It also does not foot in {len(others)} other period(s){named}."
    reasons.append(reason)
  return f"The report was not loaded. {' '.join(reasons)}"


create_issuer_op = _registrar.register(
  OperationSpec(
    name="create-issuer",
    tag=_REPORTS_TAG,
    summary="Create Issuer",
    description=(
      "Add a company the fund holds or follows that keeps its books "
      "elsewhere. The issuer is an entity in this graph: securities attach "
      "to it with `create-security`, and its reports with `ingest-report`. A "
      "company that shares a report in from its own graph gets its entity "
      "from the share, so it needs no issuer created here."
    ),
    command=cmd_create_issuer,
    request_model=CreateIssuerRequest,
    result_type=IssuerResponse,
    error_map={IssuerAlreadyExistsError: (409, str)},
    mark_stale_reason="issuer_created",
  )
)

create_report_upload_op = _registrar.register(
  OperationSpec(
    name="create-report-upload",
    tag=_REPORTS_TAG,
    summary="Create Report Upload",
    description=(
      "Start uploading a report file that is too large to pass as text: a "
      "holon (`.holon.jsonld`) or a Tavi model (`.tavi.json`), gzipped "
      "(`.gz`) or not, at most 25 MB unpacked. Returns an `upload_id` and an "
      "`upload_command` that PUTs the file straight to storage, so nothing "
      "passes through the caller. Run the command, then call `ingest-report` "
      "with the `upload_id`. Nothing is recorded by this call; an upload "
      "never loaded expires. Needs a shell and the file on disk. A listed "
      "company's filing needs no upload: give `ingest-report` a `filing`."
    ),
    command=cmd_create_report_upload,
    request_model=CreateReportUploadRequest,
    result_type=CreateReportUploadResponse,
    requires_graph_id=True,
    error_map={ReportSourceError: (422, str)},
  )
)

ingest_report_op = _registrar.register(
  OperationSpec(
    name="ingest-report",
    tag=_REPORTS_TAG,
    summary="Ingest Report",
    description=(
      "Load a report a company sent onto its entity. Give the report as "
      "`holon` (the text of a `.holon.jsonld` file), as `tavi` (the text of a "
      "`.tavi.json` file) or as `report` (rows read from a PDF or a "
      "workbook: each value with the page or cell it came from). A file too "
      "large to pass as text goes by reference: `upload_id`, for a holon or "
      "Tavi file uploaded with `create-report-upload`, or `filing`, for a "
      "listed company's annual or quarterly filing by ticker, read from its "
      "published holon. Rows and "
      "Tavi JSON are turned into a holon here. For rows, a balance sheet or "
      "an income statement named without its lines is laid out from the "
      "library, so only the values need sending. The "
      "holon is checked before anything is written: every value resolves, "
      "duplicate values agree, every total foots to its terms, and total "
      "assets equal total liabilities and equity. A report that fails is "
      "refused with each reason and nothing is loaded. One that passes is "
      "stored as the record of what was received, and its facts become "
      "queryable from every holding in the company. A second ingest for the "
      "same entity, period end and kind replaces the first, and the result "
      "names the report replaced (`replaced_report_ids`) and the standardized "
      "reports made from it (`stale_standardized_report_ids`). Set "
      "`replace_existing` to false to have that ingest refused with HTTP "
      "409 instead, with the earlier report named and nothing changed. Set "
      "`dry_run` to "
      "run the checks and see what would load, and what it would replace, "
      "without writing. A value that "
      "belongs to a column or a breakdown (a fund, a segment) loads as a "
      "fact tied to the axis and member it names, beside the totals, so a "
      "report stated wholly in columns, such as a government's statements, "
      "loads whole. `check_breakdowns` foots each column as well as the "
      "totals."
    ),
    command=cmd_ingest_report,
    request_model=IngestReportRequest,
    result_type=IngestReportResponse,
    requires_graph_id=True,
    error_map={
      IngestRequestError: (422, str),
      ReportAlreadyHeldError: (409, str),
      ReportSourceError: (422, str),
      ReportSourceNotFoundError: (404, str),
      ReportImportEntityNotFoundError: (404, str),
      ReportImportRefusedError: (422, _refusal),
      TaxonomyBlockValidationError: (422, str),
    },
    mark_stale_reason="report_ingested",
  )
)

set_report_mapping_op = _registrar.register(
  OperationSpec(
    name="set-report-mapping",
    tag=_STANDARDIZATION_TAG,
    summary="Set Report Mapping",
    description=(
      "Store how one company's reported lines map into a framework the fund "
      "loaded as a taxonomy block of its own (`create-taxonomy-block`). Each rule fills one framework "
      "line from the as-reported lines named, each with a sign; their sum "
      "becomes one fact. A reported line feeds one framework line only. A "
      "framework line with no terms says why: the company has none, or "
      "states it somewhere not read yet. `ties` name the totals the company "
      "reported that the framework also computes, which must agree. Setting "
      "a mapping again replaces the company's earlier one for the framework "
      "and counts its version up; the new version has a new `mapping_id` and "
      "the earlier id no longer names a mapping. A version is a draft until a person "
      "reviews it (`review-report-mapping`). The result names the mapping "
      "replaced, whether it had been reviewed and the standardized reports "
      "made through it (`replaced`). Set `replace_reviewed` to false to "
      "have the call refused with HTTP 409 when the earlier mapping has "
      "been reviewed, with that mapping named and nothing changed."
    ),
    command=cmd_set_report_mapping,
    request_model=SetReportMappingRequest,
    result_type=ReportMappingResponse,
    # The reviewed-mapping refusal is a kind of StandardizeError, so it is
    # named first.
    error_map={ReviewedMappingError: (409, str), StandardizeError: (422, str)},
    mark_stale_reason="report_mapping_set",
  )
)

standardize_report_op = _registrar.register(
  OperationSpec(
    name="standardize-report",
    tag=_STANDARDIZATION_TAG,
    summary="Standardize Report",
    description=(
      "Project a received report through its company's mapping into the "
      "framework. A framework line is the signed sum of the reported lines "
      "mapped to it; a framework total is computed from the framework's own "
      "calculation arcs. Checked before anything is stored: no reported line "
      "is counted inside another the framework adds to it, the framework's "
      "identities hold, each total the company reported ties to the one "
      "computed, and every value on the face of the report is accounted "
      "for or listed. The face is the report's primary statements, known by "
      "their type or, in a filing, by their titles; where none is found a "
      "warning says the first and last of these were not checked. A check allows the rounding the report's own values "
      "state. In a statement the period does not state, a line with no "
      "reported value is not available, never zero. A result that passes is stored as a second report on "
      "the company, in the framework's names, each fact naming the received "
      "facts it was made from. The framework's metrics are computed over "
      "the stored values in the same call, for each period stored, and "
      "returned; a dry run stores nothing and returns none. The company "
      "keeps one standardized report for a period and framework: a store "
      "replaces the earlier one and names it in `replaced`, with the "
      "mapping version it was made through and whether that version has "
      "been reviewed, before or after the report was made; a dry run names "
      "what a store would replace. Set "
      "`replace_reviewed` to false to have the call refused with HTTP 409 "
      "when that earlier report was made through a reviewed mapping, with "
      "the report named and nothing changed."
    ),
    command=cmd_standardize_report,
    request_model=StandardizeReportRequest,
    result_type=StandardizeReportResponse,
    requires_graph_id=True,
    # The reviewed-report refusal is a kind of StandardizeError, so it is
    # named first.
    error_map={
      ReviewedReportError: (409, str),
      StandardizeError: (422, str),
      ReportImportRefusedError: (422, _refusal),
    },
    mark_stale_reason="report_standardized",
  )
)

adjust_report_op = _registrar.register(
  OperationSpec(
    name="adjust-report",
    tag=_STANDARDIZATION_TAG,
    summary="Adjust Report",
    description=(
      "Record an analyst's adjustment on one line of a standardized report: "
      "an amount, a reason and a category, for that company and period. "
      "Nothing reported or standardized is changed. The adjusted values (the "
      "line, and each total above it in its own statement) are kept in the "
      "framework's adjusted view, and the framework's metrics are computed "
      "over that view in the same call, so each metric is returned twice: "
      "reported and adjusted. An adjustment carries no tax effect and "
      "nothing to another statement. `supersedes` replaces an earlier "
      "adjustment, or withdraws it when no new one is given; the earlier one "
      "stays in the period's register. `accept` records that the caller has "
      "read a standing adjustment and accepts it, for one an AI operator "
      "proposed (`suggested_by`); an adjustment moves the adjusted values "
      "from the moment it is recorded, and acceptance says who stands behind "
      "it. An adjustment belongs to the company and the period: "
      "standardizing the report again applies it to the new values, and one "
      "that no longer moves anything is named. With none of these, the call "
      "returns what stands and writes nothing."
    ),
    command=cmd_adjust_report,
    request_model=AdjustReportRequest,
    result_type=AdjustReportResponse,
    error_map={StandardizeError: (422, str)},
    mark_stale_reason="report_adjusted",
  )
)

dispose_check_op = _registrar.register(
  OperationSpec(
    name="dispose-check",
    tag=_REPORTS_TAG,
    summary="Dispose Check",
    description=(
      "Record a judgement on a total a received report states that does not "
      "foot: a category and a reason, with who and when. It changes no "
      "number and no result; the check still fails, and reads as looked at. "
      "A disposition is kept by company, total and calculation group, so "
      "loading the report again keeps it; when the difference is no longer "
      "the one it was judged on, it is returned as not holding. `supersedes` "
      "replaces an earlier disposition, or withdraws it when no new one is "
      "given; the earlier one stays in the company's register. `accept` "
      "records that the caller has read a standing disposition and accepts "
      "it, for one an AI operator drafted (`suggested_by`). With none of "
      "these, the call returns the report's failing checks and what stands "
      "on each."
    ),
    command=cmd_dispose_check,
    request_model=DisposeCheckRequest,
    result_type=DisposeCheckResponse,
    error_map={DispositionError: (422, str)},
    mark_stale_reason="check_disposed",
  )
)

preview_report_mapping_op = _registrar.register(
  OperationSpec(
    name="preview-report-mapping",
    tag=_STANDARDIZATION_TAG,
    summary="Preview Report Mapping",
    description=(
      "Read a company's mapping as a reviewer needs it, storing nothing: "
      "each framework line in statement order, the reported lines that fill "
      "it with their signs, any note, and whether the mapping is a draft or "
      "reviewed, by whom and when. With a received report of the company, "
      "each line and each reported term also carries its value in every "
      "period the report states, and `by_period` gives the checks of a dry "
      "run and the face values the mapping leaves for each. Show it to the person before "
      "asking them to review the mapping."
    ),
    command=cmd_preview_report_mapping,
    request_model=PreviewReportMappingRequest,
    result_type=PreviewReportMappingResponse,
    requires_graph_id=True,
    error_map={
      StandardizeError: (422, str),
      ReportImportRefusedError: (422, _refusal),
    },
  )
)

review_report_mapping_op = _registrar.register(
  OperationSpec(
    name="review-report-mapping",
    tag=_STANDARDIZATION_TAG,
    summary="Review Report Mapping",
    description=(
      "Record a person's review of a company's mapping: `reviewed`, with who "
      "and when and an optional note, or back to `draft`. The review is of "
      "this version; setting the mapping again makes a new version, which "
      "starts unreviewed. Only a person who has read the mapping should "
      "call this: an AI operator proposes, and asks."
    ),
    command=cmd_review_report_mapping,
    request_model=ReviewReportMappingRequest,
    result_type=ReviewReportMappingResponse,
    error_map={StandardizeError: (422, str)},
    mark_stale_reason="report_mapping_reviewed",
  )
)
