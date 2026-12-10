"""Investor (roboinvestor) GraphQL resolvers."""

from __future__ import annotations

from datetime import date
from typing import NoReturn

import strawberry
import strawberry.exceptions
from sqlalchemy.exc import ProgrammingError
from strawberry.types import Info

from robosystems.graphql.context import GraphQLContext, require_graph_id, require_user
from robosystems.graphql.execution import log_masked_fault
from robosystems.graphql.resolvers._common import (
  open_extensions_session as _open_session,
)
from robosystems.graphql.resolvers._common import (
  resolve_pagination as _resolve_pagination,
)
from robosystems.graphql.types.investor import (
  AdjustedReport,
  CheckDispositions,
  FrameworkList,
  HoldingsList,
  PortfolioBlock,
  PortfolioList,
  Position,
  PositionList,
  ReportMapping,
  ReportMappingList,
  Security,
  SecurityList,
  StandardizationRecord,
)
from robosystems.operations.roboinvestor.commands.dispositions import (
  DispositionError,
)
from robosystems.operations.roboinvestor.commands.standardize import (
  StandardizeError,
)
from robosystems.operations.roboinvestor.reads import (
  holdings as reads_holdings,
)
from robosystems.operations.roboinvestor.reads import (
  portfolio_block as reads_portfolio_block,
)
from robosystems.operations.roboinvestor.reads import (
  portfolios as reads_portfolios,
)
from robosystems.operations.roboinvestor.reads import (
  positions as reads_positions,
)
from robosystems.operations.roboinvestor.reads import (
  securities as reads_securities,
)
from robosystems.operations.roboinvestor.reads import (
  standardization as reads_standardization,
)


def _raise_investor_not_initialized() -> NoReturn:
  """Raise a typed GraphQL error for an uninitialized investor module.

  Replaces the previous "swallow ValueError/ProgrammingError → return
  null" pattern. Frontends and agents see a clear failure with the
  `INVESTOR_NOT_INITIALIZED` error code instead of an empty result.

  Uses `raise ... from None` so that when called from inside an
  `except (ValueError, ProgrammingError):` block, Python doesn't set
  `__context__` on the new exception. Strawberry's error serializer
  surfaces a chained cause through the `extensions` field, and driver
  output must not reach a client response.
  """
  log_masked_fault("INVESTOR_NOT_INITIALIZED")
  raise strawberry.exceptions.StrawberryGraphQLError(
    message="Investor module not initialized.",
    extensions={"code": "INVESTOR_NOT_INITIALIZED"},
  ) from None


def _raise_not_usable(exc: Exception) -> NoReturn:
  """A request that names a report, mapping or period that cannot be read.
  The message is the domain's own sentence, written for the caller."""
  raise strawberry.exceptions.StrawberryGraphQLError(
    message=str(exc), extensions={"code": "BAD_USER_INPUT"}
  ) from None


@strawberry.type
class InvestorQuery:
  """Read-only fields for the roboinvestor domain.

  Composed into the top-level `Query` root via multiple inheritance.
  """

  # ── Portfolios ──────────────────────────────────────────────────────────

  @strawberry.field
  def portfolios(
    self,
    info: Info[GraphQLContext, None],
    limit: int | None = None,
    offset: int | None = None,
  ) -> PortfolioList | None:
    """Paginated list of portfolios."""
    limit, offset = _resolve_pagination(limit, offset, default_limit=100)
    try:
      with _open_session(info, "roboinvestor") as session:
        response = reads_portfolios.list_portfolios(session, limit=limit, offset=offset)
    except ValueError, ProgrammingError:
      _raise_investor_not_initialized()
    return PortfolioList.from_pydantic(response)

  # ── Securities ──────────────────────────────────────────────────────────

  @strawberry.field
  def securities(
    self,
    info: Info[GraphQLContext, None],
    entity_id: str | None = None,
    security_type: str | None = None,
    is_active: bool | None = None,
    limit: int | None = None,
    offset: int | None = None,
  ) -> SecurityList | None:
    """Paginated list of securities.

    Args:
      entity_id: Filter to securities issued by one entity.
      security_type: Filter by instrument type.
      is_active: Filter on active status. Omit for both.
    """
    limit, offset = _resolve_pagination(limit, offset, default_limit=100)
    try:
      with _open_session(info, "roboinvestor") as session:
        response = reads_securities.list_securities(
          session,
          entity_id=entity_id,
          security_type=security_type,
          is_active=is_active,
          limit=limit,
          offset=offset,
        )
    except ValueError, ProgrammingError:
      _raise_investor_not_initialized()
    return SecurityList.from_pydantic(response)

  @strawberry.field
  def security(
    self,
    info: Info[GraphQLContext, None],
    security_id: str,
  ) -> Security | None:
    """Single security by id.

    Args:
      security_id: The security's id.
    """
    try:
      with _open_session(info, "roboinvestor") as session:
        response = reads_securities.get_security(session, security_id)
    except ValueError, ProgrammingError:
      _raise_investor_not_initialized()
    if response is None:
      return None
    return Security.from_pydantic(response)

  # ── Positions ───────────────────────────────────────────────────────────

  @strawberry.field
  def positions(
    self,
    info: Info[GraphQLContext, None],
    portfolio_id: str | None = None,
    security_id: str | None = None,
    status: str | None = None,
    limit: int | None = None,
    offset: int | None = None,
  ) -> PositionList | None:
    """Paginated list of positions.

    Args:
      portfolio_id: Filter to one portfolio.
      security_id: Filter to holdings of one security.
      status: Filter by position status.
    """
    limit, offset = _resolve_pagination(limit, offset, default_limit=100)
    try:
      with _open_session(info, "roboinvestor") as session:
        response = reads_positions.list_positions(
          session,
          portfolio_id=portfolio_id,
          security_id=security_id,
          status=status,
          limit=limit,
          offset=offset,
        )
    except ValueError, ProgrammingError:
      _raise_investor_not_initialized()
    return PositionList.from_pydantic(response)

  @strawberry.field
  def position(
    self,
    info: Info[GraphQLContext, None],
    position_id: str,
  ) -> Position | None:
    """Single enriched position by id.

    Args:
      position_id: The position's id.
    """
    try:
      with _open_session(info, "roboinvestor") as session:
        response = reads_positions.get_position(session, position_id)
    except ValueError, ProgrammingError:
      _raise_investor_not_initialized()
    if response is None:
      return None
    return Position.from_pydantic(response)

  # ── Holdings (aggregated) ───────────────────────────────────────────────

  @strawberry.field
  def holdings(
    self,
    info: Info[GraphQLContext, None],
    portfolio_id: str,
  ) -> HoldingsList | None:
    """Portfolio positions grouped by entity.

    Args:
      portfolio_id: The portfolio whose positions are grouped by entity.
    """
    try:
      with _open_session(info, "roboinvestor") as session:
        response = reads_holdings.list_holdings(session, portfolio_id)
    except reads_holdings.PortfolioNotFoundError:
      return None
    except ValueError, ProgrammingError:
      _raise_investor_not_initialized()
    return HoldingsList.from_pydantic(response)

  # ── Portfolio Block (molecule envelope) ─────────────────────────────────

  @strawberry.field
  def portfolio_block(
    self,
    info: Info[GraphQLContext, None],
    portfolio_id: str,
  ) -> PortfolioBlock | None:
    """Portfolio-centric molecule: portfolio + active positions + securities + entities.

    Args:
      portfolio_id: The portfolio to assemble the molecule for.
    """
    try:
      with _open_session(info, "roboinvestor") as session:
        response = reads_portfolio_block.get_portfolio_block(session, portfolio_id)
    except reads_holdings.PortfolioNotFoundError:
      return None
    except ValueError, ProgrammingError:
      _raise_investor_not_initialized()
    return PortfolioBlock.from_pydantic(response)

  # ── Standardization ─────────────────────────────────────────────────────

  @strawberry.field
  def frameworks(self, info: Info[GraphQLContext, None]) -> FrameworkList | None:
    """The graph's own frameworks, which received reports are standardized into.

    Each with its statements, its metric blocks, how many lines a mapping
    fills and totals it computes, and how many companies are mapped into it.
    """
    try:
      with _open_session(info, "roboinvestor") as session:
        response = reads_standardization.list_frameworks(session)
    except StandardizeError as exc:
      _raise_not_usable(exc)
    except ValueError, ProgrammingError:
      _raise_investor_not_initialized()
    return FrameworkList.from_pydantic(response)

  @strawberry.field
  def report_mappings(
    self,
    info: Info[GraphQLContext, None],
    entity_id: str | None = None,
    taxonomy_id: str | None = None,
  ) -> ReportMappingList | None:
    """Each company's mapping into a framework, without its rules.

    Args:
      entity_id: Only this company's mappings.
      taxonomy_id: Only mappings into this framework.
    """
    try:
      with _open_session(info, "roboinvestor") as session:
        response = reads_standardization.list_report_mappings(
          session, entity_id=entity_id, taxonomy_id=taxonomy_id
        )
    except ValueError, ProgrammingError:
      _raise_investor_not_initialized()
    return ReportMappingList.from_pydantic(response)

  @strawberry.field
  def report_mapping(
    self,
    info: Info[GraphQLContext, None],
    mapping_id: str,
    report_id: str | None = None,
    face_sections: list[str] | None = None,
  ) -> ReportMapping | None:
    """One mapping as a reviewer reads it.

    Each framework line in statement order with the reported lines that fill
    it. With a received report of the same company, each line and each
    reported term carries its value in every period the report states, and
    `byPeriod` gives the checks of a dry run. Nothing is stored.

    Args:
      mapping_id: The mapping to read.
      report_id: A received report of the mapping's company to read it against.
      face_sections: Names of that report's primary statements, when its
        sections do not say which they are. Without them such a report shows
        no unaccounted values.
    """
    user = require_user(info)
    try:
      with _open_session(info, "roboinvestor") as session:
        response = reads_standardization.get_report_mapping(
          session,
          mapping_id,
          report_id,
          str(user.id),
          require_graph_id(info),
          face_sections,
        )
    except StandardizeError as exc:
      _raise_not_usable(exc)
    except ValueError, ProgrammingError:
      _raise_investor_not_initialized()
    return ReportMapping.from_pydantic(response)

  @strawberry.field
  def standardization(
    self, info: Info[GraphQLContext, None], report_id: str
  ) -> StandardizationRecord | None:
    """How a standardized report was made.

    Its source report, the mapping and its version, the framework and the
    checks. Null for a report that was not made by standardization.

    Args:
      report_id: The standardized report.
    """
    try:
      with _open_session(info, "roboinvestor") as session:
        response = reads_standardization.get_standardization(session, report_id)
    except ValueError, ProgrammingError:
      _raise_investor_not_initialized()
    return StandardizationRecord.from_pydantic(response) if response else None

  @strawberry.field
  def adjusted_report(
    self,
    info: Info[GraphQLContext, None],
    report_id: str,
    period_end: date | None = None,
  ) -> AdjustedReport | None:
    """A standardized report's adjustments for a period, and what they move.

    Every adjustment in the period's register, the lines and totals the
    standing ones move, and each metric reported and adjusted. Nothing is
    written.

    Args:
      report_id: The standardized report.
      period_end: The period, for a report that states several. Omitted, the
        report's own.
    """
    user = require_user(info)
    try:
      with _open_session(info, "roboinvestor") as session:
        response = reads_standardization.get_adjusted_report(
          session, report_id, period_end, str(user.id)
        )
    except StandardizeError as exc:
      _raise_not_usable(exc)
    except ValueError, ProgrammingError:
      _raise_investor_not_initialized()
    return AdjustedReport.from_pydantic(response)

  @strawberry.field
  def check_dispositions(
    self, info: Info[GraphQLContext, None], report_id: str
  ) -> CheckDispositions | None:
    """A received report's totals that do not foot.

    Each with its differences by period, the disposition standing on it and
    whether that still holds. Null for a report that is on no company in this
    graph, such as one shared in from another graph.

    Args:
      report_id: The received report.
    """
    user = require_user(info)
    try:
      with _open_session(info, "roboinvestor") as session:
        response = reads_standardization.get_check_dispositions(
          session, report_id, str(user.id)
        )
    except DispositionError as exc:
      _raise_not_usable(exc)
    except ValueError, ProgrammingError:
      _raise_investor_not_initialized()
    return CheckDispositions.from_pydantic(response) if response else None
