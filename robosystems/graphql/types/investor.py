"""Strawberry types for roboinvestor queries.

`Security`/`SecurityList` are hand-written: `terms: dict` needs the JSON scalar.
"""

from __future__ import annotations

from datetime import datetime
from typing import cast

import strawberry
from strawberry.scalars import JSON

from robosystems.graphql.scalars import BigInt
from robosystems.graphql.types._pydantic import pydantic_type
from robosystems.graphql.types.common import PaginationInfo
from robosystems.models.api.extensions import investor as inv
from robosystems.models.api.extensions.investor import (
  EntityLite as PydanticEntityLite,
)
from robosystems.models.api.extensions.investor import (
  HoldingResponse as PydanticHoldingResponse,
)
from robosystems.models.api.extensions.investor import (
  HoldingSecuritySummary as PydanticHoldingSecuritySummary,
)
from robosystems.models.api.extensions.investor import (
  HoldingsListResponse as PydanticHoldingsListResponse,
)
from robosystems.models.api.extensions.investor import (
  PortfolioBlockEnvelope as PydanticPortfolioBlockEnvelope,
)
from robosystems.models.api.extensions.investor import (
  PortfolioListResponse as PydanticPortfolioListResponse,
)
from robosystems.models.api.extensions.investor import (
  PortfolioResponse as PydanticPortfolioResponse,
)
from robosystems.models.api.extensions.investor import (
  PositionBlock as PydanticPositionBlock,
)
from robosystems.models.api.extensions.investor import (
  PositionListResponse as PydanticPositionListResponse,
)
from robosystems.models.api.extensions.investor import (
  PositionResponse as PydanticPositionResponse,
)
from robosystems.models.api.extensions.investor import (
  SecurityListResponse as PydanticSecurityListResponse,
)
from robosystems.models.api.extensions.investor import (
  SecurityLite as PydanticSecurityLite,
)
from robosystems.models.api.extensions.investor import (
  SecurityResponse as PydanticSecurityResponse,
)

# ── Portfolios ────────────────────────────────────────────────────────────


@pydantic_type(model=PydanticPortfolioResponse, all_fields=True)
class Portfolio:
  """An investment portfolio."""


@pydantic_type(model=PydanticPortfolioListResponse, all_fields=True)
class PortfolioList:
  """Paginated list of portfolios."""


# ── Securities (hand-written: terms: dict needs JSON scalar) ──────────────


@strawberry.type
class Security:
  """An investable security.

  Hand-written because `terms: dict` needs the `JSON` scalar — Strawberry's
  pydantic decorator cannot map an untyped `dict` field.
  """

  id: strawberry.ID
  entity_id: str | None
  entity_name: str | None
  source_graph_id: str | None
  name: str
  security_type: str
  security_subtype: str | None
  terms: JSON
  is_active: bool
  authorized_shares: BigInt | None
  outstanding_shares: BigInt | None
  created_at: datetime
  updated_at: datetime

  @classmethod
  def from_pydantic(cls, row: PydanticSecurityResponse) -> Security:
    return cls(
      id=strawberry.ID(row.id),
      entity_id=row.entity_id,
      entity_name=row.entity_name,
      source_graph_id=row.source_graph_id,
      name=row.name,
      security_type=row.security_type,
      security_subtype=row.security_subtype,
      terms=cast("JSON", row.terms),  # dict → JSON scalar on the wire
      is_active=row.is_active,
      authorized_shares=cast("BigInt | None", row.authorized_shares),
      outstanding_shares=cast("BigInt | None", row.outstanding_shares),
      created_at=row.created_at,
      updated_at=row.updated_at,
    )


@strawberry.type
class SecurityList:
  """Paginated list of securities."""

  securities: list[Security]
  pagination: PaginationInfo

  @classmethod
  def from_pydantic(cls, resp: PydanticSecurityListResponse) -> SecurityList:
    return cls(
      securities=[Security.from_pydantic(s) for s in resp.securities],
      pagination=PaginationInfo.from_pydantic(resp.pagination),
    )


# ── Positions ─────────────────────────────────────────────────────────────


@pydantic_type(model=PydanticPositionResponse, all_fields=True)
class Position:
  """An individual holding — portfolio + security combination."""


@pydantic_type(model=PydanticPositionListResponse, all_fields=True)
class PositionList:
  """Paginated list of positions."""


# ── Holdings (aggregated) ─────────────────────────────────────────────────


@pydantic_type(model=PydanticHoldingSecuritySummary, all_fields=True)
class HoldingSecuritySummary:
  """Per-security line within a holding group."""


@pydantic_type(model=PydanticHoldingResponse, all_fields=True)
class Holding:
  """Positions grouped by entity."""


@pydantic_type(model=PydanticHoldingsListResponse, all_fields=True)
class HoldingsList:
  """Full holdings view for a portfolio."""


# ── Portfolio Block (molecule envelope) ───────────────────────────────────


@pydantic_type(model=PydanticEntityLite, all_fields=True)
class EntityLite:
  """Lightweight entity reference."""

  id: strawberry.ID


@pydantic_type(model=PydanticSecurityLite, all_fields=True)
class SecurityLite:
  """Lightweight security with issuer and cross-graph reference."""

  id: strawberry.ID


@pydantic_type(model=PydanticPositionBlock, all_fields=True)
class PositionBlock:
  """A position with its embedded security."""

  id: strawberry.ID


@pydantic_type(model=PydanticPortfolioBlockEnvelope, all_fields=True)
class PortfolioBlock:
  """Portfolio-centric molecule envelope — portfolio + positions + securities + entities."""

  id: strawberry.ID


# ── Standardization (frameworks, mappings, adjustments, dispositions) ─────
# A field that is a map by period end, or a count by state, is JSON.


@pydantic_type(model=inv.FrameworkStatement, all_fields=True)
class FrameworkStatement:
  pass


@pydantic_type(model=inv.FrameworkSummary, all_fields=True)
class FrameworkSummary:
  pass


@pydantic_type(model=inv.FrameworkListResponse, all_fields=True)
class FrameworkList:
  pass


@pydantic_type(model=inv.StandardizedReportRef, all_fields=True)
class StandardizedReportRef:
  pass


@pydantic_type(model=inv.ReportMappingSummary, all_fields=True)
class ReportMappingSummary:
  pass


@pydantic_type(model=inv.ReportMappingListResponse, all_fields=True)
class ReportMappingList:
  pass


@pydantic_type(model=inv.MappingTerm, all_fields=True)
class MappingTerm:
  pass


@pydantic_type(model=inv.MappingRemainder, all_fields=True)
class MappingRemainder:
  pass


@pydantic_type(model=inv.MappingTie, all_fields=True)
class MappingTie:
  pass


@pydantic_type(model=inv.MappingTermValues, all_fields=True)
class MappingTermValues:
  values: JSON


@pydantic_type(model=inv.FrameworkTerm, all_fields=True)
class FrameworkTerm:
  pass


@pydantic_type(model=inv.MappingRuleView, all_fields=True)
class MappingRuleView:
  values: JSON


@pydantic_type(model=inv.StandardizationCheck, all_fields=True)
class StandardizationCheck:
  pass


@pydantic_type(model=inv.UnaccountedValue, all_fields=True)
class UnaccountedValue:
  pass


@pydantic_type(model=inv.MappingPeriod, all_fields=True)
class MappingPeriod:
  pass


@pydantic_type(model=inv.PreviewReportMappingResponse, all_fields=True)
class ReportMapping:
  pass


@pydantic_type(model=inv.StandardizationRecordPeriod, all_fields=True)
class StandardizationRecordPeriod:
  pass


@pydantic_type(model=inv.StandardizationRecord, all_fields=True)
class StandardizationRecord:
  coverage: JSON


@pydantic_type(model=inv.AdjustmentEntry, all_fields=True)
class AdjustmentEntry:
  pass


@pydantic_type(model=inv.AdjustedLine, all_fields=True)
class AdjustedLine:
  pass


@pydantic_type(model=inv.AdjustedMetric, all_fields=True)
class AdjustedMetric:
  pass


@pydantic_type(model=inv.AdjustReportResponse, all_fields=True)
class AdjustedReport:
  pass


@pydantic_type(model=inv.DispositionEntry, all_fields=True)
class DispositionEntry:
  differences: JSON


@pydantic_type(model=inv.FailingCheck, all_fields=True)
class FailingCheck:
  differences: JSON


@pydantic_type(model=inv.DisposeCheckResponse, all_fields=True)
class CheckDispositions:
  pass
