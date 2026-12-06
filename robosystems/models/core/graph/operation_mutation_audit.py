"""One row per mutating call on a graph, from any surface: the REST API, an
external MCP client, or an in-app AI operator. Arguments are kept only as a
fingerprint, so no tenant ledger content lands in the platform database.

`graph_id` carries no foreign key on purpose: an audit row outlives the
graph it describes.
"""

from datetime import UTC, datetime
from enum import Enum
from typing import Any

from sqlalchemy import DateTime, Float, Index, String
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.database import Base
from robosystems.utils.ulid import generate_prefixed_ulid


class MutationSurface(str, Enum):
  API = "api"  # a REST operation call
  MCP = "mcp"  # an external MCP client (Claude, ChatGPT, any client)
  OPERATOR = "operator"  # an in-app AI operator run, e.g. the console's /do


class OperationMutationAudit(Base):
  __tablename__ = "operation_mutation_audit"

  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("oma")
  )
  occurred_at: Mapped[datetime] = mapped_column(
    DateTime(timezone=True), nullable=False, default=lambda: datetime.now(UTC)
  )
  duration_ms: Mapped[float] = mapped_column(Float, nullable=False)

  graph_id: Mapped[str] = mapped_column(String, nullable=False)
  org_id: Mapped[str | None] = mapped_column(String, nullable=True)
  user_id: Mapped[str | None] = mapped_column(String, nullable=True)

  surface: Mapped[str] = mapped_column(String, nullable=False)
  # The REST operation or the MCP tool name.
  operation_name: Mapped[str] = mapped_column(String, nullable=False)
  status: Mapped[str] = mapped_column(String, nullable=False)
  error_code: Mapped[str | None] = mapped_column(String, nullable=True)

  auth_method: Mapped[str | None] = mapped_column(String, nullable=True)
  api_key_prefix: Mapped[str | None] = mapped_column(String, nullable=True)
  request_id: Mapped[str | None] = mapped_column(String, nullable=True)
  # The REST operation's envelope id, or the operator run's operation id.
  operation_id: Mapped[str | None] = mapped_column(String, nullable=True)
  operator_type: Mapped[str | None] = mapped_column(String, nullable=True)

  arguments_fingerprint: Mapped[str | None] = mapped_column(String(64), nullable=True)
  object_ids: Mapped[Any] = mapped_column(JSONB, nullable=False, default=list)

  __table_args__ = (
    Index("idx_operation_mutation_audit_graph_time", graph_id, occurred_at),
    Index("idx_operation_mutation_audit_user_time", user_id, occurred_at),
    Index("idx_operation_mutation_audit_operation", operation_id),
    Index("idx_operation_mutation_audit_time", occurred_at),
  )
