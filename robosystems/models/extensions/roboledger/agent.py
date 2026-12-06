"""Agent model — counterparties (customers, vendors, employees, etc.).

REA-aligned: Agent is the counterparty in a business event. Distinct from
Entity (the reporting entity / graph owner). Agents are the external actors
events are exchanged with. ``events.agent_id`` carries a FK to this table.
"""

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import (
  Boolean,
  CheckConstraint,
  DateTime,
  Index,
  String,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.db.extensions import ExtensionsBase
from robosystems.utils.ulid import generate_prefixed_ulid


class Agent(ExtensionsBase):
  __tablename__ = "agents"
  __table_args__ = (
    Index("idx_agents_type", "agent_type"),
    Index(
      "idx_agents_source_external",
      "source",
      "connection_id",
      "external_id",
      unique=True,
      postgresql_where="external_id IS NOT NULL AND connection_id IS NOT NULL",
    ),
    CheckConstraint(
      "agent_type IN ('customer', 'vendor', 'employee', 'owner', "
      "'supplier', 'government', 'lender', 'self', 'other')",
      name="check_agent_type",
    ),
  )

  # Identity — ULID prefix "agt"
  id: Mapped[str] = mapped_column(
    String,
    primary_key=True,
    default=lambda: generate_prefixed_ulid("agt"),
  )
  agent_type: Mapped[str] = mapped_column(String, nullable=False)
  name: Mapped[str] = mapped_column(String, nullable=False)
  legal_name: Mapped[str | None] = mapped_column(String, nullable=True)

  # Economic identifiers
  tax_id: Mapped[str | None] = mapped_column(String, nullable=True)
  registration_number: Mapped[str | None] = mapped_column(String, nullable=True)
  duns: Mapped[str | None] = mapped_column(String, nullable=True)
  lei: Mapped[str | None] = mapped_column(String, nullable=True)

  # Contact
  email: Mapped[str | None] = mapped_column(String, nullable=True)
  phone: Mapped[str | None] = mapped_column(String, nullable=True)
  address: Mapped[Any | None] = mapped_column(JSONB, nullable=True)

  # Source system linkage — (source, external_id) is the dedup key
  source: Mapped[str] = mapped_column(String, nullable=False, default="native")
  external_id: Mapped[str | None] = mapped_column(String, nullable=True)
  # Scopes agents to a connection so two QB connections on one graph don't share agents.
  # Nullable for native / library-origin agents that don't come from a connector.
  connection_id: Mapped[str | None] = mapped_column(String, nullable=True)
  is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
  is_1099_recipient: Mapped[bool] = mapped_column(
    Boolean, nullable=False, default=False
  )

  metadata_: Mapped[Any] = mapped_column(
    "metadata", JSONB, nullable=False, default=dict
  )
  created_at: Mapped[datetime] = mapped_column(
    DateTime, nullable=False, default=lambda: datetime.now(UTC)
  )
  updated_at: Mapped[datetime] = mapped_column(
    DateTime,
    nullable=False,
    default=lambda: datetime.now(UTC),
    onupdate=lambda: datetime.now(UTC),
  )
  created_by: Mapped[str] = mapped_column(String, nullable=False)

  def __repr__(self) -> str:
    return f"<Agent {self.id} {self.agent_type} {self.name!r}>"
