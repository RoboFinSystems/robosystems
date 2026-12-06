"""EventHandler model — dynamic rule registry for event → transaction transformation.

Each row declares which events it handles (via match criteria) and how to
produce GL transactions (via the ``transaction_template`` DSL). The handler
engine (``operations/event_block/registry.py`` + ``engine.py``) evaluates
these rows when ``create-event-block`` fires with ``apply_handlers=True``.
"""

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import (
  Boolean,
  CheckConstraint,
  DateTime,
  Float,
  Index,
  Integer,
  String,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.db.extensions import ExtensionsBase
from robosystems.utils.ulid import generate_prefixed_ulid


class EventHandler(ExtensionsBase):
  __tablename__ = "event_handlers"
  __table_args__ = (
    Index("idx_handlers_event_type", "event_type", "is_active"),
    Index("idx_handlers_priority", "priority"),
    Index(
      "idx_handlers_unapproved",
      "approved_by",
      postgresql_where="approved_by IS NULL AND suggested_by = 'ai'",
    ),
    CheckConstraint(
      "origin IN ('hub', 'tenant')",
      name="check_handler_origin",
    ),
  )

  # Identity — ULID prefix "hdl"
  id: Mapped[str] = mapped_column(
    String,
    primary_key=True,
    default=lambda: generate_prefixed_ulid("hdl"),
  )
  name: Mapped[str] = mapped_column(String, nullable=False)
  description: Mapped[str | None] = mapped_column(String, nullable=True)

  # Match criteria (all AND-joined; null = match anything)
  event_type: Mapped[str] = mapped_column(String, nullable=False)
  event_category: Mapped[str | None] = mapped_column(String, nullable=True)
  match_source: Mapped[str | None] = mapped_column(String, nullable=True)
  match_agent_type: Mapped[str | None] = mapped_column(String, nullable=True)
  match_resource_type: Mapped[str | None] = mapped_column(String, nullable=True)
  # Simple JSONPath-like equality map against event.metadata.
  # Accepts both {"foo": "bar"} and {"metadata.foo": "bar"}.
  match_metadata_expression: Mapped[Any | None] = mapped_column(JSONB, nullable=True)

  # DSL — shape: {"transactions": [{"entry_template": {"debit": {...}, "credit": {...}}}]}
  transaction_template: Mapped[Any] = mapped_column(JSONB, nullable=False)

  # Priority + lifecycle
  priority: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
  is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
  # 'hub' = platform-seeded; 'tenant' = customer-defined
  origin: Mapped[str] = mapped_column(String, nullable=False, default="tenant")

  # AI provenance — same pattern as MappingAssociation
  suggested_by: Mapped[str | None] = mapped_column(String, nullable=True)
  confidence: Mapped[float | None] = mapped_column(Float, nullable=True)
  approved_by: Mapped[str | None] = mapped_column(String, nullable=True)
  approved_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)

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
    return f"<EventHandler {self.id} {self.event_type} {self.name!r}>"
