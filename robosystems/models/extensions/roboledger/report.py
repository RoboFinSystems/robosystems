"""Report: a named, period-scoped, lockable package of FactSets (one per
Structure), and the unit that materializes to the graph.

Two orthogonal lifecycles: ``generation_status`` (pending → generating →
complete → published) tracks computation; ``filing_status`` (draft →
under_review → filed → archived) tracks review, and ``filed`` is immutable.
A restatement is a new Report linked by ``supersedes_id`` /
``superseded_by_id``.
"""

from datetime import UTC, date, datetime
from typing import Any

from sqlalchemy import (
  Boolean,
  CheckConstraint,
  Date,
  DateTime,
  Float,
  ForeignKey,
  Index,
  Integer,
  String,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.db.extensions import ExtensionsBase
from robosystems.utils.ulid import generate_prefixed_ulid


class Report(ExtensionsBase):
  __tablename__ = "reports"
  __table_args__ = (
    Index("idx_reports_taxonomy", "taxonomy_id"),
    Index("idx_reports_status", "generation_status"),
    Index("idx_reports_filing_status", "filing_status"),
    Index("idx_reports_supersedes", "supersedes_id"),
    Index("idx_reports_entity", "entity_id"),
    CheckConstraint(
      "filing_status IN ('draft', 'under_review', 'filed', 'archived')",
      name="check_report_filing_status",
    ),
    CheckConstraint(
      "origin IN ('authored', 'shared', 'uploaded')",
      name="check_report_origin",
    ),
  )

  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("rpt")
  )
  name: Mapped[str] = mapped_column(String, nullable=False)
  # The entity the report is about. Null on a shared-in copy (the sender's
  # company stands as a linked row) and on reports from before the column,
  # which read as the group parent's.
  entity_id: Mapped[str | None] = mapped_column(String, nullable=True)
  description: Mapped[str | None] = mapped_column(String, nullable=True)

  # Determines which structures (IS, BS, CF) are available.
  taxonomy_id: Mapped[str] = mapped_column(String, nullable=False)

  mapping_id: Mapped[str | None] = mapped_column(String, nullable=True)
  period_type: Mapped[str] = mapped_column(String, nullable=False, default="monthly")
  period_start: Mapped[date | None] = mapped_column(Date, nullable=True)
  period_end: Mapped[date | None] = mapped_column(Date, nullable=True)
  comparative: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)

  # Ordered N-column period specs, e.g. {"start": "2026-01-01", "end":
  # "2026-01-31", "label": "Jan 2026"}; overrides period_start/period_end/
  # comparative when set.
  periods: Mapped[Any | None] = mapped_column(JSONB, nullable=True)

  # ``generation_count`` increments per (re)generation so each exported bundle
  # stays addressable; ``bundle_url`` is the latest anchor (the holon).
  graph_report_id: Mapped[str | None] = mapped_column(String, nullable=True)
  last_generated: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
  generation_status: Mapped[str] = mapped_column(
    String, nullable=False, default="pending"
  )
  generation_count: Mapped[int] = mapped_column(
    Integer, nullable=False, default=0, server_default="0"
  )
  bundle_url: Mapped[str | None] = mapped_column(String, nullable=True)
  # When ``bundle_url``'s holon was built. A live column refreshed after it
  # makes the file stale, and the download restamps before it signs.
  bundle_stamped_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)

  # ``archived`` is for superseded versions.
  filing_status: Mapped[str] = mapped_column(String, nullable=False, default="draft")
  filed_at: Mapped[datetime | None] = mapped_column(
    DateTime(timezone=True), nullable=True
  )
  filed_by: Mapped[str | None] = mapped_column(String, nullable=True)

  supersedes_id: Mapped[str | None] = mapped_column(
    String, ForeignKey("reports.id"), nullable=True
  )
  superseded_by_id: Mapped[str | None] = mapped_column(
    String, ForeignKey("reports.id"), nullable=True
  )

  ai_generated: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
  ai_intent: Mapped[str | None] = mapped_column(String, nullable=True)
  ai_workspace_id: Mapped[str | None] = mapped_column(String, nullable=True)
  ai_confidence: Mapped[float | None] = mapped_column(Float, nullable=True)

  # How the report came to be here: ``authored`` from this graph's own books,
  # ``shared`` in from another graph, or ``uploaded`` as a file. Anything but
  # ``authored`` is received: its stored artifact is the record and is never
  # rebuilt from the rows.
  origin: Mapped[str] = mapped_column(
    String, nullable=False, default="authored", server_default="authored"
  )

  # Set on reports received from another graph.
  source_graph_id: Mapped[str | None] = mapped_column(String, nullable=True)
  source_report_id: Mapped[str | None] = mapped_column(String, nullable=True)
  shared_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)

  metadata_: Mapped[Any] = mapped_column(
    "metadata", JSONB, nullable=False, default=dict
  )

  @property
  def is_received(self) -> bool:
    """Whether the report came from outside this graph's own books."""
    return self.origin != "authored"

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
    return f"<Report {self.name} {self.taxonomy_id}>"
