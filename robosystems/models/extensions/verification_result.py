"""VerificationResult model — persisted outcome of a Rule evaluation.

``fact_set_id`` has no FK constraint because the engine may write results
before the FactSet commits; it is NULL for checks run outside a FactSet
(library-time structural checks).
"""

from datetime import UTC, date, datetime
from typing import Any

from sqlalchemy import (
  CheckConstraint,
  Date,
  DateTime,
  ForeignKey,
  Index,
  String,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.db.extensions import ExtensionsBase
from robosystems.utils.ulid import generate_prefixed_ulid


class VerificationResult(ExtensionsBase):
  __tablename__ = "verification_results"
  __table_args__ = (
    Index("idx_verification_results_rule", "rule_id"),
    Index("idx_verification_results_structure", "structure_id"),
    Index("idx_verification_results_fact_set", "fact_set_id"),
    Index("idx_verification_results_evaluated", "evaluated_at"),
    CheckConstraint(
      "status IN ('pass', 'fail', 'error', 'skipped')",
      name="check_verification_result_status",
    ),
  )

  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("vr")
  )

  rule_id: Mapped[str] = mapped_column(String, ForeignKey("rules.id"), nullable=False)
  structure_id: Mapped[str | None] = mapped_column(
    String, ForeignKey("structures.id"), nullable=True
  )
  fact_set_id: Mapped[str | None] = mapped_column(String, nullable=True)
  entity_id: Mapped[str | None] = mapped_column(String, nullable=True)

  # Period scope of the evaluation (matches the FactSet window).
  period_start: Mapped[date | None] = mapped_column(Date, nullable=True)
  period_end: Mapped[date | None] = mapped_column(Date, nullable=True)

  status: Mapped[str] = mapped_column(String, nullable=False)
  message: Mapped[str | None] = mapped_column(String, nullable=True)

  # Engine-side detail (bound variables, evaluated expression, numeric
  # residual, etc.) for diagnostics.
  detail: Mapped[Any] = mapped_column("detail", JSONB, nullable=False, default=dict)

  evaluated_at: Mapped[datetime] = mapped_column(
    DateTime, nullable=False, default=lambda: datetime.now(UTC)
  )
  created_at: Mapped[datetime] = mapped_column(
    DateTime, nullable=False, default=lambda: datetime.now(UTC)
  )
  created_by: Mapped[str] = mapped_column(String, nullable=False, default="system")

  def __repr__(self) -> str:
    return f"<VerificationResult {self.id} rule={self.rule_id} status={self.status}>"
