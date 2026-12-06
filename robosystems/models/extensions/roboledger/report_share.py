"""ReportShare model — tracks reports shared to other graphs.

When a CFO publishes a report and shares it with another graph (e.g., a
shareholder's portfolio), this record lives in the SOURCE graph's tenant
schema. The target graph receives a copy of reports + facts
with provenance fields (source_graph_id, source_report_id) so the data survives
rebuilds and materializations.
"""

from datetime import UTC, datetime

from sqlalchemy import DateTime, Index, Integer, String
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.db.extensions import ExtensionsBase
from robosystems.utils.ulid import generate_prefixed_ulid


class ReportShare(ExtensionsBase):
  __tablename__ = "report_shares"
  __table_args__ = (
    Index("idx_report_shares_report", "report_id"),
    Index("idx_report_shares_target", "target_graph_id"),
  )

  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("share")
  )
  report_id: Mapped[str] = mapped_column(String, nullable=False)
  target_graph_id: Mapped[str] = mapped_column(String, nullable=False)
  shared_by: Mapped[str] = mapped_column(String, nullable=False)  # user ID
  shared_at: Mapped[datetime] = mapped_column(
    DateTime, nullable=False, default=lambda: datetime.now(UTC)
  )
  revoked_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
  fact_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)

  def __repr__(self) -> str:
    return f"<ReportShare {self.report_id} → {self.target_graph_id}>"
