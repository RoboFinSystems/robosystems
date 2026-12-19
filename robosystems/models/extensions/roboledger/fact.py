"""Facts: one element's value for one period, numeric or not.

``fact_type`` discriminates numeric from non-numeric (text-block) facts, and
``ck_facts_value_shape`` requires exactly one of ``value`` / ``string_value``.
Every fact belongs to one FactSet, which is created first.
"""

from datetime import UTC, date, datetime
from typing import Any

from sqlalchemy import (
  CheckConstraint,
  Date,
  DateTime,
  Float,
  ForeignKey,
  Index,
  String,
  Text,
  text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.db.extensions import ExtensionsBase
from robosystems.utils.ulid import generate_prefixed_ulid


class Fact(ExtensionsBase):
  __tablename__ = "facts"
  __table_args__ = (
    Index("idx_facts_element", "element_id"),
    Index("idx_facts_period", "period_start", "period_end"),
    Index("idx_facts_fact_set", "fact_set_id"),
    Index("idx_facts_structure", "structure_id"),
    Index(
      "idx_facts_scope_in_scope",
      "structure_id",
      "period_start",
      postgresql_where=text("fact_scope = 'in_scope'"),
    ),
    CheckConstraint(
      "fact_scope IN ('historical', 'in_scope')",
      name="ck_facts_scope",
    ),
    CheckConstraint(
      "fact_type IN ('Numeric', 'Nonnumeric')",
      name="ck_facts_fact_type",
    ),
    CheckConstraint(
      "value_type IN ('inline', 'external_resource')",
      name="ck_facts_value_type",
    ),
    CheckConstraint(
      "(fact_type = 'Numeric' AND value IS NOT NULL AND string_value IS NULL) OR "
      "(fact_type = 'Nonnumeric' AND string_value IS NOT NULL AND value IS NULL)",
      name="ck_facts_value_shape",
    ),
    CheckConstraint(
      "(fact_type = 'Numeric') = (unit IS NOT NULL)",
      name="ck_facts_unit_shape",
    ),
  )

  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("fact")
  )
  element_id: Mapped[str] = mapped_column(String, nullable=False)
  value: Mapped[float | None] = mapped_column(
    Float, nullable=True
  )  # natural-sign dollars; NULL for Nonnumeric
  string_value: Mapped[str | None] = mapped_column(
    Text, nullable=True
  )  # inline text payload for Nonnumeric
  fact_type: Mapped[str] = mapped_column(String, nullable=False, default="Numeric")
  # Always 'inline' today; 'external_resource' is reserved.
  value_type: Mapped[str] = mapped_column(String, nullable=False, default="inline")
  content_type: Mapped[str | None] = mapped_column(
    String, nullable=True
  )  # MIME, e.g. 'text/markdown'
  # XBRL @decimals for numeric facts. NULL means unspecified; materialize
  # reads a NULL currency amount as cents ('2') and leaves other units NULL.
  decimals: Mapped[str | None] = mapped_column(String, nullable=True)
  period_start: Mapped[date | None] = mapped_column(Date, nullable=True)
  period_end: Mapped[date] = mapped_column(Date, nullable=False)
  period_type: Mapped[str] = mapped_column(
    String, nullable=False
  )  # duration or instant
  # The unit belongs to the fact, never to the concept: a numeric fact has
  # one and a nonnumeric fact has none (``ck_facts_unit_shape``). Stored form:
  # a currency code or ``pure`` / ``shares`` unprefixed, any other measure
  # with its prefix (``rsx:Star``); see ``information_block/units.py``.
  unit: Mapped[str | None] = mapped_column(String, nullable=True)
  entity_id: Mapped[str] = mapped_column(String, nullable=False)
  structure_id: Mapped[str | None] = mapped_column(String, nullable=True)
  fact_set_id: Mapped[str] = mapped_column(
    String, ForeignKey("fact_sets.id", ondelete="CASCADE"), nullable=False
  )
  # "historical" facts are already in opening balances and ignored by close;
  # "in_scope" facts are drafted into entries.
  fact_scope: Mapped[str] = mapped_column(String, nullable=False, default="in_scope")
  # Typed ``FactProvenance`` for this fact alone: how this value was made —
  # a pivot with the accounts it summed, a rollup, a derivation. NULL is
  # *unknown*, never read as the set's descriptor.
  provenance: Mapped[Any | None] = mapped_column(JSONB, nullable=True)
  # When the column this fact sits in froze: its period fully closed, so the
  # value is the record and is never rewritten. NULL is a live column, a
  # cache the report read refreshes as postings land.
  frozen_at: Mapped[datetime | None] = mapped_column(
    DateTime(timezone=True), nullable=True
  )
  created_at: Mapped[datetime] = mapped_column(
    DateTime, nullable=False, default=lambda: datetime.now(UTC)
  )

  def __repr__(self) -> str:
    shown = self.value if self.value is not None else self.string_value
    return f"<Fact {self.element_id} = {shown}>"
