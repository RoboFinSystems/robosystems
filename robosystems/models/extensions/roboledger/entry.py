"""Journal entries. Each entry balances on its own; a transaction may have
several (posting, payment, reversal, adjustment), except QuickBooks data,
which is 1:1 because QB is pre-journalized."""

from datetime import UTC, date, datetime
from typing import Any

from sqlalchemy import (
  CheckConstraint,
  Date,
  DateTime,
  ForeignKey,
  Index,
  Integer,
  String,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.db.extensions import ExtensionsBase
from robosystems.utils.ulid import generate_prefixed_ulid

# Entry.provenance vocabulary for the CHECK below and every writer. Migrations
# keep their own static snapshot rather than importing this.
ENTRY_PROVENANCE_VALUES = (
  "source_sync",
  "ai_generated",
  "manual_entry",
  "schedule_derived",
  "system_computed",
  "event_handler",
)


# Entry.adjustment_kind vocabulary: what a consolidating entry in a group's
# consolidation entity adjusts (spec ``consolidation`` §4.2). Migrations keep
# their own snapshot.
ADJUSTMENT_KINDS = (
  "elimination_investment",
  "elimination_intercompany",
  "elimination_unrealized_profit",
  "nci_allocation",
  "nci_distribution",
  "equity_method_pickup",
  "equity_method_distribution",
  "acquisition",
  "ownership_change",
  "deconsolidation",
  "translation",
  "manual",
)


class Entry(ExtensionsBase):
  __tablename__ = "entries"
  __table_args__ = (
    Index("idx_entries_transaction", "transaction_id"),
    Index("idx_entries_entity_posting_date", "entity_id", "posting_date"),
    Index("idx_entries_posting_date", "posting_date"),
    Index("idx_entries_status", "status"),
    Index("idx_entries_type", "type"),
    Index(
      "idx_entries_source_structure",
      "source_structure_id",
      postgresql_where="source_structure_id IS NOT NULL",
    ),
    Index(
      "idx_entries_triggered_by_event",
      "triggered_by_event_id",
      postgresql_where="triggered_by_event_id IS NOT NULL",
    ),
    CheckConstraint(
      "status IN ('draft', 'posted', 'reversed', 'shadowed', 'superseded')",
      name="check_entry_status",
    ),
    # An entry is reversed at most once. `reverse_journal_entry` also locks the
    # original so the normal path gets a clean conflict, but this is the
    # guarantee.
    Index(
      "uq_entries_one_reversal_per_original",
      "reversal_of",
      unique=True,
      postgresql_where="reversal_of IS NOT NULL",
    ),
    # One closing entry per schedule per period: concurrent dispatchers (the
    # sweep and a manual `schedule_entry_due`) can both pass the unlocked
    # application check. `posting_date` stands for the period because
    # obligations are minted with `posting_date = period_end`. Manual closing
    # entries have no source_structure_id, and `reversal_of IS NULL` exempts
    # the auto-reversal (keyed on the link because `type` is caller-authored).
    # A different `posting_date` for the same period slips past; the
    # `ScheduleService` row lock covers that.
    Index(
      "uq_entries_one_primary_per_schedule_period",
      "source_structure_id",
      "posting_date",
      unique=True,
      postgresql_where="source_structure_id IS NOT NULL AND reversal_of IS NULL",
    ),
    # One opening balance per entity, whatever writes it. A superseded one is
    # kept beside its replacement.
    Index(
      "uq_entries_one_opening_per_entity",
      "entity_id",
      unique=True,
      postgresql_where="type = 'opening' AND status <> 'superseded'",
    ),
    CheckConstraint(
      "adjustment_kind IN ("
      + ", ".join(f"'{v}'" for v in ADJUSTMENT_KINDS)
      + ") OR adjustment_kind IS NULL",
      name="ck_entries_adjustment_kind",
    ),
    Index(
      "idx_entries_adjustment",
      "adjusts_entity_id",
      "adjustment_kind",
      postgresql_where="adjustment_kind IS NOT NULL",
    ),
    # ``opening`` is the balance sheet a ledger starts from, one per entity,
    # written only by ``record-opening-balance``.
    CheckConstraint(
      "type IN ('standard', 'adjusting', 'closing', 'reversing', 'opening')",
      name="check_entry_type",
    ),
    CheckConstraint(
      "provenance IN ("
      + ", ".join(f"'{v}'" for v in ENTRY_PROVENANCE_VALUES)
      + ") OR provenance IS NULL",
      name="ck_entries_provenance",
    ),
  )

  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("je")
  )
  number: Mapped[str | None] = mapped_column(String, nullable=True)
  idempotency_key: Mapped[str | None] = mapped_column(
    String, unique=True, nullable=True
  )

  # The entity whose books this entry is in. Every line belongs to it; an
  # intercompany event writes one entry per entity.
  entity_id: Mapped[str] = mapped_column(String, nullable=False)

  transaction_id: Mapped[str | None] = mapped_column(
    String, ForeignKey("transactions.id"), nullable=True
  )

  type: Mapped[str] = mapped_column(String, nullable=False, default="standard")
  reversal_of: Mapped[str | None] = mapped_column(
    String, ForeignKey("entries.id"), nullable=True
  )

  # The schedule structure a closing entry came from.
  source_structure_id: Mapped[str | None] = mapped_column(String, nullable=True)

  # The business event that caused this entry. Parallel to
  # transactions.triggered_by_event_id, for entries with no Transaction row.
  triggered_by_event_id: Mapped[str | None] = mapped_column(
    String,
    ForeignKey("events.id", ondelete="RESTRICT", name="fk_entries_triggered_by_event"),
    nullable=True,
  )

  provenance: Mapped[str | None] = mapped_column(
    String, nullable=True
  )  # ENTRY_PROVENANCE_VALUES

  # A consolidating entry's kind (ADJUSTMENT_KINDS) and the entity whose
  # figures it adjusts; only the consolidation entity's entries carry them.
  adjustment_kind: Mapped[str | None] = mapped_column(String, nullable=True)
  adjusts_entity_id: Mapped[str | None] = mapped_column(String, nullable=True)

  posting_date: Mapped[date] = mapped_column(Date, nullable=False)

  memo: Mapped[str | None] = mapped_column(String, nullable=True)

  status: Mapped[str] = mapped_column(String, nullable=False, default="draft")
  posted_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)

  # A posted entry taken out of an open month's books without a reversal
  # (`supersede_entries`): when, and the record of why and what replaced it.
  superseded_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
  supersession: Mapped[Any | None] = mapped_column(JSONB, nullable=True)

  metadata_: Mapped[Any] = mapped_column(
    "metadata", JSONB, nullable=False, default=dict
  )
  version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)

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
    return f"<Entry {self.id} {self.type} {self.status}>"
