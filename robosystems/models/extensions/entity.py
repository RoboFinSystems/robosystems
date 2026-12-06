"""Business entities. A graph is a reporting group: one group parent
(``is_parent``), the subsidiaries under it (``parent_entity_id``), each
keeping its own books, and ``linked`` rows for other graphs' companies
received with a shared report. Connector-sourced rows are populated from
CompanyInfo; native rows are user-edited."""

from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import (
  Boolean,
  Date,
  DateTime,
  ForeignKey,
  Index,
  Integer,
  Numeric,
  String,
  text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.config.constants import ReportingStyleConstants
from robosystems.db.extensions import ExtensionsBase
from robosystems.utils.ulid import generate_prefixed_ulid


class Entity(ExtensionsBase):
  __tablename__ = "entities"
  __table_args__ = (
    Index("idx_entities_source", "source"),
    Index("idx_entities_status", "status"),
    Index("idx_entities_parent", "parent_entity_id"),
    # A ticker is unique among the graph's own entities, case apart; a
    # linked row carries its source graph's and is not held to it.
    Index(
      "uq_entities_ticker_own",
      text("lower(ticker)"),
      unique=True,
      postgresql_where=text("source <> 'linked'"),
    ),
  )

  id: Mapped[str] = mapped_column(
    String,
    primary_key=True,
    default=lambda: generate_prefixed_ulid("ent"),
  )
  name: Mapped[str] = mapped_column(String, nullable=False)
  legal_name: Mapped[str | None] = mapped_column(String)
  uri: Mapped[str | None] = mapped_column(String)

  cik: Mapped[str | None] = mapped_column(String)
  ticker: Mapped[str | None] = mapped_column(String)
  exchange: Mapped[str | None] = mapped_column(String)
  sic: Mapped[str | None] = mapped_column(String)
  sic_description: Mapped[str | None] = mapped_column(String)
  category: Mapped[str | None] = mapped_column(String)
  state_of_incorporation: Mapped[str | None] = mapped_column(String)
  fiscal_year_end: Mapped[str | None] = mapped_column(String)
  tax_id: Mapped[str | None] = mapped_column(String)
  lei: Mapped[str | None] = mapped_column(String)

  industry: Mapped[str | None] = mapped_column(String)
  entity_type: Mapped[str | None] = mapped_column(
    String
  )  # corporation, llc, partnership, subsidiary
  phone: Mapped[str | None] = mapped_column(String)

  # The Reporting Style Structure this entity presents under (equity form
  # etc.). Per entity, not per graph, so subsidiaries can differ. Defaulted
  # from ``entity_type`` at creation.
  reporting_style_id: Mapped[str] = mapped_column(
    String,
    nullable=False,
    default=ReportingStyleConstants.DEFAULT_STYLE_ID,
  )
  website: Mapped[str | None] = mapped_column(String)
  status: Mapped[str] = mapped_column(String, nullable=False, default="active")

  is_parent: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
  parent_entity_id: Mapped[str | None] = mapped_column(
    String, ForeignKey("entities.id"), nullable=True
  )
  # The parent's share of this entity, as a percent. Null on the group parent
  # and on linked counterparties.
  ownership_pct: Mapped[Decimal | None] = mapped_column(Numeric(7, 4), nullable=True)
  # How the consolidated statements treat the entity: ``full`` sums its books
  # and carries an outside owner's share as noncontrolling interest,
  # ``equity`` collapses it to one investment and one income line, ``cost``
  # carries an investment, ``none`` is the group parent, the consolidation
  # entity and a linked counterparty. Defaulted from ``ownership_pct`` at
  # creation and set by a person where control is not the percentage.
  consolidation_method: Mapped[str] = mapped_column(
    String, nullable=False, default="none", server_default="none"
  )
  # ``operating`` keeps a company's books; ``consolidation`` holds the
  # consolidating entries that only the consolidated statements read.
  entity_role: Mapped[str] = mapped_column(
    String, nullable=False, default="operating", server_default="operating"
  )
  # Membership in the group, by month: null ``joined_on`` is a member since
  # the beginning, null ``left_on`` a member still.
  joined_on: Mapped[date | None] = mapped_column(Date, nullable=True)
  left_on: Mapped[date | None] = mapped_column(Date, nullable=True)

  source: Mapped[str] = mapped_column(
    String, nullable=False, default="native"
  )  # native, quickbooks, xero
  # Provenance of the row, descriptive only. For QuickBooks the loader writes
  # CompanyInfo's own Id (always "1"), not the realm, which the connection holds.
  source_id: Mapped[str | None] = mapped_column(String)
  connection_id: Mapped[str | None] = mapped_column(String)

  address_line1: Mapped[str | None] = mapped_column(String)
  address_city: Mapped[str | None] = mapped_column(String)
  address_state: Mapped[str | None] = mapped_column(String)
  address_postal_code: Mapped[str | None] = mapped_column(String)
  address_country: Mapped[str | None] = mapped_column(String, default="US")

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
