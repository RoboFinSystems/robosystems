"""Industry: one node of the industry classification.

Public schema only, and never copied into a tenant: the vocabulary is one global
list, and all a tenant holds is an id on ``Entity.industry``. Seeded from
``frameworks/industries/industries.csv`` by ``robosystems.taxonomy.industries``.
"""

from sqlalchemy import Boolean, CheckConstraint, Index, String
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.db.extensions import ExtensionsBase


class Industry(ExtensionsBase):
  __tablename__ = "industries"
  __table_args__ = (
    Index("idx_industries_parent", "parent_id"),
    CheckConstraint(
      "level IN ('sector', 'subsector', 'industry', 'sub-industry')",
      name="check_industry_level",
    ),
    {"schema": "public"},
  )

  # The slug path: a node's ancestors are its id's prefixes.
  id: Mapped[str] = mapped_column(String, primary_key=True)
  parent_id: Mapped[str | None] = mapped_column(String, nullable=True)
  level: Mapped[str] = mapped_column(String, nullable=False)
  label: Mapped[str] = mapped_column(String, nullable=False)
  # An undivided subsector's one industry, repeating its name.
  carried: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
  # Set on a retired node: the id that stands for it now.
  replaced_by: Mapped[str | None] = mapped_column(String, nullable=True)

  def __repr__(self) -> str:
    return f"<Industry {self.id}>"
