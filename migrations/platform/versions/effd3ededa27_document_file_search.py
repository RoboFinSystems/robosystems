"""document file search

Revision ID: effd3ededa27
Revises: 2876c0237810
Create Date: 2026-12-23 00:37:36.910701

"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision = "effd3ededa27"
down_revision = "2876c0237810"
branch_labels = None
depends_on = None


# The text a section is searched by. A generated column's expression cannot be
# altered in place (PostgreSQL 16), and autogenerate does not see it change, so
# the column and its index are dropped and added back by hand. That rewrites
# every row's vector from its text; no data is lost.
def _hyphens_parted(text: str) -> str:
  return f"regexp_replace({text}, '(\\w)-(?=\\d)', '\\1 ', 'g')"


def _digits_ungrouped(text: str) -> str:
  return f"regexp_replace({text}, '(\\d),(?=\\d{{3}}(\\D|$))', '\\1', 'g')"


def _before(text: str) -> str:
  return _hyphens_parted(text)


def _after(text: str) -> str:
  return _hyphens_parted(_digits_ungrouped(text))


def _search_vector(searchable) -> str:
  label = searchable("coalesce(section_label, '')")
  body = searchable("content")
  return (
    f"setweight(to_tsvector('english', {label}), 'A')"
    f" || setweight(to_tsvector('english', {body}), 'B')"
  )


def _replace_search_vector(expression: str) -> None:
  op.drop_index(
    "idx_document_sections_search",
    table_name="document_sections",
    postgresql_using="gin",
  )
  op.drop_column("document_sections", "search_vector")
  op.add_column(
    "document_sections",
    sa.Column(
      "search_vector",
      postgresql.TSVECTOR(),
      sa.Computed(expression, persisted=True),
      nullable=False,
    ),
  )
  op.create_index(
    "idx_document_sections_search",
    "document_sections",
    ["search_vector"],
    unique=False,
    postgresql_using="gin",
  )


def upgrade() -> None:
  op.add_column("documents", sa.Column("file_page_count", sa.Integer(), nullable=True))
  # A comma that groups thousands is dropped before the text is parsed, so
  # 1,234.56 is one number and a search for 1234.56 finds it.
  _replace_search_vector(_search_vector(_after))


def downgrade() -> None:
  _replace_search_vector(_search_vector(_before))
  op.drop_column("documents", "file_page_count")
