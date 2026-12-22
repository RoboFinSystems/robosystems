"""add document sections

Revision ID: 2876c0237810
Revises: ae84ad3ec334
Create Date: 2026-12-21 21:28:18.065704

"""

import sqlalchemy as sa
from alembic import op
from pgvector.sqlalchemy import Vector
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision = "2876c0237810"
down_revision = "ae84ad3ec334"
branch_labels = None
depends_on = None


def upgrade() -> None:
  # The vector extension is already installed (add_semantic_memories).
  op.create_table(
    "document_sections",
    sa.Column("id", sa.String(), nullable=False),
    sa.Column("document_id", sa.String(), nullable=False),
    sa.Column("graph_id", sa.String(), nullable=False),
    sa.Column("position", sa.Integer(), nullable=False),
    sa.Column("section_id", sa.String(), nullable=True),
    sa.Column("section_label", sa.Text(), nullable=True),
    sa.Column("content", sa.Text(), nullable=False),
    sa.Column("content_length", sa.Integer(), nullable=False),
    sa.Column(
      "origin", sa.String(length=20), server_default="markdown", nullable=False
    ),
    sa.Column("embedding", Vector(384), nullable=True),
    sa.Column(
      "search_vector",
      postgresql.TSVECTOR(),
      sa.Computed(
        "setweight(to_tsvector('english', regexp_replace(coalesce(section_label, ''), '(\\w)-(?=\\d)', '\\1 ', 'g')), 'A') || setweight(to_tsvector('english', regexp_replace(content, '(\\w)-(?=\\d)', '\\1 ', 'g')), 'B')",
        persisted=True,
      ),
      nullable=False,
    ),
    sa.ForeignKeyConstraint(["document_id"], ["documents.id"], ondelete="CASCADE"),
    sa.ForeignKeyConstraint(["graph_id"], ["graphs.graph_id"], ondelete="CASCADE"),
    sa.PrimaryKeyConstraint("id"),
  )
  op.create_index(
    "idx_document_sections_document", "document_sections", ["document_id"], unique=False
  )
  op.create_index(
    "idx_document_sections_embedding",
    "document_sections",
    ["embedding"],
    unique=False,
    postgresql_using="hnsw",
    postgresql_ops={"embedding": "vector_cosine_ops"},
  )
  op.create_index(
    "idx_document_sections_graph", "document_sections", ["graph_id"], unique=False
  )
  op.create_index(
    "idx_document_sections_search",
    "document_sections",
    ["search_vector"],
    unique=False,
    postgresql_using="gin",
  )


def downgrade() -> None:
  op.drop_index(
    "idx_document_sections_search",
    table_name="document_sections",
    postgresql_using="gin",
  )
  op.drop_index("idx_document_sections_graph", table_name="document_sections")
  op.drop_index(
    "idx_document_sections_embedding",
    table_name="document_sections",
    postgresql_using="hnsw",
    postgresql_ops={"embedding": "vector_cosine_ops"},
  )
  op.drop_index("idx_document_sections_document", table_name="document_sections")
  op.drop_table("document_sections")
