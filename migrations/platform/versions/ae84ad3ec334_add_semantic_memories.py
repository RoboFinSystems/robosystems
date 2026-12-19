"""add semantic memories

Revision ID: ae84ad3ec334
Revises: ad12630d778f
Create Date: 2026-12-18 19:25:22.691554

"""

import sqlalchemy as sa
from alembic import op
from pgvector.sqlalchemy import Vector
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision = "ae84ad3ec334"
down_revision = "ad12630d778f"
branch_labels = None
depends_on = None


def upgrade() -> None:
  # pgvector ships with the server (RDS, the pgvector image); enabling it needs
  # no parameter change. Left installed on downgrade.
  op.execute("CREATE EXTENSION IF NOT EXISTS vector")
  op.create_table(
    "semantic_memories",
    sa.Column("id", sa.String(), nullable=False),
    sa.Column("graph_id", sa.String(), nullable=False),
    sa.Column("embedding", Vector(384), nullable=False),
    sa.Column("text", sa.Text(), nullable=False),
    sa.Column("created_at", sa.DateTime(timezone=True), nullable=True),
    sa.Column("updated_at", sa.DateTime(timezone=True), nullable=True),
    sa.Column("created_by", sa.String(), nullable=True),
    sa.Column("source", sa.String(), nullable=True),
    sa.Column("memory_type", sa.String(), nullable=True),
    sa.Column("tags", postgresql.ARRAY(sa.String()), nullable=True),
    sa.Column("source_ref", sa.String(), nullable=True),
    sa.Column("provenance", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
    sa.ForeignKeyConstraint(["graph_id"], ["graphs.graph_id"], ondelete="CASCADE"),
    sa.PrimaryKeyConstraint("id"),
  )
  op.create_index(
    "idx_semantic_memories_graph", "semantic_memories", ["graph_id"], unique=False
  )


def downgrade() -> None:
  op.drop_index("idx_semantic_memories_graph", table_name="semantic_memories")
  op.drop_table("semantic_memories")
  # ### end Alembic commands ###
