"""Searchable sections of a user graph's documents.

Derived, never authored: every row can be rebuilt from its document, so the
table is replaced whenever the document changes and goes with it on delete.
One table for every graph, with tenancy as a mandatory filter. Written by
``operations/document_service`` and read by ``operations/search``.
"""

from pgvector.sqlalchemy import Vector
from sqlalchemy import Computed, ForeignKey, Index, Integer, String, Text
from sqlalchemy.dialects.postgresql import TSVECTOR
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.database import Model

EMBEDDING_DIM = 384

# A section of a text document.
ORIGIN_MARKDOWN = "markdown"
# One page of a stored file that is indexed for search.
ORIGIN_FILE_PAGE = "file_page"

# The text search configuration every statement must share with the column.
TEXT_SEARCH_CONFIG = "english"


def searchable_text_sql(expression: str) -> str:
  """SQL for the text Postgres parses, from a column or a bind parameter.

  Two things the default parser reads badly are rewritten first. A comma that
  groups thousands splits a number, so 1,234.56 is stored as 1 and 234.56 and
  a search for 1234.56 misses it: the comma is dropped. A hyphen before a
  digit is read as a sign, so the 2024 of INV-2024-001 is stored as -2024 and
  a search for 2024 misses it: parted there, an identifier or a date matches
  on any of its numbers. A query must go through the same expression as the
  column.
  """
  ungrouped = f"regexp_replace({expression}, '(\\d),(?=\\d{{3}}(\\D|$))', '\\1', 'g')"
  return f"regexp_replace({ungrouped}, '(\\w)-(?=\\d)', '\\1 ', 'g')"


def to_tsvector_sql(expression: str) -> str:
  return f"to_tsvector('{TEXT_SEARCH_CONFIG}', {searchable_text_sql(expression)})"


class DocumentSectionRow(Model):
  """One section of a document, with what keyword and vector search rank by."""

  __tablename__ = "document_sections"
  __table_args__ = (
    Index("idx_document_sections_graph", "graph_id"),
    Index("idx_document_sections_document", "document_id"),
    # Makes a search for a specific term (a name, a code) independent of how
    # many sections the graph holds: about 280 ms down to 6 ms at 200,000. A
    # word in every section still ranks every section.
    Index("idx_document_sections_search", "search_vector", postgresql_using="gin"),
    # Read only for a graph too large to scan whole (operations/search/postgres):
    # at 60,000 sections it takes the vector half from about 120 ms to 25 ms.
    Index(
      "idx_document_sections_embedding",
      "embedding",
      postgresql_using="hnsw",
      postgresql_ops={"embedding": "vector_cosine_ops"},
    ),
  )

  # udoc_<document id>_<position>: the id a search hit carries.
  id: Mapped[str] = mapped_column(String, primary_key=True)
  document_id: Mapped[str] = mapped_column(
    String, ForeignKey("documents.id", ondelete="CASCADE"), nullable=False
  )
  # Repeated from the document so every statement can carry the tenant filter.
  graph_id: Mapped[str] = mapped_column(
    String, ForeignKey("graphs.graph_id", ondelete="CASCADE"), nullable=False
  )
  position: Mapped[int] = mapped_column(Integer, nullable=False)
  section_id: Mapped[str | None] = mapped_column(String, nullable=True)
  section_label: Mapped[str | None] = mapped_column(Text, nullable=True)
  content: Mapped[str] = mapped_column(Text, nullable=False)
  content_length: Mapped[int] = mapped_column(Integer, nullable=False)
  origin: Mapped[str] = mapped_column(
    String(20), nullable=False, default=ORIGIN_MARKDOWN, server_default=ORIGIN_MARKDOWN
  )
  # Null on a row that is searched by keyword only.
  embedding: Mapped[list[float] | None] = mapped_column(
    Vector(EMBEDDING_DIM), nullable=True
  )
  # The label outranks the body, as a heading match should.
  search_vector: Mapped[str] = mapped_column(
    TSVECTOR,
    Computed(
      f"setweight({to_tsvector_sql("coalesce(section_label, '')")}, 'A')"
      f" || setweight({to_tsvector_sql('content')}, 'B')",
      persisted=True,
    ),
    nullable=False,
  )

  def __repr__(self) -> str:
    return f"<DocumentSectionRow {self.id} graph={self.graph_id}>"
