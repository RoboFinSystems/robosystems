"""Request models for graph operations (POST /v1/graphs/{graph_id}/operations/)."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from robosystems.config.constants import MAX_DOCUMENT_FILE_MB
from robosystems.models.api.memory import MemoryProvenance, MemoryTags


class DeleteSubgraphOp(BaseModel):
  """Body for the delete-subgraph operation."""

  subgraph_name: str = Field(
    ...,
    min_length=1,
    max_length=20,
    pattern="^[a-zA-Z0-9]+$",
    description="Subgraph name to delete (e.g., 'dev', 'staging')",
  )
  force: bool = Field(
    default=False,
    description="Delete even if subgraph contains data",
  )
  backup_first: bool = Field(
    default=True,
    description=(
      "Take a full backup of the subgraph before deleting it. The backup is "
      "registered on the parent graph's backup list, where it can be listed and "
      "downloaded after the subgraph is gone. If the backup fails the subgraph "
      "is not deleted."
    ),
  )


class ChangeTierOp(BaseModel):
  """Body for the change-tier operation (supports upgrades and downgrades)."""

  new_tier: Literal["ladybug-standard", "ladybug-large", "ladybug-xlarge"] = Field(
    ...,
    description="Target infrastructure tier",
  )


class UpdateGraphMetadataOp(BaseModel):
  """Body for the update-graph-metadata operation.

  Partial update — only supplied (non-null) fields change, so a caller
  editing just the display name need not resend the description and tags.
  Because `None` means "leave alone", clearing a field uses its empty
  value instead: pass `""` to clear the description and `[]` to clear
  the tags. `graph_name` cannot be cleared; it is the graph's label
  everywhere it is listed.

  This is the platform-level label for the graph, independent of the
  entity name shown on financial statements — change that through
  `POST /extensions/roboledger/{graph_id}/operations/update-entity`.
  """

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {"graph_name": "Acme Consulting LLC"},
        {
          "graph_name": "Acme Consulting LLC",
          "description": "Primary operating entity, consolidated monthly",
          "tags": ["consulting", "production"],
        },
        {"description": "", "tags": []},
      ]
    }
  )

  graph_name: str | None = Field(
    default=None,
    min_length=1,
    max_length=255,
    description="New display name. Omit to leave unchanged; cannot be cleared.",
  )
  description: str | None = Field(
    default=None,
    max_length=1000,
    description="New description. Omit to leave unchanged; pass '' to clear.",
  )
  tags: list[str] | None = Field(
    default=None,
    max_length=20,
    description=(
      "Replaces the full tag list (not a merge). Omit to leave unchanged; "
      "pass [] to clear. Tags are trimmed, de-duplicated, and capped at 50 "
      "characters each."
    ),
  )

  @field_validator("graph_name")
  @classmethod
  def _strip_name(cls, value: str | None) -> str | None:
    if value is None:
      return None
    stripped = value.strip()
    if not stripped:
      raise ValueError("graph_name cannot be blank")
    return stripped

  @field_validator("tags")
  @classmethod
  def _normalize_tags(cls, value: list[str] | None) -> list[str] | None:
    if value is None:
      return None
    normalized: list[str] = []
    for tag in value:
      cleaned = tag.strip()
      if not cleaned:
        continue
      if len(cleaned) > 50:
        raise ValueError(f"Tag exceeds 50 characters: {cleaned[:50]}...")
      if cleaned not in normalized:
        normalized.append(cleaned)
    return normalized


class GraphMetadataResult(BaseModel):
  """Result payload for the update-graph-metadata operation."""

  graph_id: str = Field(description="Graph the metadata belongs to")
  graph_name: str = Field(description="Display name after the update")
  description: str = Field(
    default="", description="Description after the update ('' when unset)"
  )
  tags: list[str] = Field(
    default_factory=list, description="Tags after the update (empty when unset)"
  )
  updated_fields: list[str] = Field(
    default_factory=list,
    description=(
      "Fields this call actually changed. Empty when the submitted values "
      "already matched what was stored."
    ),
  )


class DeleteGraphOp(BaseModel):
  """Body for the delete-graph operation.

  Permanently destroys the graph and cancels its subscription. Two modes:

  - **Immediate** (default): subscription canceled now (`ends_at = now`) and
    fast-path deprovisioning fires within ~10 minutes. Use when you want
    the data gone and the slot freed right away. The unused part of the
    billed period is credited, not refunded: on a card-billed plan to the
    organization's account balance, applied to its next invoice; on an
    invoiced plan as a credit on that period's invoice, or a separate credit
    invoice if it is already paid.
  - **At period end** (`at_period_end=true`): subscription canceled but
    `ends_at = current_period_end` so the graph stays usable through the
    paid period. The existing suspend → deprovision sensor pipeline tears
    it down after the retention window once the period closes.

  Requires `confirm` to equal the URL `graph_id` as a guard against
  accidental destructive calls.
  """

  confirm: str = Field(
    ...,
    description=(
      "Must equal the graph_id in the URL — confirms the caller intends to "
      "destroy this specific graph."
    ),
  )
  at_period_end: bool = Field(
    default=False,
    description=(
      "If true, defer cancellation and teardown to the end of the current "
      "billing period (graph stays usable until then). If false (default), "
      "cancel and tear down immediately."
    ),
  )


class MaterializeOp(BaseModel):
  """Body for the materialize operation."""

  # A body that names none of this command's fields is not a request for it.
  model_config = ConfigDict(extra="forbid")

  force: bool = Field(
    default=False, description="Force materialization even if already up to date"
  )
  rebuild: bool = Field(
    default=False,
    description=(
      "Rebuild the graph from scratch, dropping existing data. Required "
      "(staged source) when materializing new uploads into a graph that "
      "already contains materialized data — staging replays all uploaded "
      "files, so a non-rebuild pass would re-copy ingested rows (409). An "
      "extensions source always rebuilds a graph that already exists: the "
      "new copy is built alongside and swapped in, regardless of this flag."
    ),
  )
  dry_run: bool = Field(
    default=False, description="Validate tables without writing to the graph"
  )
  source: str | None = Field(
    default=None,
    pattern="^(staged|extensions)$",
    description="Materialization source: 'extensions' for OLTP, omit for DuckDB staging tables",
  )
  materialize_embeddings: bool = Field(
    default=False, description="Generate vector embeddings during materialization"
  )


class RememberOp(BaseModel):
  """Body for the remember operation (write a semantic memory)."""

  text: str = Field(..., min_length=1, max_length=10_000, description="Memory content")
  source: str = Field(default="api", max_length=64, description="Origin of the memory")
  memory_type: str = Field(
    default="note", max_length=64, description="Freeform classifier"
  )
  tags: MemoryTags | None = Field(default=None, description="Optional labels")
  source_ref: str | None = Field(
    default=None, max_length=2048, description="Optional external reference/URI"
  )
  provenance: MemoryProvenance | None = Field(
    default=None, description="Opaque provenance metadata"
  )


class ForgetOp(BaseModel):
  """Body for the forget operation (delete a semantic memory by id)."""

  memory_id: str = Field(
    ...,
    pattern="^mem_[0-9a-f]{32}$",
    description="Server-generated memory id to forget",
  )


class UpdateMemoryOp(BaseModel):
  """Body for the update-memory operation (partial update of a stored memory).

  Only supplied fields are changed; the memory is re-embedded when `text`
  changes.
  """

  memory_id: str = Field(
    ...,
    pattern="^mem_[0-9a-f]{32}$",
    description="Server-generated memory id to update",
  )
  text: str | None = Field(
    default=None, min_length=1, max_length=10_000, description="New memory content"
  )
  memory_type: str | None = Field(
    default=None, max_length=64, description="Freeform classifier"
  )
  tags: MemoryTags | None = Field(default=None, description="Optional labels")
  source_ref: str | None = Field(
    default=None, max_length=2048, description="Optional external reference/URI"
  )
  provenance: MemoryProvenance | None = Field(
    default=None, description="Opaque provenance metadata"
  )


class IndexDocumentOp(BaseModel):
  """Body for index-document (corpus content-op).

  Create a new document when `document_id` is absent; update the named
  document (partial — only supplied fields) when present.
  """

  # A body that names none of this command's fields is not a request for it.
  model_config = ConfigDict(extra="forbid")

  document_id: str | None = Field(
    default=None,
    description="Present → update that document; absent → create a new one",
  )
  title: str | None = Field(
    default=None, max_length=500, description="Required when creating"
  )
  content: str | None = Field(
    default=None, max_length=500_000, description="Required when creating"
  )
  tags: list[str] | None = Field(default=None, description="Optional labels")
  folder: str | None = Field(default=None, description="Optional folder")
  external_id: str | None = Field(
    default=None, description="Upsert key (create): re-indexing the same id replaces"
  )
  search: bool | None = Field(
    default=None,
    description=(
      "For a stored file (update only): turn its search on or off. On, its "
      "pages are read in the background and the file counts toward the plan's "
      "document limit; off, its pages leave the search and it stops counting."
    ),
  )


class DeleteDocumentOp(BaseModel):
  """Body for delete-document (corpus content-op)."""

  document_id: str = Field(..., min_length=1, description="Document id to delete")


# A document file is a PDF (a statement, an invoice) or a photo (a receipt).
DocumentFileContentType = Literal["application/pdf", "image/png", "image/jpeg"]


class CreateDocumentUploadOp(BaseModel):
  """Body for create-document-upload: where to upload a document's file."""

  file_name: str = Field(
    ...,
    min_length=1,
    max_length=255,
    description=(
      "The file's name, ending in its type's extension (`.pdf`, `.png`, "
      "`.jpg` or `.jpeg`)."
    ),
  )
  content_type: DocumentFileContentType = Field(
    default="application/pdf", description="The file's media type."
  )
  file_size_bytes: int | None = Field(
    default=None,
    gt=0,
    le=MAX_DOCUMENT_FILE_MB * 1024 * 1024,
    description=(
      f"The file's exact size in bytes, at most {MAX_DOCUMENT_FILE_MB} MB. "
      "When given it is signed into the upload URL, so an upload of any other "
      "size fails. Completing the upload checks the size either way."
    ),
  )


class CompleteDocumentUploadOp(BaseModel):
  """Body for complete-document-upload: store the uploaded file as a document."""

  upload_id: str = Field(
    ...,
    pattern=r"^upl_[0-9A-Za-z]{26}$",
    description="The upload create-document-upload returned.",
  )
  title: str = Field(..., min_length=1, max_length=500, description="Document title")
  tags: list[str] | None = Field(default=None, description="Optional labels")
  folder: str | None = Field(default=None, description="Optional folder")
  search: bool = Field(
    default=False,
    description=(
      "Index the file's pages for search. Off by default: the file is stored "
      "and read, not searched, and does not count toward the plan's document "
      "limit. On, a PDF's text is read in the background, each page becomes "
      "searchable, and **the file counts as one document toward that limit**. "
      "At the limit the file is still stored, and is not indexed."
    ),
  )


class IngestFileOp(BaseModel):
  """Body for ingest-file (raw→staging content flow).

  Marks an uploaded file ready and triggers DuckDB staging. Set
  `ingest_to_graph` to auto-chain graph materialization after staging.
  """

  file_id: str = Field(..., min_length=1, description="Uploaded file id to ingest")
  ingest_to_graph: bool = Field(
    default=False,
    description=(
      "Auto-materialize into the graph after DuckDB staging. Refused with 409 "
      "while another materialization of the graph is running."
    ),
  )


class DeleteFileOp(BaseModel):
  """Body for delete-file (raw content-op)."""

  file_id: str = Field(..., min_length=1, description="File id to delete")
  cascade: bool = Field(
    default=False,
    description="Accepted for compatibility and ignored: a delete always "
    "removes the file's rows from staging",
  )


class CreateSubgraphImportOp(BaseModel):
  """Body for create-subgraph-import (bulk rows into a subgraph's tables)."""

  tables: list[str] = Field(
    ...,
    min_length=1,
    max_length=500,
    description=(
      "The tables to import into, each already in the subgraph. One Parquet "
      "file is uploaded per table."
    ),
  )


class RunSubgraphImportOp(BaseModel):
  """Body for run-subgraph-import (copy the uploaded files into their tables)."""

  import_id: str = Field(
    ..., min_length=1, description="The import_id create-subgraph-import returned"
  )
  tables: list[str] = Field(
    ...,
    min_length=1,
    max_length=500,
    description=(
      "The tables to copy, as named in create-subgraph-import; while a result "
      "says `done` is false, the `remaining` it lists."
    ),
  )


SubgraphPropertyType = Literal["STRING", "INT32", "INT64", "DOUBLE", "BOOLEAN"]


class SubgraphNodeProperty(BaseModel):
  """One property of a subgraph node table."""

  name: str = Field(
    ...,
    pattern=r"^[a-z][a-z0-9_]{0,63}$",
    description="Lowercase letters, numbers and underscores; starts with a letter",
  )
  type: SubgraphPropertyType = Field(..., description="The property's type")
  is_primary_key: bool = Field(
    default=False, description="Mark exactly the property that keys the node"
  )


class SubgraphRelationshipProperty(BaseModel):
  """One property of a subgraph relationship table."""

  name: str = Field(
    ...,
    pattern=r"^[a-z][a-z0-9_]{0,63}$",
    description="Lowercase letters, numbers and underscores; starts with a letter",
  )
  type: SubgraphPropertyType = Field(..., description="The property's type")


_TABLE_NAME = r"^[A-Za-z][A-Za-z0-9_]{0,63}$"


class CreateSubgraphNodeTableOp(BaseModel):
  """Body for create-subgraph-node-table."""

  table_name: str = Field(..., pattern=_TABLE_NAME, description="The node table")
  properties: list[SubgraphNodeProperty] = Field(
    ..., min_length=1, description="Its properties, one marked is_primary_key"
  )


class CreateSubgraphRelationshipTableOp(BaseModel):
  """Body for create-subgraph-relationship-table."""

  table_name: str = Field(
    ..., pattern=_TABLE_NAME, description="The relationship table"
  )
  from_node: str = Field(..., pattern=_TABLE_NAME, description="Source node table")
  to_node: str = Field(..., pattern=_TABLE_NAME, description="Target node table")
  properties: list[SubgraphRelationshipProperty] = Field(
    default_factory=list, description="Optional properties"
  )


class AlterSubgraphTableOp(BaseModel):
  """Body for alter-subgraph-table: one property added, dropped or renamed."""

  table_name: str = Field(..., pattern=_TABLE_NAME, description="The table to change")
  action: Literal["add_property", "drop_property", "rename_property"]
  property_name: str = Field(
    ...,
    pattern=r"^[a-z][a-z0-9_]{0,63}$",
    description="The property to add, drop or rename",
  )
  property_type: SubgraphPropertyType | None = Field(
    default=None, description="Type of the property to add (add_property only)"
  )
  new_property_name: str | None = Field(
    default=None,
    pattern=r"^[a-z][a-z0-9_]{0,63}$",
    description="The new name (rename_property only)",
  )


class DropSubgraphTableOp(BaseModel):
  """Body for drop-subgraph-table."""

  table_name: str = Field(..., pattern=_TABLE_NAME, description="The table to drop")
