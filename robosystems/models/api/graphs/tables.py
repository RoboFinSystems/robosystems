from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


class FileUploadStatus(str, Enum):
  """File upload status enumeration.

  Status lifecycle:
  - PENDING: Upload URL generated, awaiting file upload
  - UPLOADED: File successfully uploaded to S3 and validated
  - FAILED: Upload or validation failed
  - DELETING: A delete was accepted and its staging table is being rebuilt
    without the file; the file is removed when that finishes
  """

  PENDING = "pending"
  UPLOADED = "uploaded"
  FAILED = "failed"
  DELETING = "deleting"


class TableCreate(BaseModel):
  table_name: str = Field(
    ...,
    description="Table name",
    pattern=r"^[A-Za-z_][A-Za-z0-9_]*$",
  )
  s3_pattern: str = Field(..., description="S3 glob pattern for parquet/csv files")

  class Config:
    extra = "forbid"


class TableInfo(BaseModel):
  table_name: str = Field(..., description="Table name")
  row_count: int = Field(..., description="Approximate row count")
  file_count: int = Field(default=0, description="Number of files")
  total_size_bytes: int = Field(default=0, description="Total size in bytes")
  s3_location: str | None = Field(
    default=None, description="S3 location for external tables"
  )


class TableListResponse(BaseModel):
  tables: list[TableInfo] = Field(..., description="List of tables")
  total_count: int = Field(..., description="Total number of tables")


class SqlStatementRequest(BaseModel):
  sql: str = Field(
    ...,
    description="SQL query over the graph's columnar tables (DuckDB) — a relational lens on the same graph-centric data, often ahead of the materialized graph. Use ? placeholders or $param_name for dynamic values to prevent SQL injection.",
    examples=[
      "SELECT * FROM Entity WHERE entity_type = ? LIMIT ?",
      "SELECT COUNT(*) FROM Transaction WHERE amount > ? AND date >= ?",
      "SELECT * FROM Entity WHERE industry = $industry LIMIT $limit",
      "SELECT * FROM Entity LIMIT 10",
    ],
  )
  parameters: list[Any] | dict[str, Any] | None = Field(
    default=None,
    description=(
      "Query parameters for safe value substitution. ALWAYS use parameters "
      "instead of string concatenation. Pass a list for positional "
      "placeholders (`?` or `$1`) and an object for named ones "
      "(`$param_name`) — the two forms cannot be mixed in one statement."
    ),
    examples=[
      ["Company", 100],
      [1000, "2024-01-01"],
      {"industry": "Technology", "limit": 10},
      None,
    ],
  )

  class Config:
    extra = "forbid"
    json_schema_extra = {
      "examples": [
        {
          "sql": "SELECT * FROM Entity WHERE entity_type = ? LIMIT ?",
          "parameters": ["Company", 100],
        },
        {
          "sql": "SELECT COUNT(*) FROM Transaction WHERE amount > ? AND date >= ?",
          "parameters": [1000, "2024-01-01"],
        },
        {
          "sql": "SELECT * FROM Entity LIMIT 10",
          "parameters": None,
        },
      ]
    }


class SqlStatementResponse(BaseModel):
  columns: list[str] = Field(..., description="Column names")
  rows: list[list[Any]] = Field(..., description="Query results")
  row_count: int = Field(..., description="Number of rows returned")
  execution_time_ms: float = Field(..., description="Query execution time")


class TableIngestRequest(BaseModel):
  ignore_errors: bool = Field(
    default=True,
    description="Continue ingestion on row errors",
    examples=[True, False],
  )
  rebuild: bool = Field(
    default=False,
    description="Rebuild graph database from scratch before ingestion. "
    "Safe operation - staged data is the source of truth, graph can always be regenerated.",
    examples=[False, True],
  )

  class Config:
    extra = "forbid"
    json_schema_extra = {
      "examples": [
        {"ignore_errors": True, "rebuild": False},
        {"ignore_errors": False, "rebuild": True},
      ]
    }


class TableIngestResponse(BaseModel):
  status: str = Field(..., description="Ingestion status")
  graph_id: str = Field(..., description="Graph database identifier")
  table_name: str = Field(..., description="Table name")
  rows_ingested: int = Field(..., description="Number of rows ingested")
  execution_time_ms: float = Field(..., description="Ingestion time in milliseconds")


class FileUploadRequest(BaseModel):
  file_name: str = Field(
    ...,
    description="File name to upload",
    examples=["entities.parquet", "transactions.parquet"],
  )
  content_type: str = Field(
    default="application/x-parquet",
    description="File MIME type",
    examples=["application/x-parquet"],
  )
  table_name: str | None = Field(
    default=None,
    description="Table name to associate file with (required for first-class /files endpoint)",
    pattern=r"^[A-Za-z_][A-Za-z0-9_]*$",
    examples=["Entity", "Fact", "PERSON_WORKS_FOR_COMPANY"],
  )
  file_size_bytes: int | None = Field(
    default=None,
    ge=0,
    description=(
      "Size of the file about to be uploaded, in bytes. Optional; when supplied, "
      "an over-limit file is rejected here instead of after it has been pushed to "
      "S3 and rejected by ingest-file. Advisory only — the authoritative check "
      "measures the object after upload."
    ),
    examples=[1048576],
  )

  class Config:
    extra = "forbid"
    json_schema_extra = {
      "examples": [
        {
          "file_name": "entities.parquet",
          "content_type": "application/x-parquet",
          "table_name": "Entity",
        },
        {
          "file_name": "transactions.parquet",
          "content_type": "application/x-parquet",
          "table_name": "Fact",
        },
      ]
    }


class FileUploadResponse(BaseModel):
  upload_url: str = Field(..., description="Presigned S3 upload URL")
  expires_in: int = Field(..., description="URL expiration time in seconds")
  file_id: str = Field(..., description="File tracking ID")
  s3_key: str = Field(..., description="S3 object key")


class BulkIngestRequest(BaseModel):
  ignore_errors: bool = Field(
    default=True,
    description="Continue ingestion on row errors",
    examples=[True, False],
  )
  rebuild: bool = Field(
    default=False,
    description="Rebuild graph database from scratch before ingestion. "
    "Safe operation - staged data is the source of truth, graph can always be regenerated.",
    examples=[False, True],
  )

  class Config:
    extra = "forbid"
    json_schema_extra = {
      "examples": [
        {"ignore_errors": True, "rebuild": False},
        {"ignore_errors": False, "rebuild": True},
      ]
    }


class TableIngestResult(BaseModel):
  table_name: str = Field(..., description="Table name")
  status: str = Field(..., description="Ingestion status (success/failed/skipped)")
  rows_ingested: int = Field(default=0, description="Number of rows ingested")
  execution_time_ms: float = Field(
    default=0, description="Ingestion time in milliseconds"
  )
  error: str | None = Field(default=None, description="Error message if failed")


class BulkIngestResponse(BaseModel):
  status: str = Field(..., description="Overall ingestion status")
  graph_id: str = Field(..., description="Graph database identifier")
  total_tables: int = Field(..., description="Total number of tables processed")
  successful_tables: int = Field(
    ..., description="Number of successfully ingested tables"
  )
  failed_tables: int = Field(..., description="Number of failed table ingestions")
  skipped_tables: int = Field(..., description="Number of skipped tables (no files)")
  total_rows_ingested: int = Field(
    ..., description="Total rows ingested across all tables"
  )
  total_execution_time_ms: float = Field(
    ..., description="Total execution time in milliseconds"
  )
  results: list[TableIngestResult] = Field(
    ..., description="Per-table ingestion results"
  )


class FileInfo(BaseModel):
  file_id: str = Field(..., description="Unique file identifier")
  file_name: str = Field(..., description="Original file name")
  file_format: str = Field(..., description="File format (parquet)")
  size_bytes: int = Field(..., description="File size in bytes")
  row_count: int | None = Field(default=None, description="Estimated row count")
  upload_status: str = Field(..., description="Current upload status")
  upload_method: str = Field(..., description="Upload method used")
  created_at: str | None = Field(default=None, description="File creation timestamp")
  uploaded_at: str | None = Field(
    default=None, description="File upload completion timestamp"
  )
  s3_key: str = Field(..., description="S3 object key")


class ListTableFilesResponse(BaseModel):
  graph_id: str = Field(..., description="Graph database identifier")
  table_name: str | None = Field(
    default=None, description="Table name (null if listing all files in graph)"
  )
  files: list[FileInfo] = Field(..., description="List of files in the table")
  total_files: int = Field(..., description="Total number of files")
  total_size_bytes: int = Field(..., description="Total size of all files in bytes")


class FileLayerStatus(BaseModel):
  status: str = Field(..., description="Layer status")
  timestamp: str | None = Field(default=None, description="Status timestamp")
  row_count: int | None = Field(default=None, description="Row count (if available)")
  size_bytes: int | None = Field(
    default=None, description="Size in bytes (S3 layer only)"
  )


class EnhancedFileStatusLayers(BaseModel):
  s3: FileLayerStatus = Field(..., description="S3 layer status (immutable source)")
  duckdb: FileLayerStatus = Field(
    ..., description="DuckDB layer status (mutable staging)"
  )
  graph: FileLayerStatus = Field(
    ..., description="Graph layer status (immutable materialized view)"
  )


class GetFileInfoResponse(BaseModel):
  file_id: str = Field(..., description="Unique file identifier")
  graph_id: str = Field(..., description="Graph database identifier")
  table_id: str = Field(..., description="Table identifier")
  table_name: str | None = Field(default=None, description="Table name")
  file_name: str = Field(..., description="Original file name")
  file_format: str = Field(..., description="File format (parquet)")
  size_bytes: int = Field(..., description="File size in bytes")
  row_count: int | None = Field(default=None, description="Estimated row count")
  upload_status: str = Field(..., description="Current upload status")
  upload_method: str = Field(..., description="Upload method used")
  created_at: str | None = Field(default=None, description="File creation timestamp")
  uploaded_at: str | None = Field(
    default=None, description="File upload completion timestamp"
  )
  s3_key: str = Field(..., description="S3 object key")
  layers: EnhancedFileStatusLayers | None = Field(
    default=None,
    description="Multi-layer pipeline status (S3 → DuckDB → Graph). Shows status, timestamps, and row counts for each layer independently.",
  )


class DeleteFileResponse(BaseModel):
  status: str = Field(
    ...,
    description="`deleted` when the file is gone, or `deleting` when its "
    "staging table is large and is being rebuilt by a background operation",
  )
  file_id: str = Field(..., description="Deleted file ID")
  file_name: str = Field(..., description="Deleted file name")
  message: str = Field(..., description="Operation message")
  cascade_deleted: bool = Field(
    default=False,
    description="Whether the file's rows were removed from a staging table",
  )
  tables_affected: list[str] | None = Field(
    default=None,
    description="The staging table rebuilt without the file, or dropped",
  )
  graph_marked_stale: bool = Field(
    default=False, description="Whether graph was marked as stale"
  )
  operation_id: str | None = Field(
    default=None,
    description="Set when `status` is `deleting`: the operation to follow at "
    "`/v1/operations/{operation_id}/stream`",
  )
