"""Graph limits API models."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class StorageLimits(BaseModel):
  """Storage limits information."""

  current_usage_gb: float | None = Field(
    default=None, description="Current storage usage in GB"
  )
  max_storage_gb: float = Field(
    ...,
    description="Instance storage cap in GB; ingest and materialize are refused above it",
  )
  approaching_limit: bool = Field(
    ..., description="Whether approaching storage limit (>80%)"
  )


class QueryLimits(BaseModel):
  """Query operation limits."""

  max_timeout_seconds: int = Field(
    ..., description="Longest a Cypher query may run before it is stopped, in seconds"
  )
  chunk_size: int = Field(
    ...,
    description="Default rows per streamed chunk (a request may set chunk_size, 10-10,000)",
  )
  max_rows_per_query: int = Field(
    ...,
    description=(
      "Rows a non-streaming Cypher query returns before it stops (the response "
      "sets `truncated`); a streamed query returns up to 1,000,000"
    ),
  )


class CopyOperationLimits(BaseModel):
  """File upload limits."""

  max_file_size_gb: float = Field(..., description="Maximum upload file size in GB")
  supported_formats: list[str] = Field(..., description="Supported file formats")
  max_columns_per_file: int | None = Field(
    None,
    description="Most columns a table file may have, counting each field of a "
    "nested column",
  )
  max_footer_mb: int | None = Field(
    None,
    description="Largest footer a table file may have, in MB; a Parquet footer "
    "grows with columns times row groups",
  )


class BackupLimits(BaseModel):
  """Backup operation limits."""

  backup_retention_days: int = Field(..., description="Backup retention period in days")
  max_backups_per_day: int = Field(
    ..., description="Maximum user-initiated backups per day (-1 for unlimited)"
  )
  max_downloads_per_month: int | None = Field(
    default=None,
    description="Backup downloads allowed on the graph per calendar month (UTC)",
  )


class RateLimits(BaseModel):
  """The Cypher query budget; `query_surfaces` has every surface's."""

  requests_per_minute: int = Field(
    ..., description="Cypher queries allowed in each one-minute window"
  )
  requests_per_hour: int = Field(
    ..., description="The per-minute budget over an hour, not a separate ceiling"
  )
  burst_capacity: int = Field(
    ..., description="Same as the per-minute budget, not a separate allowance"
  )


class SurfaceLimits(BaseModel):
  """What one way of querying the graph allows."""

  requests_per_minute: int = Field(
    ..., description="Requests allowed in each one-minute window"
  )
  counted_per: Literal["graph", "user"] = Field(
    ...,
    description=(
      "Who shares the request budget: `graph` is everyone on the graph and its "
      "subgraphs together, `user` is each user across all their graphs"
    ),
  )
  max_rows: int = Field(
    ..., description="Rows one query returns, when not streamed, before it is cut"
  )
  timeout_seconds: int = Field(
    ..., description="Longest one query may run before it is stopped, in seconds"
  )


class QuerySurfaceLimits(BaseModel):
  """Limits for each way of querying the graph; their budgets are separate."""

  cypher: SurfaceLimits = Field(..., description="Cypher queries over the REST API")
  mcp: SurfaceLimits = Field(
    ...,
    description=(
      "MCP requests. The request budget covers every tool; the row and time "
      "limits are those of a Cypher query run through MCP"
    ),
  )
  sql: SurfaceLimits | None = Field(
    default=None,
    description="SQL queries over the staging tables (user graphs only)",
  )


class CreditLimits(BaseModel):
  """AI credit limits (optional)."""

  monthly_ai_credits: int = Field(..., description="Monthly AI credits allocation")
  current_balance: int = Field(..., description="Current credit balance")


class DocumentLimits(BaseModel):
  """Knowledge-base document usage against the tier's cap."""

  current_count: int = Field(
    ...,
    description=(
      "Documents counted against the cap: text documents, plus stored files "
      "whose search is on"
    ),
  )
  max_documents: int | None = Field(
    default=None,
    description="Maximum counted documents for this tier (null when uncapped)",
  )
  approaching_limit: bool = Field(
    ..., description="Whether approaching document limit (>80%)"
  )


class SubgraphLimits(BaseModel):
  """Subgraph count against the parent graph tier's cap.

  Subgraphs are refused at the tier cap regardless of how small they are,
  so this is a count axis independent of the storage one — `instance`
  already itemizes their footprint.
  """

  current_count: int = Field(
    ..., description="Subgraphs currently provisioned under this graph", ge=0
  )
  max_allowed: int | None = Field(
    default=None,
    description="Maximum subgraphs for this tier (null when uncapped)",
  )
  remaining: int | None = Field(
    default=None,
    description="Subgraphs that can still be created (null when uncapped)",
  )
  approaching_limit: bool = Field(
    ..., description="Whether approaching subgraph limit (>80%)"
  )


class ContentLimits(BaseModel):
  """Per-operation materialization limits."""

  max_rows_per_copy: int = Field(
    ..., description="Maximum rows per copy/materialization operation"
  )
  max_single_table_rows: int = Field(..., description="Maximum rows per staging table")
  chunk_size_rows: int = Field(..., description="Rows per materialization chunk")


class DatabaseStorageEntry(BaseModel):
  """Storage for a single database on the instance."""

  graph_id: str = Field(..., description="Database identifier")
  is_parent: bool = Field(default=False, description="Whether this is the parent graph")
  size_mb: float | None = Field(default=None, description="Database size in MB")


class StorageItem(BaseModel):
  """One itemized piece of a graph's on-disk footprint."""

  type: str = Field(
    ...,
    description=(
      "One of: graph, memory, subgraph, vectors, staging, transient "
      "(blue-green build artifact), orphan (a `{parent}_*` database, vector "
      "index, or staging file with no row in the graph registry — leftover "
      "of a deleted subgraph). Transient and orphan items are collected by "
      "the platform's daily storage-reclaim job."
    ),
  )
  id: str = Field(..., description="Database or index identifier")
  bytes: int = Field(..., description="Size in bytes")


class InstanceUsage(BaseModel):
  """Aggregate storage usage across the dedicated instance.

  Covers the parent graph, all subgraphs, DuckDB staging, and vector indexes.
  """

  node_count: int | None = Field(
    default=None, description="Current node count (informational, no limit enforced)"
  )
  total_storage_gb: float | None = Field(
    default=None, description="Total storage used across all databases in GB"
  )
  limit_gb: float = Field(
    ...,
    description="Instance storage cap in GB; ingest and materialize are refused above it",
  )
  usage_percentage: float | None = Field(
    default=None,
    description=(
      "Storage usage as percentage of limit (e.g. 105.2). Derived from the "
      "enforced figure — durable bytes only, excluding `transient` build "
      "artifacts — so it can read lower than total_storage_gb/limit_gb "
      "while a blue-green rebuild is in flight."
    ),
  )
  status: str = Field(
    ...,
    description="Instance status: 'healthy' (<80%), 'approaching' (80-100%), 'over_limit' (>100%)",
  )
  databases: list[DatabaseStorageEntry] = Field(
    default_factory=list,
    description="Per-database storage breakdown",
  )
  items: list[StorageItem] = Field(
    default_factory=list,
    description=(
      "Itemized storage by type — graph, memory, subgraph, vectors, staging, "
      "transient, orphan. Sums to total_storage_gb. Only `subgraph` items "
      "correspond to live subgraphs, so this is the type to sum when "
      "reconciling against the subgraph list."
    ),
  )


class GraphLimitsResponse(BaseModel):
  """Every operational limit that applies to a graph, and its usage."""

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "graph_id": "kg1a2b3c4d5",
          "subscription_tier": "ladybug-standard",
          "graph_tier": "ladybug-standard",
          "is_shared_repository": False,
          "storage": {
            "current_usage_gb": 2.45,
            "max_storage_gb": 20,
            "approaching_limit": False,
          },
          "queries": {
            "max_timeout_seconds": 30,
            "chunk_size": 500,
            "max_rows_per_query": 10000,
          },
          "copy_operations": {
            "max_file_size_gb": 0.09765625,
            "supported_formats": ["parquet"],
          },
          "backups": {
            "backup_retention_days": 7,
            "max_backups_per_day": 2,
            "max_downloads_per_month": 10,
          },
          "rate_limits": {
            "requests_per_minute": 60,
            "requests_per_hour": 3600,
            "burst_capacity": 60,
          },
          "query_surfaces": {
            "cypher": {
              "requests_per_minute": 60,
              "counted_per": "graph",
              "max_rows": 10000,
              "timeout_seconds": 30,
            },
            "mcp": {
              "requests_per_minute": 30,
              "counted_per": "graph",
              "max_rows": 1000,
              "timeout_seconds": 30,
            },
            "sql": {
              "requests_per_minute": 30,
              "counted_per": "user",
              "max_rows": 10000,
              "timeout_seconds": 30,
            },
          },
          "credits": {
            "monthly_ai_credits": 8000,
            "current_balance": 7500,
          },
          "documents": {
            "current_count": 12,
            "max_documents": 100,
            "approaching_limit": False,
          },
          "subgraphs": {
            "current_count": 1,
            "max_allowed": 3,
            "remaining": 2,
            "approaching_limit": False,
          },
          "content": {
            "max_rows_per_copy": 1000000,
            "max_single_table_rows": 2500000,
            "chunk_size_rows": 250000,
          },
          "instance": {
            "node_count": 150000,
            "total_storage_gb": 2.45,
            "limit_gb": 20,
            "usage_percentage": 12.3,
            "status": "healthy",
            "databases": [
              {"graph_id": "kg1a2b3c4d5", "is_parent": True, "size_mb": 2150.0},
              {"graph_id": "kg1a2b3c4d5_dev", "is_parent": False, "size_mb": 360.0},
            ],
          },
        },
        {
          "graph_id": "sec",
          "subscription_tier": "ladybug-standard",
          "graph_tier": "ladybug-shared",
          "is_shared_repository": True,
          "queries": {
            "max_timeout_seconds": 30,
            "chunk_size": 2500,
            "max_rows_per_query": 10000,
          },
          "rate_limits": {
            "requests_per_minute": 60,
            "requests_per_hour": 3600,
            "burst_capacity": 60,
          },
          "query_surfaces": {
            "cypher": {
              "requests_per_minute": 60,
              "counted_per": "user",
              "max_rows": 10000,
              "timeout_seconds": 30,
            },
            "mcp": {
              "requests_per_minute": 30,
              "counted_per": "user",
              "max_rows": 1000,
              "timeout_seconds": 30,
            },
          },
        },
      ]
    }
  )

  graph_id: str = Field(..., description="Graph database identifier")
  subscription_tier: str = Field(
    ..., description="Rate-limit tier enforced for requests to this graph"
  )
  graph_tier: str = Field(..., description="Graph's database tier")
  is_shared_repository: bool = Field(
    ..., description="Whether this is a shared repository"
  )
  storage: StorageLimits | None = Field(
    default=None, description="Storage limits and usage (user graphs only)"
  )
  queries: QueryLimits = Field(..., description="Query operation limits")
  copy_operations: CopyOperationLimits | None = Field(
    default=None, description="File upload limits (user graphs only)"
  )
  backups: BackupLimits | None = Field(
    default=None, description="Backup operation limits (user graphs only)"
  )
  rate_limits: RateLimits = Field(
    ..., description="Cypher query rate limit; see `query_surfaces` for the others"
  )
  query_surfaces: QuerySurfaceLimits | None = Field(
    default=None,
    description="Request, row and time limits for Cypher, MCP and SQL",
  )
  credits: CreditLimits | None = Field(
    default=None, description="AI credit limits (if applicable)"
  )
  documents: DocumentLimits | None = Field(
    default=None,
    description="Knowledge-base document usage and tier cap (user graphs only)",
  )
  subgraphs: SubgraphLimits | None = Field(
    default=None,
    description="Subgraph count and tier cap (parent user graphs only)",
  )
  content: ContentLimits | None = Field(
    default=None, description="Per-operation materialization limits (if applicable)"
  )
  instance: InstanceUsage | None = Field(
    default=None, description="Aggregate instance storage usage (user graphs only)"
  )
