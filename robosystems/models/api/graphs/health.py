"""Graph health and database-info API models."""

from pydantic import BaseModel, Field


class DatabaseHealthResponse(BaseModel):
  """Response model for database health check."""

  graph_id: str = Field(
    ..., description="Graph database identifier", examples=["kg1a2b3c4d5"]
  )
  status: str = Field(..., description="Overall health status", examples=["healthy"])
  connection_status: str = Field(
    ..., description="Database connection status", examples=["connected"]
  )
  uptime_seconds: float = Field(
    ..., description="Database uptime in seconds", examples=[3600.5]
  )
  last_query_time: str | None = Field(
    default=None,
    description="Timestamp of last query execution",
    examples=["2024-01-15T10:30:00Z"],
  )
  query_count_24h: int = Field(
    ..., description="Number of queries executed in last 24 hours", examples=[150]
  )
  avg_query_time_ms: float = Field(
    ..., description="Average query execution time in milliseconds", examples=[45.2]
  )
  error_rate_24h: float = Field(
    ..., description="Error rate in last 24 hours (percentage)", examples=[0.5]
  )
  memory_usage_mb: float | None = Field(
    default=None,
    description=(
      "Instance memory in use, MB. Only populated for dedicated "
      "single-tenant instances; null on shared repositories and packed tiers."
    ),
    examples=[512.3],
  )
  memory_usage_percent: float | None = Field(
    default=None,
    description=(
      "Instance memory in use, percent. Expect high values during "
      "materialization — the engine deliberately boosts to near the whole "
      "instance while rebuilding. Read `resource_status` rather than this "
      "number alone. Dedicated instances only."
    ),
    examples=[41.8],
  )
  cpu_usage_percent: float | None = Field(
    default=None,
    description=(
      "Instance CPU in use, percent. Dedicated single-tenant instances only."
    ),
    examples=[12.4],
  )
  resource_status: str | None = Field(
    default=None,
    description=(
      "Interpreted instance load: 'idle' (headroom), 'busy' (working "
      "normally — typical while materializing), 'constrained' (sustained "
      "pressure worth acting on). Null when resource metrics are not exposed."
    ),
    examples=["idle"],
  )
  storage_usage_mb: float | None = Field(
    default=None, description="Storage usage in MB", examples=[1024.7]
  )
  alerts: list[str] = Field(
    default_factory=list,
    description="Active alerts or warnings",
    examples=[["High memory usage detected"]],
  )
  # Materialization staleness
  is_stale: bool = Field(
    default=False,
    description="Whether the graph has staged changes not yet materialized",
  )
  stale_reason: str | None = Field(
    default=None,
    description="Reason the graph was marked stale (e.g. 'file_deleted: data.parquet')",
  )
  stale_since: str | None = Field(
    default=None,
    description="ISO timestamp when the graph became stale",
  )
  last_materialized_at: str | None = Field(
    default=None,
    description="ISO timestamp of the last successful materialization",
  )
  hours_since_materialization: float | None = Field(
    default=None,
    description="Hours elapsed since last materialization",
  )


class DatabaseInfoResponse(BaseModel):
  """Response model for database information and statistics."""

  graph_id: str = Field(
    ..., description="Graph database identifier", examples=["kg1a2b3c4d5"]
  )
  database_name: str = Field(..., description="Database name", examples=["kg1a2b3c4d5"])
  # The on-disk path is deliberately not exposed.
  database_size_bytes: int = Field(
    ..., description="Database size in bytes", examples=[1048576]
  )
  database_size_mb: float = Field(
    ..., description="Database size in MB", examples=[1.0]
  )
  node_count: int = Field(..., description="Total number of nodes", examples=[1250])
  relationship_count: int = Field(
    ..., description="Total number of relationships", examples=[2340]
  )
  node_labels: list[str] = Field(
    ..., description="List of node labels", examples=[["Entity", "Report", "Fact"]]
  )
  relationship_types: list[str] = Field(
    ...,
    description="List of relationship types",
    examples=[["HAS_REPORT", "REPORTED_IN", "HAS_ELEMENT"]],
  )
  created_at: str = Field(
    ..., description="Database creation timestamp", examples=["2024-01-15T10:00:00Z"]
  )
  last_modified: str = Field(
    ..., description="Last modification timestamp", examples=["2024-01-15T10:30:00Z"]
  )
  schema_version: str | None = Field(
    default=None, description="Schema version", examples=["1.0.0"]
  )
  read_only: bool = Field(
    ..., description="Whether database is read-only", examples=[False]
  )
  backup_count: int = Field(
    ..., description="Number of available backups", examples=[5]
  )
  last_backup_date: str | None = Field(
    default=None, description="Date of last backup", examples=["2024-01-15T09:00:00Z"]
  )
