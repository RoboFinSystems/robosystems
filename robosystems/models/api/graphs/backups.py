"""Graph backup, restore, and export API models."""

from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field, field_validator


class BackupCreateRequest(BaseModel):
  """Request model for creating a backup."""

  # A body that names none of this command's fields is not a request for it.
  model_config = ConfigDict(extra="forbid")

  backup_format: str = Field(
    default="full_dump",
    description="Backup format - only 'full_dump' is supported (complete .lbdb database file)",
    pattern="^full_dump$",  # Only allow full_dump
  )
  backup_type: str = Field(
    default="full",
    description="Backup type - only 'full' is supported",
    pattern="^full$",  # Only allow full backups
  )
  retention_days: int = Field(
    default=30,
    ge=1,
    le=90,
    description=(
      "Retention period in days, further capped to the graph tier's maximum "
      "(7/30/90). 90 is the hard ceiling: the storage lifecycle expires "
      "backup objects then regardless of the requested value."
    ),
  )
  compression: bool = Field(
    default=True, description="Enable compression (always enabled for optimal storage)"
  )
  schedule: str | None = Field(
    default=None, description="Optional cron schedule for automated backups"
  )

  @field_validator("compression")
  @classmethod
  def compression_must_be_true(cls, v):
    """Ensure compression is always enabled."""
    if v is not True:
      raise ValueError("Compression must be enabled (always True)")
    return True


class BackupResponse(BaseModel):
  """Response model for backup information."""

  backup_id: str
  graph_id: str
  backup_format: str
  backup_type: str
  initiated_by: str = Field(
    default="user",
    description=(
      "Who started this backup. 'user' is one you requested and it counts "
      "against the tier's daily backup limit; 'scheduled' is taken nightly on "
      "your behalf and does not; 'final' is the copy taken when a graph is "
      "deprovisioned, so you can still retrieve your data afterwards."
    ),
  )
  memory_included: bool | None = Field(
    default=None,
    description=(
      "Whether the archive carries this graph's semantic memory store. Null "
      "for backups taken before memory was included, which make no claim "
      "either way — distinct from false, which means the graph had none."
    ),
  )
  status: str
  # Storage location (bucket/key) is deliberately not exposed — callers
  # address backups by backup_id, never by infrastructure path.
  original_size_bytes: int
  compressed_size_bytes: int
  compression_ratio: float
  node_count: int
  relationship_count: int
  backup_duration_seconds: float
  compression_enabled: bool
  download_extension: str | None = Field(
    default=None,
    description=(
      "Extension the download will carry, and therefore how to unpack it: "
      "'.lbdb.zip' is a ZIP holding the LadybugDB database file, '.lbdb.zst' "
      "is zstd-compressed (`zstd -d`). Null only when the backup has no stored "
      "object yet."
    ),
  )
  created_at: str
  completed_at: str | None
  expires_at: str | None


class DownloadQuota(BaseModel):
  """Download quota information for shared repository backups."""

  limit_per_month: int = Field(..., description="Maximum downloads allowed per month")
  used_this_month: int = Field(..., description="Number of downloads used this month")
  remaining: int = Field(..., description="Downloads remaining this month")
  resets_at: datetime = Field(..., description="When the monthly limit resets (UTC)")


class BackupListResponse(BaseModel):
  """Response model for backup list."""

  backups: list[BackupResponse]
  total_count: int
  graph_id: str
  is_shared_repository: bool = Field(
    default=False, description="Whether this is a shared repository (limits apply)"
  )
  download_quota: DownloadQuota | None = Field(
    default=None, description="Download quota for shared repositories"
  )


class BackupStatsResponse(BaseModel):
  """Response model for backup statistics."""

  graph_id: str
  total_backups: int
  successful_backups: int
  failed_backups: int
  success_rate: float
  total_original_size_bytes: int
  total_compressed_size_bytes: int
  storage_saved_bytes: int
  average_compression_ratio: float
  latest_backup_date: str | None
  backup_formats: dict[str, int]


class BackupExportRequest(BaseModel):
  """Request model for exporting a backup."""

  backup_id: str = Field(..., description="ID of backup to export")
  export_format: str = Field(
    default="original",
    description="Export format - only 'original' is supported (compressed .lbdb file)",
    pattern="^original$",  # Only allow original format
  )


class BackupRestoreRequest(BaseModel):
  """Request model for restoring from a backup."""

  create_system_backup: bool = Field(
    default=True,
    description="Create a system backup of existing database before restore",
  )
  verify_after_restore: bool = Field(
    default=True, description="Verify database integrity after restore"
  )


class BackupDownloadUrlResponse(BaseModel):
  """Response model for backup download URL generation."""

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "download_url": "https://s3.amazonaws.com/robosystems-user-prod/graph-backups/databases/kg1a2b3c4d5/full/backup-20240115_100000.lbdb.zip?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=...",
          "expires_in": 3600,
          "expires_at": 1705315200.0,
          "backup_id": "bk1a2b3c4d5",
          "graph_id": "kg1a2b3c4d5",
        },
        {
          "download_url": "https://s3.amazonaws.com/robosystems-user-prod/graph-backups/databases/kg9f8e7d6c5/full/backup-20240114_183000.lbdb.zip?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=...",
          "expires_in": 86400,
          "expires_at": 1705401600.0,
          "backup_id": "bk9f8e7d6c5",
          "graph_id": "kg9f8e7d6c5",
        },
        {
          "download_url": "https://account.r2.cloudflarestorage.com/robosystems-downloads/downloads/sec/sec.lbdb.zst?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=...",
          "expires_in": 300,
          "expires_at": 1705314900.0,
          "backup_id": "bksec123456",
          "graph_id": "sec",
        },
      ]
    }
  )

  download_url: str = Field(
    ...,
    description="Pre-signed S3 URL for downloading the backup file",
    examples=[
      "https://s3.amazonaws.com/robosystems-backups/kg1a2b3c4d5/backup.lbdb.tar.gz?X-Amz-Credential=..."
    ],
  )
  expires_in: int = Field(
    ...,
    description="URL expiration time in seconds from now",
    examples=[3600],
    ge=300,
    le=86400,
  )
  expires_at: float = Field(
    ...,
    description="Unix timestamp when the URL expires",
    examples=[1705315200.0],
  )
  backup_id: str = Field(..., description="Backup identifier", examples=["bk1a2b3c4d5"])
  graph_id: str = Field(
    ..., description="Graph database identifier", examples=["kg1a2b3c4d5"]
  )
