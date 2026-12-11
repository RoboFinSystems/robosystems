"""API models for subgraph management.

Every dedicated tier supports subgraphs; the per-graph maximum varies by tier
(see `.github/configs/graph.yml`).
"""

import re
from datetime import datetime
from enum import Enum

from pydantic import BaseModel, Field, field_validator


class SubgraphType(str, Enum):
  """Types of subgraphs."""

  STATIC = "static"  # Inherits the parent's base schema + extensions
  KNOWLEDGE = "knowledge"  # Knowledge-only schema (no base), for graph construction
  EMPTY = "empty"  # Bare database — no base schema, no extensions; define your own


class CreateSubgraphRequest(BaseModel):
  """Request model for creating a subgraph."""

  name: str = Field(
    ...,
    min_length=1,
    max_length=20,
    description="Alphanumeric name for the subgraph (e.g., dev, staging, prod1)",
    examples=["dev", "staging", "prod", "test1"],
  )

  display_name: str = Field(
    ...,
    min_length=1,
    max_length=100,
    description="Human-readable display name for the subgraph",
    examples=["Development Environment", "Staging Environment", "Production"],
  )

  description: str | None = Field(
    default=None,
    max_length=500,
    description="Optional description of the subgraph's purpose",
    examples=["Development environment for testing new features"],
  )

  schema_extensions: list[str] = Field(
    default_factory=list,
    description="Schema extensions to include (inherits from parent by default)",
    examples=[["roboledger", "roboinvestor"]],
  )

  subgraph_type: SubgraphType = Field(
    default=SubgraphType.STATIC,
    description=(
      "Type of subgraph: 'static' (parent's base + extensions), "
      "'knowledge' (knowledge-only schema), or 'empty' (bare database, "
      "no schema)."
    ),
  )

  metadata: dict[str, object] | None = Field(
    default=None,
    description="Additional metadata for the subgraph",
    examples=[{"environment": "development", "team": "engineering"}],
  )

  fork_parent: bool = Field(
    default=False,
    description=(
      "If true, copy all data from parent graph to create a 'fork'. Only a "
      "'static' subgraph can be forked: 'knowledge' and 'empty' start without "
      "the parent's tables, and the request is refused."
    ),
  )

  @field_validator("name")
  @classmethod
  def validate_name(cls, v: str) -> str:
    """Validate that the name is alphanumeric."""
    if not re.match(r"^[a-zA-Z0-9]{1,20}$", v):
      raise ValueError(
        "Subgraph name must be alphanumeric (letters and numbers only) and between 1-20 characters"
      )
    return v.lower()  # Normalize to lowercase


class SubgraphResponse(BaseModel):
  """Response model for a subgraph."""

  graph_id: str = Field(
    ...,
    description="Full subgraph identifier (e.g., kg123_dev)",
    examples=["kg5f2e5e0da65d45d69645_dev"],
  )

  parent_graph_id: str = Field(
    ..., description="Parent graph identifier", examples=["kg5f2e5e0da65d45d69645"]
  )

  subgraph_index: int = Field(
    ..., description="Numeric index of the subgraph", examples=[1, 2, 3]
  )

  subgraph_name: str = Field(
    ...,
    description="Alphanumeric name of the subgraph",
    examples=["dev", "staging", "prod"],
  )

  display_name: str = Field(
    ..., description="Human-readable display name", examples=["Development Environment"]
  )

  description: str | None = Field(
    default=None, description="Description of the subgraph's purpose"
  )

  subgraph_type: SubgraphType = Field(..., description="Type of subgraph")

  status: str = Field(
    ...,
    description="Current status of the subgraph",
    examples=["active", "creating", "deleting", "failed"],
  )

  created_at: datetime = Field(..., description="When the subgraph was created")

  updated_at: datetime = Field(..., description="When the subgraph was last updated")

  size_bytes: int | None = Field(
    default=None,
    description=(
      "On-disk footprint in bytes — the database, its write-ahead log, and "
      "its vector index. Prefer this over size_mb at subgraph scale."
    ),
  )

  size_mb: float | None = Field(
    default=None, description="Size of the subgraph database in megabytes"
  )

  node_count: int | None = Field(
    default=None, description="Number of nodes in the subgraph"
  )

  edge_count: int | None = Field(
    default=None, description="Number of edges in the subgraph"
  )

  last_accessed: datetime | None = Field(
    default=None, description="When the subgraph was last accessed"
  )

  metadata: dict[str, object] | None = Field(
    default=None, description="Additional metadata for the subgraph"
  )


class SubgraphSummary(BaseModel):
  """Summary model for listing subgraphs."""

  graph_id: str = Field(
    ..., description="Full subgraph identifier", examples=["kg5f2e5e0da65d45d69645_dev"]
  )

  subgraph_name: str = Field(..., description="Alphanumeric name", examples=["dev"])

  display_name: str = Field(
    ..., description="Human-readable name", examples=["Development Environment"]
  )

  subgraph_type: SubgraphType = Field(..., description="Type of subgraph")

  status: str = Field(..., description="Current status", examples=["active"])

  size_bytes: int | None = Field(
    default=None,
    description=(
      "On-disk footprint in bytes — the database, its write-ahead log, and "
      "its vector index. Prefer this over size_mb at subgraph scale."
    ),
  )

  size_mb: float | None = Field(
    default=None,
    description=(
      "Same footprint in megabytes. Derived from size_bytes; kept for "
      "callers that render MB directly."
    ),
  )

  created_at: datetime = Field(..., description="Creation timestamp")

  last_accessed: datetime | None = Field(
    default=None, description="Last access timestamp"
  )


class ListSubgraphsResponse(BaseModel):
  """Response model for listing subgraphs."""

  parent_graph_id: str = Field(
    ..., description="Parent graph identifier", examples=["kg5f2e5e0da65d45d69645"]
  )

  parent_graph_name: str = Field(
    ..., description="Parent graph name", examples=["My Company Graph"]
  )

  parent_graph_tier: str = Field(
    ..., description="Parent graph tier", examples=["ladybug-large", "ladybug-xlarge"]
  )

  subgraphs_enabled: bool = Field(
    ...,
    description="Whether subgraphs are enabled for this tier",
  )

  subgraph_count: int = Field(..., description="Total number of subgraphs", ge=0)

  max_subgraphs: int | None = Field(
    default=None,
    description="Maximum allowed subgraphs for this tier (None = unlimited)",
  )

  total_size_bytes: int | None = Field(
    default=None, description="Combined on-disk footprint of all subgraphs in bytes"
  )

  total_size_mb: float | None = Field(
    default=None, description="Combined size of all subgraphs in megabytes"
  )

  subgraphs: list[SubgraphSummary] = Field(..., description="List of subgraphs")


class DeleteSubgraphRequest(BaseModel):
  """Request model for deleting a subgraph."""

  force: bool = Field(
    default=False, description="Force deletion even if subgraph contains data"
  )

  backup_first: bool = Field(
    default=True, description="Create a backup before deletion"
  )

  backup_location: str | None = Field(
    default=None,
    description="S3 location for backup (uses default if not specified)",
    examples=["s3://my-bucket/backups/"],
  )


class DeleteSubgraphResponse(BaseModel):
  """Response model for subgraph deletion."""

  graph_id: str = Field(..., description="Deleted subgraph identifier")

  status: str = Field(
    ..., description="Deletion status", examples=["deleted", "deletion_scheduled"]
  )

  backup_location: str | None = Field(
    default=None, description="Location of backup if created"
  )

  deleted_at: datetime = Field(..., description="When deletion occurred")

  message: str | None = Field(
    default=None, description="Additional information about the deletion"
  )


class SubgraphAccessRequest(BaseModel):
  """Request model for granting subgraph access."""

  user_id: str = Field(..., description="User ID to grant access to")

  role: str = Field(
    ..., description="Role to grant", examples=["read", "write", "admin"]
  )

  subgraph_ids: list[str] | None = Field(
    default=None, description="Specific subgraphs to grant access to (None = all)"
  )


class SubgraphAccessResponse(BaseModel):
  """Response model for subgraph access management."""

  user_id: str = Field(..., description="User ID")

  parent_graph_id: str = Field(..., description="Parent graph ID")

  role: str = Field(..., description="Granted role")

  subgraph_access: list[str] = Field(
    ..., description="List of subgraph IDs user has access to"
  )

  granted_at: datetime = Field(..., description="When access was granted")

  granted_by: str = Field(..., description="Who granted the access")
