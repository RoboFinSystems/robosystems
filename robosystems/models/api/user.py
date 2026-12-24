"""User management API models."""

from typing import Any

from pydantic import BaseModel, EmailStr, Field


class AccountInfo(BaseModel):
  """Provider account information."""

  provider: str = Field(
    ..., description="Authentication provider ID (e.g., 'github', 'google')"
  )
  provider_type: str = Field(..., description="Type of provider")
  provider_account_id: str = Field(..., description="Account ID at the provider")

  class Config:
    json_schema_extra: dict[str, object] = {
      "example": {
        "provider": "github",
        "provider_type": "oauth",
        "provider_account_id": "12345",
      }
    }


class UserResponse(BaseModel):
  """User information response model."""

  id: str = Field(..., description="Unique identifier for the user")
  name: str | None = Field(default=None, description="User's display name")
  email: str | None = Field(default=None, description="User's email address")
  email_verified: bool = Field(
    default=False, description="Whether user's email is verified"
  )
  pending_email: str | None = Field(
    default=None,
    description=(
      "A new address waiting for confirmation. Set on the response to the "
      "update that asked for the change; `email` stays the current address "
      "until the link sent to the new one is opened."
    ),
  )
  accounts: list[AccountInfo] = Field(
    default_factory=list, description="User's authentication accounts"
  )

  class Config:
    json_schema_extra: dict[str, object] = {
      "example": {
        "id": "user-123",
        "name": "johndoe",
        "email": "john@example.com",
        "email_verified": True,
        "accounts": [
          {
            "provider": "github",
            "provider_type": "oauth",
            "provider_account_id": "12345",
          },
          {
            "provider": "google",
            "provider_type": "oauth",
            "provider_account_id": "67890",
          },
        ],
      }
    }


class UpdateUserRequest(BaseModel):
  """Request model for updating user profile.

  Changing `email` re-authenticates: a fresh proof (password re-entry or a
  `mgmt`-flow passkey assertion) must accompany the request, exactly as
  passkey enrollment and removal require. Name-only updates need no proof.
  The new address takes effect once the link sent to it is confirmed.
  """

  name: str | None = Field(
    default=None, min_length=1, max_length=100, description="User's display name"
  )
  email: EmailStr | None = Field(
    default=None,
    description="New email address; held as pending until it is confirmed",
  )
  reauth_password: str | None = Field(
    default=None,
    description="Password re-entry, required to change email for a "
    "password-holding account",
  )
  reauth_assertion: dict[str, Any] | None = Field(
    default=None,
    description="A fresh mgmt-flow passkey assertion, required to change email "
    "for a passkey-only account",
  )


class UpdatePasswordRequest(BaseModel):
  """Request model for updating user password."""

  current_password: str = Field(..., min_length=8, description="Current password")
  new_password: str = Field(..., min_length=8, description="New password")
  confirm_password: str = Field(..., min_length=8, description="Confirm new password")


class SetSelectedGraphRequest(BaseModel):
  """Request model for setting the user's selected graph."""

  graph_id: str = Field(
    ...,
    min_length=1,
    description="The graph the apps open on the caller's next load",
    examples=["kg1a2b3c4d5"],
  )


class GraphInfo(BaseModel):
  """Graph information for user."""

  graphId: str = Field(
    ..., description="Graph database identifier", examples=["kg1a2b3c4d5", "sec"]
  )
  graphName: str = Field(
    ...,
    description="Display name for the graph",
    examples=["Acme Consulting LLC", "SEC EDGAR Filings"],
  )
  description: str = Field(
    default="",
    description="Free-form description ('' when unset)",
    examples=["", "Primary operating entity, consolidated monthly"],
  )
  tags: list[str] = Field(
    default_factory=list,
    description="Organizational tags for the graph",
    examples=[[], ["consulting", "production"]],
  )
  role: str = Field(
    ..., description="User's role/access level", examples=["admin", "member", "read"]
  )
  isSelected: bool = Field(
    ...,
    description="Whether this is the currently selected graph",
    examples=[True, False],
  )
  createdAt: str = Field(
    ..., description="Creation timestamp", examples=["2024-01-15T10:00:00Z"]
  )
  isRepository: bool = Field(
    default=False,
    description="Whether this is a shared repository (vs user graph)",
    examples=[False, True],
  )
  repositoryType: str | None = Field(
    default=None,
    description="Repository type if isRepository=true",
    examples=[None, "sec", "industry", "economic"],
  )
  schemaExtensions: list[str] = Field(
    default_factory=list,
    description="List of schema extensions installed on this graph",
    examples=[[], ["roboledger"], ["roboledger", "roboinvestor"]],
  )
  isSubgraph: bool = Field(
    default=False,
    description="Whether this is a subgraph (vs a main graph)",
    examples=[False, True],
  )
  parentGraphId: str | None = Field(
    default=None,
    description="Parent graph ID if this is a subgraph",
    examples=[None, "kg1a2b3c4d5"],
  )
  graphType: str = Field(
    default="entity",
    description="Type of graph: generic, entity, or repository",
    examples=["entity", "generic", "repository"],
  )
  status: str = Field(
    default="active",
    description="Graph lifecycle status: active, suspended, deprovisioned",
    examples=["active", "suspended"],
  )

  class Config:
    json_schema_extra = {
      "examples": [
        {
          "graphId": "kg1a2b3c4d5",
          "graphName": "Acme Consulting LLC",
          "description": "Primary operating entity, consolidated monthly",
          "tags": ["consulting", "production"],
          "role": "admin",
          "isSelected": True,
          "createdAt": "2024-01-15T10:00:00Z",
          "isRepository": False,
          "repositoryType": None,
          "schemaExtensions": ["roboledger"],
          "isSubgraph": False,
          "parentGraphId": None,
          "graphType": "entity",
          "status": "active",
        },
        {
          "graphId": "kg9z8y7x6w5_dev",
          "graphName": "TechCorp Enterprises - Dev",
          "description": "",
          "tags": ["sandbox"],
          "role": "member",
          "isSelected": False,
          "createdAt": "2024-02-20T14:30:00Z",
          "isRepository": False,
          "repositoryType": None,
          "schemaExtensions": ["roboledger", "roboinvestor"],
          "isSubgraph": True,
          "parentGraphId": "kg9z8y7x6w5",
          "graphType": "entity",
          "status": "active",
        },
        {
          "graphId": "sec",
          "graphName": "SEC EDGAR Filings",
          "description": "",
          "tags": [],
          "role": "read",
          "isSelected": False,
          "createdAt": "2024-01-01T00:00:00Z",
          "isRepository": True,
          "repositoryType": "sec",
          "schemaExtensions": [],
          "isSubgraph": False,
          "parentGraphId": None,
          "graphType": "repository",
          "status": "active",
        },
      ]
    }


class UserGraphsResponse(BaseModel):
  """User graphs response model."""

  graphs: list[GraphInfo] = Field(..., description="List of accessible graphs")
  selectedGraphId: str | None = Field(
    default=None,
    description="Currently selected graph ID",
    examples=["kg1a2b3c4d5", None],
  )

  class Config:
    json_schema_extra = {
      "examples": [
        {
          "graphs": [
            {
              "graphId": "kg1a2b3c4d5",
              "graphName": "Acme Consulting LLC",
              "role": "admin",
              "isSelected": True,
              "createdAt": "2024-01-15T10:00:00Z",
            },
            {
              "graphId": "kg9z8y7x6w5",
              "graphName": "TechCorp Enterprises",
              "role": "member",
              "isSelected": False,
              "createdAt": "2024-02-20T14:30:00Z",
            },
          ],
          "selectedGraphId": "kg1a2b3c4d5",
        },
        {
          "graphs": [],
          "selectedGraphId": None,
        },
      ]
    }


class CreateAPIKeyRequest(BaseModel):
  """Request model for creating a new API key."""

  name: str = Field(
    ..., min_length=1, max_length=100, description="Name for the API key"
  )
  description: str | None = Field(
    default=None, max_length=500, description="Optional description"
  )
  expires_at: str | None = Field(
    default=None,
    description="Optional expiration date in ISO format (e.g. 2024-12-31T23:59:59Z)",
  )
  graph_id: str | None = Field(
    default=None,
    max_length=100,
    description="Optional graph scope. A scoped key works only for this graph "
    "(and its subgraphs) and is the only kind of key accepted in an MCP "
    "connector URL. Omit for an account-wide key.",
  )


class APIKeyInfo(BaseModel):
  """API key information response model."""

  id: str = Field(..., description="API key ID")
  name: str = Field(..., description="API key name")
  description: str | None = Field(default=None, description="API key description")
  prefix: str = Field(..., description="API key prefix for identification")
  is_active: bool = Field(..., description="Whether the key is active")
  last_used_at: str | None = Field(default=None, description="Last used timestamp")
  expires_at: str | None = Field(default=None, description="Expiration timestamp")
  created_at: str = Field(..., description="Creation timestamp")
  graph_id: str | None = Field(
    default=None, description="Graph scope; null means account-wide"
  )


class CreateAPIKeyResponse(BaseModel):
  """Response model for creating a new API key."""

  api_key: APIKeyInfo = Field(..., description="API key information")
  key: str = Field(..., description="The actual API key (only shown once)")


class APIKeysResponse(BaseModel):
  """Response model for listing API keys."""

  api_keys: list[APIKeyInfo] = Field(..., description="List of user's API keys")


class OAuthGrantInfo(BaseModel):
  """A connected app: one OAuth consent for one client on one graph."""

  id: str = Field(..., description="Grant ID")
  client_name: str = Field(..., description="The connected client's display name")
  client_uri: str | None = Field(
    default=None, description="The client's homepage, if declared"
  )
  client_is_trusted: bool = Field(
    ...,
    description="Whether the client is on the trusted list (pre-registered, or a "
    "known metadata-document host). Untrusted clients registered themselves.",
  )
  graph_id: str = Field(..., description="The one graph this consent reaches")
  graph_name: str | None = Field(
    default=None, description="The graph's display name, when the graph still exists"
  )
  resource: str = Field(
    ..., description="The MCP URL the grant's tokens are bound to (their audience)"
  )
  scope: str = Field(..., description="Granted scopes, space-separated")
  created_at: str = Field(..., description="When the user consented")
  last_used_at: str | None = Field(default=None, description="Last token use, if any")


class OAuthGrantsResponse(BaseModel):
  """Response model for listing connected apps."""

  grants: list[OAuthGrantInfo] = Field(
    ..., description="Active OAuth grants, newest first"
  )


class UpdateAPIKeyRequest(BaseModel):
  """Request model for updating an API key."""

  name: str | None = Field(
    default=None, min_length=1, max_length=100, description="New name for the API key"
  )
  description: str | None = Field(
    default=None, max_length=500, description="New description"
  )
