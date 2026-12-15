"""Shared OAuth models for connection providers."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field


class OAuthProvider(BaseModel):
  """OAuth provider configuration."""

  name: str = Field(..., description="Provider name (e.g., 'quickbooks')")
  client_id: str = Field(..., description="OAuth client ID")
  client_secret: str = Field(..., description="OAuth client secret")
  authorize_url: str = Field(..., description="OAuth authorization URL")
  token_url: str = Field(..., description="OAuth token exchange URL")
  scopes: list[str] = Field(..., description="Required OAuth scopes")
  redirect_uri: str = Field(..., description="OAuth callback URL")


class OAuthInitRequest(BaseModel):
  """Request to initiate OAuth flow."""

  connection_id: str = Field(..., description="Connection ID to link OAuth to")
  redirect_uri: str | None = Field(
    default=None, description="Override default redirect URI"
  )
  additional_params: dict[str, str] | None = Field(
    default=None, description="Provider-specific parameters"
  )


class OAuthInitResponse(BaseModel):
  """Where the user authorizes: a redirect URL, or a token for an embedded widget."""

  auth_url: str | None = Field(
    default=None,
    description=(
      "URL to redirect the user to for authorization. Null for providers that "
      "authorize in an embedded widget (Plaid: see link_token)."
    ),
  )
  link_token: str | None = Field(
    default=None,
    description=(
      "Plaid only: the token that opens Plaid Link. Link's public_token completes "
      "the flow through the callback, as code."
    ),
  )
  state: str = Field(..., description="OAuth state for security")
  expires_at: datetime = Field(..., description="When this OAuth request expires")


class OAuthCallbackRequest(BaseModel):
  """OAuth callback parameters."""

  code: str = Field(
    ...,
    description=(
      "Authorization code from the OAuth provider (Plaid: the public_token Link "
      "returned)"
    ),
  )
  state: str = Field(..., description="OAuth state for verification")
  realm_id: str | None = Field(
    default=None,
    description=(
      "QuickBooks: the realm ID. NetSuite: the `company` the redirect returns "
      "(the account id)."
    ),
  )
  error: str | None = Field(
    default=None, description="OAuth error if authorization failed"
  )
  error_description: str | None = Field(default=None, description="OAuth error details")


class OAuthCallbackResponse(BaseModel):
  """Result of completing an OAuth authorization flow."""

  success: bool = Field(..., description="Whether the connection was established")
  message: str = Field(..., description="Human-readable outcome of the exchange")
  connection_id: str = Field(
    ..., description="Connection the authorization was linked to"
  )
  auto_sync_task_id: str | None = Field(
    default=None,
    description="Task id of the initial sync started after connecting, or null when no sync was kicked off",
  )


class OAuthTokens(BaseModel):
  """OAuth tokens from provider."""

  access_token: str = Field(..., description="OAuth access token")
  refresh_token: str | None = Field(default=None, description="OAuth refresh token")
  token_type: str = Field(default="Bearer", description="Token type")
  expires_in: int | None = Field(default=None, description="Token expiry in seconds")
  expires_at: datetime | None = Field(
    default=None, description="Calculated expiry time"
  )
  scope: str | None = Field(default=None, description="Granted scopes")


class OAuthConnectionUpdate(BaseModel):
  """Update connection with OAuth credentials."""

  tokens: OAuthTokens
  provider_data: dict[str, object] = Field(
    ..., description="Provider-specific data (e.g., realm_id)"
  )
  status: Literal["connected", "error"] = Field(
    ..., description="Connection status after OAuth"
  )
