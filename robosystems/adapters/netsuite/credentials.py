"""Where a connection's NetSuite credentials come from.

Two sources:

- ``env``: the deployment holds one integration's credentials in its
  ``NETSUITE_*`` secrets (a git-ignored ``.env`` locally, Secrets Manager
  when deployed). The connection stores only that it uses them, and its sync
  settings, so rotating a secret takes effect at the next sync.
- ``oauth``: a user signed in to NetSuite and consented (authorization code
  grant, public client with PKCE). The connection stores that user's grant,
  encrypted like every connection credential, and the refresh token is
  replaced each time it is spent. See ``client/authcode.py``.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from robosystems.adapters.netsuite.client.auth import (
  CredentialSource,
  credentials_from_bundle,
)
from robosystems.adapters.netsuite.client.authcode import (
  AuthCodeCredentials,
  AuthCodeGrant,
)
from robosystems.config import env

ENV_SOURCE = "env"
OAUTH_SOURCE = "oauth"

_ENV_FIELDS: dict[str, dict[str, str]] = {
  "m2m": {
    "client_id": "NETSUITE_CLIENT_ID",
    "certificate_id": "NETSUITE_CERTIFICATE_ID",
    "private_key": "NETSUITE_PRIVATE_KEY",
  },
  "tba": {
    "consumer_key": "NETSUITE_CONSUMER_KEY",
    "consumer_secret": "NETSUITE_CONSUMER_SECRET",
    "token_id": "NETSUITE_TOKEN_ID",
    "token_secret": "NETSUITE_TOKEN_SECRET",
  },
}


class NetSuiteNotConfiguredError(ValueError):
  """The deployment lacks a NetSuite secret the connection needs."""


def env_bundle() -> dict[str, str]:
  """The deployment's credential bundle, in the shape
  ``credentials_from_bundle`` reads. Raises naming the missing variables,
  never a value."""
  auth_type = (env.NETSUITE_AUTH_TYPE or "m2m").strip().lower()
  fields = _ENV_FIELDS.get(auth_type)
  if fields is None:
    raise NetSuiteNotConfiguredError(
      f"NETSUITE_AUTH_TYPE must be m2m or tba, not {auth_type!r}"
    )
  bundle = {"auth_type": auth_type}
  missing = []
  for field, variable in fields.items():
    value = str(getattr(env, variable, "") or "").strip()
    if not value:
      missing.append(variable)
    bundle[field] = value
  if missing:
    raise NetSuiteNotConfiguredError(
      f"NetSuite {auth_type} connections need {', '.join(missing)} set on "
      "this deployment"
    )
  if "private_key" in bundle:
    # A PEM kept on one .env line carries its newlines as "\n".
    bundle["private_key"] = bundle["private_key"].replace("\\n", "\n")
  return bundle


def stored_bundle(sync_config: Mapping[str, Any]) -> dict[str, Any]:
  """What a connection stores as its credentials: the source and its sync
  settings, no secret."""
  return {"credential_source": ENV_SOURCE, "sync_config": dict(sync_config)}


def oauth_bundle(client_id: str, sync_config: Mapping[str, Any]) -> dict[str, Any]:
  """What a connection awaiting its user's sign-in stores: the integration's
  public client id and its sync settings. The grant is added at the
  callback."""
  return {
    "credential_source": OAUTH_SOURCE,
    "client_id": client_id,
    "sync_config": dict(sync_config),
  }


def oauth_client_id(override: str | None = None) -> str:
  """The integration record's client id for the sign-in: the connection's
  own when given, else the deployment's ``NETSUITE_OAUTH_CLIENT_ID``. A
  public client has no secret, so this is configuration, not a credential."""
  client_id = (override or env.NETSUITE_OAUTH_CLIENT_ID or "").strip()
  if not client_id:
    raise NetSuiteNotConfiguredError(
      "NetSuite sign-in needs the integration record's client id: set "
      "NETSUITE_OAUTH_CLIENT_ID on this deployment or pass client_id"
    )
  return client_id


def grant_from_bundle(stored: Mapping[str, Any]) -> AuthCodeGrant:
  """The user's grant an ``oauth`` connection holds. Empty tokens when the
  sign-in has not completed, which the credential source treats as expired."""
  raw = stored.get("expires_at")
  expires_at = 0.0
  if raw:
    try:
      parsed = datetime.fromisoformat(str(raw))
    except ValueError:
      parsed = None
    if parsed is not None:
      if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
      expires_at = parsed.timestamp()
  return AuthCodeGrant(
    client_id=str(stored.get("client_id") or ""),
    access_token=str(stored.get("access_token") or ""),
    refresh_token=str(stored.get("refresh_token") or ""),
    expires_at=expires_at,
    scope=str(stored.get("scope") or ""),
  )


def grant_fields(grant: AuthCodeGrant) -> dict[str, Any]:
  """The grant as stored on the connection, merged over its bundle."""
  return {
    "credential_source": OAUTH_SOURCE,
    "client_id": grant.client_id,
    "access_token": grant.access_token,
    "refresh_token": grant.refresh_token,
    "token_type": "Bearer",
    "expires_at": grant_expiry(grant).isoformat(),
    "scope": grant.scope,
  }


def grant_expiry(grant: AuthCodeGrant) -> datetime:
  return datetime.fromtimestamp(grant.expires_at, tz=UTC)


def credential_source_for(
  account_id: str, stored: Mapping[str, Any], *, connection_id: str
) -> CredentialSource:
  """The credential source for one connection's requests. An ``oauth``
  connection refreshes through its own row, so concurrent runs never spend
  the same refresh token twice."""
  if stored.get("credential_source") == OAUTH_SOURCE:
    from robosystems.adapters.netsuite.token_store import (
      ConnectionTokenStore,
    )

    return AuthCodeCredentials(account_id, store=ConnectionTokenStore(connection_id))
  return credentials_from_bundle(account_id, resolve_bundle(stored))


def resolve_bundle(stored: Mapping[str, Any]) -> Mapping[str, Any]:
  """The deployment's credentials, for an ``env`` connection. A connection
  never carries integration secrets of its own, so any other source is
  refused rather than read off the row."""
  source = stored.get("credential_source")
  if source != ENV_SOURCE:
    raise NetSuiteNotConfiguredError(
      f"NetSuite connection has no usable credential source ({source!r})"
    )
  return env_bundle()


def field_defaults(
  stored: Mapping[str, Any],
) -> tuple[dict[str, str], dict[str, str]]:
  """The journal and line field values a connection sends on every journal
  it writes back: field script id → internal id."""
  config = stored.get("sync_config") or {}
  return (
    {str(k): str(v) for k, v in (config.get("journal_fields") or {}).items()},
    {str(k): str(v) for k, v in (config.get("line_fields") or {}).items()},
  )


def sync_settings(stored: Mapping[str, Any]) -> dict[str, str]:
  """The subsidiary and accounting book a connection was created for."""
  config = stored.get("sync_config") or {}
  return {
    "subsidiary_id": str(config.get("subsidiary_id") or ""),
    "accounting_book_id": str(config.get("accounting_book_id") or ""),
  }
