"""NetSuite connection provider: connect, sign-in, sync and disconnect.

NetSuite keeps the group parent's books, as QuickBooks does. A connection
gets its credentials one of two ways (``adapters/netsuite/credentials.py``):

- ``oauth`` (the default): the connection is created ``pending_oauth`` and a
  user signs in to the account (authorization code grant, public client
  with PKCE). The callback checks the account, stores the user's grant,
  hands the connection the books and starts the first sync. A connection
  whose grant has lapsed goes ``needs_reauth`` and signs in again the same
  way.
- ``env``: off unless ``NETSUITE_ENV_CREDENTIAL_CONNECTIONS_ENABLED`` (a
  single-account self-hosted deployment). The deployment's integration
  credentials (the ``NETSUITE_*`` secrets) are proven against the account when the connection is created,
  and the row is ``connected`` at once.

It mirrors the books (``shadow``) until its write policy is changed. The
pipeline lives in ``adapters/netsuite``.
"""

import asyncio
from datetime import UTC, datetime
from typing import Any

import httpx
from fastapi import HTTPException, status
from sqlalchemy import select
from sqlalchemy.orm import Session

from ...adapters.netsuite import queries
from ...adapters.netsuite.client import (
  NetSuiteAuthError,
  NetSuiteClient,
  NetSuiteError,
  NetSuiteRequestError,
  credentials_from_bundle,
)
from ...adapters.netsuite.client.auth import account_realm
from ...adapters.netsuite.client.authcode import (
  AuthCodeCredentials,
  MemoryTokenStore,
  authorize_url,
  exchange_code,
  pkce_challenge,
  pkce_pair,
  revoke_grant,
)
from ...adapters.netsuite.credentials import (
  OAUTH_SOURCE,
  env_bundle,
  grant_expiry,
  grant_fields,
  grant_from_bundle,
  oauth_bundle,
  oauth_client_id,
  stored_bundle,
  sync_settings,
)
from ...config import env
from ...logger import logger
from ...models.api.common import ErrorCode, create_error_response
from ...models.api.graphs.connections import NetSuiteConnectionConfig
from ...operations.connection_service import ConnectionService
from .types import SyncOutcome

PROVIDER = "netsuite"

# Answers on any account the role can query, OneWorld or not.
_PROBE_SQL = "SELECT 1 AS ok FROM dual"


def _open_client(account_id: str, bundle: dict[str, str]) -> NetSuiteClient:
  return NetSuiteClient(credentials_from_bundle(account_id, bundle))


def _open_grant_client(account_id: str, store: MemoryTokenStore) -> NetSuiteClient:
  return NetSuiteClient(AuthCodeCredentials(account_id, store=store))


def probe_account(account_id: str, bundle: dict[str, str]) -> str | None:
  """Prove the credentials can query the account; the name of its top
  subsidiary when the role can read it, else None.

  Raises ``NetSuiteAuthError`` or ``NetSuiteError`` when NetSuite refuses.
  """
  with _open_client(account_id, bundle) as client:
    return _probe(client)


def probe_grant(account_id: str, store: MemoryTokenStore) -> str | None:
  """``probe_account`` for a user's fresh grant. A refresh on the way leaves
  the new grant in ``store``."""
  with _open_grant_client(account_id, store) as client:
    return _probe(client)


def _probe(client: NetSuiteClient) -> str | None:
  client.suiteql(_PROBE_SQL)
  try:
    subsidiaries = client.suiteql(queries.subsidiaries())
  except NetSuiteRequestError:
    return None
  roots = [s for s in subsidiaries if not s.get("parent")]
  if not roots:
    return None
  return str(roots[0].get("name") or "") or None


def _sync_config(config: NetSuiteConnectionConfig) -> dict[str, Any]:
  return {
    "subsidiary_id": config.subsidiary_id or "",
    "accounting_book_id": config.accounting_book_id or "",
    "journal_fields": dict(config.journal_fields),
    "line_fields": dict(config.line_fields),
  }


async def create_netsuite_connection(
  entity_id: str,
  config: NetSuiteConnectionConfig,
  user_id: str,
  graph_id: str,
  db: Session,
) -> str:
  """Open a NetSuite connection.

  ``oauth``: a ``pending_oauth`` row for a user to sign in to; nothing talks
  to NetSuite yet. ``env``: prove the deployment's credentials against the
  account, open a ``connected`` connection that keeps the group parent's
  books, and start its first sync.

  A deployment without the client id or secrets is refused (``ValueError``,
  naming the missing variables); an account that refuses the deployment's
  credentials is a 400. Nothing is stored for a refused connect.
  """
  sync_config = _sync_config(config)
  if config.credential_source == OAUTH_SOURCE:
    connection_data = await ConnectionService.create_connection(
      entity_id=entity_id,
      provider=PROVIDER,
      user_id=user_id,
      credentials=oauth_bundle(oauth_client_id(config.client_id), sync_config),
      metadata={"status": "pending_oauth", "realm_id": config.account_id},
      graph_id=graph_id,
      db_session=db,
    )
    return str(connection_data["connection_id"])

  if not env.NETSUITE_ENV_CREDENTIAL_CONNECTIONS_ENABLED:
    raise ValueError(
      "NetSuite connections on this deployment's own credentials are not "
      "enabled; connect by signing in to NetSuite."
    )
  account_id = config.account_id
  if not account_id:
    raise ValueError("A NetSuite connection on env credentials needs account_id")
  bundle = env_bundle()
  try:
    entity_name = await asyncio.to_thread(probe_account, account_id, bundle)
  except (NetSuiteAuthError, NetSuiteError, httpx.HTTPError) as exc:
    logger.warning(
      f"NetSuite refused the credentials for account {account_id}: {type(exc).__name__}"
    )
    raise HTTPException(
      status_code=status.HTTP_400_BAD_REQUEST,
      detail=(
        f"NetSuite account {account_id} refused this deployment's "
        "credentials, or its role cannot run SuiteQL."
      ),
    ) from exc

  connection_data = await ConnectionService.create_connection(
    entity_id=entity_id,
    provider=PROVIDER,
    user_id=user_id,
    credentials=stored_bundle(sync_config),
    metadata={
      "status": "connected",
      "realm_id": account_id,
      "entity_name": entity_name,
    },
    graph_id=graph_id,
    db_session=db,
  )
  connection_id = str(connection_data["connection_id"])
  await _dispatch_first_sync(graph_id, connection_id, user_id)
  return connection_id


def repark_netsuite_connection(
  connection_id: str, config: NetSuiteConnectionConfig | None, db: Session
) -> dict[str, Any] | None:
  """A second create for a row still waiting on its sign-in replaces the
  whole of what was asked for, a corrected client id or account included.
  An ``env`` request has no sign-in to correct and changes nothing."""
  if config is None or config.credential_source != OAUTH_SOURCE:
    return None
  wanted = oauth_bundle(oauth_client_id(config.client_id), _sync_config(config))
  return ConnectionService.repark(
    connection_id,
    lambda _stored: wanted,
    db,
    realm_id=config.account_id,
    replace_realm=True,
  )


async def _dispatch_first_sync(graph_id: str, connection_id: str, user_id: str) -> None:
  """Best-effort: a failed dispatch leaves a connected row the operator can
  sync by hand; it never fails the connect."""
  from ...operations.connection_service import dispatch_connection_sync

  try:
    await dispatch_connection_sync(
      graph_id=graph_id,
      connection_id=connection_id,
      user_id=user_id,
      full_rebuild=True,
    )
  except Exception as exc:
    logger.warning(
      f"First NetSuite sync not dispatched for connection {connection_id}: {exc}"
    )


def _sign_in_bundle(connection: dict[str, Any]) -> dict[str, Any]:
  stored = dict(connection.get("credentials") or {})
  if stored.get("credential_source") != OAUTH_SOURCE:
    raise create_error_response(
      status_code=status.HTTP_400_BAD_REQUEST,
      detail=(
        "This NetSuite connection uses the deployment's own credentials; "
        "it has no sign-in."
      ),
      code=ErrorCode.PROVIDER_ERROR,
    )
  return stored


def _configured_account(connection: dict[str, Any]) -> str | None:
  """The account the connection was created for, or None when the user
  picks it at NetSuite's shared login."""
  return str((connection.get("metadata") or {}).get("realm_id") or "") or None


def _account_id(connection: dict[str, Any]) -> str:
  account_id = _configured_account(connection) or ""
  if not account_id:
    raise create_error_response(
      status_code=status.HTTP_400_BAD_REQUEST,
      detail="This NetSuite connection names no account.",
      code=ErrorCode.INVALID_INPUT,
    )
  return account_id


def _sign_in_redirect_uri(requested: str | None) -> str:
  """The callback page NetSuite sends the user back to: a trusted origin,
  and https, the only scheme NetSuite redirects to. It must also be the
  Redirect URI on the account's integration record."""
  from .oauth_handler import OAuthHandler

  if requested:
    OAuthHandler._validate_redirect_uri(requested)
    redirect_uri = requested
  else:
    redirect_uri = f"{env.ROBOSYSTEMS_API_URL}/v1/oauth/callback/{PROVIDER}"
  if not redirect_uri.lower().startswith("https://"):
    raise create_error_response(
      status_code=status.HTTP_400_BAD_REQUEST,
      detail=(
        "NetSuite only redirects to https addresses. Serve the callback page "
        "over https (locally, through a tunnel listed in EXTRA_CORS_ORIGINS)."
      ),
      code=ErrorCode.INVALID_INPUT,
    )
  return redirect_uri


def start_netsuite_sign_in(
  connection: dict[str, Any],
  *,
  connection_id: str,
  user_id: str,
  redirect_uri: str | None,
) -> tuple[str, str]:
  """The authorize URL a user signs in at, and its state. The PKCE verifier
  stays in the state record on the server; only its challenge is sent."""
  from .oauth_handler import OAuthState

  stored = _sign_in_bundle(connection)
  account_id = _configured_account(connection)
  client_id = oauth_client_id(str(stored.get("client_id") or "") or None)
  callback = _sign_in_redirect_uri(redirect_uri)
  verifier, challenge = pkce_pair()
  state = OAuthState.create(
    connection_id, user_id, callback, extra={"code_verifier": verifier}
  )
  logger.info(
    f"NetSuite sign-in started for connection {connection_id}: "
    f"challenge={challenge} redirect_uri={callback}"
  )
  url = authorize_url(
    account_id,
    client_id=client_id,
    redirect_uri=callback,
    state=state,
    code_challenge=challenge,
  )
  return url, state


def _account_from_callback(
  graph_id: str,
  connection: dict[str, Any],
  connection_id: str,
  company: str | None,
  db: Session,
) -> str:
  """The account a user picked at NetSuite's shared login, from the
  callback's ``company``. As with a QuickBooks company, only the account
  that built the graph's books may attach to them: another is refused (409)
  before the code is exchanged, and a pending connection is withdrawn."""
  from ..connection_service import (
    ProviderConflictError,
    assert_same_company,
    withdraw_pending_connection,
  )

  try:
    account_id = account_realm(company or "")
  except ValueError:
    raise create_error_response(
      status_code=status.HTTP_400_BAD_REQUEST,
      detail=(
        "NetSuite's callback named no account. Pass its `company` as "
        "`realm_id`, or start the connection again."
      ),
      code=ErrorCode.INVALID_INPUT,
    ) from None
  if connection.get("status") == "pending_oauth":
    try:
      assert_same_company(graph_id, PROVIDER, account_id, db)
    except ProviderConflictError as conflict:
      withdraw_pending_connection(connection_id, db)
      raise create_error_response(
        status_code=conflict.http_status,
        detail=conflict.message,
        code=conflict.code,
      ) from conflict
  return account_id


def _same_account(company: str, account_id: str) -> bool:
  try:
    return account_realm(company) == account_realm(account_id)
  except ValueError:
    return False


async def complete_netsuite_sign_in(
  *,
  graph_id: str,
  connection: dict[str, Any],
  connection_id: str,
  code: str,
  redirect_uri: str,
  code_verifier: str,
  company: str | None,
  user_id: str,
  db: Session,
) -> dict[str, Any]:
  """Finish a sign-in: check the account, exchange the code, prove the
  role can query, store the grant, take the books, start the first sync.

  Signing in to another account is refused (409) before the code is
  exchanged, so no grant exists for it. A role that cannot run SuiteQL is
  refused (400) and its grant revoked; nothing is stored.
  """
  from ...models.core import ConnectionCredentials
  from ...models.core.connection.connection import Connection
  from ..connection_service import dispatch_first_sync

  stored = _sign_in_bundle(connection)
  if not code_verifier:
    raise create_error_response(
      status_code=status.HTTP_400_BAD_REQUEST,
      detail="Invalid or expired OAuth state",
      code=ErrorCode.INVALID_INPUT,
    )
  configured = _configured_account(connection)
  account_id = configured or _account_from_callback(
    graph_id, connection, connection_id, company, db
  )
  if company and not _same_account(company, account_id):
    raise create_error_response(
      status_code=status.HTTP_409_CONFLICT,
      detail=(
        f"You signed in to another NetSuite account; this connection is for "
        f"{account_id}. Sign in to that account, or connect the other one as "
        "a new connection."
      ),
      code=ErrorCode.INVALID_INPUT,
    )

  client_id = oauth_client_id(str(stored.get("client_id") or "") or None)
  # The challenge and redirect are public (both travel in the authorize URL);
  # comparing them with that URL tells a PKCE mismatch from a redirect one.
  logger.info(
    f"NetSuite sign-in exchange for connection {connection_id}: "
    f"challenge={pkce_challenge(code_verifier)} redirect_uri={redirect_uri}"
  )
  try:
    grant = await asyncio.to_thread(
      exchange_code,
      account_id,
      client_id=client_id,
      code=code,
      redirect_uri=redirect_uri,
      code_verifier=code_verifier,
    )
  except NetSuiteAuthError as exc:
    logger.warning(
      f"NetSuite refused the sign-in code for connection {connection_id}: "
      f"{exc.code or 'no error code'}"
    )
    raise create_error_response(
      status_code=status.HTTP_400_BAD_REQUEST,
      detail="NetSuite refused the sign-in. Start the connection again.",
      code=ErrorCode.PROVIDER_ERROR,
    ) from exc

  store = MemoryTokenStore(grant)
  try:
    entity_name = await asyncio.to_thread(probe_grant, account_id, store)
  except (NetSuiteAuthError, NetSuiteError, httpx.HTTPError) as exc:
    logger.warning(
      f"NetSuite role cannot query account {account_id} for connection "
      f"{connection_id}: {type(exc).__name__}"
    )
    await asyncio.to_thread(revoke_grant, account_id, store.grant)
    raise create_error_response(
      status_code=status.HTTP_400_BAD_REQUEST,
      detail=(
        "The NetSuite role you signed in with cannot run SuiteQL through REST "
        "web services. Sign in with a role that can."
      ),
      code=ErrorCode.PROVIDER_ERROR,
    ) from exc

  grant = store.grant
  existing = ConnectionCredentials.get_by_connection_id(connection_id, db, lock=True)
  # Read again: the form may have been corrected while NetSuite answered. A
  # correction to another account is not what this grant is for.
  named = db.execute(
    select(Connection.realm_id).where(Connection.id == connection_id)
  ).scalar()
  if named and not _same_account(str(named), account_id):
    db.rollback()
    await asyncio.to_thread(revoke_grant, account_id, grant)
    raise create_error_response(
      status_code=status.HTTP_409_CONFLICT,
      detail=(
        f"This connection was changed to {named} while you signed in to "
        f"{account_id}. Start the connection again."
      ),
      code=ErrorCode.INVALID_INPUT,
    )
  asked = existing.get_credentials() if existing is not None else stored
  merged = {**asked, **grant_fields(grant)}
  if existing is not None:
    existing.update_credentials(merged, db)
    existing.update_expiry(grant_expiry(grant), db)
  else:
    ConnectionCredentials.create(
      connection_id=connection_id,
      provider=PROVIDER,
      user_id=user_id,
      credentials=merged,
      session=db,
      expires_at=grant_expiry(grant),
    )

  metadata = dict(connection.get("metadata") or {})
  metadata.update(
    {
      "status": "connected",
      "realm_id": account_id,
      "last_auth": datetime.now(UTC).isoformat(),
      **({"entity_name": entity_name} if entity_name else {}),
    }
  )
  await ConnectionService.update(
    connection_id=connection_id,
    user_id=user_id,
    metadata=metadata,
    status="connected",
    graph_id=graph_id,
    db_session=db,
  )

  # Signed in: from here this connection is the entity's ledger of record.
  keeper = Connection.get_by_id(connection_id, db)
  if keeper is not None:
    if not keeper.entity_id:
      keeper.entity_id = f"entity_{graph_id}"
    keeper.become_keeper(db)

  # The grant is stored and the connection is live: a sync that cannot be
  # handed off now is logged and left for the sync endpoint, never a 500
  # that reads as a failed sign-in.
  is_first_sync = (connection.get("metadata") or {}).get("last_sync") is None
  message = "NetSuite connection established successfully"
  try:
    task_id = await dispatch_first_sync(
      graph_id=graph_id,
      connection_id=connection_id,
      user_id=user_id,
      full_rebuild=is_first_sync,
    )
  except Exception as exc:
    task_id = None
    message = (
      "NetSuite connection established; its first sync could not be started "
      "and can be started from the sync endpoint"
    )
    logger.warning(
      f"First NetSuite sync not dispatched for connection {connection_id}: {exc}"
    )
  logger.info(
    f"NetSuite sign-in completed for connection {connection_id}; sync "
    f"task_id={task_id} (first_sync={is_first_sync})"
  )
  return {
    "success": True,
    "message": message,
    "connection_id": connection_id,
    "auto_sync_task_id": task_id,
  }


def _stored_sync_settings(connection_id: str) -> dict[str, str]:
  from ...database import platform_session
  from ...models.core import ConnectionCredentials

  with platform_session() as db:
    creds = ConnectionCredentials.get_by_connection_id(connection_id, db)
    stored = creds.get_credentials() if creds else {}
  return sync_settings(stored)


async def sync_netsuite_connection(
  connection: dict[str, Any], sync_options: dict[str, Any] | None, graph_id: str
) -> SyncOutcome:
  """Submit the ``ns_sync`` Dagster job; returns its run id.

  ``sync_options`` accepts ``full_rebuild``, ``lookback_days`` (default 60),
  ``since_date`` (overrides the lookback), ``sync_lock_id``, and
  ``unattended`` (a scheduled sync: nothing that spends credits is started).
  """
  from robosystems.middleware.sse.dagster_monitor import submit_dagster_job_sync

  metadata = connection.get("metadata", {}) or {}
  options = sync_options or {}

  account_id = metadata.get("realm_id", "")
  connection_id = str(connection.get("connection_id", ""))
  user_id = str(connection.get("user_id", ""))
  if not account_id:
    raise ValueError("NetSuite account id not found in connection metadata")

  # Until a sync has succeeded the account's history has not arrived.
  full_rebuild = options.get("full_rebuild", False) or not metadata.get("last_sync")
  since_date = options.get("since_date", "") or ""
  sync_config = {
    "graph_id": graph_id,
    "connection_id": connection_id,
    "user_id": user_id,
    "account_id": account_id,
    **_stored_sync_settings(connection_id),
    "full_rebuild": bool(full_rebuild),
    "lookback_days": int(options.get("lookback_days", 60)),
    "since_date": str(since_date),
    "sync_lock_id": str(options.get("sync_lock_id", "") or ""),
    "unattended": bool(options.get("unattended", False)),
  }

  run_id = submit_dagster_job_sync(
    job_name="ns_sync",
    run_config={
      "ops": {
        "ns_extract": {"config": sync_config},
        "ns_transform": {"config": sync_config},
        "ns_load": {"config": sync_config},
      }
    },
    tags={"graph_id": graph_id, "connection_id": connection_id, "pipeline": PROVIDER},
  )
  logger.info(
    f"NetSuite sync submitted for graph={graph_id}, connection={connection_id}, "
    f"run_id={run_id}, full_rebuild={full_rebuild}, "
    f"since_date={since_date or '<lookback>'}"
  )
  return SyncOutcome(status="dispatched", task_id=run_id)


async def cleanup_netsuite_connection(
  connection: dict[str, Any], graph_id: str
) -> None:
  """A signed-in connection's grant is revoked, best effort. A connection on
  the deployment's credentials has nothing of its own to revoke: they stay
  valid for its other graphs, and are revoked in NetSuite itself."""
  from ...database import platform_session
  from ...models.core import ConnectionCredentials

  connection_id = str(connection.get("connection_id") or connection.get("id") or "")
  account_id = str((connection.get("metadata") or {}).get("realm_id") or "")
  stored: dict[str, Any] = {}
  if connection_id:
    with platform_session() as db:
      creds = ConnectionCredentials.get_by_connection_id(connection_id, db)
      stored = creds.get_credentials() if creds else {}

  grant = grant_from_bundle(stored)
  if stored.get("credential_source") != OAUTH_SOURCE or not grant.refresh_token:
    logger.info(f"NetSuite cleanup for connection {connection_id}: no grant to revoke")
    return
  if not account_id:
    logger.warning(
      f"NetSuite cleanup for connection {connection_id}: no account id, "
      "grant not revoked"
    )
    return
  try:
    revoked = await asyncio.to_thread(revoke_grant, account_id, grant)
  except Exception as exc:
    revoked = False
    logger.warning(f"NetSuite grant revocation failed: {exc}")
  logger.info(
    f"NetSuite cleanup for connection {connection_id}: grant revoke "
    f"{'succeeded' if revoked else 'failed'}"
  )
