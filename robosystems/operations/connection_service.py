"""Data source connections (platform DB metadata + encrypted credentials).

The module-level functions are the sync dispatch kernel shared by the REST
sync endpoint and the `sync-connection` MCP tool.
"""

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime
from typing import Any

from sqlalchemy.exc import ProgrammingError
from sqlalchemy.orm import Session

from robosystems.database import SessionFactory
from robosystems.logger import logger
from robosystems.models.core.connection.connection import (
  Connection,
  ConnectionStatus,
  WritePolicy,
)
from robosystems.models.core.connection.connection_credentials import (
  ConnectionCredentials,
)
from robosystems.operations.roboledger.commands.connections import SEVERABLE_SOURCES
from robosystems.operations.roboledger.fiscal_calendar.qb_writeback import (
  WRITEBACK_PROVIDERS,
  WRITEBACK_WRITE_POLICIES,
  books_keeper,
)

# Internal callers (Dagster, background tasks); bypasses the creator check.
SYSTEM_USER_ID = "system"


class ConnectionService:
  """Manages data source connections in PostgreSQL."""

  @staticmethod
  async def create_connection(
    entity_id: str,
    provider: str,
    user_id: str,
    credentials: dict[str, Any] | None = None,
    metadata: dict[str, Any] | None = None,
    graph_id: str | None = None,
    expires_at: Any = None,
    db_session: Session | None = None,
  ) -> dict[str, Any]:
    """Create a connection row and, if given, its encrypted credentials.

    `graph_id` defaults to `entity_id`. `metadata` carries the
    provider-specific fields (realm_id, item_id, cik, ...). `write_policy` is
    defaulted per provider by `Connection.create`.
    """
    metadata = metadata or {}
    target_graph_id = graph_id or entity_id

    session = db_session or SessionFactory()
    session_created = db_session is None

    try:
      keeps_books = bool(metadata.get("keeps_books"))
      for_entity = metadata.get("books_entity_id") or books_entity_id(
        provider, credentials or {}, group_parent_reader(target_graph_id)
      )
      if for_entity is None and provider.lower() in SYNCED_LEDGER_PROVIDERS:
        # Before the ledger exists: the parent's id is fixed by construction.
        for_entity = f"entity_{target_graph_id}"
      conn = Connection.create(
        graph_id=target_graph_id,
        user_id=user_id,
        provider=provider,
        session=session,
        status=metadata.get("status", "pending_oauth"),
        realm_id=metadata.get("realm_id"),
        item_id=metadata.get("item_id"),
        cik=metadata.get("cik"),
        entity_name=metadata.get("entity_name"),
        institution_name=metadata.get("institution_name"),
        source_name=metadata.get("source_name"),
        auto_sync_enabled=metadata.get("auto_sync_enabled", True),
        entity_id=for_entity,
        write_policy=metadata.get("write_policy"),
      )

      # A synced ledger created already authorized keeps the books at once;
      # one still in OAuth takes them at its callback.
      if (
        (provider.lower() in SYNCED_LEDGER_PROVIDERS or keeps_books)
        and for_entity
        and conn.status
        not in (
          ConnectionStatus.PENDING_OAUTH.value,
          ConnectionStatus.DISCONNECTED.value,
          ConnectionStatus.SEVERED.value,
        )
      ):
        conn.become_keeper(session)

      if credentials:
        ConnectionCredentials.create(
          connection_id=conn.id,
          provider=provider,
          user_id=user_id,
          credentials=credentials,
          session=session,
          expires_at=expires_at,
        )

      logger.info(
        f"Created connection {conn.id} for provider={provider}, "
        f"graph={target_graph_id}, user={user_id}"
      )

      return conn.to_dict()

    except Exception:
      logger.error(
        "Failed to create connection for entity %s", entity_id, exc_info=True
      )
      raise
    finally:
      if session_created:
        session.close()

  @staticmethod
  def repark(
    connection_id: str,
    revise: Callable[[dict[str, Any]], dict[str, Any]],
    db_session: Session,
    *,
    realm_id: str | None = None,
    replace_realm: bool = False,
  ) -> dict[str, Any] | None:
    """Rewrite what a connection still waiting on its sign-in was asked for.

    ``revise`` maps the stored bundle to the wanted one; a bank feed's row
    follows the entity the new bundle names. ``realm_id`` applies only with
    ``replace_realm``. Returns the connection, or None when nothing was
    written: the row was signed in to meanwhile, or already says this. The
    credentials are locked, here and where each callback merges its grant in,
    so neither write loses the other's half.
    """
    conn = (
      db_session.query(Connection)
      .filter(Connection.id == connection_id)
      .populate_existing()
      .with_for_update()
      .first()
    )
    cred = ConnectionCredentials.get_by_connection_id(
      connection_id, db_session, lock=True
    )
    stored = dict(cred.get_credentials()) if cred is not None else {}
    if (
      conn is None
      or cred is None
      or conn.status != ConnectionStatus.PENDING_OAUTH.value
      or stored.keys() & GRANT_KEYS
    ):
      db_session.commit()
      return None

    wanted = revise(stored)
    entity_id = conn.entity_id
    if conn.provider.lower() in BANK_FEED_PROVIDERS:
      entity_id = books_entity_id(
        conn.provider, wanted, group_parent_reader(conn.graph_id)
      )
    realm = realm_id if replace_realm else conn.realm_id
    if wanted == stored and (entity_id, realm) == (conn.entity_id, conn.realm_id):
      db_session.commit()
      return None

    now = datetime.now(UTC)
    cred.set_credentials(wanted)
    cred.updated_at = now
    conn.entity_id = entity_id
    conn.realm_id = realm
    conn.updated_at = now
    db_session.commit()
    logger.info(f"Updated what pending connection {connection_id} was asked for")
    return conn.to_dict()

  @staticmethod
  async def get_connection(
    connection_id: str,
    user_id: str | None = None,
    graph_id: str | None = None,
    db_session: Session | None = None,
  ) -> dict[str, Any] | None:
    """Fetch a connection with decrypted credentials, or None.

    Pass `graph_id` (the authorized URL scope) whenever it is known: without
    it a guessed `connection_id` reaches another graph's connection. With it,
    any graph member resolves the connection (the caller enforces role);
    without it the legacy creator check applies, bypassed by `SYSTEM_USER_ID`.
    """
    session = db_session or SessionFactory()
    session_created = db_session is None

    try:
      conn = Connection.get_by_id(connection_id, session)
      if not conn:
        logger.warning("Connection not found: %s", connection_id)
        return None

      if graph_id:
        if conn.graph_id != graph_id:
          logger.warning("Connection %s not in requested graph scope", connection_id)
          return None
      elif user_id and user_id != SYSTEM_USER_ID and conn.user_id != user_id:
        logger.warning("User not authorized for connection %s", connection_id)
        return None

      result = conn.to_dict()

      cred = ConnectionCredentials.get_by_connection_id(connection_id, session)
      if cred:
        result["credentials"] = cred.get_credentials()
        try:
          result["is_expired"] = cred.is_expired()
        except Exception:
          result["is_expired"] = False
        result["expires_at"] = cred.expires_at
      else:
        result["credentials"] = {}
        result["is_expired"] = False
        result["expires_at"] = None

      result["entity_id"] = conn.entity_id or books_entity_id(
        conn.provider, result["credentials"], group_parent_reader(conn.graph_id)
      )
      return result

    except Exception:
      logger.error("Failed to get connection %s", connection_id, exc_info=True)
      return None
    finally:
      if session_created:
        session.close()

  @staticmethod
  async def list_connections(
    entity_id: str | None = None,
    provider: str | None = None,
    user_id: str | None = None,
    graph_id: str | None = None,
    db_session: Session | None = None,
  ) -> list[dict[str, Any]]:
    """List connections. Credentials are decrypted only for a bank feed
    from before connections stored their entity.

    `entity_id` keeps the connections that keep that entity's books (see
    `books_entity_id`). Only the scope-less call filters by creator
    (`SYSTEM_USER_ID` sees all).
    """
    session = db_session or SessionFactory()
    session_created = db_session is None

    try:
      filter_user_id = None if (graph_id or user_id == SYSTEM_USER_ID) else user_id

      connections = Connection.list_filtered(
        session=session,
        graph_id=graph_id,
        user_id=filter_user_id,
        provider=provider,
      )

      parents: dict[str, Callable[[], str | None]] = {}
      result = []
      for conn in connections:
        conn_dict = conn.to_dict()

        cred = ConnectionCredentials.get_by_connection_id(conn.id, session)
        conn_dict["has_credentials"] = cred is not None
        try:
          conn_dict["is_expired"] = cred.is_expired() if cred else False
        except Exception:
          conn_dict["is_expired"] = False

        if not conn.entity_id:
          # A row from before the column: derived as it always was.
          is_feed = (conn.provider or "").lower() in BANK_FEED_PROVIDERS
          stored = cred.get_credentials() if cred is not None and is_feed else {}
          parent = parents.setdefault(conn.graph_id, group_parent_reader(conn.graph_id))
          conn_dict["entity_id"] = books_entity_id(conn.provider, stored, parent)
        if entity_id and conn_dict["entity_id"] != entity_id:
          continue

        result.append(conn_dict)

      # A failed read raises: an empty list would read as "no connections".
      return result

    finally:
      if session_created:
        session.close()

  @staticmethod
  async def delete_connection(
    connection_id: str,
    user_id: str,
    graph_id: str | None = None,
    db_session: Session | None = None,
  ) -> bool:
    """Soft-delete a connection and deactivate its credentials.

    The row is kept so tenant-side rows keyed by its ``connection_id`` stay
    attached; re-OAuthing the same QB realm revives it (unless severed) with
    the ``write_policy`` it held, so a disconnect never turns ``shadow`` back
    into write-back. Readers exclude deleted rows, so the kept value is inert
    meanwhile. Pass `graph_id` so a guessed `connection_id` can't delete
    another graph's connection.
    """
    session = db_session or SessionFactory()
    session_created = db_session is None

    try:
      conn = Connection.get_by_id(connection_id, session)
      if not conn:
        logger.warning(f"Connection {connection_id} not found for deletion")
        return False

      if graph_id and conn.graph_id != graph_id:
        logger.warning("Connection %s not in requested graph scope", connection_id)
        return False

      cred = ConnectionCredentials.get_by_connection_id(connection_id, session)
      if cred:
        cred.deactivate(session)

      conn.soft_delete(session)
      logger.info(f"Soft-deleted connection {connection_id}")
      return True

    except Exception:
      logger.error("Failed to delete connection %s", connection_id, exc_info=True)
      return False
    finally:
      if session_created:
        session.close()

  @staticmethod
  async def sever_connection(
    connection_id: str,
    user_id: str,
    graph_id: str | None = None,
    db_session: Session | None = None,
  ) -> dict[str, Any]:
    """The native-accounting cutover for a synced-ledger connection.

    Stamps the provider's chart native-owned, drops ``write_policy`` to
    ``native`` and marks the row ``severed`` so a re-OAuth never revives it.
    Does not delete the row: the caller runs provider cleanup and
    `delete_connection` afterwards, so a failed stamp changes nothing.

    Raises `ConnectionNotFoundError` (also for a wrong graph scope) and
    `SeverNotSupportedError` for providers that are not a synced GL.
    """
    session = db_session or SessionFactory()
    session_created = db_session is None

    try:
      conn = Connection.get_by_id(connection_id, session)
      if not conn or (graph_id and conn.graph_id != graph_id):
        raise ConnectionNotFoundError(connection_id)

      provider = (conn.provider or "").lower()
      if provider not in SYNCED_LEDGER_PROVIDERS:
        raise SeverNotSupportedError(provider)

      from robosystems.db.extensions import extensions_session
      from robosystems.operations.extensions.staleness import mark_graph_stale
      from robosystems.operations.roboledger.commands.connections import (
        sever_synced_chart,
      )

      target_graph_id = graph_id or conn.graph_id
      with extensions_session(target_graph_id) as ext:
        stamped = sever_synced_chart(ext, connection_id, source=provider)

      conn.set_write_policy(session, WritePolicy.NATIVE.value)
      conn.stop_keeping_books(session)
      conn.update_status(ConnectionStatus.SEVERED.value, session)
      # The stamp renames the severed accounts in the graph's projection.
      mark_graph_stale(target_graph_id, "connection_severed")
      logger.info(
        "Severed connection %s (%s) on graph %s: %d elements now native",
        connection_id,
        provider,
        target_graph_id,
        stamped,
      )
      return {
        "connection_id": connection_id,
        "provider": provider,
        "elements_severed": stamped,
      }
    finally:
      if session_created:
        session.close()

  @staticmethod
  def mark_connection_needs_reauth_sync(
    connection_id: str,
    db_session: Session | None = None,
  ) -> bool:
    """Mark connection as needing operator re-authorization (sync path).

    Surfaces a "reconnect" CTA rather than a generic error. Sync because its
    caller (the QB auth-refresh wrapper) runs inside a sync Dagster asset.
    Idempotent.
    """
    session = db_session or SessionFactory()
    session_created = db_session is None

    try:
      conn = Connection.get_by_id(connection_id, session)
      if conn:
        if conn.status != "needs_reauth":
          conn.update_status("needs_reauth", session)
          logger.warning(f"Marked connection {connection_id} as needs_reauth")
        return True
      return False
    except Exception:
      logger.error(
        "Failed to mark connection needs_reauth for %s",
        connection_id,
        exc_info=True,
      )
      return False
    finally:
      if session_created:
        session.close()

  @staticmethod
  async def update(
    connection_id: str,
    user_id: str,
    metadata: dict[str, Any] | None = None,
    credentials: dict[str, Any] | None = None,
    status: str | None = None,
    graph_id: str | None = None,
    db_session: Session | None = None,
  ) -> bool:
    """Update metadata fields, status, and/or credentials.

    Only a fixed set of `metadata` keys is applied; anything else is ignored.
    `graph_id` is accepted but unused — this path does no scope check.
    """
    session = db_session or SessionFactory()
    session_created = db_session is None

    try:
      conn = Connection.get_by_id(connection_id, session)
      if not conn:
        logger.warning(f"Connection {connection_id} not found for update")
        return False

      update_kwargs = {}
      if status:
        update_kwargs["status"] = status
      if metadata:
        if "realm_id" in metadata:
          update_kwargs["realm_id"] = metadata["realm_id"]
        if "item_id" in metadata:
          update_kwargs["item_id"] = metadata["item_id"]
        if "cik" in metadata:
          update_kwargs["cik"] = metadata["cik"]
        if "entity_name" in metadata:
          update_kwargs["entity_name"] = metadata["entity_name"]
        if "institution_name" in metadata:
          update_kwargs["institution_name"] = metadata["institution_name"]
        if "auto_sync_enabled" in metadata:
          update_kwargs["auto_sync_enabled"] = metadata["auto_sync_enabled"]

      if update_kwargs:
        conn.update_metadata(session, **update_kwargs)

      if credentials:
        cred = ConnectionCredentials.get_by_connection_id(connection_id, session)
        if cred:
          cred.update_credentials(credentials, session)
        else:
          ConnectionCredentials.create(
            connection_id=connection_id,
            provider=conn.provider,
            user_id=user_id,
            credentials=credentials,
            session=session,
          )

      logger.info(f"Updated connection {connection_id}")
      return True

    except Exception:
      logger.error("Failed to update connection %s", connection_id, exc_info=True)
      return False
    finally:
      if session_created:
        session.close()

  @staticmethod
  async def set_write_policy(
    connection_id: str,
    write_policy: str,
    user_id: str,
    graph_id: str,
    db_session: Session | None = None,
  ) -> dict[str, Any] | None:
    """Set a connection's source-of-truth `write_policy`.

    The connection must belong to `graph_id` (the authorized URL scope), so a
    guessed id can't flip another graph into write-back; any write-role member
    may set it (the router enforces role). Returns None when missing or out of
    scope. Raises ValueError for 'native', which only sever sets, or a value
    the model refuses.
    """
    session = db_session or SessionFactory()
    session_created = db_session is None

    try:
      conn = Connection.get_by_id(connection_id, session)
      if not conn:
        logger.warning("Connection not found: %s", connection_id)
        return None
      if conn.graph_id != graph_id:
        logger.warning(
          "Connection %s does not belong to graph %s", connection_id, graph_id
        )
        return None

      if write_policy == WritePolicy.NATIVE.value:
        raise ValueError(
          "'native' is what severing leaves; a live "
          "connection chooses 'qb_authoritative' or 'shadow'."
        )
      provider = (conn.provider or "").lower()
      if not conn.keeps_books and provider not in SYNCED_LEDGER_PROVIDERS:
        raise ValueError(
          "A write policy belongs to the connection that keeps an entity's "
          f"books; a {provider} connection keeps none, so it has none to set."
        )
      if (
        write_policy in WRITEBACK_WRITE_POLICIES and provider not in WRITEBACK_PROVIDERS
      ):
        raise ValueError(
          f"Nothing can be written back to a {provider} ledger; its books "
          "can only be mirrored ('shadow')."
        )
      conn.set_write_policy(session, write_policy)
      logger.info("Set write_policy=%s on connection %s", write_policy, connection_id)
      result = conn.to_dict()
      if not result.get("entity_id"):
        cred = ConnectionCredentials.get_by_connection_id(connection_id, session)
        result["entity_id"] = books_entity_id(
          conn.provider,
          cred.get_credentials() if cred is not None else {},
          group_parent_reader(graph_id),
        )
      return result
    finally:
      if session_created:
        session.close()


async def report_external_sync(
  connection_id: str,
  graph_id: str,
  *,
  succeeded: bool,
  counts: dict[str, int],
  message: str | None,
  db_session: Session | None = None,
) -> dict[str, Any] | None:
  """Record an external integration's own report of a run.

  A success is the connection's `last_sync`; a failure is recorded and
  leaves it. Reports are not ordered or locked: the last one written is the
  one shown, and `last_sync` only ever moves forward to now. Returns None
  when the connection is missing or on another graph. Raises ValueError for a connection the platform syncs itself, whose
  freshness is not the caller's to state.
  """
  session = db_session or SessionFactory()
  try:
    conn = Connection.get_by_id(connection_id, session)
    if conn is None or conn.graph_id != graph_id:
      return None
    if (conn.provider or "").lower() != "external":
      raise ValueError(
        f"The platform runs a {conn.provider} connection's sync and records "
        "it; only an external source reports its own."
      )
    result: dict[str, Any] = {
      "status": "succeeded" if succeeded else "failed",
      "synced_at": datetime.now(UTC).isoformat(),
      "reported": True,
      "counts": counts,
      "message": message,
    }
    if succeeded:
      conn.update_last_sync(session, result)
    else:
      conn.record_sync_result(session, result)
    return conn.to_dict()
  finally:
    if db_session is None:
      session.close()


# ---------------------------------------------------------------------------
# Provider compatibility — native and synced ledgers never mix.
# ---------------------------------------------------------------------------

# Providers that ARE the general ledger while connected; a bank feed cannot sit
# beside one. Also exactly what a cutover can sever.
SYNCED_LEDGER_PROVIDERS: frozenset[str] = SEVERABLE_SOURCES

# Bank activity into the inbox of native books: needs a chart, no synced GL.
BANK_FEED_PROVIDERS: frozenset[str] = frozenset({"mercury", "plaid"})

# What a stored bundle holds once its sign-in has completed.
GRANT_KEYS: frozenset[str] = frozenset({"access_token", "refresh_token", "api_key"})


def books_entity_id(
  provider: str | None,
  credentials: dict[str, Any],
  group_parent: Callable[[], str | None],
) -> str | None:
  """The entity whose books a connection keeps: the group parent for a
  synced ledger, the entity a bank feed was connected for (the parent when
  it named none), and nobody's for any other source, whose events name
  their own. A feed's accounts can each move to another entity later."""
  wanted = (provider or "").lower()
  if wanted in BANK_FEED_PROVIDERS:
    named = (credentials.get("sync_config") or {}).get("entity_id")
    return str(named) if named else group_parent()
  if wanted in SYNCED_LEDGER_PROVIDERS:
    return group_parent()
  return None


def group_parent_reader(graph_id: str) -> Callable[[], str | None]:
  """The group parent's id, read from the graph's ledger at most once and
  only if asked; None when the graph has no ledger or no entity yet. A
  failed read is None too: it labels a connection, and must never hide one."""
  from robosystems.operations.roboledger.entity_scope import find_entity_id

  read: list[str | None] = []

  def parent() -> str | None:
    if not read:
      try:
        read.append(_read_books(graph_id, find_entity_id, missing=None))
      except Exception:
        logger.warning(
          "Could not read the group parent of graph %s", graph_id, exc_info=True
        )
        read.append(None)
    return read[0]

  return parent


class ProviderConflictError(Exception):
  """A provider cannot be connected given the books the graph keeps.

  ``code`` is stable for clients: ``QUICKBOOKS_ACTIVE``, ``CHART_REQUIRED``,
  ``NATIVE_BOOKS_PRESENT``, ``OTHER_COMPANY_BOOKS``, ``ENTITY_NOT_FOUND``,
  ``CONSOLIDATION_ENTITY``, ``PARENT_ONLY``, ``BOOKS_KEPT_ELSEWHERE``.
  """

  def __init__(self, code: str, message: str) -> None:
    super().__init__(message)
    self.code = code
    self.message = message

  @property
  def http_status(self) -> int:
    """What the routers answer: 404 for an entity the graph lacks, 409 for a
    conflict with the books it keeps."""
    return 404 if self.code == "ENTITY_NOT_FOUND" else 409


def assert_provider_compatible(
  graph_id: str,
  provider: str,
  session: Session,
  *,
  entity_id: str | None = None,
  resuming: bool = False,
  realm_id: str | None = None,
  ledger_source: str | None = None,
) -> None:
  """Refuse a provider that would mix native and synced books of one entity.

  A graph is a reporting group; a synced ledger (QuickBooks) keeps the
  group parent's books and only those, so the rule is per entity:

  - a bank feed whose accounts would land on the parent while a synced GL
    is live → ``QUICKBOOKS_ACTIVE`` (a subsidiary's feed is fine);
  - a bank feed for an entity with no chart of accounts → ``CHART_REQUIRED``;
  - a bank feed for the consolidation entity, whose books hold the
    consolidating entries → ``CONSOLIDATION_ENTITY``;
  - a synced GL when the parent's books are native (posted line items on
    elements it did not create, a chart it did not build, a feed account
    bound to the parent, or a live feed whose accounts land on the parent)
    → ``NATIVE_BOOKS_PRESENT``;
  - a synced GL naming a company other than the one that built the parent's
    synced books → ``OTHER_COMPANY_BOOKS`` (see `assert_same_company`);
  - a synced GL named for an entity other than the group parent →
    ``PARENT_ONLY``;
  - a feed or synced GL naming an entity the graph does not have →
    ``ENTITY_NOT_FOUND``.

  ``entity_id`` is the entity whose books the connection would keep: a
  subsidiary's id, or None for the group parent. ``resuming`` is a live synced connection
  re-authorizing: it already keeps the parent's books, so accounts added
  beside it since are not books it would take over. ``realm_id`` is the
  company a synced connection names before its callback, when it names one.

  ``ledger_source`` is the source name of an ``external`` connection that
  registers as the ledger keeping ``entity_id``'s books (see
  `_assert_external_ledger_compatible`). Anything else (other ``external``
  sources, a second SEC repo …) passes.
  """
  wanted = (provider or "").lower()
  if wanted == "external":
    if ledger_source:
      _assert_external_ledger_compatible(graph_id, entity_id, ledger_source, session)
    return
  connections = list(Connection.get_all_for_graph(graph_id, session))

  if wanted in BANK_FEED_PROVIDERS:
    # A named entity is resolved first, whatever else is live: one the graph
    # lacks is refused as such, never reached by a later probe.
    lands_on_parent = _is_group_parent(graph_id, entity_id)
    if _is_consolidation_entity(graph_id, entity_id):
      raise ProviderConflictError(
        "CONSOLIDATION_ENTITY",
        "The consolidation entity's books hold the group's consolidating "
        "entries, so a bank feed cannot book there. Connect the bank for the "
        "company whose account it is.",
      )
    # A parent that cannot be read still has its id, fixed by construction:
    # the guard must not pass because a read failed.
    target = (
      group_parent_reader(graph_id)() or f"entity_{graph_id}"
      if lands_on_parent
      else entity_id
    )
    keeper = books_keeper(session, graph_id, target)
    if keeper is not None:
      raise ProviderConflictError(
        "QUICKBOOKS_ACTIVE",
        f"{(keeper.provider or 'a ledger').capitalize()} keeps this entity's "
        "books, so a bank feed cannot book there. Connect the bank for "
        "another entity of the group (name it when connecting), or sever the "
        "synced connection first.",
      )
    if not _graph_has_chart(graph_id, entity_id):
      raise ProviderConflictError(
        "CHART_REQUIRED",
        "Initialize a chart of accounts for the entity first (from a "
        "template, or by severing a synced QuickBooks connection to keep its "
        "chart).",
      )
    return

  if wanted in SYNCED_LEDGER_PROVIDERS:
    if not _is_group_parent(graph_id, entity_id):
      raise ProviderConflictError(
        "PARENT_ONLY",
        f"{wanted.capitalize()} keeps the group parent's books only. A "
        "subsidiary's books come from its bank feeds, the API or a file "
        "integration.",
      )
    if resuming:
      return
    feeds = [
      c for c in connections if (c.provider or "").lower() in BANK_FEED_PROVIDERS
    ]
    if (
      _feed_lands_on_parent(graph_id, feeds, session)
      or _parent_has_feed_account(graph_id)
      or _graph_has_native_books(graph_id, synced_source=wanted)
      or _parent_chart_built_elsewhere(graph_id, synced_source=wanted)
    ):
      raise ProviderConflictError(
        "NATIVE_BOOKS_PRESENT",
        "The group parent keeps its books natively; a synced ledger cannot "
        "become the source of truth over them. A subsidiary's native books "
        "are no bar.",
      )
    if realm_id:
      assert_same_company(graph_id, wanted, realm_id, session)


def books_entity_for(graph_id: str, entity_id: str | None) -> str:
  """The id of the entity a connection naming ``entity_id`` keeps the books
  of: itself, or the group parent when it names none. A parent that cannot
  be read still has its id, fixed by construction."""
  return entity_id or group_parent_reader(graph_id)() or f"entity_{graph_id}"


def _assert_external_ledger_compatible(
  graph_id: str, entity_id: str | None, source_name: str, session: Session
) -> None:
  """Refuse an external ledger that would keep books someone else keeps.

  - an entity the graph does not have → ``ENTITY_NOT_FOUND``;
  - the consolidation entity, whose books hold the group's consolidating
    entries → ``CONSOLIDATION_ENTITY``;
  - an entity whose books another connection keeps → ``BOOKS_KEPT_ELSEWHERE``
    (the same source registering again is no conflict);
  - an entity with books of its own (a bank feed account on its chart, or a
    landed entry that came from anywhere but this source; its opening
    balance is the mirror's starting point and is no bar) →
    ``NATIVE_BOOKS_PRESENT``.
  """
  from robosystems.operations.roboledger.reads.books import (
    entity_has_entries_from_elsewhere,
    entity_has_feed_account,
  )

  # Asked only for its refusal: a named entity the graph lacks raises here.
  _is_group_parent(graph_id, entity_id)
  if _is_consolidation_entity(graph_id, entity_id):
    raise ProviderConflictError(
      "CONSOLIDATION_ENTITY",
      "The consolidation entity's books hold the group's consolidating "
      "entries, so an external ledger cannot keep them. Register the ledger "
      "for the company whose books it keeps.",
    )
  target = books_entity_for(graph_id, entity_id)
  keeper = books_keeper(session, graph_id, target)
  if keeper is not None and keeper.source_name != source_name:
    raise ProviderConflictError(
      "BOOKS_KEPT_ELSEWHERE",
      f"{(keeper.source_name or keeper.provider or 'A ledger').capitalize()} "
      "already keeps this entity's books. Register this ledger for another "
      "entity of the group, or remove that connection first.",
    )
  if _probe_books(
    graph_id,
    lambda ext: (
      entity_has_feed_account(ext, entity_id)
      or entity_has_entries_from_elsewhere(ext, target, source=source_name)
    ),
  ):
    raise ProviderConflictError(
      "NATIVE_BOOKS_PRESENT",
      "This entity keeps books of its own; an external ledger cannot become "
      "the source of truth over them.",
    )


def assert_same_company(
  graph_id: str, provider: str, realm_id: str | None, session: Session
) -> None:
  """Only the company that built the group parent's synced books attaches to them.

  A plain disconnect leaves the chart and history a QuickBooks company built
  in place, revivable by that company. Another company's first full sync
  would merge its chart and events into them and rename the parent, so the
  company (realm) being authorized must be the one every connection that
  built those books belongs to. Raises ``OTHER_COMPANY_BOOKS``.
  """
  wanted = (provider or "").lower()
  if wanted not in SYNCED_LEDGER_PROVIDERS:
    return
  from robosystems.operations.roboledger.reads.books import (
    synced_books_connection_ids,
  )

  built_by = _read_books(
    graph_id,
    lambda ext: synced_books_connection_ids(ext, synced_source=wanted),
    missing=set(),
  )
  if not built_by:
    return
  realms = {
    str(c.id): c.realm_id
    for c in Connection.get_all_for_graph(graph_id, session, include_deleted=True)
  }
  if realm_id and all(realms.get(conn_id) == realm_id for conn_id in built_by):
    return
  source = {"netsuite": "NetSuite account"}.get(wanted, "QuickBooks company")
  raise ProviderConflictError(
    "OTHER_COMPANY_BOOKS",
    f"This graph's books were built from a different {source}. "
    "Reconnect the one that built them, or connect this one to a new graph.",
  )


def withdraw_pending_connection(connection_id: str, session: Session) -> None:
  """Remove a connection refused before its first authorization completed.

  It holds no tenant data and no tokens, so nothing is kept for a revival.
  A connection past ``pending_oauth`` is left alone.
  """
  conn = Connection.get_by_id(connection_id, session)
  if conn is None or conn.status != ConnectionStatus.PENDING_OAUTH.value:
    return
  cred = ConnectionCredentials.get_by_connection_id(connection_id, session)
  if cred is not None:
    cred.deactivate(session)
  conn.delete(session)


def books_kept_elsewhere(graph_id: str, entity_id: str) -> bool:
  """Whether a connected ledger keeps ``entity_id``'s books. Read on the
  platform database."""
  with SessionFactory() as session:
    return books_keeper(session, graph_id, entity_id) is not None


def _is_group_parent(graph_id: str, entity_id: str | None) -> bool:
  """Whether a connection keeping ``entity_id``'s books keeps the group
  parent's. None is the parent by definition; a named entity is looked up on
  the tenant, and one the graph does not have is refused."""
  from robosystems.operations.roboledger.entity_scope import (
    EntityNotInGraphError,
    NoEntityError,
    is_group_parent,
    resolve_entity_id,
  )

  if entity_id is None:
    return True

  def probe(ext: Session) -> bool:
    try:
      return is_group_parent(ext, resolve_entity_id(ext, entity_id))
    except (EntityNotInGraphError, NoEntityError) as exc:
      raise ProviderConflictError(
        "ENTITY_NOT_FOUND", f"Entity {entity_id!r} is not an entity of this graph."
      ) from exc

  return _probe_books(graph_id, probe)


def _is_consolidation_entity(graph_id: str, entity_id: str | None) -> bool:
  """Whether a feed landing on ``entity_id`` lands on the consolidation
  entity. Run after :func:`_is_group_parent`, which refuses an unknown id."""
  from robosystems.operations.roboledger.entity_scope import (
    is_consolidation_entity,
  )

  if entity_id is None:
    return False
  return _probe_books(graph_id, lambda ext: is_consolidation_entity(ext, entity_id))


def _feed_lands_on_parent(
  graph_id: str, feeds: list[Connection], session: Session
) -> bool:
  """Whether any live bank feed's accounts land on the group parent: the
  entity it was connected for, from its connect-time config. A stored
  entity the graph no longer has is nobody's, not the parent's."""
  targets: list[str | None] = []
  for feed in feeds:
    creds = ConnectionCredentials.get_by_connection_id(str(feed.id), session)
    stored = dict(creds.get_credentials()) if creds is not None else {}
    target = (stored.get("sync_config") or {}).get("entity_id")
    targets.append(str(target) if target else None)
  if None in targets:
    return True
  if not targets:
    return False
  return _any_is_group_parent(graph_id, [t for t in targets if t])


def _any_is_group_parent(graph_id: str, entity_ids: list[str]) -> bool:
  """One probe for several stored entities; one the graph lacks is skipped."""
  from robosystems.operations.roboledger.entity_scope import (
    EntityNotInGraphError,
    NoEntityError,
    find_entity_id,
  )

  def probe(ext: Session) -> bool:
    parent = find_entity_id(ext)
    for entity_id in entity_ids:
      try:
        if find_entity_id(ext, entity_id) == parent:
          return True
      except EntityNotInGraphError, NoEntityError:
        continue
    return False

  return _probe_books(graph_id, probe)


def _parent_has_feed_account(graph_id: str) -> bool:
  from robosystems.operations.roboledger.reads.books import entity_has_feed_account

  return _probe_books(graph_id, lambda ext: entity_has_feed_account(ext, None))


def _graph_has_chart(graph_id: str, entity_id: str | None = None) -> bool:
  from robosystems.operations.roboledger.reads.books import graph_has_chart

  return _probe_books(graph_id, lambda ext: graph_has_chart(ext, entity_id))


def _graph_has_native_books(graph_id: str, *, synced_source: str) -> bool:
  """Native postings in the group parent's books (every book, on a graph
  with no entity yet)."""
  from robosystems.operations.roboledger.entity_scope import find_entity_id
  from robosystems.operations.roboledger.reads.books import (
    graph_has_native_line_items,
  )

  return _probe_books(
    graph_id,
    lambda ext: graph_has_native_line_items(
      ext, synced_source=synced_source, entity_id=find_entity_id(ext)
    ),
  )


def _parent_chart_built_elsewhere(graph_id: str, *, synced_source: str) -> bool:
  from robosystems.operations.roboledger.reads.books import chart_built_elsewhere

  return _probe_books(
    graph_id, lambda ext: chart_built_elsewhere(ext, synced_source=synced_source)
  )


def _probe_books(graph_id: str, predicate: Callable[[Session], bool]) -> bool:
  """Run a books predicate on the graph's extensions schema; no schema is
  no books (see `_read_books`)."""
  return _read_books(graph_id, predicate, missing=False)


def _read_books[T](graph_id: str, read: Callable[[Session], T], *, missing: T) -> T:
  """Run a books read on the graph's extensions schema.

  A graph with no tenant schema yet (subgraphs get theirs on first sync) or
  already torn down reads as ``missing``; any other `ProgrammingError` raises.
  """
  from robosystems.db.extensions import extensions_session
  from robosystems.middleware.extensions import is_schema_missing

  try:
    with extensions_session(graph_id) as ext:
      return read(ext)
  except ProgrammingError as exc:
    if is_schema_missing(exc):
      return missing
    raise


class ConnectionSyncError(Exception):
  """Base for connection-sync dispatch failures."""


class ConnectionNotFoundError(ConnectionSyncError):
  """Connection missing, outside the graph scope, or not owned by the caller."""


class SeverNotSupportedError(ConnectionSyncError):
  """Only a synced-ledger connection (QuickBooks) can be severed."""

  def __init__(self, provider: str) -> None:
    super().__init__(
      f"Only a synced ledger connection can be severed; {provider!r} is not one. "
      "Disconnect it instead."
    )
    self.provider = provider


class ProviderUnavailableError(ConnectionSyncError):
  """The connection's provider is disabled or unknown."""


class SyncInProgressError(ConnectionSyncError):
  """A sync already holds the per-connection lock."""

  def __init__(
    self,
    connection_id: str,
    holder_id: str | None,
    ttl_remaining: int | None,
  ) -> None:
    self.connection_id = connection_id
    self.holder_id = holder_id
    self.ttl_remaining = ttl_remaining
    super().__init__(
      f"Sync already in progress for connection {connection_id} "
      f"(held by {holder_id}, expires in {ttl_remaining}s)"
    )


class NoSyncConnectionError(ConnectionSyncError):
  """The graph has no syncable connection to resolve."""


class AmbiguousSyncConnectionError(ConnectionSyncError):
  """More than one syncable connection matched; the caller must pick one."""

  def __init__(self, candidates: list[dict[str, Any]]) -> None:
    self.candidates = candidates
    listing = ", ".join(
      f"{c.get('connection_id')} ({c.get('provider')})" for c in candidates
    )
    super().__init__(
      f"Multiple sync connections found; specify connection_id: {listing}"
    )


async def resolve_sync_connection(
  graph_id: str,
  user_id: str,
  provider: str | None = None,
) -> dict[str, Any]:
  """Resolve a graph's single syncable connection.

  Only providers enabled in the registry count; connected rows win over
  others (the same preference the close gate applies). Raises
  `NoSyncConnectionError`, or `AmbiguousSyncConnectionError` (with
  `candidates`) rather than guess.
  """
  from robosystems.operations.providers.registry import provider_registry

  connections = await ConnectionService.list_connections(
    graph_id=graph_id, user_id=user_id, provider=provider
  )
  candidates = [
    c for c in connections if provider_registry.is_enabled(c.get("provider", ""))
  ]
  connected = [c for c in candidates if c.get("status") == "connected"]
  pool = connected or candidates
  if not pool:
    raise NoSyncConnectionError(
      f"Graph {graph_id} has no syncable connection"
      + (f" for provider '{provider}'" if provider else "")
    )
  if len(pool) > 1:
    raise AmbiguousSyncConnectionError(
      [
        {
          "connection_id": c.get("connection_id"),
          "provider": c.get("provider"),
          "status": c.get("status"),
        }
        for c in pool
      ]
    )
  return pool[0]


def _acquire_sync_lock(connection_id: str) -> str:
  """Take the per-connection sync lock; returns its id, or "" when Valkey is
  degraded (fails open). Raises `SyncInProgressError` while a sync holds it."""
  from robosystems.config.valkey_registry import ValkeyDatabase, create_redis_client
  from robosystems.middleware.auth.distributed_lock import DistributedLock

  try:
    redis_client = create_redis_client(ValkeyDatabase.LOCKS)
    sync_lock = DistributedLock(
      redis_client, f"qb_sync:{connection_id}", ttl_seconds=1800
    )
    lock_result = sync_lock.acquire(blocking=False)
    if not lock_result.acquired:
      # `acquire` reports Redis failures as `acquired=False`. A degraded
      # Valkey fails open (proceed unlocked) rather than 409 every sync.
      if isinstance(
        lock_result.error_message, str
      ) and lock_result.error_message.startswith("Redis error"):
        raise RuntimeError(f"lock backend degraded: {lock_result.error_message}")
      raise SyncInProgressError(
        connection_id, lock_result.holder_id, lock_result.ttl_remaining
      )
    return lock_result.lock_id or ""
  except SyncInProgressError:
    raise
  except Exception as e:
    # Fails open; dashboards watch `lock_skipped=true` for the race risk.
    logger.warning(
      "Could not acquire sync lock for connection %s: %s; "
      "proceeding without lock (concurrent-sync race still possible)",
      connection_id,
      e,
      extra={
        "connection_id": connection_id,
        "lock_skipped": True,
        "lock_skip_reason": type(e).__name__,
      },
    )
    return ""


@contextmanager
def sync_fence(connection_id: str) -> Iterator[None]:
  """Hold the per-connection sync lock across a disconnect, so no sync runs
  beside its cleanup and none starts until the row is gone. Raises
  `SyncInProgressError` while a sync runs. Fails open with Valkey, as
  dispatch does; a feed run's `connection_removed` check is the backstop."""
  lock_id = _acquire_sync_lock(connection_id)
  try:
    yield
  finally:
    if lock_id:
      _release_sync_lock(connection_id, lock_id)


def _release_sync_lock(connection_id: str, sync_lock_id: str) -> None:
  """Best-effort release; never raises (the lock's TTL is the fallback)."""
  try:
    from robosystems.config.valkey_registry import ValkeyDatabase, create_redis_client
    from robosystems.middleware.auth.distributed_lock import release_lock_by_id

    release_lock_by_id(
      create_redis_client(ValkeyDatabase.LOCKS),
      lock_key=f"qb_sync:{connection_id}",
      lock_id=sync_lock_id,
    )
  except Exception as release_exc:
    logger.warning(
      "Failed to release sync lock for connection %s (TTL is the fallback): %s",
      connection_id,
      release_exc,
    )


async def dispatch_first_sync(
  *, graph_id: str, connection_id: str, user_id: str, full_rebuild: bool
) -> str | None:
  """The sync a connect flow starts, under the per-connection lock.

  Goes through the sync lock so a callback never runs beside a sync the
  operator already started; that case returns ``None`` and the connect
  succeeds. Any other failure propagates. Returns the run id or ``None``.
  """
  try:
    result = await dispatch_connection_sync(
      graph_id=graph_id,
      connection_id=connection_id,
      user_id=user_id,
      full_rebuild=full_rebuild,
    )
  except SyncInProgressError as exc:
    logger.info(
      "First sync for connection %s not started: one is already running (%s)",
      connection_id,
      exc,
    )
    return None
  task_id = result.get("task_id")
  return str(task_id) if task_id else None


async def dispatch_connection_sync(
  *,
  graph_id: str,
  connection_id: str,
  user_id: str,
  full_rebuild: bool = False,
  since_date: date | None = None,
  sync_options: dict[str, object] | None = None,
  dispatch_timeout: float | None = None,
) -> dict[str, Any]:
  """Validate, lock, and dispatch a connection sync.

  `dispatched` in the result says whether a run started. If so, completion
  shows as `Connection.last_sync` advancing; if not, `task_id` is None and
  `message` says why. Raises `ConnectionNotFoundError`,
  `ProviderUnavailableError`, `SyncInProgressError`, or `TimeoutError` when
  `dispatch_timeout` elapses.
  """
  import asyncio

  from robosystems.operations.providers.registry import provider_registry

  connection = await ConnectionService.get_connection(
    connection_id, user_id, graph_id=graph_id
  )
  if not connection:
    raise ConnectionNotFoundError(f"Connection {connection_id} not found")

  provider = connection["provider"].lower()
  try:
    provider_registry.get_provider(provider)
  except ValueError as e:
    raise ProviderUnavailableError(str(e)) from e

  # Concurrent syncs of one connection race on the UPSERT path. The pipeline
  # releases the lock via `sync_lock_id` when the sync ends, failed or not;
  # the 30-min TTL only bounds a crashed run.
  sync_lock_id = _acquire_sync_lock(connection_id)

  effective_options: dict[str, object] = dict(sync_options or {})
  if full_rebuild:
    effective_options["full_rebuild"] = True
  if since_date is not None:
    effective_options["since_date"] = since_date.isoformat()
  # Plumbed into QBSyncConfig so `qb_load` can release the lock when done.
  if sync_lock_id:
    effective_options["sync_lock_id"] = sync_lock_id

  try:
    outcome = await asyncio.wait_for(
      provider_registry.sync_connection(
        provider, connection, effective_options or None, graph_id
      ),
      timeout=dispatch_timeout,
    )
  except BaseException:
    # A failed dispatch starts no run to release the lock.
    if sync_lock_id:
      _release_sync_lock(connection_id, sync_lock_id)
    raise

  # No run is coming to release the lock.
  if sync_lock_id and not outcome.dispatched:
    _release_sync_lock(connection_id, sync_lock_id)

  if outcome.dispatched:
    logger.info(
      f"Sync dispatched for connection {connection_id}: task_id={outcome.task_id}"
    )
  else:
    logger.info(
      f"Sync is a no-op for connection {connection_id} "
      f"(provider={provider}): {outcome.message}"
    )

  return {
    "connection_id": connection_id,
    "provider": provider,
    "dispatched": outcome.dispatched,
    "task_id": outcome.task_id,
    "message": outcome.message,
    "full_rebuild": bool(full_rebuild),
    "since_date": since_date.isoformat() if since_date else None,
    "last_sync_before_dispatch": connection.get("last_sync"),
  }
