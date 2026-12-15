"""A NetSuite connection's grant, kept on its credentials row.

A public client's refresh token is single use. The sync job, a write-back
and a reconnect can all hold the same connection at once, so a refresh runs
under a row lock on the connection's credentials: whoever takes the lock
second finds the token already replaced and uses the new one instead of
spending the dead one (which NetSuite answers with ``invalid_grant``, and
which would strand the connection until its user signs in again).

The lock is held across the token request, at most the client's timeout.
"""

from __future__ import annotations

import time
from collections.abc import Callable

from robosystems.adapters.netsuite.client.auth import NetSuiteAuthError
from robosystems.adapters.netsuite.client.authcode import AuthCodeGrant
from robosystems.adapters.netsuite.credentials import (
  grant_expiry,
  grant_fields,
  grant_from_bundle,
)
from robosystems.logger import logger


class ConnectionTokenStore:
  """``TokenStore`` over the connection's encrypted credentials row."""

  def __init__(
    self, connection_id: str, *, clock: Callable[[], float] = time.time
  ) -> None:
    self.connection_id = connection_id
    self._clock = clock

  def __repr__(self) -> str:
    return f"ConnectionTokenStore(connection_id={self.connection_id!r})"

  def load(self) -> AuthCodeGrant:
    from robosystems.database import SessionFactory
    from robosystems.models.core import ConnectionCredentials

    with SessionFactory() as session:
      cred = ConnectionCredentials.get_by_connection_id(self.connection_id, session)
      if cred is None:
        raise self._no_credentials()
      return grant_from_bundle(cred.get_credentials())

  def rotate(
    self,
    stale_access_token: str | None,
    refresh: Callable[[AuthCodeGrant], AuthCodeGrant],
  ) -> AuthCodeGrant:
    from robosystems.database import SessionFactory
    from robosystems.models.core import ConnectionCredentials

    refused: NetSuiteAuthError | None = None
    with SessionFactory() as session:
      cred = (
        session.query(ConnectionCredentials)
        .filter(
          ConnectionCredentials.connection_id == self.connection_id,
          ConnectionCredentials.is_active,
        )
        .with_for_update()
        .first()
      )
      if cred is None:
        raise self._no_credentials()
      stored = cred.get_credentials()
      current = grant_from_bundle(stored)
      if current.access_token != (stale_access_token or "") and not current.expiring(
        self._clock()
      ):
        # Another run refreshed while this one waited for the lock.
        session.rollback()
        return current

      try:
        fresh = refresh(current)
      except NetSuiteAuthError as exc:
        session.rollback()
        if exc.recoverable:
          raise
        refused = exc
      else:
        try:
          # Commits, which releases the lock.
          cred.update_credentials({**stored, **grant_fields(fresh)}, session)
          cred.update_expiry(grant_expiry(fresh), session)
        except Exception as exc:
          # The new token still serves this run; the old one is spent, so the
          # next run that loads it gets invalid_grant and asks for a sign-in.
          logger.error(
            "Failed to save the rotated NetSuite refresh token for connection "
            f"{self.connection_id}: {exc}"
          )
        else:
          logger.info(
            f"Saved the rotated NetSuite tokens for connection {self.connection_id}"
          )
        return fresh

    self._mark_needs_reauth()
    raise refused

  def _no_credentials(self) -> NetSuiteAuthError:
    return NetSuiteAuthError(
      f"No credentials stored for NetSuite connection {self.connection_id}",
      recoverable=False,
      code="no_credentials",
    )

  def _mark_needs_reauth(self) -> None:
    try:
      from robosystems.operations.connection_service import ConnectionService

      ConnectionService.mark_connection_needs_reauth_sync(self.connection_id)
    except Exception as exc:
      logger.warning(
        f"Failed to mark NetSuite connection {self.connection_id} as "
        f"needs_reauth (non-fatal): {exc}"
      )
