"""Typed access to the parts of SQLAlchemy its own annotations leave loose."""

from __future__ import annotations

from typing import Any, cast

from sqlalchemy import CursorResult, Result, Table


def rowcount(result: Result[Any]) -> int:
  """Rows an INSERT, UPDATE or DELETE touched.

  ``Session.execute`` is typed to return the general ``Result``; for DML the
  object is a ``CursorResult``, which is where ``rowcount`` lives.
  """
  return cast("CursorResult[Any]", result).rowcount


def core_table(model: type[Any]) -> Table:
  """A mapped class's table, for a statement written against the table itself.

  ``__table__`` is typed as the general ``FromClause``. A statement built on
  the table, unlike one built on the class, takes no part in the session's
  synchronisation, so the two are not interchangeable.
  """
  return cast("Table", model.__table__)
