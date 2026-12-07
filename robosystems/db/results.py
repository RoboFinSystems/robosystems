"""Read what a DML statement did from the result SQLAlchemy hands back."""

from __future__ import annotations

from typing import Any, cast

from sqlalchemy import CursorResult, Result


def rowcount(result: Result[Any]) -> int:
  """Rows an INSERT, UPDATE or DELETE touched.

  ``Session.execute`` is typed to return the general ``Result``; for DML the
  object is a ``CursorResult``, which is where ``rowcount`` lives.
  """
  return cast("CursorResult[Any]", result).rowcount
