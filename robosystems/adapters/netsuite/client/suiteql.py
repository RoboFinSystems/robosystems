"""SuiteQL text building and keyset paging.

Every value spliced into a query passes through one of the literal helpers:
SuiteQL over REST takes no bind parameters. Internal ids are refused unless
they are plain integers, so an id can never carry SQL.

Offset paging re-runs the query for every page and NetSuite caps how deep an
offset can go, so large tables are walked by key instead (``iter_keyset``):
each page asks for the rows after the last key seen, ordered by that key.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Iterator, Sequence
from datetime import date, datetime
from typing import Any, Protocol

from robosystems.adapters.netsuite.client.api import SUITEQL_MAX_PAGE_SIZE

DATE_FORMAT = "YYYY-MM-DD"
TIMESTAMP_FORMAT = "YYYY-MM-DD HH24:MI:SS"
# The same layouts, for Python's side of the conversion.
PY_DATE_FORMAT = "%Y-%m-%d"
PY_TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S"

_INTERNAL_ID = re.compile(r"^-?[0-9]+$")


class SuiteQLPager(Protocol):
  def suiteql_page(
    self, sql: str, *, limit: int = ..., offset: int = ...
  ) -> dict[str, Any]: ...


def quote_literal(value: str) -> str:
  """A string literal, quotes doubled."""
  return "'" + str(value).replace("'", "''") + "'"


def id_literal(value: str | int) -> str:
  """An internal id as a bare integer; anything else is refused."""
  text = str(value).strip()
  if not _INTERNAL_ID.match(text):
    raise ValueError(f"Not a NetSuite internal id: {value!r}")
  return text


def in_list(ids: Iterable[str | int]) -> str:
  """``(1, 2, 3)`` from internal ids. Empty input is refused: ``IN ()`` is
  not valid SQL, and the caller should not have asked."""
  values = [id_literal(i) for i in ids]
  if not values:
    raise ValueError("in_list needs at least one id")
  return "(" + ", ".join(values) + ")"


def date_literal(value: date) -> str:
  return f"TO_DATE('{value.strftime(PY_DATE_FORMAT)}', '{DATE_FORMAT}')"


def timestamp_literal(value: datetime) -> str:
  """A naive timestamp as NetSuite renders one (see ``changes``): no zone is
  attached, since the value came from NetSuite in the first place."""
  return f"TO_TIMESTAMP('{value.strftime(PY_TIMESTAMP_FORMAT)}', '{TIMESTAMP_FORMAT}')"


def parse_timestamp(value: str) -> datetime:
  return datetime.strptime(value, PY_TIMESTAMP_FORMAT)


def chunks[T](items: Sequence[T], size: int) -> Iterator[Sequence[T]]:
  if size < 1:
    raise ValueError("size must be at least 1")
  for start in range(0, len(items), size):
    yield items[start : start + size]


class KeysetStalledError(Exception):
  """A keyset page did not move past the previous key: the query's ORDER BY
  and its key column disagree, and paging on would loop forever."""


def iter_keyset(
  client: SuiteQLPager,
  build_sql: Callable[[str], str],
  *,
  key: str = "id",
  start_after: str = "-1",
  page_size: int = SUITEQL_MAX_PAGE_SIZE,
) -> Iterator[dict[str, Any]]:
  """Every row of a keyset query.

  ``build_sql(after)`` returns the query for the rows whose integer ``key``
  is greater than ``after``, ordered by that key ascending. Each page is the
  first page of a fresh query, so the walk never relies on deep offsets.
  """
  after = id_literal(start_after)
  while True:
    page = client.suiteql_page(build_sql(after), limit=page_size, offset=0)
    items = page.get("items") or []
    yield from items
    if not page.get("hasMore") or not items:
      return
    last = items[-1].get(key)
    if last is None:
      raise KeysetStalledError(f"Keyset page has no {key!r} on its last row")
    last = id_literal(last)
    if int(last) <= int(after):
      raise KeysetStalledError(f"Keyset page did not advance past {key}={after}")
    after = last
