"""Size limit on a query result buffered in memory.

Rows alone do not bound a result: a few thousand wide ones can exceed the
instance. Both engines count what they collect and refuse past the limit.
"""

from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID

from fastapi import HTTPException, status

MAX_BUFFERED_RESULT_BYTES = 25 * 1024 * 1024

# ``error_type`` of the chunk that ends a stream refused for its size.
RESULT_TOO_LARGE = "ResultTooLarge"

# Numbers, dates and nulls, and the cost of holding any one value.
_SCALAR_BYTES = 8

# Charged for each value of the row being read.
ROW_VALUE_CHARGE = 128

_WALKED = (str, bytes, bytearray, dict, list, tuple, set)
_SCALAR_KINDS = frozenset(
  {type(None), bool, int, float, Decimal, date, datetime, time, timedelta, UUID}
)


def approximate_size(value: Any) -> int:
  """Roughly the bytes ``value`` takes in a response: string and binary
  lengths, plus a constant for every value and key inside it."""
  total = 0
  pending = [value]
  while pending:
    item = pending.pop()
    total += _SCALAR_BYTES
    if isinstance(item, str | bytes | bytearray):
      total += len(item)
    elif isinstance(item, dict):
      pending.extend(item.keys())
      pending.extend(item.values())
    elif isinstance(item, list | tuple | set):
      pending.extend(item)
  return total


def measure(row: Any) -> tuple[int, int]:
  """``approximate_size(row)``, and how many values the row holds.

  The same count, taken in fewer steps: a run of scalars or of strings is
  sized from its length, without a visit to each.
  """
  total = 0
  values = 0
  pending = [row]
  while pending:
    item = pending.pop()
    total += _SCALAR_BYTES
    values += 1
    kind = type(item)
    if kind in _SCALAR_KINDS:
      continue
    if kind is str or kind is bytes:
      total += len(item)
      continue
    if kind is dict:
      if set(map(type, item)) <= {str}:
        total += _SCALAR_BYTES * len(item) + sum(map(len, item))
      else:
        total += sum(map(approximate_size, item))
      item = item.values()
      kind = list
    if kind is list or kind is tuple:
      kinds = set(map(type, item))
      if kinds <= _SCALAR_KINDS:
        total += _SCALAR_BYTES * len(item)
        values += len(item)
      elif kinds == {str}:
        total += _SCALAR_BYTES * len(item) + sum(map(len, item))
        values += len(item)
      else:
        pending.extend(item)
    elif isinstance(item, _WALKED):
      total += approximate_size(item) - _SCALAR_BYTES
  return total, values


def result_too_large_detail(
  limit: int = MAX_BUFFERED_RESULT_BYTES, *, applied: bool = False
) -> str:
  """What a refused caller is told. ``applied`` is for a statement that wrote:
  its changes stand, and only its result was not returned."""
  size = f"{limit // 1024**2} MB"
  if applied:
    return (
      f"The statement was applied, but the result is larger than {size} and "
      "was not returned. Do not run it again: read what it wrote with fewer "
      "or narrower columns, or page through it with a LIMIT."
    )
  return (
    f"The result is larger than {size}. Return fewer "
    "or narrower columns, or page through it with a LIMIT."
  )


class ResultSizeLimit:
  """Running size of one buffered result."""

  def __init__(self, limit: int = MAX_BUFFERED_RESULT_BYTES) -> None:
    self.limit = limit
    self.size = 0

  def add(self, row: Any) -> None:
    """Count a row; refuses the query with a 400 once past the limit."""
    self.charge(approximate_size(row))

  def charge(self, nbytes: int, row_values: int = 0) -> None:
    """Count a row of ``nbytes``; refuses the query with a 400 once the result
    is past the limit, or when this row alone is, counting ``row_values``
    values at ``ROW_VALUE_CHARGE`` each.
    """
    self.size += nbytes
    if self.size > self.limit or nbytes + row_values * ROW_VALUE_CHARGE > self.limit:
      raise HTTPException(
        status_code=status.HTTP_400_BAD_REQUEST,
        detail=result_too_large_detail(self.limit),
      )
