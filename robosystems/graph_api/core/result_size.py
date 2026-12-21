"""Size limit on a query result buffered in memory.

Rows alone do not bound a result: a few thousand wide ones can exceed the
instance. Both engines count what they collect and refuse past the limit.
"""

from typing import Any

from fastapi import HTTPException, status

MAX_BUFFERED_RESULT_BYTES = 25 * 1024 * 1024

# Numbers, dates and nulls, and the cost of holding any one value.
_SCALAR_BYTES = 8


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


class ResultSizeLimit:
  """Running size of one buffered result."""

  def __init__(self, limit: int = MAX_BUFFERED_RESULT_BYTES) -> None:
    self.limit = limit
    self.size = 0

  def add(self, row: Any) -> None:
    """Count a row; refuses the query with a 400 once past the limit."""
    self.size += approximate_size(row)
    if self.size > self.limit:
      raise HTTPException(
        status_code=status.HTTP_400_BAD_REQUEST,
        detail=(
          f"The result is larger than {self.limit // 1024**2} MB. Return fewer "
          "or narrower columns, or page through it with a LIMIT."
        ),
      )
