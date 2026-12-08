"""Reading rows out of a LadybugDB ``QueryResult``.

``QueryResult`` has no ``get_as_list``; a ``hasattr`` guard for it is always
false and fails silently. Use ``result_rows`` rather than hand-rolling the
loop.
"""

from decimal import Decimal
from typing import Any


def result_rows(result: Any) -> list[Any]:
  """Return every row of ``result`` exactly as the engine yields it."""
  rows: list[Any] = []
  while result.has_next():
    rows.append(result.get_next())
  return rows


def integral_decimals_as_int(value: Any) -> Any:
  """``value`` with every integral ``Decimal`` in it made an ``int``.

  ``sum`` over an integer column is INT128, which the binding returns as a
  ``Decimal``, and a Decimal is written to JSON as a string. Converting the
  integral ones keeps ``sum`` a number like ``count``; a fractional DECIMAL
  keeps its exact text. Lists and structs are walked, since an INT128 can sit
  inside either.
  """
  if isinstance(value, Decimal):
    # A NaN or infinity has a string exponent.
    exponent = value.as_tuple().exponent
    return int(value) if isinstance(exponent, int) and exponent >= 0 else value
  if isinstance(value, list):
    return [integral_decimals_as_int(item) for item in value]
  if isinstance(value, dict):
    return {key: integral_decimals_as_int(item) for key, item in value.items()}
  return value
