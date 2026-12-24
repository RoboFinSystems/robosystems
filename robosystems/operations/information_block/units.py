"""A fact's unit: how the facts table keeps it, and the XBRL measure it stands for.

A unit belongs to the fact, never to the concept. What the concept says is the
kind of value (``item_type``), which bounds the units a fact may carry.

The stored form drops the two namespaces every reader can put back: ``iso4217:USD``
is kept as ``USD``, ``xbrli:shares`` as ``shares``. Any other measure keeps its
prefix (``rsx:Star``), so a tenant's own measure keeps its namespace on the way
back out. A divided unit is each side, divided (``USD/shares``).

A prefix is the file's spelling, not the measure: a filing may bind the XBRL
instance namespace as ``i``. Where the file's own namespace for a measure is
known, that decides; the prefix decides only where it is not.

The importer, materialize and the export bundle all go through this module, so
the three cannot disagree about what a stored unit means.
"""

from __future__ import annotations

import re
from collections.abc import Sequence

from robosystems.models.extensions import Element

IMPLIED_PREFIXES: tuple[str, ...] = ("iso4217", "xbrli")
IMPLIED_NAMESPACES: frozenset[str] = frozenset(
  {"http://www.xbrl.org/2003/iso4217", "http://www.xbrl.org/2003/instance"}
)
XBRLI_MEASURES: tuple[str, ...] = ("pure", "shares")
PURE = "pure"

_CURRENCY_PATTERN = "[A-Z]{3}"
_CURRENCY_RE = re.compile(_CURRENCY_PATTERN)
_MEASURE_PART_RE = re.compile(r"(?:[A-Za-z_][\w.-]*:)?[A-Za-z_][\w.-]*")

# The units a concept's kind of value admits. ``custom`` is a measure the
# tenant or the Unit Type Registry defines, written with its prefix.
_PURE_ITEM_TYPES = frozenset({"ratio", "percent", "multiple"})
_COUNT_ITEM_TYPES = frozenset({"integer", "decimal"})
_NONNUMERIC_ITEM_TYPES = frozenset({"string", "date", "boolean", "text_block"})


class InvalidUnit(ValueError):
  """A unit that is malformed, or that the concept's item type does not admit."""


def is_currency(part: str) -> bool:
  """An ISO 4217 code in stored form: three upper-case letters."""
  return _CURRENCY_RE.fullmatch(part) is not None


def stored_unit(measure: str, uris: Sequence[str | None] = ()) -> str:
  """An XBRL measure as the facts table keeps it.

  ``uris`` names each side of the measure as ``namespace#localName``, in
  order, where the file states it. A side with a namespace is stored by that
  namespace, whatever prefix the file binds it to; a side without one (or
  whose prefix the file binds to nothing) is stored by its prefix.
  """
  parts = [part.strip() for part in measure.split("/")]

  def one(part: str, uri: str | None) -> str:
    prefix, _, local = part.rpartition(":")
    namespace = uri.rpartition("#")[0].rstrip("/") if uri else ""
    if "://" in namespace:
      return local if namespace in IMPLIED_NAMESPACES else part
    return local if prefix in IMPLIED_PREFIXES else part

  known = list(uris) if len(uris) == len(parts) else [None] * len(parts)
  return "/".join(one(part, uri) for part, uri in zip(parts, known, strict=True))


def unit_measure(unit: str) -> str:
  """The XBRL measure a stored unit stands for."""

  def one(part: str) -> str:
    if ":" in part:
      return part
    if is_currency(part):
      return f"iso4217:{part}"
    if part in XBRLI_MEASURES:
      return f"xbrli:{part}"
    return part

  return "/".join(one(part) for part in unit.split("/"))


def is_currency_sql(unit: str) -> str:
  """:func:`is_currency` as a DuckDB expression over a column or expression."""
  return f"regexp_full_match({unit}, '{_CURRENCY_PATTERN}')"


def unit_measure_sql(unit: str) -> str:
  """:func:`unit_measure` as a DuckDB expression; a test holds the two equal."""
  xbrli = ", ".join(f"'{m}'" for m in XBRLI_MEASURES)

  def one(part: str) -> str:
    return (
      f"CASE WHEN position(':' IN {part}) > 0 THEN {part} "
      f"WHEN {is_currency_sql(part)} THEN 'iso4217:' || {part} "
      f"WHEN {part} IN ({xbrli}) THEN 'xbrli:' || {part} "
      f"ELSE {part} END"
    )

  over, under = f"split_part({unit}, '/', 1)", f"split_part({unit}, '/', 2)"
  return (
    f"CASE WHEN position('/' IN {unit}) > 0 "
    f"THEN ({one(over)}) || '/' || ({one(under)}) "
    f"ELSE ({one(unit)}) END"
  )


def default_unit(element: Element) -> str:
  """The unit a fact takes when its writer names none: from ``item_type``,
  falling back to the ``is_monetary`` binary when ``item_type`` is NULL."""
  if element.item_type is not None:
    return {"monetary": "USD", "days": "days", "shares": "shares"}.get(
      element.item_type, PURE
    )
  return "USD" if element.is_monetary else PURE


def validated_unit(
  unit: str, element: Element, *, reserved_prefixes: frozenset[str] = frozenset()
) -> str:
  """A caller's unit for one concept, in stored form.

  Accepts the measure (``iso4217:EUR``, ``xbrli:pure``, ``rsx:Star``) or the
  stored form (``EUR``, ``pure``). ``reserved_prefixes`` are the library's own
  prefixes, which no tenant measure may sit under.

  Raises :class:`InvalidUnit` when the unit is malformed or the concept's
  ``item_type`` does not admit it.
  """
  qname = element.qname or element.name
  parts = [part.strip() for part in unit.split("/")]
  if len(parts) > 2 or not all(_MEASURE_PART_RE.fullmatch(part) for part in parts):
    raise InvalidUnit(
      f"unit {unit!r} for {qname} is not a measure: write a currency code "
      "(USD), xbrli:pure, xbrli:shares, or a prefixed measure (rsx:Star), "
      "optionally divided by another (USD/xbrli:shares)"
    )
  stored = stored_unit("/".join(parts))
  for part in stored.split("/"):
    prefix = part.partition(":")[0] if ":" in part else None
    if prefix in reserved_prefixes:
      raise InvalidUnit(
        f"unit {unit!r} for {qname} sits under the library-owned prefix "
        f"{prefix!r}; define a measure under your own extension prefix"
      )

  require_admitted(stored, element)
  return stored


def require_admitted(stored: str, element: Element) -> None:
  """Raise :class:`InvalidUnit` unless the concept's ``item_type`` admits a
  unit in stored form."""
  qname, unit = element.qname or element.name, stored
  item_type = element.item_type
  if item_type is None:
    item_type = "monetary" if element.is_monetary else None
  if item_type in _NONNUMERIC_ITEM_TYPES:
    raise InvalidUnit(f"{qname} is {item_type}: a nonnumeric fact carries no unit")
  if "/" in stored:
    # A divided unit is a rate (an amount per share, a cost per signup); only
    # a concept that is not pinned to one measure can carry it.
    if item_type in _COUNT_ITEM_TYPES or item_type is None:
      return
    raise InvalidUnit(
      f"{qname} is {item_type}, which does not take a divided unit ({unit!r})"
    )

  custom = ":" in stored
  admitted = {
    "monetary": is_currency(stored),
    "shares": stored == "shares",
    "days": stored == "days" or custom,
  }
  if item_type in _PURE_ITEM_TYPES:
    ok = stored == PURE
  elif item_type in _COUNT_ITEM_TYPES or item_type is None:
    ok = stored == PURE or custom
  else:
    ok = admitted.get(item_type, False)
  if not ok:
    raise InvalidUnit(
      f"{qname} is {item_type or 'untyped'}, which does not take the unit {unit!r}"
    )


def _divide(over: str, under: str) -> str:
  if over == under:
    return PURE
  if under == PURE:
    return over
  if over == PURE:
    raise InvalidUnit(
      f"a plain number divided by an amount in {under} has no single unit"
    )
  if "/" in over or "/" in under:
    raise InvalidUnit(f"cannot express {over} per {under} as one divided unit")
  return f"{over}/{under}"


def _multiply(left: str, right: str) -> str:
  if left == PURE:
    return right
  if right == PURE:
    return left
  for rate, other in ((left, right), (right, left)):
    over, slash, under = rate.partition("/")
    if slash and under == other:
      return over
  raise InvalidUnit(f"cannot express {left} times {right} as one unit")


def combine_units(op: str, left: str, right: str) -> str:
  """The unit of ``left <op> right`` over stored units, as XBRL Formula
  derives it: a sum keeps its operands' unit, a quotient of like units is
  pure, and a quotient of unlike units is one divided by the other.

  Raises :class:`InvalidUnit` for a sum of unlike units, or a product or
  quotient no single divided unit can state.
  """
  if op in ("+", "-"):
    if left != right:
      raise InvalidUnit(f"cannot add or subtract {left} and {right}")
    return left
  if op == "*":
    return _multiply(left, right)
  if op == "/":
    return _divide(left, right)
  raise InvalidUnit(f"no unit rule for operator {op!r}")
