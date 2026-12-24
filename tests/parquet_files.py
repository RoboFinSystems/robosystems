"""Parquet files written by hand for tests that read a table file's footer:
a footer and no data, so a file's shape is exactly what the test names."""

from __future__ import annotations

_LETTERS = "abcdefghijklmnopqrstuvwxyz"
_STRUCT = 0xC


def _varint(value: int) -> bytes:
  out = bytearray()
  while True:
    low = value & 0x7F
    value >>= 7
    out.append(low | (0x80 if value else 0))
    if not value:
      return bytes(out)


def _list(items: list[bytes]) -> bytes:
  count = len(items)
  head = (
    bytes([(count << 4) | _STRUCT])
    if count < 15
    else bytes([0xF0 | _STRUCT]) + _varint(count)
  )
  return head + b"".join(items)


def _name(index: int) -> bytes:
  name = ""
  while True:
    name += _LETTERS[index % 26]
    index //= 26
    if not index:
      return name.encode()


def footer_only(columns: int, row_groups: int = 0, empty_groups: int = 0) -> bytes:
  """A Parquet file of ``columns`` int32 columns and no rows, whose footer
  lists ``row_groups`` row groups with a chunk for every column, and whose
  schema also names ``empty_groups`` groups that hold no column."""
  children = columns + empty_groups
  schema = [b"\x48\x04root\x15" + _varint(2 * children) + b"\x00"]
  schema += [
    b"\x15\x02\x25\x02\x18" + _varint(len(name)) + name + b"\x00"
    for name in map(_name, range(columns))
  ]
  schema += [
    b"\x35\x02\x18" + _varint(len(name) + 1) + b"g" + name + b"\x15\x00\x00"
    for name in map(_name, range(empty_groups))
  ]
  group = b"\x19" + _list([b"\x26\x00\x00"] * columns) + b"\x16\x00\x16\x00\x00"
  footer = (
    b"\x15\x02\x19"
    + _list(schema)
    + b"\x16\x00\x19"
    + _list([group] * row_groups)
    + b"\x00"
  )
  return b"PAR1" + footer + len(footer).to_bytes(4, "little") + b"PAR1"
