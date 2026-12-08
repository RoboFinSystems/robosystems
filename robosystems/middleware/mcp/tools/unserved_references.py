"""Drop the lines of a tool description that point at a tool not served.

A read-only connection to a ledger lists the ledger's reads, whose
descriptions are written for a connection that can also write: "before
`update-entity`", "RELATED TOOLS: create-event-block". Each such reference
sends the model after a tool it cannot call. This removes them where they are
list items (a bullet or a numbered step, with its wrapped and nested lines),
renumbers the steps that remain, and drops a section left with nothing in it.
Prose outside a list is left alone: a tool whose prose names a write says so
in its own text, by flag.
"""

import re

_ITEM = re.compile(r"^(\s*)(?:- |(\d+)([a-z]?)\. )")
# A section header, alone on its line or with its text after it.
_HEADER = re.compile(r"^\*\*[A-Z][A-Z0-9 /'&-]+:?\*\*:?")
_BARE_HEADER = re.compile(r"^\*\*[A-Z][A-Z0-9 /'&-]+:?\*\*:?\s*$")


def _indent(line: str) -> int:
  return len(line) - len(line.lstrip(" "))


def _names_any(text: str, names: frozenset[str]) -> bool:
  return any(
    re.search(rf"(?<![\w-]){re.escape(name)}(?![\w-])", text) for name in names
  )


def drop_unserved_references(description: str, unserved: frozenset[str]) -> str:
  """``description`` without the list items that name a tool in ``unserved``."""
  if not unserved or not _names_any(description, unserved):
    return description
  lines = description.split("\n")
  kept: list[str] = []
  i = 0
  while i < len(lines):
    line = lines[i]
    item = _ITEM.match(line)
    if not item:
      kept.append(line)
      i += 1
      continue
    depth = _indent(line)
    # The item's own text: its line and the wrapped lines under it, up to a
    # nested item, a blank line, a header or the next item at its depth.
    own_end = i + 1
    while own_end < len(lines):
      nxt = lines[own_end]
      if not nxt.strip() or _HEADER.match(nxt) or _ITEM.match(nxt):
        break
      if _indent(nxt) <= depth:
        break
      own_end += 1
    if _names_any("\n".join(lines[i:own_end]), unserved):
      # Drop the item and everything nested under it.
      end = own_end
      while end < len(lines):
        nxt = lines[end]
        if not nxt.strip() or _HEADER.match(nxt) or _indent(nxt) <= depth:
          break
        end += 1
      i = end
      continue
    kept.extend(lines[i:own_end])
    i = own_end
  return _drop_empty_sections(_renumber(kept))


def _renumber(lines: list[str]) -> list[str]:
  """Number the steps that remain 1, 2, 3 at each depth. A lettered step
  (`5b.`) keeps its letter and follows the step before it."""
  counters: dict[int, int] = {}
  out = []
  for line in lines:
    if _HEADER.match(line):
      counters.clear()
      out.append(line)
      continue
    item = _ITEM.match(line)
    if item and item.group(2) is not None:
      depth = len(item.group(1))
      letter = item.group(3)
      number = counters.get(depth, 0) + (0 if letter else 1)
      counters[depth] = number
      start = item.end() - len(f"{item.group(2)}{letter}. ")
      line = f"{line[:start]}{number}{letter}. {line[item.end() :]}"
    elif line.strip() and not item:
      # Prose at a list's depth or shallower ends that list; deeper prose is
      # a wrapped line of an item.
      for depth in [d for d in counters if _indent(line) <= d]:
        del counters[depth]
    out.append(line)
  return out


def _drop_empty_sections(lines: list[str]) -> str:
  out: list[str] = []
  for index, line in enumerate(lines):
    if _BARE_HEADER.match(line):
      rest = (nxt for nxt in lines[index + 1 :] if nxt.strip())
      following = next(rest, None)
      if following is None or _HEADER.match(following):
        continue
    out.append(line)
  return re.sub(r"\n{3,}", "\n\n", "\n".join(out)).rstrip()
