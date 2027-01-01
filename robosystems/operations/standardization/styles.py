"""An rs-gaap reporting style as a target a report is mapped into.

A style names one presentation network per statement. Its rows that add up from
other rows of the style are its totals, computed and never mapped into; every
other row is a line. Read from the framework packages on disk, so it needs no
database and no graph.
"""

from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from dataclasses import dataclass, field
from functools import cache, lru_cache
from pathlib import Path
from typing import Any

from robosystems.operations.standardization.types import Target, TargetLine
from robosystems.taxonomy.discovery import FRAMEWORKS_DIR
from robosystems.taxonomy.loader import load_taxonomy_package

_PACKAGES = FRAMEWORKS_DIR / "rs-gaap" / "packages"
_STYLE_ROLE = "https://robosystems.ai/seattle/cm-roles/roles/styles/"
# A style's statement type -> the calculation network it adds up in, and the
# name the core uses for the statement.
_STATEMENTS: dict[str, tuple[str, str]] = {
  "balance_sheet": ("balance", "BalanceSheet"),
  "income_statement": ("income", "IncomeStatement"),
  "cash_flow_statement": ("cashflow", "CashFlowStatement"),
}


class StyleError(ValueError):
  """A style that is not in the package, or does not read as one."""


@dataclass(frozen=True)
class Style:
  """One reporting style: the target, and what the lookup needs beside it."""

  name: str
  code: str
  target: Target
  # statement -> its rows in presentation order, abstract headings left out
  rows: dict[str, tuple[str, ...]] = field(default_factory=dict)
  # statement -> total -> [(term, weight)], the terms that are rows of the
  # style. A row can be a total on one statement and a line on another (net
  # income, on the cash flow statement).
  totals: dict[str, dict[str, tuple[tuple[str, float], ...]]] = field(
    default_factory=dict
  )
  # element -> the more general elements it is a kind of
  kinds_of: dict[str, tuple[str, ...]] = field(default_factory=dict)
  # (statement, element) -> its anchor: the nearest row, or a section total,
  # for an element no style presents
  anchors: dict[tuple[str, str], str] = field(default_factory=dict)
  # (statement, total) -> the row that takes what its named rows do not
  others: dict[tuple[str, str], str] = field(default_factory=dict)
  # (statement, element) -> the row it is another form of: the same line under
  # a second name, so that where the row is a total the element is that total
  options: dict[tuple[str, str], str] = field(default_factory=dict)
  # statement -> the row for a line the report adds into no total at all
  # (a cash flow statement's supplemental disclosures)
  outside: dict[str, str] = field(default_factory=dict)
  # The rows that are a balance at a date and not a flow over a span: every
  # row of a balance sheet, and the cash balance a cash flow statement ends on
  balances: frozenset[str] = frozenset()

  def statement_of(self, row: str) -> str | None:
    for statement, rows in self.rows.items():
      if row in rows:
        return statement
    return None

  def is_total(self, row: str, statement: str) -> bool:
    return row in self.totals.get(statement, {})

  def row_for(self, name: str, statement: str) -> tuple[str, bool] | None:
    """The style row that holds an element by name alone, and whether the name
    is that row's own. For a report whose lines carry standard element names
    (``us-gaap:Goodwill``): the same local name in rs-gaap; then the row the
    framework anchors it to on this statement; then up through the elements it
    is a kind of to the nearest row. None where rs-gaap has no such element or
    nothing above it is a row."""
    rows = set(self.rows.get(statement, ()))
    start = f"rs-gaap:{name.rsplit(':', 1)[-1]}"
    if start in rows:
      return start, True
    anchored: str | None = None
    seen = {start}
    at = start
    while (statement, at) in self.anchors:
      at = self.anchors[(statement, at)]
      if at in rows:
        anchored = at
        break
      if at in seen:
        break
      seen.add(at)
    if anchored and not self.is_total(anchored, statement):
      return anchored, False
    # Anchored to a total, or not anchored: a line it is a kind of is nearer.
    seen = {start}
    level = [start]
    while level:
      above = sorted({k for q in level for k in self.kinds_of.get(q, ())} - seen)
      found = [q for q in above if q in rows]
      if found:
        # Two rows at the same distance: the name alone does not settle it.
        kind = (found[0], False) if len(found) == 1 else None
        if kind and anchored and self.is_total(kind[0], statement):
          return anchored, False
        return kind or ((anchored, False) if anchored else None)
      seen.update(above)
      level = above
    return (anchored, False) if anchored else None


def _package(name: str, root: Path):
  """A package, parsed once a process for each state of its file: every style
  reads rs-gaap whole, and parsing it is most of what reading a style costs."""
  path = root / name / "v1" / "taxonomy.jsonld"
  stamp = path.stat()
  return _parsed(path, stamp.st_mtime_ns, stamp.st_size)


@lru_cache(maxsize=16)
def _parsed(path: Path, modified: int, size: int):
  return load_taxonomy_package(path)


# Where a style may be defined. The Styles a ledger renders are seeded with the
# library; filer styles are files only, in no manifest, until they converge.
_STYLE_PACKAGES = ("rs-gaap-reporting-styles", "rs-gaap-filer-styles")


def _networks(name: str, root: Path) -> tuple[str, str, dict[str, str]]:
  """The package that defines a style, its code, and its presentation network
  per statement type."""
  for package in _STYLE_PACKAGES:
    path = root / package / "v1" / "taxonomy.jsonld"
    if not path.exists():
      continue
    document = json.loads(path.read_text(encoding="utf-8"))
    for node in document.get("@graph", []):
      if node.get("roleUri") == _STYLE_ROLE + name:
        return (
          package,
          str(node["reportingStyleCode"]),
          {
            n["statementType"]: n["networkRoleUri"]
            for n in node["reportingStyleNetworks"]
          },
        )
  raise StyleError(f"rs-gaap has no reporting style '{name}'")


def read_style(name: str = "Default", root: Path = _PACKAGES) -> Style:
  """Read one style from the packages under ``root``."""
  package, code, networks = _networks(name, root)
  own_networks = False
  elements = {e.qname: e for e in _package("rs-gaap", root).elements}
  if package == "rs-gaap-reporting-styles":
    presentation = _package("rs-gaap-presentation", root).associations
    calculation = _package("rs-gaap-calculations", root).associations
  else:
    # A filer style carries its own networks, and any row rs-gaap lacks.
    own = _package(package, root)
    elements |= {e.qname: e for e in own.elements}
    presentation = calculation = own.associations
    own_networks = True
  kinds: dict[str, list[str]] = defaultdict(list)
  for arc in _package("rs-gaap-type-subtype", root).associations:
    kinds[arc.to_qname].append(arc.from_qname)

  anchors: dict[tuple[str, str], str] = {}
  placed_in = {calc: statement for statement, calc in _STATEMENTS.values()}
  others: dict[tuple[str, str], str] = {}
  options: dict[tuple[str, str], str] = {}
  outside: dict[str, str] = {}
  for arc in _package("rs-gaap-placements", root).associations:
    statement = placed_in.get((arc.role or "").rsplit("/", 1)[-1])
    if not statement:
      continue
    if (arc.arcrole or "").endswith("/placement-other"):
      others[(statement, arc.from_qname)] = arc.to_qname
    else:
      anchors[(statement, arc.to_qname)] = arc.from_qname
      if (arc.arcrole or "").endswith("/placement-option"):
        options[(statement, arc.to_qname)] = arc.from_qname

  rows: dict[str, tuple[str, ...]] = {}
  totals: dict[str, dict[str, tuple[tuple[str, float], ...]]] = {}
  lines: list[TargetLine] = []
  total_labels: dict[str, tuple[str, ...]] = {}
  for statement_type, (statement, calc_name) in _STATEMENTS.items():
    role = networks.get(statement_type)
    if role is None:
      continue
    arcs = sorted(
      (
        a
        for a in presentation
        if a.role == role and a.association_type == "presentation"
      ),
      key=lambda a: a.order or 0.0,
    )
    if not arcs:
      raise StyleError(f"{name}: no presentation rows in {role}")
    children: dict[str, list[str]] = defaultdict(list)
    listed: set[str] = set()
    for arc in arcs:
      children[arc.from_qname].append(arc.to_qname)
      listed.add(arc.to_qname)
    ordered: list[str] = []

    def walk(qname: str, ordered: list[str] = ordered, children=children) -> None:
      if qname in ordered:
        return
      ordered.append(qname)
      for child in children.get(qname, []):
        walk(child)

    for root_row in [q for q in children if q not in listed]:
      walk(root_row)
    missing = [q for q in ordered if q not in elements]
    if missing:
      raise StyleError(f"{name}: rows that are not rs-gaap elements: {missing}")
    stated = [q for q in ordered if not elements[q].is_abstract]
    in_style = set(stated)
    found: dict[str, list[tuple[float, str, float]]] = defaultdict(list)
    # The library's calculations are one network a statement, shared by its
    # Styles; a filer style has one of its own beside each presentation network.
    head, _, tail = role.rpartition("/")
    calc_role = f"{head}/calc/{tail}" if own_networks else None
    for arc in calculation:
      if (
        arc.association_type == "calculation"
        and (
          arc.role == calc_role
          if calc_role
          else (arc.role or "").rsplit("/", 1)[-1] == calc_name
        )
        and arc.from_qname in in_style
        and arc.to_qname in in_style
      ):
        weight = 1.0 if arc.weight is None else float(arc.weight)
        found[arc.from_qname].append((arc.order or 0.0, arc.to_qname, weight))
    # In the network's own order, whatever order the package was read in: a
    # style, and the version made from it, is the same in every process.
    terms = {
      total: [(term, weight) for _, term, weight in sorted(parts)]
      for total, parts in found.items()
    }
    rows[statement] = tuple(stated)
    totals[statement] = {q: tuple(terms[q]) for q in stated if q in terms}
    if own_networks:
      for arc in presentation:
        if arc.role == role and (arc.arcrole or "").endswith("/placement-other"):
          if elements[arc.from_qname].is_abstract:
            outside[statement] = arc.to_qname
          else:
            others[(statement, arc.from_qname)] = arc.to_qname
        elif arc.role == role and (arc.arcrole or "").endswith("/placement-breakdown"):
          # The style's own anchor for a name: nearer than the framework's.
          anchors[(statement, arc.to_qname)] = arc.from_qname
        elif arc.role == role and (arc.arcrole or "").endswith("/placement-option"):
          # A second name the style's filers give one of its rows.
          anchors[(statement, arc.to_qname)] = arc.from_qname
          options[(statement, arc.to_qname)] = arc.from_qname
    labels: list[str] = []
    for qname in stated:
      label, definition = _texts(elements[qname])
      if qname in terms:
        labels.append(label)
      else:
        lines.append(TargetLine(qname, label, statement, definition))
    total_labels[statement] = tuple(labels)

  digest = hashlib.sha256(
    json.dumps(
      [[ln.id, ln.label, ln.statement, ln.definition] for ln in lines]
      + [
        [statement, total, list(parts)]
        for statement, by in sorted(totals.items())
        for total, parts in sorted(by.items())
      ]
    ).encode()
  ).hexdigest()[:12]
  target = Target(
    name=f"rs-gaap {name}",
    version=f"{code}@{digest}",
    lines=tuple(lines),
    totals=total_labels,
    additive=frozenset(rows),
  )
  return Style(
    name=name,
    code=code,
    target=target,
    rows=rows,
    totals=totals,
    kinds_of={k: tuple(v) for k, v in kinds.items()},
    anchors=anchors,
    others=others,
    options=options,
    outside=outside,
    balances=frozenset(
      row
      for stated in rows.values()
      for row in stated
      if elements[row].period_type == "instant"
    ),
  )


@dataclass(frozen=True)
class StyleNetwork:
  """One statement of a style as the packages hold it: its role, and the
  presentation and calculation arcs that are the style's own."""

  statement: str
  role: str
  name: str
  presentation: tuple[Any, ...]
  calculation: tuple[Any, ...]


def style_networks(
  name: str, root: Path = _PACKAGES
) -> tuple[str, dict[str, Any], list[StyleNetwork]]:
  """A style's code, the elements its networks may name, and its networks.

  For whatever writes a style somewhere else whole (the graph): ``read_style``
  keeps what the lookup needs and drops the arcs.
  """
  package, code, networks = _networks(name, root)
  elements = {e.qname: e for e in _package("rs-gaap", root).elements}
  own = package != "rs-gaap-reporting-styles"
  if own:
    held = _package(package, root)
    elements |= {e.qname: e for e in held.elements}
    presentation = calculation = held.associations
    titles = {s.role_uri: s.name for s in held.structures}
  else:
    presentation = _package("rs-gaap-presentation", root).associations
    calculation = _package("rs-gaap-calculations", root).associations
    titles = {}
  found: list[StyleNetwork] = []
  for statement_type, (statement, calc_name) in _STATEMENTS.items():
    role = networks.get(statement_type)
    if role is None:
      continue
    head, _, tail = role.rpartition("/")
    calc_role = f"{head}/calc/{tail}"
    found.append(
      StyleNetwork(
        statement=statement,
        role=role,
        name=titles.get(role, f"{name} {statement}"),
        presentation=tuple(
          a
          for a in presentation
          if a.role == role and a.association_type != "calculation"
        ),
        calculation=tuple(
          a
          for a in calculation
          if a.association_type == "calculation"
          and (
            a.role == calc_role
            if own
            else (a.role or "").rsplit("/", 1)[-1] == calc_name
          )
        ),
      )
    )
  return code, elements, found


def _texts(element) -> tuple[str, str]:
  label, definition = element.name, ""
  for text in element.labels:
    if text.role == "standard":
      label = text.text
    elif text.role == "documentation":
      definition = text.text
  return label, definition


@cache
def load_style(name: str = "Default") -> Style:
  """The style as the platform ships it, read once a process."""
  return read_style(name)
