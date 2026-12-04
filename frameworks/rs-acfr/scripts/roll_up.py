"""Roll reports up to ``rs-acfr``: derive the subtotals a report does not state.

Each report is a holon drafted against GASB's taxonomy. A line reaches an
``rs-acfr`` element one of three ways:

- it is tagged with the element (``rs-acfr:PropertyTaxes``, or a GASB concept
  of the same name such as ``gasb:Assets``): the report has stated the element;
- it is tagged with a GASB concept the bridge places in an element: it is a
  part of that element;
- it is a concept of the reporter's own that the report's own calculations
  place under an element or under a GASB concept: it is a part of that element.

An element's value is the one the report states. Where it states none, the
value is the sum of its parts and of the elements beneath it, and is marked
derived. Where it states one and also prints parts, the two are compared and a
difference is reported. No number is ever changed.

  uv run python frameworks/rs-acfr/scripts/roll_up.py a.holon.jsonld b.holon.jsonld
  uv run python frameworks/rs-acfr/scripts/roll_up.py --write --out-dir out *.holon.jsonld

``--write`` saves each report again with its derived subtotals added as facts
of the ``rs-acfr`` elements, each marked ``derived``, in every column the
report states. It needs xbrlkit 0.28 or later and nothing from the platform.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path

from xbrlkit.deserialize.holon import from_holon_json
from xbrlkit.model import (
  Arc,
  Concept,
  FactProvenance,
  Label,
  Network,
  XbrlFact,
  XbrlModel,
)
from xbrlkit.serialize.holon import to_holon

ROOT = Path(__file__).resolve().parents[1]
NS = "https://robosystems.ai/taxonomy/rs-acfr/v1/"
GASB_NS = "http://gasb.org/gaap/2026/exposure"
ROLE = "https://robosystems.ai/taxonomy/rs-acfr/roles/"
RDFS_LABEL = "http://www.w3.org/2000/01/rdf-schema#label"
LABEL_ROLE = "http://www.xbrl.org/2003/role/label"
PARENT_CHILD = "http://www.xbrl.org/2003/arcrole/parent-child"

ENTITY_AXIS = "FinancialReportingEntityAxis"
BASIS_AXIS = "BasisOfAccountingAxis"
ACCRUAL = "AccrualBasisMember"
CUSTOM_LINE_AXIS = "IdentifierOfCustomLineItemAxis"
REVENUE_TYPE_AXIS = "TypeOfProgramRevenuesAxis"
# GASB states a program revenue type as a member; rs-acfr has an element for each.
REVENUE_TYPES = {
  "ProgramRevenuesFromChargesForServicesMember": "ChargesForServices",
  "ProgramRevenuesFromOperatingGrantsAndContributionsMember": (
    "OperatingGrantsAndContributions"
  ),
  "ProgramRevenuesFromCapitalGrantsAndContributionsMember": (
    "CapitalGrantsAndContributions"
  ),
}
COLUMNS = {
  "primary": "PrimaryGovernmentIncludingBlendedComponentUnitsMember",
  "governmental": "GovernmentalActivitiesMember",
  "business": "BusinessTypeActivitiesMember",
  "component": "DiscretelyPresentedComponentUnitsMember",
}


def _bridge_rules():
  """The builder beside this script: its rules say which GASB concepts are
  left out of the tree on purpose."""
  spec = importlib.util.spec_from_file_location(
    "rs_acfr_build", Path(__file__).with_name("build.py")
  )
  assert spec and spec.loader
  module = importlib.util.module_from_spec(spec)
  spec.loader.exec_module(module)
  return module.bridge_target


bridge_target = _bridge_rules()


def _local(qname: str) -> str:
  return qname.split(":", 1)[-1]


def _same_namespace(left: str | None, right: str) -> bool:
  return (left or "").rstrip("/#") == right.rstrip("/#")


@dataclass
class Framework:
  """The rs-acfr packages, read as they are checked in."""

  elements: dict[str, dict]  # concept elements by local name
  order: list[str]  # statement order, then the elements no statement places
  depth: dict[str, int]
  children: dict[str, list[str]]  # the roll-up tree
  parent: dict[str, str]
  identities: dict[str, list[tuple[str, float]]]  # a total reached a second way
  part_of: dict[str, str]  # GASB concept -> the element it is a part of

  def label(self, name: str) -> str:
    return self.elements[name][RDFS_LABEL][0]["@value"]


def load_framework(root: Path = ROOT) -> Framework:
  def graph(relative: str) -> list[dict]:
    return json.loads((root / relative / "v1" / "taxonomy.jsonld").read_text())[
      "@graph"
    ]

  elements = {
    _local(node["@id"]): node
    for node in graph("packages/rs-acfr")
    if node.get("elementType") == "concept"
  }
  children: dict[str, list[str]] = defaultdict(list)
  parent: dict[str, str] = {}
  identities: dict[str, list[tuple[str, float]]] = {}
  for arc in graph("packages/rs-acfr-calculations"):
    if arc.get("@type") != "rs:Association":
      continue
    total, term = _local(arc["from"]["@id"]), _local(arc["to"]["@id"])
    if arc["role"].endswith(("/calculation/net-position", "/calculation/activities")):
      children[total].append(term)
      parent[term] = total
    else:
      identities.setdefault(total, []).append((term, arc["weight"]))
  order: list[str] = []
  depth: dict[str, int] = {}
  for arc in graph("packages/rs-acfr-presentation"):
    if arc.get("@type") == "rs:Association" and "/presentation/" in arc["role"]:
      name = _local(arc["to"]["@id"])
      order.append(name)
      depth[name] = depth.get(_local(arc["from"]["@id"]), -1) + 1
  for name in elements:
    if name not in depth:
      order.append(name)
      depth[name] = 0
  part_of = {
    _local(node["@id"]): _local(node["skos:broadMatch"][0]["@id"])
    for node in graph("bridges/gasb-to-rs-acfr")
  }
  return Framework(elements, order, depth, dict(children), parent, identities, part_of)


@dataclass
class RollUp:
  """One report, one column."""

  value: dict[str, float] = field(default_factory=dict)
  derived: set[str] = field(default_factory=set)
  # element -> the stated value less the sum of its parts
  differences: dict[str, float] = field(default_factory=dict)
  unmapped: list[str] = field(default_factory=list)  # lines no element holds
  coarse: list[str] = field(default_factory=list)  # own lines placed at a total
  # elements left blank because lines that may belong to them are not placed
  withheld: list[str] = field(default_factory=list)
  other_axes: int = 0  # facts on an axis the roll-up does not read
  # GASB lines the tree leaves out on purpose: gross amounts, allowances,
  # accumulated depreciation, and totals across two sections
  left_out: list[str] = field(default_factory=list)
  # element -> what the lines placed in it add to, and those lines
  placed_in: dict[str, tuple[float, list[str]]] = field(default_factory=dict)
  decimals: int = 0
  unit_id: str | None = None


class Report:
  """A holon's facts for the report date, with the report's own calculations."""

  def __init__(self, model: XbrlModel, framework: Framework):
    self.model = model
    self.framework = framework
    self.date = model.filing.report_date or max(
      period.end for period in model.periods if period.end
    )
    spans = [p for p in model.periods if p.period_type == "duration"]
    current = [p for p in spans if p.end == self.date]
    # the fiscal period: the longest one that ends on the report date
    fiscal = min(current, key=lambda p: p.start or self.date, default=None)
    self.duration_id = fiscal.id if fiscal else None
    self.instant_id = next(
      (
        p.id for p in model.periods if p.period_type == "instant" and p.end == self.date
      ),
      None,
    )
    self.period_ids = {self.duration_id, self.instant_id} - {None}
    # the report's own calculations: child -> [(parent, weight)]
    self.parents: dict[str, list[tuple[str, float]]] = defaultdict(list)
    self.kids: dict[str, list[str]] = defaultdict(list)
    for network in model.networks:
      if network.kind != "calculation":
        continue
      for arc in network.arcs:
        self.parents[arc.to_qname].append((arc.from_qname, arc.weight or 1.0))
        self.kids[arc.from_qname].append(arc.to_qname)

  def columns(self) -> list[str]:
    stated = {
      _local(dim.member_qname or "")
      for fact in self.model.facts
      for dim in fact.dims
      if _local(dim.axis_qname) == ENTITY_AXIS
    }
    return [key for key, member in COLUMNS.items() if member in stated]

  def direct(self, qname: str) -> tuple[str, bool] | None:
    """(element, the line is the element) from the concept's own name."""
    concept = self.model.concepts.get(qname)
    name = _local(qname)
    if concept is None:
      return None
    is_ours = _same_namespace(concept.namespace, NS)
    is_gasb = _same_namespace(concept.namespace, GASB_NS)
    if (is_ours or is_gasb) and name in self.framework.elements:
      return name, True
    if is_gasb and name in self.framework.part_of:
      return self.framework.part_of[name], False
    return None

  def placed(self, qname: str) -> tuple[str, float] | None:
    """The element a line is a part of, and the sign it adds with: from the
    bridge, or from the nearest total the report's own calculations put it
    under. Of several totals, the lowest in the tree."""
    direct = self.direct(qname)
    if direct:
      return direct[0], 1.0
    found: list[tuple[str, float]] = []
    seen: set[str] = set()
    frontier = [(qname, 1.0)]
    while frontier:
      node, sign = frontier.pop()
      for total, weight in self.parents.get(node, []):
        if total in seen:
          continue
        seen.add(total)
        above = self.direct(total)
        if above:
          found.append((above[0], sign * weight))
        else:
          frontier.append((total, sign * weight))
    if not found:
      return None
    return max(found, key=lambda item: self.framework.depth.get(item[0], 0))

  def roll_up(self, column: str) -> RollUp:
    framework, result = self.framework, RollUp()
    member = COLUMNS[column]
    lines: dict[str, float] = {}  # concept -> value, for plain lines
    stated: dict[str, float] = {}
    parts: dict[str, float] = defaultdict(float)
    has_parts: set[str] = set()
    counted: dict[str, int] = defaultdict(int)  # lines added into each element
    names: dict[str, list[str]] = defaultdict(list)
    decimals: list[int] = []
    loose_periods: set[str] = set()  # statements with a line no element holds
    coarse_at: set[str] = set()  # totals an own line was placed at directly

    def unmapped(qname: str) -> None:
      result.unmapped.append(qname)
      concept = self.model.concepts.get(qname)
      if concept is not None and concept.period_type:
        loose_periods.add(concept.period_type)

    for fact in self.model.facts:
      if fact.period_id not in self.period_ids or fact.numeric_value is None:
        continue
      dims = {_local(d.axis_qname): d for d in fact.dims}
      entity = dims.pop(ENTITY_AXIS, None)
      if entity is None or _local(entity.member_qname or "") != member:
        continue
      basis = dims.pop(BASIS_AXIS, None)
      if basis is not None and _local(basis.member_qname or "") != ACCRUAL:
        continue
      custom = dims.pop(CUSTOM_LINE_AXIS, None)
      revenue_type = dims.pop(REVENUE_TYPE_AXIS, None)
      if dims:
        result.other_axes += 1
        continue
      result.unit_id = result.unit_id or fact.unit_id
      if fact.decimals and fact.decimals.lstrip("-").isdigit():
        decimals.append(int(fact.decimals))
      if revenue_type is not None:
        element = REVENUE_TYPES.get(_local(revenue_type.member_qname or ""))
        if element:
          stated[element] = fact.numeric_value
        continue
      if custom is not None:
        # a government's own line on GASB's custom-line concept: always a part
        place = self.placed(fact.concept_qname)
        if place:
          parts[place[0]] += place[1] * fact.numeric_value
          has_parts.add(place[0])
          counted[place[0]] += 1
          names[place[0]].append(fact.concept_qname)
        else:
          unmapped(fact.concept_qname)
        continue
      concept = self.model.concepts.get(fact.concept_qname)
      if (
        concept is not None
        and _same_namespace(concept.namespace, GASB_NS)
        and bridge_target(concept.name) == ""
      ):
        result.left_out.append(fact.concept_qname)
        continue
      lines[fact.concept_qname] = fact.numeric_value
    result.decimals = min(decimals, default=0)

    def resolves(qname: str) -> bool:
      return self.placed(qname) is not None

    covered: set[str] = set()

    def cover(qname: str) -> None:
      for kid in self.kids.get(qname, []):
        if kid not in covered:
          covered.add(kid)
          cover(kid)

    # A line that is not an element but totals other printed lines is one of
    # two things. If every line beneath it finds an element, it is skipped and
    # they are counted, which keeps the detail. If not, it is counted and they
    # are not, so nothing is counted twice.
    for qname in lines:
      direct = self.direct(qname)
      if direct and direct[1]:
        continue
      beneath = [kid for kid in self.kids.get(qname, []) if kid in lines]
      if beneath and not all(resolves(kid) for kid in beneath):
        cover(qname)
    for qname, value in lines.items():
      direct = self.direct(qname)
      if direct and direct[1]:
        stated[direct[0]] = value
        continue
      if qname in covered:
        continue
      beneath = [kid for kid in self.kids.get(qname, []) if kid in lines]
      if beneath and all(resolves(kid) for kid in beneath):
        continue
      place = self.placed(qname)
      if place is None:
        unmapped(qname)
        continue
      element, sign = place
      parts[element] += sign * value
      has_parts.add(element)
      counted[element] += 1
      names[element].append(qname)
      if direct is None and framework.children.get(element):
        result.coarse.append(f"{qname} -> {element}")
        coarse_at.add(element)

    # A page that rounds each cell on its own misses a total by up to half a
    # unit for each line added, so the allowance grows with the lines.
    unit = 10 ** (-result.decimals)
    shown: dict[str, float | None] = {}
    adds: dict[str, float | None] = {}

    def uncertain(element: str) -> bool:
      """Whether a line that may belong to this element is not placed in it:
      a line of its statement that no element holds, or an own line placed at
      a total above it. Its parts are then not known to be all of it."""
      if framework.elements[element]["periodType"] in loose_periods:
        return True
      above = framework.parent.get(element)
      while above:
        if above in coarse_at:
          return True
        above = framework.parent.get(above)
      return False

    def amount(element: str) -> float | None:
      """What the element adds to the total above it: its stated value, else
      the sum of what the report places in and adds it."""
      if element in adds:
        return adds[element]
      below = [amount(kid) for kid in framework.children.get(element, [])]
      known = [v for v in below if v is not None]
      has_below = element in has_parts or bool(known)
      total = parts.get(element, 0.0) + sum(known)
      count = counted.get(element, 0) + len(known)
      if element in stated:
        adds[element] = shown[element] = stated[element]
        if (
          has_below
          and not uncertain(element)
          and abs(stated[element] - total) > unit * max(2.5, 0.5 * (count + 1))
        ):
          result.differences[element] = stated[element] - total
          below_names = [
            framework.label(kid)
            for kid in framework.children.get(element, [])
            if adds.get(kid) is not None
          ]
          result.placed_in[element] = (
            total,
            sorted(set(names.get(element, []))) + below_names,
          )
      elif has_below:
        adds[element] = total
        if uncertain(element):
          shown[element] = None
          result.withheld.append(element)
        else:
          shown[element] = total
          result.derived.add(element)
      else:
        adds[element] = shown[element] = None
      return adds[element]

    for element in framework.order:
      amount(element)
    # a total the tree did not reach, reached a second way
    for total, terms in framework.identities.items():
      if shown.get(total) is not None:
        continue
      have = [(shown.get(term), weight) for term, weight in terms]
      plus = [v for v, w in have if v is not None and w > 0]
      minus = [v for v, w in have if v is not None and w < 0]
      mixed = any(w < 0 for _, w in terms)
      if plus and (minus or not mixed):
        shown[total] = sum(plus) - sum(minus)
        result.derived.add(total)
    result.value = {name: v for name, v in shown.items() if v is not None}
    result.unmapped = sorted(set(result.unmapped))
    result.coarse = sorted(set(result.coarse))
    return result

  def with_derived(self) -> tuple[XbrlModel, int]:
    """The report again, with every derived subtotal added as a fact of its
    rs-acfr element, marked derived, in each column the report states."""
    model = self.model.model_copy(deep=True)
    framework = self.framework
    template = next(
      (
        fact
        for fact in model.facts
        if {ENTITY_AXIS, BASIS_AXIS} <= {_local(d.axis_qname) for d in fact.dims}
      ),
      None,
    )
    if template is None:
      return model, 0
    added: list[str] = []
    for column in self.columns():
      result = self.roll_up(column)
      for element in framework.order:
        if element not in result.derived:
          continue
        node = framework.elements[element]
        instant = node["periodType"] == "instant"
        period_id = self.instant_id if instant else self.duration_id
        if period_id is None:
          continue
        qname = f"rs-acfr:{element}"
        if qname not in model.concepts:
          label = framework.label(element)
          model.concepts[qname] = Concept(
            qname=qname,
            namespace=NS,
            name=element,
            period_type=node["periodType"],
            balance=node.get("balance"),
            is_numeric=True,
            item_type="monetaryItemType",
            nillable=True,
            pref_label=label,
            labels=[Label(value=label, role=LABEL_ROLE, language="en")],
          )
        dims = [
          dim.model_copy(
            update={"member_qname": _qualified(dim.member_qname, COLUMNS[column])}
          )
          if _local(dim.axis_qname) == ENTITY_AXIS
          else dim.model_copy()
          for dim in template.dims
          if _local(dim.axis_qname) in {ENTITY_AXIS, BASIS_AXIS}
        ]
        amount = round(result.value[element], max(result.decimals, 0) + 2)
        text = f"{amount:.2f}".rstrip("0").rstrip(".")
        key = f"{model.filing.accession}|{qname}|{period_id}|{column}"
        model.facts.append(
          XbrlFact(
            id="f-" + hashlib.sha256(key.encode()).hexdigest()[:24],
            concept_qname=qname,
            period_id=period_id,
            unit_id=result.unit_id or template.unit_id,
            entity_cik=template.entity_cik,
            entity_scheme=template.entity_scheme,
            entity_identifier=template.entity_identifier,
            dims=dims,
            value_str=text,
            numeric_value=float(text),
            decimals=str(result.decimals),
            value_kind="numeric",
            provenance=FactProvenance(
              source=ROLE + "derived",
              kind="derived",
              attributed_to="rs-acfr roll-up",
            ),
          )
        )
        added.append(element)
    if added:
      present = [name for name in framework.order if name in set(added)]
      head = "rs-acfr:DerivedSubtotalsAbstract"
      model.concepts[head] = Concept(
        qname=head,
        namespace=NS,
        name="DerivedSubtotalsAbstract",
        period_type="duration",
        is_abstract=True,
        item_type="stringItemType",
        nillable=True,
        pref_label="Subtotals derived from the report's lines [Abstract]",
        labels=[
          Label(
            value="Subtotals derived from the report's lines [Abstract]",
            role=LABEL_ROLE,
            language="en",
          )
        ],
      )
      model.networks.append(
        Network(
          role_uri=ROLE + "derived",
          definition="rs-acfr: subtotals derived from the report's lines",
          kind="presentation",
          arcs=[
            Arc(
              from_qname=head,
              to_qname=f"rs-acfr:{name}",
              arcrole=PARENT_CHILD,
              order=float(n),
              is_root=True,
            )
            for n, name in enumerate(present, start=1)
          ],
        )
      )
      spaces = model.filing.taxonomy_namespaces
      if not any(_same_namespace(space, NS) for space in spaces):
        spaces.append(NS)
    return model, len(added)


def _qualified(like: str | None, local: str) -> str:
  """``local`` under the prefix ``like`` is written with."""
  prefix = (like or "gasb:x").split(":", 1)[0]
  return f"{prefix}:{local}"


def table(
  framework: Framework, names: list[str], results: list[RollUp], scale: float
) -> str:
  """One row per element, one column per report. ``*`` marks a derived value."""
  rows = [
    "| Element | " + " | ".join(names) + " |",
    "|---|" + "---:|" * len(names),
  ]
  for element in framework.order:
    if not any(element in result.value for result in results):
      continue
    cells = []
    for result in results:
      if element not in result.value:
        cells.append("")
        continue
      mark = "*" if element in result.derived else ""
      cells.append(f"{result.value[element] / scale:,.0f}{mark}")
    indent = "&nbsp;&nbsp;" * framework.depth[element]
    rows.append(f"| {indent}{framework.label(element)} | " + " | ".join(cells) + " |")
  return "\n".join(rows)


def main() -> None:
  parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
  parser.add_argument("holons", nargs="+", type=Path)
  parser.add_argument("--column", choices=list(COLUMNS), default="primary")
  parser.add_argument("--scale", type=float, default=1e6, help="divide by (1e6)")
  parser.add_argument("--write", action="store_true", help="save with derived facts")
  parser.add_argument("--out-dir", type=Path, default=None)
  args = parser.parse_args()

  framework = load_framework()
  names: list[str] = []
  results: list[RollUp] = []
  notes: list[str] = []
  for path in args.holons:
    model = from_holon_json(path.read_text(encoding="utf-8"))
    report = Report(model, framework)
    name = model.entity.name or model.filing.accession or path.stem
    if args.column not in report.columns():
      notes.append(f"{name}: no {args.column} column")
      continue
    result = report.roll_up(args.column)
    names.append(name)
    results.append(result)
    notes.append(
      f"{name}: {len(result.value)} of {len(framework.order)} elements have a value, "
      f"{len(result.derived)} derived."
    )
    for element, gap in result.differences.items():
      total, lines = result.placed_in[element]
      notes.append(
        f"  stated {framework.label(element)!r} is "
        f"{result.value[element] / args.scale:,.1f}; what is placed in it adds to "
        f"{total / args.scale:,.1f}, a difference of {gap / args.scale:,.1f} "
        f"({', '.join(lines[:8])}{', ...' if len(lines) > 8 else ''})"
      )
    if result.unmapped:
      notes.append("  no element holds: " + ", ".join(result.unmapped))
    if result.coarse:
      notes.append("  placed at a total, not a group: " + ", ".join(result.coarse))
    if result.withheld:
      notes.append(
        "  left blank, because lines that may belong to them are not placed: "
        + ", ".join(framework.label(name) for name in result.withheld)
      )
    if result.left_out:
      notes.append(
        "  left out on purpose (gross, allowance or a total across sections): "
        + ", ".join(sorted(set(result.left_out)))
      )
    if result.other_axes:
      notes.append(
        f"  {result.other_axes} values by function were not read "
        "(the roll-up does not use the function axis yet)"
      )
    if args.write:
      out_dir = args.out_dir or path.parent
      out_dir.mkdir(parents=True, exist_ok=True)
      updated, count = report.with_derived()
      stem = path.name.removesuffix(".holon.jsonld")
      target = out_dir / f"{stem}.rs-acfr.holon.jsonld"
      target.write_text(to_holon(updated), encoding="utf-8")
      notes.append(f"  wrote {target} with {count} derived facts")
  print(
    f"rs-acfr, {args.column} column, divided by {args.scale:,.0f}. "
    "`*` = derived from the report's lines; blank = not available.\n"
  )
  print(table(framework, names, results, args.scale))
  print()
  print("\n".join(notes))


if __name__ == "__main__":
  main()
