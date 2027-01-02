"""The work a received report costs, done once in a process of its own.

A report is read, converted and laid out here before the caller's process
does any of it, so a report that costs more than one report may is refused
without the caller having paid for it. ``report_budget`` runs this file as a
script; ``report_import`` uses the same functions on the report that passed,
so what was measured is what is then done. The refusal a report meets is
defined here for the same reason: either side can raise it.

Imports the standard library and xbrlkit only. Run as a script it never
loads the rest of the platform, which is what keeps it quick to start.
"""

from __future__ import annotations

import json
import sys
from dataclasses import dataclass
from typing import Any

from xbrlkit.author import AuthoringError, ReportRows, build_report
from xbrlkit.check import check_report, precision
from xbrlkit.deserialize import TaviError, from_holon_report, from_tavi_report
from xbrlkit.deserialize.holon import HolonError
from xbrlkit.information_block import InformationBlock, fact_membership, plan_blocks
from xbrlkit.model import XbrlFact, XbrlModel
from xbrlkit.serialize import to_holon

MAX_HOLON_BYTES = 25 * 1024 * 1024
# Everything a report writes: a row for each value on each section that
# presents it, each breakdown value, each relationship and each concept. A
# large annual filing is under a fifth of this.
MAX_REPORT_ROWS = 100_000

# The exit status that says the report ran out of memory here.
OUT_OF_MEMORY = 3


class ReportImportRefusedError(Exception):
  """The file was not loaded. ``problems`` says why, one entry per reason."""

  def __init__(self, problems: list[dict[str, Any]]) -> None:
    self.problems = problems
    first = problems[0]["message"] if problems else "no reason given"
    more = f" (and {len(problems) - 1} more)" if len(problems) > 1 else ""
    super().__init__(f"The report was not imported: {first}{more}")


def _refuse(code: str, message: str) -> ReportImportRefusedError:
  return ReportImportRefusedError([{"code": code, "message": message}])


class HolonContextError(ValueError):
  """A holon that uses a context its own text does not carry."""


def require_inline_context(holon_text: str) -> None:
  """Raise unless every context the holon uses is written in the file.

  A holon is read from its own text and nothing else, whichever reader takes
  it. So a context is an object in the file (or a list of them): never a name
  for one kept elsewhere, and never one that imports another. That holds at
  every depth, since a node or a term can carry a context of its own. The
  import door checks it, and so does everything that writes from a stored
  holon, since a file stored before this rule is read the same way.
  """
  try:
    document = json.loads(holon_text)
  except ValueError as exc:
    raise HolonContextError("it is not JSON") from exc
  pending: list[Any] = [document]
  while pending:
    node = pending.pop()
    if isinstance(node, dict):
      for key, value in node.items():
        if key == "@import" or (key == "@context" and not _is_inline(value)):
          raise HolonContextError(
            "it names a context it does not carry; a holon holds its context "
            "in the file"
          )
        pending.append(value)
    elif isinstance(node, list):
      pending.extend(node)


def _is_inline(context: Any) -> bool:
  if context is None or isinstance(context, dict):
    return True
  return isinstance(context, list) and all(
    item is None or isinstance(item, dict) for item in context
  )


def read_holon(holon_text: str) -> XbrlModel:
  """Parse a holon. Raises ``ReportImportRefusedError`` for one that is too large,
  unreadable, or that cites what it does not define."""
  if len(holon_text.encode("utf-8")) > MAX_HOLON_BYTES:
    raise _refuse(
      "too_large", f"The file is larger than {MAX_HOLON_BYTES // (1024 * 1024)} MB."
    )
  # Checked before anything reads the file. It is a second pass over the JSON,
  # linear in a file already held to MAX_HOLON_BYTES.
  try:
    require_inline_context(holon_text)
  except HolonContextError as exc:
    raise _refuse("unreadable", f"The file is not a readable holon: {exc}.") from exc
  try:
    model, gaps = from_holon_report(holon_text)
  except HolonError as exc:
    raise _refuse("unreadable", f"The file is not a readable holon: {exc}") from exc
  if gaps.unresolved_references:
    raise _refuse(
      "facts_dropped",
      f"{gaps.unresolved_references} fact(s) in the file cite an element "
      "or a period it does not define.",
    )
  return model


def coordinate(fact: XbrlFact) -> tuple[Any, ...]:
  return (fact.concept_qname, fact.period_id, fact.unit_id, fact.language)


def one_per_coordinate(facts: list[XbrlFact]) -> list[XbrlFact]:
  """The fact the check kept for each concept, period and unit: the most
  precise. A report may state one value twice (a rounded figure on a summary
  page); loading both would have the reader add them."""
  best: dict[tuple[Any, ...], XbrlFact] = {}
  for fact in facts:
    key = coordinate(fact)
    current = best.get(key)
    if current is None or precision(fact.decimals) > precision(current.decimals):
      best[key] = fact
  return list(best.values())


def loadable(model: XbrlModel) -> list[XbrlFact]:
  """The totals that become rows: a value with no breakdown. A nil value
  states that nothing was disclosed."""
  return one_per_coordinate([f for f in model.facts if not f.dims and not f.is_nil])


def members(fact: XbrlFact) -> tuple[tuple[str, str], ...]:
  return tuple(
    sorted((d.axis_qname, d.member_qname or d.typed_value or "") for d in fact.dims)
  )


def breakdowns(model: XbrlModel) -> list[XbrlFact]:
  """The values that belong to a breakdown, one per coordinate: the same
  rule as the totals, with the members a fact names as part of where it is."""
  best: dict[tuple[Any, ...], XbrlFact] = {}
  for fact in model.facts:
    if not fact.dims or fact.is_nil:
      continue
    key = (*coordinate(fact), members(fact))
    current = best.get(key)
    if current is None or precision(fact.decimals) > precision(current.decimals):
      best[key] = fact
  return list(best.values())


@dataclass
class Sections:
  blocks: list[InformationBlock]
  # Role URI to its facts; the empty role holds facts no section presents.
  membership: dict[str, list[XbrlFact]]


def plan_sections(model: XbrlModel, totals: list[XbrlFact]) -> Sections:
  """Each fact in every section that presents it, as a report the ledger
  writes holds it: net income on three statements is a row on each.

  A file may state the value once per section; the loaded fact stands for
  every copy, so it goes wherever any of them was presented."""
  blocks = [b for b in plan_blocks(model) if b.renderable]
  by_role = fact_membership(model, blocks)
  loaded = {coordinate(f): f for f in totals}
  membership: dict[str, list[XbrlFact]] = {}
  placed: set[str] = set()
  for block in blocks:
    here: set[str] = set()
    for presented in by_role.get(block.role_uri, []):
      fact = None if presented.dims else loaded.get(coordinate(presented))
      if fact is not None and fact.id not in here:
        here.add(fact.id)
        membership.setdefault(block.role_uri, []).append(fact)
    placed |= here
  loose = [f for f in totals if f.id not in placed]
  if loose:
    membership[""] = loose
  # A section stated wholly in breakdowns has no total to hold, and is still
  # a section of the report: its lines and their order are what the report's
  # concepts mean here.
  kept = [
    b
    for b in blocks
    if b.role_uri in membership
    or any(f.dims and not f.is_nil for f in by_role.get(b.role_uri, []))
  ]
  return Sections(kept, membership)


def _holon_from_tavi(tavi_text: str, limits: dict[str, int]) -> tuple[str, int]:
  try:
    model, gaps = from_tavi_report(tavi_text)
  except TaviError as exc:
    raise _refuse("unreadable", f"Not a Tavi JSON file: {exc}") from exc
  if gaps.skipped_facts:
    raise _refuse(
      "unreadable",
      f"{gaps.skipped_facts} value(s) in the Tavi model name no concept "
      "or no readable period, so the report would not load whole.",
    )
  relationships = sum(len(network.arcs) for network in model.networks)
  if (
    len(model.facts) > limits["facts"]
    or len(model.concepts) > limits["concepts"]
    or relationships > limits["relationships"]
  ):
    raise _refuse(
      "too_large",
      f"The Tavi model holds {len(model.facts)} values, "
      f"{len(model.concepts)} concepts and {relationships} "
      f"relationships; a report takes at most {limits['facts']} "
      f"values, {limits['concepts']} concepts and "
      f"{limits['relationships']} relationships.",
    )
  return to_holon(model), len(model.facts)


def _holon_from_rows(rows: dict[str, Any]) -> tuple[str, int]:
  try:
    model = build_report(ReportRows.model_validate(rows))
  except AuthoringError as exc:
    raise ReportImportRefusedError(
      [{"code": "row", "message": problem} for problem in exc.problems]
    ) from exc
  except ValueError as exc:
    raise _refuse("row", str(exc)) from exc
  return to_holon(model), len(model.facts)


def rehearse(job: dict[str, Any]) -> dict[str, Any]:
  """Do everything the import will do to this report short of writing it.

  ``job`` carries one of ``holon`` (text), ``tavi`` (text, with ``limits``) or
  ``rows`` (a ``ReportRows`` as a dict), and ``check``: the options the import
  will check the report with, or None when it will not check it. Returns the
  holon when it was built here, the number of values it was built from, and
  the number of rows the import would write.
  """
  built: str | None = None
  facts: int | None = None
  if job.get("tavi") is not None:
    built, facts = _holon_from_tavi(job["tavi"], job["limits"])
  elif job.get("rows") is not None:
    built, facts = _holon_from_rows(job["rows"])
  if built is not None and len(built.encode("utf-8")) > MAX_HOLON_BYTES:
    raise _refuse(
      "too_large",
      f"The report is larger than {MAX_HOLON_BYTES // (1024 * 1024)} MB once built.",
    )
  model = read_holon(built if built is not None else job["holon"])
  check = job.get("check")
  if check is not None:
    check_report(
      model,
      dimensional=bool(check.get("dimensional")),
      sum_members=list(check.get("sum_members") or []) or False,
    )
  totals = loadable(model)
  sections = plan_sections(model, totals)
  dated = {p.id for p in model.periods if p.end is not None}
  return {
    "holon": built,
    "facts": facts,
    "rows": (
      sum(len(placed) for placed in sections.membership.values())
      + sum(1 for f in breakdowns(model) if f.period_id in dated)
      + sum(len(network.arcs) for network in model.networks)
      + len(model.concepts)
    ),
  }


def _cap_address_space(room: int) -> None:
  """Hold this process to ``room`` more bytes of address space than it has
  now, where the kernel enforces it. The caller watches the memory in use and
  stops the process well before this; this is what holds if it cannot."""
  if not sys.platform.startswith("linux"):
    return
  import resource

  with open("/proc/self/statm") as statm:
    pages = int(statm.read().split()[0])
  ceiling = pages * resource.getpagesize() + room
  resource.setrlimit(resource.RLIMIT_AS, (ceiling, ceiling))


def main() -> int:
  try:
    job = json.loads(sys.stdin.buffer.read())
    _cap_address_space(int(job["address_space"]))
    try:
      result = rehearse(job)
    except ReportImportRefusedError as exc:
      result = {"refused": exc.problems}
    except RecursionError:
      result = {
        "refused": [
          {"code": "unreadable", "message": "The file nests too deeply to read."}
        ]
      }
    # Written inside the same guard: running out of memory while writing the
    # answer is the report being too large, like running out before it.
    sys.stdout.write(json.dumps(result))
  except MemoryError:
    return OUT_OF_MEMORY
  return 0


if __name__ == "__main__":
  sys.exit(main())
