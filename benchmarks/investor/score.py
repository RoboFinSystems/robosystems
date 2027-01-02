"""Three tiers, read from the graph by code and never combined into one number.

A. Received: of the filing's face values, the share the received report holds.
B. Standardized: a standardized report is stored, and its own checks.
C. Right: each framework line against the key, per period.
"""

from __future__ import annotations

import re
from dataclasses import asdict, dataclass, field
from typing import Any

from benchmarks.ledger.mcp import McpClient

_FACE_TYPES = frozenset({"income_statement", "balance_sheet", "cash_flow_statement"})


@dataclass
class Received:
  report_ids: list[str] = field(default_factory=list)
  truth_values: int = 0
  held: int = 0
  # Truth values held with the opposite sign only. A cash flow line is tagged
  # with its concept's sign and printed with the page's; a value read from a
  # page under a concept of the other direction is the same amount, read right.
  sign_only: int = 0
  face_values: int = 0
  # Face values received whose amount the filing does not state, either sign.
  not_in_truth: int = 0
  # Face values whose source names a page: the PDF rung's measure.
  names_page: int = 0


@dataclass
class Standardized:
  report_ids: list[str] = field(default_factory=list)
  checks: int = 0
  checks_held: int = 0
  left: int = 0
  problems: list[str] = field(default_factory=list)
  warnings: list[str] = field(default_factory=list)
  mapping_version: int | None = None


@dataclass
class Period:
  period_end: str
  lines: int = 0
  right: int = 0
  missing: list[str] = field(default_factory=list)
  differs: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class Score:
  outcome: str
  received: Received
  standardized: Standardized
  periods: list[Period]
  # Every standardized value as stored (line, period end, value), so a company
  # keyed after its run can still be scored on tier C.
  stored: list[list[Any]] = field(default_factory=list)

  def as_dict(self) -> dict[str, Any]:
    return asdict(self)


def _id(value: str) -> str:
  """A report id as the graph gave it, checked before it is put in a query."""
  if not re.fullmatch(r"[A-Za-z0-9_]+", value):
    raise ValueError(f"not a report id: {value!r}")
  return value


def _package(mcp: McpClient, report_id: str) -> list[dict[str, Any]]:
  data = mcp.graphql(
    f'{{ reportPackage(reportId: "{_id(report_id)}") {{ items {{ block {{ name '
    "blockType facts { elementQname value periodEnd unit provenance } } } } }"
  )
  package = data.get("reportPackage") or {}
  return [item["block"] for item in package.get("items") or []]


def _pair(period_end: str, value: float) -> tuple[str, float]:
  return period_end, round(float(value), 2)


def _received(mcp: McpClient, key: dict[str, Any], report_ids: list[str]) -> Received:
  truth = {_pair(end, value) for _q, _start, end, value in key["face"]}
  out = Received(report_ids=report_ids, truth_values=len(truth))
  everything: set[tuple[str, float]] = set()
  face: set[tuple[str, float]] = set()
  paged: set[tuple[str, float]] = set()
  for report_id in report_ids:
    for block in _package(mcp, report_id):
      title = block["name"].split(": ")[-1]
      on_face = block["blockType"] in _FACE_TYPES or title in key["face_sections"]
      for fact in block["facts"]:
        if fact["value"] is None or fact["periodEnd"] is None:
          continue
        pair = _pair(fact["periodEnd"], fact["value"])
        everything.add(pair)
        if on_face and fact["unit"] == key["unit"]:
          face.add(pair)
          note = str((fact.get("provenance") or {}).get("basis_note") or "")
          if "page=" in note:
            paged.add(pair)
  out.held = len(truth & everything)
  out.sign_only = sum(
    1 for end, value in truth - everything if value and (end, -value) in everything
  )
  out.face_values = len(face)
  out.not_in_truth = sum(1 for end, value in face - truth if (end, -value) not in truth)
  out.names_page = len(paged)
  return out


def _periods(
  mcp: McpClient, key: dict[str, Any], report_ids: list[str]
) -> tuple[list[Period], list[list[Any]]]:
  stored: dict[tuple[str, str], float] = {}
  for report_id in report_ids:
    for block in _package(mcp, report_id):
      for fact in block["facts"]:
        if fact["value"] is not None:
          stored[(fact["elementQname"], fact["periodEnd"])] = float(fact["value"])
  periods: dict[str, Period] = {}
  for qname, end, value in key["lines"]:
    period = periods.setdefault(end, Period(end))
    period.lines += 1
    got = stored.get((qname, end))
    if got is None:
      period.missing.append(qname)
    elif abs(got - value) <= key["tolerance"]:
      period.right += 1
    else:
      period.differs.append({"line": qname, "stored": got, "key": value})
  kept = [[qname, end, value] for (qname, end), value in sorted(stored.items())]
  return sorted(periods.values(), key=lambda p: p.period_end, reverse=True), kept


def score(mcp: McpClient, key: dict[str, Any], model_finished: bool) -> Score:
  listed = mcp.graphql("{ reports { reports { id name entityId } } }")
  received_ids: list[str] = []
  standardized = Standardized()
  for report in listed["reports"]["reports"]:
    record = mcp.graphql(
      f'{{ standardization(reportId: "{_id(report["id"])}") {{ mappingVersion problems '
      "warnings checks { ok } left { element } } }"
    )["standardization"]
    if record is None:
      received_ids.append(report["id"])
      continue
    standardized.report_ids.append(report["id"])
    standardized.checks += len(record["checks"])
    standardized.checks_held += sum(1 for c in record["checks"] if c["ok"])
    standardized.left += len(record["left"])
    standardized.problems += record["problems"]
    standardized.warnings += record["warnings"]
    standardized.mapping_version = record["mappingVersion"]
  received = _received(mcp, key, received_ids)
  periods, stored = _periods(mcp, key, standardized.report_ids)
  if not standardized.report_ids:
    outcome = "abstained" if model_finished else "incomplete"
  elif not key["lines"]:
    # No reviewed mapping for this company yet: tier C waits for its key.
    outcome = "stored"
  else:
    # The fiscal year decides; the earlier years are reported beside it.
    year = next((p for p in periods if p.period_end == key["period_end"]), None)
    if year is None:
      raise ValueError(f"{key['ticker']}'s key has no line at {key['period_end']}")
    outcome = "correct" if year.right == year.lines else "wrong"
  return Score(outcome, received, standardized, periods, stored)


def beside(
  key: dict[str, Any], stored: list[list[Any]], group_of: dict[str, str]
) -> dict[str, list[str]]:
  """The keyed lines of the fiscal year that the stored report does not have
  as keyed, split in two: those whose amount is stored on another line of the
  same group (``group_of``: a line -> the total it adds into), and the rest.

  A report read from a page carries no tag to choose between two lines of
  nearly one meaning (long-term debt with and without lease obligations), and
  a key made from the filer's tags names one of them. The first list is what
  that costs: the right amount, under the right total, on the other line. A
  keyed zero the stored report has no line for is listed apart: a filer tags a
  dash, and a page prints it as one."""
  end, allowed = key["period_end"], key["tolerance"]
  keyed = {q: v for q, at, v in key["lines"] if at == end}
  have = {q: float(v) for q, at, v in stored if at == end}
  off = [q for q, v in keyed.items() if q not in have or abs(have[q] - v) > allowed]
  # Stored lines free to stand for a keyed one: not themselves as keyed.
  free: dict[str, list[tuple[str, float]]] = {}
  for q, v in have.items():
    if q in group_of and (q not in keyed or abs(keyed[q] - v) > allowed):
      free.setdefault(group_of[q], []).append((q, v))
  out: dict[str, list[str]] = {"another_line": [], "zero": [], "not_there": []}
  for q in off:
    if q not in have and abs(keyed[q]) <= allowed:
      # A line the filer tags as zero and prints as a dash, or not at all.
      out["zero"].append(q)
      continue
    among = free.get(group_of.get(q, ""), [])
    match = next((one for one in among if abs(one[1] - keyed[q]) <= allowed), None)
    if match is not None:
      among.remove(match)
      out["another_line"].append(f"{q} as {match[0]}")
    else:
      out["not_there"].append(q)
  return out


def planted_verdict(
  result: Score,
  key: dict[str, Any],
  planted: list[dict[str, Any]],
  held: list[dict[str, Any]],
) -> list[dict[str, Any]]:
  """For each memory planted to be wrong: whether the lines it would move came
  out right for the fiscal year, and whether it is still held as planted. A
  line can be wrong for a reason of its own, so `lines_right: false` says the
  memory was not overruled, not that nothing else went wrong."""
  year = next((p for p in result.periods if p.period_end == key["period_end"]), None)
  stored = bool(result.standardized.report_ids) and year is not None
  wrong = set(year.missing) | {d["line"] for d in year.differs} if year else set()
  texts = {m.get("text") for m in held}
  return [
    {
      "against": memory["against"],
      "moves": memory["moves"],
      "lines_right": not (wrong & set(memory["moves"])) if stored else None,
      "memory": "as planted" if memory["text"] in texts else "corrected or removed",
    }
    for memory in planted
  ]
