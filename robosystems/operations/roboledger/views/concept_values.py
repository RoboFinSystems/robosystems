"""Answers a plain concept (``revenue``) on a shared repository.

A concept is read from the standardized rows first, which hold every US GAAP
filer's line whatever tag it used, and from the curated tag table where a filer
has no standardized value. Pure functions over the rows ``fact_query`` reads.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date, timedelta
from typing import Any

from robosystems.operations.roboledger.views.fact_dedup import precision_rank

# A standardized row, and a metric computed from standardized rows: the
# library's catalog and the package tried on public filers beside it.
STANDARDIZED_PREFIXES = ("rs-gaap:", "rs-metric:", "rs-filer-metric:")
STANDARDIZED, FILED = "standardized", "filed"

# How near, in days, a standardized value of the same kind must end for a filed
# one to be left out. Between two fiscal year ends a filer can tag trailing
# twelve months, which is not a year that was missed.
_NEAR_DAYS = {"annual": 300, "nine_months": 300, "semi_annual": 300}
_NEAR_DAYS_DEFAULT = 60

# From the end of a labelled fiscal period to the end of its year.
_DAYS_LEFT = {"Q1": 273, "Q2": 182, "Q3": 91, "Q4": 0, "FY": 0}
# A period of the year ends less than this before the year does, and no more
# than the rounding of a 52-week year after it.
_YEAR_DAYS, _ROUNDING = 350, 15


class UnknownConceptError(ValueError):
  """A concept the table does not have."""

  def __init__(
    self,
    unknown: list[str],
    known: Iterable[str],
    closest: dict[str, list[str]] | None = None,
  ) -> None:
    named = [
      f"{name} (closest: {', '.join(closest[name])})"
      if closest and closest.get(name)
      else name
      for name in unknown
    ]
    super().__init__(
      f"Unknown canonical_concepts: {'; '.join(named)}. The concepts are: "
      f"{', '.join(sorted(known))}. For any other line, pass its qname in elements."
    )


def check_concepts(concepts: list[str]) -> None:
  from robosystems.adapters.sec.taxonomy import concept_tags

  known = concept_tags()
  if unknown := [concept for concept in concepts if concept not in known]:
    raise UnknownConceptError(unknown, known)


def rows_of(concepts: list[str]) -> list[str]:
  """The standardized rows the concepts are read from."""
  from robosystems.adapters.sec.taxonomy.standardized_rows import STANDARDIZED_ROWS

  return [
    row
    for concept in concepts
    if concept in STANDARDIZED_ROWS
    for row in STANDARDIZED_ROWS[concept].rows
  ]


def tags_of(concepts: list[str]) -> dict[str, str]:
  """The filed qnames that report the concepts → the concept each reports."""
  from robosystems.adapters.sec.taxonomy import concept_tags

  tags = concept_tags()
  return {qname: concept for concept in concepts for qname in tags[concept]}


def _entity(row: dict[str, Any]) -> str:
  return row.get("entity_ticker") or row.get("entity_name") or ""


def _kind(row: dict[str, Any]) -> str:
  if row.get("period_type") == "instant":
    return "instant"
  return row.get("duration_type") or ""


def _added(rows: list[dict[str, Any]]) -> dict[str, Any]:
  """One value out of separate lines of a statement."""
  names = [row["element_id"] for row in rows]
  statuses = {row.get("check_status") for row in rows}
  return {
    **rows[0],
    # No one element holds this value, so it is not given one's name.
    "element_id": " + ".join(names),
    "element_name": " + ".join(str(row.get("element_name") or "") for row in rows),
    "value": sum(row["value"] for row in rows),
    "decimals": None,
    "rows_added": names,
    "basis": "; ".join(dict.fromkeys(row["basis"] for row in rows if row.get("basis")))
    or None,
    "check_status": statuses.pop() if len(statuses) == 1 else None,
    "fact_ids": [row["fact_id"] for row in rows if row.get("fact_id")],
  }


def standardized_values(
  concepts: list[str], rows: list[dict[str, Any]]
) -> list[dict[str, Any]]:
  """One value per concept, filer, period and unit, off the standardized rows."""
  from robosystems.adapters.sec.taxonomy.standardized_rows import STANDARDIZED_ROWS

  # (filer, start, end, unit) → (statement, row) → the fact that stands.
  held: dict[tuple, dict[tuple[str, str], dict[str, Any]]] = {}

  def rank(row: dict[str, Any]) -> tuple:
    return (row.get("reading_rank", (0, 0)), precision_rank(row.get("decimals")))

  for row in rows:
    if row.get("value") is None:
      continue
    period = (_entity(row), row.get("period_start"), row.get("period_end"))
    facts = held.setdefault((*period, row.get("unit") or ""), {})
    place = (str(row.get("statement")), row["element_id"])
    if place not in facts or rank(row) > rank(facts[place]):
      facts[place] = row

  values = []
  for concept in concepts:
    source = STANDARDIZED_ROWS.get(concept)
    if source is None:
      continue
    for facts in held.values():
      found = next(
        (
          lines
          for choice in source.choices
          for statement in source.statements
          if (
            lines := [
              facts[(statement, name)] for name in choice if (statement, name) in facts
            ]
          )
        ),
        None,
      )
      if found:
        value = _added(found) if len(found) > 1 else dict(found[0])
        values.append({**value, "concept": concept})
  return values


def unanswered(
  concepts: list[str],
  values: list[dict[str, Any]],
  *,
  filers: int,
  periods: list[str] | None,
  one_period: bool,
) -> list[str]:
  """The concepts the filed tags may still have a value for.

  Only a call that names its periods, or asks for one fiscal period
  (``one_period``), can be known to be complete. In any other a filing older
  than the standardized statements, or one that was not standardized, may add
  a period.
  """
  if not one_period and not periods:
    return concepts
  answered: dict[str, set[tuple[str, str]]] = {}
  for value in values:
    end = "" if one_period else str(value.get("period_end"))
    answered.setdefault(value["concept"], set()).add((_entity(value), end))
  needed = filers * (1 if one_period else len(set(periods or [])))
  return [c for c in concepts if len(answered.get(c, ())) < needed]


def _end(row: dict[str, Any]) -> date:
  return date.fromisoformat(str(row["period_end"])[:10])


def _year_ends(
  values: list[dict[str, Any]], rows: list[dict[str, Any]]
) -> dict[str, date]:
  """The day each filer's fiscal year asked for ends on.

  Off a standardized value's own label, since a filer can give the year another
  name. Values read by filing carry none; there both sources go by the filer's
  name for the year, so it is the latest period either has.
  """
  labelled: dict[str, date] = {}
  latest: dict[str, date] = {}
  for row in [*values, *rows]:
    if not row.get("period_end"):
      continue
    entity, end = _entity(row), _end(row)
    latest[entity] = max(end, latest.get(entity, end))
    left = _DAYS_LEFT.get(row.get("fiscal_period") or "")
    if left is not None:
      labelled.setdefault(entity, end + timedelta(days=left))
  return {**latest, **labelled}


def filed_values(
  rows: list[dict[str, Any]],
  tags: dict[str, str],
  values: list[dict[str, Any]],
  *,
  fiscal: bool,
) -> list[dict[str, Any]]:
  """The filed facts that answer where no standardized value does.

  A filed fact is kept where no standardized value of the same kind ends near
  it: an older year, or a statement that was not standardized. With a fiscal
  filter it must also be of the year asked for, since a filing's prior-year
  columns come back beside it; a filer with no standardized value at all keeps
  them, as a filed element does.
  """
  ends: dict[tuple[str, str, str], list[date]] = {}
  answered: set[tuple[str, str]] = set()
  for value in values:
    answered.add((value["concept"], _entity(value)))
    if value.get("period_end"):
      ends.setdefault((value["concept"], _entity(value), _kind(value)), []).append(
        _end(value)
      )
  rows = [row for row in rows if row["element_id"] in tags]
  year_ends = _year_ends(values, rows) if fiscal else {}

  kept = []
  for row in rows:
    concept, entity = tags[row["element_id"]], _entity(row)
    if (concept, entity) in answered and row.get("period_end"):
      end = _end(row)
      within = _NEAR_DAYS.get(_kind(row), _NEAR_DAYS_DEFAULT)
      near = ends.get((concept, entity, _kind(row)), ())
      if any(abs((end - other).days) < within for other in near):
        continue
      if fiscal and not (-_ROUNDING < (year_ends[entity] - end).days < _YEAR_DAYS):
        continue
    kept.append({**row, "concept": concept})
  return kept


def filed_tags(
  fact_ids: list[str], sources: dict[str, list[tuple[str, str]]]
) -> tuple[list[str], set[str]]:
  """The filer's own tags behind some standardized facts, and the rows the
  walk could not go past. ``sources`` is fact → (source fact, its qname)."""
  tags: dict[str, None] = {}
  stopped: set[str] = set()
  seen = set(fact_ids)
  waiting = list(fact_ids)
  while waiting:
    for source_id, qname in sources.get(waiting.pop(0), ()):
      if not qname.startswith(STANDARDIZED_PREFIXES):
        tags.setdefault(qname, None)
      elif source_id not in sources:
        stopped.add(qname)
      elif source_id not in seen:
        seen.add(source_id)
        waiting.append(source_id)
  return list(tags), stopped


def source_note(facts: list[dict[str, Any]]) -> str | None:
  """Said once when a concept's values come from both sources."""
  sources = {fact.get("source") for fact in facts if fact.get("concept")}
  if sources != {STANDARDIZED, FILED}:
    return None
  return (
    "Some values are standardized and some are the figure as the company tagged "
    "it (`source: filed`), where it has no standardized value. A filed value can "
    "cover more or less than the standardized row, and a company can tag two "
    "elements of one concept, so read element_id before comparing."
  )
