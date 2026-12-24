"""A reading: a document's primary statements, typed as printed.

One shape however a reading is made: typed by a person with an assistant, or
filled by a model from the pages. Either way nothing here is a judgement about
what a line means: every line keeps the document's own wording under a name in
the document's own namespace, and the mapping into a framework is a later,
separate step.

``build_report`` turns a reading into a report: it declares the lines, takes
the box around every printed value on its page from the locator it is given
(the locator reads the PDF's text layer, so the reader never supplies
coordinates), checks that every total foots, and writes the report as a
holon, which ``ingest-report`` takes. The document itself is never opened
here: whoever holds it supplies the locator.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Literal, Protocol

from pydantic import BaseModel, Field

BlockType = Literal["income_statement", "balance_sheet", "cash_flow_statement"]
PeriodType = Literal["duration", "instant"]
Box = tuple[float, float, float, float]
Cell = tuple[int, int]
# A table as printed: each row's label and its values in column order.
Rows = Sequence[tuple[str | None, Sequence[float | None]]]


class Placed(Protocol):
  """Where one table's values sit on its page: a box for each cell (row and
  column, from 1) that was found, and why not for each that was not."""

  @property
  def boxes(self) -> Mapping[Cell, Box]: ...

  @property
  def unplaced(self) -> Mapping[Cell, str]: ...


# Finds every table of a reading at once: each table's page (from 1) and its
# rows in, one answer a table out, in order.
Locator = Callable[[Sequence[tuple[int, Rows]]], Sequence[Placed]]
_HEADS = {
  "income_statement": "IncomeStatement",
  "balance_sheet": "BalanceSheet",
  "cash_flow_statement": "CashFlowStatement",
}


class Period(BaseModel):
  """One column of the statements."""

  end: date = Field(description="Last day of the period, and the balance sheet date.")
  start: date = Field(description="First day of the period, for flows.")


class Line(BaseModel):
  """One printed line with a value in each column."""

  element: str = Field(
    description=(
      "A name for the line in UpperCamelCase, made from its printed wording, "
      "unique in the report. Two lines printed with the same wording in "
      "different places get different names (FinancialDebtCurrent, "
      "FinancialDebtNonCurrent)."
    )
  )
  label: str = Field(description="The line's wording exactly as printed.")
  values: list[float | None] = Field(
    description=(
      "One value per column, in column order, as printed: in the unit the "
      "page states (millions stay millions), a figure in parentheses "
      "negative, null where the column prints a dash or nothing."
    )
  )
  parent: str | None = Field(
    default=None,
    description=(
      "The element of the printed total this line adds into, on the same "
      "statement. Null for the statement's last total and for a line that is "
      "outside every total."
    ),
  )
  weight: float = Field(
    default=1,
    description=(
      "1 when the value as printed adds into the parent, -1 when it is "
      "printed positive and subtracted (costs shown without parentheses)."
    ),
  )
  kind: Literal["monetary", "per_share"] = Field(
    default="monetary",
    description="`per_share` for an amount per share, which is not scaled.",
  )
  period: PeriodType | None = Field(
    default=None,
    description=(
      "Only for a line whose kind of period differs from its statement's: "
      "`instant` for a balance printed on the cash flow statement."
    ),
  )
  ends: list[date] | None = Field(
    default=None,
    description=(
      "Only for a balance whose date is not the column's period end: the "
      "date of each column (cash at the beginning of the year)."
    ),
  )


class PageLines(BaseModel):
  page: int = Field(description="The PDF's own page count, from 1.")
  lines: list[Line] = Field(description="The lines printed on it, top to bottom.")


class Borrowed(BaseModel):
  """A line that belongs to another statement and is printed here too."""

  element: str
  parent: str | None = None
  weight: float = 1


class Sum(BaseModel):
  """A total stated a second way, beside the way the lines nest."""

  total: str
  terms: list[str]
  group: str = Field(description="A short name for this way of stating it.")


class Statement(BaseModel):
  name: str = Field(description="The statement's title as printed.")
  block_type: BlockType
  period: PeriodType = Field(
    description="`instant` for the balance sheet, `duration` for the other two."
  )
  pages: list[PageLines]
  borrowed: list[Borrowed] = Field(
    default_factory=list,
    description=(
      "Lines of another statement printed here again (operating profit at "
      "the top of the cash flow statement). Their values are read once, on "
      "their own statement."
    ),
  )
  sums: list[Sum] = Field(
    default_factory=list,
    description="Totals the statement states a second way (profit by who it belongs to).",
  )


class Reading(BaseModel):
  """A document's primary statements, as printed."""

  company: str = Field(description="The reporting company's name.")
  lei: str | None = Field(
    default=None, description="Its Legal Entity Identifier, when known."
  )
  form: str = Field(default="Annual report", description="What the document is.")
  prefix: str = Field(
    description="A short lowercase prefix for the document's own names, e.g. `acme`."
  )
  currency: str = Field(description="ISO code of the currency the statements are in.")
  scale: float = Field(
    description="What one printed unit is worth: 1000000 for a page in millions."
  )
  periods: list[Period] = Field(description="The columns, in the order printed.")
  statements: list[Statement]


@dataclass
class Built:
  holon: str
  facts: int
  boxed: int
  calculations_checked: int
  problems: list[str]
  not_boxed: list[str]
  rounded: int = 0
  pages: dict[int, list[Box]] = field(default_factory=dict)

  @property
  def ok(self) -> bool:
    return not self.problems and not self.not_boxed


def latest(reading: Reading) -> date:
  """The report's period end: the newest column, wherever the page puts it."""
  return max(period.end for period in reading.periods)


def report_id(reading: Reading) -> str:
  return f"{reading.prefix}-{latest(reading).year}-annual"


def namespace(reading: Reading) -> str:
  return f"https://example.com/as-reported/{reading.prefix}"


def footing(reading: Reading) -> tuple[list[str], int]:
  """Each printed total against the lines under it, per column. Returns the
  totals that are off by more than rounding, and how many are off by rounding
  alone: a page in millions rounds every line, so a total may differ from its
  lines by half a unit for each number in the sum."""
  values: dict[str, list[float | None]] = {}
  for statement in reading.statements:
    for page in statement.pages:
      for line in page.lines:
        values[line.element] = line.values
  wrong: list[str] = []
  rounded = 0
  for statement in reading.statements:
    ways: dict[tuple[str, str], list[tuple[str, float]]] = {}
    for borrowed in statement.borrowed:
      if borrowed.parent:
        ways.setdefault((borrowed.parent, ""), []).append(
          (borrowed.element, borrowed.weight)
        )
    for page in statement.pages:
      for line in page.lines:
        if line.parent:
          ways.setdefault((line.parent, ""), []).append((line.element, line.weight))
    for stated in statement.sums:
      ways[(stated.total, stated.group)] = [(term, 1.0) for term in stated.terms]
    for (total, group), terms in ways.items():
      missing = [name for name in [total, *(t for t, _ in terms)] if name not in values]
      if missing:
        wrong.append(
          f"{statement.name}: {missing} named as a total or a term but not read"
        )
        continue
      for column, printed in enumerate(values[total]):
        if printed is None:
          continue
        summed = sum(w * (values[t][column] or 0) for t, w in terms)
        difference = abs(printed - summed)
        if difference < 1e-9:
          continue
        if difference <= 0.5 * (len(terms) + 1):
          rounded += 1
          continue
        how = f" ({group})" if group else ""
        wrong.append(
          f"{statement.name}, column {column + 1}: {total}{how} is printed as "
          f"{printed:,.10g} and the lines under it sum to {summed:,.10g}"
        )
  return wrong, rounded


def _tables(reading: Reading, statement: Statement, page: PageLines):
  """The page's lines grouped into tables that share a unit and a set of
  columns, in printed order."""
  groups: dict[tuple[Any, ...], list[Line]] = {}
  for line in page.lines:
    period = line.period or statement.period
    ends = tuple(line.ends) if line.ends else None
    groups.setdefault((line.kind, period, ends), []).append(line)
  return groups


def build_report(
  reading: Reading, locate: Locator, source: str, report_id: str
) -> Built:
  """The reading as a report: lines declared, values boxed on their pages by
  ``locate``, totals checked."""
  from xbrlkit.author import ConceptRow, EntityRow, LineRow, SectionRow, SumRow
  from xbrlkit.check import check_report
  from xbrlkit.draft import Column, DraftHeader, ReportDraft, Row, Table
  from xbrlkit.locate import parse_fragment
  from xbrlkit.serialize import to_holon

  def q(name: str) -> str:
    return f"{reading.prefix}:{name}"

  entity = (
    EntityRow(
      identifier=reading.lei,
      scheme="http://standards.iso.org/iso/17442",
      name=reading.company,
    )
    if reading.lei
    else EntityRow(
      identifier=reading.prefix, scheme=namespace(reading), name=reading.company
    )
  )
  draft = ReportDraft(
    DraftHeader(
      report_id=report_id,
      entity=entity,
      period_end=latest(reading),
      form=reading.form,
      attributed_to="Read from the published PDF",
      namespaces={reading.prefix: namespace(reading)},
    )
  )

  concepts: list[ConceptRow] = []
  heads: dict[str, str] = {}
  for n, statement in enumerate(reading.statements):
    head = _HEADS[statement.block_type]
    heads[statement.name] = head if head not in heads.values() else f"{head}{n + 1}"
    concepts.append(
      ConceptRow(qname=q(heads[statement.name]), label=statement.name, abstract=True)
    )
    for page in statement.pages:
      for line in page.lines:
        concepts.append(
          ConceptRow(
            qname=q(line.element),
            label=line.label,
            period_type=line.period or statement.period,
            kind="decimal" if line.kind == "per_share" else "monetary",
          )
        )
  draft.declare(concepts)

  for statement in reading.statements:
    lines = [
      LineRow(
        concept=q(b.element),
        parent=q(b.parent) if b.parent else None,
        weight=b.weight if b.parent else None,
      )
      for b in statement.borrowed
    ]
    for page in statement.pages:
      lines += [
        LineRow(
          concept=q(line.element),
          parent=q(line.parent) if line.parent else None,
          weight=line.weight if line.parent else None,
        )
        for line in page.lines
      ]
    draft.add_section(
      SectionRow(
        name=statement.name,
        block_type=statement.block_type,
        head=q(heads[statement.name]),
        lines=lines,
        sums=[
          SumRow(total=q(s.total), term=q(term), group=s.group)
          for s in statement.sums
          for term in s.terms
        ],
      )
    )

  tables: list[tuple[int, Table, list[Line]]] = []
  for statement in reading.statements:
    for page in statement.pages:
      for (kind, period, ends), lines in _tables(reading, statement, page).items():
        if ends:
          columns = [Column(end=end) for end in ends]
        elif period == "instant":
          columns = [Column(end=p.end) for p in reading.periods]
        else:
          columns = [Column(end=p.end, start=p.start) for p in reading.periods]
        per_share = kind == "per_share"
        table = Table(
          unit=reading.currency,
          scale=1 if per_share else reading.scale,
          decimals=2 if per_share else None,
          source=source,
          page=page.page,
          columns=columns,
          rows=[
            Row(concept=q(line.element), label=line.label, values=list(line.values))
            for line in lines
          ],
        )
        tables.append((page.page, table, lines))

  placed = locate(
    [
      (number, [(line.label, line.values) for line in lines])
      for number, _table, lines in tables
    ]
  )
  pages: dict[int, list[Box]] = {}
  not_boxed: list[str] = []
  for (number, table, lines), found in zip(tables, placed, strict=True):
    draft.add_table(table, dict(found.boxes))
    pages.setdefault(number, []).extend(found.boxes.values())
    for (row, column), why in found.unplaced.items():
      line = lines[row - 1]
      not_boxed.append(
        f"page {number}, {line.label!r}, column {column}, "
        f"value {line.values[column - 1]}: {why}"
      )

  model = draft.build()
  verdict = check_report(model, dimensional=True, require_source=True)
  # xbrlkit allows a total no rounding room beyond its own precision; the
  # footing above allows for every rounded line, as the platform's load does.
  wrong, rounded = footing(reading)
  other = [
    f"{p.code}: {p.message}" for p in verdict.problems if p.code != "does_not_foot"
  ]
  return Built(
    holon=to_holon(model),
    facts=len(model.facts),
    boxed=sum(
      1
      for fact in model.facts
      if fact.provenance
      and fact.provenance.source
      and parse_fragment(fact.provenance.source)[1]
    ),
    calculations_checked=verdict.calculations_checked,
    problems=wrong + other,
    not_boxed=not_boxed,
    rounded=rounded,
    pages=pages,
  )
