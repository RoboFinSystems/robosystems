"""Read operations for report definitions and rendered statements."""

from __future__ import annotations

import copy
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING, Literal

from sqlalchemy import select, text
from sqlalchemy.orm import Session

if TYPE_CHECKING:
  from robosystems.models.api.extensions.report_package import (
    ReportPackageEnvelope,
  )
  from robosystems.models.api.information_block import InformationBlockEnvelope

from sqlalchemy import ColumnElement, and_, or_, true

from robosystems.config import env
from robosystems.config.storage.graph import get_report_bundle_key
from robosystems.logger import logger
from robosystems.models.api.extensions.dimensions import (
  UNALLOCATED,
  StatementDimension,
  StatementDimensionColumn,
  StatementDimensionResponse,
)
from robosystems.models.api.extensions.reports import (
  ConsolidationWorksheetResponse,
  FactRowResponse,
  LiveFinancialStatementResponse,
  LiveStatementFactRow,
  PeriodSpec,
  ReportBundleDownloadResponse,
  ReportLifecycle,
  ReportListResponse,
  ReportResponse,
  StatementResponse,
  StatementRowSource,
  StructureSummary,
  ValidationCheckResponse,
  WorksheetColumn,
  WorksheetRow,
)
from robosystems.models.extensions import Dimension, Element, Entity, Report
from robosystems.models.extensions.roboledger import FactSet, Structure
from robosystems.operations.aws.s3 import S3Client
from robosystems.operations.graph.reporting_style_defaults import default_style_for
from robosystems.operations.roboledger.entity_scope import (
  GroupMember,
  acquired_eve,
  books_entity_id,
  find_entity_id,
  find_linked_entity_id,
  group_members,
  is_consolidation_entity,
  is_group_parent,
  left_eve,
  membership_window,
  report_entity_id,
  resolve_entity_id,
)
from robosystems.operations.roboledger.entry_status import landed_entry_bindparam
from robosystems.operations.roboledger.line_dimensions import (
  RESERVED_DIMENSION_TYPES,
  LineSlice,
)
from robosystems.operations.roboledger.reads.fiscal_calendar import (
  get_fiscal_year_start_month,
)
from robosystems.operations.roboledger.reports.fact_grid import (
  _compute_prior_period,
  columns_before_the_books,
  generate_report_facts,
  group_columns_before_the_books,
  render_structure_view,
)
from robosystems.operations.roboledger.reports.facts import (
  FactGrid,
  FactRow,
  column_starts,
  without_float_noise,
)
from robosystems.operations.roboledger.reports.facts import (
  PeriodSpec as FactPeriodSpec,
)
from robosystems.operations.roboledger.reports.facts import (
  ReportFact as ReportFactData,
)
from robosystems.operations.roboledger.reports.guard_rails import (
  ValidationResult,
  validate_report,
)
from robosystems.operations.roboledger.reports.network_picker import (
  load_close_target_concept,
  load_entity_reporting_style,
  load_primary_reporting_style,
)
from robosystems.operations.serialization.flavors import RdfFlavor, XbrlFlavor
from robosystems.operations.serialization.xbrl.tavi import TAVI_OMITTED_CONTENT
from robosystems.operations.taxonomy_block.coa_mappings import (
  BOOK_FRAMEWORK,
  find_entity_mapping,
)

VALID_BLOCK_TYPES = {
  "income_statement",
  "balance_sheet",
  "cash_flow_statement",
  "equity_statement",
  "custom",
}

# Statement types accepted by the live (OLTP) path, shared by REST and MCP.
LIVE_STATEMENT_TYPES: tuple[str, ...] = (
  "income_statement",
  "balance_sheet",
  "cash_flow_statement",
  "equity_statement",
)

# The statements offered to an AI operator: every live statement, the equity
# roll-forward included now that it articulates.
MCP_LIVE_STATEMENT_TYPES: tuple[str, ...] = LIVE_STATEMENT_TYPES

# What a live statement renders: one entity's books; the group parent and
# every member consolidated in full, summed for the months each was a member
# (the pre-adjustment total); or that sum plus the consolidation entity.
LIVE_STATEMENT_SCOPES: tuple[str, ...] = ("entity", "combined", "consolidated")

ANALYSIS_STATEMENT_TYPES: tuple[str, ...] = (
  "income_statement",
  "balance_sheet",
  "cash_flow_statement",
  "equity_statement",
)


class StatementStructureNotFoundError(LookupError):
  """Raised when a statement's block_type isn't in the report's taxonomy."""


class CoaMappingNotFoundError(LookupError):
  """Raised when no CoA→GAAP mapping exists for ad-hoc statement generation."""


class ReportBundleNotAvailableError(LookupError):
  """Raised when a Report exists but has no published serialization bundle.

  Distinct from "report not found", which the read surfaces as ``None``.
  """


class BundleSigningError(RuntimeError):
  """Raised when the bundle artifact can't be signed or materialized.

  An infrastructure fault, as opposed to a missing bundle.
  """


# Clients follow the URL immediately; long-lived URLs are a share path.
PRESIGN_DEFAULT_SECONDS = 300
PRESIGN_MAX_SECONDS = 3600

_RDF_FLAVOR_VALUES: frozenset[str] = frozenset(f.value for f in RdfFlavor)
_XBRL_FLAVOR_VALUES: frozenset[str] = frozenset(f.value for f in XbrlFlavor)
_ALL_DOWNLOAD_FLAVORS: tuple[str, ...] = tuple(
  sorted(_RDF_FLAVOR_VALUES | _XBRL_FLAVOR_VALUES)
)


@dataclass
class StatementSources:
  """Each concept's accounts per column, keyed by the entity whose pivot
  summed them, never by whose chart holds the account: a consolidation
  entity's line on a parent-chart account is the consolidation entity's."""

  columns: int
  by_concept: dict[str, list[dict[tuple[str, str], float]]] = field(
    default_factory=dict
  )

  def record(
    self,
    entity_id: str,
    facts: list[ReportFactData],
    windows: list[FactPeriodSpec],
    summed: list[bool] | None = None,
  ) -> None:
    for fact in facts:
      if fact.source_values is None or fact.audit_only:
        continue
      for i, window in enumerate(windows):
        if summed is not None and not summed[i]:
          continue
        if (window.start, window.end) != (fact.period_start, fact.period_end):
          continue
        cells = self.by_concept.setdefault(
          fact.element_qname, [{} for _ in range(self.columns)]
        )
        for account_id, value in fact.source_values.items():
          key = (entity_id, account_id)
          cells[i][key] = cells[i].get(key, 0.0) + value


def generate_adhoc_private_statement(
  session: Session,
  *,
  statement_type: str,
  periods: list[FactPeriodSpec],
  reporting_style_id: str,
  entity_id: str | None = None,
  line_slice: LineSlice | None = None,
  sources: StatementSources | None = None,
  summed: list[bool] | None = None,
  acquired_on: date | None = None,
  left_on: date | None = None,
  places_flows: bool | None = None,
):
  """Build a one-shot statement from one entity's current ledger, with no
  saved Report; ``line_slice`` sums one management dimension member's lines.

  ``places_flows`` gives a cash flow the Style has no row for a row under its
  section. By default that is a consolidation entity's reading; a group's
  combined statement asks it of every member, so the two sides of a flow the
  group eliminates meet on one row whatever form each member takes.

  The Network comes from the entity's Reporting Style. The arc walk is scoped
  to rs-gaap-presentation, where every Default Style Network lives; a Style
  citing Networks from another taxonomy is not yet supported.

  ``sources``, when given, records each figure's accounts for the columns
  ``summed`` marks (all of them by default).

  Returns ``(grid, unmapped_count)``. Raises `CoaMappingNotFoundError` if the
  tenant has no CoA→GAAP mapping yet.
  """
  mapping = find_entity_mapping(session, entity_id, BOOK_FRAMEWORK)
  if mapping is None:
    raise CoaMappingNotFoundError(
      "No CoA→GAAP mapping found. Run the mapping workflow first."
    )

  taxonomy_row = session.execute(
    text(
      "SELECT id FROM taxonomies WHERE standard = 'rs-gaap-presentation' "
      "ORDER BY version DESC LIMIT 1"
    )
  ).fetchone()
  resolved_taxonomy_id = taxonomy_row.id if taxonomy_row else ""

  facts = generate_report_facts(
    session=session,
    taxonomy_id=resolved_taxonomy_id,
    mapping_id=mapping.id,
    periods=periods,
    close_target_qname=load_close_target_concept(session, reporting_style_id),
    entity_id=entity_id,
    line_slice=line_slice,
    acquired_on=acquired_on,
    left_on=left_on,
  )

  grid = render_structure_view(
    session=session,
    facts=facts.facts,
    block_type=statement_type,
    periods=periods,
    reporting_style_id=reporting_style_id,
    places_flows=(
      entity_id is not None and is_consolidation_entity(session, entity_id)
      if places_flows is None
      else places_flows
    ),
  )
  if statement_type == "cash_flow_statement":
    grid.warnings = facts.warnings
  if sources is not None and entity_id is not None:
    sources.record(entity_id, facts.facts, periods, summed)

  return grid, facts.unmapped_count


def build_periods(
  period_start: date | None,
  period_end: date | None,
  comparative: bool,
  periods_json: list | None = None,
  *,
  fiscal_year_start_month: int = 1,
) -> list[FactPeriodSpec]:
  """Build period specs from request data.

  `periods_json` (multi-period mode) is used directly when present; otherwise
  the window comes from period_start/period_end/comparative.
  """
  if periods_json:
    result = []
    for p in periods_json:
      if isinstance(p, dict):
        # JSONB returns dates as strings — parse them
        start = (
          date.fromisoformat(p["start"]) if isinstance(p["start"], str) else p["start"]
        )
        end = date.fromisoformat(p["end"]) if isinstance(p["end"], str) else p["end"]
        result.append(FactPeriodSpec(start=start, end=end, label=p["label"]))
      else:
        result.append(FactPeriodSpec(start=p.start, end=p.end, label=p.label))
    return result

  if period_start is None or period_end is None:
    return []

  specs = [FactPeriodSpec(start=period_start, end=period_end, label="Current")]
  if comparative:
    prior_start, prior_end = _compute_prior_period(
      period_start, period_end, fiscal_year_start_month=fiscal_year_start_month
    )
    specs.append(FactPeriodSpec(start=prior_start, end=prior_end, label="Prior"))
  return specs


def periods_to_json(periods: list[FactPeriodSpec]) -> list[dict]:
  """Serialize period specs for JSONB storage."""
  return [{"start": str(p.start), "end": str(p.end), "label": p.label} for p in periods]


_NOT_A_REPORT_SECTION = ("chart_of_accounts", "coa_mapping")


def report_structures_for(
  session: Session, reports: list[Report]
) -> dict[str, list[StructureSummary]]:
  """Each report's sections, by report id: the structures its fact sets
  hold, and for a report that arrived as a file every section it brought,
  one without figures included. Never read by the report's taxonomy: a
  report records its reporting standard, and its statements sit in the
  presentation taxonomy. In statement order, then by name."""
  held: dict[str, set[str]] = {r.id: set() for r in reports}
  if held:
    rows = session.execute(
      select(FactSet.report_id, FactSet.structure_id).where(
        FactSet.report_id.in_(list(held)), FactSet.structure_id.is_not(None)
      )
    ).all()
    for report_id, structure_id in rows:
      held[report_id].add(structure_id)
  for report in reports:
    if report.origin == "uploaded":
      brought = ((report.metadata_ or {}).get("import") or {}).get("structure_ids")
      held[report.id].update(brought or [])

  wanted = set().union(*held.values()) if held else set()
  found: dict[str, StructureSummary] = {}
  if wanted:
    for row in session.execute(
      select(Structure.id, Structure.name, Structure.block_type).where(
        Structure.id.in_(wanted), Structure.block_type.not_in(_NOT_A_REPORT_SECTION)
      )
    ):
      found[row.id] = StructureSummary(
        id=row.id, name=row.name, block_type=row.block_type
      )

  def order(s: StructureSummary) -> tuple[int, str, str]:
    return (_BLOCK_TYPE_DISPLAY_ORDER.get(s.block_type, 50), s.name, s.id)

  return {
    report_id: sorted((found[i] for i in ids if i in found), key=order)
    for report_id, ids in held.items()
  }


def report_structures(session: Session, report_def: Report) -> list[StructureSummary]:
  """The report's sections; see :func:`report_structures_for`."""
  return report_structures_for(session, [report_def])[report_def.id]


def resolve_entity_name(session: Session, report_def: Report) -> str | None:
  """The name of the entity the report is about: for a shared-in report, the
  linked row standing for the sender's entity; else the report's own entity,
  falling back to the group parent. The consolidation entity's report is the
  group's consolidated statements, named for the group parent; the group
  parent's own report is its books alone, and says so."""
  return _EntityNames(session, [report_def]).of(report_def)


class _EntityNames:
  """:func:`resolve_entity_name` for one report or a list of them. What the
  reports have in common (their entities, the group parent, each sender's
  linked row) is read once, so a list costs a few reads however long it is."""

  def __init__(self, session: Session, reports: list[Report]) -> None:
    from robosystems.operations.roboledger.entity_scope import report_entity_ids

    self._session = session
    self._facts_entity = report_entity_ids(session, [r.id for r in reports])
    own = {
      r.entity_id or self._facts_entity.get(r.id)
      for r in reports
      if not r.source_graph_id
    } - {None}
    # Held here so the session keeps each row: `session.get` then reads none
    # of them a second time.
    self._held: list[Entity] = (
      list(session.execute(select(Entity).where(Entity.id.in_(own))).scalars())
      if own
      else []
    )
    self._linked: dict[tuple[str, str | None], Entity | None] = {}
    self._parent: Entity | None = None
    self._parent_read = False
    self._members: dict[str, list[GroupMember]] = {}

  def _group_parent(self) -> Entity | None:
    from robosystems.operations.roboledger.entity_scope import find_parent_entity

    if not self._parent_read:
      self._parent = find_parent_entity(self._session)
      self._parent_read = True
    return self._parent

  def _sender(self, source_graph_id: str, facts_entity_id: str | None) -> Entity | None:
    key = (source_graph_id, facts_entity_id)
    if key not in self._linked:
      linked_id = find_linked_entity_id(self._session, source_graph_id, facts_entity_id)
      self._linked[key] = self._session.get(Entity, linked_id) if linked_id else None
    return self._linked[key]

  def of(self, report_def: Report) -> str | None:
    facts_entity_id = self._facts_entity.get(report_def.id)
    if report_def.source_graph_id:
      entity = self._sender(report_def.source_graph_id, facts_entity_id)
      return entity.name if entity else None

    own_id = report_def.entity_id or facts_entity_id
    entity = self._session.get(Entity, own_id) if own_id else None
    if entity is None:
      entity = self._group_parent()
    elif entity.entity_role == "consolidation":
      parent = self._group_parent()
      return consolidated_name(parent.name) if parent else entity.name
    if (
      entity is not None
      and not report_def.is_received
      and self._is_group_parent(entity.id)
      and _has_member_in_period(self._members_of(entity.id), report_def)
    ):
      return parent_only_name(entity.name)
    return entity.name if entity else None

  def _is_group_parent(self, entity_id: str) -> bool:
    parent = self._group_parent()
    return parent is not None and parent.id == entity_id

  def _members_of(self, parent_id: str) -> list[GroupMember]:
    """The companies consolidated in full under the parent, read once."""
    if parent_id not in self._members:
      self._members[parent_id] = group_members(
        self._session, parent_id, consolidated=False
      )[1:]
    return self._members[parent_id]


def _has_member_in_period(members: list[GroupMember], report_def: Report) -> bool:
  """Whether one of ``members`` (the companies consolidated in full under the
  parent) belonged to its group in any of the report's columns: without one,
  the parent's books are the whole group's."""
  columns = build_periods(
    report_def.period_start,
    report_def.period_end,
    report_def.comparative,
    report_def.periods,
  )
  if not columns:
    return bool(members)
  start = min(c.start for c in columns)
  end = max(c.end for c in columns)
  return any(m.is_member_for(start, end) for m in members)


def received_entity_id(session: Session, report_def: Report) -> str | None:
  """The linked row a received report states: for one shared in, the row
  standing for the sender's entity; for a file, the row it was loaded onto.
  None for the graph's own reports."""
  if not report_def.is_received:
    return None
  if report_def.source_graph_id:
    return find_linked_entity_id(
      session,
      report_def.source_graph_id,
      report_entity_id(session, report_def.id),
    )
  return report_def.entity_id


def consolidated_name(group_name: str) -> str:
  """How a consolidated report names the group it reports."""
  return f"{group_name} (consolidated)"


def parent_only_name(parent_name: str) -> str:
  """How a group parent's own report names it: its books alone, with no
  subsidiary consolidated."""
  return f"{parent_name} (parent company only)"


def report_to_response(
  report_def: Report,
  structures: list[StructureSummary],
  entity_name: str | None = None,
) -> ReportResponse:
  periods = None
  if report_def.periods:
    periods = [
      PeriodSpec(start=p["start"], end=p["end"], label=p["label"])
      for p in report_def.periods
    ]

  return ReportResponse(
    id=report_def.id,
    name=report_def.name,
    taxonomy_id=report_def.taxonomy_id,
    generation_status=report_def.generation_status,
    period_type=report_def.period_type,
    period_start=report_def.period_start,
    period_end=report_def.period_end,
    comparative=report_def.comparative,
    periods=periods,
    mapping_id=report_def.mapping_id,
    ai_generated=report_def.ai_generated,
    created_at=report_def.created_at,
    last_generated=report_def.last_generated,
    structures=structures,
    entity_id=report_def.entity_id,
    entity_name=entity_name,
    filing_status=report_def.filing_status,
    filed_at=report_def.filed_at,
    filed_by=report_def.filed_by,
    supersedes_id=report_def.supersedes_id,
    superseded_by_id=report_def.superseded_by_id,
    origin=report_def.origin,
    source_graph_id=report_def.source_graph_id,
    source_report_id=report_def.source_report_id,
    shared_at=report_def.shared_at,
  )


def report_entity_clause(entity_id: str | None, is_parent: bool) -> ColumnElement[bool]:
  """Predicate for the reports that are ``entity_id``'s. A report with no
  entity (shared in, or from before the column) is the group parent's, and so
  is one received about a counterparty, which a shared report also is; on a
  graph with no entity yet every report passes."""
  if entity_id is None:
    return true()
  if is_parent:
    # The group's consolidated reports, the consolidation entity's, are the
    # parent's to see too: the group is reported from its parent.
    consolidated = select(Entity.id).where(
      Entity.entity_role == "consolidation", Entity.source != "linked"
    )
    counterparties = select(Entity.id).where(Entity.source == "linked")
    return or_(
      Report.entity_id == entity_id,
      Report.entity_id.is_(None),
      Report.entity_id.in_(consolidated),
      and_(Report.origin != "authored", Report.entity_id.in_(counterparties)),
    )
  return Report.entity_id == entity_id


def list_reports(
  session: Session,
  lifecycle: ReportLifecycle = ReportLifecycle.CURRENT,
  *,
  entity_id: str | None = None,
  sections: bool = True,
) -> ReportListResponse:
  """List one entity's report definitions, default the group parent's, most
  recent first.

  ``current`` (the default) leaves out archived reports, ``archived`` returns
  only those, and ``all`` returns every report. Naming a counterparty (a
  company the graph holds or was sent reports by) lists the reports received
  about it.

  ``sections=False`` leaves each report's ``structures`` empty and unread: a
  received report brings about a hundred, so a caller that lists reports
  without showing their sections should not pay for them.
  """
  counterparty = _counterparty(session, entity_id)
  if counterparty is not None:
    clause = _counterparty_report_clause(counterparty)
  else:
    entity_id = find_entity_id(session, entity_id)
    is_parent = entity_id is not None and is_group_parent(session, entity_id)
    clause = report_entity_clause(entity_id, is_parent)
  query = select(Report).where(clause).order_by(Report.created_at.desc())
  if lifecycle == ReportLifecycle.CURRENT:
    query = query.where(Report.filing_status != "archived")
  elif lifecycle == ReportLifecycle.ARCHIVED:
    query = query.where(Report.filing_status == "archived")
  rows = list(session.execute(query).scalars().all())

  structures = report_structures_for(session, rows) if sections else {}
  names = _EntityNames(session, rows)
  reports = [report_to_response(r, structures.get(r.id, []), names.of(r)) for r in rows]
  return ReportListResponse(reports=reports)


def _counterparty(session: Session, entity_id: str | None) -> Entity | None:
  if entity_id is None:
    return None
  entity = session.get(Entity, entity_id)
  return entity if entity is not None and entity.source == "linked" else None


def _counterparty_report_clause(entity: Entity) -> ColumnElement[bool]:
  """Reports received about ``entity``: those loaded onto it, and those its
  own graph shared in."""
  loaded = and_(Report.origin != "authored", Report.entity_id == entity.id)
  source_graph_id = (entity.metadata_ or {}).get("source_graph_id")
  if not source_graph_id:
    return loaded
  return or_(
    loaded,
    and_(Report.origin == "shared", Report.source_graph_id == source_graph_id),
  )


def get_report(session: Session, report_id: str) -> ReportResponse | None:
  """Return a report definition with its structures, or None if not found."""
  report_def = session.get(Report, report_id)
  if report_def is None:
    return None
  structures = report_structures(session, report_def)
  entity_name = resolve_entity_name(session, report_def)
  return report_to_response(report_def, structures, entity_name)


def _bundle_outran(report: Report) -> bool:
  """Whether the report's columns moved after its holon was built: the file
  is a snapshot, and a download takes a fresh one. A shared-in copy keeps
  the file it was given, as does a report that arrived as a file."""
  if report.is_received or report.generation_status != "published":
    return False
  if report.last_generated is None:
    return False
  if report.bundle_stamped_at is None:
    return True
  return _naive(report.last_generated) > _naive(report.bundle_stamped_at)


def _naive(stamp: datetime) -> datetime:
  return stamp.astimezone(UTC).replace(tzinfo=None) if stamp.tzinfo else stamp


def get_report_download_url(
  session: Session,
  graph_id: str,
  report_id: str,
  flavor: str = RdfFlavor.HOLON_JSONLD.value,
  expires_in: int = PRESIGN_DEFAULT_SECONDS,
  actor_id: str | None = None,
) -> ReportBundleDownloadResponse | None:
  """Resolve a presigned URL for a published Report's serialization bundle.

  The API never streams bytes. The holon is stamped at publish and again at
  filing; the Tavi, the XBRL 2.1, the DataBook, the workbook and the holon
  with lineage are materialized on first download and cached under a
  ``generation_count``-versioned key, which never goes stale. (A generation
  stamped before the holon became the anchor materializes the holon the same
  way.) The DataBook and the workbook are written from the stored holon, so a
  received report has them too; their keys also carry the xbrlkit version, so
  a file an earlier writer built is rebuilt after an upgrade. The holon with lineage is the books
  behind the report, so the download is logged with ``actor_id``, and a report
  shared in from another graph never has one: lineage does not cross the
  graph boundary.

  Returns ``None`` when ``report_id`` doesn't resolve. Raises
  :class:`ReportBundleNotAvailableError` when the report exists but has
  no published bundle, :class:`BundleSigningError` on a signing /
  materialization fault, and ``ValueError`` for an unrecognized flavor.
  """
  # The live columns move with the books: a read brings them up to date and
  # freezes what the calendar closed since. Local import: commands import
  # this module.
  from robosystems.operations.roboledger.commands.report_columns import (
    refresh_for_read,
  )

  refresh_for_read(session, report_id)

  report = session.get(Report, report_id)
  if report is None:
    return None
  if _bundle_outran(report):
    # A file that cannot be rebuilt right now is served as last built: older
    # than the screen, still a snapshot the report once was.
    from robosystems.operations.roboledger.commands.reports import (
      BundleUploadError,
      _stamp_report_bundle,
    )

    try:
      with session.begin_nested():
        _stamp_report_bundle(session, graph_id, report)
    except BundleUploadError as exc:
      logger.warning(f"Report {report_id} downloads as last built: {exc}")
  generation_count = int(report.generation_count or 0)

  # The holon and the Tavi gate on publication, not ``bundle_url``, because a
  # shared-in copy can carry either without the other.
  if flavor == RdfFlavor.HOLON_JSONLD_LINEAGE.value:
    if report.generation_status != "published":
      raise ReportBundleNotAvailableError(
        f"Report '{report_id}' is not published — publish or regenerate the "
        f"report to produce a holon."
      )
    if report.is_received:
      raise ReportBundleNotAvailableError(
        f"Report '{report_id}' was received from outside this graph and carries "
        f"no lineage here: the books behind a report never leave the graph that "
        f"keeps them. Ask the sender for the file with lineage."
      )
    response = _materialize_and_presign_lineage_holon(
      session=session,
      graph_id=graph_id,
      report_id=report_id,
      generation_count=generation_count,
      expires_in=expires_in,
    )
    logger.info(
      "Lineage holon served for report %s (g%d) on graph %s to %s%s",
      report_id,
      generation_count,
      graph_id,
      actor_id or "unknown",
      f" ({len(response.omitted_content)} figure(s) without lineage)"
      if response.omitted_content
      else "",
    )
    return response
  if flavor == RdfFlavor.HOLON_JSONLD.value:
    if report.generation_status != "published":
      raise ReportBundleNotAvailableError(
        f"Report '{report_id}' is not published — publish or regenerate the "
        f"report to produce a holon."
      )
    return _materialize_and_presign_holon(
      session=session,
      graph_id=graph_id,
      report_id=report_id,
      generation_count=generation_count,
      expires_in=expires_in,
      origin=report.origin,
    )

  if flavor == RdfFlavor.DATABOOK.value:
    if report.generation_status != "published":
      raise ReportBundleNotAvailableError(
        f"Report '{report_id}' is not published — publish or regenerate the "
        f"report to produce a DataBook."
      )
    return _materialize_and_presign_databook(
      session=session,
      graph_id=graph_id,
      report_id=report_id,
      generation_count=generation_count,
      expires_in=expires_in,
      origin=report.origin,
    )

  if flavor == RdfFlavor.WORKBOOK.value:
    if report.generation_status != "published":
      raise ReportBundleNotAvailableError(
        f"Report '{report_id}' is not published — publish or regenerate the "
        f"report to produce a workbook."
      )
    return _materialize_and_presign_workbook(
      session=session,
      graph_id=graph_id,
      report_id=report_id,
      generation_count=generation_count,
      expires_in=expires_in,
      origin=report.origin,
    )

  # TAVI is in XbrlFlavor, so it precedes that branch.
  if flavor == XbrlFlavor.TAVI.value:
    if report.generation_status != "published":
      raise ReportBundleNotAvailableError(
        f"Report '{report_id}' is not published — publish or regenerate the "
        f"report to produce a Tavi model."
      )
    return _materialize_and_presign_tavi(
      session=session,
      graph_id=graph_id,
      report_id=report_id,
      generation_count=generation_count,
      expires_in=expires_in,
      origin=report.origin,
    )

  if not report.bundle_url:
    raise ReportBundleNotAvailableError(
      f"Report '{report_id}' has no published bundle — publish or "
      f"regenerate the report to produce one."
    )
  if flavor in _XBRL_FLAVOR_VALUES:
    return _materialize_and_presign_xbrl(
      session=session,
      graph_id=graph_id,
      report_id=report_id,
      flavor=XbrlFlavor(flavor),
      generation_count=generation_count,
      expires_in=expires_in,
      origin=report.origin,
    )
  raise ValueError(
    f"Unsupported download format '{flavor}'. "
    f"Supported flavors: {', '.join(_ALL_DOWNLOAD_FLAVORS)}."
  )


def _refuse_local_rederivation(report_id: str, origin: str, artifact: str) -> None:
  """Refuse to re-derive a received report's artifact from local rows.

  For a received report the artifact that arrived is the truth and the rows
  are a projection of it, so a cache miss is a miss, not a build order.
  """
  if origin == "authored":
    return
  if origin == "uploaded":
    if artifact != "holon":
      # Only the holon is kept for a report that arrived as a file.
      raise ReportBundleNotAvailableError(
        f"Report '{report_id}' was received as a file and is kept as a holon "
        f"only, so it has no {artifact}. Download it as `holon-jsonld`, or as "
        f"`databook` or `workbook` to read it; xbrlkit converts a holon to "
        f"other formats."
      )
    raise ReportBundleNotAvailableError(
      f"Report '{report_id}' was received as a file and its {artifact} is no "
      f"longer in storage. A received report is served as the file that "
      f"arrived and is never re-derived locally; ingest the file again."
    )
  raise ReportBundleNotAvailableError(
    f"Report '{report_id}' was shared from another graph and its {artifact} is "
    f"no longer in storage. A received report is served as the sender's "
    f"published artifact and is never re-derived locally; ask the sender to "
    f"share it again."
  )


def _materialize_and_presign_xbrl(
  session: Session,
  graph_id: str,
  report_id: str,
  flavor: XbrlFlavor,
  generation_count: int,
  expires_in: int,
  origin: str = "authored",
) -> ReportBundleDownloadResponse:
  """Presign the XBRL zip, materializing + caching it on first download.

  Serialization imports are deferred to keep Arelle off the hot path.
  """
  bucket = env.USER_DATA_BUCKET
  key = get_report_bundle_key(graph_id, report_id, generation_count, extension=".zip")
  s3 = S3Client()

  if not s3.object_exists(bucket, key):
    _refuse_local_rederivation(report_id, origin, "XBRL bundle")
    from robosystems.operations.serialization import (
      build_report_bundle,
      serialize_to_xbrl,
    )

    bundle = build_report_bundle(session, graph_id, report_id)
    zip_bytes = serialize_to_xbrl(bundle, flavor)
    uploaded = s3.upload_bytes(
      content=zip_bytes,
      bucket=bucket,
      key=key,
      content_type="application/zip",
      metadata={"report-id": report_id, "graph-id": graph_id},
    )
    if not uploaded:
      logger.error(
        "XBRL bundle upload failed for report %s at s3://%s/%s", report_id, bucket, key
      )
      raise BundleSigningError(
        f"Failed to materialize XBRL bundle for report '{report_id}'."
      )

  download_url = s3.generate_presigned_url(
    bucket=bucket,
    key=key,
    expires_in=expires_in,
    response_content_type="application/zip",
    response_content_disposition=(
      f'attachment; filename="{report_id}-g{generation_count}.zip"'
    ),
  )
  if download_url is None:
    raise BundleSigningError(
      f"Failed to sign download URL for report '{report_id}' XBRL bundle."
    )

  return ReportBundleDownloadResponse(
    download_url=download_url,
    expires_at=datetime.now(UTC) + timedelta(seconds=expires_in),
    content_type="application/zip",
    format=flavor.value,
    generation_count=generation_count,
    # The emitter always strips tenant-authored notes; declared on cache hits
    # too, so the file is not silently incomplete.
    omitted_content=["disclosure_notes"],
  )


def _ensure_holon_stored(
  s3: S3Client,
  session: Session,
  graph_id: str,
  report_id: str,
  generation_count: int,
  origin: str,
) -> str:
  """The holon's storage key, with the holon written there if it was not.

  An authored report's holon is rebuilt from the bundle on a miss; a received
  report's is the file that arrived, and a miss refuses.
  """
  bucket = env.USER_DATA_BUCKET
  key = get_report_bundle_key(
    graph_id, report_id, generation_count, extension=".holon.jsonld"
  )
  if s3.object_exists(bucket, key):
    return key
  _refuse_local_rederivation(report_id, origin, "holon")
  from robosystems.operations.serialization import (
    build_report_bundle,
    serialize_to_holon_jsonld,
  )

  bundle = build_report_bundle(session, graph_id, report_id)
  uploaded = s3.upload_string(
    content=serialize_to_holon_jsonld(bundle),
    bucket=bucket,
    key=key,
    content_type="application/ld+json",
    metadata={"report-id": report_id, "graph-id": graph_id},
  )
  if not uploaded:
    logger.error(
      "Holon upload failed for report %s at s3://%s/%s", report_id, bucket, key
    )
    raise BundleSigningError(
      f"Failed to materialize holon bundle for report '{report_id}'."
    )
  return key


def _materialize_and_presign_holon(
  session: Session,
  graph_id: str,
  report_id: str,
  generation_count: int,
  expires_in: int,
  origin: str = "authored",
) -> ReportBundleDownloadResponse:
  """Presign the JSON-LD holon, materializing + caching it on first download."""
  bucket = env.USER_DATA_BUCKET
  s3 = S3Client()
  key = _ensure_holon_stored(s3, session, graph_id, report_id, generation_count, origin)

  download_url = s3.generate_presigned_url(
    bucket=bucket,
    key=key,
    expires_in=expires_in,
    response_content_type="application/ld+json",
    response_content_disposition=(
      f'attachment; filename="{report_id}-g{generation_count}.holon.jsonld"'
    ),
  )
  if download_url is None:
    raise BundleSigningError(
      f"Failed to sign download URL for report '{report_id}' holon bundle."
    )

  return ReportBundleDownloadResponse(
    download_url=download_url,
    expires_at=datetime.now(UTC) + timedelta(seconds=expires_in),
    content_type="application/ld+json",
    format=RdfFlavor.HOLON_JSONLD.value,
    generation_count=generation_count,
    omitted_content=list(TAVI_OMITTED_CONTENT),
  )


def _materialize_and_presign_databook(
  session: Session,
  graph_id: str,
  report_id: str,
  generation_count: int,
  expires_in: int,
  origin: str = "authored",
) -> ReportBundleDownloadResponse:
  """Presign the DataBook, writing it from the stored holon on first download.

  The holon is the source, not the rows: it is put in storage first if it is
  not there (for a received report whose holon is gone, that refuses), then
  read back and projected. So the document describes the file a reader can
  download beside it, digest and all.
  """
  from xbrlkit.holon.pivot import PivotTooLargeError

  from robosystems.operations.roboledger.report_work import HolonContextError
  from robosystems.operations.serialization.rdf.databook import (
    DATABOOK_CACHE_EXTENSION,
    DATABOOK_CONTENT_TYPE,
    DATABOOK_EXTENSION,
    DATABOOK_OMITTED_CONTENT,
    serialize_holon_to_databook,
  )

  bucket = env.USER_DATA_BUCKET
  key = get_report_bundle_key(
    graph_id, report_id, generation_count, extension=DATABOOK_CACHE_EXTENSION
  )
  s3 = S3Client()

  if not s3.object_exists(bucket, key):
    holon_key = _ensure_holon_stored(
      s3, session, graph_id, report_id, generation_count, origin
    )
    holon = s3.read_string(bucket, holon_key)
    if holon is None:
      raise BundleSigningError(
        f"Failed to read the holon for report '{report_id}' to write its DataBook."
      )
    try:
      databook = serialize_holon_to_databook(
        holon, holon_filename=f"{report_id}-g{generation_count}.holon.jsonld"
      )
    except (PivotTooLargeError, HolonContextError) as exc:
      raise ReportBundleNotAvailableError(
        f"Report '{report_id}' has no DataBook: {exc}."
      ) from exc
    uploaded = s3.upload_string(
      content=databook,
      bucket=bucket,
      key=key,
      content_type=DATABOOK_CONTENT_TYPE,
      metadata={"report-id": report_id, "graph-id": graph_id},
    )
    if not uploaded:
      logger.error(
        "DataBook upload failed for report %s at s3://%s/%s", report_id, bucket, key
      )
      raise BundleSigningError(
        f"Failed to materialize DataBook for report '{report_id}'."
      )

  download_url = s3.generate_presigned_url(
    bucket=bucket,
    key=key,
    expires_in=expires_in,
    response_content_type=DATABOOK_CONTENT_TYPE,
    response_content_disposition=(
      f'attachment; filename="{report_id}-g{generation_count}{DATABOOK_EXTENSION}"'
    ),
  )
  if download_url is None:
    raise BundleSigningError(
      f"Failed to sign download URL for report '{report_id}' DataBook."
    )

  return ReportBundleDownloadResponse(
    download_url=download_url,
    expires_at=datetime.now(UTC) + timedelta(seconds=expires_in),
    content_type=DATABOOK_CONTENT_TYPE,
    format=RdfFlavor.DATABOOK.value,
    generation_count=generation_count,
    # A projection by design: what it leaves to the holon, on every response.
    omitted_content=list(DATABOOK_OMITTED_CONTENT),
  )


def _materialize_and_presign_workbook(
  session: Session,
  graph_id: str,
  report_id: str,
  generation_count: int,
  expires_in: int,
  origin: str = "authored",
) -> ReportBundleDownloadResponse:
  """Presign the workbook, writing it from the stored holon on first download.

  Built as the DataBook is: from the holon in storage, never from the rows,
  so its contents sheet names the file a reader can download beside it.
  """
  from xbrlkit.holon.pivot import PivotTooLargeError

  from robosystems.operations.roboledger.report_work import HolonContextError
  from robosystems.operations.serialization.rdf.workbook import (
    WORKBOOK_CACHE_EXTENSION,
    WORKBOOK_CONTENT_TYPE,
    WORKBOOK_EXTENSION,
    WORKBOOK_OMITTED_CONTENT,
    serialize_holon_to_workbook,
  )

  bucket = env.USER_DATA_BUCKET
  key = get_report_bundle_key(
    graph_id, report_id, generation_count, extension=WORKBOOK_CACHE_EXTENSION
  )
  s3 = S3Client()

  if not s3.object_exists(bucket, key):
    holon_key = _ensure_holon_stored(
      s3, session, graph_id, report_id, generation_count, origin
    )
    holon = s3.read_string(bucket, holon_key)
    if holon is None:
      raise BundleSigningError(
        f"Failed to read the holon for report '{report_id}' to write its workbook."
      )
    try:
      workbook = serialize_holon_to_workbook(
        holon, holon_filename=f"{report_id}-g{generation_count}.holon.jsonld"
      )
    except (PivotTooLargeError, HolonContextError) as exc:
      raise ReportBundleNotAvailableError(
        f"Report '{report_id}' has no workbook: {exc}."
      ) from exc
    uploaded = s3.upload_bytes(
      content=workbook,
      bucket=bucket,
      key=key,
      content_type=WORKBOOK_CONTENT_TYPE,
      metadata={"report-id": report_id, "graph-id": graph_id},
    )
    if not uploaded:
      logger.error(
        "Workbook upload failed for report %s at s3://%s/%s", report_id, bucket, key
      )
      raise BundleSigningError(
        f"Failed to materialize workbook for report '{report_id}'."
      )

  download_url = s3.generate_presigned_url(
    bucket=bucket,
    key=key,
    expires_in=expires_in,
    response_content_type=WORKBOOK_CONTENT_TYPE,
    response_content_disposition=(
      f'attachment; filename="{report_id}-g{generation_count}{WORKBOOK_EXTENSION}"'
    ),
  )
  if download_url is None:
    raise BundleSigningError(
      f"Failed to sign download URL for report '{report_id}' workbook."
    )

  return ReportBundleDownloadResponse(
    download_url=download_url,
    expires_at=datetime.now(UTC) + timedelta(seconds=expires_in),
    content_type=WORKBOOK_CONTENT_TYPE,
    format=RdfFlavor.WORKBOOK.value,
    generation_count=generation_count,
    omitted_content=list(WORKBOOK_OMITTED_CONTENT),
  )


def _materialize_and_presign_lineage_holon(
  session: Session,
  graph_id: str,
  report_id: str,
  generation_count: int,
  expires_in: int,
) -> ReportBundleDownloadResponse:
  """Presign the holon with its ``#lineage`` graph, materializing + caching it
  on first download under the same generation as the anchor it extends.

  A file with every frozen figure bridged is cached like the Tavi. A file in
  which some figure's reconstruction missed its frozen hash is still served,
  but under a partial key that the next download rebuilds, and the response
  names the figures left without lineage in ``omitted_content``.
  """
  bucket = env.USER_DATA_BUCKET
  key = get_report_bundle_key(
    graph_id, report_id, generation_count, extension=".lineage.holon.jsonld"
  )
  s3 = S3Client()
  omitted: list[str] = []

  if not s3.object_exists(bucket, key):
    from robosystems.operations.serialization import build_report_bundle
    from robosystems.operations.serialization.rdf.lineage import (
      LineageTooLargeError,
      build_lineage_holon,
    )

    bundle = build_report_bundle(session, graph_id, report_id)
    try:
      holon, lineage = build_lineage_holon(session, bundle)
    except LineageTooLargeError as exc:
      raise ReportBundleNotAvailableError(str(exc)) from exc
    if lineage.refused:
      omitted = [f"lineage:{fact_id}" for fact_id in lineage.refused]
      key = get_report_bundle_key(
        graph_id,
        report_id,
        generation_count,
        extension=".lineage.partial.holon.jsonld",
      )
    uploaded = s3.upload_string(
      content=holon,
      bucket=bucket,
      key=key,
      content_type="application/ld+json",
      metadata={"report-id": report_id, "graph-id": graph_id},
    )
    if not uploaded:
      logger.error(
        "Lineage holon upload failed for report %s at s3://%s/%s",
        report_id,
        bucket,
        key,
      )
      raise BundleSigningError(
        f"Failed to materialize the holon with lineage for report '{report_id}'."
      )

  download_url = s3.generate_presigned_url(
    bucket=bucket,
    key=key,
    expires_in=expires_in,
    response_content_type="application/ld+json",
    response_content_disposition=(
      f'attachment; filename="{report_id}-g{generation_count}.lineage.holon.jsonld"'
    ),
  )
  if download_url is None:
    raise BundleSigningError(
      f"Failed to sign download URL for report '{report_id}' holon with lineage."
    )

  return ReportBundleDownloadResponse(
    download_url=download_url,
    expires_at=datetime.now(UTC) + timedelta(seconds=expires_in),
    content_type="application/ld+json",
    format=RdfFlavor.HOLON_JSONLD_LINEAGE.value,
    generation_count=generation_count,
    omitted_content=omitted,
  )


def _materialize_and_presign_tavi(
  session: Session,
  graph_id: str,
  report_id: str,
  generation_count: int,
  expires_in: int,
  origin: str = "authored",
) -> ReportBundleDownloadResponse:
  """Presign the Tavi compiled model, materializing + caching it on first download."""
  bucket = env.USER_DATA_BUCKET
  key = get_report_bundle_key(
    graph_id, report_id, generation_count, extension=".tavi.json"
  )
  s3 = S3Client()

  if not s3.object_exists(bucket, key):
    _refuse_local_rederivation(report_id, origin, "Tavi model")
    from robosystems.operations.serialization import (
      build_report_bundle,
      serialize_to_tavi,
    )

    bundle = build_report_bundle(session, graph_id, report_id)
    uploaded = s3.upload_bytes(
      content=serialize_to_tavi(bundle),
      bucket=bucket,
      key=key,
      content_type="application/json",
      metadata={"report-id": report_id, "graph-id": graph_id},
    )
    if not uploaded:
      logger.error(
        "Tavi upload failed for report %s at s3://%s/%s", report_id, bucket, key
      )
      raise BundleSigningError(
        f"Failed to materialize Tavi model for report '{report_id}'."
      )

  download_url = s3.generate_presigned_url(
    bucket=bucket,
    key=key,
    expires_in=expires_in,
    response_content_type="application/json",
    response_content_disposition=(
      f'attachment; filename="{report_id}-g{generation_count}.tavi.json"'
    ),
  )
  if download_url is None:
    raise BundleSigningError(
      f"Failed to sign download URL for report '{report_id}' Tavi model."
    )

  return ReportBundleDownloadResponse(
    download_url=download_url,
    expires_at=datetime.now(UTC) + timedelta(seconds=expires_in),
    content_type="application/json",
    format=XbrlFlavor.TAVI.value,
    generation_count=generation_count,
    # Bundle content the compiled model has no home for; declared on cache hits.
    omitted_content=list(TAVI_OMITTED_CONTENT),
  )


# ``ReportPackageItem.display_order`` by block type; unlisted types sort at 50.
_BLOCK_TYPE_DISPLAY_ORDER: dict[str, int] = {
  "balance_sheet": 1,
  "income_statement": 2,
  "cash_flow_statement": 3,
  "equity_statement": 4,
  "schedule": 100,
}


def _as_received(
  session: Session, report_def: Report, envelope: InformationBlockEnvelope
) -> InformationBlockEnvelope:
  """A shared-in report's block as this graph names it: its facts keep the
  sender's entity id, which is no row here, so the block names the linked
  row standing for that entity. Any other report's block is returned as is."""
  if not report_def.source_graph_id or envelope.entity_id is None:
    return envelope
  linked_id = find_linked_entity_id(
    session, report_def.source_graph_id, envelope.entity_id
  )
  if linked_id is None:
    return envelope
  fact_set = envelope.fact_set
  if fact_set is not None and fact_set.entity_id == envelope.entity_id:
    fact_set = fact_set.model_copy(update={"entity_id": linked_id})
  return envelope.model_copy(update={"entity_id": linked_id, "fact_set": fact_set})


def get_report_package(
  session: Session, report_id: str
) -> ReportPackageEnvelope | None:
  """Rehydrate a Report as metadata plus one full envelope per FactSet.

  Returns ``None`` when the Report doesn't exist. Items are ordered by block
  type (BS → IS → CF → Equity → Schedule), ties broken by FactSet id.
  """
  from robosystems.models.api.extensions.report_package import (
    ReportPackageEnvelope,
    ReportPackageItem,
  )
  from robosystems.models.extensions.roboledger import FactSet
  from robosystems.operations.information_block.reads import (
    get_information_block_for_fact_set,
  )

  # The live columns move with the books: a read brings them up to date and
  # freezes what the calendar closed since. Local import: commands import
  # this module.
  from robosystems.operations.roboledger.commands.report_columns import (
    refresh_for_read,
  )

  refresh_for_read(session, report_id)
  report_def = session.get(Report, report_id)
  if report_def is None:
    return None

  entity_name = resolve_entity_name(session, report_def)

  # Inner join: a structure-less FactSet cannot be rendered as a block.
  rows = session.execute(
    select(FactSet, Structure)
    .join(Structure, Structure.id == FactSet.structure_id)
    .where(FactSet.report_id == report_id)
    .order_by(FactSet.created_at)
  ).all()

  items: list[ReportPackageItem] = []
  for fs, structure in rows:
    envelope = get_information_block_for_fact_set(session, fs.id)
    if envelope is None:
      # Structure is not a registered block type.
      continue
    envelope = _as_received(session, report_def, envelope)
    block_type = structure.block_type if structure is not None else None
    items.append(
      ReportPackageItem(
        fact_set_id=fs.id,
        structure_id=fs.structure_id,
        display_order=_BLOCK_TYPE_DISPLAY_ORDER.get(block_type or "", 50),
        block=envelope,
      )
    )

  items.sort(key=lambda it: (it.display_order, it.fact_set_id))

  return ReportPackageEnvelope(
    id=report_def.id,
    name=report_def.name,
    description=report_def.description,
    taxonomy_id=report_def.taxonomy_id,
    period_type=report_def.period_type,
    period_start=report_def.period_start,
    period_end=report_def.period_end,
    generation_status=report_def.generation_status,
    last_generated=report_def.last_generated,
    filing_status=report_def.filing_status,
    filed_at=report_def.filed_at,
    filed_by=report_def.filed_by,
    supersedes_id=report_def.supersedes_id,
    superseded_by_id=report_def.superseded_by_id,
    origin=report_def.origin,
    source_graph_id=report_def.source_graph_id,
    source_report_id=report_def.source_report_id,
    shared_at=report_def.shared_at,
    entity_name=entity_name,
    ai_generated=report_def.ai_generated,
    created_at=report_def.created_at,
    created_by=report_def.created_by,
    items=items,
  )


def received_report_style(
  session: Session, report_def: Report, received_id: str | None
) -> str:
  """The Style a received report reads under: the one its file names, when
  this graph holds it ready to render (the library's Styles travel, a
  sender's own does not); else the one the company's legal form takes; else
  the corporate Default. Never the receiving graph's own: a fund's
  partnership Style says nothing of the companies it holds."""
  # Local import: the commands package imports this module.
  from robosystems.operations.roboledger.commands.reporting_style import (
    ReportingStyleInvalidError,
    require_reporting_style,
  )

  recorded = ((report_def.metadata_ or {}).get("import") or {}).get("reporting_style")
  if recorded:
    try:
      require_reporting_style(session, str(recorded))
      return str(recorded)
    except ReportingStyleInvalidError:
      pass
  company = session.get(Entity, received_id) if received_id else None
  return default_style_for(company.entity_type if company is not None else None)


def _columns_not_stated(
  block_type: str, facts: list[ReportFactData], periods: list[FactPeriodSpec]
) -> set[int]:
  """The comparative columns of a received flow statement its report states
  no activity for: a year before the sender's books, say. The current column
  (the latest) is never among them: a current year with balances and no
  flows is wrong, not partial, and is checked."""
  if block_type == "balance_sheet" or not periods:
    return set()
  windows = {
    (f.period_start, f.period_end) for f in facts if f.period_type == "duration"
  }
  current = max(range(len(periods)), key=lambda i: (periods[i].end, periods[i].start))
  return {
    i for i, p in enumerate(periods) if i != current and (p.start, p.end) not in windows
  }


def get_statement(
  session: Session,
  graph_id: str,
  report_id: str,
  block_type: str,
  reporting_style_id: str | None = None,
) -> StatementResponse | None:
  """Render a financial statement for a report + block_type.

  Returns `None` when the report doesn't exist. Raises
  `StatementStructureNotFoundError` when the block_type isn't in the report's
  taxonomy. ``reporting_style_id`` defaults to the Style of the entity the
  report is about (the group parent's for a report with none recorded).
  """
  if block_type not in VALID_BLOCK_TYPES:
    raise ValueError(
      f"Invalid block_type '{block_type}'. "
      f"Must be one of: {', '.join(sorted(VALID_BLOCK_TYPES))}"
    )

  # The live columns move with the books: a read brings them up to date and
  # freezes what the calendar closed since. Local import: commands import
  # this module.
  from robosystems.operations.roboledger.commands.report_columns import (
    refresh_for_read,
  )

  refresh_for_read(session, report_id)
  report_def = session.get(Report, report_id)
  if report_def is None:
    return None

  periods = build_periods(
    report_def.period_start,
    report_def.period_end,
    report_def.comparative,
    report_def.periods,
    fiscal_year_start_month=get_fiscal_year_start_month(session),
  )

  if not periods:
    return StatementResponse(
      report_id=report_def.id,
      structure_id="",
      structure_name="",
      block_type=block_type,
    )

  # Both guard against double-counting: the trait subquery keeps one row per
  # fact when an element has primary traits in several categories, and the
  # block_type filter drops copies of the same element in other statements'
  # FactSets (NetIncomeLoss sits in IS, CF and SE; facts sum per element).
  fact_rows = session.execute(
    text("""
      SELECT rf.element_id, rf.value, rf.period_start, rf.period_end,
             rf.period_type, e.qname, e.name,
             trait_info.identifier AS trait, e.balance_type
      FROM facts rf
      JOIN fact_sets fs ON fs.id = rf.fact_set_id
      JOIN structures s ON s.id = fs.structure_id
      JOIN elements e ON e.id = rf.element_id
      LEFT JOIN (
        SELECT et.element_id, t.identifier
        FROM element_traits et
        JOIN traits t ON t.id = et.trait_id
        WHERE et.is_primary = TRUE
          AND t.category = 'elementsOfFinancialStatements'
      ) trait_info ON trait_info.element_id = e.id
      WHERE fs.report_id = :report_id
        AND s.block_type = :block_type
        AND rf.fact_type = 'Numeric'
    """),
    {"report_id": report_id, "block_type": block_type},
  )

  facts = [
    ReportFactData(
      element_id=r.element_id,
      element_qname=r.qname,
      element_name=r.name,
      classification=r.trait,
      balance_type=r.balance_type or "debit",
      value=r.value,
      period_start=start,
      period_end=r.period_end,
      period_type=r.period_type,
    )
    for r in fact_rows
    for start in column_starts(r.period_start, r.period_end, periods)
  ]

  if not facts:
    return StatementResponse(
      report_id=report_def.id,
      structure_id="",
      structure_name="",
      block_type=block_type,
      periods=[PeriodSpec(start=p.start, end=p.end, label=p.label) for p in periods],
    )

  # A received report states a company this graph only holds as a linked
  # row: none of this graph's books are behind it.
  received_id = received_entity_id(session, report_def)
  if reporting_style_id is None:
    # A consolidated report renders under the group parent's Style.
    if report_def.is_received:
      reporting_style_id = received_report_style(session, report_def, received_id)
    elif report_def.entity_id and not report_def.is_received:
      reporting_style_id = load_entity_reporting_style(
        session, books_entity_id(session, report_def.entity_id)
      )
    else:
      reporting_style_id = load_primary_reporting_style(session)
  grid = render_structure_view(
    session=session,
    facts=facts,
    block_type=block_type,
    periods=periods,
    reporting_style_id=reporting_style_id,
    places_flows=bool(report_def.entity_id)
    and not report_def.is_received
    and is_consolidation_entity(session, report_def.entity_id),
    # A report reads what it states: nothing in a column is null, and one
    # received shows no total its sender did not state.
    absent_as_none=True,
    stated_only=report_def.is_received,
  )

  if not grid.structure_id:
    raise StatementStructureNotFoundError(block_type)

  validation = validate_report(
    block_type,
    grid.rows,
    period_labels=[p.label for p in grid.periods],
    before_the_books=set()
    if report_def.is_received
    else columns_before_the_books(
      session,
      block_type,
      grid.periods,
      [resolve_entity_id(session, report_def.entity_id)],
    ),
    not_stated=_columns_not_stated(block_type, facts, grid.periods)
    if report_def.is_received
    else None,
  )

  # Abstract rows are presentation scaffolding carrying their descendants' sum.
  rows = [
    FactRowResponse(
      element_id=r.element_id,
      element_qname=r.element_qname,
      element_name=r.element_name,
      trait=r.classification,
      values=r.values,
      is_subtotal=r.is_subtotal,
      depth=r.depth,
      period_role=r.period_role,
    )
    for r in grid.rows
    if not r.is_abstract
  ]

  validation_resp = (
    ValidationCheckResponse(
      passed=validation.passed,
      status=validation.status,
      checks=validation.checks,
      failures=validation.failures,
      warnings=validation.warnings,
    )
    if validation
    else None
  )

  return StatementResponse(
    report_id=report_def.id,
    structure_id=grid.structure_id,
    structure_name=grid.structure_name,
    block_type=block_type,
    periods=[PeriodSpec(start=p.start, end=p.end, label=p.label) for p in grid.periods],
    rows=rows,
    validation=validation_resp,
    unmapped_count=grid.unmapped_count,
  )


# ── Live (ad-hoc OLTP) financial statement ────────────────────────────────


def _last_day_of_month(year: int, month: int) -> date:
  if month == 12:
    return date(year, 12, 31)
  return date(year, month + 1, 1) - timedelta(days=1)


def resolve_reporting_window(
  session: Session,
  *,
  period_start: date | None,
  period_end: date | None,
  period_type: str | None,
  fiscal_year: int | None,
) -> tuple[date, date]:
  """Pick a reporting window from fuzzy inputs.

  Explicit `period_start` / `period_end` always win. Otherwise the
  window is derived from `period_type`:

  - ``annual`` — fiscal year aligned on the graph's
    ``fiscal_year_start_month`` (January when no calendar exists).
    ``fiscal_year`` (the calendar year it starts in) selects which year;
    defaults to the fiscal year containing today.
  - ``quarterly`` — current calendar quarter (3 months).
  - anything else (``instant`` or unset) — current calendar month.
  """
  today = date.today()

  if period_end or period_start:
    end = period_end or _last_day_of_month(today.year, today.month)
    start = period_start or end.replace(day=1)
    return start, end

  if period_type == "annual":
    fy_start_month = get_fiscal_year_start_month(session)
    # Unnamed, the fiscal year containing today: one starting in July is
    # last calendar year's until July comes round.
    year = (
      fiscal_year
      if fiscal_year is not None
      else today.year - (today.month < fy_start_month)
    )
    start = date(year, fy_start_month, 1)
    end_year = year if fy_start_month == 1 else year + 1
    end_month = fy_start_month - 1 if fy_start_month > 1 else 12
    end = _last_day_of_month(end_year, end_month)
    return start, end

  if period_type == "quarterly":
    quarter = (today.month - 1) // 3
    q_start_month = quarter * 3 + 1
    start = date(today.year, q_start_month, 1)
    end = _last_day_of_month(today.year, q_start_month + 2)
    return start, end

  end = _last_day_of_month(today.year, today.month)
  start = end.replace(day=1)
  return start, end


def build_current_and_prior_periods(
  start: date, end: date, *, fiscal_year_start_month: int = 1
) -> list[FactPeriodSpec]:
  """Return [current, prior] period specs; the prior is the one
  ``_compute_prior_period`` names under the graph's fiscal year."""
  prior_start, prior_end = _compute_prior_period(
    start, end, fiscal_year_start_month=fiscal_year_start_month
  )
  return [
    FactPeriodSpec(start=start, end=end, label="Current"),
    FactPeriodSpec(start=prior_start, end=prior_end, label="Prior"),
  ]


class InvalidStatementScopeError(ValueError):
  """A scope that is not one of ``LIVE_STATEMENT_SCOPES``."""

  def __init__(self, scope: str) -> None:
    super().__init__(
      f"Unknown scope {scope!r}. Valid scopes: {', '.join(LIVE_STATEMENT_SCOPES)}."
    )


class CombinedViewOnParentOnlyError(ValueError):
  """A combined statement is read on the group parent, never on a subsidiary."""

  def __init__(self, entity_id: str) -> None:
    super().__init__(
      f"Entity {entity_id!r} is a subsidiary; the combined statement of the "
      "group is read on the group parent (omit entity_id)."
    )


def _combined_statement(
  session: Session,
  *,
  statement_type: str,
  periods: list[FactPeriodSpec],
  reporting_style_id: str,
  parent_id: str,
  consolidated: bool,
  line_slice: LineSlice | None = None,
  sources: StatementSources | None = None,
):
  """The group's statement under the parent's Style, summed row by row at
  the rs-gaap concepts, where every entity's own chart has been mapped: the
  parent and every operating entity consolidated in full, each for the
  periods it was a member, and — ``consolidated`` — the consolidation
  entity, whose entries are the worksheet's adjustments column (``combined``
  is the same sum without it). An equity-method or cost member is never
  summed. An entity with no mapping is left out; with none mapped at all
  the parent's error stands.

  Returns ``(grid, unmapped_count, combined_entity_ids, omitted)``, where
  ``omitted`` are the columns a member belongs to only part of, which the
  statement cannot state (``member_windows``).
  """
  base: FactGrid | None = None
  unmapped_count = 0
  combined: list[str] = []
  omitted: set[int] = set()
  first_error: CoaMappingNotFoundError | None = None
  for member in group_members(session, parent_id, consolidated=consolidated):
    windows, partial = member_windows(member, statement_type, periods)
    summed = [w is not None for w in windows]
    # An unmapped member is never summed, so it holds no column back.
    if partial and find_entity_mapping(session, member.id, BOOK_FRAMEWORK):
      omitted |= partial
    if not any(summed):
      continue
    try:
      grid, unmapped = generate_adhoc_private_statement(
        session,
        statement_type=statement_type,
        periods=[w or p for w, p in zip(windows, periods, strict=True)],
        reporting_style_id=reporting_style_id,
        entity_id=member.id,
        line_slice=line_slice,
        sources=sources,
        summed=summed,
        acquired_on=acquired_eve(session, member),
        left_on=left_eve(member),
        places_flows=True,
      )
    except CoaMappingNotFoundError as exc:
      first_error = first_error or exc
      continue
    if not all(summed):
      _keep_periods(grid, summed)
    combined.append(member.id)
    unmapped_count += unmapped
    if base is None:
      base = grid
      continue
    _add_into(base, grid)
  if base is None:
    assert first_error is not None
    raise first_error
  return base, unmapped_count, combined, omitted


_BEFORE_THE_BOOKS = (
  "Every column reaches back before the books begin; choose a window "
  "from the first month the books cover."
)
_NOTHING_TO_STATE = (
  "Every column spans a member joining or leaving the group, which a cash "
  "flow or equity statement cannot state; read the months on either side."
)


def _nothing_left_to_check(validation: ValidationResult, partly: set[int]) -> None:
  """A statement whose every column was left out: inconclusive, the check
  named for why the current column (the first) was — a member joining or
  leaving inside its window, or its window reaching back before the books
  begin. A comparative left out for the other reason does not decide it."""
  membership = 0 in partly
  validation.passed = False
  validation.status = "inconclusive"
  validation.checks = [
    "membership_change_in_window" if membership else "before_the_books"
  ]
  validation.warnings = [_NOTHING_TO_STATE if membership else _BEFORE_THE_BOOKS]


def _group_notices(
  session: Session, periods: list[FactPeriodSpec], *, consolidated: bool
) -> list[str]:
  """The warnings a group statement over ``periods`` carries: consolidating
  entries still drafts, and a month still in progress."""
  # Local import: the consolidation reads import this module.
  from robosystems.operations.roboledger.reads import consolidation

  return consolidation.consolidation_notices(
    session,
    min(p.start for p in periods),
    max(p.end for p in periods),
    consolidated=consolidated,
  )


def member_windows(
  member: GroupMember,
  statement_type: str,
  periods: list[FactPeriodSpec],
  *,
  leaving: bool = True,
) -> tuple[list[FactPeriodSpec | None], set[int]]:
  """Per column, the window a member is read over, None where it is not
  summed, and the columns it belongs to only part of that the statement
  cannot state. A balance sheet holds the members of the month it is struck
  in; an income statement sums a member's own months of the column; a cash
  flow or equity statement over part of a member's time would show balances
  arriving or leaving with no line for them (an acquisition, a
  deconsolidation), so that column is left out. The column opening the day
  after a member's last is read, for the cash and capital that leave with
  it — ``leaving`` false for an entity the sum never held, whose cash was
  never the group's."""
  windows: list[FactPeriodSpec | None] = []
  partial: set[int] = set()
  for i, p in enumerate(periods):
    if statement_type == "balance_sheet":
      held = membership_window(member, p.end.replace(day=1), p.end)
      windows.append(p if held is not None else None)
      continue
    window = membership_window(member, p.start, p.end)
    if window is None:
      # The column opening the day after a member's last: read for its cash
      # alone, so the group's cash flow lets it go where it left.
      leaves_here = (
        leaving
        and statement_type != "income_statement"
        and left_eve(member) == p.start - timedelta(days=1)
      )
      windows.append(p if leaves_here else None)
    elif window == (p.start, p.end):
      windows.append(p)
    elif statement_type == "income_statement":
      windows.append(FactPeriodSpec(start=window[0], end=window[1], label=p.label))
    else:
      partial.add(i)
      windows.append(None)
  return windows, partial


def _keep_periods(grid: FactGrid, summed: list[bool]) -> None:
  """Zero the columns of the periods the entity was not a member for, so a
  subsidiary that joined this period adds nothing to the prior column."""
  for row in grid.rows:
    row.values = [
      value if keep else 0.0 for value, keep in zip(row.values, summed, strict=False)
    ]


def _row_key(row: FactRow) -> tuple[str, str | None]:
  """A row's identity across grids: its concept, and on a roll-forward which
  of the two balances it is."""
  return row.element_qname, row.period_role


def _add_into(base: FactGrid, other: FactGrid) -> None:
  """Sum ``other``'s rows into ``base``'s, matched by concept (and on a
  roll-forward by which balance the row is). Both come from
  the same Style, and every row carries its place in that Style's full
  presentation order (``FactRow.position``), so a row only ``other`` has
  (the parent's was all-zero and dropped) is inserted where that order puts
  it — inside its subtotal, and a line like the noncontrolling-interest
  share above net income even when the entity that carries it rendered none
  of the subtotals in between. Adjacency in ``other``'s own sparse grid is
  not the order: the consolidation entity's income statement has no
  operating-income or pre-tax rows, and the share would have landed between
  them."""
  shared: dict[tuple[str, str | None], FactRow] = {}
  for row in base.rows:
    shared.setdefault(_row_key(row), row)
  for row in other.rows:
    target = shared.get(_row_key(row))
    if target is None:
      at = next(
        (i for i, r in enumerate(base.rows) if r.position > row.position),
        len(base.rows),
      )
      base.rows.insert(at, row)
      shared[_row_key(row)] = row
    else:
      target.values = [
        without_float_noise((a or 0.0) + (b or 0.0))
        if a is not None or b is not None
        else None
        for a, b in zip(target.values, row.values, strict=False)
      ]


@dataclass(frozen=True)
class _WorksheetEntity:
  member: GroupMember
  name: str
  # The entity's stored ``consolidation_method``; the parent's is ``none``.
  method: str
  ownership_pct: float | None
  is_parent: bool = False

  @property
  def kind(self) -> Literal["adjustments", "member", "not_summed"]:
    if self.member.role == "consolidation":
      return "adjustments"
    # The parent is in the sum by being the parent, whatever its record says.
    return "member" if self.is_parent or self.method == "full" else "not_summed"


def _worksheet_entities(session: Session, parent_id: str) -> list[_WorksheetEntity]:
  """Every own entity in worksheet order: the parent, the members
  consolidated in full by creation, the consolidation entity, then the
  members outside the sum."""
  rows = session.execute(
    text(
      "SELECT id, name, entity_role, consolidation_method, ownership_pct, "
      "       joined_on, left_on FROM entities "
      "WHERE source <> 'linked' "
      "ORDER BY (id <> :parent), "
      "  CASE WHEN entity_role = 'consolidation' THEN 1 "
      "       WHEN consolidation_method = 'full' THEN 0 ELSE 2 END, "
      "  created_at ASC, id ASC"
    ),
    {"parent": parent_id},
  ).all()
  return [
    _WorksheetEntity(
      member=GroupMember(
        str(row.id),
        str(row.entity_role),
        # The parent belongs to its own group for every period.
        None if row.id == parent_id else row.joined_on,
        None if row.id == parent_id else row.left_on,
      ),
      name=str(row.name),
      method=str(row.consolidation_method),
      ownership_pct=float(row.ownership_pct) if row.ownership_pct is not None else None,
      is_parent=row.id == parent_id,
    )
    for row in rows
  ]


def _sum_grids(grids: list[FactGrid]) -> FactGrid | None:
  """The row-by-row sum of ``grids``, leaving each of them untouched."""
  total: FactGrid | None = None
  for grid in grids:
    if total is None:
      total = copy.deepcopy(grid)
    else:
      _add_into(total, copy.deepcopy(grid))
  return total


def get_consolidation_worksheet(
  session: Session,
  *,
  graph_id: str,
  statement_type: str,
  period_start: date,
  period_end: date,
  limit: int = 1000,
) -> ConsolidationWorksheetResponse:
  """The group's statement for one window with the entity as the column:
  the parent and each member consolidated in full, their ``combined`` sum,
  the consolidation entity's adjustments, the ``consolidated`` total, and
  each equity-method or cost member beside the sum, never in it. Every
  column renders under the parent's Style; the totals are the same sums
  ``get_live_financial_statement`` reads for its two group scopes.

  Raises ``CoaMappingNotFoundError`` when no summed entity is mapped."""
  parent_id = resolve_entity_id(session, None)
  reporting_style_id = load_entity_reporting_style(session, parent_id)
  periods = build_current_and_prior_periods(
    period_start,
    period_end,
    fiscal_year_start_month=get_fiscal_year_start_month(session),
  )

  # Each list holds (column, grid), already in worksheet order.
  summed_columns: list[tuple[WorksheetColumn, FactGrid]] = []
  adjustment_columns: list[tuple[WorksheetColumn, FactGrid]] = []
  outside_columns: list[tuple[WorksheetColumn, FactGrid]] = []
  members: list[FactGrid] = []
  adjustments: list[FactGrid] = []
  unmapped_entity_ids: list[str] = []
  unmapped_count = 0
  first_error: CoaMappingNotFoundError | None = None
  partly: set[int] = set()
  summed_members: list[GroupMember] = []
  for entity in _worksheet_entities(session, parent_id):
    windows, partial = member_windows(
      entity.member, statement_type, periods, leaving=entity.kind != "not_summed"
    )
    summed = [w is not None for w in windows]
    # A member outside the sum matters only as its own column.
    needed = summed[0] if entity.kind == "not_summed" else any(summed)
    if (
      entity.kind != "not_summed"
      and partial
      and find_entity_mapping(session, entity.member.id, BOOK_FRAMEWORK)
    ):
      partly |= partial
    if not needed:
      continue
    try:
      grid, unmapped = generate_adhoc_private_statement(
        session,
        statement_type=statement_type,
        periods=[w or p for w, p in zip(windows, periods, strict=True)],
        reporting_style_id=reporting_style_id,
        entity_id=entity.member.id,
        acquired_on=acquired_eve(session, entity.member),
        left_on=left_eve(entity.member),
      )
    except CoaMappingNotFoundError as exc:
      first_error = first_error or exc
      unmapped_entity_ids.append(entity.member.id)
      continue
    if not all(summed):
      _keep_periods(grid, summed)
    kind = entity.kind
    if kind != "not_summed":
      unmapped_count += unmapped
      summed_members.append(entity.member)
      (members if kind == "member" else adjustments).append(grid)
    # The prior window still counts a member that joined in this one; only a
    # member for the window itself gets a column.
    if not summed[0]:
      continue
    column = WorksheetColumn(
      key=entity.member.id,
      label=entity.name,
      kind=kind,
      entity_id=entity.member.id,
      consolidation_method=entity.method,
      ownership_pct=entity.ownership_pct,
      in_sum=kind != "not_summed",
    )
    {
      "member": summed_columns,
      "adjustments": adjustment_columns,
      "not_summed": outside_columns,
    }[kind].append((column, grid))

  combined = _sum_grids(members)
  if combined is None:
    # The parent is summed for every period, so only its missing mapping
    # leaves nothing to sum.
    raise first_error or CoaMappingNotFoundError(
      "No CoA→GAAP mapping found. Run the mapping workflow first."
    )
  consolidated = _sum_grids([combined, *adjustments])
  assert consolidated is not None
  ordered = [
    *summed_columns,
    (
      WorksheetColumn(key="combined", label="Combined", kind="combined", in_sum=True),
      combined,
    ),
    *adjustment_columns,
    (
      WorksheetColumn(
        key="consolidated", label="Consolidated", kind="consolidated", in_sum=True
      ),
      consolidated,
    ),
    *outside_columns,
  ]

  # The live statement's omissions: a column it would leave out is not a
  # total here either.
  window = periods[0]
  omitted = partly | group_columns_before_the_books(
    session, statement_type, periods, summed_members
  )
  if omitted:
    kept = [i for i in range(len(periods)) if i not in omitted]
    for _, grid in ordered:
      for row in grid.rows:
        row.values = [row.values[i] for i in kept if i < len(row.values)]
  omitted_periods = [periods[i] for i in sorted(omitted)]
  periods = [p for i, p in enumerate(periods) if i not in omitted]

  validation = validate_report(
    statement_type,
    consolidated.rows,
    period_labels=[p.label for p in periods],
    warnings=consolidated.warnings,
  )
  if 0 in omitted:
    _nothing_left_to_check(validation, partly)
  else:
    validation.warnings.extend(_group_notices(session, [window], consolidated=True))

  # Every column's lines in the Style's order: the consolidated sum and the
  # members outside it hold each line once, where the Style puts it.
  skeleton = _sum_grids([consolidated, *(g for _, g in outside_columns)])
  assert skeleton is not None
  by_column = [{_row_key(r): r for r in g.rows} for _, g in ordered]
  rows: list[WorksheetRow] = []
  for line in [] if 0 in omitted else skeleton.rows:
    if line.is_abstract:
      continue
    values: list[float | None] = []
    for index in by_column:
      found = index.get(_row_key(line))
      values.append(found.values[0] if found is not None and found.values else 0.0)
    if line.period_role is None and not any(v for v in values):
      continue
    rows.append(
      WorksheetRow(
        qname=line.element_qname,
        name=line.element_name,
        trait=line.classification,
        values=values,
        depth=line.depth,
        is_subtotal=line.is_subtotal,
        period_role=line.period_role,
      )
    )

  truncated = len(rows) > limit
  return ConsolidationWorksheetResponse(
    graph_id=graph_id,
    entity_id=parent_id,
    statement_type=statement_type,
    period=PeriodSpec(start=window.start, end=window.end, label=window.label),
    omitted_periods=[
      PeriodSpec(start=p.start, end=p.end, label=p.label) for p in omitted_periods
    ],
    columns=[c for c, _ in ordered],
    rows=rows[:limit],
    validation=ValidationCheckResponse(
      passed=validation.passed,
      status=validation.status,
      checks=validation.checks,
      failures=validation.failures,
      warnings=validation.warnings,
    ),
    unmapped_entity_ids=unmapped_entity_ids,
    unmapped_count=unmapped_count,
    truncated=truncated,
  )


class DimensionalStatementError(ValueError):
  """A management slice asked of a statement it cannot slice, or of an axis or
  member the graph does not have."""


@dataclass
class _Rendered:
  grid: FactGrid
  unmapped_count: int
  combined_entity_ids: list[str]
  # Columns a member belongs to only part of (group scopes).
  partly: set[int]


def _render_live(
  session: Session,
  *,
  statement_type: str,
  periods: list[FactPeriodSpec],
  reporting_style_id: str,
  entity_id: str,
  scope: str,
  line_slice: LineSlice | None = None,
  sources: StatementSources | None = None,
) -> _Rendered:
  if scope != "entity":
    grid, unmapped_count, combined_entity_ids, partly = _combined_statement(
      session,
      statement_type=statement_type,
      periods=periods,
      reporting_style_id=reporting_style_id,
      parent_id=entity_id,
      consolidated=scope == "consolidated",
      line_slice=line_slice,
      sources=sources,
    )
    return _Rendered(grid, unmapped_count, combined_entity_ids, partly)
  grid, unmapped_count = generate_adhoc_private_statement(
    session,
    statement_type=statement_type,
    periods=periods,
    reporting_style_id=reporting_style_id,
    entity_id=entity_id,
    line_slice=line_slice,
    sources=sources,
  )
  return _Rendered(grid, unmapped_count, [], set())


def _check_dimension(
  session: Session, statement_type: str, dimension: StatementDimension
) -> None:
  if statement_type != "income_statement":
    raise DimensionalStatementError(
      "A statement is read by dimension on the income statement only: the "
      "cash and equity lines a balance sheet, cash flow or equity statement "
      "sums are not tagged. Read the trial balance by dimension for balances."
    )
  if dimension.type in RESERVED_DIMENSION_TYPES:
    raise DimensionalStatementError(
      f"The {dimension.type} axis tags forecast facts, not ledger lines."
    )
  if dimension.member_id in (None, UNALLOCATED):
    return
  member = session.get(Dimension, dimension.member_id)
  if member is None or member.dimension_type != dimension.type:
    raise DimensionalStatementError(
      f"No {dimension.type} member {dimension.member_id}."
    )


def _slice_of(dimension: StatementDimension) -> LineSlice:
  member = dimension.member_id
  return LineSlice(dimension.type, None if member == UNALLOCATED else member)


def _members_in_window(
  session: Session,
  dimension_type: str,
  entity_ids: list[str],
  start: date,
  end: date,
) -> list[tuple[str, str]]:
  """The axis's members on landed lines of these entities in the window, by
  name: the columns of a statement read by member."""
  rows = session.execute(
    text("""
      SELECT DISTINCT d.id, d.name
      FROM dimensions d
      JOIN line_item_dimensions lid ON lid.dimension_id = d.id
      JOIN line_items li ON li.id = lid.line_item_id
      JOIN entries e ON e.id = li.entry_id
      WHERE d.dimension_type = :dimension_type
        AND e.status IN :landed_entry_statuses
        AND e.entity_id = ANY(:entity_ids)
        AND e.posting_date BETWEEN :start AND :end
      ORDER BY d.name, d.id
    """).bindparams(landed_entry_bindparam()),
    {
      "dimension_type": dimension_type,
      "entity_ids": entity_ids,
      "start": start,
      "end": end,
    },
  ).all()
  return [(str(r.id), r.name) for r in rows]


def _by_member(
  session: Session,
  *,
  statement_type: str,
  window: FactPeriodSpec,
  reporting_style_id: str,
  entity_id: str,
  scope: str,
  dimension_type: str,
) -> tuple[_Rendered, list[StatementDimensionColumn], list[str]]:
  """One column per member, then Unallocated, then Total, for one window,
  and the rows whose members plus Unallocated miss the Total."""
  total = _render_live(
    session,
    statement_type=statement_type,
    periods=[window],
    reporting_style_id=reporting_style_id,
    entity_id=entity_id,
    scope=scope,
  )
  entity_ids = total.combined_entity_ids or [entity_id]
  columns = [
    StatementDimensionColumn(member_id=member_id, name=name)
    for member_id, name in _members_in_window(
      session, dimension_type, entity_ids, window.start, window.end
    )
  ]
  columns.append(StatementDimensionColumn(member_id=UNALLOCATED, name="Unallocated"))
  values: dict[tuple[str, str | None], list[float]] = {
    _row_key(row): [] for row in total.grid.rows
  }
  for column in columns:
    sliced = _render_live(
      session,
      statement_type=statement_type,
      periods=[window],
      reporting_style_id=reporting_style_id,
      entity_id=entity_id,
      scope=scope,
      line_slice=LineSlice(
        dimension_type,
        None if column.member_id == UNALLOCATED else column.member_id,
      ),
    )
    by_key = {_row_key(row): row.values for row in sliced.grid.rows}
    for key, row_values in values.items():
      found = by_key.get(key) or [0.0]
      row_values.append(float(found[0] or 0.0))
  # A member tagged only on balance-sheet lines has nothing on this statement.
  kept = [
    i
    for i, column in enumerate(columns)
    if column.member_id == UNALLOCATED
    or any(row_values[i] != 0.0 for row_values in values.values())
  ]
  columns = [columns[i] for i in kept]
  for key, row_values in values.items():
    values[key] = [row_values[i] for i in kept]
  columns.append(StatementDimensionColumn(member_id=None, name="Total"))
  differences: list[str] = []
  for row in total.grid.rows:
    row_total = float((row.values or [0.0])[0] or 0.0)
    parts = values[_row_key(row)]
    if abs(sum(parts) - row_total) > 0.005:
      differences.append(row.element_qname)
    row.values = [*parts, row_total]
  return total, columns, differences


def _source_accounts(
  session: Session, sources: StatementSources
) -> dict[str, tuple[str | None, str]]:
  """Each source account's code and name."""
  ids = {
    account_id
    for cells in sources.by_concept.values()
    for cell in cells
    for _, account_id in cell
  }
  if not ids:
    return {}
  rows = session.execute(
    select(Element.id, Element.code, Element.name).where(Element.id.in_(ids))
  ).all()
  return {str(r.id): (r.code, r.name) for r in rows}


def _row_sources(
  row: FactRow,
  keep: list[int],
  sources: StatementSources,
  accounts: dict[str, tuple[str | None, str]],
) -> tuple[Literal["accounts", "subtotal", "computed"], list[list[StatementRowSource]]]:
  """A row's origin and, per kept column, the accounts that sum to its
  figure. A column whose accounts miss the figure (a flow, a derivation
  sharing the concept) lists none rather than lines it did not sum."""
  empty: list[list[StatementRowSource]] = [[] for _ in row.values]
  if row.is_subtotal:
    return "subtotal", empty
  cells = sources.by_concept.get(row.element_qname)
  if cells is None or row.period_role is not None:
    return "computed", empty
  listed: list[list[StatementRowSource]] = []
  for value, index in zip(row.values, keep, strict=False):
    cell = cells[index]
    if value is None or abs(sum(cell.values()) - value) > 0.005:
      listed.append([])
      continue
    column: list[StatementRowSource] = []
    for (entity_id, account_id), amount in sorted(
      cell.items(), key=lambda item: -abs(item[1])
    ):
      if amount == 0.0:
        continue
      code, name = accounts.get(account_id, (None, account_id))
      column.append(
        StatementRowSource(
          entity_id=entity_id,
          account_id=account_id,
          code=code,
          name=name,
          value=round(amount, 2),
        )
      )
    listed.append(column)
  return ("accounts" if any(listed) else "computed"), listed


def get_live_financial_statement(
  session: Session,
  *,
  graph_id: str,
  statement_type: str,
  period_start: date,
  period_end: date,
  limit: int = 1000,
  reporting_style_id: str | None = None,
  entity_id: str | None = None,
  consolidated: bool = False,
  scope: str | None = None,
  dimension: StatementDimension | None = None,
  include_sources: bool = False,
) -> LiveFinancialStatementResponse:
  """Render a current + prior ad-hoc statement from OLTP data: ``scope``
  ``entity`` (the default) is one entity's books, default the group
  parent's; ``combined`` sums the parent and every member consolidated in
  full under the parent's Style, per concept, for the months each was a
  member — the pre-adjustment total, nothing eliminated; ``consolidated``
  adds the consolidation entity, whose entries are the adjustments column.
  ``consolidated=True`` is the older spelling of ``scope="consolidated"``.

  ``dimension`` slices an income statement by a management dimension: with
  a ``member_id``, that member's lines only (``unallocated``: the lines no
  member of the axis tags), current and prior; without one, the current
  window with one column per member, then Unallocated, then Total, and
  whether every row's members plus Unallocated equal its Total.

  ``include_sources`` adds each row's ``origin`` and, per column, the
  accounts its figure was summed from, keyed by the entity whose books hold
  them. A column's accounts are listed only when they add up to the figure.

  Drops abstract and all-zero rows and caps at ``limit`` (``truncated``).
  ``reporting_style_id`` defaults to the entity's Style. Raises
  ``CoaMappingNotFoundError`` when no CoA→GAAP mapping exists,
  ``CombinedViewOnParentOnlyError`` for a group scope on a subsidiary,
  ``InvalidStatementScopeError`` for a scope not in ``LIVE_STATEMENT_SCOPES``,
  and ``DimensionalStatementError`` for a slice of another statement, a
  reserved axis, or a member not of the axis.
  """
  scope = scope or ("consolidated" if consolidated else "entity")
  if scope not in LIVE_STATEMENT_SCOPES:
    raise InvalidStatementScopeError(scope)
  if dimension is not None:
    _check_dimension(session, statement_type, dimension)
    if include_sources and dimension.member_id is None:
      raise DimensionalStatementError(
        "A statement read by column has members for columns, not periods; "
        "ask one member's sources with `member_id`."
      )
  entity_id = resolve_entity_id(session, entity_id)
  if reporting_style_id is None:
    reporting_style_id = load_entity_reporting_style(session, entity_id)
  if scope != "entity" and not is_group_parent(session, entity_id):
    raise CombinedViewOnParentOnlyError(entity_id)
  periods = build_current_and_prior_periods(
    period_start,
    period_end,
    fiscal_year_start_month=get_fiscal_year_start_month(session),
  )
  by_member = dimension is not None and dimension.member_id is None
  columns: list[StatementDimensionColumn] = []
  differences: list[str] = []
  sources = StatementSources(len(periods)) if include_sources else None
  if by_member:
    assert dimension is not None
    periods = periods[:1]
    rendered, columns, differences = _by_member(
      session,
      statement_type=statement_type,
      window=periods[0],
      reporting_style_id=reporting_style_id,
      entity_id=entity_id,
      scope=scope,
      dimension_type=dimension.type,
    )
  else:
    rendered = _render_live(
      session,
      statement_type=statement_type,
      periods=periods,
      reporting_style_id=reporting_style_id,
      entity_id=entity_id,
      scope=scope,
      line_slice=_slice_of(dimension) if dimension is not None else None,
      sources=sources,
    )
  grid = rendered.grid
  unmapped_count = rendered.unmapped_count
  combined_entity_ids = rendered.combined_entity_ids
  partly = rendered.partly
  # Left out rather than rendered.
  if scope != "entity":
    omitted = partly | group_columns_before_the_books(
      session,
      statement_type,
      periods,
      [
        m
        for m in group_members(session, entity_id, consolidated=scope == "consolidated")
        if m.id in combined_entity_ids
      ],
    )
  else:
    omitted = columns_before_the_books(session, statement_type, periods, [entity_id])
  keep = list(range(len(periods)))
  if by_member:
    # One window spread across the members: its columns stand or fall together.
    if omitted:
      for row in grid.rows:
        row.values = []
      omitted_periods = list(periods)
      columns = []
      differences = []
      periods = []
    else:
      omitted_periods = []
      periods = [
        FactPeriodSpec(start=periods[0].start, end=periods[0].end, label=c.name)
        for c in columns
      ]
  elif omitted:
    keep = [i for i in range(len(periods)) if i not in omitted]
    for row in grid.rows:
      row.values = [row.values[i] for i in keep if i < len(row.values)]
    omitted_periods = [periods[i] for i in sorted(omitted)]
    periods = [periods[i] for i in keep]
  else:
    omitted_periods = []
  accounts = _source_accounts(session, sources) if sources is not None else {}

  # Validate the full grid: all-zero children still foot their subtotals.
  validation = validate_report(
    statement_type,
    grid.rows,
    period_labels=[p.label for p in periods],
    warnings=grid.warnings,
  )
  if not periods:
    # Nothing left to check is not a pass.
    _nothing_left_to_check(validation, partly)
  elif scope != "entity":
    validation.warnings.extend(
      _group_notices(session, periods, consolidated=scope == "consolidated")
    )

  facts: list[LiveStatementFactRow] = []
  for row in grid.rows:
    # Abstract rows duplicate the concrete subtotal beneath them.
    if row.is_abstract:
      continue
    values = row.values
    # A roll-forward's balances stay even at zero: a company's first period
    # opens on nothing.
    if row.period_role is None and not any(v != 0.0 for v in values):
      continue
    origin, row_sources = (
      _row_sources(row, keep, sources, accounts)
      if sources is not None
      else (None, None)
    )
    facts.append(
      LiveStatementFactRow(
        qname=row.element_qname,
        name=row.element_name,
        trait=row.classification,
        values=values,
        depth=row.depth,
        is_subtotal=row.is_subtotal,
        period_role=row.period_role,
        origin=origin,
        sources=row_sources,
      )
    )

  truncated = len(facts) > limit
  if truncated:
    facts = facts[:limit]

  return LiveFinancialStatementResponse(
    graph_id=graph_id,
    entity_id=entity_id,
    scope=scope,
    consolidated=scope != "entity",
    combined_entity_ids=combined_entity_ids,
    statement_type=statement_type,
    periods=[PeriodSpec(start=p.start, end=p.end, label=p.label) for p in periods],
    omitted_periods=[
      PeriodSpec(start=p.start, end=p.end, label=p.label) for p in omitted_periods
    ],
    facts=facts,
    fact_count=len(facts),
    validation=ValidationCheckResponse(
      passed=validation.passed,
      status=validation.status,
      checks=validation.checks,
      failures=validation.failures,
      warnings=validation.warnings,
    ),
    unmapped_count=unmapped_count,
    truncated=truncated,
    dimension=(
      StatementDimensionResponse(
        type=dimension.type,
        member_id=dimension.member_id,
        columns=columns,
        ties_out=not differences if columns else None,
        differences=differences,
      )
      if dimension is not None
      else None
    ),
  )
