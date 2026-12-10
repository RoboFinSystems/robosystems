"""Reads over standardization: the graph's frameworks, a company's mapping,
how a standardized report was made, its adjusted view, and the failing totals
of a received report with their dispositions.

Three of them return exactly what an operation returns when it is given
nothing to record, by calling the same function, so a read and its operation
cannot disagree.
"""

from __future__ import annotations

from datetime import date
from typing import Any

from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.orm import Session

from robosystems.models.api.extensions.investor import (
  AdjustReportRequest,
  AdjustReportResponse,
  DisposeCheckRequest,
  DisposeCheckResponse,
  FrameworkListResponse,
  FrameworkStatement,
  FrameworkSummary,
  PreviewReportMappingRequest,
  PreviewReportMappingResponse,
  ReportMappingListResponse,
  ReportMappingSummary,
  StandardizationCheck,
  StandardizationRecord,
  StandardizationRecordPeriod,
  UnaccountedValue,
)
from robosystems.models.extensions import Report, Structure, Taxonomy
from robosystems.models.extensions.entity import Entity
from robosystems.operations.roboinvestor.commands.adjust import adjust_report
from robosystems.operations.roboinvestor.commands.dispositions import dispose_check
from robosystems.operations.roboinvestor.commands.review import preview_report_mapping
from robosystems.operations.roboinvestor.commands.standardize import (
  MAPPING_KIND,
  _target,
)

FRAMEWORK_TAXONOMY_TYPE = "custom_ontology"


def _mappings(session: Session) -> list[Structure]:
  rows = session.execute(
    select(Structure)
    .where(Structure.block_type == "custom", Structure.entity_id.is_not(None))
    .order_by(Structure.created_at, Structure.id)
  ).scalars()
  return [s for s in rows if (s.metadata_ or {}).get("kind") == MAPPING_KIND]


def list_frameworks(session: Session) -> FrameworkListResponse:
  """The graph's own frameworks: custom taxonomies with a statement."""
  mapped: dict[str, int] = {}
  for mapping in _mappings(session):
    mapped[str(mapping.taxonomy_id)] = mapped.get(str(mapping.taxonomy_id), 0) + 1
  out: list[FrameworkSummary] = []
  for taxonomy in session.execute(
    select(Taxonomy)
    .where(Taxonomy.taxonomy_type == FRAMEWORK_TAXONOMY_TYPE)
    .order_by(Taxonomy.name, Taxonomy.id)
  ).scalars():
    target = _target(session, taxonomy)
    if not target.statements:
      continue
    metric_blocks = session.execute(
      select(Structure)
      .where(Structure.taxonomy_id == taxonomy.id, Structure.block_type == "metric")
      .order_by(Structure.created_at, Structure.id)
    ).scalars()
    out.append(
      FrameworkSummary(
        id=str(taxonomy.id),
        name=str(taxonomy.name),
        version=taxonomy.version,
        statements=[
          FrameworkStatement(
            id=str(structure.id),
            name=str(structure.name),
            block_type=str(structure.block_type),
            element_count=len(listed),
          )
          for structure, listed in target.statements
        ],
        metric_blocks=[
          FrameworkStatement(
            id=str(block.id),
            name=str(block.name),
            block_type="metric",
            element_count=0,
          )
          for block in metric_blocks
        ],
        line_count=len(target.lines),
        total_count=len(target.totals),
        mapping_count=mapped.get(str(taxonomy.id), 0),
      )
    )
  return FrameworkListResponse(frameworks=out)


def list_report_mappings(
  session: Session,
  entity_id: str | None = None,
  taxonomy_id: str | None = None,
) -> ReportMappingListResponse:
  """Each company's mapping, without its rules; one company's, or one
  framework's, when asked."""
  names = {
    str(entity.id): str(entity.name)
    for entity in session.execute(select(Entity)).scalars()
  }
  out: list[ReportMappingSummary] = []
  for mapping in _mappings(session):
    if entity_id is not None and str(mapping.entity_id) != entity_id:
      continue
    if taxonomy_id is not None and str(mapping.taxonomy_id) != taxonomy_id:
      continue
    meta: dict[str, Any] = mapping.metadata_ or {}
    rules = meta.get("rules")
    out.append(
      ReportMappingSummary(
        mapping_id=str(mapping.id),
        entity_id=str(mapping.entity_id),
        entity_name=names.get(str(mapping.entity_id)),
        target_taxonomy_id=str(mapping.taxonomy_id),
        version=int(meta.get("version", 0)),
        status=str(meta.get("status", "draft")),
        reviewed_by=meta.get("reviewed_by"),
        reviewed_at=meta.get("reviewed_at"),
        rule_count=len(rules) if isinstance(rules, dict) else 0,
      )
    )
  out.sort(key=lambda m: (m.entity_name or "", m.mapping_id))
  return ReportMappingListResponse(mappings=out)


def get_report_mapping(
  session: Session,
  mapping_id: str,
  report_id: str | None,
  read_by: str,
  graph_id: str,
  face_sections: list[str] | None = None,
) -> PreviewReportMappingResponse:
  """A mapping as a reviewer reads it; with a report, each value by period
  and the checks of a dry run. ``face_sections`` names the report's primary
  statements where its sections do not say which they are. Raises
  ``StandardizeError`` for a mapping or report that is not there."""
  return preview_report_mapping(
    session,
    PreviewReportMappingRequest(
      mapping_id=mapping_id, report_id=report_id, face_sections=face_sections or []
    ),
    read_by,
    graph_id,
  )


def _named(model: type[BaseModel], rows: Any) -> list[dict[str, Any]]:
  """Stored rows cut to the fields the model names: the record is read as it
  was written, by whatever version wrote it."""
  return [
    {key: value for key, value in row.items() if key in model.model_fields}
    for row in rows or []
    if isinstance(row, dict)
  ]


def get_standardization(
  session: Session, report_id: str
) -> StandardizationRecord | None:
  """How a standardized report was made; None for a report that is not one."""
  report = session.get(Report, report_id)
  made = (report.metadata_ or {}).get("standardization") if report else None
  if report is None or not isinstance(made, dict):
    return None
  source_id = made.get("source_report_id")
  return StandardizationRecord.model_validate(
    {
      "report_id": str(report.id),
      "source_missing": bool(source_id) and session.get(Report, source_id) is None,
      "entity_id": str(report.entity_id) if report.entity_id else None,
      "period_end": report.period_end,
      **{
        key: made.get(key)
        for key in (
          "source_report_id",
          "mapping_id",
          "mapping_version",
          "mapping_status",
          "target_taxonomy_id",
          "target_version",
        )
      },
      "checks": _named(StandardizationCheck, made.get("checks")),
      "left": _named(UnaccountedValue, made.get("left")),
      "problems": made.get("problems") or [],
      "warnings": made.get("warnings") or [],
      "earlier_periods": [
        {**period, "checks": _named(StandardizationCheck, period.get("checks"))}
        for period in _named(StandardizationRecordPeriod, made.get("earlier_periods"))
      ],
      "coverage": made.get("coverage") or {},
    }
  )


def get_adjusted_report(
  session: Session, report_id: str, period_end: date | None, read_by: str
) -> AdjustReportResponse:
  """A period's adjustments, the lines and totals they move and the metrics
  reported and adjusted. Writes nothing. Raises ``StandardizeError`` for a
  report that is not a standardized one or a period it does not state."""
  return adjust_report(
    session, AdjustReportRequest(report_id=report_id, period_end=period_end), read_by
  )


def get_check_dispositions(
  session: Session, report_id: str, read_by: str
) -> DisposeCheckResponse:
  """A received report's failing totals with what stands on each. Writes
  nothing. Raises ``DispositionError`` for a report that is not here."""
  return dispose_check(session, DisposeCheckRequest(report_id=report_id), read_by)


__all__ = [
  "get_adjusted_report",
  "get_check_dispositions",
  "get_report_mapping",
  "get_standardization",
  "list_frameworks",
  "list_report_mappings",
]
