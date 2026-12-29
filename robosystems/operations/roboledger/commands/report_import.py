"""Import a report from its serialization: a holon in, rows out.

The file is the record of what was received and the rows are downstream of
it: it is read, checked, stored whole under the report's bundle key, and only
then projected into the tenant. Concepts and structures go through the
reporting-extension command rather than being written here, so a received
report's vocabulary is an ordinary extension of the library; this module
writes the report, its fact sets and its facts.
"""

from __future__ import annotations

import hashlib
from collections.abc import Collection
from dataclasses import dataclass, field
from datetime import date
from typing import Any, cast

from sqlalchemy import delete, event, exists, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session, aliased
from xbrlkit.check import check_report
from xbrlkit.information_block import InformationBlock
from xbrlkit.model import Arc, Concept, Network, Unit, XbrlFact, XbrlModel

from robosystems.config import env
from robosystems.config.storage.graph import (
  REPORT_ANCHOR_EXTENSION,
  get_report_bundle_key,
  get_report_bundle_uri,
)
from robosystems.db.results import core_table
from robosystems.models.api.fact_provenance import AssertedProvenance
from robosystems.models.api.taxonomy_block import (
  CreateTaxonomyBlockRequest,
  ElementItemType,
  TaxonomyBlockAssociationRequest,
  TaxonomyBlockElementRequest,
  TaxonomyBlockStructureRequest,
  UpdateTaxonomyBlockRequest,
)
from robosystems.models.extensions import (
  Association,
  Element,
  Fact,
  FactSet,
  LineItem,
  Report,
  Structure,
  Taxonomy,
)
from robosystems.models.extensions.dimension import Dimension
from robosystems.models.extensions.entity import Entity
from robosystems.models.extensions.roboledger.dimension_junctions import (
  fact_dimensions,
)
from robosystems.operations.aws.s3 import S3Client
from robosystems.operations.information_block.units import stored_unit
from robosystems.operations.roboledger.fact_set import create_fact_set
from robosystems.operations.roboledger.line_dimensions import (
  REPORT_DIMENSION_TYPES,
  REPORT_EXPLICIT_DIMENSION,
  REPORT_TYPED_DIMENSION,
)
from robosystems.operations.roboledger.report_budget import (
  Rehearsal,
  loading,
  rehearse,
)
from robosystems.operations.roboledger.report_work import (
  ReportImportRefusedError,
)
from robosystems.operations.roboledger.report_work import Sections as _Sections
from robosystems.operations.roboledger.report_work import breakdowns as _breakdowns
from robosystems.operations.roboledger.report_work import loadable as _loadable
from robosystems.operations.roboledger.report_work import members as _members
from robosystems.operations.roboledger.report_work import plan_sections as _sections
from robosystems.operations.roboledger.report_work import read_holon as _read
from robosystems.operations.taxonomy_block import reporting_extension
from robosystems.taxonomy.writer import pull_library_elements
from robosystems.utils.ulid import generate_prefixed_ulid

# The door a fact came through, on its provenance.
UPLOAD_SOURCE_SYSTEM = "report_upload"
SHARE_SOURCE_SYSTEM = "cross_graph_share"
# The library a received report's own concepts extend.
BOOK_STANDARD = "rs-gaap"
RECEIVED_ELEMENT_SOURCE = "linked"
RECEIVED_TAXONOMY_NAME = "Received Reports"
RECEIVED_TAXONOMY_KEY = "received_reports"
# The author the library seed writes on every row it owns.
LIBRARY_SEEDER = "library-seeder"
HOLON_MEDIA_TYPE = "application/ld+json"

_STATEMENT_BLOCK_TYPES = frozenset(
  {"balance_sheet", "income_statement", "cash_flow_statement", "equity_statement"}
)
# Any other section is read as a disclosure: the one other type a report
# package renders from presentation arcs and facts alone.
_DISCLOSURE_BLOCK_TYPE = "regulatory_disclosure"
_TEXT_BLOCK_ITEM = "textBlockItemType"
# XBRL states a text block as escaped HTML.
_TEXT_BLOCK_MEDIA_TYPE = "text/html"
_STRUCTURE_BLOCK_TYPES = _STATEMENT_BLOCK_TYPES | {_DISCLOSURE_BLOCK_TYPE}


# What the check calls a total that differs from its terms. A statement that
# does not balance, or members that do not sum, is not one: nothing stands as
# a failed rule for it once loaded, so it is still refused.
FOOTING_CODES = frozenset({"does_not_foot"})


class ReportImportEntityNotFoundError(Exception):
  """The entity the report is to hang on is not in this graph."""


# The code of the refusal for a report the entity already holds, where the
# caller asked that a report already held be kept.
ALREADY_HELD = "already_held"


def _already_held(
  entity_name: str, period_end: date, kind: str, report_ids: list[str]
) -> ReportImportRefusedError:
  return ReportImportRefusedError(
    [
      {
        "code": ALREADY_HELD,
        "report_ids": report_ids,
        "message": (
          f"'{entity_name}' already holds a report of kind '{kind}' for the "
          f"period to {period_end.isoformat()}: {', '.join(report_ids)}. It "
          "was kept and nothing was loaded, because `replace_existing` is "
          "false. A call with `dry_run` and without it writes nothing and "
          "names what a load would replace and the standardized reports made "
          "from it."
        ),
      }
    ]
  )


@dataclass
class ImportedReport:
  report_id: str
  entity_id: str
  period_end: date
  kind: str
  fact_count: int
  structure_count: int
  concepts_added: list[str] = field(default_factory=list)
  # Of ``fact_count``, the facts that belong to a breakdown: a member of an
  # axis, or a name on a typed one.
  breakdown_fact_count: int = 0
  # Breakdown facts left in the stored file: a nil value, or a second
  # statement of one already loaded.
  dimensional_facts_not_loaded: int = 0
  calculations_checked: int = 0
  members_checked: int = 0
  balance_checked: bool = False
  dry_run: bool = False
  # Reports this one replaced; their stored files go when this commits. On a
  # dry run, the reports a load would replace.
  replaced_report_ids: list[str] = field(default_factory=list)
  # Totals that did not foot to their terms, where the caller asked for them
  # to be recorded and not refused.
  footing_differences: list[dict[str, Any]] = field(default_factory=list)
  # The report's own totals, each checked against its terms by the rules
  # engine: how many passed, failed or had nothing to check, and the failures.
  totals_checked: dict[str, int] = field(default_factory=dict)
  totals_failed: list[dict[str, Any]] = field(default_factory=list)


def import_report(
  session: Session,
  graph_id: str,
  *,
  holon_text: str,
  entity_id: str,
  created_by: str,
  name: str | None = None,
  expected_facts: int | None = None,
  require_source: bool = False,
  check_breakdowns: bool = False,
  sum_member_axes: Collection[str] = (),
  record_footing_differences: bool = False,
  dry_run: bool = False,
  replace_existing: bool = True,
  rehearsal: Rehearsal | None = None,
) -> ImportedReport:
  """Load one holon onto ``entity_id`` as an ``uploaded`` report.

  ``check_breakdowns`` foots every breakdown as well as the totals, and
  ``sum_member_axes`` names the axes whose members add up; both are for a
  report stated in columns, and a filing's breakdowns seldom pass either.

  A second import for the same entity, period end and kind replaces the
  first and names it in ``replaced_report_ids``; a dry run names there what
  a load would replace. With ``replace_existing`` off it is refused
  instead (``ALREADY_HELD``), dry run or not, and writes nothing.
  Raises ``ReportImportRefusedError`` with the reasons when the file
  cannot be read or does not check, and writes nothing.
  ``record_footing_differences`` loads a report whose only failures are totals
  that do not foot, keeping each on the report: a filing as filed is its
  filer's statement, and where its own arithmetic differs is a finding about
  it, not a reason to hold none of it.

  Every total the report states is then a rule on its section (a roll-up,
  with the room its own rounding needs) and is evaluated, so a total that
  does not foot is a failed verification result on the section it is in,
  read the way an authored report's checks are. ``dry_run`` checks
  the file and says what would load, writing nothing. Does not commit.

  The report's work is rehearsed under its budget before any of it is done
  here, a dry run's included. ``rehearsal`` is that result when the caller
  has it already, having built ``holon_text`` under the same budget.
  """
  if rehearsal is None or rehearsal.holon_text != holon_text:
    rehearse(
      holon=holon_text,
      check={
        "dimensional": check_breakdowns,
        "sum_members": sorted(sum_member_axes),
      },
    )
  with loading():
    return _import_rehearsed(
      session,
      graph_id,
      holon_text=holon_text,
      entity_id=entity_id,
      created_by=created_by,
      name=name,
      expected_facts=expected_facts,
      require_source=require_source,
      check_breakdowns=check_breakdowns,
      sum_member_axes=sum_member_axes,
      record_footing_differences=record_footing_differences,
      dry_run=dry_run,
      replace_existing=replace_existing,
    )


def _import_rehearsed(
  session: Session,
  graph_id: str,
  *,
  holon_text: str,
  entity_id: str,
  created_by: str,
  name: str | None = None,
  replace_existing: bool = True,
  expected_facts: int | None = None,
  require_source: bool = False,
  check_breakdowns: bool = False,
  sum_member_axes: Collection[str] = (),
  record_footing_differences: bool = False,
  dry_run: bool = False,
) -> ImportedReport:
  """The import itself, for a report that fits its budget."""
  model = _read(holon_text)
  verdict = check_report(
    model,
    expected_facts=expected_facts,
    require_source=require_source,
    dimensional=check_breakdowns,
    sum_members=list(sum_member_axes) or False,
  )
  differences: list[dict[str, Any]] = []
  if not verdict.ok:
    problems = [p.to_dict() for p in verdict.problems]
    if record_footing_differences:
      differences = [p for p in problems if p.get("code") in FOOTING_CODES]
      problems = [p for p in problems if p.get("code") not in FOOTING_CODES]
    if problems:
      raise ReportImportRefusedError(problems)

  # Locked for the import, so two for one company cannot both find nothing
  # to replace and leave the period with two reports.
  entity = session.get(Entity, entity_id, with_for_update=not dry_run)
  if entity is None:
    raise ReportImportEntityNotFoundError(f"Entity '{entity_id}' is not in this graph.")
  # A received report is about an outside company. One of the graph's own
  # entities reports from its ledger, and a report loaded onto it would be
  # read as its own figures.
  if entity.source != "linked":
    raise ReportImportRefusedError(
      [
        {
          "code": "own_entity",
          "message": (
            f"'{entity.name}' is one of this graph's own entities, whose "
            "reports come from its ledger. A received report is loaded onto "
            "an issuer: add the company with `create-issuer`, whether or not "
            "the fund holds a position in it."
          ),
        }
      ]
    )

  # A report may be stated wholly in breakdowns: in a government's statements
  # every value belongs to a column, and none is a total.
  loadable = _loadable(model)
  breakdowns = _breakdowns(model)
  period_end = model.filing.report_date or _latest_period_end(
    model, [*loadable, *breakdowns]
  )
  if period_end is None:
    raise ReportImportRefusedError(
      [{"code": "no_period", "message": "The report states no dated period."}]
    )
  kind = model.filing.form or "report"
  held = [str(r.id) for r in _restated_by(session, entity_id, period_end, kind)]
  if held and not replace_existing:
    raise _already_held(str(entity.name), period_end, kind, held)
  sections = _sections(model, loadable)
  dated = {p.id for p in model.periods if p.end is not None}
  breakdowns = [f for f in breakdowns if f.period_id in dated]
  checks: dict[str, Any] = {
    "calculations_checked": verdict.calculations_checked,
    "balance_checked": bool(verdict.balance_checked),
    "members_checked": verdict.members_checked,
    "breakdown_fact_count": len(breakdowns),
    "dimensional_facts_not_loaded": sum(1 for f in model.facts if f.dims)
    - len(breakdowns),
  }
  if dry_run:
    return ImportedReport(
      report_id="",
      replaced_report_ids=held,
      entity_id=entity_id,
      period_end=period_end,
      kind=kind,
      fact_count=sum(1 for f in loadable if f.period_id in dated) + len(breakdowns),
      structure_count=len(sections.blocks),
      concepts_added=_unknown_qnames(
        session, _cited(model, sections, loadable, breakdowns)
      ),
      dry_run=True,
      footing_differences=differences,
      **checks,
    )

  # Taken before the report this one replaces is removed: removing it also
  # writes the vocabulary.
  _lock_vocabulary(session)
  replaced = _delete_previous(session, entity_id, period_end, kind)
  vocabulary = _write_vocabulary(
    session,
    model,
    sections,
    [*loadable, *breakdowns],
    report_label=f"{entity.name} {period_end.isoformat()} {kind}",
    remove_structure_ids=replaced.structure_ids,
    created_by=created_by,
  )

  digest = hashlib.sha256(holon_text.encode("utf-8")).hexdigest()
  starts = [p.start for p in model.periods if p.start is not None]
  report = Report(
    name=name or f"{entity.name}: {kind} {period_end.isoformat()}",
    entity_id=entity_id,
    taxonomy_id=vocabulary.extension.id,
    period_type=_period_type(model, period_end),
    period_start=min(starts) if starts else None,
    period_end=period_end,
    comparative=len({p.id for p in model.periods if p.end is not None}) > 2,
    generation_status="published",
    generation_count=1,
    filing_status="draft",
    origin="uploaded",
    created_by=created_by,
    metadata_={
      "import": {
        "kind": kind,
        "report_id": model.filing.report_id,
        "reporting_style": model.filing.reporting_style,
        "sha256": digest,
        "structure_ids": vocabulary.created,
        "entity_identifier": model.entity.identifier,
        "entity_scheme": model.entity.scheme,
      },
    },
  )
  session.add(report)
  session.flush()

  written = _write_facts(
    session,
    model,
    sections,
    structure_ids=vocabulary.structure_ids,
    report_id=str(report.id),
    entity_id=entity_id,
    created_by=created_by,
    source_system=UPLOAD_SOURCE_SYSTEM,
    basis=f"report={model.filing.report_id} sha256={digest}",
  )
  written += _write_breakdowns(
    session,
    model,
    breakdowns,
    report_id=str(report.id),
    entity_id=entity_id,
    created_by=created_by,
    source_system=UPLOAD_SOURCE_SYSTEM,
    basis=f"report={model.filing.report_id} sha256={digest}",
  )
  if replaced.report_ids:
    # What the restatement no longer uses goes with the report it replaced.
    remove_unused_report_dimensions(session)
    remove_unused_concepts(session, created_by)

  totals_checked, totals_failed = _check_totals(
    session, sorted(set(vocabulary.structure_ids.values())), str(report.id), created_by
  )

  _store(graph_id, report, holon_text)
  _settle_artifacts(session, graph_id, str(report.id), replaced.report_ids)
  return ImportedReport(
    totals_checked=totals_checked,
    totals_failed=totals_failed,
    report_id=str(report.id),
    entity_id=entity_id,
    period_end=period_end,
    kind=kind,
    fact_count=written,
    structure_count=len(vocabulary.structure_ids),
    concepts_added=vocabulary.concepts_added,
    replaced_report_ids=replaced.report_ids,
    footing_differences=differences,
    **checks,
  )


def _check_totals(
  session: Session, structure_ids: list[str], report_id: str, created_by: str
) -> tuple[dict[str, int], list[dict[str, Any]]]:
  """Make each total the report states a roll-up rule on its section and
  evaluate it. Returns the results counted by status, and the failures.

  One rule per total and per way of reaching it: a section can state a total
  as its yearly amounts and again as a balance plus a difference, and each is
  its own sum. A total gets room for rounding, half a unit at the precision
  each of its facts states, since each was rounded on its own. A total with
  a term the report gives only by breakdown is not checked, and says so. The
  rules belong to the section and go when it does.
  """
  from robosystems.models.extensions import VerificationResult
  from robosystems.operations.information_block.rules.engine import (
    evaluate_rules_for_structure,
  )
  from robosystems.operations.roboledger.reports.calc_dag import (
    load_rs_gaap_calculations,
  )

  counts: dict[str, int] = {}
  failed: list[dict[str, Any]] = []
  # Loaded on the first section that states a total and shared by the rest.
  global_calculations: dict[str, list[tuple[str, float]]] | None = None
  for structure_id in structure_ids:
    structure = session.get(Structure, structure_id)
    if structure is None:
      continue
    fact_sets = (
      session.execute(
        select(FactSet).where(
          FactSet.structure_id == structure_id, FactSet.report_id == report_id
        )
      )
      .scalars()
      .all()
    )
    if not fact_sets:
      continue
    own = _total_rules(session, structure, [str(s.id) for s in fact_sets], created_by)
    if not own:
      continue
    own_ids = {str(r.id) for r in own}
    if global_calculations is None:
      global_calculations = load_rs_gaap_calculations(session)
    for fact_set in fact_sets:
      # Only the section's own rules: a library concept's rule is written for
      # a ledger's precision, and would count a rounded total as broken.
      results: list[VerificationResult] = evaluate_rules_for_structure(
        session,
        structure_id,
        fact_set_id=str(fact_set.id),
        created_by=created_by,
        global_calculations=global_calculations,
        only_rule_ids=own_ids,
      )
      for result in results:
        counts[result.status] = counts.get(result.status, 0) + 1
        if result.status in ("fail", "error"):
          detail = result.detail if isinstance(result.detail, dict) else {}
          failed.append(
            {
              "section": structure.name,
              "block_type": structure.block_type,
              "total": detail.get("parent"),
              "message": result.message,
              "periods": [
                p for p in detail.get("periods", []) if not p.get("passed", True)
              ],
            }
          )
  return counts, failed


def _total_rules(
  session: Session, structure: Structure, fact_set_ids: list[str], created_by: str
) -> list[Any]:
  """One roll-up rule per total of ``structure`` and per calculation group.

  A section an earlier report already used keeps its rules; each is brought
  up to what this report states (its terms, the room its rounding needs), and
  a total it adds gets a rule of its own.
  """
  from robosystems.models.extensions import Rule
  from robosystems.operations.information_block.rules.expressions import (
    build_rollup_expression,
  )

  arcs = (
    session.execute(
      select(Association)
      .where(
        Association.structure_id == structure.id,
        Association.association_type == "calculation",
      )
      .order_by(Association.order_value.asc().nulls_last())
    )
    .scalars()
    .all()
  )
  groups: dict[tuple[str, str], list[tuple[str, float]]] = {}
  for arc in arcs:
    if arc.from_element_id is None or arc.to_element_id is None:
      continue
    held = arc.metadata_ or {}
    weight = float(arc.weight if arc.weight is not None else 1.0)
    # A term two ways share is one arc that names both, with its weight in each.
    shared = held.get("calc_groups")
    in_groups = (
      shared if isinstance(shared, dict) else {held.get("calc_group") or "": weight}
    )
    for group, group_weight in in_groups.items():
      groups.setdefault((str(arc.from_element_id), str(group)), []).append(
        (str(arc.to_element_id), float(group_weight))
      )
  if not groups:
    return []
  wanted = {p for p, _ in groups} | {c for terms in groups.values() for c, _ in terms}
  qname = {
    str(i): q
    for i, q in session.execute(
      select(Element.id, Element.qname).where(Element.id.in_(wanted))
    ).tuples()
  }
  # The unit each element is stated to, from its facts here: 10 ** -decimals,
  # and nothing for a value stated as exact.
  unit: dict[str, float] = {}
  for element_id, decimals in session.execute(
    select(Fact.element_id, Fact.decimals).where(
      Fact.fact_set_id.in_(fact_set_ids), Fact.element_id.in_(wanted)
    )
  ).tuples():
    if decimals is None:
      continue
    if decimals.strip().upper() == "INF":
      stated = 0.0
    elif decimals.lstrip("-").isdigit():
      stated = 10.0 ** -int(decimals)
    else:
      continue
    unit[str(element_id)] = max(unit.get(str(element_id), 0.0), stated)
  existing: dict[tuple[str, str], Any] = {}
  for held in session.execute(
    select(Rule).where(
      Rule.target_structure_id == structure.id, Rule.rule_pattern == "RollUp"
    )
  ).scalars():
    held_meta = held.metadata_ if isinstance(held.metadata_, dict) else {}
    if not held_meta.get("received"):
      continue
    held_vars = held.rule_variables or []
    if held_vars:
      existing[
        (
          str(held_vars[0].get("variable_element_id")),
          str(held_meta.get("calc_group") or ""),
        )
      ] = held
  rules = []
  for (parent, group), terms in groups.items():
    names = ["Total", *(f"Term{i + 1}" for i in range(len(terms)))]
    metadata: dict[str, Any] = {
      "received": True,
      "children": [c for c, _ in terms],
      "skip_when_term_is_breakdown": True,
    }
    if group:
      metadata["calc_group"] = group
    # Half a unit for the total and for each term, a term with no stated
    # precision taken at the total's. A total with no stated precision, or
    # one stated as exact with exact terms, keeps the engine's own tolerance.
    if parent in unit:
      room = unit[parent] / 2 + sum(unit.get(c, unit[parent]) / 2 for c, _ in terms)
      if room > 0:
        metadata["tolerance"] = room
        metadata["tolerance_basis"] = "rounding"
    expression = build_rollup_expression(
      names[0], [(names[i + 1], w) for i, (_, w) in enumerate(terms)]
    )
    variables = [
      {
        "variable_name": names[0],
        "variable_qname": qname.get(parent) or "",
        "variable_element_id": parent,
      },
      *(
        {
          "variable_name": names[i + 1],
          "variable_qname": qname.get(c) or "",
          "variable_element_id": c,
        }
        for i, (c, _) in enumerate(terms)
      ),
    ]
    held = existing.get((parent, str(group)))
    if held is not None:
      held.rule_expression = expression
      held.rule_variables = variables
      held.metadata_ = metadata
      rules.append(held)
      continue
    rule = Rule(
      taxonomy_id=str(structure.taxonomy_id),
      rule_category="FundamentalAccountingConceptRelation",
      rule_pattern="RollUp",
      rule_expression=expression,
      rule_message=(
        f"{qname.get(parent) or parent} must equal the sum of its terms as the "
        "report states them."
      ),
      rule_severity="error",
      # The section's own rule, not one the taxonomy re-derives.
      rule_origin="native",
      target_kind="structure",
      target_structure_id=str(structure.id),
      rule_variables=variables,
      metadata_=metadata,
      created_by=created_by,
    )
    session.add(rule)
    rules.append(rule)
  session.flush()
  return rules


def receive_shared_report(
  session: Session,
  holon_text: str,
  *,
  report: Report,
  entity_id: str,
  created_by: str,
) -> int:
  """Write a shared report's sections and facts from the sender's holon onto
  ``report``, which the caller has added. The share and the file go through
  the same reader, so a report lands the same way by either door.

  Returns the number of facts loaded. Raises ``ReportImportRefusedError`` when
  the file cannot be read. The file is not checked the way an upload is: it is
  the sender's own publication. Does not commit.
  """
  rehearse(holon=holon_text)
  with loading():
    model = _read(holon_text)
    loadable = _loadable(model)
    dated = {p.id for p in model.periods if p.end is not None}
    breakdowns = [f for f in _breakdowns(model) if f.period_id in dated]
    if not loadable and not breakdowns:
      raise ReportImportRefusedError(
        [{"code": "no_facts", "message": "The report states no value to load."}]
      )
    sections = _sections(model, loadable)
    # The copy's own id keeps its section names apart from every other report's.
    vocabulary = _write_vocabulary(
      session,
      model,
      sections,
      [*loadable, *breakdowns],
      report_label=f"{report.name} ({report.id})",
      remove_structure_ids=[],
      created_by=created_by,
    )
    # The sender's own reporting extension does not travel; its concepts are in
    # this graph's received vocabulary now, so the copy names that instead.
    if session.get(Taxonomy, report.taxonomy_id) is None:
      report.taxonomy_id = vocabulary.extension.id
    digest = hashlib.sha256(holon_text.encode("utf-8")).hexdigest()
    report.metadata_ = {
      **(report.metadata_ or {}),
      "import": {
        "report_id": model.filing.report_id,
        "reporting_style": model.filing.reporting_style,
        "sha256": digest,
        "structure_ids": vocabulary.created,
      },
    }
    basis = (
      f"source_graph={report.source_graph_id} source_report={report.source_report_id}"
    )
    written = _write_facts(
      session,
      model,
      sections,
      structure_ids=vocabulary.structure_ids,
      report_id=str(report.id),
      entity_id=entity_id,
      created_by=created_by,
      source_system=SHARE_SOURCE_SYSTEM,
      basis=basis,
    )
    return written + _write_breakdowns(
      session,
      model,
      breakdowns,
      report_id=str(report.id),
      entity_id=entity_id,
      created_by=created_by,
      source_system=SHARE_SOURCE_SYSTEM,
      basis=basis,
    )


def delete_received_reports(
  session: Session, report_ids: list[str], removed_by: str
) -> None:
  """Delete received reports with their fact sets, the sections they brought,
  and the concepts nothing uses any more. Does not commit; the stored files
  are the caller's to delete once it has."""
  from robosystems.operations.roboledger.commands.reports import (
    delete_report_fact_sets,
  )

  if not report_ids:
    return
  # A delete drops sections and concepts from the vocabulary a load adds to.
  _lock_vocabulary(session)
  reports = (
    session.execute(select(Report).where(Report.id.in_(report_ids))).scalars().all()
  )
  delete_report_fact_sets(session, report_ids)
  for report in reports:
    remove_report_sections(session, report, removed_by)
    session.delete(report)
  session.flush()
  remove_unused_report_dimensions(session)
  remove_unused_concepts(session, removed_by)


def _write_breakdowns(
  session: Session,
  model: XbrlModel,
  facts: list[XbrlFact],
  *,
  report_id: str,
  entity_id: str,
  created_by: str,
  source_system: str,
  basis: str,
) -> int:
  """The report's breakdown facts, each tied to the axis and member it names.

  They sit in one fact set of the report's that is on no section. A section's
  rows are its totals, one per line and period, and everything that renders a
  statement from rows reads a section's sets; a breakdown beside them would
  be read as a second value for the line. The graph reaches them through the
  report, and the stored file still says which section states each.
  """
  if not facts:
    return 0
  periods = {p.id: p for p in model.periods}
  units = {u.id: u for u in model.units}
  dated = [periods[f.period_id] for f in facts]
  starts = [p.start for p in dated if p.start is not None]
  fact_set = create_fact_set(
    session,
    period_start=min(starts) if starts else None,
    period_end=max(p.end for p in dated if p.end is not None),
    factset_type="report",
    entity_id=entity_id,
    report_id=report_id,
    created_by=created_by,
    provenance=AssertedProvenance(
      source_system=source_system,
      asserted_by=created_by,
      basis_note=f"{basis} breakdowns",
    ),
  )
  session.flush()
  cited = {f.concept_qname for f in facts}
  for fact in facts:
    for qualifier in fact.dims:
      cited.add(qualifier.axis_qname)
      if qualifier.member_qname:
        cited.add(qualifier.member_qname)
  element_ids = _element_ids(session, cited)
  dimension_ids = _report_dimensions(session, model, facts, element_ids)
  rows: list[tuple[Fact, XbrlFact]] = []
  for fact in facts:
    period = periods[fact.period_id]
    assert period.end is not None
    row = _fact_row(
      fact,
      model.concepts[fact.concept_qname],
      element_id=element_ids[fact.concept_qname],
      period_start=period.start,
      period_end=period.end,
      unit=units[fact.unit_id] if fact.unit_id else None,
      entity_id=entity_id,
      fact_set_id=str(fact_set.id),
      created_by=created_by,
      basis=basis,
      source_system=source_system,
    )
    session.add(row)
    rows.append((row, fact))
  session.flush()
  session.execute(
    fact_dimensions.insert(),
    [
      {"fact_id": str(row.id), "dimension_id": dimension_ids[pair]}
      for row, fact in rows
      for pair in _members(fact)
    ],
  )
  session.flush()
  return len(rows)


def _dimension_key(axis: str, member: str) -> str:
  return f"{axis}={member}"


def _report_dimensions(
  session: Session,
  model: XbrlModel,
  facts: list[XbrlFact],
  element_ids: dict[str, str],
) -> dict[tuple[str, str], str]:
  """(axis, member or name) to the dimension row for it, made where the graph
  has none. One row serves every report that names the same member of the
  same axis, which is what lets a breakdown be read across reports."""

  def label(qname: str) -> str:
    concept = model.concepts.get(qname)
    return (concept.pref_label if concept else None) or qname.rpartition(":")[2]

  def uri(qname: str) -> str | None:
    concept = model.concepts.get(qname)
    return f"{concept.namespace}#{concept.name}" if concept else None

  wanted: dict[tuple[str, str], Dimension] = {}
  for fact in facts:
    for qualifier in fact.dims:
      member = qualifier.member_qname if qualifier.is_explicit else None
      value = member or qualifier.typed_value or ""
      pair = (qualifier.axis_qname, value)
      if pair in wanted:
        continue
      wanted[pair] = Dimension(
        dimension_type=(
          REPORT_EXPLICIT_DIMENSION if member else REPORT_TYPED_DIMENSION
        ),
        name=f"{label(qualifier.axis_qname)}: {label(member) if member else value}",
        value=_dimension_key(qualifier.axis_qname, value),
        metadata_={
          "axis": qualifier.axis_qname,
          "member": member,
          "typed_value": None if member else value,
          "axis_uri": uri(qualifier.axis_qname),
          "member_uri": uri(member) if member else None,
          "axis_element_id": element_ids.get(qualifier.axis_qname),
          "member_element_id": element_ids.get(member) if member else None,
        },
      )
  # Two imports may name the same member at once (two governments on one
  # taxonomy). The table keeps one row per type and value, so each insert
  # yields to a row already there, or to one a concurrent import commits
  # first, and the ids are read back afterwards.
  session.execute(
    pg_insert(core_table(Dimension)).on_conflict_do_nothing(
      constraint="uq_dimension_type_value"
    ),
    [
      {
        "id": generate_prefixed_ulid("dim"),
        "dimension_type": d.dimension_type,
        "name": d.name,
        "value": d.value,
        "metadata": d.metadata_,
      }
      for d in wanted.values()
    ],
  )
  session.flush()
  held = {
    (str(kind), str(value)): str(dimension_id)
    for dimension_id, kind, value in session.execute(
      select(Dimension.id, Dimension.dimension_type, Dimension.value).where(
        Dimension.dimension_type.in_(REPORT_DIMENSION_TYPES),
        Dimension.value.in_([d.value for d in wanted.values()]),
      )
    ).all()
  }
  return {
    pair: held[(str(d.dimension_type), str(d.value))] for pair, d in wanted.items()
  }


def remove_unused_report_dimensions(session: Session) -> int:
  """Drop the breakdowns no fact names any more. Returns how many went."""
  unused = (
    session.execute(
      select(Dimension.id).where(
        Dimension.dimension_type.in_(REPORT_DIMENSION_TYPES),
        ~exists().where(fact_dimensions.c.dimension_id == Dimension.id),
      )
    )
    .scalars()
    .all()
  )
  if unused:
    session.execute(delete(Dimension).where(Dimension.id.in_(unused)))
    session.flush()
  return len(unused)


def _write_facts(
  session: Session,
  model: XbrlModel,
  sections: _Sections,
  *,
  structure_ids: dict[str, str],
  report_id: str,
  entity_id: str,
  created_by: str,
  source_system: str,
  basis: str,
) -> int:
  """One fact set per section and a row for each fact it presents. Returns
  the number of facts loaded, each counted once."""
  element_ids = _element_ids(
    session, {f.concept_qname for facts in sections.membership.values() for f in facts}
  )
  set_provenance = AssertedProvenance(
    source_system=source_system, asserted_by=created_by, basis_note=basis
  )
  periods = {p.id: p for p in model.periods}
  units = {u.id: u for u in model.units}
  written: set[str] = set()
  for role, facts in sections.membership.items():
    dated = [periods[f.period_id] for f in facts if periods[f.period_id].end]
    if not dated:
      continue
    set_starts = [p.start for p in dated if p.start is not None]
    fact_set = create_fact_set(
      session,
      structure_id=structure_ids.get(role),
      period_start=min(set_starts) if set_starts else None,
      period_end=max(p.end for p in dated if p.end is not None),
      factset_type="report",
      entity_id=entity_id,
      report_id=report_id,
      created_by=created_by,
      provenance=set_provenance,
    )
    session.flush()
    for fact in facts:
      period = periods[fact.period_id]
      if period.end is None:
        continue
      session.add(
        _fact_row(
          fact,
          model.concepts[fact.concept_qname],
          element_id=element_ids[fact.concept_qname],
          period_start=period.start,
          period_end=period.end,
          unit=units[fact.unit_id] if fact.unit_id else None,
          entity_id=entity_id,
          fact_set_id=str(fact_set.id),
          created_by=created_by,
          basis=basis,
          source_system=source_system,
        )
      )
      written.add(fact.id)
  session.flush()
  return len(written)


def _settle_artifacts(
  session: Session, graph_id: str, report_id: str, replaced_report_ids: list[str]
) -> None:
  """Tie the stored files to the transaction's outcome: when it commits, the
  reports this one replaced lose theirs; when it does not, this one's goes,
  since no row will ever name it."""
  from robosystems.operations.roboledger.commands.reports import (
    delete_report_artifacts,
  )

  def _committed(_session: Session) -> None:
    event.remove(session, "after_rollback", _rolled_back)
    if replaced_report_ids:
      delete_report_artifacts(graph_id, replaced_report_ids)

  def _rolled_back(_session: Session) -> None:
    event.remove(session, "after_commit", _committed)
    delete_report_artifacts(graph_id, [report_id])

  event.listen(session, "after_commit", _committed, once=True)
  event.listen(session, "after_rollback", _rolled_back, once=True)


def _latest_period_end(model: XbrlModel, facts: list[XbrlFact]) -> date | None:
  cited = {f.period_id for f in facts}
  ends = [p.end for p in model.periods if p.id in cited and p.end is not None]
  return max(ends) if ends else None


def _period_type(model: XbrlModel, period_end: date) -> str:
  spans = [
    (period_end - p.start).days + 1
    for p in model.periods
    if p.start is not None and p.end == period_end
  ]
  if not spans:
    return "custom"
  shortest = min(spans)
  if shortest <= 31:
    return "monthly"
  if shortest <= 93:
    return "quarterly"
  if 350 <= shortest <= 380:
    return "annual"
  return "custom"


@dataclass
class _Replaced:
  report_ids: list[str]
  structure_ids: list[str]


def _restated_by(
  session: Session, entity_id: str, period_end: date, kind: str
) -> list[Report]:
  """The earlier imports a report restates: the same entity, period end and
  kind."""
  rows = (
    session.execute(
      select(Report)
      .where(
        Report.origin == "uploaded",
        Report.entity_id == entity_id,
        Report.period_end == period_end,
      )
      .order_by(Report.id)
    )
    .scalars()
    .all()
  )
  return [
    r for r in rows if ((r.metadata_ or {}).get("import") or {}).get("kind") == kind
  ]


def _delete_previous(
  session: Session, entity_id: str, period_end: date, kind: str
) -> _Replaced:
  """Remove the earlier import this one restates. Its structures are
  returned for the vocabulary to drop."""
  from robosystems.operations.roboledger.commands.reports import (
    delete_report_fact_sets,
  )

  previous = _restated_by(session, entity_id, period_end, kind)
  if not previous:
    return _Replaced([], [])
  ids = [str(r.id) for r in previous]
  structure_ids = sorted(
    {
      sid
      for r in previous
      for sid in ((r.metadata_ or {}).get("import") or {}).get("structure_ids", [])
    }
  )
  delete_report_fact_sets(session, ids)
  for report in previous:
    session.delete(report)
  session.flush()
  return _Replaced(ids, structure_ids)


def remove_report_sections(session: Session, report: Report, removed_by: str) -> None:
  """Drop the sections an uploaded report brought, when the report goes. Its
  fact sets must already be gone; the concepts stay, as other reports of the
  same vocabulary cite them."""
  wanted = ((report.metadata_ or {}).get("import") or {}).get("structure_ids", [])
  if not wanted:
    return
  live = session.execute(
    select(Structure.id, Structure.taxonomy_id).where(Structure.id.in_(wanted))
  ).all()
  by_taxonomy: dict[str, list[str]] = {}
  for structure_id, taxonomy_id in live:
    by_taxonomy.setdefault(str(taxonomy_id), []).append(str(structure_id))
  for taxonomy_id, structure_ids in by_taxonomy.items():
    reporting_extension.update(
      session,
      UpdateTaxonomyBlockRequest(
        taxonomy_id=taxonomy_id, structures_to_remove=sorted(structure_ids)
      ),
      removed_by,
    )


def remove_unused_concepts(session: Session, removed_by: str) -> list[str]:
  """Drop the concepts received reports brought that nothing uses any more,
  and return their qnames.

  Only the received-reports vocabulary is looked at, so a library concept is
  never a candidate, and only a concept with no fact, no line, no arc in any
  section, and no breakdown stated by it. The removal goes through the
  vocabulary's own update, which refuses anything still referenced.
  """
  taxonomy = _received_taxonomy(session)
  if taxonomy is None:
    return []
  child = aliased(Element)
  # The axis and the member of a breakdown some fact still names.
  named = {
    str(element_id)
    for metadata in session.execute(
      select(Dimension.metadata_).where(
        Dimension.dimension_type.in_(REPORT_DIMENSION_TYPES)
      )
    ).scalars()
    for element_id in (
      (metadata or {}).get("axis_element_id"),
      (metadata or {}).get("member_element_id"),
    )
    if element_id
  }
  unused = (
    session.execute(
      select(Element.qname)
      .where(
        Element.taxonomy_id == taxonomy.id,
        Element.id.not_in(named),
        ~exists().where(Fact.element_id == Element.id),
        ~exists().where(LineItem.element_id == Element.id),
        ~exists().where(child.parent_id == Element.id),
        ~exists().where(
          or_(
            Association.from_element_id == Element.id,
            Association.to_element_id == Element.id,
          )
        ),
      )
      .order_by(Element.qname)
    )
    .scalars()
    .all()
  )
  qnames = [str(q) for q in unused if q]
  if qnames:
    reporting_extension.update(
      session,
      UpdateTaxonomyBlockRequest(
        taxonomy_id=str(taxonomy.id), elements_to_remove=qnames
      ),
      removed_by,
    )
  return qnames


_VOCABULARY_LOCK = "/received-reports-vocabulary"


def _lock_vocabulary(session: Session) -> None:
  """One load at a time writes the graph's received-reports vocabulary.

  Every load adds concepts and sections to the one vocabulary, whatever
  company it is for, so two at once collide on a concept both bring, and two
  first loads each make a vocabulary. Held to the end of the transaction;
  a load for another company waits its turn.
  """
  session.execute(
    text("SELECT pg_advisory_xact_lock(hashtext(current_schema() || :what))"),
    {"what": _VOCABULARY_LOCK},
  )


def _received_taxonomy(session: Session) -> Taxonomy | None:
  for taxonomy in session.execute(
    select(Taxonomy).where(
      Taxonomy.taxonomy_type == "reporting_extension", Taxonomy.is_active.is_(True)
    )
  ).scalars():
    if (taxonomy.metadata_ or {}).get(RECEIVED_TAXONOMY_KEY):
      return taxonomy
  return None


def _library_taxonomy(session: Session) -> Taxonomy:
  library = session.execute(
    select(Taxonomy).where(
      Taxonomy.taxonomy_type == "reporting_standard",
      Taxonomy.standard == BOOK_STANDARD,
    )
  ).scalar_one_or_none()
  if library is None:
    raise ReportImportRefusedError(
      [
        {
          "code": "no_library",
          "message": f"This graph has no {BOOK_STANDARD} library to extend.",
        }
      ]
    )
  return library


def _arcs(
  block: InformationBlock, model: XbrlModel, sections: _Sections
) -> list[tuple[str, Network]]:
  """The section's networks: what it presents, and every way it adds up.

  A second way of reaching a total that the rows name as a group is written
  in a role beneath the section's own, with no presentation, so it is no
  section by itself; it is read here with the section it belongs to.
  """
  own = {b.role_uri for b in sections.blocks}
  beneath = f"{block.role_uri}/"
  grouped = [
    n
    for n in model.networks
    if n.kind == "calculation"
    and n.role_uri.startswith(beneath)
    and n.role_uri not in own
  ]
  return (
    [("presentation", n) for n in block.presentation]
    + [("calculation", n) for n in block.calculation]
    + [("calculation", n) for n in grouped]
  )


def _cited(
  model: XbrlModel,
  sections: _Sections,
  loadable: list[XbrlFact],
  breakdowns: list[XbrlFact] | None = None,
) -> set[str]:
  """Every concept the loaded facts and the kept sections name, with the
  axes and members the breakdowns are stated by."""
  cited = {f.concept_qname for f in loadable}
  for fact in breakdowns or []:
    cited.add(fact.concept_qname)
    for qualifier in fact.dims:
      cited.add(qualifier.axis_qname)
      if qualifier.member_qname:
        cited.add(qualifier.member_qname)
  for block in sections.blocks:
    for _, network in _arcs(block, model, sections):
      for arc in network.arcs:
        cited.update((arc.from_qname, arc.to_qname))
  return cited


def _unknown_qnames(session: Session, cited: set[str]) -> list[str]:
  """The concepts neither this graph nor the library has, without writing."""
  library = _library_taxonomy(session)
  missing = cited - set(_element_ids(session, cited))
  if not missing:
    return []
  in_library = set(
    session.execute(
      text(
        "SELECT qname FROM public.elements "
        "WHERE taxonomy_id = :tid AND qname = ANY(:qnames)"
      ),
      {"tid": str(library.id), "qnames": sorted(missing)},
    ).scalars()
  )
  return sorted(missing - in_library)


@dataclass
class _Vocabulary:
  extension: Taxonomy
  # Role URI to the structure its facts sit on.
  structure_ids: dict[str, str]
  # The structures this report brought, which go when it does.
  created: list[str]
  concepts_added: list[str]


def _is_text_block(model: XbrlModel, facts: list[XbrlFact]) -> bool:
  """Whether every value the section states is a text block: a note read as
  narrative, which the text-block reader renders. Read from the facts, since a
  file may not mark its headings abstract."""
  return bool(facts) and all(
    model.concepts[f.concept_qname].item_type == _TEXT_BLOCK_ITEM for f in facts
  )


def _existing_structures(session: Session, blocks: list[InformationBlock]) -> set[str]:
  """The producer's structures this graph already holds. A library structure
  has the same id in every graph, so a report published from one arrives on
  the statement the library arranges.

  Only a statement the library seeded that arranges lines and adds nothing up
  is reused. A section another report brought is that report's, and goes when
  it does; a structure that holds the library's own calculation is not a
  place a report's totals are written.
  """
  ids = sorted({b.structure_id for b in blocks if b.structure_id})
  if not ids:
    return set()
  adds_up = (
    select(Association.id)
    .where(
      Association.structure_id == Structure.id,
      Association.association_type == "calculation",
    )
    .exists()
  )
  return {
    str(sid)
    for sid in session.execute(
      select(Structure.id)
      .join(Taxonomy, Taxonomy.id == Structure.taxonomy_id)
      .where(
        Structure.id.in_(ids),
        Taxonomy.created_by == LIBRARY_SEEDER,
        ~adds_up,
      )
    ).scalars()
  }


def _write_vocabulary(
  session: Session,
  model: XbrlModel,
  sections: _Sections,
  loadable: list[XbrlFact],
  *,
  report_label: str,
  remove_structure_ids: list[str],
  created_by: str,
) -> _Vocabulary:
  """Put the report's concepts and the sections this graph lacks into the
  graph's received-reports extension."""
  _lock_vocabulary(session)
  library = _library_taxonomy(session)
  cited = _cited(
    model,
    sections,
    [f for f in loadable if not f.dims],
    [f for f in loadable if f.dims],
  )
  existing = _existing_structures(session, sections.blocks)
  reused = {
    b.role_uri: str(b.structure_id)
    for b in sections.blocks
    if b.structure_id in existing
  }

  known = _element_ids(session, cited)
  schema = session.execute(text("SELECT current_schema()")).scalar()
  known.update(
    pull_library_elements(
      session.connection(), str(schema), str(library.id), cited - set(known)
    )
  )
  new_qnames = sorted(cited - set(known))
  elements = [_element_request(q, model.concepts.get(q)) for q in new_qnames]
  extension = _received_taxonomy(session)
  # The extension command resolves a concept in its own vocabulary or in the
  # library. One this graph holds elsewhere (a firm's own extension, or what a
  # share brought) is linked here instead, once the structures exist.
  foreign = _foreign_qnames(
    session, set(known), {str(library.id), str(extension.id) if extension else ""}
  )
  placed_here: list[tuple[str, str, Arc, dict[str, str]]] = []

  structures: list[TaxonomyBlockStructureRequest] = []
  associations: list[TaxonomyBlockAssociationRequest] = []
  names: dict[str, str] = {}
  for block in sections.blocks:
    if block.role_uri in reused:
      continue
    structure_name = f"{report_label}: {block.name}"
    names[block.role_uri] = structure_name
    block_type = (
      block.block_type
      if block.block_type in _STATEMENT_BLOCK_TYPES
      else _DISCLOSURE_BLOCK_TYPE
    )
    structures.append(
      TaxonomyBlockStructureRequest(
        name=structure_name,
        # A str; the model validates it against its Literal.
        block_type=cast("Any", block_type),
        concept_arrangement=(
          "text_block"
          if block_type == _DISCLOSURE_BLOCK_TYPE
          and _is_text_block(model, sections.membership.get(block.role_uri, []))
          else None
        ),
        role_uri=block.role_uri,
        description=block.definition,
        metadata={"received": True},
      )
    )
    # A line shown twice under one parent (a balance at the start and at the
    # end of a roll-forward) is one association here: the pair is unique.
    networks = _arcs(block, model, sections)
    # A section can state one total two ways, each in a network of its own,
    # and the two can share a term. The pair is stored once, so it keeps
    # every network it is a term in, with its weight there: each way stays
    # one whole sum.
    ways: dict[tuple[str, str], dict[str, float]] = {}
    for kind, network in networks:
      if kind == "calculation":
        for arc in network.arcs:
          ways.setdefault((arc.from_qname, arc.to_qname), {}).setdefault(
            network.role_uri, float(arc.weight if arc.weight is not None else 1.0)
          )
    linked: set[tuple[str, str, str]] = set()
    for kind, network in networks:
      for arc in network.arcs:
        pair = (kind, arc.from_qname, arc.to_qname)
        if pair in linked:
          continue
        linked.add(pair)
        group: dict[str, Any] = {}
        if kind == "calculation":
          group = {"calc_group": network.role_uri}
          if len(ways[(arc.from_qname, arc.to_qname)]) > 1:
            group["calc_groups"] = ways[(arc.from_qname, arc.to_qname)]
        if arc.from_qname in foreign or arc.to_qname in foreign:
          placed_here.append((block.role_uri, kind, arc, group))
          continue
        associations.append(
          TaxonomyBlockAssociationRequest(
            structure_ref=structure_name,
            from_ref=arc.from_qname,
            to_ref=arc.to_qname,
            # A str; the model validates it against its Literal.
            association_type=cast("Any", kind),
            order_value=arc.order,
            arcrole=arc.arcrole,
            weight=arc.weight if kind == "calculation" else None,
            metadata=group,
          )
        )

  if extension is None:
    # The graph's first received report. The extension is made empty and the
    # report goes in the way every later one does: what a report brings is
    # bounded as a report, not by the limits on a taxonomy authored whole.
    created_id = reporting_extension.create(
      session,
      CreateTaxonomyBlockRequest(
        name=RECEIVED_TAXONOMY_NAME,
        taxonomy_type="reporting_extension",
        parent_taxonomy_id=str(library.id),
        description=(
          "Concepts and sections of reports received from outside this graph."
        ),
        metadata={RECEIVED_TAXONOMY_KEY: True},
      ),
      created_by,
    )
    session.flush()
    extension = session.get(Taxonomy, created_id)
    assert extension is not None
  live = set(
    session.execute(
      select(Structure.id).where(
        Structure.taxonomy_id == extension.id,
        Structure.id.in_(remove_structure_ids),
      )
    ).scalars()
  )
  taxonomy_id = reporting_extension.update(
    session,
    UpdateTaxonomyBlockRequest(
      taxonomy_id=str(extension.id),
      elements_to_add=elements,
      structures_to_add=structures,
      structures_to_remove=sorted(str(s) for s in live),
      associations_to_add=associations,
    ),
    created_by,
  )
  session.flush()
  if new_qnames:
    # A received concept is not an account of this graph: ``linked`` keeps it
    # out of the chart of accounts and gives the graph its qname as written.
    session.execute(
      update(Element)
      .where(Element.taxonomy_id == taxonomy_id, Element.qname.in_(new_qnames))
      .values(source=RECEIVED_ELEMENT_SOURCE)
    )
    session.flush()
  extension = session.get(Taxonomy, taxonomy_id)
  assert extension is not None
  by_name = {
    row[0]: row[1]
    for row in session.execute(
      select(Structure.name, Structure.id).where(
        Structure.taxonomy_id == taxonomy_id,
        Structure.name.in_(list(names.values())),
      )
    ).all()
  }
  created = {role: str(by_name[name]) for role, name in names.items()}
  structure_ids = {**reused, **created}
  if placed_here:
    element_ids = _element_ids(session, cited)
    for role, kind, arc, group in placed_here:
      session.add(
        Association(
          structure_id=structure_ids[role],
          from_element_id=element_ids[arc.from_qname],
          to_element_id=element_ids[arc.to_qname],
          association_type=kind,
          order_value=arc.order,
          arcrole=arc.arcrole,
          weight=arc.weight if kind == "calculation" else None,
          metadata_=group,
          created_by=created_by,
        )
      )
    session.flush()
  return _Vocabulary(
    extension=extension,
    structure_ids=structure_ids,
    created=sorted(created.values()),
    concepts_added=new_qnames,
  )


def _foreign_qnames(
  session: Session, qnames: set[str], home_taxonomy_ids: set[str]
) -> set[str]:
  """The concepts this graph holds outside the given taxonomies."""
  if not qnames:
    return set()
  return {
    str(qname)
    for qname, taxonomy_id in session.execute(
      select(Element.qname, Element.taxonomy_id).where(Element.qname.in_(qnames))
    ).all()
    if str(taxonomy_id) not in home_taxonomy_ids
  }


# XBRL item type → the `elements.item_type` value domain; the inverse of the
# holon export's ITEM_TYPE_TO_XBRL.
_ITEM_TYPES: dict[str, ElementItemType] = {
  "monetaryItemType": "monetary",
  "sharesItemType": "shares",
  "percentItemType": "percent",
  "pureItemType": "ratio",
  "decimalItemType": "decimal",
  "integerItemType": "integer",
  "stringItemType": "string",
  "textBlockItemType": "text_block",
  "dateItemType": "date",
  "booleanItemType": "boolean",
}


def _is_monetary(concept: Concept) -> bool:
  """Whether a received concept is monetary: its type names it (a derived
  type such as ``nonNegativeMonetaryItemType``), or it carries a balance,
  which XBRL 2.1 allows on monetary items only (a filer-defined type whose
  name says nothing)."""
  return "monetary" in (concept.item_type or "").lower() or concept.balance in (
    "debit",
    "credit",
  )


def _item_type(concept: Concept) -> ElementItemType:
  """The value domain of a received concept. A type outside the map (a
  DTR or filer-defined one) is read from the flags xbrlkit derives from its
  base type; the vocabulary has no per-share domain, so a per-share amount
  is a decimal."""
  mapped = _ITEM_TYPES.get(concept.item_type or "")
  if mapped is not None:
    return mapped
  if _is_monetary(concept):
    return "monetary"
  if concept.is_textblock:
    return "text_block"
  if concept.is_shares:
    return "shares"
  if concept.is_integer:
    return "integer"
  return "decimal" if concept.is_numeric else "string"


def _element_request(
  qname: str, concept: Concept | None
) -> TaxonomyBlockElementRequest:
  local = qname.rpartition(":")[2]
  if concept is None:
    return TaxonomyBlockElementRequest(qname=qname, name=local)
  if concept.is_dimension_item:
    element_type = "axis"
  elif concept.is_domain_member:
    element_type = "member"
  elif concept.is_hypercube_item:
    element_type = "hypercube"
  elif concept.is_abstract:
    element_type = "abstract"
  else:
    element_type = "concept"
  return TaxonomyBlockElementRequest(
    qname=qname,
    name=concept.pref_label or local,
    balance_type=concept.balance,
    period_type=concept.period_type if concept.period_type != "forever" else None,
    element_type=element_type,
    is_monetary=element_type == "concept" and _is_monetary(concept),
    item_type=_item_type(concept) if element_type == "concept" else None,
    metadata={"received": True},
  )


def _element_ids(session: Session, qnames: set[str]) -> dict[str, str]:
  if not qnames:
    return {}
  return {
    str(qname): str(element_id)
    for qname, element_id in session.execute(
      select(Element.qname, Element.id).where(Element.qname.in_(qnames))
    ).all()
  }


def _fact_row(
  fact: XbrlFact,
  concept: Concept,
  *,
  element_id: str,
  period_start: date | None,
  period_end: date,
  unit: Unit | None,
  entity_id: str,
  fact_set_id: str,
  created_by: str,
  basis: str,
  source_system: str = UPLOAD_SOURCE_SYSTEM,
) -> Fact:
  source = fact.provenance.source if fact.provenance else None
  provenance = AssertedProvenance(
    source_system=source_system,
    asserted_by=created_by,
    basis_note=source or basis,
  ).model_dump(mode="json")
  common: dict[str, Any] = {
    "element_id": element_id,
    "period_start": period_start,
    "period_end": period_end,
    "period_type": "instant" if period_start is None else "duration",
    "entity_id": entity_id,
    "fact_set_id": fact_set_id,
    "provenance": provenance,
  }
  if concept.is_numeric and fact.numeric_value is not None:
    return Fact(
      **common,
      value=fact.numeric_value,
      fact_type="Numeric",
      decimals=fact.decimals,
      unit=_stored_unit(
        unit.measure if unit else None,
        _is_monetary(concept),
        _measure_uris(unit) if unit else (),
      ),
    )
  content_type = fact.content_type
  if content_type is None and concept.item_type == _TEXT_BLOCK_ITEM:
    content_type = _TEXT_BLOCK_MEDIA_TYPE
  return Fact(
    **common,
    string_value=fact.value_str or "",
    fact_type="Nonnumeric",
    content_type=content_type,
  )


def _measure_uris(unit: Unit) -> tuple[str | None, ...]:
  """The namespace the file gives each side of a unit's measure."""
  if "/" in unit.measure:
    return (unit.numerator_uri, unit.denominator_uri)
  return (unit.uri,)


def _stored_unit(
  measure: str | None, monetary: bool, uris: tuple[str | None, ...] = ()
) -> str:
  """A fact's unit as the facts table keeps it: ``iso4217:USD`` is ``USD``,
  a filer's own measure keeps its prefix, and a divided measure is kept whole
  (``iso4217:USD/xbrli:shares`` is ``USD/shares``: an amount per share is not
  a count of shares). A standard measure is known by its namespace, so a
  filing that binds the instance namespace as ``i`` stores ``shares`` too.
  A value with no unit is ``USD`` only for a monetary concept; any other is
  ``pure``."""
  stored = stored_unit(measure or "", uris)
  if all(stored.split("/")):
    return stored
  return "USD" if monetary else "pure"


def _store(graph_id: str, report: Report, holon_text: str) -> None:
  """Keep the file as it arrived, under the report's own bundle key."""
  bucket = env.USER_DATA_BUCKET
  key = get_report_bundle_key(
    graph_id, str(report.id), 1, extension=REPORT_ANCHOR_EXTENSION
  )
  stored = S3Client().upload_string(
    content=holon_text,
    bucket=bucket,
    key=key,
    content_type=HOLON_MEDIA_TYPE,
    metadata={"report-id": str(report.id), "graph-id": graph_id},
  )
  if not stored:
    raise RuntimeError(f"The report file could not be stored for {report.id}.")
  report.bundle_url = get_report_bundle_uri(bucket, graph_id, str(report.id), 1)
