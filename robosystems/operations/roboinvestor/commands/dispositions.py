"""Dispositions: a judgement recorded on a check a received report fails.

A received report whose total does not foot is admitted and shown as failing
(the rules engine's result on the section). Often nothing is wrong with the
number: the filer's own calculation does not match the table it prints (a
line left out, or one counted that is not printed), or mixes two bases. A
disposition records that judgement (a category, a reason, who and when)
against the check. It changes no number and no result:
the check still fails, and reads as looked at.

A disposition is judged on a difference. It is kept by company, total and
calculation group, so loading the report again keeps it; when the difference
is no longer the one it was judged on, it is returned as not holding.

A disposition may be drafted by an AI operator (``suggested_by``) and is
then accepted by a person, which is recorded on it with who and when.

One that is replaced or withdrawn stays in the company's register, marked.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from robosystems.models.api.extensions.investor import (
  DisposeCheckRequest,
  DisposeCheckResponse,
)
from robosystems.models.extensions import (
  Report,
  Rule,
  Structure,
  VerificationResult,
)
from robosystems.models.extensions.entity import Entity
from robosystems.utils.ulid import generate_prefixed_ulid

REGISTER_KIND = "check_dispositions"


class DispositionError(ValueError):
  """The report, the check or the disposition named is not there."""


def _register(session: Session, report: Report) -> Structure | None:
  for structure in session.execute(
    select(Structure)
    .where(
      Structure.taxonomy_id == report.taxonomy_id,
      Structure.entity_id == report.entity_id,
      Structure.block_type == "custom",
    )
    .order_by(Structure.created_at, Structure.id)
  ).scalars():
    if (structure.metadata_ or {}).get("kind") == REGISTER_KIND:
      return structure
  return None


def _failed(session: Session, report: Report) -> list[dict[str, Any]]:
  """The report's failing checks: per rule, its newest result, when it fails."""
  wanted = ((report.metadata_ or {}).get("import") or {}).get("structure_ids", [])
  if not wanted:
    return []
  rows = session.execute(
    select(VerificationResult, Rule, Structure.name)
    .join(Rule, Rule.id == VerificationResult.rule_id)
    .join(Structure, Structure.id == VerificationResult.structure_id)
    .where(VerificationResult.structure_id.in_(wanted))
    .order_by(VerificationResult.evaluated_at.desc())
  ).all()
  seen: set[str] = set()
  out: list[dict[str, Any]] = []
  for result, rule, section in rows:
    if str(rule.id) in seen:
      continue
    seen.add(str(rule.id))
    if result.status != "fail":
      continue
    detail = result.detail if isinstance(result.detail, dict) else {}
    meta = rule.metadata_ if isinstance(rule.metadata_, dict) else {}
    out.append(
      {
        "total": detail.get("parent"),
        "calc_group": meta.get("calc_group") or "",
        "section": section,
        "message": result.message,
        "tolerance": detail.get("tolerance"),
        "differences": {
          str(p.get("period_end")): p.get("residual")
          for p in detail.get("periods", [])
          if not p.get("passed")
        },
      }
    )
  return sorted(out, key=lambda c: (c["section"] or "", c["total"] or ""))


def _same(judged: dict[str, Any], now: dict[str, Any]) -> bool:
  if set(judged) != set(now):
    return False
  return all(
    abs(float(judged[k] or 0.0) - float(now[k] or 0.0))
    <= 1e-9 * max(1.0, abs(float(now[k] or 0.0)))
    for k in now
  )


def dispose_check(
  session: Session, body: DisposeCheckRequest, created_by: str
) -> DisposeCheckResponse:
  """Record, replace or withdraw a disposition on one failing check of a
  received report, and return every failing check with what stands on it.

  With no ``total`` and no ``supersedes`` nothing is recorded. Raises
  ``DispositionError`` for a report that is not here, a total that is not
  failing, a total stated two ways with no ``calc_group`` given, and a
  disposition to replace that is not standing.
  """
  report = session.get(Report, body.report_id)
  if report is None or not report.entity_id:
    raise DispositionError(
      f"Report '{body.report_id}' is not a report on an entity here."
    )
  if body.total is not None or body.supersedes is not None or body.accept is not None:
    # The register is read, changed and written back: one writer per company.
    session.get(Entity, report.entity_id, with_for_update=True)
  failed = _failed(session, report)
  register = _register(session, report)
  entries = (
    [dict(e) for e in (register.metadata_ or {}).get("dispositions", [])]
    if (register is not None)
    else []
  )
  standing = [
    e for e in entries if not e.get("superseded_by") and not e.get("withdrawn_at")
  ]

  recorded: str | None = None
  now = datetime.now(UTC).isoformat()
  if body.supersedes is not None and body.supersedes not in {e["id"] for e in standing}:
    raise DispositionError(
      f"'{body.supersedes}' is not a disposition standing for this company."
    )
  if body.total is not None:
    checks = [
      c
      for c in failed
      if c["total"] == body.total
      and (body.calc_group is None or c["calc_group"] == body.calc_group)
    ]
    if not checks:
      raise DispositionError(f"'{body.total}' is not a failing check of this report.")
    if len(checks) > 1:
      raise DispositionError(
        f"'{body.total}' fails in {len(checks)} calculation groups; name one in "
        "`calc_group`."
      )
    check = checks[0]
    replaced = next((e for e in standing if e["id"] == body.supersedes), None)
    if replaced is not None and (replaced["total"], replaced["calc_group"]) != (
      check["total"],
      check["calc_group"],
    ):
      raise DispositionError(
        f"'{body.supersedes}' is on {replaced['total']}; a disposition replaces "
        "one on its own total."
      )
    earlier = [
      e
      for e in standing
      if (e["total"], e["calc_group"]) == (check["total"], check["calc_group"])
      and e["id"] != body.supersedes
    ]
    if earlier:
      raise DispositionError(
        f"'{body.total}' already has a disposition ('{earlier[0]['id']}'); "
        "replace it with `supersedes`."
      )
    recorded = generate_prefixed_ulid("disp")
    entries.append(
      {
        "id": recorded,
        "total": check["total"],
        "calc_group": check["calc_group"],
        "section": check["section"],
        "differences": check["differences"],
        "category": body.category,
        "reason": body.reason,
        "created_by": created_by,
        "created_at": now,
        "suggested_by": body.suggested_by,
        "supersedes": body.supersedes,
      }
    )
  if body.supersedes is not None:
    for entry in entries:
      if entry["id"] == body.supersedes:
        if recorded is not None:
          entry["superseded_by"] = recorded
        else:
          entry["withdrawn_at"] = now
          entry["withdrawn_by"] = created_by
  if body.accept is not None:
    held = next(
      (
        e
        for e in entries
        if e["id"] == body.accept
        and not e.get("superseded_by")
        and not e.get("withdrawn_at")
      ),
      None,
    )
    if held is None:
      raise DispositionError(
        f"'{body.accept}' is not a disposition standing for this company."
      )
    shown = next(
      (
        c["differences"]
        for c in failed
        if (c["total"], c["calc_group"]) == (held["total"], held["calc_group"])
      ),
      None,
    )
    if shown is None or not _same(held["differences"], shown):
      raise DispositionError(
        f"'{body.accept}' was judged on a difference this report does not show "
        "now; replace it with `supersedes`."
      )
    # The first acceptance is kept.
    if not held.get("accepted_by"):
      held["accepted_by"] = created_by
      held["accepted_at"] = now
  if recorded is not None or body.supersedes is not None or body.accept is not None:
    if register is None:
      register = Structure(
        name=f"Check dispositions: {report.entity_id}",
        block_type="custom",
        taxonomy_id=report.taxonomy_id,
        entity_id=report.entity_id,
        metadata_={"kind": REGISTER_KIND, "dispositions": entries},
        created_by=created_by,
      )
      session.add(register)
    else:
      register.metadata_ = {**(register.metadata_ or {}), "dispositions": entries}
    session.flush()

  live = {
    (e["total"], e["calc_group"]): e
    for e in entries
    if not e.get("superseded_by") and not e.get("withdrawn_at")
  }
  checks_out = []
  for check in failed:
    held = live.get((check["total"], check["calc_group"]))
    checks_out.append(
      {
        **check,
        "disposition": held,
        # Judged on this difference, or on one the report no longer shows.
        "holds": _same(held["differences"], check["differences"]) if held else None,
      }
    )
  return DisposeCheckResponse.model_validate(
    {
      "report_id": str(report.id),
      "entity_id": str(report.entity_id),
      "disposition_id": recorded,
      "checks": checks_out,
      "failing": len(checks_out),
      "disposed": sum(1 for c in checks_out if c["holds"]),
      "accepted": sum(
        1
        for c in checks_out
        if c["holds"] and (c["disposition"] or {}).get("accepted_by")
      ),
      "dispositions": entries,
    }
  )


__all__ = ["DispositionError", "dispose_check"]
