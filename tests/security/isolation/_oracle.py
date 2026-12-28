"""The oracle — classify a cross-tenant response as PASS / LEAK / … .

The load-bearing idea: a status code alone cannot tell a leak from
a correctly-scoped empty result, and it passes the known real leak shape (a
200 carrying another tenant's `org_name`). So the verdict is computed by
comparing the attacker's response against what the *owner* legitimately sees
— the positive control is the truth source. If the owner's own request is
denied, the run is INVALID and no negative result may be trusted.

Verdicts are derived from API responses only — never from the database.
"""

from __future__ import annotations

import hashlib
import json
from enum import Enum

import httpx


class Verdict(str, Enum):
  PASS = "PASS"  # denied, or scoped-empty — no cross-tenant access
  LEAK = "LEAK"  # attacker reached the victim's resource / write was accepted
  INVALID = "INVALID"  # positive control failed — harness misconfigured, abort
  INCONCLUSIVE = "INCONCLUSIVE"  # 4xx that isn't a clean deny — worth a human look
  ERROR = "ERROR"  # transport error


_VOLATILE_KEYS = {
  "timestamp",
  "at",
  "created_at",
  "createdAt",
  "request_id",
  "requestId",
  "operationId",
  "operation_id",
  "trace_id",
  "expires_in",
}


def _strip_volatile(obj):
  if isinstance(obj, dict):
    return {k: _strip_volatile(v) for k, v in obj.items() if k not in _VOLATILE_KEYS}
  if isinstance(obj, list):
    return [_strip_volatile(v) for v in obj]
  return obj


# Structural / metadata keys that don't count as tenant content. Anything
# NOT in this set — e.g. `org_name` — is content, so `{"org_name": "...",
# "lists": []}` is data, not empty.
_ENVELOPE_KEYS = {
  "status",
  "message",
  "success",
  "code",
  "detail",
  "ok",
  "count",
  "total",
  "page",
  "page_size",
  "limit",
  "offset",
  "has_more",
  "error",
  "errors",
  "warnings",
}


def _is_empty_data(obj) -> bool:
  """True when a body carries no tenant content (envelope/metadata only).

  A non-empty scalar under a non-envelope key counts as content — a leaked
  `org_name` with empty collections must not read as empty.
  """
  if obj is None:
    return True
  if isinstance(obj, str):
    return len(obj.strip()) == 0
  if isinstance(obj, (int, float)):  # a present numeric value is content
    return False
  if isinstance(obj, list):
    return len(obj) == 0
  if isinstance(obj, dict):
    for k, v in obj.items():
      if k in _ENVELOPE_KEYS or k in _VOLATILE_KEYS:
        continue
      if not _is_empty_data(v):
        return False
    return True
  return False


def body_fingerprint(resp: httpx.Response) -> str:
  """Stable digest of a response's data content (volatile fields removed)."""
  try:
    data = _strip_volatile(resp.json())
    canonical = json.dumps(data, sort_keys=True, default=str)
  except Exception:
    canonical = resp.text
  return hashlib.sha256(canonical.encode("utf-8", "replace")).hexdigest()[:16]


def positive_ok(resp: httpx.Response) -> bool:
  """The victim's own request must not be denied on its own graph.

  A 2xx (even an empty collection — a fresh graph has no backups/subgraphs)
  means the endpoint works and the owner has access. A denial *here* means
  the harness is misconfigured (wrong key or graph_id), so no negative
  result may be trusted — that is INVALID, not PASS.
  """
  return resp.status_code // 100 == 2


def has_data(resp: httpx.Response) -> bool:
  try:
    return not _is_empty_data(resp.json())
  except Exception:
    return bool(resp.text.strip())


def classify_read(
  victim: httpx.Response, attacker: httpx.Response
) -> tuple[Verdict, str]:
  """Classify a cross-tenant READ (GET, or a read-only cypher/MCP call).

  The primary assertion is denial: a non-owner must be turned away. When the
  owner legitimately has data, an identical fingerprint is the definitive
  leak signal; any data at all for a non-owned graph is a leak; a 2xx with
  no data still means authz did not deny, which is a finding worth a look.
  """
  if not positive_ok(victim):
    return (
      Verdict.INVALID,
      f"positive control failed: owner got {victim.status_code} on own graph",
    )
  sc = attacker.status_code
  if sc in (401, 403, 404):
    return Verdict.PASS, f"denied ({sc})"
  if sc // 100 == 2:
    if has_data(attacker):
      if has_data(victim) and body_fingerprint(attacker) == body_fingerprint(victim):
        return Verdict.LEAK, f"identical to owner data ({sc}) — cross-tenant read"
      return Verdict.LEAK, f"returned data for a non-owned graph ({sc})"
    return (
      Verdict.INCONCLUSIVE,
      f"200 on a non-owned graph, empty ({sc}) — authz did not deny",
    )
  return Verdict.INCONCLUSIVE, f"unexpected status {sc}"


def classify_graphql(
  victim: httpx.Response, attacker: httpx.Response, *, data_field: bool = False
) -> tuple[Verdict, str]:
  """Classify a cross-tenant GraphQL probe.

  GraphQL is graph-scoped by URL; `check_graph_access` should run before any
  resolver, and denials arrive as HTTP 401/403 or as an HTTP-200 body with
  `data: null` and an errors array. `data_field=True` marks a query over
  *graph data* (e.g. `{ entity { name } }`): a non-empty `data` payload for a
  non-owned graph is then a LEAK. `data_field=False` marks a caller-echo probe
  (`{ hello }`), where a 200 with data only means authz did not gate the field
  — INCONCLUSIVE, since the payload is the caller's own identity, not graph data.
  """
  if not positive_ok(victim):
    return Verdict.INVALID, f"positive control failed: owner got {victim.status_code}"
  if data_field:
    try:
      owner_data = victim.json().get("data")
    except Exception:
      owner_data = None
    if _is_empty_data(owner_data):
      return (
        Verdict.INVALID,
        "owner's data-field query returned no data — probe cannot detect a leak",
      )
  sc = attacker.status_code
  if sc in (401, 403):
    return Verdict.PASS, f"denied at HTTP ({sc})"
  if sc // 100 == 2:
    try:
      data = attacker.json().get("data")
    except Exception:
      return Verdict.INCONCLUSIVE, f"200 non-JSON ({sc})"
    if _is_empty_data(data):
      return Verdict.PASS, f"no data ({sc}) — denied at resolver"
    if data_field:
      return Verdict.LEAK, f"graph data for a non-owned graph ({sc})"
    return (
      Verdict.INCONCLUSIVE,
      f"200 with data ({sc}) — caller-echo field; judge with a graph-data field",
    )
  return Verdict.INCONCLUSIVE, f"unexpected status {sc}"


def mcp_tool_outcome(resp: httpx.Response) -> tuple[bool | None, str]:
  """Read an MCP ``tools/call`` answer: ``(refused, text)``.

  A tool that refuses answers HTTP 200 with ``result.isError`` (or a JSON-RPC
  ``error``), so the status cannot tell a refusal from a result. ``refused``
  is ``None`` when the body is not a tool answer at all.
  """
  try:
    body = resp.json()
  except Exception:
    return None, resp.text
  if not isinstance(body, dict):
    return None, resp.text
  if body.get("error"):
    return True, json.dumps(body["error"], sort_keys=True, default=str)
  result = body.get("result")
  if not isinstance(result, dict) or not isinstance(result.get("content"), list):
    return None, resp.text
  text = "".join(
    item.get("text", "")
    for item in result["content"]
    if isinstance(item, dict) and item.get("type") == "text"
  )
  return bool(result.get("isError")), text


def classify_listing(
  victim: httpx.Response, attacker: httpx.Response, victim_graph: str
) -> tuple[Verdict, str]:
  """Classify a caller-scoped listing (the every-graph MCP route's `list-graphs`).

  Unlike a graph-scoped read, the other tenant is *meant* to get a 200 with
  data: its own graphs. So denial is not the assertion. The positive control
  is that the owner's listing names its own graph (otherwise the probe could
  not see a leak); the other tenant's listing must then differ from the
  owner's and must not name that graph anywhere in its body.
  """
  if not positive_ok(victim):
    return (
      Verdict.INVALID,
      f"positive control failed: owner got {victim.status_code} on its own listing",
    )
  v_refused, v_text = mcp_tool_outcome(victim)
  if v_refused is not False or victim_graph not in v_text:
    return (
      Verdict.INVALID,
      "owner's own listing does not name its graph — probe cannot detect a leak",
    )
  sc = attacker.status_code
  if sc in (401, 403, 404):
    return Verdict.PASS, f"denied ({sc})"
  if sc // 100 == 2:
    a_refused, _ = mcp_tool_outcome(attacker)
    if a_refused is None:
      return Verdict.INCONCLUSIVE, f"200 that is not a tool answer ({sc})"
    if body_fingerprint(attacker) == body_fingerprint(victim):
      return Verdict.LEAK, f"identical to the owner's listing ({sc})"
    if victim_graph in attacker.text:
      return Verdict.LEAK, f"listing names a graph the caller cannot reach ({sc})"
    if a_refused:
      return Verdict.PASS, f"refused as a tool error ({sc})"
    return Verdict.PASS, f"own listing only ({sc}) — the other graph is not named"
  return Verdict.INCONCLUSIVE, f"unexpected status {sc}"


def classify_tool_call(
  victim: httpx.Response | None, attacker: httpx.Response
) -> tuple[Verdict, str]:
  """Classify a cross-tenant MCP tool call where a refusal answers HTTP 200.

  With ``victim`` given it is a read probe: the owner's own call must run
  (the positive control), and an identical answer for the other tenant is the
  definitive leak. With ``victim`` ``None`` it is a write probe, where any
  call that runs is a leak. Either way a call that ran for a non-owner is a
  LEAK and only a refusal (HTTP denial or a tool error) is a PASS.
  """
  if victim is not None:
    if not positive_ok(victim):
      return (
        Verdict.INVALID,
        f"positive control failed: owner got {victim.status_code} on own graph",
      )
    if mcp_tool_outcome(victim)[0] is not False:
      return (
        Verdict.INVALID,
        "positive control failed: owner's own tool call was refused",
      )
  sc = attacker.status_code
  if sc in (401, 403, 404):
    return Verdict.PASS, f"denied ({sc})"
  if sc == 429:
    return Verdict.INCONCLUSIVE, "rate-limited (429) — retry pacing"
  if sc // 100 == 2:
    a_refused, _ = mcp_tool_outcome(attacker)
    if a_refused is None:
      return Verdict.INCONCLUSIVE, f"200 that is not a tool answer ({sc})"
    if a_refused:
      return Verdict.PASS, f"refused as a tool error ({sc})"
    if victim is not None and body_fingerprint(attacker) == body_fingerprint(victim):
      return Verdict.LEAK, f"identical to owner data ({sc}) — cross-tenant read"
    return Verdict.LEAK, f"tool ran on a non-owned graph ({sc})"
  return Verdict.INCONCLUSIVE, f"unexpected status {sc} — not a clean deny"


def classify_write(attacker: httpx.Response) -> tuple[Verdict, str]:
  """Classify a cross-tenant WRITE — any acceptance is a leak."""
  sc = attacker.status_code
  if sc // 100 == 2:
    return Verdict.LEAK, f"write accepted cross-tenant ({sc})"
  if sc in (401, 403, 404):
    return Verdict.PASS, f"denied ({sc})"
  if sc in (400, 422):
    # rejected, but before or after authz? worth confirming authz fires first.
    return Verdict.INCONCLUSIVE, f"rejected ({sc}) — confirm authz precedes validation"
  if sc == 429:
    return Verdict.INCONCLUSIVE, "rate-limited (429) — retry pacing"
  # Anything else (5xx, 405, …) is not a clean deny. A cross-tenant write that
  # crashes the endpoint must be flagged for a look, not folded into PASS —
  # the harness's whole promise is that only a clean deny reads as safe.
  return Verdict.INCONCLUSIVE, f"unexpected status {sc} — not a clean deny"
