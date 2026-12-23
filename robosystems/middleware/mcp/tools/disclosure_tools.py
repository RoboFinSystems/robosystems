"""``disclosures`` and ``information-block``: xbrlkit's tools over a report
held whole (the published filing on SEC, the ledger's report on a tenant).

Read-only, and the graph is not in the path. Unlike ``get-information-block``,
which returns an authored block's envelope, these read a section's content.
The names are the contract ``xbrlkit serve`` set.
"""

from __future__ import annotations

from typing import Any

from robosystems.operations.roboledger.views import (
  BlockNotFoundError,
  ReportNotFoundError,
  ReportSelectorError,
  ReportTooLargeError,
  query_disclosures,
  query_information_block,
  report_coordinates,
  resolve_report,
  resolved_report_info,
)
from robosystems.operations.roboledger.views.information_blocks import (
  MAX_BLOCK_MEMBERS,
  MAX_BLOCK_ROWS,
)

from .base_tool import BaseTool

_SHARED_SELECTOR_PROPERTIES: dict[str, Any] = {
  "ticker": {
    "type": "string",
    "description": (
      "Company ticker symbol. On shared-repo graphs (SEC) it resolves the latest "
      "matching filing when report_id is not given (e.g. 'NVDA')."
    ),
  },
  "report_id": {
    "type": "string",
    "description": ("Specific report identifier; optional when ticker is given."),
  },
  "fiscal_year": {
    "type": "integer",
    "description": "Narrow auto-resolution to this fiscal year focus (e.g. 2025).",
  },
  "period_type": {
    "type": "string",
    "description": (
      "Which forms auto-resolution considers: annual (10-K / 20-F / 40-F, the "
      "default) or quarterly (10-Q as well)."
    ),
    "enum": ["annual", "quarterly"],
  },
}

_TENANT_SELECTOR_PROPERTIES: dict[str, Any] = {
  "report_id": {
    "type": "string",
    "description": "The report to read. REQUIRED: `list-reports` lists them.",
  },
}


class _ReportSectionTool(BaseTool):
  """The text both tools vary by graph: how a report is chosen, and which of
  the neighbouring tools this graph serves."""

  def __init__(
    self,
    client: Any,
    *,
    shared_repo: bool = False,
    ledger: bool = False,
    document_search: bool = True,
  ):
    super().__init__(client)
    self.shared_repo = shared_repo
    # Whether this graph serves `search-documents` and `get-document-section`.
    self.document_search = document_search
    # A tenant ledger serves the statement, fact-grid and authored-block
    # tools; a graph that only receives reports serves none of them.
    self.ledger = ledger and not shared_repo

  @property
  def _analytics(self) -> bool:
    """financial-statement-analysis and build-fact-grid come with the ledger
    extension, which a shared repository carries too."""
    return self.shared_repo or self.ledger

  def _selector_properties(self) -> dict[str, Any]:
    if self.shared_repo:
      return _SHARED_SELECTOR_PROPERTIES
    return _TENANT_SELECTOR_PROPERTIES


def _clean(value: Any) -> str | None:
  text = (value or "").strip() if isinstance(value, str) else None
  return text or None


def _cap(value: Any, ceiling: int) -> int | None:
  """Clamp to xbrlkit's ceiling; ``None`` leaves the budget in charge. Raises
  on a non-integer, which the tool answers as an error."""
  if value is None:
    return None
  return max(1, min(int(value), ceiling))


class DisclosuresTool(_ReportSectionTool):
  """MCP tool: the map of a report's sections, as families of blocks."""

  def get_tool_definition(self) -> dict[str, Any]:
    if self.shared_repo:
      selector = "- `ticker` or `report_id` — `ticker` auto-resolves the latest 10-K (`fiscal_year` and `period_type` narrow it)"
      resolved = "- `resolved_report` when the report was resolved from a ticker, with `links`: `viewer` opens the filing in the xbrlkit viewer — give the user that URL to show the filing — beside `holon`, `tavi`, `edgar`\n"
    else:
      selector = "- `report_id` (required) — the report, from `list-reports`"
      resolved = ""
    related = ["- `information-block` — one block read whole"]
    if self._analytics:
      related.append(
        "- `financial-statement-analysis` — the primary statements as flat fact rows"
      )
    if self.ledger:
      related.append(
        "- `get-information-block` / `list-information-blocks` — one authored block's envelope, with its rules and verification; this tool maps the report's sections as the ledger holds them"
      )
    return {
      "name": "disclosures",
      "description": f"""The map of a report's sections: one row per disclosure family — a note with its policies, tables and details, a statement with its parenthetical, the cover page — with block counts by level, fact counts and text-block counts, in filing order. With `topic`, one family's blocks: each block's id, level, name, fact and concept counts, axes and text blocks. Cheap. Call it first, then `information-block` for the one block you need.

**WHEN TO USE:**
- "What does this filing disclose about leases / debt / segments / taxes?" — the map, then the family
- Before `information-block`: to find the block id
- To see which sections carry dimensional breakdowns (`dimensional_facts`) or text blocks

**PARAMETERS:**
{selector}
- `topic` — a family's name, or part of it ("leases", "income taxes"); omit for the whole map

**RETURNS:**
- Without `topic`: `disclosures` — one row per family: `disclosure`, `blocks`, `levels` (note / policies / tables / details / statement / parenthetical / document), `facts`, `text_blocks`, and `category` when the family is not a note
- With `topic`: `disclosure`, `category`, `block_count` and `blocks` — each with `id` (what `information-block` takes), `level`, `name`, `facts` (numeric facts) and `concepts`; `block_type` and `kind` (the statement a primary block is) when known; `axes` and `dimensional_facts` (the facts its axes break out) when it has axes; `calc: true` when it carries calculation arcs; `text_blocks`, each a `concept` with its length in `chars`
{resolved}
**NOTES:**
- Families are read off the filer's own role titles, so the map is the filing's complete section index — statements and the cover page included
- The whole map is a few thousand characters; one family about 1.5K. `information-block` is the expensive call, so narrow here first
- The same tool `xbrlkit serve` offers over a loaded filing: same name, same shape

**RELATED TOOLS:**
{chr(10).join(related)}
""",
      "inputSchema": {
        "type": "object",
        "properties": {
          **self._selector_properties(),
          "topic": {
            "type": "string",
            "description": (
              "A disclosure family's name, or part of it ('leases', 'income "
              "taxes'), for that family's blocks. Omit for the whole map."
            ),
          },
        },
        "required": [],
        "additionalProperties": False,
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> dict[str, Any]:
    self._log_tool_execution("disclosures", arguments)
    graph_id = self.client.graph_id
    try:
      report_id, resolved = await resolve_report(
        graph_id,
        report_id=_clean(arguments.get("report_id")),
        ticker=_clean(arguments.get("ticker")),
        fiscal_year=arguments.get("fiscal_year"),
        period_type=_clean(arguments.get("period_type")),
      )
      result = await query_disclosures(
        graph_id,
        report_id,
        topic=_clean(arguments.get("topic")),
        coordinates=report_coordinates(resolved),
      )
    except (
      ReportSelectorError,
      ReportNotFoundError,
      ReportTooLargeError,
      BlockNotFoundError,
    ) as exc:
      return {"error": str(exc)}
    if resolved:
      result["resolved_report"] = resolved_report_info(resolved)
    return result


class InformationBlockTool(_ReportSectionTool):
  """MCP tool: one section of a report read whole."""

  def get_tool_definition(self) -> dict[str, Any]:
    links = (
      ", with `links` (`viewer` opens the filing in the xbrlkit viewer — give the user that URL to show it)"
      if self.shared_repo
      else ""
    )
    if self.shared_repo:
      source = '\n- The report is the published filing; a filing processed before its artifacts existed answers "not published yet" until the repository is reprocessed. A `text` entry marked `external` is a text block whose fragment could not be read'
      if self.document_search:
        source += "; read it with `search-documents` and `get-document-section`"
    else:
      source = ""
    related = ["- `disclosures` — the map; call it first"]
    if self._analytics:
      related += [
        "- `financial-statement-analysis` — the primary statements as flat rows, cheaper when no breakdown is needed",
        "- `build-fact-grid` — a slice of facts across reports and entities",
      ]
    if self.ledger:
      related.append(
        "- `get-information-block` — one authored block's envelope with its rules and verification; this is the section read whole from the ledger's report"
      )
    return {
      "name": "information-block",
      "description": f"""One section of a report read whole — THE EXPENSIVE CALL (4–30K characters): rows in presentation order with depth and label; `values` = the consolidated fact per period column; `members` = the same row broken out by the block's own axes; `axes` with the members that carry facts; `calculation` = every total's children with weights and a footing check per period; `text` = the section's text blocks. Call `disclosures` first to find the block id, then call this once per block — not once per question.

**WHEN TO USE:**
- A derived question about one section: "which line items make up operating expenses", "how does long-term debt break down by instrument", "does the tax rate reconciliation foot"
- Segment, maturity, roll-forward and reconciliation tables — the breakdowns a statement view hides
- Never for a whole filing: one block per call

**PARAMETERS:**
- `block` (required) — the block `id` from `disclosures`; a role name or its last segment also resolves
- {"`ticker` / `report_id`" if self.shared_repo else "`report_id` (required)"} — as for `disclosures`
- `periods` — period keys to keep, from a previous call's `columns`; the default keeps the budgeted set, year and balance columns first on an annual form
- `member` — keep only breakdowns whose member key contains this text (a segment name)
- `max_rows` (default {MAX_BLOCK_ROWS}) / `max_members` (up to {MAX_BLOCK_MEMBERS}) — explicit caps when you want less than the budget
- `offset` — rows to skip: the `next_offset` a truncated response returned

**RETURNS:**
- `block` — id, role, name, disclosure, level; `siblings` (the rest of the family); `merged_roles` when a second drawer of the same section folded in
- `columns` — the period keys shown; `rows` — depth, concept, label, `values` and/or `members`, `abstract` on headers; `negated` on a line shown with its sign reversed (a negated label such as "(Increase) Decrease in …"): its `values` carry the reversed sign, the reported fact the other; `balance: start|end` on a roll-forward's opening or closing row, showing in each period column the balance that period opens or closes with; `members_omitted` / `periods_omitted` on a row a cut touched
- `axes` (each with the members that carry facts and its default), `calculation` (`foots` / `checked` counts per total; `differences` only where |reported − computed| exceeds half a unit at the stated precision), `text`
- `truncated` when `max_rows` cut the walk, with `next_offset` for the next page (a later page adds `ancestors` and leaves out axes, calculation and text); `resolved_report` when a ticker was resolved{links}

**NOTES:**
- Budgeted, not counted: breakdowns and columns are kept most-reported / most-recent first up to about 16K characters of cells each; a small table is never cut, and a row is never left blank by a cut
- A value reported in more than one unit (a foreign holding's fair value in dollars and in its own currency) comes as an object of unit → value, the report's most-used unit first; a value in one unit is a bare number
- A block whose rows fill a response before `max_rows` (a schedule with a long name per holding) is `truncated` too: page it with `next_offset`, or narrow it with `member`
- A footing difference is usually the filer's own tagging (an element swap, a fact in the wrong context) — read the section's text before calling it an error{source}

**RELATED TOOLS:**
{chr(10).join(related)}
""",
      "inputSchema": {
        "type": "object",
        "properties": {
          "block": {
            "type": "string",
            "description": (
              "The block id from `disclosures` (a role name or its last segment "
              "also resolves)."
            ),
          },
          **self._selector_properties(),
          "periods": {
            "type": "array",
            "items": {"type": "string"},
            "description": (
              "Period keys to keep, from a previous call's `columns`. Omit for "
              "the budgeted default."
            ),
          },
          "member": {
            "type": "string",
            "description": (
              "Keep only breakdowns whose member key contains this text (a "
              "segment name)."
            ),
          },
          "max_rows": {
            "type": "integer",
            "description": f"Cap on presentation rows (1–{MAX_BLOCK_ROWS}; default {MAX_BLOCK_ROWS}).",
          },
          "max_members": {
            "type": "integer",
            "description": (
              f"An explicit cap on member breakdowns (1–{MAX_BLOCK_MEMBERS}) "
              "instead of the response budget."
            ),
          },
          "offset": {
            "type": "integer",
            "description": "Rows to skip: the `next_offset` a truncated response returned.",
          },
        },
        "required": ["block"],
        "additionalProperties": False,
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> dict[str, Any]:
    self._log_tool_execution("information-block", arguments)
    block = _clean(arguments.get("block"))
    if not block:
      return {"error": "block is required — take its id from `disclosures`."}
    periods_arg = arguments.get("periods")
    periods = (
      [str(p) for p in periods_arg if str(p).strip()]
      if isinstance(periods_arg, list)
      else None
    )
    try:
      max_rows = _cap(arguments.get("max_rows"), MAX_BLOCK_ROWS)
      max_members = _cap(arguments.get("max_members"), MAX_BLOCK_MEMBERS)
      offset = max(0, int(arguments.get("offset") or 0))
    except TypeError, ValueError:
      return {"error": "max_rows, max_members and offset must be whole numbers."}
    graph_id = self.client.graph_id
    try:
      report_id, resolved = await resolve_report(
        graph_id,
        report_id=_clean(arguments.get("report_id")),
        ticker=_clean(arguments.get("ticker")),
        fiscal_year=arguments.get("fiscal_year"),
        period_type=_clean(arguments.get("period_type")),
      )
      result = await query_information_block(
        graph_id,
        report_id,
        block,
        periods=periods or None,
        member=_clean(arguments.get("member")),
        max_rows=max_rows,
        max_members=max_members,
        offset=offset or None,
        coordinates=report_coordinates(resolved),
      )
    except (
      ReportSelectorError,
      ReportNotFoundError,
      ReportTooLargeError,
      BlockNotFoundError,
    ) as exc:
      return {"error": str(exc)}
    if resolved:
      result["resolved_report"] = resolved_report_info(resolved)
    return result
