"""The MCP `instructions` handshake text for a graph.

It sits in the agent's context all session, so it stays short and routes by
tool family. Shared repositories supply authored text; other graphs are
generated from the exposed tool names, so the text never names a tool the
graph lacks.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any


def _block(*lines: str) -> str:
  return "\n".join(line for line in lines if line)


def build_instructions(
  *,
  graph_id: str,
  tool_names: set[str],
  is_shared_repo: bool,
  read_only: bool,
  authored_override: str | None = None,
  entities: Sequence[Mapping[str, Any]] | None = None,
  parent_graph_id: str | None = None,
) -> str | None:
  """`authored_override` is used verbatim. None when there is nothing to say.
  `entities` is the ledger graph's reporting group (`mcp.entities`), named so
  the session knows which books each `entity_id` means. `parent_graph_id` is
  set for a subgraph."""
  if authored_override and authored_override.strip():
    return authored_override.strip()

  has = tool_names.__contains__
  has_ledger = (
    has("get-close-playbook") or has("suggest-mapping") or has("get-unmapped-elements")
  )
  has_portfolio = has("create-portfolio-block") or has("create-security")

  # Header by graph category.
  if is_shared_repo:
    header = (
      f"Connected to shared repository `{graph_id}` — curated, READ-ONLY data "
      "for analysis and exploration."
    )
  elif parent_graph_id:
    # A subgraph serves none of its parent's ledger tools, but it can carry
    # the parent's tables: never describe it as a bare custom graph.
    header = (
      f"Connected to subgraph `{graph_id}` of `{parent_graph_id}`: a workspace "
      "with its own tables and rows. It may already hold tables you did not "
      "add (a ledger graph's subgraph starts with the ledger's tables)"
      + (
        ", so read `get-graph-schema` before creating any."
        if has("get-graph-schema")
        else "."
      )
      + " A tool the parent serves and this subgraph does not is not served "
      f"here: call it on `{parent_graph_id}`."
    )
  elif has_ledger:
    header = (
      f"Connected to a RoboLedger entity graph `{graph_id}` — a live general "
      "ledger with XBRL-grade financial reporting. Reads and writes."
    )
  elif has_portfolio:
    header = (
      f"Connected to a RoboInvestor entity graph `{graph_id}` — portfolio and "
      "investment tracking."
    )
  else:
    header = (
      f"Connected to a custom property graph `{graph_id}`. No financial schema "
      "extension is installed."
    )

  sections: list[str] = [header]

  if has_ledger and entities:
    sections.append(_block(*_entity_lines(entities, has)))

  # Close / month-end — anchored on the playbook tool.
  if has("get-close-playbook"):
    close_lines = [
      "CLOSE / MONTH-END",
      (
        "- Before setting up or running a close, call `get-close-playbook` "
        "FIRST — it lays out the exact tool sequence, the setup decisions, "
        "and the gotchas. Don't improvise the close from individual tool "
        "schemas."
      ),
    ]
    orient_tools = [
      t for t in ("get-fiscal-calendar", "get-period-close-status") if has(t)
    ]
    if orient_tools:
      orient = "- Orient with " + " and ".join(f"`{t}`" for t in orient_tools)
      if has("get-graph-sync-status"):
        orient += "; check data freshness with `get-graph-sync-status`."
      else:
        orient += "."
      close_lines.append(orient)
    if has("sync-connection"):
      close_lines.append(
        "- Stale source data (`sync_stale` blocker)? Pull fresh data with "
        "`sync-connection`, verify the outcome via `get-graph-sync-status` "
        "(connections[].last_sync_result), then re-check "
        "`get-fiscal-calendar`."
      )
    books = [
      text
      for tool, text in (
        ("get-trial-balance", "`get-trial-balance`"),
        (
          "list-journal-entries",
          "`list-journal-entries` (`status='draft'` is what the close will post)",
        ),
        (
          "list-reconciliations",
          "`list-reconciliations(period)`, what the close waits on",
        ),
      )
      if has(tool)
    ]
    if books:
      close_lines.append(
        "- The books as they stand, from the ledger rather than the graph that "
        "lags it: " + "; ".join(books) + "."
      )
    sections.append(_block(*close_lines))

  # Chart-of-accounts mapping.
  if has("suggest-mapping") or has("get-unmapped-elements"):
    coa_lines = [
      "CHART OF ACCOUNTS / MAPPING",
      "- See what's unmapped → `get-unmapped-elements`; get suggestions → "
      "`suggest-mapping`; inspect structures → `list-mapping-structures` / "
      "`get-mapping-summary`.",
    ]
    if has("list-accounts"):
      coa_lines.append(
        "- The chart itself → `list-accounts`"
        + (
          "; a reporting concept by phrase or qname → `search-library-elements`"
          if has("search-library-elements")
          else ""
        )
        + (
          "; balances rolled up to reporting concepts → `get-mapped-trial-balance`"
          if has("get-mapped-trial-balance")
          else ""
        )
        + "."
      )
    if has("get-account-register"):
      coa_lines.append(
        "- Why an account's balance is what it is → `get-account-register("
        "account_id, start_date, end_date, entity_id)`: its posted lines, "
        "oldest first, each with the balance it leaves and the entry and event "
        "behind it."
      )
    sections.append(_block(*coa_lines))

  # The inbox loop for bank-feed lines: classify, then commit.
  if has("update-event-block") and has("list-event-blocks"):
    inbox_lines = [
      "INBOX / BANK FEED",
      (
        "- A bank feed (Mercury, Plaid) lands every posted transaction `captured` "
        "with `metadata.suggested_element_id` + `suggested_account_name`; "
        "nothing posts until it is classified. Find them → "
        "`list-event-blocks(source='mercury' or 'plaid', status='captured')`."
      ),
      (
        "- `metadata.suggestion_source` says where a suggestion came from: "
        "`open_item` means the line pays an open bill or invoice of the "
        "counterparty's exactly (`suggestion_basis` names it); taking that "
        "suggestion classifies the line to the payables or receivables "
        "account and settles the item, so the cost is not counted twice; "
        "another account is refused unless the patch says "
        "`not_a_settlement: true`. "
        "`agent_default` is the counterparty's own default, learned from the "
        "lines committed before it (`suggestion_basis` says how often it held), "
        "so trust it, unless the basis says the line is far larger than that "
        "counterparty's usual: then read the description, since it may need "
        "another account or a split, and a batch leaves it for you. `tier0` is "
        "only the bank's category. Every commit "
        "teaches the default; to move it to the account you chose instead, add "
        "`remember_classification: true` to the commit's `metadata_patch`."
      ),
      (
        "- Classify one → `update-event-block(event_id, "
        "transition_to='classified', metadata_patch={classified_element_id, "
        "classified_by: 'ai', basis})`. A split: `classified_allocations: "
        "[{element_id, amount}]` — positive cents summing to the line's "
        "absolute amount. To take the suggestion as-is: "
        "`metadata_patch={accept_suggestion: true}` (only when "
        "`suggested_element_id` is set; a name-only suggestion needs a "
        "choice). Classifying validates the choice — one that resolves no "
        "account is refused there, with the reason."
      ),
      (
        "- A line that is a financing or investing flow (a loan drawn, a "
        "capital contribution, an equipment purchase) also gets "
        "`classified_flow_qname` (e.g. `rs-gaap:ProceedsFromIssuanceOfLongTermDebt`), "
        "the override of the account's default flow that the cash flow and "
        "equity statements read."
        + (
          " The rows this company's statement offers are "
          "`list-flow-candidates(entity_id)`."
          if has("list-flow-candidates")
          else ""
        )
        + " It can be set "
        "on a posted line too: that re-tags it in place. A journal entry's "
        "line takes `flow_qname` the same way, at creation or through "
        "`update-journal-entry(line_flows=[{line_id, flow_qname}])` on a "
        "posted entry; the lines on the other side in step with it follow."
      ),
      (
        "- Post it → `transition_to='committed'` (a person, or you when "
        "asked): the handler writes DR/CR against the linked bank account as "
        "a draft that close posts. An unclassified bank line is refused at "
        "commit — never force it. Internal transfers are pre-classified "
        "(both bank legs known) and commit as they are."
      ),
      (
        "- Many at once → `accept-suggestions`: every open line with a "
        "suggestion that the filters select (`source`, `agent_id`, "
        "`suggestion_source='agent_default'` for the learned ones, a date "
        "range, or explicit `event_ids`) is classified to it, and posted too "
        "with `commit: true`; a line it cannot take comes back `skipped` with "
        "the reason, never forced. `dry_run: true` counts first."
        + (
          " What share of a month's lines needed a person's choice is "
          "`get-classification-stats(period)`."
          if has("get-classification-stats")
          else ""
        )
      ),
    ]
    if has("recall") and has("remember"):
      inbox_lines.append(
        "- `recall` the counterparty only when overriding its default or when "
        "the line has none, and `remember` the why behind an exception "
        "('Gusto is payroll, except the annual fee: professional fees'). The "
        "default holds the what."
      )
    if has("learn-classification-defaults"):
      inbox_lines.append(
        "- Books classified before defaults were learned → "
        "`learn-classification-defaults` once seeds each counterparty from its "
        "committed lines."
      )
    if has("list-dimensions"):
      inbox_lines.append(
        "- Departments, classes, locations and projects → `list-dimensions`. "
        "A journal line carries one member per axis (`dimension_ids`); "
        "`update-journal-entry(line_dimensions=...)` re-tags a posted line in "
        "place. `live-financial-statement(dimension={type})` reads the income "
        "statement with a column per member, plus Unallocated and Total. "
        "A bank line's department goes beside its account: "
        "`metadata_patch.classified_dimension_ids` (or `dimension_ids` on a "
        "split part), and on a posted line the same patch re-tags it in place."
      )
    if has("aged-balances"):
      inbox_lines.append(
        "- Who owes the company, and whom it owes → `aged-balances(kind, "
        "as_of)`: open invoices or bills by days past due, a row per "
        "counterparty, and each entity's tie-out to its control account. "
        "An invoice or bill recorded here takes `due_date` or `terms_days`; "
        "without either it is due on receipt."
      )
      inbox_lines.append(
        "- A bank line that pays a bill or an invoice settles it only by a "
        "person's choice: "
        + (
          "`list-discharge-candidates(event_id)` ranks the open items (exact "
          "amount first), and "
          if has("list-discharge-candidates")
          else ""
        )
        + "the commit records the pick with `discharge_allocations: "
        "[{obligation_event_id, amount}]`, several for a split. A line with no "
        "pick commits as it is, and its bill stays open."
      )
    if has("preview-event-block"):
      inbox_lines.append(
        "- Unsure what a commit would write? `preview-event-block` with the "
        "line's fields (from `get-event-block`) and your classification in "
        "`metadata` shows the planned entry."
      )
    sections.append(_block(*inbox_lines))

  # Reporting & analysis — only the bits that are live.
  report_bits: list[str] = []
  if has("live-financial-statement"):
    report_bits.append("live statements → `live-financial-statement`")
  if has("build-fact-grid"):
    report_bits.append("multidimensional pivots → `build-fact-grid`")
  if has("financial-statement-analysis"):
    report_bits.append("company analysis → `financial-statement-analysis`")
  if has("disclosures") and has("information-block"):
    report_bits.append(
      "a report's sections → `disclosures` (the map, cheap) then "
      "`information-block` (one section whole: breakdowns, footing, text)"
    )
  if has("search-text") and has("read-text"):
    report_bits.append(
      "words inside one filing's whole text → `search-text`, then `read-text` "
      "from a hit's offset"
    )
  if report_bits:
    report_lines = ["- " + "; ".join(report_bits) + "."]
    if has("get-graph-sync-status"):
      report_lines.append(
        "- `read-graph-cypher`, `build-fact-grid` and `financial-statement-analysis` "
        "read the graph, which is rebuilt after the books change. While it is "
        "behind, their answer carries `graph_freshness`: say so beside any number "
        "you quote from it, or read `live-financial-statement` for the books as "
        "they stand."
      )
    sections.append(_block("REPORTING & ANALYSIS", *report_lines))

  # Portfolios & securities.
  if has_portfolio:
    sections.append(
      _block(
        "PORTFOLIOS & SECURITIES",
        "- Portfolios → `create-portfolio-block` / `update-portfolio-block`; "
        "securities → `create-security` / `update-security`.",
      )
    )

  # Reports received from companies that keep their books elsewhere.
  if has("ingest-report"):
    receive_lines = [
      "- A company that is not on the platform is an issuer → `create-issuer`, "
      "once. Its reports, read out of a PDF or a workbook, load with "
      "`ingest-report`.",
      "- Send values, not layout: one fact per number with its concept, date, "
      "unit, `decimals` and the `source` it was read from (`file.pdf#page=3`, "
      "`file.xlsx#sheet=BS&cell=B10`). For a balance sheet or an income "
      "statement, name the section with its `block_type` and "
      "`layout: library`: the statement is laid out from the library and "
      "every total is checked against the lines beneath it. Send every line "
      "the statement prints, totals and subtotals included, for every column "
      "you load.",
      "- A value carries the sign of its concept, not of the page: a contra "
      "line printed as (179,000) under a credit-balance concept (an "
      "allowance, accumulated depreciation, an inventory reserve) is sent as "
      "179000, and a loss under a gain concept is negative.",
      "- A value that belongs to a column or a breakdown (a fund, a segment, "
      "governmental activities) names it in `dims`, axis to member, or in "
      "`typed_dims` for a name the reporter gives; declare the axis and each "
      "member in `concepts` as `abstract`. It loads as a fact beside the "
      "totals. For a report stated in columns, `check_breakdowns: true` foots "
      "every column.",
    ]
    if has("search-library-elements"):
      receive_lines.append(
        "- Name each line with a library concept → `search-library-elements` "
        "with `whole_library: true` and `brief: true`; the closest name comes "
        "first. Where the document words the line differently, send its wording "
        "in `labels` rather than declaring a concept for it. Only "
        "when the library has none, declare a concept of the firm's own in "
        "`concepts` and give it a line in the section's `lines` with the "
        "`parent` it adds into and `weight: 1`. A KPI table gives all its lines."
      )
      receive_lines.append(
        "- A statement keeps the library's structure. A concept of the firm's "
        "own is refused unless it adds into a library concept's total, and "
        "moving a library concept to a different line is recorded in "
        "`departures` (`conforms_to_library: false`). Move one only when the "
        "document's own totals do not foot otherwise."
      )
    receive_lines.append(
      "- Run `dry_run: true` first and expect a refusal or two. "
      "`does_not_foot` lists the date, the reported total and every line that "
      "was counted toward it, so the cause is visible: a wrong sign, a "
      "mistyped value, a line the library files under a different total than "
      "this company does, or a line it does not place (named at the end). For "
      "the last two, add the line to the section's `lines` with the `parent` "
      "this document puts it under; a line given replaces the library's "
      "placement. Never drop or change a value to make a total agree."
    )
    if has("create-report-upload"):
      receive_lines.append(
        "- A report that is already a file (a holon or Tavi JSON) is not typed "
        "out: `create-report-upload`, run the command it returns, then "
        "`ingest-report` with the `upload_id`. A filing's own totals do not "
        "always foot; where `does_not_foot` is the only refusal, load it with "
        "`record_footing_differences: true` and change nothing."
      )
    if has("set-report-mapping") and has("standardize-report"):
      receive_lines.append(
        "- Into a fund's own framework → read the framework "
        "(`get-taxonomy-block`), write the company's mapping "
        "(`set-report-mapping`; every call returns a new `mapping_id`), then "
        "`standardize-report` with `dry_run: true`. Read every check and "
        "every value in `left` before storing. A term's weight applies to the "
        "value as reported: `information-block` shows a `negated` row with "
        "its sign reversed."
      )
    if has("list-reports") and has("information-block"):
      receive_lines.append(
        "- Read it back → `list-reports(entity_id)` for its id, `disclosures` "
        "for its sections, `information-block` for one section's rows, and "
        "compare a few totals with the document."
      )
    sections.append(_block("RECEIVING REPORTS", *receive_lines))

  # Exploration / querying — present on essentially every graph.
  explore_lines = ["EXPLORE"]
  explore_start = [t for t in ("get-graph-schema", "get-example-queries") if has(t)]
  if explore_start:
    explore_lines.append(
      "- Start with " + " and ".join(f"`{t}`" for t in explore_start) + "."
    )
  query_bits: list[str] = []
  if has("query-graphql"):
    query_bits.append("typed reads → `query-graphql`")
  if has("read-graph-cypher"):
    query_bits.append("raw traversal → `read-graph-cypher`")
  if query_bits:
    explore_lines.append("- " + "; ".join(query_bits) + ".")
  if not read_only and has("write-graph-cypher"):
    explore_lines.append(
      "- Writes → `write-graph-cypher`. Tables → `create-subgraph-node-table`, "
      "`create-subgraph-relationship-table`, `alter-subgraph-table`, "
      "`drop-subgraph-table`."
    )
  if not read_only and has("create-subgraph-import"):
    explore_lines.append(
      "- Many rows at once → `create-subgraph-import`, PUT a Parquet file per table, "
      "then `run-subgraph-import`. Rows are added; nothing is rebuilt."
    )
  if len(explore_lines) > 1:
    sections.append(_block(*explore_lines))

  # Semantic memory — durable notes the agent writes and recalls across sessions.
  if has("recall") or has("remember"):
    mem_lines = ["MEMORY"]
    if has("recall"):
      mem_lines.append(
        "- Recall what you've stored before → `recall` (ranked semantic search "
        "over this graph's memory); check it before re-deriving context you may "
        "already know."
      )
    if has("remember") and not read_only:
      mem_lines.append(
        "- Persist a durable fact or decision → `remember`; remove a stale one → "
        "`forget`."
      )
    if len(mem_lines) > 1:
      sections.append(_block(*mem_lines))

  # Tenant procedure docs, which the close playbook defers to.
  if has("search-documents") and has("get-close-playbook"):
    sections.append(
      "ALSO run `search-documents` for this company's own procedure and policy "
      "docs — they capture tenant-specific accounts and quirks the generic "
      "playbooks can't."
    )

  if is_shared_repo:
    sections.append(
      "This is shared read-only data: period close, mapping, and write "
      "operations are unavailable here."
    )

  # Docs as URLs, so a model can cite them.
  if is_shared_repo:
    # Only reached by a future repository without authored instructions;
    # the SEC guide is named for `sec` alone.
    doc_lines = (
      [
        "- https://robosystems.ai/docs/guides/sec-filings — what to ask of the "
        "filings, and the rules that decide whether a number is right"
      ]
      if graph_id == "sec"
      else [
        "- https://robosystems.ai/docs/guides — the platform: connecting a "
        "client, graph access, shared repositories, credits"
      ]
    )
  elif has_ledger:
    doc_lines = [
      "- https://roboledger.ai/docs — what RoboLedger does with a company's "
      "books: reporting, planning, the close, and what writes back to QuickBooks",
      "- https://robosystems.ai/docs/guides — the platform itself: connecting a "
      "client, graph access, SEC filings, credits",
    ]
  else:
    doc_lines = [
      "- https://robosystems.ai/docs/guides — the platform: connecting a "
      "client, graph access, SEC filings, credits"
    ]
  sections.append(_block("DOCUMENTATION", *doc_lines))

  result = "\n\n".join(s for s in sections if s).strip()
  return result or None


# A member the group does not sum, by its consolidation method.
_NOT_SUMMED = {
  "equity": "equity method, not summed",
  "cost": "an investment at cost, not summed",
}


def _entity_lines(entities: Sequence[Mapping[str, Any]], has) -> list[str]:
  """The reporting group, and the one rule for naming an entity."""

  def label(entity: Mapping[str, Any]) -> str:
    return f"`{entity['name']}` (`{entity['id']}`)"

  def member(entity: Mapping[str, Any]) -> str:
    notes = []
    if left := entity.get("left_on"):
      notes.append(f"left the group {str(left)[:7]}")
    if note := _NOT_SUMMED.get(entity.get("consolidation_method") or ""):
      notes.append(note)
    return label(entity) + (f" ({'; '.join(notes)})" if notes else "")

  def is_consolidation(entity: Mapping[str, Any]) -> bool:
    return entity.get("entity_role") == "consolidation"

  parents = [e for e in entities if e.get("is_group_parent")]
  parent = parents[0] if parents else entities[0]
  adjustments = [e for e in entities if e is not parent and is_consolidation(e)]
  subs = [e for e in entities if e is not parent and not is_consolidation(e)]
  adds = " `create-entity` adds one." if has("create-entity") else ""
  lists = " `get-graph-info` lists them." if has("get-graph-info") else ""
  if not subs and not adjustments:
    return [
      "ENTITIES",
      (
        f"- One entity so far: {label(parent)}, the group parent.{adds} A "
        "subsidiary keeps its own books, chart and calendar, and every ledger "
        "tool then takes `entity_id`, omitted meaning the group parent."
      ),
    ]
  group = f"- This graph is one reporting group. Group parent: {label(parent)}."
  if subs:
    group += " Subsidiaries: " + ", ".join(member(e) for e in subs) + "."
  if adjustments:
    group += " Consolidation entity: " + ", ".join(label(e) for e in adjustments) + "."
  lines = [
    "ENTITIES",
    group,
    (
      "- Every ledger tool takes `entity_id`; omitted, it acts on the group "
      "parent. A subsidiary's books, chart, calendar and close are its own — "
      f"name it on every call about it.{adds}{lists}"
    ),
  ]
  if adjustments or any(e.get("consolidation_method") in _NOT_SUMMED for e in subs):
    lines += _consolidation_lines(adjustments, has)
  return lines


def _consolidation_lines(adjustments: Sequence[Mapping[str, Any]], has) -> list[str]:
  """The consolidation entity, the two group scopes, and what a tag does on
  an elimination — each line riding the tool it names; nothing, header
  included, when no line survives."""
  lines: list[str] = []
  for entity in adjustments:
    lines.append(
      f"- `{entity['name']}` (`{entity['id']}`) is the group's consolidation "
      "entity: the consolidating entries post there — the parent's investment "
      "against each subsidiary's capital, the balances the companies owe each "
      "other, an outside owner's share of a subsidiary as noncontrolling "
      "interest — and only the consolidated statements read them. No operating "
      "company's statements ever include them."
    )
  if has("live-financial-statement"):
    lines.append(
      "- `live-financial-statement` on the group parent takes `scope`: "
      "`consolidated` is the members plus the consolidation entity, what a "
      "question about the group reads; `combined` is the members alone, "
      "nothing eliminated. A member on the equity method (`consolidation_method`, "
      "from its share) is never summed: the group carries its investment and its "
      "share of the member's result instead."
    )
  if adjustments and has("consolidation-worksheet"):
    lines.append(
      "- `consolidation-worksheet` lays the group's statement out by entity: "
      "each member, their combined sum, the consolidation entity's "
      "adjustments, the consolidated total, and an equity-method member "
      "beside the sum. Read it to check a consolidating entry."
    )
  if adjustments and has("preview-consolidation-entries"):
    lines.append(
      "- `preview-consolidation-entries(period)` computes a month's "
      "consolidating entries from the books: each kind and member brought to "
      "its month-end balance, less what the consolidation entity already "
      "holds. A consolidating entry posted by hand carries its "
      "`adjustment_kind` and `adjusts_entity_id` in the journal entry's "
      "metadata, so it counts toward what is held."
    )
  if adjustments and has("propose-consolidation-entries"):
    lines.append(
      "- `propose-consolidation-entries(period)` writes them as drafts in the "
      "consolidation entity, replacing its own earlier drafts of the month; "
      "the consolidation entity's close posts them. On its first month, what "
      "earlier history already needed is recorded as its opening, posted. A "
      "residual is returned beside them, never plugged: explain it or post it "
      "by hand with a basis."
    )
  if adjustments and has("close-period"):
    lines.append(
      "- The consolidation entity's close is the group close: "
      "`close-period(entity_id=<consolidation entity>, period)` closes the "
      "group's month once every entity the month consolidates has closed it, "
      "its consolidating entries are posted or drafted, no residual or "
      "intercompany disagreement is left, and the consolidated statements "
      "pass. Its `get-fiscal-calendar` names what holds it (`group_*`). A "
      "member's month the group has closed reopens only after the group's. "
      "The close stamps the group's consolidated statements as the "
      "consolidation entity's own: read the closed group statements with its "
      "`entity_id`."
    )
  if adjustments and has("set-allocation-override"):
    lines.append(
      "- A member whose outside owners take a share of its result other than "
      "their percentage (a preferred return, a waterfall) gets "
      "`set-allocation-override(entity_id, period, amount or percentage, "
      "basis)` for the month, never a hand entry of `nci_allocation`, which "
      "the engine would reverse back to pro rata."
    )
  if adjustments and has("record-acquisition"):
    lines.append(
      "- A member bought from its owners mid-life (a residual with `cause: "
      "pre_acquisition`) gets its balance sheet at acquisition through "
      "`record-opening-balance` on its own books, then `record-acquisition("
      "entity_id, consideration, basis)` with what the parent paid the sellers "
      "and any fair-value step-ups; never a hand entry to goodwill. Ask the "
      "person for the consideration and fair values: none is ever estimated."
    )
  if adjustments and has("record-ownership-change"):
    lines.append(
      "- The parent buying more of a member from its outside owners, or "
      "selling some of it to them while keeping control, gets "
      "`record-ownership-change(entity_id, period, ownership_pct, "
      "consideration, basis)` with the price, never "
      "`update-entity(ownership_pct=…)` alone, which leaves the price "
      "unrecorded and the month's investment elimination withheld. A sale's "
      "proceeds, carrying amount and gain stay on the parent's own entry; "
      "the group reverses the gain."
    )
  if adjustments and has("record-deconsolidation"):
    lines.append(
      "- A member that leaves the group (sold, dissolved, control lost) gets "
      "`update-entity(entity_id, left_on=<its last day>)` once its books are "
      "closed through that month and its feeds disconnected, then "
      "`record-deconsolidation(entity_id, consideration, basis)`: the "
      "consolidation entity's draft for the month after takes off what it "
      "still holds for the member and the gain or loss on its leaving; the "
      "parent's own sale entry stays on its books. Never a hand entry of kind "
      "`deconsolidation` for what the engine can compute."
    )
  if adjustments and has("update-journal-entry"):
    lines.append(
      "- A line of the consolidation entity that carries a `flow_qname` counts "
      "on the cash flow on its own, cash-effect signed (a credit is an inflow), "
      "so an elimination offsets the flow a member's line produced. A tag "
      "there stays on the line it is written on: tag each line with the row "
      "it offsets."
    )
  return ["CONSOLIDATION", *lines] if lines else []
