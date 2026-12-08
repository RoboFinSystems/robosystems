#!/usr/bin/env python3
"""Cascade Advisory Group LLC — RoboLedger end-to-end demo.

Builds a complete RoboLedger tenant for a synthetic boutique management
consulting firm: chart of accounts, counterparty agents, typed REA business
events, CoA→rs-gaap mappings, depreciation and prepaid amortization schedules,
accounting policy documents, and a filed trailing-year annual report. The run leaves
exactly one fiscal period queued for close, so you can drive the month-end
close from Claude Desktop or any MCP client the moment it finishes.

Dates are generated relative to today over a rolling 16-month window, so the
demo stays evergreen no matter when it runs.

**Transport rule**: every piece of content goes through the HTTP API via
`LedgerClient` — the same surface the frontend UI and MCP tools use. That
emulates data arriving from outside the system the way a real customer's
integration does. The one exception is `_reset.py`, which uses direct DB access
to clean up between runs; that path is deliberately NOT a product operation.

Prerequisites:
    just start        # Docker stack (API, PostgreSQL, Valkey, LadybugDB)
    just demo-user    # writes credentials to .local/config.json

Usage:
    just demo-roboledger                    # create a graph and load everything
    just demo-roboledger <graph_id>         # load into an existing graph
    just demo-roboledger --dry-run          # validate the synthetic data only
    just demo-roboledger --ai               # map the CoA with the MappingOperator
                                            #   instead of the table in mappings.py
                                            #   (requires AWS Bedrock)
    just demo-roboledger --skeleton         # user + empty graph, no data — for
                                            #   connecting a QuickBooks sandbox
                                            #   by hand through the UI
    just demo-roboledger --entity-type=corporation  # llc (default) | corporation
                                                    #   | partnership

Against a deployed API, pass an already-provisioned, empty graph and put the
account's API key in ``.local/config.<host>.json``; the reset is skipped:

    DEMO_API_URL=https://<api-host> just demo-roboledger <graph_id>

Expect a few minutes of progress output ending in a summary with the graph id,
the period queued for close, the filed annual report id and viewer URL, and a
numbered list of close prompts to try.
"""

from __future__ import annotations
from typing import Any

import json
import os
import sys
import time
from collections import Counter
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import urlparse

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

SOURCE = "native"
CONNECTION_ID = "demo_cascade"
CREATED_BY = "demo:cascade"
DEMO_NAME = "cascade_demo"
COMPANY_NAME = "Cascade Advisory Group LLC"
# Cascade's own legal form: an LLC, so its statements render member's equity.
# `--entity-type` loads the same books under another form into its own slot.
DEFAULT_ENTITY_TYPE = "llc"

# The API this demo loads into. Defaults to the local stack; set DEMO_API_URL to
# point at a deployed environment, in which case every step is ordinary API
# traffic against an account that already holds a provisioned graph. This
# mirrors examples/_scenario/runner.py — the off-local guards below are the
# reason a remote run cannot reach the direct-DB reset (F10).
_LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1", "0.0.0.0", "host.docker.internal"})
BASE_URL = os.environ.get("DEMO_API_URL", "http://localhost:8000").rstrip("/")


def _is_local_target() -> bool:
  return (urlparse(BASE_URL).hostname or "") in _LOCAL_HOSTS


def _credentials_file() -> Path:
  """Credentials + demo-slot map, kept in a separate file per target.

  Local runs use ``.local/config.json``; a remote target uses
  ``.local/config.<host>.json`` so a later local run cannot silently reuse a
  remote graph id from the slot map (and vice versa). Same rationale as
  ``_scenario.runner._credentials_file``.
  """
  if _is_local_target():
    return Path(".local/config.json")
  host = (urlparse(BASE_URL).hostname or "remote").replace(".", "-")
  return Path(f".local/config.{host}.json")


CREDENTIALS_FILE = _credentials_file()

# Skeleton mode: creates an empty roboledger graph for manual QB sandbox
# connect via the UI. Different DEMO_NAME slot so it doesn't collide with
# the full Cascade demo in .local/config.json. The placeholder Entity name
# is overwritten by QB CompanyInfo on first sync.
SKELETON_DEMO_NAME = "roboledger_skeleton"
SKELETON_GRAPH_NAME = "RoboLedger Skeleton"
SKELETON_ENTITY_NAME = "Skeleton Demo Tenant"


# ---------------------------------------------------------------------------
# LedgerClient helper
# ---------------------------------------------------------------------------


def _client_config() -> dict[str, str]:
  """Build the standard SDK client config from saved credentials."""
  if not CREDENTIALS_FILE.exists():
    if _is_local_target():
      print("  ERROR: No credentials file. Run `just demo-user` first.")
    else:
      print(f"  ERROR: No credentials for {BASE_URL}.")
      print(f"  Write the account's API key to {CREDENTIALS_FILE} as")
      print('  {"api_key": "..."} — demo-user only registers against local.')
    sys.exit(1)
  creds = json.loads(CREDENTIALS_FILE.read_text())
  return {"base_url": BASE_URL, "token": creds.get("api_key", "")}


def _get_ledger_client():
  """Construct a LedgerClient from saved credentials."""
  from robosystems_client.clients.ledger_client import LedgerClient

  return LedgerClient(_client_config())


def _get_document_client():
  """Construct a DocumentClient from saved credentials."""
  from robosystems_client.clients.document_client import DocumentClient

  return DocumentClient(_client_config())


def _get_graph_client():
  """Construct a GraphClient from saved credentials."""
  from robosystems_client.clients.graph_client import GraphClient

  return GraphClient(_client_config())


def _get_operation_client():
  """Construct an OperationClient from saved credentials."""
  from robosystems_client.clients.operation_client import OperationClient

  return OperationClient(_client_config())


# ---------------------------------------------------------------------------
# Step 1: Create graph via API
# ---------------------------------------------------------------------------


def _require_entity_type(graph_id: str, entity_type: str, demo_slot: str) -> None:
  """Stop when a reused graph's entity has another legal form.

  The form is fixed when the graph is created: it picks the Reporting Style
  the statements render with, while the equity mappings this run writes follow
  ``entity_type``. Loading one form's mappings under the other's style drops
  the equity rows, so a graph made under another form is not reused.
  """
  entity = _get_ledger_client().get_entity(graph_id)
  current = (getattr(entity, "entity_type", None) or "corporation").lower()
  if current != entity_type:
    print(f"\n  ERROR: graph {graph_id} in slot '{demo_slot}' was created as a")
    print(f"  {current}, and this run loads Cascade as a {entity_type}. Remove the")
    print(f"  '{demo_slot}' slot from {CREDENTIALS_FILE} to create a new graph, or")
    print(f"  pass --entity-type={current} to load this one under its own form.")
    sys.exit(1)


def create_demo_graph(
  skeleton: bool = False, entity_type: str = DEFAULT_ENTITY_TYPE
) -> str:
  """Create user + roboledger graph via the API.

  When ``skeleton=True``, provisions an empty graph (placeholder Entity,
  no synthetic data) under a separate ``.local/config.json`` slot so it
  doesn't collide with the full Cascade demo. The placeholder Entity is
  overwritten by QB CompanyInfo on first sync.

  ``entity_type`` sets the entity's legal form on the create request, which
  the backend uses to prefill the graph's Reporting Style (partnership →
  PART, llc → LLC, else corporate). Cascade is an LLC; any other form uses a
  separate credential slot so it doesn't collide with the LLC graph.

  Local targets only, as in ``_scenario.runner.create_demo_graph``: registering
  a user and creating a graph on a deployed environment are billed, gated
  product actions. Provision the graph the way a customer does, then pass its id.
  """
  if not _is_local_target():
    print(f"\n  ERROR: {BASE_URL} is not a local target, so this demo will")
    print("  not register a user or create a graph. Provision the graph the")
    print("  way a customer would (checkout, or POST /v1/graphs with a payment")
    print("  method on file) and pass its id as the last argument.")
    sys.exit(1)

  project_root = Path(__file__).resolve().parents[2]
  if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))

  from examples._common.config import get_graph_id, save_graph_id
  from examples.credentials.utils import (
    CredentialContext,
    ensure_user_credentials,
  )

  if skeleton:
    context = CredentialContext(
      base_url=BASE_URL,
      credentials_path=CREDENTIALS_FILE,
      force=False,
      default_name_prefix="RoboLedger Demo",
      default_email_prefix="roboledger_demo",
      api_key_prefix="RoboLedger Demo Key",
      display_title="RoboLedger Skeleton Demo Setup",
    )
  else:
    context = CredentialContext(
      base_url=BASE_URL,
      credentials_path=CREDENTIALS_FILE,
      force=False,
      default_name_prefix="Cascade Demo",
      default_email_prefix="cascade_demo",
      api_key_prefix="Cascade Demo Key",
      display_title="Cascade Advisory Demo Setup",
    )
  credentials = ensure_user_credentials(context)
  api_key = credentials["api_key"]

  if skeleton:
    demo_slot = SKELETON_DEMO_NAME
  elif entity_type != DEFAULT_ENTITY_TYPE:
    demo_slot = f"{DEMO_NAME}_{entity_type}"
  else:
    demo_slot = DEMO_NAME
  existing = get_graph_id(CREDENTIALS_FILE, demo_slot)
  if existing:
    print(f"\nReusing existing graph: {existing}")
    if not skeleton:
      _require_entity_type(existing, entity_type, demo_slot)
    return existing

  from robosystems_client.api.graphs.create_graph import (
    sync_detailed as api_create_graph,
  )
  from robosystems_client.client import AuthenticatedClient
  from robosystems_client.models import CreateGraphRequest, GraphMetadata

  from examples._common.sdk import operation_status

  client = AuthenticatedClient(
    base_url=BASE_URL,
    token=api_key,
    prefix="",
    auth_header_name="X-API-Key",
  )

  if skeleton:
    metadata = GraphMetadata(
      graph_name=SKELETON_GRAPH_NAME,
      description="Empty roboledger graph for manual QB sandbox connect via UI",
      schema_extensions=["roboledger"],
    )
    request = CreateGraphRequest(
      metadata=metadata,
      # `name` + `uri` are required by InitialEntityData. QB CompanyInfo
      # overwrites these on first sync, so placeholders are fine.
      # The client accepts a plain dict here and builds the model itself.
      initial_entity={  # pyright: ignore[reportArgumentType]
        "name": SKELETON_ENTITY_NAME,
        "uri": "https://example.com",
      },
      tags=["demo", "skeleton", "roboledger", "qb-sandbox"],
    )
    print(f"\nCreating graph: {SKELETON_GRAPH_NAME}")
  else:
    # Another form gets a distinct entity name so the equity-form variant is
    # obvious in the render; entity_type drives the prefilled Reporting Style.
    company_name = (
      COMPANY_NAME
      if entity_type == DEFAULT_ENTITY_TYPE
      else f"Cascade Advisory Group ({entity_type.upper()})"
    )
    metadata = GraphMetadata(
      graph_name=company_name,
      description="Boutique management consulting firm — close workflow demo",
      schema_extensions=["roboledger"],
    )
    request = CreateGraphRequest(
      metadata=metadata,
      # The client accepts a plain dict here and builds the model itself.
      initial_entity={  # pyright: ignore[reportArgumentType]
        "name": company_name,
        "uri": "https://cascadeadvisory.com",
        "entity_type": entity_type,
        # A private LLC has no exchange ticker; the platform still keys the
        # entity's account names on a short code (derived from the name when
        # omitted), so name one no exchange could list.
        "ticker": "CASCADE",
      },
      tags=["demo", "cascade", "roboledger", "close-workflow", entity_type],
    )
    print(f"\nCreating graph: {company_name}  (entity_type={entity_type})")
  response = api_create_graph(client=client, body=request)
  if response.status_code >= 400:
    body = response.content.decode() if response.content else "(no body)"
    print(f"Failed to create graph: HTTP {response.status_code}\n  {body}")
    sys.exit(1)
  if not response.parsed:
    print(f"Failed to create graph: empty response (HTTP {response.status_code})")
    sys.exit(1)

  parsed = response.parsed
  graph_id = getattr(parsed, "graph_id", None)
  operation_id = getattr(parsed, "operation_id", None)

  if isinstance(parsed, dict):
    graph_id = parsed.get("graph_id")
    operation_id = parsed.get("operation_id")

  if not graph_id and operation_id:
    print(f"  Queued (operation: {operation_id}), waiting...")
    for _ in range(30):
      time.sleep(2)
      status_data = operation_status(client, operation_id)
      if not status_data:
        continue
      status = status_data.get("status")
      result = status_data.get("result", {})

      if status == "completed":
        graph_id = result.get("graph_id") if isinstance(result, dict) else None
        break
      if status == "failed":
        error = result.get("error") if isinstance(result, dict) else "unknown"
        print(f"  Graph creation failed: {error}")
        sys.exit(1)

  if not graph_id:
    print("  Timed out waiting for graph creation")
    sys.exit(1)

  save_graph_id(
    CREDENTIALS_FILE, demo_slot, graph_id, time.strftime("%Y-%m-%d %H:%M:%S")
  )
  print(f"  Graph created: {graph_id}")
  return graph_id


# ---------------------------------------------------------------------------
# Step 2a: Reset (DB-only — demo cleanup for re-runs)
# ---------------------------------------------------------------------------


def reset_demo(graph_id: str) -> None:
  """Wipe prior demo state so re-runs are idempotent.

  The ONLY direct-DB operation in the demo — everything else goes through the
  HTTP API. It deletes the rows a previous run created while leaving the entity
  and the library-seeded taxonomy in place, so the graph does not have to be
  re-provisioned between runs. See `_reset.py` for why this is deliberately not
  a product operation.

  **Local targets only (F10).** ``reset_demo_state`` issues raw DELETEs against
  whatever ``EXTENSIONS_DATABASE_URL`` points at, which is *not* necessarily the
  same system as ``DEMO_API_URL`` — an SSM tunnel makes a remote database look
  local (tunnels bind offset ports, ``localhost:15432`` for postgres, so the
  default port is never prod by accident, but a URL can still name it). A remote /
  integration target has no business reaching Postgres at all, so the reset is
  simply not run off-local — and ``reset_demo_state`` is imported *inside* the
  local-only branch so the route is unreachable there, not merely skipped. The
  API host proves nothing about the database, though, so ``reset_demo_state``
  also re-checks on the DB side (``examples/_common/local_db.py``: local host
  + not-RDS) before it deletes anything. A graph provisioned on a remote target
  is empty anyway; pass a freshly provisioned graph and re-running over demo
  data will duplicate it, not replace it.
  """
  if not _is_local_target():
    print(f"  SKIPPED — reset is local-only, and the target is {BASE_URL}")
    print("  (raw-DB reset never runs against a remote/integration target;")
    print("  provide a freshly provisioned graph — re-running duplicates data).")
    return

  from ._reset import reset_demo_state

  reset_demo_state(graph_id)


# ---------------------------------------------------------------------------
# Step 2b: Create chart of accounts (via HTTP API)
# ---------------------------------------------------------------------------


def create_chart_of_accounts(graph_id: str) -> tuple[dict[str, str], str, int]:
  """Create the CoA taxonomy, its elements, and the CoA→GAAP mapping structure.

  One POST through the Taxonomy Block envelope creates all three atomically.
  Returns the account-code → element-id lookup that every later step uses to
  address accounts, alongside the taxonomy id and element count.
  """
  from .data import ACCOUNTS

  client = _get_ledger_client()

  elements_payload = [
    {
      "qname": f"coa:{code}",
      "name": name,
      "trait": classification,
      "balance_type": balance_type,
      "description": description,
      "code": code,
      "sub_classification": sub_class,
    }
    for code, name, classification, sub_class, balance_type, description in ACCOUNTS
  ]

  envelope = client.create_taxonomy_block(
    graph_id,
    {
      "name": "Native Chart of Accounts",
      "taxonomy_type": "chart_of_accounts",
      "description": "Tenant chart of accounts for Cascade Advisory Group LLC.",
      "elements": elements_payload,
      "structures": [
        {
          "name": "CoA to US GAAP Mapping",
          "description": "Maps Chart of Accounts to US GAAP reporting concepts",
          "block_type": "coa_mapping",
        },
      ],
      "associations": [],
      "rules": [],
    },
  )
  coa_taxonomy_id = envelope.id

  element_lookup: dict[str, str] = {
    (e.qname or "").split(":", 1)[-1]: e.id
    for e in (envelope.elements or [])
    if e.qname
  }

  return element_lookup, coa_taxonomy_id, len(ACCOUNTS)


# ---------------------------------------------------------------------------
# Step 2c: Create counterparty agents (via HTTP API)
# ---------------------------------------------------------------------------


def create_agents(graph_id: str) -> dict[str, str]:
  """Create counterparty agents (customers, vendors, employees).

  Each agent is posted via `create-agent` — the same surface a real
  customer's integration uses. Returns a name → Agent.id lookup that
  later steps use to populate `event_block.agent_id` on invoice / bill /
  payment events, exercising the REA counterparty linkage that QB
  pipelines surface by default.
  """
  from .agents import AGENTS

  client = _get_ledger_client()
  lookup: dict[str, str] = {}

  for body in AGENTS:
    # No idempotency_key: reset_demo wipes the agents table per-run, but
    # the Valkey idempotency cache outlives the DB reset and would replay
    # a prior run's response (returning stale agent_ids that point at
    # since-deleted rows). The DB-level uniqueness on
    # (source, external_id) is sufficient to dedupe inside a single run.
    try:
      resp = client.create_agent(graph_id, body)
    except Exception as e:
      # A dropped agent is invisible downstream: `agent_lookup.get(name)`
      # then returns None and every event for that counterparty posts with
      # no `agent_id` — the REA linkage the demo exists to show, silently
      # absent. Matches `_scenario/runner.py`.
      raise RuntimeError(
        f"create-agent failed for {body['name']} — {e}\n"
        f"  Created {len(lookup)} agents before the failure; events posted "
        f"against the rest would carry no counterparty."
      ) from e
    lookup[body["name"]] = resp.id

  return lookup


# ---------------------------------------------------------------------------
# Step 2d: Create business events (via HTTP API)
# ---------------------------------------------------------------------------

# Account codes used by the typed-event branching logic — defined as
# constants so the cash / AP semantics are visible at the call site
# rather than buried inside string comparisons.
_CASH_CODE = "1000"
_AP_CODE = "2000"


def _build_line_items(
  lines: list[tuple[str, int, int]],
  element_lookup: dict[str, str],
) -> list[dict] | None:
  """Resolve `(code, debit, credit)` tuples to the event metadata shape.

  Returns None if any element can't be resolved (caller decides whether
  to skip the event or fall back to a generic journal entry).
  """
  out: list[dict] = []
  for elem_code, debit, credit in lines:
    elem_id = element_lookup.get(elem_code)
    if not elem_id:
      return None
    out.append({"element_id": elem_id, "debit_amount": debit, "credit_amount": credit})
  return out


def _can_split_bill_payment(lines: list[tuple[str, int, int]]) -> bool:
  """A bill_payment can be split into bill_received + bill_paid when its
  shape is a vendor purchase: expense/asset DR + cash CR. Liability-side
  debits (e.g. payroll tax deposits crediting cash against an existing
  payable) are settlements, not vendor bills — keep those as plain
  journal entries so we don't misroute the AP intermediate."""
  has_cash_credit = any(code == _CASH_CODE and credit > 0 for code, _, credit in lines)
  has_liability_debit = any(
    code.startswith("2") and debit > 0 for code, debit, _ in lines
  )
  return has_cash_credit and not has_liability_debit


def _land_bank_line(
  client,
  graph_id: str,
  *,
  txn_date: date,
  amount: int,
  memo: str,
  agent_name: str | None,
  agent_id: str | None,
  cash_id: str,
  sequence: int,
) -> str:
  """Land one bank line unclassified, as a feed does; returns its event id.

  `amount` is signed from the company's side: money in is positive. The cash
  account is bound here because a line cannot post without it.
  """
  body: dict = {
    "event_type": "bank_transaction",
    "event_category": "treasury",
    "event_class": "economic",
    "source": "manual",
    "external_id": f"cascade-bank-{txn_date.isoformat()}-{sequence:04d}",
    "occurred_at": f"{txn_date.isoformat()}T00:00:00+00:00",
    "amount": amount,
    "currency": "USD",
    "description": f"{(agent_name or 'Card').upper()} {memo}",
    "resource_type": "money",
    "resource_element_id": cash_id,
    "metadata": {"merchant_name": agent_name} if agent_name else {},
  }
  if agent_id:
    body["agent_id"] = agent_id
  return client.create_event_block(graph_id, body).id


def _commit_bank_line(
  client,
  graph_id: str,
  event_id: str,
  account_id: str,
  settles_event_id: str | None,
) -> None:
  """Classify a bank line and commit it: a draft the month's close posts."""
  classify: dict = {
    "event_id": event_id,
    "transition_to": "classified",
    "metadata_patch": {"classified_element_id": account_id, "classified_by": "user"},
  }
  if settles_event_id:
    classify["discharges_event_id"] = settles_event_id
  client.update_event_block(graph_id, classify)
  client.update_event_block(
    graph_id, {"event_id": event_id, "transition_to": "committed"}
  )


def create_business_events(
  graph_id: str,
  txns: list,
  element_lookup: dict[str, str],
  agent_lookup: dict[str, str],
  *,
  bank_from: date | None = None,
  commit_through: date | None = None,
) -> dict[str, Any]:
  """Create typed business events from synthetic transactions.

  Branches per txn_type so the demo exercises the rich event vocabulary
  rather than collapsing everything to `journal_entry_recorded`:

  - `invoice` → `invoice_issued` (event_category=sales) with `agent_id`
    set to the customer; event_id indexed for the matching payment.
  - `payment` → `payment_received` (event_category=sales) with
    `agent_id` and `discharges_event_id` linking back to the invoice
    (REA duality: payment discharges the AR obligation).
  - `bill_payment` for a known vendor with expense/asset debits → splits
    into a `bill_received` (DR expense/asset, CR AP) followed by a
    `bill_paid` (DR AP, CR cash) with `discharges_event_id` linking back
    to the bill. The AP balance carries between the two events,
    mirroring real-world AR/AP timing.
  - `journal_entry`, `bill_payment` against unknown counterparties, and
    bill_payments structurally identified as liability settlements
    (e.g. payroll tax deposits) → `journal_entry_recorded` with
    `event_category=adjustment` and optional `agent_id`.

  All of those dispatch through the journal_entry_recorded Python
  handler (`robosystems/operations/event_block/python_handlers/registry.py`) —
  the event_type drives inbox classification and the duality chain, not the GL
  posting shape.

  From `bank_from` on, money in and out arrives the way a bank feed delivers
  it instead: a customer's payment, a bill's payment and a card purchase each
  land as a `bank_transaction`. Lines dated through `commit_through` are
  classified and committed here (drafts their month's close posts, and what
  teaches each counterparty its account). Later lines are left unclassified
  in the inbox for the close to work, and a line dated after today has not
  happened yet, so it is not landed at all.
  """
  client = _get_ledger_client()

  # Open invoice events keyed by (customer_name, amount) so the subsequent
  # payment can populate `discharges_event_id`. A queue per key, oldest first:
  # when a customer has several identical-amount invoices in flight, a payment
  # settles the oldest one, as an aging report expects.
  invoice_index: dict[tuple[str, int], list[str]] = {}

  def settle_oldest(key: tuple[str, int]) -> str | None:
    queue = invoice_index.get(key)
    return queue.pop(0) if queue else None

  counts: dict[str, int] = {
    "invoice_issued": 0,
    "payment_received": 0,
    "bill_received": 0,
    "bill_paid": 0,
    "journal_entry_recorded": 0,
    "bank_transaction": 0,
  }
  bank_lines_open = 0
  today = date.today()
  line_item_count = 0
  unmapped = 0

  cash_id = element_lookup.get(_CASH_CODE)
  ap_id = element_lookup.get(_AP_CODE)

  def bank_line(txn_date: date, amount: int, memo: str, agent_name, agent_id) -> str:
    counts["bank_transaction"] += 1
    return _land_bank_line(
      client,
      graph_id,
      txn_date=txn_date,
      amount=amount,
      memo=memo,
      agent_name=agent_name,
      agent_id=agent_id,
      cash_id=cash_id or "",
      sequence=counts["bank_transaction"],
    )

  for txn_date, txn_type, description, agent_name, lines in txns:
    li_list = _build_line_items(lines, element_lookup)
    if li_list is None or len(li_list) < 2:
      unmapped += 1
      continue

    agent_id = agent_lookup.get(agent_name) if agent_name else None
    memo = description or f"{txn_type} on {txn_date}"
    total_amount = sum(dr for _, dr, _ in lines)
    occurred_at = f"{txn_date.isoformat()}T00:00:00+00:00"

    base_metadata = {
      "posting_date": txn_date.isoformat(),
      "memo": memo,
      "line_items": li_list,
      "type": "standard",
      "status": "posted",
    }
    base_body: dict = {
      "event_class": "economic",
      "source": "manual",
      "occurred_at": occurred_at,
      "apply_handlers": True,
      "amount": total_amount,
      "currency": "USD",
      "description": memo,
    }

    as_bank = bank_from is not None and txn_date >= bank_from and cash_id is not None
    # A line the bank has not shown yet; its invoice or bill is still entered.
    not_yet = as_bank and txn_date > today
    work_it = as_bank and commit_through is not None and txn_date <= commit_through

    try:
      if as_bank and txn_type in ("payment", "card_purchase") and not not_yet:
        money_in = txn_type == "payment"
        contra = next(li["element_id"] for li in li_list if li["element_id"] != cash_id)
        settles = settle_oldest((agent_name or "", total_amount)) if money_in else None
        event_id = bank_line(
          txn_date,
          total_amount if money_in else -total_amount,
          memo,
          agent_name,
          agent_id,
        )
        if work_it:
          _commit_bank_line(client, graph_id, event_id, contra, settles)
        else:
          bank_lines_open += 1
        line_item_count += len(li_list)

      elif as_bank and txn_type in ("payment", "card_purchase"):
        pass

      elif txn_type == "invoice":
        body = {
          **base_body,
          "event_type": "invoice_issued",
          "event_category": "sales",
          "agent_id": agent_id,
          "metadata": base_metadata,
        }
        resp = client.create_event_block(graph_id, body)
        invoice_index.setdefault((agent_name or "", total_amount), []).append(resp.id)
        counts["invoice_issued"] += 1
        line_item_count += len(li_list)

      elif txn_type == "payment":
        invoice_evt_id = settle_oldest((agent_name or "", total_amount))
        body = {
          **base_body,
          "event_type": "payment_received",
          "event_category": "sales",
          "agent_id": agent_id,
          "metadata": base_metadata,
        }
        if invoice_evt_id:
          body["discharges_event_id"] = invoice_evt_id
        client.create_event_block(graph_id, body)
        counts["payment_received"] += 1
        line_item_count += len(li_list)

      elif (
        txn_type == "bill_payment"
        and agent_id is not None
        and ap_id is not None
        and cash_id is not None
        and _can_split_bill_payment(lines)
      ):
        # bill_received: rewrite the cash credit to an AP credit
        br_lines = [
          {"element_id": ap_id, "debit_amount": 0, "credit_amount": credit}
          if li["element_id"] == cash_id and li["credit_amount"] > 0
          else li
          for li, (_, _, credit) in zip(li_list, lines, strict=True)
        ]
        br_body = {
          **base_body,
          "event_type": "bill_received",
          "event_category": "purchase",
          "agent_id": agent_id,
          "metadata": {
            **base_metadata,
            "line_items": br_lines,
            "memo": f"Bill: {memo}",
          },
        }
        br_resp = client.create_event_block(graph_id, br_body)
        counts["bill_received"] += 1
        line_item_count += len(br_lines)

        if as_bank:
          # The payment is a bank line that settles the bill.
          if not not_yet:
            event_id = bank_line(txn_date, -total_amount, memo, agent_name, agent_id)
            if work_it:
              _commit_bank_line(client, graph_id, event_id, ap_id, br_resp.id)
            else:
              bank_lines_open += 1
          continue

        # bill_paid: DR AP, CR cash — straight discharge
        bp_lines = [
          {"element_id": ap_id, "debit_amount": total_amount, "credit_amount": 0},
          {"element_id": cash_id, "debit_amount": 0, "credit_amount": total_amount},
        ]
        bp_body = {
          **base_body,
          "event_type": "bill_paid",
          "event_category": "purchase",
          "agent_id": agent_id,
          "discharges_event_id": br_resp.id,
          "metadata": {
            **base_metadata,
            "line_items": bp_lines,
            "memo": f"Payment of: {memo}",
          },
        }
        client.create_event_block(graph_id, bp_body)
        counts["bill_paid"] += 1
        line_item_count += len(bp_lines)

      else:
        # journal_entry, unknown-vendor bill_payment, or liability settlement
        body = {
          **base_body,
          "event_type": "journal_entry_recorded",
          "event_category": "adjustment",
          "metadata": base_metadata,
        }
        if agent_id:
          body["agent_id"] = agent_id
        client.create_event_block(graph_id, body)
        counts["journal_entry_recorded"] += 1
        line_item_count += len(li_list)

    except Exception as e:
      # Abort rather than continue. `bill_payment` posts two linked events,
      # so a failure between them strands an AP balance with no discharge,
      # and a dropped invoice leaves its later payment with no obligation
      # to discharge. Carrying on would then close periods and materialize
      # over a ledger that is quietly wrong. Matches `_scenario/runner.py`.
      raise RuntimeError(
        f"create-event-block failed for {txn_date} {txn_type} — {e}\n"
        f"  Loaded {sum(counts.values())} events before the failure; the "
        f"ledger is incomplete, so the run stops here rather than closing "
        f"periods over it."
      ) from e

  if unmapped:
    print(f"  WARNING: Skipped {unmapped} transactions (no CoA element)")

  return {
    "entries": sum(counts.values()),
    "line_items": line_item_count,
    "events_by_type": counts,
    "bank_lines_open": bank_lines_open,
  }


# ---------------------------------------------------------------------------
# Step 3a: Create CoA → GAAP mappings — hardcoded path (no Bedrock needed)
# ---------------------------------------------------------------------------


def create_mappings(
  graph_id: str, element_lookup: dict[str, str], entity_type: str = DEFAULT_ENTITY_TYPE
) -> int:
  """Create mapping associations between CoA elements and rs-gaap reporting concepts.

  CoA → rs-gaap is the canonical mapping target. The Default Style's
  Networks resolve rs-gaap concepts up through the calc-linkbase to FAC
  subtotals at render time; FAC subtotals are derived, not mapped.

  Uses `LedgerClient.create_associations()` — the bulk HTTP API — to
  exercise the same path the frontend UI and MCP tools use.
  """
  from .mappings import mappings_for

  mappings = mappings_for(entity_type)

  client = _get_ledger_client()

  # Find the coa_mapping structure (created during create_chart_of_accounts step)
  structures = client.list_structures(graph_id, block_type="coa_mapping")
  if not structures:
    print("  ERROR: No mapping structure found")
    return 0
  mapping_id = structures[0].id

  # Resolve rs-gaap qnames → element IDs via the library in the entity graph.
  # rs-gaap has ~1,000 elements; list_elements caps at 1000 per page, so paginate.
  rs_gaap_by_qname: dict[str, str] = {}
  offset = 0
  while True:
    page = client.list_elements(graph_id, source="rs-gaap", limit=1000, offset=offset)
    items = page.elements if page else []
    if not items:
      break
    for e in items:
      if e.qname:
        rs_gaap_by_qname[e.qname] = e.id
    if len(items) < 1000:
      break
    offset += 1000

  # Walk the (form-aware) mappings and post each association one-by-one
  # through create-mapping-association which takes a single pair. The
  # demo's mapping set is ~27 rows so per-call latency is fine.
  created = 0
  for coa_code, rs_gaap_qname in mappings:
    coa_id = element_lookup.get(coa_code)
    if not coa_id:
      print(f"  WARNING: CoA code {coa_code} not in element_lookup")
      continue
    rs_gaap_id = rs_gaap_by_qname.get(rs_gaap_qname)
    if not rs_gaap_id:
      print(f"  WARNING: rs-gaap qname {rs_gaap_qname} not found in library")
      continue
    client.create_mapping_association(
      graph_id,
      mapping_id=mapping_id,
      from_element_id=coa_id,
      to_element_id=rs_gaap_id,
    )
    created += 1

  return created


# ---------------------------------------------------------------------------
# Step 3b: AI mapping path — requires Bedrock (optional)
# ---------------------------------------------------------------------------


def run_ai_mapping(graph_id: str) -> None:
  """Trigger the MappingOperator via the auto-map-elements operation.

  Requires Bedrock to be configured (BEDROCK_REGION + IAM role with
  bedrock:InvokeModel). Skipped when --ai is not passed.

  Finds the coa_mapping structure, dispatches the async agent operation
  via ``LedgerClient.auto_map_elements()``, then waits via
  ``OperationClient.monitor_operation()`` (SSE with polling fallback).
  """
  from robosystems_client.clients.operation_client import (
    MonitorOptions,
    OperationStatus,
  )

  ledger = _get_ledger_client()
  structures = ledger.list_structures(graph_id, block_type="coa_mapping")
  if not structures:
    print("  ERROR: No coa_mapping structure found — was the CoA taxonomy created?")
    return
  mapping_id = structures[0].id
  print(f"  Mapping structure: {mapping_id}")

  try:
    ack = ledger.auto_map_elements(graph_id, mapping_id)
  except Exception as e:
    print(f"  ERROR: Failed to trigger auto-map-elements: {e}")
    return

  op_id = ack.get("operation_id", "")
  print(f"  Dispatched (operation: {op_id})")
  print("  Monitoring… (mapping 27 accounts, may take 1–3 min)")

  ops = _get_operation_client()
  try:
    result = ops.monitor_operation(op_id, MonitorOptions(timeout=300))
  except TimeoutError:
    print("  WARNING: AI mapping timed out after 5 min (may still be running)")
    return

  payload = result.result if isinstance(result.result, dict) else {}

  if result.status == OperationStatus.COMPLETED:
    print(
      f"  Done — mapped: {payload.get('mapped', '?')}, "
      f"flagged: {payload.get('flagged', '?')}, "
      f"skipped: {payload.get('skipped', '?')}"
    )
    print(f"  Coverage: {payload.get('coverage_percent', '?')}%")
  elif result.status == OperationStatus.FAILED:
    print(f"  WARNING: AI mapping failed: {result.error or 'unknown'}")
    print("  Falling back to hardcoded mappings...")
  else:
    print(f"  WARNING: Unexpected operation status: {result.status}")


# ---------------------------------------------------------------------------
# Step 4a: Initialize fiscal calendar (via HTTP API)
# ---------------------------------------------------------------------------


def initialize_fiscal_calendar(graph_id: str) -> str:
  """Seed the fiscal calendar with the history that came over already closed.

  `closed_through` is the month before the first live month (`BANK_FROM`):
  everything through it was posted directly and is treated as closed
  elsewhere. `close_live_months` then closes the live months one at a time,
  which leaves the last completed month as the single open, fully-elapsed
  period — the demo's `close_target`.

  `LedgerClient.initialize_ledger()` creates the calendar, seeds FiscalPeriod
  rows from `earliest_data_period` through the current month, and marks each
  closed or open against that boundary. Returns the first live period.
  """
  from robosystems.operations.roboledger.fiscal_calendar import (
    current_month_period,
    previous_period,
  )

  from .data import BANK_FROM, add_months, get_demo_start_date

  last_completed = previous_period(current_month_period())
  demo_start = get_demo_start_date()
  first_live = add_months(demo_start, BANK_FROM)
  closed_through = previous_period(f"{first_live.year:04d}-{first_live.month:02d}")
  demo_start_period = f"{demo_start.year:04d}-{demo_start.month:02d}"

  client = _get_ledger_client()
  result = client.initialize_ledger(
    graph_id,
    closed_through=closed_through,
    earliest_data_period=demo_start_period,
    note="roboledger_demo initialization",
  )

  fc = result.fiscal_calendar
  close_target = fc.close_target or last_completed

  print(f"  closed_through: {closed_through}")
  print(f"  first to close: {close_target}")
  print(f"  periods seeded: {result.periods_created}")
  return close_target


def close_live_months(graph_id: str) -> str:
  """Close each live month in turn, posting the bank lines committed in it.

  Runs before `create_schedules`: a pending schedule obligation would block
  these closes, and schedules created afterwards take their scope from the
  advanced `closed_through`, so they queue only the close target's entries.
  Returns the close target, the one completed month left open.
  """
  from robosystems.operations.roboledger.fiscal_calendar import (
    current_month_period,
    previous_period,
  )

  from .data import BANK_FROM, LIVE_MONTHS, add_months, get_demo_start_date

  client = _get_ledger_client()
  demo_start = get_demo_start_date()
  for offset in range(BANK_FROM, BANK_FROM + LIVE_MONTHS):
    month = add_months(demo_start, offset)
    period = f"{month.year:04d}-{month.month:02d}"
    result = client.close_period(graph_id, period, note="roboledger_demo live month")
    print(f"  closed {period}: {result.entries_posted} entries posted")
  return previous_period(current_month_period())


# ---------------------------------------------------------------------------
# Step 4b: Create schedules (via HTTP API)
# ---------------------------------------------------------------------------


def create_schedules(graph_id: str, element_lookup: dict[str, str]) -> int:
  """Create depreciation and prepaid amortization schedules.

  `LedgerClient.create_schedule()` splits the generated facts against the
  fiscal calendar's `closed_through` boundary: periods ending on or before it
  are tagged `fact_scope='historical'` (already reflected in the opening
  balances, so the close workflow ignores them), and everything after is
  `in_scope` and drafts entries at close. The start offsets and useful lives
  below are staggered so the set covers every case — schedules that straddle
  the boundary, the year-one Business Insurance policy that has already run out
  before it, and the year-two renewal that starts after it. That mix is what
  makes the demo's first close draw only the months a real bookkeeper would
  still owe.

  Prior-run schedules are cleaned up via `LedgerClient.delete_schedule()` so
  re-runs stay idempotent.
  """
  from .data import SCHEDULES, get_demo_start_date
  from .data import add_months as demo_add_months

  demo_start = get_demo_start_date()

  def _schedule_window(start_offset: int, life_months: int) -> tuple[date, date]:
    """Compute (start, end) from month offsets relative to the demo window."""
    start = demo_add_months(demo_start, start_offset)
    end_month = demo_add_months(start, life_months)
    return start, end_month - timedelta(days=1)

  schedules = SCHEDULES

  client = _get_ledger_client()

  # Find or create schedule taxonomy
  existing_taxonomies = client.list_taxonomies(graph_id, taxonomy_type="schedule")
  cascade_tax = next(
    (t for t in existing_taxonomies if t.name == "Cascade Schedules"), None
  )
  if cascade_tax:
    taxonomy_id = cascade_tax.id
    # Clean up prior-run schedules for idempotency
    existing_blocks = client.list_information_blocks(graph_id, block_type="schedule")
    for block in existing_blocks:
      if block.taxonomy_name == "Cascade Schedules":
        client.delete_schedule(graph_id, block.id)
  else:
    result = client.create_taxonomy_block(
      graph_id,
      {
        "name": "Cascade Schedules",
        "taxonomy_type": "schedule",
        "description": "Container for the demo's recurring closing schedules.",
      },
    )
    taxonomy_id = result.id

  created = 0
  for (
    name,
    dr_code,
    cr_code,
    monthly_cents,
    original_cents,
    life_months,
    start_offset,
  ) in schedules:
    dr_elem_id = element_lookup[dr_code]
    cr_elem_id = element_lookup[cr_code]
    start, end = _schedule_window(start_offset, life_months)

    client.create_schedule(
      graph_id,
      name=name,
      element_ids=[dr_elem_id, cr_elem_id],
      period_start=start.isoformat(),
      period_end=end.isoformat(),
      monthly_amount=monthly_cents,
      debit_element_id=dr_elem_id,
      credit_element_id=cr_elem_id,
      entry_type="closing",
      memo_template=f"Monthly amortization - {name}",
      taxonomy_id=taxonomy_id,
      method="straight_line",
      original_amount=original_cents,
      useful_life_months=life_months,
    )
    created += 1

  return created


# ---------------------------------------------------------------------------
# Step 5: Upload policy documents
# ---------------------------------------------------------------------------


def upload_policies(graph_id: str) -> int:
  """Upload accounting policy documents via ``DocumentClient.upload()``.

  The demo reset does not reach documents, so a re-run first removes the
  copies an earlier run left in the policies folder. Without that each run
  adds four more, the old text stays searchable beside the new, and the graph
  runs into its document limit.
  """
  from .policies import DOCUMENTS

  client = _get_document_client()
  folders = {doc["folder"] for doc in DOCUMENTS}
  stale = [
    d
    for d in client.list(graph_id).to_dict().get("documents", [])
    if d.get("folder") in folders
  ]
  for document in stale:
    client.delete(graph_id, document["id"])
  if stale:
    print(f"  Removed:      {len(stale)} documents from an earlier run")
  uploaded = 0
  for doc in DOCUMENTS:
    try:
      client.upload(
        graph_id,
        title=doc["title"],
        content=doc["content"],
        folder=doc["folder"],
        tags=doc["tags"],
      )
      uploaded += 1
    except Exception as e:
      print(f"  WARNING: Failed to upload '{doc['title']}': {e}")

  return uploaded


# ---------------------------------------------------------------------------
# Step 6: Materialize to graph
# ---------------------------------------------------------------------------


def materialize_graph(graph_id: str) -> None:
  """Materialize OLTP data into LadybugDB graph.

  Routes through ``GraphClient.materialize()`` — the SDK handles SSE
  monitoring (with polling fallback) and surfaces a typed result.
  """
  from robosystems_client.clients.graph_client import MaterializationOptions

  client = _get_graph_client()
  try:
    result = client.materialize(
      graph_id,
      MaterializationOptions(
        force=True,
        rebuild=True,
        on_progress=lambda msg: print(f"  {msg}"),
      ),
    )
  except Exception as e:
    print(f"  WARNING: Materialization failed: {e}")
    return

  if result.success:
    print("  Done")
  else:
    print(f"  WARNING: Materialization failed: {result.error or result.message}")


# ---------------------------------------------------------------------------
# Step 7: Generate + file the trailing-year annual report
# ---------------------------------------------------------------------------


def filed_year(close_target: str) -> tuple[date, date]:
  """The twelve months the annual report files: the trailing year ending on
  the last closed month, one before the close target.

  Derived from the rolling data window so the report always covers months
  the demo has data for, whenever it runs.
  """
  import calendar

  from robosystems.operations.roboledger.fiscal_calendar import parse_period

  from .data import add_months, get_demo_start_date

  year, month = parse_period(close_target)
  last_closed = add_months(date(year, month, 1), -1)
  first = max(add_months(last_closed, -11), get_demo_start_date())
  return first, date(
    last_closed.year,
    last_closed.month,
    calendar.monthrange(last_closed.year, last_closed.month)[1],
  )


def generate_annual_report(graph_id: str, close_target: str) -> str | None:
  """Create a published, filed annual report for the trailing closed year.

  Exercises the Report Block lifecycle end-to-end: ``create-report`` →
  ``get-report-package`` → ``file-report``. The result is a frozen,
  filed snapshot of the trailing twelve closed months visible at ``/reports/{id}`` in the
  package viewer, alongside the queued-for-close current period.

  Returns the report_id (or None on failure) so the caller can print
  the viewer URL.
  """
  client = _get_ledger_client()

  # Find the coa_mapping structure created during the taxonomy seed
  structures = client.list_structures(graph_id, block_type="coa_mapping")
  if not structures:
    print("  ERROR: No coa_mapping structure — was the CoA created?")
    return None
  mapping_id = structures[0].id

  # Render against rs-gaap — the canonical reporting vocabulary. The CoA was
  # mapped CoA→rs-gaap above, and the Default Reporting Style's Networks
  # resolve rs-gaap concepts into the BS / IS / CF / Equity structures, so the
  # standard name passes straight through: create_report resolves it to the
  # rs-gaap reporting_standard taxonomy, which is also the request default. The
  # fac presentation is not copied into tenants.
  taxonomy_id = "rs-gaap"

  period_start, period_end = filed_year(close_target)
  print(f"  Period:       {period_start} to {period_end}")

  report = client.create_report(
    graph_id,
    name=f"Twelve Months Ended {period_end:%B %Y}",
    mapping_id=mapping_id,
    taxonomy_id=taxonomy_id,
    period_start=period_start,
    period_end=period_end,
    period_type="annual",
    # CF derivation needs a prior period to delta against; SE roll-forward
    # likewise needs a prior to compute period-over-period equity changes.
    comparative=True,
  )
  report_id = report.id
  print(f"  Generated:    {report_id}")

  # Pull the package to confirm it rehydrates
  package = client.get_report_package(graph_id, report_id)
  if package:
    items = package.items or []
    # `block_type` lives nested at item.block.block_type on the rehydrated
    # InformationBlockEnvelope; reading item.block_type directly finds nothing
    # and silently renders "?" for every item.
    block_names = [i.block.name or i.block.block_type or "?" for i in items]
    print(f"  Package:      {len(items)} block(s) — {', '.join(block_names)}")

    # Fact provenance — every FactSet records how its facts were
    # constructed (the auditability spine). Surfaced via the SDK on
    # block.fact_set.provenance; report blocks pivot from the posted
    # ledger. `provenance` is a JSON scalar, so it stays a dict.
    origins = [
      ((i.block.fact_set.provenance or {}).get("origin") if i.block.fact_set else None)
      for i in items
    ]
    if origins and all(origins):
      summary = ", ".join(f"{n}×{o}" for o, n in sorted(Counter(origins).items()))
      print(f"  Provenance:   {summary}")
    else:
      print("  WARNING: some FactSets lack a provenance descriptor")

  # File it — flips filing_status draft → filed
  try:
    client.file_report(graph_id, report_id)
    print("  Filed:        ✓")
  except Exception as e:
    print(f"  WARNING: file_report failed: {e}")

  # Pull the artifact set via the SDK so the demo finishes with something on
  # disk to open. The Tavi is the anchor stamped at publish and XBRL 2.1 is
  # the filing-grade equivalent: same Report, same facts, two serializations.
  from .download_bundles import download_bundles_for_report

  download_bundles_for_report(client, graph_id, report_id)

  return report_id


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
  dry_run = "--dry-run" in sys.argv
  with_ai_mapping = "--ai" in sys.argv
  skeleton = "--skeleton" in sys.argv
  entity_type = next(
    (a.split("=", 1)[1] for a in sys.argv if a.startswith("--entity-type=")),
    DEFAULT_ENTITY_TYPE,
  ).lower()
  args = [a for a in sys.argv[1:] if not a.startswith("--")]

  # Add project root to path
  project_root = Path(__file__).resolve().parents[2]
  if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))

  if skeleton:
    print(f"\n{SKELETON_GRAPH_NAME} — RoboLedger Skeleton Setup")
    print("=" * 60)
    print("  Mode:         skeleton (user + empty graph only)")
    print("  Data load:    skipped")
    graph_id = args[0] if args else create_demo_graph(skeleton=True)
    print("\n" + "=" * 60)
    print(f"  Graph ID: {graph_id}")
    if CREDENTIALS_FILE.exists():
      print(f"  API Key:  (saved to {CREDENTIALS_FILE})")
    print("\n  Empty roboledger graph ready for QB sandbox connect.")
    print("\n  Next steps:")
    print("    1. Open the roboledger-app UI (typically http://localhost:3001)")
    print(f"    2. Sign in with the credentials in {CREDENTIALS_FILE}")
    print(f"    3. Switch to the workspace: {graph_id}")
    print("    4. Connect QuickBooks (sandbox flow — Path A in")
    print("       Connecting-QuickBooks-Locally.md)")
    print("    5. Run initial sync; fiscal calendar bootstraps from QB CompanyInfo.")
    print("=" * 60)
    return

  from .data import ACCOUNTS, get_all_transactions, validate_transactions

  # Validate data
  txns = get_all_transactions()
  print(f"\n{COMPANY_NAME} — RoboLedger Demo Setup")
  print("=" * 60)
  print(f"  Accounts:     {len(ACCOUNTS)}")
  print(f"  Transactions: {len(txns)}")

  if not validate_transactions(txns):
    print("\n  ERROR: Transaction validation failed (imbalanced entries)")
    sys.exit(1)
  print("  Validation:   All entries balance")

  if with_ai_mapping:
    print("  AI mapping:   enabled (--ai)")

  if dry_run:
    total_dr = sum(sum(dr for _, dr, _ in lines) for _, _, _, _, lines in txns)
    print(f"  Total debits: ${total_dr / 100:,.2f}")
    print("\nDry run complete. No data written.")
    return

  # Create or reuse graph
  if args:
    graph_id = args[0]
  else:
    graph_id = create_demo_graph(entity_type=entity_type)

  # Reset prior demo state (the ONLY direct-DB operation)
  print(f"\nResetting demo state for graph {graph_id}...")
  reset_demo(graph_id)
  print("  Done")

  # Create chart of accounts (via HTTP API — exercises create-element op)
  print("\nCreating chart of accounts...")
  element_lookup, coa_taxonomy_id, elem_count = create_chart_of_accounts(graph_id)
  print(f"  Taxonomy:     {coa_taxonomy_id}")
  print(f"  Elements:     {elem_count}")

  # Create counterparty agents (via HTTP API — exercises create-agent op)
  print("\nCreating counterparty agents...")
  agent_lookup = create_agents(graph_id)
  print(f"  Agents:       {len(agent_lookup)}")

  # Create business events (via HTTP API — exercises typed event vocabulary:
  # invoice_issued, payment_received, bill_received, bill_paid,
  # journal_entry_recorded — with REA duality chains)
  from .data import BANK_FROM, LIVE_MONTHS, add_months, get_demo_start_date

  demo_start = get_demo_start_date()
  bank_from = add_months(demo_start, BANK_FROM)
  commit_through = add_months(demo_start, BANK_FROM + LIVE_MONTHS) - timedelta(days=1)
  history = [t for t in txns if t[0] < bank_from]
  recent = [t for t in txns if t[0] >= bank_from]

  print(f"\nCreating {len(history)} historical business events...")
  entry_counts = create_business_events(graph_id, history, element_lookup, agent_lookup)
  print(f"  Events:       {entry_counts['entries']}")
  for event_type, count in entry_counts["events_by_type"].items():
    if count > 0:
      print(f"    {event_type}: {count}")

  # Create CoA → GAAP mappings — hardcoded or AI-powered
  if with_ai_mapping:
    print("\nRunning AI mapping (MappingOperator)...")
    run_ai_mapping(graph_id)
  else:
    print("\nCreating CoA → GAAP mappings...")
    mapping_count = create_mappings(graph_id, element_lookup, entity_type=entity_type)
    print(f"  Mappings:     {mapping_count}")

  # Initialize fiscal calendar (via HTTP API — exercises initialize op)
  print("\nInitializing fiscal calendar...")
  initialize_fiscal_calendar(graph_id)

  # The live months: money arrives as bank lines, is worked, and each month
  # is closed. The close target's lines stay in the inbox for the AI close.
  print(f"\nCreating {len(recent)} recent business events (bank lines)...")
  recent_counts = create_business_events(
    graph_id,
    recent,
    element_lookup,
    agent_lookup,
    bank_from=bank_from,
    commit_through=commit_through,
  )
  for event_type, count in recent_counts["events_by_type"].items():
    if count > 0:
      print(f"    {event_type}: {count}")
  print(f"    left in the inbox: {recent_counts['bank_lines_open']}")

  print("\nClosing the live months...")
  close_target = close_live_months(graph_id)

  # Create schedules (HTTP API — exercises create-information-block op)
  print("\nCreating schedules...")
  schedule_count = create_schedules(graph_id, element_lookup)
  print(f"  Schedules:    {schedule_count}")

  # Validate Information Block system
  print("\nValidating Information Blocks...")
  api_key = (
    json.loads(CREDENTIALS_FILE.read_text()).get("api_key", "")
    if CREDENTIALS_FILE.exists()
    else ""
  )
  if api_key:
    from .validate import run_validation

    run_validation(graph_id, api_key, BASE_URL)
  else:
    print("  (skipped — no credentials)")

  # Upload policies
  print("\nUploading accounting policies...")
  doc_count = upload_policies(graph_id)
  print(f"  Documents:    {doc_count}")

  # Materialize to graph
  print("\nMaterializing to graph...")
  materialize_graph(graph_id)

  # Generate + file the trailing-year annual report
  print("\nGenerating annual report...")
  annual_report_id = generate_annual_report(graph_id, close_target)

  # Summary
  print("\n" + "=" * 60)
  print(f"  Graph ID: {graph_id}")
  if CREDENTIALS_FILE.exists():
    print(f"  API Key:  (saved to {CREDENTIALS_FILE})")

  from robosystems.operations.roboledger.fiscal_calendar import parse_period

  year, month = parse_period(close_target)
  close_label = date(year, month, 1).strftime("%B %Y")

  print("\n  Ready for AI close workflow!")
  print(f"\n  Close target:  {close_target} ({close_label})")
  if annual_report_id:
    print(f"  Annual report: filed ({annual_report_id})")
    print(f"  Viewer URL:    /reports/{annual_report_id}?graph={graph_id}")
  print("\n  Next steps:")
  print("    1. Open Claude Desktop (or MCP client)")
  print(f"    2. Switch to workspace: {graph_id}")
  print("    3. Ask: 'Show me the fiscal calendar'")
  print("    4. Ask: 'Search for month-end close procedures'")
  print(f"    5. Ask: 'Draft all closing entries for {close_label}'")
  print("\n  Optional — practice a one-off adjustment:")
  print(f"    6. Ask: 'I sold a computer on {close_target[:4]}-{close_target[5:]}-15'")
  print("          '  for $3,000 — truncate its depreciation schedule and'")
  print("          '  create a manual disposal entry for the gain/loss'")
  print("\n  Review and commit:")
  print(f"    7. Ask: 'Show me all the draft entries for {close_target}'")
  print(f"    8. Ask: 'Close the period {close_target}'")
  print("    9. Ask: 'Show me the balance sheet'")
  print("=" * 60)


if __name__ == "__main__":
  main()
