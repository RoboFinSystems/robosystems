"""Transform — Mercury transactions into captured-event payloads.

An adapter emits *events*, never GL rows. Every event lands ``captured`` in
the inbox with a Tier-0 suggestion attached. Three event types:

- ``bank_transaction`` — money in or out against a third party (card spend,
  ACH, wires, payouts, interest, cashback). Fees Mercury bills directly are
  ``bank_fee``.
- ``internal_transfer`` — one event per *pair* of legs between the org's own
  Mercury accounts (checking ↔ savings, the IO card autopay), so a movement
  never double-counts. The legs pair within ``TRANSFER_WINDOW_DAYS``, closest
  dates first; a leg already on the graph keeps the pair it is in, and one
  already captured on its own is settled by the load, not paired here.
- ``external_transfer`` — a transfer to or from a bank account outside
  Mercury. Ownership is unknowable from the feed (owner draw? another
  entity? a loan?), so these carry no suggestion.

The bank leg of every event is the chart account linked to the Mercury
account (``bank_feed.accounts.link_bank_accounts``); the suggestion resolves against
the same chart by name or code. Nothing here creates an account.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

from robosystems.adapters.bank_feed.balances import (
  BANK_AVAILABLE,
  BANK_CURRENT,
  FeedBalance,
)
from robosystems.adapters.bank_feed.chart import BankAccount, ChartIndex, name_key
from robosystems.adapters.mercury.pipeline.tier0 import (
  HINTS,
  AccountHint,
  hint_for_custom_category,
  hint_for_gl_code,
  hint_for_mercury_category,
)

# Failed / cancelled / blocked / reversed never become events; one that was
# captured before it turned is retracted by the load. Pending ones are
# deferred: an event is written once, when the transaction posts, so the
# captured payload is the settled one.
RETRACTED_STATUSES = frozenset({"failed", "cancelled", "blocked", "reversed"})
SKIP_STATUSES = RETRACTED_STATUSES | {"pending"}
TRANSFER_WINDOW_DAYS = 3
TRANSFER_KINDS = frozenset({"internalTransfer", "treasuryTransfer"})
TREASURY_KINDS = frozenset({"treasury"})
FEE_KINDS = frozenset(
  {
    "wireFee",
    "cardInternationalTransactionFee",
    "personalBankingSubscriptionFee",
    "billingEngineSubscriptionFee",
  }
)
GOVERNMENT_CATEGORIES = frozenset({"Taxes", "GovernmentServices"})
# The checking-account side of an IO card autopay names the card this way.
CREDIT_CARD_LABEL = "Mercury Credit"
INSTITUTION = "Mercury"


@dataclass
class TransformResult:
  events: list[dict[str, Any]]
  skipped: Counter[str] = field(default_factory=Counter)
  classification: Counter[str] = field(default_factory=Counter)
  resolved: Counter[str] = field(default_factory=Counter)


def txn_external_id(txn_id: str) -> str:
  return f"mercury_txn_{txn_id}"


def pair_external_id(first_id: str, second_id: str) -> str:
  return f"mercury_xfer_{min(first_id, second_id)}"


def retracted_ids(raw: dict[str, Any]) -> list[str]:
  """The transactions the bank reports as failed, cancelled, blocked or
  reversed — any already captured is retracted by the load."""
  return [
    str(txn["id"])
    for txn in raw.get("transactions") or []
    if str(txn.get("status") or "") in RETRACTED_STATUSES
  ]


def is_transfer_shaped(kind: Any, counterparty_name: Any, own_names: set[str]) -> bool:
  """A movement between the org's own accounts, by kind or by counterparty."""
  return kind in TRANSFER_KINDS or counterparty_name in own_names


def cents(amount: float | int | str) -> int:
  return round(float(amount) * 100)


# ── Accounts and counterparties ─────────────────────────────────────────────


def bank_accounts(
  raw: dict[str, Any], *, include_treasury: bool = True
) -> list[BankAccount]:
  accounts: list[BankAccount] = []
  for acct in raw.get("accounts") or []:
    kind = str(acct.get("kind") or acct.get("type") or "checking")
    if kind in TREASURY_KINDS and not include_treasury:
      continue
    name = str(acct.get("name") or f"Mercury {kind.title()}")
    accounts.append(
      BankAccount(
        account_id=str(acct["id"]),
        name=name,
        kind=kind,
        trait="asset",
        balance_type="debit",
        institution=INSTITUTION,
        legal_business_name=acct.get("legalBusinessName"),
      )
    )
  for index, acct in enumerate(raw.get("credit_accounts") or [], start=1):
    name = str(
      acct.get("name")
      or ("Mercury Credit Card" if index == 1 else f"Mercury Credit Card {index}")
    )
    accounts.append(
      BankAccount(
        account_id=str(acct["id"]),
        name=name,
        kind="credit",
        trait="liability",
        balance_type="credit",
        institution=INSTITUTION,
        legal_business_name=acct.get("legalBusinessName"),
      )
    )
  return accounts


def balance_readings(
  raw: dict[str, Any], *, include_treasury: bool = True
) -> list[FeedBalance]:
  """The balances Mercury returns with its accounts, dated by the pull: the
  API gives no time a balance was current. Cash accounts keep ``current``
  and ``available``; a card keeps ``current`` only, as the amount owed —
  Mercury signs a card balance owed negative — since its ``available`` is
  the unused limit."""
  observed_at = _pulled_at(raw.get("pulled_at"))
  readings: list[FeedBalance] = []
  for acct in raw.get("accounts") or []:
    kind = str(acct.get("kind") or acct.get("type") or "checking")
    if kind in TREASURY_KINDS and not include_treasury:
      continue
    for reading_kind, figure in (
      (BANK_CURRENT, acct.get("currentBalance")),
      (BANK_AVAILABLE, acct.get("availableBalance")),
    ):
      if figure is not None:
        readings.append(_reading(acct, reading_kind, figure, observed_at))
  for acct in raw.get("credit_accounts") or []:
    figure = acct.get("currentBalance")
    if figure is not None:
      readings.append(_reading(acct, BANK_CURRENT, -Decimal(str(figure)), observed_at))
  return readings


def _reading(
  acct: dict[str, Any], kind: str, figure: Any, observed_at: datetime
) -> FeedBalance:
  cents = Decimal(str(figure)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
  return FeedBalance(
    account_id=str(acct["id"]),
    kind=kind,
    as_of=observed_at.date(),
    stated_cents=int(cents * 100),
    observed_at=observed_at,
    currency="USD",
  )


def _pulled_at(stamp: Any) -> datetime:
  parsed = datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))
  if parsed.tzinfo is None:
    parsed = parsed.replace(tzinfo=UTC)
  return parsed.astimezone(UTC)


def own_counterparty_names(accounts: list[BankAccount]) -> set[str]:
  names = {account.name for account in accounts}
  if any(account.is_credit for account in accounts):
    names.add(CREDIT_CARD_LABEL)
  return names


def counterparty_key(txn: dict[str, Any]) -> str | None:
  name = txn.get("counterpartyName")
  if not name:
    return None
  return txn.get("counterpartyId") or f"name:{name_key(str(name))}"


def counterparties(
  raw: dict[str, Any], own_names: set[str], source: str
) -> list[dict[str, Any]]:
  """One agent per distinct third party the feed transacts with."""
  by_key: dict[str, dict[str, Any]] = {}
  for txn in raw.get("transactions") or []:
    if txn.get("status") in SKIP_STATUSES or txn.get("kind") in TRANSFER_KINDS:
      continue
    name = txn.get("counterpartyName")
    key = counterparty_key(txn)
    if not name or key is None or name in own_names:
      continue
    record = by_key.setdefault(
      key, {"name": name, "net": 0, "count": 0, "government": False}
    )
    record["net"] += cents(txn.get("amount") or 0)
    record["count"] += 1
    if txn.get("mercuryCategory") in GOVERNMENT_CATEGORIES:
      record["government"] = True
  agents: list[dict[str, Any]] = []
  for key, record in by_key.items():
    if record["government"]:
      agent_type = "government"
    elif str(record["name"]).startswith("Mercury"):
      agent_type = "other"
    else:
      agent_type = "customer" if record["net"] > 0 else "vendor"
    agents.append(
      {
        "agent_type": agent_type,
        "name": str(record["name"])[:200],
        "source": source,
        "external_id": key,
        "metadata": {"mercury_transactions": record["count"]},
      }
    )
  return agents


# ── Events ───────────────────────────────────────────────────────────────────


def transform(
  raw: dict[str, Any],
  *,
  source: str,
  connection_id: str,
  account_elements: dict[str, str],
  chart: ChartIndex | None = None,
  agent_ids: dict[str, str] | None = None,
  include_treasury: bool = True,
  account_entities: dict[str, str | None] | None = None,
  charts_by_entity: dict[str, ChartIndex] | None = None,
  paired_on_graph: dict[str, str | None] | None = None,
  unpairable: frozenset[str] = frozenset(),
) -> TransformResult:
  """``account_elements`` maps a Mercury account id to the chart element
  linked to it; ``agent_ids`` maps a counterparty key to its agent id;
  ``account_entities`` maps an account to the entity its chart account
  belongs to, where its events land and whose chart (``charts_by_entity``)
  its suggestions resolve on. ``paired_on_graph`` maps a leg already inside
  a pair on the graph to its partner (``None`` when the pair has no other
  leg): it is re-emitted with that partner or not at all. ``unpairable``
  names legs already captured on their own."""
  chart = chart or ChartIndex()
  agent_ids = agent_ids or {}
  paired_on_graph = paired_on_graph or {}
  account_entities = account_entities or {}
  charts_by_entity = charts_by_entity or {}
  accounts = {
    account.account_id: account
    for account in bank_accounts(raw, include_treasury=include_treasury)
  }
  own_names = own_counterparty_names(list(accounts.values()))
  result = TransformResult(events=[])

  live: list[dict[str, Any]] = []
  for txn in raw.get("transactions") or []:
    status = str(txn.get("status") or "unknown")
    if status in SKIP_STATUSES:
      result.skipped[status] += 1
      continue
    if str(txn.get("accountId")) not in accounts:
      # An excluded treasury account, or one the feed did not expose.
      result.skipped["excluded_account"] += 1
      continue
    live.append(txn)

  by_id = {str(txn["id"]): txn for txn in live}
  paired: set[str] = set()

  def emit_pair(first: dict[str, Any], second: dict[str, Any]) -> None:
    source_leg, target_leg = (
      (first, second) if cents(first.get("amount") or 0) < 0 else (second, first)
    )
    paired.update({str(source_leg["id"]), str(target_leg["id"])})
    result.events.append(
      transfer_event(
        source_leg,
        target_leg,
        accounts,
        account_elements,
        source,
        connection_id,
        account_entities,
      )
    )
    result.classification["transfer"] += 1

  # A leg already inside a pair keeps it: re-emitted with its partner, so the
  # load reconciles the pair; without its partner in this pull, not at all.
  for txn_id, txn in by_id.items():
    if txn_id not in paired_on_graph or txn_id in paired:
      continue
    partner = paired_on_graph[txn_id]
    if partner and partner in by_id and partner not in paired:
      emit_pair(txn, by_id[partner])
    else:
      paired.add(txn_id)
      result.skipped["in_pair"] += 1

  # Pair the two legs of a movement between the org's own accounts — within
  # one entity (a movement between two entities' accounts is intercompany),
  # on two accounts, within the transfer window, closest dates first.
  buckets: dict[tuple[int, str | None], list[dict[str, Any]]] = defaultdict(list)
  for txn_id, txn in by_id.items():
    if txn_id in paired or txn_id in unpairable:
      continue
    if is_transfer_shaped(txn.get("kind"), txn.get("counterpartyName"), own_names):
      entity = account_entities.get(str(txn.get("accountId")))
      buckets[(abs(cents(txn.get("amount") or 0)), entity)].append(txn)
  for group in buckets.values():
    order = sorted(group, key=lambda t: (_day(t), str(t["id"])))
    debits = [t for t in order if cents(t.get("amount") or 0) < 0]
    credits = [t for t in order if cents(t.get("amount") or 0) > 0]
    for source_leg in debits:
      best: dict[str, Any] | None = None
      best_gap: int | None = None
      for target_leg in credits:
        if str(target_leg["id"]) in paired:
          continue
        if target_leg.get("accountId") == source_leg.get("accountId"):
          continue
        gap = days_apart(_day(source_leg), _day(target_leg))
        if gap is None or gap > TRANSFER_WINDOW_DAYS:
          continue
        if best_gap is None or gap < best_gap:
          best, best_gap = target_leg, gap
      if best is not None:
        emit_pair(source_leg, best)

  for txn in live:
    if str(txn["id"]) in paired:
      continue
    event, classification = _bank_event(
      txn,
      accounts,
      own_names,
      account_elements,
      chart,
      agent_ids,
      source,
      connection_id,
      account_entities,
      charts_by_entity,
    )
    result.classification[classification] += 1
    if event["metadata"].get("suggested_account_name"):
      result.resolved[
        "resolved" if event["metadata"].get("suggested_element_id") else "hint_only"
      ] += 1
    result.events.append(event)

  result.events.sort(key=lambda event: str(event["occurred_at"]))
  return result


# Mercury's sandbox posts some transactions with a placeholder ``postedAt`` of
# year 1. A date that early is not a posting date; ``createdAt`` stands in.
_PLACEHOLDER_DATE_CEILING = "1990"


def _posted_at(txn: dict[str, Any]) -> str | None:
  posted = txn.get("postedAt")
  if posted and str(posted)[:4] >= _PLACEHOLDER_DATE_CEILING:
    return str(posted)
  created = txn.get("createdAt")
  return str(created) if created else None


def _day(txn: dict[str, Any]) -> str:
  return (_posted_at(txn) or "")[:10]


def _when(txn: dict[str, Any]) -> str:
  return str(_posted_at(txn))


def days_apart(first: str, second: str) -> int | None:
  try:
    return abs((date.fromisoformat(second[:10]) - date.fromisoformat(first[:10])).days)
  except ValueError:
    return None


def _suggest(txn: dict[str, Any]) -> tuple[AccountHint | None, str]:
  allocations = txn.get("glAllocations") or []
  if allocations and allocations[0].get("glCodeName"):
    return hint_for_gl_code(str(allocations[0]["glCodeName"])), "gl_allocation"
  custom_hint, known = hint_for_custom_category(
    (txn.get("categoryData") or {}).get("name")
  )
  if known:
    return custom_hint, "custom_category"
  bucket_hint = hint_for_mercury_category(txn.get("mercuryCategory"))
  if bucket_hint is not None:
    return bucket_hint, "mercury_category"
  return None, "none"


def transfer_event(
  source_leg: dict[str, Any],
  target_leg: dict[str, Any],
  accounts: dict[str, BankAccount],
  account_elements: dict[str, str],
  source: str,
  connection_id: str,
  account_entities: dict[str, str | None] | None = None,
) -> dict[str, Any]:
  from_account = accounts.get(str(source_leg.get("accountId")))
  to_account = accounts.get(str(target_leg.get("accountId")))
  from_name = from_account.name if from_account else "external"
  to_name = to_account.name if to_account else "external"
  from_element = account_elements.get(str(source_leg.get("accountId")))
  to_element = account_elements.get(str(target_leg.get("accountId")))
  metadata = _prune(
    {
      "connection_id": connection_id,
      "kind": "internal_transfer",
      "status": target_leg.get("status"),
      "from_account_id": source_leg.get("accountId"),
      "to_account_id": target_leg.get("accountId"),
      "from_account_name": from_account.name if from_account else None,
      "to_account_name": to_account.name if to_account else None,
      "from_element_id": from_element,
      "to_element_id": to_element,
      "legs": [source_leg["id"], target_leg["id"]],
      "from_date": _day(source_leg) or None,
      "to_date": _day(target_leg) or None,
      "bank_description": target_leg.get("bankDescription")
      or source_leg.get("bankDescription"),
      "classification_source": "transfer",
      "dashboard_link": target_leg.get("dashboardLink"),
    }
  )
  return _prune(
    {
      "event_type": "internal_transfer",
      "event_category": "treasury",
      "event_class": "economic",
      "event_action": "move",
      "resource_type": "money",
      # Booked on the earlier leg: each account clears it on its own leg's
      # date, so the later side carries it in transit until then.
      "occurred_at": min(_when(source_leg), _when(target_leg)),
      "source": source,
      "external_id": pair_external_id(str(source_leg["id"]), str(target_leg["id"])),
      "external_url": target_leg.get("dashboardLink"),
      "amount": abs(cents(target_leg.get("amount") or 0)),
      "currency": "USD",
      "description": f"Transfer {from_name} to {to_name}"[:200],
      "resource_element_id": to_element,
      "entity_id": (account_entities or {}).get(str(target_leg.get("accountId"))),
      "metadata": metadata,
      "apply_handlers": False,
    }
  )


def _bank_event(
  txn: dict[str, Any],
  accounts: dict[str, BankAccount],
  own_names: set[str],
  account_elements: dict[str, str],
  chart: ChartIndex,
  agent_ids: dict[str, str],
  source: str,
  connection_id: str,
  account_entities: dict[str, str | None] | None = None,
  charts_by_entity: dict[str, ChartIndex] | None = None,
) -> tuple[dict[str, Any], str]:
  amount = cents(txn.get("amount") or 0)
  kind = str(txn.get("kind") or "other")
  name = str(txn.get("counterpartyName") or txn.get("bankDescription") or "Unknown")
  account = accounts.get(str(txn.get("accountId")))
  entity_id = (account_entities or {}).get(str(txn.get("accountId")))
  if entity_id and charts_by_entity and entity_id in charts_by_entity:
    chart = charts_by_entity[entity_id]
  suggested, classification = _suggest(txn)

  if kind == "externalTransfer":
    event_type, category = "external_transfer", "treasury"
    suggested, classification = None, "transfer"
  elif kind in FEE_KINDS or (kind == "other" and txn.get("feeId")):
    event_type, category = "bank_fee", "treasury"
    suggested = suggested or HINTS["BankFees"]
  elif kind == "interestPayment":
    event_type, category = "bank_transaction", "treasury"
    suggested = suggested or HINTS["InterestIncome"]
  elif name in own_names or (name.startswith("Mercury") and amount > 0):
    event_type, category = "bank_transaction", "treasury"
  else:
    event_type = "bank_transaction"
    category = "sales" if amount > 0 else "purchase"

  agent_key = (
    None if name in own_names or kind in TRANSFER_KINDS else counterparty_key(txn)
  )
  allocations = txn.get("glAllocations") or []
  merchant = txn.get("merchant") or {}
  gl_code_name = allocations[0].get("glCodeName") if allocations else None
  suggested_element_id = (
    (chart.resolve_gl_code(gl_code_name) or chart.resolve_hint(suggested))
    if suggested
    else None
  )
  metadata = _prune(
    {
      "connection_id": connection_id,
      "kind": kind,
      "status": txn.get("status"),
      "posted_at": txn.get("postedAt"),
      "created_at": txn.get("createdAt"),
      "account_id": txn.get("accountId"),
      "account_name": account.name if account else None,
      "counterparty_id": txn.get("counterpartyId"),
      "counterparty_name": txn.get("counterpartyName"),
      "counterparty_external_id": agent_key,
      "bank_description": txn.get("bankDescription"),
      "external_memo": txn.get("externalMemo"),
      "note": txn.get("note"),
      "mercury_category": txn.get("mercuryCategory"),
      "custom_category": (txn.get("categoryData") or {}).get("name"),
      "gl_allocations": [
        {
          "gl_code_name": allocation.get("glCodeName"),
          "amount": allocation.get("amount"),
          "description": allocation.get("description"),
        }
        for allocation in allocations
      ]
      or None,
      "split": len(allocations) > 1 or None,
      "merchant_category": merchant.get("category"),
      "merchant_category_code": merchant.get("categoryCode"),
      "card_id": txn.get("cardId"),
      "suggested_account_key": suggested.key if suggested else None,
      "suggested_account_name": suggested.name if suggested else None,
      "suggested_element_id": suggested_element_id,
      "classification_source": classification,
      "dashboard_link": txn.get("dashboardLink"),
    }
  )
  description = name
  if txn.get("bankDescription") and txn.get("bankDescription") != name:
    description = f"{name}: {txn['bankDescription']}"
  if kind in ("creditCardTransaction", "debitCardTransaction"):
    description = f"{name} (card)"
  event = {
    "event_type": event_type,
    "event_category": category,
    "event_class": "economic",
    "event_action": "transfer",
    "resource_type": "money",
    "occurred_at": _when(txn),
    "source": source,
    "external_id": txn_external_id(str(txn["id"])),
    "external_url": txn.get("dashboardLink"),
    "amount": amount,
    "currency": "USD",
    "description": description[:200],
    "agent_id": agent_ids.get(agent_key) if agent_key else None,
    "resource_element_id": account_elements.get(str(txn.get("accountId"))),
    "entity_id": entity_id,
    "metadata": metadata,
    "apply_handlers": False,
  }
  return _prune(event), classification


def _prune(payload: dict[str, Any]) -> dict[str, Any]:
  return {key: value for key, value in payload.items() if value is not None}
