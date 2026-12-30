"""Whether a payment clears the documents it says it settles.

A bill reads as paid once a payment names it, whatever account the payment
posted to. Posted to an expense, the cost is booked twice and the payable
stays on the balance sheet. So a payment settles a document only by posting
at least what it applies to the accounts the document stands on. One reading
answers it, asked when a settlement is saved and again at close.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date

from sqlalchemy import and_, case, exists, func, or_, select, union_all
from sqlalchemy.orm import Session, aliased

from robosystems.models.api.event_block import OBLIGATION_EVENT_TYPES
from robosystems.models.api.extensions.ar_ap import ControlAccount
from robosystems.models.extensions.element import Element
from robosystems.models.extensions.roboledger.entry import Entry
from robosystems.models.extensions.roboledger.event import Event
from robosystems.models.extensions.roboledger.event_discharge import EventDischarge
from robosystems.models.extensions.roboledger.line_item import LineItem
from robosystems.operations.event_block.discharges import (
  not_settled_at_source,
  settled_at_source,
)
from robosystems.operations.library.reads.elements import efs_trait_by_element
from robosystems.operations.roboledger.entry_status import SUPERSEDED_ENTRY_STATUS

_RETRACTED = ("voided", "superseded")
_PROFIT_AND_LOSS = frozenset({"revenue", "expense", "expenseReversal", "gain", "loss"})
# A bill's credit to an asset is a deposit applied to it, and an invoice's
# debit to a liability likewise: neither is what is left to pay.
_NOT_OWED = _PROFIT_AND_LOSS | {"asset"}
_NOT_DUE = _PROFIT_AND_LOSS | {"liability"}
_BATCH = 1_000

Nets = dict[str, int]


@dataclass(frozen=True)
class SettlementOffAccount:
  """A payment that applies more to its documents than it posted to the
  accounts they stand on."""

  payment: Event
  noun: str
  applied: int
  paid: int
  accounts: tuple[str, ...]


def _event_nets(session: Session, events: Sequence[Event]) -> dict[str, Nets]:
  """What each event has put on the books, debits less credits per account:
  its own entries, their reversals, and the catch-ups and acknowledged
  entries that levelled it since. An event with no entries is absent."""
  from robosystems.operations.roboledger.commands.reconciling_items import (
    RECONCILIATION_HISTORY_KEY,
    levelling_nets,
  )

  ids = [str(event.id) for event in events]
  nets: dict[str, Nets] = {}
  own = (Entry.triggered_by_event_id.in_(ids), Entry.status != SUPERSEDED_ENTRY_STATUS)
  for event_id, element_id, net in session.execute(
    select(
      Entry.triggered_by_event_id,
      LineItem.element_id,
      func.sum(LineItem.debit_amount) - func.sum(LineItem.credit_amount),
    )
    .join(LineItem, LineItem.entry_id == Entry.id)
    .where(*own)
    .group_by(Entry.triggered_by_event_id, LineItem.element_id)
  ):
    nets.setdefault(str(event_id), {})[str(element_id)] = int(net)

  reversed_ = {
    str(event_id)
    for event_id in session.execute(
      select(Entry.triggered_by_event_id).where(*own, Entry.status == "reversed")
    ).scalars()
  }
  levelled = [
    event
    for event in events
    if str(event.id) in nets
    and (
      str(event.id) in reversed_
      or (event.metadata_ or {}).get(RECONCILIATION_HISTORY_KEY)
    )
  ]
  for event_id, since in levelling_nets(session, levelled).items():
    for element_id, net in since.items():
      nets[event_id][element_id] = nets[event_id].get(element_id, 0) + net
  return nets


def _taken_out(session: Session, payments: Sequence[Event]) -> set[str]:
  """Payments whose every entry has been reversed and whose status does not
  keep them in the books: the aging has already opened their documents."""
  from robosystems.operations.roboledger.reads.ar_ap import OPEN_BALANCE_STATUSES

  ids = {str(p.id) for p in payments if p.status not in OPEN_BALANCE_STATUSES}
  if not ids:
    return ids
  live = session.execute(
    select(Entry.triggered_by_event_id).where(
      Entry.triggered_by_event_id.in_(sorted(ids)),
      Entry.status.notin_((SUPERSEDED_ENTRY_STATUS, "reversed")),
    )
  ).scalars()
  return ids - {str(event_id) for event_id in live}


def _is_bill(document: Event) -> bool:
  return document.event_type == "bill_received"


def document_accounts(
  session: Session, documents: Sequence[Event]
) -> dict[str, set[str]]:
  """The accounts each bill or invoice stands on: those its own entries
  credited (a bill) or debited (an invoice), income, expense and applied
  deposits left out. One with no such account stands on the entity's payables or
  receivables; the set is empty when there is none of those either."""
  from robosystems.operations.roboledger.reads.ar_ap import control_accounts

  nets = _event_nets(session, documents)
  traits = efs_trait_by_element(
    session, sorted({element_id for net in nets.values() for element_id in net})
  )
  control: dict[tuple[str, bool], set[str]] = {}
  stands: dict[str, set[str]] = {}
  for document in documents:
    is_bill = _is_bill(document)
    sign = -1 if is_bill else 1
    left_out = _NOT_OWED if is_bill else _NOT_DUE
    accounts = {
      element_id
      for element_id, net in nets.get(str(document.id), {}).items()
      if net * sign > 0 and traits.get(element_id) not in left_out
    }
    if not accounts:
      key = (str(document.entity_id), is_bill)
      if key not in control:
        control[key] = {
          str(account.id)
          for account in control_accounts(
            session, "payables" if is_bill else "receivables", key[0]
          )
        }
      accounts = control[key]
    stands[str(document.id)] = set(accounts)
  return stands


def account_refs(
  session: Session, element_ids: Iterable[str]
) -> dict[str, ControlAccount]:
  return {
    str(account.id): ControlAccount(
      element_id=str(account.id), code=account.code, name=str(account.name)
    )
    for account in session.execute(
      select(Element).where(Element.id.in_(sorted(set(element_ids))))
    ).scalars()
  }


def _applied(session: Session, payments: Sequence[Event]) -> dict[str, dict[str, int]]:
  """What each payment applies to each document, read as the aging reads it:
  its allocation rows, or its full magnitude to the one it links."""
  applied: dict[str, dict[str, int]] = defaultdict(dict)
  for payment_id, document_id, amount in session.execute(
    select(
      EventDischarge.payment_event_id,
      EventDischarge.obligation_event_id,
      EventDischarge.amount,
    ).where(EventDischarge.payment_event_id.in_([str(p.id) for p in payments]))
  ):
    applied[str(payment_id)][str(document_id)] = int(amount)
  for payment in payments:
    if str(payment.id) not in applied and payment.discharges_event_id:
      applied[str(payment.id)] = {
        str(payment.discharges_event_id): abs(payment.amount or 0)
      }
  return applied


def settlements_off_account(
  session: Session, payments: Sequence[Event]
) -> list[SettlementOffAccount]:
  """The payments that do not clear what they say they settle.

  Not judged: a payment not posted yet or no longer on the books, one whose
  settlement its source writes, a retracted document, and a document with no
  account to go by.
  """
  payments = [
    p for p in payments if p.status not in _RETRACTED and not settled_at_source(p)
  ]
  if not payments:
    return []
  applied = _applied(session, payments)
  document_ids = {d for amounts in applied.values() for d in amounts}
  if not document_ids:
    return []
  documents = {
    str(d.id): d
    for d in session.execute(
      select(Event).where(
        Event.id.in_(sorted(document_ids)),
        Event.event_type.in_(tuple(OBLIGATION_EVENT_TYPES)),
        Event.status.notin_(_RETRACTED),
      )
    ).scalars()
  }
  taken_out = _taken_out(session, payments)
  payments = [p for p in payments if str(p.id) not in taken_out]
  posted = _event_nets(session, payments)
  stands = document_accounts(session, list(documents.values()))

  short: list[tuple[Event, bool, int, int, set[str]]] = []
  for payment in payments:
    nets = posted.get(str(payment.id))
    if nets is None:
      continue
    # A journal entry may settle bills and invoices at once.
    for is_bill in (True, False):
      total, accounts = 0, set()
      for document_id, amount in applied.get(str(payment.id), {}).items():
        document = documents.get(document_id)
        if document is None or _is_bill(document) != is_bill:
          continue
        if stands[document_id]:
          total += amount
          accounts |= stands[document_id]
      # Where the money moved is never what it paid.
      accounts.discard(str(payment.resource_element_id))
      sign = 1 if is_bill else -1
      paid = sum(max(nets.get(element_id, 0) * sign, 0) for element_id in accounts)
      if paid < total:
        short.append((payment, is_bill, total, paid, accounts))

  names = account_refs(session, (a for *_, accounts in short for a in accounts))
  return [
    SettlementOffAccount(
      payment=payment,
      noun="bill" if is_bill else "invoice",
      applied=total,
      paid=paid,
      accounts=tuple(sorted(names[a].name for a in accounts if a in names)),
    )
    for payment, is_bill, total, paid, accounts in short
  ]


def _may_be_short(session: Session, entity_id: str, through: date) -> list[str]:
  """Settling payments worth judging, by id. A close is asked on every
  calendar read, so one statement drops the plain ones: a payment whose own
  entries post what it applies to payables (or receivables) accounts that its
  own documents stand on. Anything it cannot settle that way is kept for the
  full rule: a document on another account, a reversal, a levelling since, or
  bills and invoices settled at once."""
  from robosystems.operations.roboledger.commands.reconciling_items import (
    RECONCILIATION_HISTORY_KEY,
  )
  from robosystems.operations.roboledger.reads.ar_ap import control_accounts

  payable = {str(a.id) for a in control_accounts(session, "payables", entity_id)}
  receivable = {str(a.id) for a in control_accounts(session, "receivables", entity_id)}
  traits = efs_trait_by_element(session, sorted(payable | receivable))
  payable = {a for a in payable if traits.get(a) not in _NOT_OWED}
  receivable = {a for a in receivable if traits.get(a) not in _NOT_DUE}

  allocated = select(
    EventDischarge.payment_event_id.label("payment_id"),
    EventDischarge.obligation_event_id.label("document_id"),
    EventDischarge.amount.label("amount"),
  )
  linked = select(
    Event.id, Event.discharges_event_id, func.abs(func.coalesce(Event.amount, 0))
  ).where(
    Event.entity_id == entity_id,
    Event.discharges_event_id.is_not(None),
    ~exists().where(EventDischarge.payment_event_id == Event.id),
  )
  document = aliased(Event)
  links = union_all(allocated, linked).subquery("links")
  settles = (
    select(
      links.c.payment_id,
      links.c.document_id,
      links.c.amount,
      (document.event_type == "bill_received").label("is_bill"),
      document.metadata_.has_key(RECONCILIATION_HISTORY_KEY).label("levelled"),
    )
    .join(document, document.id == links.c.document_id)
    .where(
      document.event_type.in_(tuple(OBLIGATION_EVENT_TYPES)),
      document.status.notin_(_RETRACTED),
    )
    .cte("settles")
  )
  posted = (
    select(
      Entry.triggered_by_event_id.label("event_id"),
      LineItem.element_id.label("element_id"),
      func.sum(LineItem.debit_amount - LineItem.credit_amount).label("net"),
      func.min(Entry.posting_date).label("first_date"),
      func.bool_or(Entry.status == "reversed").label("reversed"),
    )
    .join(LineItem, LineItem.entry_id == Entry.id)
    .where(
      Entry.triggered_by_event_id.is_not(None),
      Entry.status != SUPERSEDED_ENTRY_STATUS,
    )
    .group_by(Entry.triggered_by_event_id, LineItem.element_id)
    .cte("posted")
  )
  owes = posted.alias("owes")
  # Per payment, the payables or receivables accounts its documents stand on.
  # One with no entry stands on all of them.
  stands = (
    select(settles.c.payment_id, Element.id.label("element_id"))
    .join(
      Element,
      or_(
        and_(settles.c.is_bill, Element.id.in_(payable)),
        and_(~settles.c.is_bill, Element.id.in_(receivable)),
      ),
    )
    .outerjoin(
      owes,
      and_(owes.c.event_id == settles.c.document_id, owes.c.element_id == Element.id),
    )
    .where(
      case((settles.c.is_bill, owes.c.net < 0), else_=owes.c.net > 0)
      | ~exists().where(
        Entry.triggered_by_event_id == settles.c.document_id,
        Entry.status != SUPERSEDED_ENTRY_STATUS,
      )
    )
    .distinct()
    .subquery("stands")
  )
  asked = (
    select(
      settles.c.payment_id,
      func.sum(settles.c.amount).label("amount"),
      func.bool_or(settles.c.is_bill).label("is_bill"),
      (
        func.bool_or(settles.c.levelled)
        | (func.bool_or(settles.c.is_bill) != func.bool_and(settles.c.is_bill))
        | func.bool_or(
          exists().where(
            Entry.triggered_by_event_id == settles.c.document_id,
            Entry.status == "reversed",
          )
        )
      ).label("irregular"),
    )
    .group_by(settles.c.payment_id)
    .subquery("asked")
  )
  paid = posted.alias("paid")
  cleared = func.coalesce(
    func.sum(
      case(
        (stands.c.element_id.is_(None), 0),
        (paid.c.element_id == Event.resource_element_id, 0),
        (asked.c.is_bill, func.greatest(paid.c.net, 0)),
        else_=func.greatest(-paid.c.net, 0),
      )
    ),
    0,
  )
  return [
    str(event_id)
    for event_id in session.execute(
      select(Event.id)
      .join(asked, asked.c.payment_id == Event.id)
      .join(paid, paid.c.event_id == Event.id)
      .outerjoin(
        stands,
        and_(stands.c.payment_id == Event.id, stands.c.element_id == paid.c.element_id),
      )
      .where(
        Event.entity_id == entity_id,
        Event.status.notin_(_RETRACTED),
        not_settled_at_source(),
      )
      .group_by(Event.id, asked.c.amount, asked.c.irregular)
      .having(
        and_(
          func.min(paid.c.first_date) <= through,
          or_(
            cleared < asked.c.amount,
            asked.c.irregular,
            func.bool_or(paid.c.reversed),
            Event.metadata_.has_key(RECONCILIATION_HISTORY_KEY),
          ),
        )
      )
      .order_by(Event.occurred_at.asc(), Event.id.asc())
    ).scalars()
  ]


def settlements_off_account_for_close(
  session: Session, entity_id: str, *, through: date
) -> list[SettlementOffAccount]:
  """Every such payment on the entity's books with an entry dated on or
  before ``through``, drafts the close will post included, whenever it was
  linked. Oldest first."""
  ids = _may_be_short(session, entity_id, through)
  found: list[SettlementOffAccount] = []
  for start in range(0, len(ids), _BATCH):
    batch = session.execute(
      select(Event)
      .where(Event.id.in_(ids[start : start + _BATCH]))
      .order_by(Event.occurred_at.asc(), Event.id.asc())
    ).scalars()
    found.extend(settlements_off_account(session, list(batch)))
  return found


def off_account_label(found: SettlementOffAccount) -> str:
  """One payment as a close blocker names it."""
  payment = found.payment
  return (
    f"{payment.occurred_at.date().isoformat()} "
    f"{payment.description or payment.event_type} ({payment.id}): settles "
    f"{found.applied / 100:,.2f}, posts {found.paid / 100:,.2f} to "
    f"{', '.join(found.accounts) or 'no account of the document'}"
  )
