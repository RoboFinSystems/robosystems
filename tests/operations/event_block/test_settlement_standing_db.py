"""A payment settles a document only by posting to the accounts the document
stands on, asked on save and again at close, against real Postgres.

Posted to an expense, a payment of a bill books the cost twice and leaves the
payable on the balance sheet while the bill reads as paid. The refusals
take a line captured before its bill, which carries no open-item suggestion:
that has a guard of its own.
"""

from __future__ import annotations

from datetime import UTC, date, datetime

import pytest

from robosystems.adapters.bank_feed.drift import flag_changed, flag_removed
from robosystems.models.api.event_block import (
  CreateEventBlockRequest,
  DischargeAllocation,
)
from robosystems.models.api.extensions.journal_entries import (
  ReverseJournalEntryRequest,
  UpdateJournalEntryRequest,
)
from robosystems.models.api.extensions.reconciling_items import (
  ResolveReconcilingItemRequest,
)
from robosystems.models.extensions import ElementTrait, Trait
from robosystems.models.extensions.element import Element
from robosystems.models.extensions.roboledger import Event
from robosystems.models.extensions.roboledger.entry import Entry
from robosystems.models.extensions.roboledger.event_discharge import EventDischarge
from robosystems.models.extensions.roboledger.event_handler import EventHandler
from robosystems.models.extensions.roboledger.fiscal_calendar import FiscalCalendar
from robosystems.models.extensions.roboledger.fiscal_period import FiscalPeriod
from robosystems.models.extensions.roboledger.line_item import LineItem
from robosystems.operations.event_block.commands import create_event_block
from robosystems.operations.event_block.discharges import DischargeRefusedError
from robosystems.operations.roboledger.commands.journal_entries import (
  reverse_journal_entry,
  update_journal_entry,
)
from robosystems.operations.roboledger.commands.reconciling_items import (
  resolve_reconciling_item,
)
from robosystems.operations.roboledger.fiscal_calendar import FiscalCalendarService
from robosystems.operations.roboledger.fiscal_calendar.close_service import (
  SHADOW_FINDING_BLOCKERS,
  gate_finding_counts,
)
from robosystems.operations.roboledger.fiscal_calendar.service import (
  CloseableGateResult,
)
from robosystems.operations.roboledger.reads.ar_ap import list_discharge_candidates
from robosystems.operations.roboledger.reads.settlement_standing import (
  settlements_off_account,
  settlements_off_account_for_close,
)
from tests.ledger_entity import entity_account
from tests.operations.roboledger.conftest import (  # noqa: F401
  tenant_session,
  two_entities,
)
from tests.operations.roboledger.test_settlement_claims_db import (  # noqa: F401
  GRAPH_ID,
  _bill,
  _event,
  _line,
  _open_payables,
  _payables_debits,
  _update,
  books,
)

pytestmark = pytest.mark.unit


def _allocate(bill: str, amount: int = 4_500) -> dict:
  return {
    "discharge_allocations": [
      DischargeAllocation(obligation_event_id=bill, amount=amount)
    ]
  }


def _split(*parts: tuple[str, int]) -> dict:
  return {
    "classified_allocations": [
      {"element_id": element_id, "amount": amount} for element_id, amount in parts
    ]
  }


@pytest.mark.parametrize("by", ["allocations", "link"])
def test_an_expense_line_does_not_settle_a_bill(books, by):  # noqa: F811
  t = books
  line, bill = _line(t, 9), _bill(t)
  settles = _allocate(bill) if by == "allocations" else {"discharges_event_id": bill}

  with pytest.raises(DischargeRefusedError, match="Accounts Payable"):
    _update(
      t,
      line,
      transition_to="committed",
      metadata_patch={"classified_element_id": t.software},
      **settles,
    )
  t.session.rollback()

  assert _event(t, line).status == "captured"
  assert t.session.query(Entry).count() == 0
  assert _open_payables(t) == [4_500]


def test_the_payables_line_settles_it(books):  # noqa: F811
  t = books
  bill, line = _bill(t), _line(t, 9)
  _update(
    t,
    line,
    transition_to="committed",
    metadata_patch={"classified_element_id": t.payables},
    **_allocate(bill),
  )
  assert _payables_debits(t) == 4_500
  assert _open_payables(t) == []


def test_a_settlement_recorded_first_is_judged_when_the_line_posts(books):  # noqa: F811
  t = books
  line = _line(t, 9)
  _update(
    t,
    line,
    transition_to="classified",
    metadata_patch={"classified_element_id": t.software},
  )
  bill = _bill(t)
  _update(t, line, **_allocate(bill))
  with pytest.raises(DischargeRefusedError):
    _update(t, line, transition_to="committed")


def test_a_line_already_posted_to_an_expense_is_not_settled_after(books):  # noqa: F811
  t = books
  line = _line(t, 4)
  _update(
    t,
    line,
    transition_to="committed",
    metadata_patch={"classified_element_id": t.software},
  )
  bill = _bill(t, day=3)
  with pytest.raises(DischargeRefusedError):
    _update(t, line, **_allocate(bill))


@pytest.mark.parametrize(("to_payables", "settles"), [(4_000, True), (3_000, False)])
def test_a_split_settles_what_its_payables_part_covers(books, to_payables, settles):  # noqa: F811
  t = books
  bill, line = _bill(t), _line(t, 9)
  update = {
    "transition_to": "committed",
    "metadata_patch": _split(
      (t.payables, to_payables), (t.software, 4_500 - to_payables)
    ),
    **_allocate(bill, 4_000),
  }
  if settles:
    _update(t, line, **update)
    assert _open_payables(t) == [500]
    return
  with pytest.raises(DischargeRefusedError):
    _update(t, line, **update)


def _posted(t, event_id: str | None, *lines: tuple[str, int]) -> None:
  """An entry for the event, each line an account and its net debit."""
  entry = Entry(
    entity_id=t.parent.id,
    posting_date=date(2026, 10, 5),
    status="posted",
    type="standard",
    triggered_by_event_id=event_id,
    created_by="test",
  )
  t.session.add(entry)
  t.session.flush()
  t.session.add_all(
    LineItem(
      entry_id=entry.id,
      element_id=element_id,
      debit_amount=max(net, 0),
      credit_amount=max(-net, 0),
      line_order=order,
    )
    for order, (element_id, net) in enumerate(lines, 1)
  )
  t.session.commit()


def test_the_account_the_bill_posted_to_counts(books):  # noqa: F811
  """A tenant may carry its bills on an account mapped to nothing."""
  t = books
  accrued = entity_account(t.session, t.parent.id, "Accrued Bills")
  bill, line = _bill(t), _line(t, 9)
  _posted(t, bill, (t.software, 4_500), (accrued, -4_500))
  _update(
    t,
    line,
    transition_to="committed",
    metadata_patch={"classified_element_id": accrued},
    **_allocate(bill),
  )
  assert _open_payables(t) == []


def test_a_chart_with_no_payables_account_is_not_judged(books):  # noqa: F811
  t = books
  t.session.get(Element, t.payables).metadata_ = {}
  t.session.commit()
  bill, line = _bill(t), _line(t, 9)
  _update(
    t,
    line,
    transition_to="committed",
    metadata_patch={"classified_element_id": t.software},
    **_allocate(bill),
  )
  assert _event(t, line).status == "committed"


def _receipt(t, account: str, *, invoice: str) -> None:
  create_event_block(
    t.session,
    CreateEventBlockRequest(
      event_type="bank_transaction",
      event_category="treasury",
      source="manual",
      occurred_at=datetime(2026, 10, 9, tzinfo=UTC),
      amount=4_500,
      agent_id=t.agent.id,
      resource_type="money",
      resource_element_id=t.cash,
      apply_handlers=True,
      discharges_event_id=invoice,
      metadata={"classified_element_id": account},
    ),
    "usr_1",
    graph_id=GRAPH_ID,
  )


def test_money_in_is_judged_on_receivables_and_on_create_too(books):  # noqa: F811
  t = books
  receivables = entity_account(t.session, t.parent.id, "Accounts Receivable")
  t.session.get(Element, receivables).metadata_ = {
    "account_type": "Accounts Receivable"
  }
  revenue = entity_account(t.session, t.parent.id, "Sales")
  at = datetime(2026, 10, 5, tzinfo=UTC)
  invoice = Event(
    entity_id=t.parent.id,
    event_type="invoice_issued",
    event_category="sales",
    event_class="economic",
    agent_id=t.agent.id,
    occurred_at=at,
    effective_at=at,
    status="fulfilled",
    source="manual",
    amount=4_500,
    created_by="test",
  )
  t.session.add(invoice)
  t.session.commit()
  invoice_id = str(invoice.id)

  with pytest.raises(DischargeRefusedError, match="Accounts Receivable"):
    _receipt(t, revenue, invoice=invoice_id)
  t.session.rollback()
  _receipt(t, receivables, invoice=invoice_id)


def test_a_document_part_paid_from_the_same_bank_account_still_settles(books):  # noqa: F811
  """The line's own bank leg is not a payment of the bill."""
  t = books
  bill, line = _bill(t), _line(t, 9)
  t.session.get(Event, bill).amount = 9_000
  _posted(t, bill, (t.software, 9_000), (t.payables, -4_500), (t.cash, -4_500))
  _update(
    t,
    line,
    transition_to="committed",
    metadata_patch={"classified_element_id": t.payables},
    **_allocate(bill),
  )
  assert _payables_debits(t) == 4_500


def _classed(t, element_id: str, identifier: str) -> None:
  trait = Trait(
    category="elementsOfFinancialStatements", identifier=identifier, name=identifier
  )
  t.session.add(trait)
  t.session.flush()
  t.session.add(ElementTrait(element_id=element_id, trait_id=trait.id, is_primary=True))
  t.session.commit()


def test_a_deposit_applied_to_the_bill_is_not_where_it_stands(books):  # noqa: F811
  t = books
  prepaid = entity_account(t.session, t.parent.id, "Prepaid Software")
  _classed(t, prepaid, "asset")
  line, bill = _line(t, 9), _bill(t)
  _posted(t, bill, (t.software, 5_000), (t.payables, -4_500), (prepaid, -500))
  with pytest.raises(DischargeRefusedError, match="Accounts Payable"):
    _update(
      t,
      line,
      transition_to="committed",
      metadata_patch={"classified_element_id": prepaid},
      **_allocate(bill),
    )


def test_a_discount_the_bill_credited_is_not_where_it_stands(books):  # noqa: F811
  t = books
  discounts = entity_account(t.session, t.parent.id, "Discounts Taken")
  _classed(t, discounts, "revenue")
  line, bill = _line(t, 9), _bill(t)
  _posted(t, bill, (t.software, 5_000), (t.payables, -4_500), (discounts, -500))
  with pytest.raises(DischargeRefusedError, match="Accounts Payable"):
    _update(
      t,
      line,
      transition_to="committed",
      metadata_patch={"classified_element_id": discounts},
      **_allocate(bill),
    )


def _settled_line(t) -> tuple[str, str]:
  line, bill = _line(t, 9), _bill(t)
  _posted(t, bill, (t.software, 4_500), (t.payables, -4_500))
  _update(
    t,
    line,
    transition_to="committed",
    metadata_patch={"classified_element_id": t.payables},
    **_allocate(bill),
  )
  return bill, line


def _entry_of(t, line: str) -> Entry:
  return t.session.query(Entry).filter(Entry.triggered_by_event_id == line).one()


@pytest.mark.parametrize("account", ["software", "payables"])
def test_editing_the_draft_keeps_it_on_the_account(books, account):  # noqa: F811
  t = books
  _, line = _settled_line(t)
  body = UpdateJournalEntryRequest(
    entry_id=str(_entry_of(t, line).id),
    line_items=[
      {"element_id": getattr(t, account), "debit_amount": 4_500},
      {"element_id": t.cash, "credit_amount": 4_500},
    ],
  )
  if account == "payables":
    update_journal_entry(t.session, body, "usr")
    return
  with pytest.raises(DischargeRefusedError):
    update_journal_entry(t.session, body, "usr")
  t.session.rollback()
  assert _payables_debits(t) == 4_500


def _calendar(t) -> FiscalCalendarService:
  service = FiscalCalendarService()
  service.initialize(t.session, GRAPH_ID, closed_through="2026-09", actor_id="u")
  t.session.commit()
  return service


def _resolve(t, line: str, amount: int, disposition: str) -> None:
  flag_changed(_event(t, line), {"amount": amount, "occurred_at": "2026-10-09"})
  t.session.commit()
  resolve_reconciling_item(
    t.session,
    ResolveReconcilingItemRequest(
      event_id=line,
      disposition=disposition,
      posting_date=date(2026, 10, 31) if disposition == "catch_up" else None,
    ),
    "usr",
    graph_id=GRAPH_ID,
  )


def _restate(t, line: str, amount: int) -> None:
  _resolve(t, line, amount, "restate")


@pytest.mark.parametrize("disposition", ["restate", "catch_up"])
def test_a_resolution_onto_another_account_is_refused(books, disposition):  # noqa: F811
  t = books
  _calendar(t)
  _, line = _settled_line(t)
  _entry_of(t, line).status = "posted"
  t.session.commit()
  _update(t, line, metadata_patch={"classified_element_id": t.software})
  with pytest.raises(DischargeRefusedError, match="Accounts Payable"):
    _resolve(t, line, -4_600, disposition)


def test_a_restatement_below_what_it_settles_says_what_to_change(books):  # noqa: F811
  t = books
  bill, line = _settled_line(t)
  _entry_of(t, line).status = "posted"
  t.session.commit()
  with pytest.raises(DischargeRefusedError, match="Accounts Payable"):
    _restate(t, line, -4_000)
  t.session.rollback()

  _update(t, line, **_allocate(bill, 4_000))
  _restate(t, line, -4_000)
  assert _open_payables(t) == [500]
  # Only the rebuilt entry counts, not the one it replaced.
  with pytest.raises(DischargeRefusedError):
    _update(t, line, **_allocate(bill, 4_500))


def test_a_bare_link_applies_the_whole_payment(books):  # noqa: F811
  """A line with a fee beside the bill says so with an allocation."""
  t = books
  line, bill = _line(t, 9), _bill(t)
  t.session.get(Event, bill).amount = 4_000
  t.session.commit()
  split = {
    "transition_to": "committed",
    "metadata_patch": _split((t.payables, 4_000), (t.software, 500)),
  }
  with pytest.raises(DischargeRefusedError, match="discharge_allocations"):
    _update(t, line, **split, discharges_event_id=bill)
  t.session.rollback()
  _update(t, line, **split, **_allocate(bill, 4_000))
  assert _open_payables(t) == []


def test_an_overpayment_and_a_duplicate_payment_save(books):  # noqa: F811
  t = books
  first, second, bill = _line(t, 9), _line(t, 12), _bill(t)
  t.session.get(Event, bill).amount = 4_000
  t.session.commit()
  for line, left in ((first, -500), (second, -5_000)):
    _update(
      t,
      line,
      transition_to="committed",
      metadata_patch={"classified_element_id": t.payables},
      discharges_event_id=bill,
    )
    assert _open_payables(t) == [left]


def test_a_bill_on_two_liabilities_settles_on_either(books):  # noqa: F811
  t = books
  retainage = entity_account(t.session, t.parent.id, "Retainage Payable")
  line, bill = _line(t, 9), _bill(t)
  _posted(t, bill, (t.software, 4_500), (t.payables, -4_000), (retainage, -500))
  _update(
    t,
    line,
    transition_to="committed",
    metadata_patch=_split((t.payables, 4_000), (retainage, 500)),
    **_allocate(bill),
  )
  assert _open_payables(t) == []


def test_one_line_settles_bills_on_different_accounts(books):  # noqa: F811
  t = books
  accrued = entity_account(t.session, t.parent.id, "Accrued Bills")
  line, first, second = _line(t, 9), _bill(t), _bill(t, 6)
  t.session.get(Event, first).amount = 2_000
  t.session.get(Event, second).amount = 2_500
  _posted(t, first, (t.software, 2_000), (t.payables, -2_000))
  _posted(t, second, (t.software, 2_500), (accrued, -2_500))
  _update(
    t,
    line,
    transition_to="committed",
    metadata_patch=_split((t.payables, 2_000), (accrued, 2_500)),
    discharge_allocations=[
      DischargeAllocation(obligation_event_id=first, amount=2_000),
      DischargeAllocation(obligation_event_id=second, amount=2_500),
    ],
  )
  assert _open_payables(t) == []


def _create(t, event_type: str, bill: str, account: str, amount: int | None = 4_500):
  envelope = create_event_block(
    t.session,
    CreateEventBlockRequest(
      event_type=event_type,
      event_category="purchase" if event_type == "bill_paid" else "adjustment",
      source="manual",
      occurred_at=datetime(2026, 10, 9, tzinfo=UTC),
      amount=amount,
      agent_id=t.agent.id,
      apply_handlers=True,
      discharges_event_id=bill,
      metadata={
        "posting_date": "2026-10-09",
        "memo": "Pay the bill",
        "line_items": [
          {"element_id": account, "debit_amount": 4_500, "credit_amount": 0},
          {"element_id": t.cash, "debit_amount": 0, "credit_amount": 4_500},
        ],
      },
    ),
    "usr_1",
    graph_id=GRAPH_ID,
  )
  return envelope.id


@pytest.mark.parametrize("event_type", ["bill_paid", "journal_entry_recorded"])
def test_a_payment_entered_by_hand_is_judged_too(books, event_type):  # noqa: F811
  t = books
  bill = _bill(t)
  with pytest.raises(DischargeRefusedError, match="Accounts Payable"):
    _create(t, event_type, bill, t.software)
  t.session.rollback()
  _create(t, event_type, bill, t.payables)


def test_a_payment_a_tenant_rule_posts_is_judged_too(books):  # noqa: F811
  t = books
  bill = _bill(t)
  t.session.add(
    EventHandler(
      name="Direct debit",
      event_type="direct_debit_taken",
      transaction_template={
        "transactions": [
          {
            "entry_template": {
              "debit": {"element_id": t.software, "amount": "4500"},
              "credit": {"element_id": t.cash, "amount": "4500"},
            }
          }
        ]
      },
      created_at=datetime.now(UTC),
      updated_at=datetime.now(UTC),
      created_by="test",
    )
  )
  t.session.commit()
  with pytest.raises(DischargeRefusedError, match="Accounts Payable"):
    create_event_block(
      t.session,
      CreateEventBlockRequest(
        event_type="direct_debit_taken",
        event_category="purchase",
        source="manual",
        occurred_at=datetime(2026, 10, 9, tzinfo=UTC),
        amount=-4_500,
        apply_handlers=True,
        discharges_event_id=bill,
      ),
      "usr_1",
      graph_id=GRAPH_ID,
    )


def test_a_link_with_no_amount_is_refused_and_an_allocation_is_not(books):  # noqa: F811
  t = books
  bill = _bill(t)
  with pytest.raises(DischargeRefusedError, match="no amount"):
    _create(t, "journal_entry_recorded", bill, t.payables, amount=None)
  t.session.rollback()

  created = create_event_block(
    t.session,
    CreateEventBlockRequest(
      event_type="journal_entry_recorded",
      event_category="adjustment",
      source="manual",
      occurred_at=datetime(2026, 10, 9, tzinfo=UTC),
      apply_handlers=True,
      metadata={
        "posting_date": "2026-10-09",
        "memo": "Convert the bill into a note",
        "line_items": [
          {"element_id": t.payables, "debit_amount": 4_500, "credit_amount": 0},
          {"element_id": t.cash, "debit_amount": 0, "credit_amount": 4_500},
        ],
      },
    ),
    "usr_1",
    graph_id=GRAPH_ID,
  )
  _update(t, created.id, **_allocate(bill))
  t.session.expire_all()
  with pytest.raises(DischargeRefusedError, match="Accounts Payable"):
    _update(t, created.id, **_allocate(bill, 5_000))


def test_a_suggestion_names_the_account_the_bill_stands_on(books):  # noqa: F811
  """An unmapped payable: the suggestion and the check agree on it."""
  t = books
  accrued = entity_account(t.session, t.parent.id, "Accrued Bills")
  bill = _bill(t)
  _posted(t, bill, (t.software, 4_500), (accrued, -4_500))
  line = _line(t, 9)
  assert _event(t, line).metadata_["suggested_element_id"] == accrued

  offered = list_discharge_candidates(t.session, line)
  assert offered is not None
  assert [a.element_id for a in offered.candidates[0].accounts] == [accrued]

  _update(
    t, line, transition_to="committed", metadata_patch={"accept_suggestion": True}
  )
  assert _open_payables(t) == []


def test_a_retracted_line_can_be_caught_up(books):  # noqa: F811
  t = books
  _calendar(t)
  _, line = _settled_line(t)
  _entry_of(t, line).status = "posted"
  t.session.commit()
  flag_removed(_event(t, line), ["tx_1"])
  t.session.commit()
  resolve_reconciling_item(
    t.session,
    ResolveReconcilingItemRequest(
      event_id=line, disposition="catch_up", posting_date=date(2026, 10, 31)
    ),
    "usr",
    graph_id=GRAPH_ID,
  )
  assert _event(t, line).status == "voided"
  assert _named_at_close(t) == []


# ── At close ─────────────────────────────────────────────────────────────


def _named_at_close(t, through: date = date(2026, 10, 31)) -> list[str]:
  t.session.expire_all()
  named = [
    str(found.payment.id)
    for found in settlements_off_account_for_close(
      t.session, t.parent.id, through=through
    )
  ]
  # The close judges a narrowed set; it may leave out nothing the rule names.
  payments = (
    t.session.query(Event)
    .join(Entry, Entry.triggered_by_event_id == Event.id)
    .filter(Entry.posting_date <= through)
    .all()
  )
  assert set(named) == {
    str(found.payment.id) for found in settlements_off_account(t.session, payments)
  }
  return named


def _unchecked(t, line: str, account: str, bill: str) -> None:
  """A settlement the save-time check never saw."""
  _update(
    t,
    line,
    transition_to="committed",
    metadata_patch={"classified_element_id": account, "not_a_settlement": True},
  )
  t.session.get(Event, line).discharges_event_id = bill
  t.session.commit()


def test_the_close_names_what_the_save_missed_until_it_is_unlinked(books):  # noqa: F811
  t = books
  first, second, bill = _line(t, 9), _line(t, 12), _bill(t)
  for line in (first, second):
    _unchecked(t, line, t.software, bill)
  assert sorted(_named_at_close(t)) == sorted([first, second])
  assert _named_at_close(t, date(2026, 9, 30)) == []

  _update(t, first, discharges_event_id="")
  _update(t, second, discharge_allocations=[])
  assert _named_at_close(t) == []


def test_a_reversed_payment_is_named_at_close(books):  # noqa: F811
  t = books
  _, line = _settled_line(t)
  entry = _entry_of(t, line)
  entry.status = "posted"
  t.session.commit()
  assert _named_at_close(t) == []
  reverse_journal_entry(
    t.session,
    ReverseJournalEntryRequest(entry_id=str(entry.id), posting_date=date(2026, 10, 20)),
    "usr",
  )
  t.session.commit()
  assert _named_at_close(t) == [line]


def test_a_reversed_payment_that_no_longer_counts_is_not_named(books):  # noqa: F811
  """A payment entered by hand stays classified: reversing its entry takes it
  out of the books and the bill is open again, so nothing is counted twice."""
  t = books
  bill = _bill(t)
  payment = _create(t, "journal_entry_recorded", bill, t.payables)
  t.session.expire_all()
  entry = _entry_of(t, payment)
  entry.status = "posted"
  t.session.commit()
  assert _event(t, payment).status == "classified"
  assert _open_payables(t) == []
  reverse_journal_entry(
    t.session,
    ReverseJournalEntryRequest(
      entry_id=str(_entry_of(t, payment).id), posting_date=date(2026, 10, 20)
    ),
    "usr",
  )
  t.session.commit()
  assert _open_payables(t) == [4_500]
  assert _named_at_close(t) == []


def test_a_later_payment_does_not_change_the_answer(books):  # noqa: F811
  t = books
  bill, _first = _settled_line(t)
  second = _line(t, 20)
  _update(
    t,
    second,
    transition_to="committed",
    metadata_patch={"classified_element_id": t.payables},
    discharges_event_id=bill,
  )
  assert _named_at_close(t) == []


def test_the_blocker_holds_the_close_and_nothing_lifts_it(books):  # noqa: F811
  t = books
  service = _calendar(t)
  line, bill = _line(t, 9), _bill(t)
  _unchecked(t, line, t.software, bill)
  gate = service.closeable_gate(
    t.session,
    GRAPH_ID,
    "2026-10",
    today=date(2026, 11, 5),
    allow_unreconciled_accounts=True,
  )
  assert CloseableGateResult.SETTLEMENTS_OFF_ACCOUNT in gate.blockers
  assert gate.settlement_off_account_count == 1
  assert line in gate.settlement_off_account_sample[0]
  assert CloseableGateResult.SETTLEMENTS_OFF_ACCOUNT in SHADOW_FINDING_BLOCKERS
  assert gate_finding_counts(gate)[CloseableGateResult.SETTLEMENTS_OFF_ACCOUNT] == 1


def test_a_payment_quickbooks_settles_is_never_named(books):  # noqa: F811
  """Its settlement cannot be edited here, so naming it would hold a close
  that nobody could clear."""
  t = books
  bill = _bill(t)
  payment = Event(
    entity_id=t.parent.id,
    event_type="bill_paid",
    event_category="purchase",
    event_class="economic",
    agent_id=t.agent.id,
    occurred_at=datetime(2026, 10, 9, tzinfo=UTC),
    status="fulfilled",
    source="quickbooks",
    amount=4_500,
    discharges_event_id=bill,
    created_by="test",
  )
  t.session.add(payment)
  t.session.commit()
  _posted(t, str(payment.id), (t.software, 4_500), (t.cash, -4_500))
  assert _named_at_close(t) == []


def test_unlinking_works_once_the_month_is_closed(books):  # noqa: F811
  t = books
  _calendar(t)
  line, bill = _line(t, 9), _bill(t)
  _unchecked(t, line, t.software, bill)
  t.session.query(FiscalPeriod).filter(FiscalPeriod.name == "2026-10").update(
    {"status": "closed"}
  )
  t.session.query(FiscalCalendar).update({"closed_through_period": "2026-10"})
  t.session.commit()
  assert _named_at_close(t, date(2026, 11, 30)) == [line]
  _update(t, line, discharge_allocations=[])
  assert _named_at_close(t, date(2026, 11, 30)) == []


def test_a_payment_levelled_since_is_read_with_its_catch_up(books):  # noqa: F811
  t = books
  _calendar(t)
  _, line = _settled_line(t)
  _entry_of(t, line).status = "posted"
  t.session.commit()
  _resolve(t, line, -4_600, "catch_up")
  assert _named_at_close(t) == []


def test_a_receipt_off_receivables_is_named_at_close(books):  # noqa: F811
  t = books
  receivables = entity_account(t.session, t.parent.id, "Accounts Receivable")
  t.session.get(Element, receivables).metadata_ = {
    "account_type": "Accounts Receivable"
  }
  revenue = entity_account(t.session, t.parent.id, "Sales")
  invoice, receipt = _bill(t), _line(t, 9)
  t.session.get(Event, invoice).event_type = "invoice_issued"
  t.session.get(Event, receipt).amount = 4_500
  t.session.get(Event, receipt).discharges_event_id = invoice
  t.session.commit()
  _posted(t, receipt, (t.cash, 4_500), (revenue, -4_500))
  assert _named_at_close(t) == [receipt]


def test_a_bill_off_payables_paid_through_payables_is_named(books):  # noqa: F811
  t = books
  accrued = entity_account(t.session, t.parent.id, "Accrued Bills")
  line, bill = _line(t, 9), _bill(t)
  _posted(t, bill, (t.software, 4_500), (accrued, -4_500))
  _unchecked(t, line, t.payables, bill)
  assert _named_at_close(t) == [line]


def test_a_right_payment_is_not_named_wherever_the_bill_stands(books):  # noqa: F811
  t = books
  accrued = entity_account(t.session, t.parent.id, "Accrued Bills")
  first, second = _line(t, 9), _line(t, 12)
  for line, account in ((first, t.payables), (second, accrued)):
    bill = _bill(t)
    _posted(t, bill, (t.software, 4_500), (account, -4_500))
    _unchecked(t, line, account, bill)
  assert _named_at_close(t) == []


def test_a_surplus_on_invoices_does_not_hide_a_short_bill(books):  # noqa: F811
  t = books
  receivables = entity_account(t.session, t.parent.id, "Accounts Receivable")
  t.session.get(Element, receivables).metadata_ = {
    "account_type": "Accounts Receivable"
  }
  bill, invoice = _bill(t), _bill(t, 6)
  t.session.get(Event, invoice).event_type = "invoice_issued"
  offset = Event(
    entity_id=t.parent.id,
    event_type="journal_entry_recorded",
    event_category="other",
    event_class="economic",
    occurred_at=datetime(2026, 10, 9, tzinfo=UTC),
    status="committed",
    source="manual",
    amount=9_000,
    created_by="test",
  )
  t.session.add(offset)
  t.session.flush()
  t.session.add_all(
    EventDischarge(
      payment_event_id=offset.id,
      obligation_event_id=document,
      amount=4_500,
      created_by="test",
    )
    for document in (bill, invoice)
  )
  t.session.commit()
  _posted(t, str(offset.id), (receivables, -9_000), (t.software, 9_000))
  assert _named_at_close(t) == [str(offset.id)]


@pytest.mark.parametrize("settles", [True, False])
def test_an_acknowledged_entry_counts_while_it_stands(books, settles):  # noqa: F811
  """A line posted to an expense, then moved to payables by an entry its
  acknowledgement names."""
  t = books
  bill, line = _bill(t), _line(t, 9)
  _unchecked(t, line, t.software, bill)
  moved = _create(t, "journal_entry_recorded", None, t.payables)
  t.session.expire_all()
  event = t.session.get(Event, line)
  event.metadata_ = {
    **event.metadata_,
    "reconciliation_history": [
      {
        "disposition": "acknowledge",
        "reference_event_id": moved,
        "delta": [
          {"element_id": t.payables, "delta": 4_500},
          {"element_id": t.software, "delta": -4_500},
        ],
      }
    ],
  }
  if not settles:
    t.session.get(Event, moved).status = "voided"
  t.session.commit()
  assert _named_at_close(t) == ([] if settles else [line])
