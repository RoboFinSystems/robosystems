"""The trial balance reads over an inverted window, and the mapping existence
check, against a real Postgres: a window that ends before it starts holds no
posting, so it answers no balance rather than an error."""

from __future__ import annotations

from datetime import date

import pytest
from sqlalchemy import select

from robosystems.models.extensions import Association, Element, Structure
from robosystems.models.extensions.roboledger.entry import Entry
from robosystems.models.extensions.roboledger.line_item import LineItem
from robosystems.operations.roboledger.reads.taxonomies import (
  get_mapped_trial_balance,
  mapping_exists,
)
from robosystems.operations.roboledger.reads.trial_balance import get_trial_balance
from tests.ledger_entity import PARENT_ENTITY_ID
from tests.operations.roboledger.reads.test_account_rollups import (
  JUNE_END,
  JUNE_START,
  ext_session,
  seeded_mapping,
)

__all__ = ["ext_session", "seeded_mapping"]

pytestmark = pytest.mark.unit


def test_an_inverted_window_has_no_trial_balance(ext_session, seeded_mapping):
  tb = get_trial_balance(ext_session, start_date=JUNE_END, end_date=JUNE_START)

  assert all(r.total_debits == r.total_credits == 0.0 for r in tb.rows)
  assert tb.total_debits == tb.total_credits == 0.0


def test_an_inverted_window_has_no_mapped_trial_balance(ext_session, seeded_mapping):
  mapped = get_mapped_trial_balance(
    ext_session, str(seeded_mapping.id), start_date=JUNE_END, end_date=JUNE_START
  )

  assert mapped.mapping_id == str(seeded_mapping.id)
  assert all(r.total_debits == r.total_credits == 0.0 for r in mapped.rows)


def test_the_same_window_the_right_way_round_has_june(ext_session, seeded_mapping):
  """The control: the fixture's June activity is there to be missed."""
  mapped = get_mapped_trial_balance(
    ext_session, str(seeded_mapping.id), start_date=JUNE_START, end_date=JUNE_END
  )

  assert any(r.total_credits == 8_500.0 for r in mapped.rows)


def test_a_mapping_exists_only_as_a_chart_mapping(ext_session, seeded_mapping):
  other = Structure(
    name="Balance sheet",
    block_type="balance_sheet",
    taxonomy_id=seeded_mapping.taxonomy_id,
  )
  ext_session.add(other)
  ext_session.flush()

  assert mapping_exists(ext_session, str(seeded_mapping.id))
  assert not mapping_exists(ext_session, "str_missing")
  assert not mapping_exists(ext_session, str(other.id))


def test_an_account_mapped_to_its_anchor_and_a_member_counts_once(
  ext_session, seeded_mapping
):
  """Sales maps to rs-gaap:Revenue and to the tenant's disaggregation of it,
  a calculation child of Revenue. Both rows read, the member marked as part
  of its anchor; the totals count the account once."""
  revenue = ext_session.execute(
    select(Element).where(Element.qname == "rs-gaap:Revenue")
  ).scalar_one()
  sales = ext_session.execute(
    select(Element).where(Element.code == "4000")
  ).scalar_one()
  saas = Element(name="SaaS", qname="t:SaaSRevenue", balance_type="credit")
  ext_session.add(saas)
  ext_session.flush()
  ext_session.add_all(
    [
      Association(
        structure_id=seeded_mapping.id,
        from_element_id=revenue.id,
        to_element_id=saas.id,
        association_type="calculation",
        weight=1.0,
      ),
      Association(
        structure_id=seeded_mapping.id,
        from_element_id=sales.id,
        to_element_id=saas.id,
        association_type="mapping",
      ),
    ]
  )
  ext_session.flush()

  mapped = get_mapped_trial_balance(
    ext_session, str(seeded_mapping.id), start_date=JUNE_START, end_date=JUNE_END
  )

  by_qname = {r.qname: r for r in mapped.rows}
  assert by_qname["rs-gaap:Revenue"].total_credits == 8_500.0
  assert by_qname["rs-gaap:Revenue"].part_of is None
  assert by_qname["t:SaaSRevenue"].total_credits == 8_500.0
  assert by_qname["t:SaaSRevenue"].part_of == "rs-gaap:Revenue"
  assert mapped.total_credits == 8_500.0
  assert mapped.total_debits == 0.0


def _element(session, qname: str) -> Element:
  return session.execute(select(Element).where(Element.qname == qname)).scalar_one()


def _concept(session, qname: str) -> Element:
  concept = Element(name=qname.split(":")[1], qname=qname, balance_type="credit")
  session.add(concept)
  session.flush()
  return concept


def _arc(session, mapping, kind: str, source: Element, target: Element) -> None:
  session.add(
    Association(
      structure_id=mapping.id,
      from_element_id=source.id,
      to_element_id=target.id,
      association_type=kind,
      weight=1.0 if kind == "calculation" else None,
    )
  )
  session.flush()


def _june_account(session, code: str, credit_cents: int) -> Element:
  account = Element(name=f"Account {code}", code=code, balance_type="credit")
  session.add(account)
  session.flush()
  entry = Entry(
    entity_id=PARENT_ENTITY_ID,
    posting_date=date(2026, 6, 10),
    status="posted",
    created_by="usr_test",
  )
  session.add(entry)
  session.flush()
  session.add(
    LineItem(
      entry_id=entry.id,
      element_id=account.id,
      debit_amount=0,
      credit_amount=credit_cents,
    )
  )
  session.flush()
  return account


def test_a_concept_reads_as_one_row_when_only_some_of_it_is_a_breakdown(
  ext_session, seeded_mapping
):
  """Sales maps to Revenue and its breakdown SaaS; another account maps to
  SaaS alone. SaaS is one row holding both; the totals count Sales once."""
  revenue = _element(ext_session, "rs-gaap:Revenue")
  sales = ext_session.execute(
    select(Element).where(Element.code == "4000")
  ).scalar_one()
  saas = _concept(ext_session, "t:SaaSRevenue")
  _arc(ext_session, seeded_mapping, "calculation", revenue, saas)
  _arc(ext_session, seeded_mapping, "mapping", sales, saas)
  other = _june_account(ext_session, "4100", 150_000)
  _arc(ext_session, seeded_mapping, "mapping", other, saas)

  mapped = get_mapped_trial_balance(
    ext_session, str(seeded_mapping.id), start_date=JUNE_START, end_date=JUNE_END
  )

  saas_rows = [r for r in mapped.rows if r.qname == "t:SaaSRevenue"]
  assert len(saas_rows) == 1
  assert saas_rows[0].total_credits == 10_000.0
  assert saas_rows[0].part_of == "rs-gaap:Revenue"
  assert len({r.reporting_element_id for r in mapped.rows}) == len(mapped.rows)
  assert mapped.total_credits == 10_000.0


def test_a_breakdown_two_levels_down_counts_once(ext_session, seeded_mapping):
  """Revenue -> Subscription -> Monthly in the calculation; Sales maps to
  Revenue and to Monthly. Monthly is part of Revenue, two arcs down."""
  revenue = _element(ext_session, "rs-gaap:Revenue")
  sales = ext_session.execute(
    select(Element).where(Element.code == "4000")
  ).scalar_one()
  subscription = _concept(ext_session, "t:SubscriptionRevenue")
  monthly = _concept(ext_session, "t:MonthlySubscriptionRevenue")
  _arc(ext_session, seeded_mapping, "calculation", revenue, subscription)
  _arc(ext_session, seeded_mapping, "calculation", subscription, monthly)
  _arc(ext_session, seeded_mapping, "mapping", sales, monthly)

  mapped = get_mapped_trial_balance(
    ext_session, str(seeded_mapping.id), start_date=JUNE_START, end_date=JUNE_END
  )

  by_qname = {r.qname: r for r in mapped.rows}
  assert by_qname["t:MonthlySubscriptionRevenue"].part_of == "rs-gaap:Revenue"
  assert by_qname["rs-gaap:Revenue"].part_of is None
  assert mapped.total_credits == 8_500.0
