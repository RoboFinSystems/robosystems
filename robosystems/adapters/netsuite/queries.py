"""The SuiteQL the extract runs, and the columns each raw table keeps.

Tables and fields are the ones Oracle's Records Catalog documents for
SuiteQL. Dates are rendered by NetSuite itself (``TO_CHAR``) so that no
time zone is applied on this side: a timestamp is kept exactly as the
account renders it and only ever compared with another one from NetSuite.

Fields marked "verify in a sandbox" are documented but not yet observed on
a live account; the extract tolerates their absence where it can.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from typing import Literal

from robosystems.adapters.netsuite.client.suiteql import (
  DATE_FORMAT,
  TIMESTAMP_FORMAT,
  date_literal,
  id_literal,
  in_list,
  timestamp_literal,
)


def _date(column: str, alias: str) -> str:
  return f"TO_CHAR({column}, '{DATE_FORMAT}') AS {alias}"


def _timestamp(column: str, alias: str) -> str:
  return f"TO_CHAR({column}, '{TIMESTAMP_FORMAT}') AS {alias}"


# Reference tables, read whole each sync.

SUBSIDIARY_COLUMNS = (
  "id",
  "name",
  "fullname",
  "parent",
  "country",
  "iselimination",
  "isinactive",
  "currency",
  "currency_symbol",
)


def subsidiaries() -> str:
  """Every subsidiary. A sandbox without OneWorld still returns its single
  subsidiary here. ``currency_symbol`` is filled in from :func:`currencies`,
  which is read on its own because the currency table can be missing."""
  return (
    "SELECT s.id, s.name, s.fullname, s.parent, s.country, s.iselimination, "
    "s.isinactive, s.currency FROM subsidiary s ORDER BY s.id"
  )


def currencies(ids: list[str]) -> str:
  """Symbols of some currencies. An account with Multiple Currencies off has
  no currency table (seen in a sandbox), and this query fails."""
  return f"SELECT c.id, c.symbol FROM currency c WHERE c.id IN {in_list(ids)}"


def base_currency() -> str:
  """The base currency, for an account that refuses the subsidiary table."""
  return "SELECT c.id, c.symbol FROM currency c WHERE c.isbasecurrency = 'T'"


# ``SELECT *`` because ``left`` is a keyword in most SQL dialects; the
# columns kept are named below.
ACCOUNT_TYPE_COLUMNS = ("id", "longname", "balancesheet", "left")


def account_types() -> str:
  return "SELECT * FROM accounttype ORDER BY id"


ACCOUNT_COLUMNS = (
  "id",
  "acctnumber",
  "accountsearchdisplayname",
  "fullname",
  "accttype",
  "parent",
  "issummary",
  "isinactive",
  "description",
  "externalid",
)


def accounts(after: str) -> str:
  return (
    "SELECT a.id, a.acctnumber, a.accountsearchdisplayname, a.fullname, "
    "a.accttype, a.parent, a.issummary, a.isinactive, a.description, "
    f"a.externalid FROM account a WHERE a.id > {id_literal(after)} ORDER BY a.id"
  )


ACCOUNTING_PERIOD_COLUMNS = (
  "id",
  "periodname",
  "startdate",
  "enddate",
  "parent",
  "isyear",
  "isquarter",
  "isadjust",
  "closed",
)


def accounting_periods(after: str) -> str:
  return (
    "SELECT p.id, p.periodname, "
    f"{_date('p.startdate', 'startdate')}, {_date('p.enddate', 'enddate')}, "
    "p.parent, p.isyear, p.isquarter, p.isadjust, p.closed "
    f"FROM accountingperiod p WHERE p.id > {id_literal(after)} ORDER BY p.id"
  )


CUSTOMER_COLUMNS = (
  "id",
  "entityid",
  "companyname",
  "firstname",
  "lastname",
  "isperson",
  "email",
  "phone",
  "isinactive",
  "externalid",
)


def customers(after: str) -> str:
  return (
    "SELECT c.id, c.entityid, c.companyname, c.firstname, c.lastname, "
    "c.isperson, c.email, c.phone, c.isinactive, c.externalid "
    f"FROM customer c WHERE c.id > {id_literal(after)} ORDER BY c.id"
  )


VENDOR_COLUMNS = (
  "id",
  "entityid",
  "companyname",
  "firstname",
  "lastname",
  "isperson",
  "email",
  "phone",
  "is1099eligible",
  "isinactive",
  "externalid",
)


def vendors(after: str) -> str:
  return (
    "SELECT v.id, v.entityid, v.companyname, v.firstname, v.lastname, "
    "v.isperson, v.email, v.phone, v.is1099eligible, v.isinactive, v.externalid "
    f"FROM vendor v WHERE v.id > {id_literal(after)} ORDER BY v.id"
  )


EMPLOYEE_COLUMNS = (
  "id",
  "entityid",
  "firstname",
  "lastname",
  "email",
  "phone",
  "isinactive",
  "externalid",
)


def employees(after: str) -> str:
  return (
    "SELECT e.id, e.entityid, e.firstname, e.lastname, e.email, e.phone, "
    "e.isinactive, e.externalid "
    f"FROM employee e WHERE e.id > {id_literal(after)} ORDER BY e.id"
  )


# Departments, classes and locations share one shape.
SEGMENT_COLUMNS = ("id", "name", "fullname", "parent", "isinactive", "externalid")
Segment = Literal["department", "classification", "location"]


def segment(table: Segment, after: str) -> str:
  return (
    "SELECT x.id, x.name, x.fullname, x.parent, x.isinactive, x.externalid "
    f"FROM {table} x WHERE x.id > {id_literal(after)} ORDER BY x.id"
  )


# Transactions.


@dataclass(frozen=True)
class Window:
  """Which transactions a sync reads: all of them, those dated on or after
  a day, or those NetSuite modified at or after a timestamp."""

  kind: Literal["all", "trandate", "modified"]
  since_date: date | None = None
  modified_since: datetime | None = None

  def predicate(self) -> str | None:
    if self.kind == "trandate" and self.since_date is not None:
      return f"t.trandate >= {date_literal(self.since_date)}"
    if self.kind == "modified" and self.modified_since is not None:
      return f"t.lastmodifieddate >= {timestamp_literal(self.modified_since)}"
    if self.kind == "all":
      return None
    raise ValueError(f"Window {self.kind!r} is missing its bound")


TRANSACTION_COLUMNS = (
  "id",
  "tranid",
  "type",
  "trandate",
  "postingperiod",
  "entity",
  "memo",
  "currency",
  "exchangerate",
  "foreigntotal",
  "posting",
  "voided",
  "reversal",
  "status",
  "externalid",
  "duedate",
  "lastmodifieddate",
)


def transactions(window: Window, after: str) -> str:
  """Headers of posting transactions, and of voided ones: a void stops
  posting, and the sync must still see it to retract what it loaded."""
  where = ["(t.posting = 'T' OR t.voided = 'T')"]
  predicate = window.predicate()
  if predicate:
    where.append(predicate)
  where.append(f"t.id > {id_literal(after)}")
  return (
    "SELECT t.id, t.tranid, t.type, "
    f"{_date('t.trandate', 'trandate')}, t.postingperiod, t.entity, t.memo, "
    "t.currency, t.exchangerate, t.foreigntotal, t.posting, t.voided, t.reversal, "
    f"t.status, t.externalid, {_date('t.duedate', 'duedate')}, "
    f"{_timestamp('t.lastmodifieddate', 'lastmodifieddate')} "
    f"FROM transaction t WHERE {' AND '.join(where)} ORDER BY t.id"
  )


def latest_modified() -> str:
  """The newest modification NetSuite holds, in its own rendering: where the
  next sync reads from, taken before this one reads anything."""
  return f"SELECT {_timestamp('MAX(t.lastmodifieddate)', 'latest')} FROM transaction t"


TRANSACTION_LINE_COLUMNS = (
  "transaction_id",
  "line_id",
  "accountingbook",
  "account",
  "debit",
  "credit",
  "amount",
  "subsidiary",
  "department",
  "class_id",
  "location",
  "entity",
  "memo",
)


def transaction_lines(
  transaction_ids: list[str],
  *,
  accounting_book_id: str = "",
  subsidiary_id: str = "",
) -> str:
  """The posting GL impact of some transactions, in base currency, one row
  per accounting line, with the segments of the line it belongs to."""
  where = [
    f"tal.transaction IN {in_list(transaction_ids)}",
    "tal.posting = 'T'",
  ]
  if accounting_book_id:
    where.append(f"tal.accountingbook = {id_literal(accounting_book_id)}")
  if subsidiary_id:
    where.append(f"tl.subsidiary = {id_literal(subsidiary_id)}")
  return (
    "SELECT tal.transaction AS transaction_id, tal.transactionline AS line_id, "
    "tal.accountingbook, tal.account, tal.debit, tal.credit, tal.amount, "
    "tl.subsidiary, tl.department, tl.class AS class_id, tl.location, "
    "tl.entity, tl.memo "
    "FROM transactionaccountingline tal "
    "INNER JOIN transactionline tl "
    "ON tl.transaction = tal.transaction AND tl.id = tal.transactionline "
    f"WHERE {' AND '.join(where)} "
    "ORDER BY tal.transaction, tal.transactionline, tal.accountingbook"
  )


def transaction_ids(ids: list[str]) -> str:
  """Which of these ids a transaction still holds."""
  return f"SELECT t.id FROM transaction t WHERE t.id IN {in_list(ids)} ORDER BY t.id"


DELETED_RECORD_COLUMNS = ("recordid", "type", "deleteddate")


def deleted_records(since: datetime) -> str:
  """Records deleted since a timestamp (verify the columns in a sandbox)."""
  return (
    "SELECT d.recordid, d.type, "
    f"{_timestamp('d.deleteddate', 'deleteddate')} "
    f"FROM deletedrecord d WHERE d.deleteddate >= {timestamp_literal(since)} "
    "ORDER BY d.deleteddate, d.recordid"
  )
