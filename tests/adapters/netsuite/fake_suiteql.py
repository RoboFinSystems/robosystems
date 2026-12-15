"""SuiteQL for the fake NetSuite: synthetic tables in an in-memory DuckDB.

The query text the extract sends is rewritten only where Oracle's dialect
and DuckDB's differ (``TO_CHAR``, ``TO_DATE``, ``TO_TIMESTAMP`` and their
format masks), then run as is, so keyset predicates, ``IN`` lists, joins and
filters are really evaluated. Rows come back the way NetSuite returns them:
every value a string, NULL columns left out. A table or column the fake does
not hold is refused like NetSuite refuses one.

Table and column names follow Oracle's Records Catalog. Every row is
synthetic.
"""

from __future__ import annotations

import re
from datetime import date, datetime
from typing import Any

import duckdb

# Columns typed for comparison; every other column is text.
_INTEGER_COLUMNS = frozenset(
  {
    "id",
    "parent",
    "currency",
    "subsidiary",
    "transaction",
    "transactionline",
    "accountingbook",
    "account",
    "department",
    "class",
    "location",
    "entity",
    "postingperiod",
    "recordid",
  }
)
_DATE_COLUMNS = frozenset({"trandate", "duedate", "startdate", "enddate"})
_TIMESTAMP_COLUMNS = frozenset({"lastmodifieddate", "deleteddate"})
# accounttype's ids are text ("Bank", "AcctRec").
_TEXT_OVERRIDES = {("accounttype", "id")}

_MASKS = (("HH24", "%H"), ("MI", "%M"), ("SS", "%S"), ("YYYY", "%Y"))
_MASKS_AFTER = (("MM", "%m"), ("DD", "%d"))

_TO_CHAR = re.compile(r"TO_CHAR\((.+?), '([^']+)'\)")
_TO_DATE = re.compile(r"TO_DATE\('([^']*)', '([^']+)'\)")
_TO_TIMESTAMP = re.compile(r"TO_TIMESTAMP\('([^']*)', '([^']+)'\)")


def _mask(oracle: str) -> str:
  out = oracle
  for old, new in (*_MASKS, *_MASKS_AFTER):
    out = out.replace(old, new)
  return out


def to_duckdb(sql: str) -> str:
  sql = _TO_CHAR.sub(lambda m: f"strftime({m[1]}, '{_mask(m[2])}')", sql)
  sql = _TO_DATE.sub(lambda m: f"strptime('{m[1]}', '{_mask(m[2])}')::DATE", sql)
  return _TO_TIMESTAMP.sub(lambda m: f"strptime('{m[1]}', '{_mask(m[2])}')", sql)


def _column_type(table: str, column: str) -> str:
  if (table, column) in _TEXT_OVERRIDES:
    return "VARCHAR"
  if column in _INTEGER_COLUMNS:
    return "INTEGER"
  if column in _DATE_COLUMNS:
    return "DATE"
  if column in _TIMESTAMP_COLUMNS:
    return "TIMESTAMP"
  return "VARCHAR"


def _as_netsuite(value: Any) -> str | None:
  if value is None:
    return None
  if isinstance(value, datetime):
    return value.strftime("%Y-%m-%d %H:%M:%S")
  if isinstance(value, date):
    return value.isoformat()
  return str(value)


class SuiteQLError(Exception):
  """The query names something the fake does not hold, or does not parse."""


class FakeSuiteQL:
  """``tables`` maps a table name to its columns and rows."""

  def __init__(
    self, tables: dict[str, tuple[tuple[str, ...], list[tuple[Any, ...]]]]
  ) -> None:
    self.db = duckdb.connect(":memory:")
    self.queries: list[str] = []
    for table, (columns, rows) in tables.items():
      self.db.execute(
        f'CREATE TABLE "{table}" ('
        + ", ".join(f'"{c}" {_column_type(table, c)}' for c in columns)
        + ")"
      )
      if rows:
        marks = ", ".join("?" for _ in columns)
        self.db.executemany(f'INSERT INTO "{table}" VALUES ({marks})', rows)

  def drop(self, table: str) -> None:
    """Remove a table, as on an account without that feature."""
    self.db.execute(f'DROP TABLE "{table}"')

  def run(self, sql: str) -> list[dict[str, str]]:
    self.queries.append(sql)
    try:
      cursor = self.db.execute(to_duckdb(sql))
    except duckdb.Error as exc:
      raise SuiteQLError(str(exc).splitlines()[0]) from exc
    names = [d[0] for d in cursor.description or ()]
    rows = []
    for record in cursor.fetchall():
      row = {}
      for name, value in zip(names, record, strict=True):
        text = _as_netsuite(value)
        if text is not None:
          row[name] = text
      rows.append(row)
    return rows


# Synthetic books: one USD subsidiary and an elimination one (the sync loads
# a OneWorld account's books whole only when it has a single subsidiary; see
# ``two_subsidiaries``), a handful of
# accounts, and transactions that exercise every window and every flag.
# ``today`` in the tests is 2026-12-05. Dates and timestamps are given as
# text; DuckDB casts them on insert.

Row = tuple[Any, ...]

_TRANSACTION = (
  "id",
  "tranid",
  "type",
  "trandate",
  "lastmodifieddate",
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
)


def _txn(
  id_: int,
  tranid: str,
  type_: str,
  trandate: str,
  modified: str,
  *,
  period: int | None = None,
  entity: int | None = None,
  memo: str | None = None,
  currency: int = 1,
  rate: str = "1",
  total: str | None = None,
  posting: str = "T",
  voided: str = "F",
  reversal: int | None = None,
  status: str | None = None,
  externalid: str | None = None,
  duedate: str | None = None,
) -> Row:
  return (
    id_,
    tranid,
    type_,
    trandate,
    modified,
    period,
    entity,
    memo,
    currency,
    rate,
    total,
    posting,
    voided,
    reversal,
    status,
    externalid,
    duedate,
  )


_ACCOUNT = (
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


def _account(
  id_: int,
  number: str,
  name: str,
  type_: str,
  *,
  description: str | None = None,
  externalid: str | None = None,
) -> Row:
  return (
    id_,
    number,
    f"{number} {name}",
    name,
    type_,
    None,
    "F",
    "F",
    description,
    externalid,
  )


_PARTY = (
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


def _party(
  id_: int,
  entityid: str,
  *,
  company: str | None = None,
  first: str | None = None,
  last: str | None = None,
  email: str | None = None,
  phone: str | None = None,
  is1099: str = "F",
) -> Row:
  person = "F" if company else "T"
  return (id_, entityid, company, first, last, person, email, phone, is1099, "F", None)


_SEGMENT = ("id", "name", "fullname", "parent", "isinactive", "externalid")

TABLES: dict[str, tuple[tuple[str, ...], list[Row]]] = {
  "currency": (
    ("id", "symbol", "isbasecurrency"),
    [(1, "USD", "T"), (2, "EUR", "F")],
  ),
  "subsidiary": (
    (
      "id",
      "name",
      "fullname",
      "parent",
      "country",
      "iselimination",
      "isinactive",
      "currency",
    ),
    [
      (1, "Example Holdings", "Example Holdings", None, "US", "F", "F", 1),
      (3, "Example Elimination", "Holdings : Elim", 1, "US", "T", "F", 1),
    ],
  ),
  "accounttype": (
    ("id", "longname", "balancesheet", "left", "seqnum"),
    [
      ("Bank", "Bank", "T", "T", "1"),
      ("AcctRec", "Accounts Receivable", "T", "T", "2"),
      ("AcctPay", "Accounts Payable", "T", "F", "8"),
      ("Equity", "Equity", "T", "F", "13"),
      ("Income", "Income", "F", "F", "14"),
      ("Expense", "Expense", "F", "T", "16"),
    ],
  ),
  "account": (
    _ACCOUNT,
    [
      _account(1, "1000", "Operating Cash", "Bank"),
      _account(2, "1100", "Accounts Receivable", "AcctRec"),
      _account(3, "2000", "Accounts Payable", "AcctPay"),
      _account(4, "3000", "Retained Earnings", "Equity"),
      _account(5, "4000", "Services Revenue", "Income", description="Consulting work"),
      _account(6, "6000", "Office Expense", "Expense", externalid="ext-6000"),
    ],
  ),
  "accountingperiod": (
    (
      "id",
      "periodname",
      "startdate",
      "enddate",
      "parent",
      "isyear",
      "isquarter",
      "isadjust",
      "closed",
    ),
    [
      (1, "FY 2026", "2026-01-01", "2026-12-31", None, "T", "F", "F", "F"),
      (2, "Q1 2026", "2026-01-01", "2026-03-31", 1, "F", "T", "F", "F"),
      (3, "Jan 2026", "2026-01-01", "2026-01-31", 2, "F", "F", "F", "T"),
      (4, "Feb 2026", "2026-02-01", "2026-02-28", 2, "F", "F", "F", "F"),
      (5, "Nov 2026", "2026-11-01", "2026-11-30", 1, "F", "F", "F", "F"),
    ],
  ),
  "customer": (
    _PARTY,
    [
      _party(10, "C-100", company="Example Customer Co", email="ap@example.com"),
      _party(11, "C-101", first="Pat", last="Example", phone="555-0101"),
    ],
  ),
  "vendor": (
    _PARTY,
    [_party(20, "V-200", company="Example Supplies Co", is1099="T")],
  ),
  "employee": (
    _PARTY,
    [_party(30, "E-300", first="Sam", last="Sample", email="sam@example.org")],
  ),
  "department": (_SEGMENT, [(1, "Operations", "Operations", None, "F", None)]),
  "classification": (_SEGMENT, [(1, "Retail", "Retail", None, "F", None)]),
  "location": (
    _SEGMENT,
    [
      (1, "Main Office", "Main Office", None, "F", None),
      (2, "Annex", "Main Office : Annex", 1, "T", None),
    ],
  ),
  "transaction": (
    _TRANSACTION,
    [
      # An invoice early in the year, untouched since.
      _txn(
        100,
        "INV-1001",
        "CustInvc",
        "2026-01-15",
        "2026-01-15 09:00:00",
        period=3,
        entity=10,
        memo="January work",
        total="500",
        status="B",
        duedate="2026-02-14",
      ),
      # A bill entered in euros: its GL lines are in base currency.
      _txn(
        101,
        "BILL-1",
        "VendBill",
        "2026-01-20",
        "2026-01-20 10:00:00",
        period=3,
        entity=20,
        currency=2,
        rate="1.1",
        total="181.82",
      ),
      # A journal in an old period, edited recently.
      _txn(
        102,
        "JE-1",
        "Journal",
        "2026-02-01",
        "2026-11-30 08:00:00",
        period=4,
        memo="Reclass",
      ),
      # A zero-voided invoice: still posting, its amounts set to zero.
      _txn(
        103,
        "INV-1002",
        "CustInvc",
        "2026-11-28",
        "2026-12-01 12:00:00",
        period=5,
        entity=11,
        voided="T",
        status="V",
      ),
      # A payment inside the lookback window.
      _txn(
        104,
        "PYMT-1",
        "CustPymt",
        "2026-11-20",
        "2026-11-20 16:30:00",
        period=5,
        entity=10,
      ),
      # A sales order: never posts, never read.
      _txn(
        105,
        "SO-1",
        "SalesOrd",
        "2026-11-21",
        "2026-11-21 11:00:00",
        entity=10,
        posting="F",
      ),
      # An invoice, the newest change (in the second subsidiary when
      # ``two_subsidiaries`` adds one).
      _txn(
        106,
        "INV-2001",
        "CustInvc",
        "2026-11-25",
        "2026-12-04 23:15:00",
        period=5,
        entity=11,
        externalid="ext-inv-2001",
      ),
    ],
  ),
  "transactionline": (
    (
      "transaction",
      "id",
      "subsidiary",
      "department",
      "class",
      "location",
      "entity",
      "memo",
    ),
    [
      (100, 0, 1, None, None, None, 10, None),
      (100, 1, 1, 1, 1, 1, 10, "Consulting, January"),
      (101, 0, 1, None, None, None, 20, None),
      (101, 1, 1, 1, None, 1, 20, "Paper & toner"),
      (102, 1, 1, 1, None, None, None, "Reclass to office expense"),
      (102, 2, 1, None, None, None, None, "O'Brien's reclass"),
      (103, 0, 1, None, None, None, 11, None),
      (103, 1, 1, None, None, None, 11, None),
      (104, 0, 1, None, None, None, 10, None),
      (104, 1, 1, None, None, None, 10, None),
      (105, 0, 1, None, None, None, 10, None),
      (106, 0, 1, None, None, None, 11, None),
      (106, 1, 1, None, 1, None, 11, "Annual service"),
    ],
  ),
  "transactionaccountingline": (
    (
      "transaction",
      "transactionline",
      "accountingbook",
      "account",
      "debit",
      "credit",
      "amount",
      "posting",
    ),
    [
      (100, 0, 1, 2, "500", None, "500", "T"),
      (100, 1, 1, 5, None, "500", "-500", "T"),
      (101, 0, 1, 3, None, "200", "-200", "T"),
      (101, 1, 1, 6, "200", None, "200", "T"),
      (102, 1, 1, 6, "50", None, "50", "T"),
      (102, 2, 1, 1, None, "50", "-50", "T"),
      (103, 0, 1, 2, "0", None, "0", "T"),
      (103, 1, 1, 5, None, "0", "0", "T"),
      (104, 0, 1, 1, "500", None, "500", "T"),
      (104, 1, 1, 2, None, "500", "-500", "T"),
      (106, 0, 1, 2, "75", None, "75", "T"),
      (106, 1, 1, 5, None, "75", "-75", "T"),
    ],
  ),
  "deletedrecord": (
    ("recordid", "type", "deleteddate", "name"),
    [
      (90, "JOURNALENTRY", "2026-10-01 09:00:00", "JE-0"),
      (107, "JOURNALENTRY", "2026-12-02 08:00:00", "JE-7"),
      (12, "CUSTOMER", "2026-12-03 14:00:00", "C-102"),
      # A customer whose id a live transaction also holds.
      (104, "CUSTOMER", "2026-12-03 15:00:00", "C-104"),
      # NetSuite also answers one row per record type with nothing deleted:
      # no id and no date.
      (None, "INVOICE", None, None),
    ],
  ),
}


SECOND_SUBSIDIARY: Row = (
  2,
  "Example Services",
  "Holdings : Services",
  1,
  "US",
  "F",
  "F",
  1,
)


def two_subsidiaries(
  currency_of: dict[int, int] | None = None,
) -> dict[str, tuple[tuple[str, ...], list[Row]]]:
  """Overrides for a OneWorld account with a second USD subsidiary that holds
  the invoice (106). ``currency_of`` maps a subsidiary id to a currency id."""
  sub_columns, sub_rows = TABLES["subsidiary"]
  at = sub_columns.index("currency")
  subsidiaries = sorted([*sub_rows, SECOND_SUBSIDIARY], key=lambda r: r[0])
  subsidiaries = [
    tuple(
      (currency_of or {}).get(row[0], v) if i == at else v for i, v in enumerate(row)
    )
    for row in subsidiaries
  ]
  line_columns, line_rows = TABLES["transactionline"]
  sub_at = line_columns.index("subsidiary")
  lines = [
    tuple(2 if i == sub_at and row[0] == 106 else v for i, v in enumerate(row))
    for row in line_rows
  ]
  return {
    "subsidiary": (sub_columns, subsidiaries),
    "transactionline": (line_columns, lines),
  }


def synthetic_books(
  overrides: dict[str, tuple[tuple[str, ...], list[Row]]] | None = None,
) -> FakeSuiteQL:
  return FakeSuiteQL({**TABLES, **(overrides or {})})
