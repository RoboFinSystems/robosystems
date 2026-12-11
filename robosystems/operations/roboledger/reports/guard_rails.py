"""Guard rails — structural and semantic validation for generated reports.

Structural checks are arithmetic (failures); semantic checks are warnings.
Every check runs once per rendered period column, and on a multi-column
statement each finding names its column (``[Prior] Balance sheet …``).
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field

from .cash_flow import (
  _CF_OPERATING_SUBTOTAL_QNAME,
  _CF_PLUG_WARN_RATIO,
  _CF_RECONCILING_LEAF_QNAME,
)
from .facts import (
  FactRow,
  _infer_classification,
)

# Rounding tolerance for balance checks (dollars)
_TOLERANCE = 0.01

STATUS_PASSED = "passed"
STATUS_FAILED = "failed"
STATUS_INCONCLUSIVE = "inconclusive"


@dataclass
class ValidationResult:
  """Result of guard rail validation.

  ``status`` is ``passed``, ``failed``, or ``inconclusive`` (no rules exist
  for the block type). ``passed`` is True only for ``status == "passed"``.
  """

  passed: bool = True
  status: str = STATUS_PASSED
  checks: list[str] = field(default_factory=list)
  failures: list[str] = field(default_factory=list)
  warnings: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class _Column:
  """One rendered period column: its index into ``FactRow.values`` + a name."""

  index: int
  label: str
  # Empty on a single-column statement; "[<label>] " otherwise.
  prefix: str


_Validator = Callable[[list[FactRow], ValidationResult, _Column], None]


def validate_report(
  block_type: str,
  rows: list[FactRow],
  period_labels: list[str] | None = None,
  warnings: list[str] | None = None,
  before_the_books: set[int] | None = None,
  not_stated: set[int] | None = None,
) -> ValidationResult:
  """Run structural and semantic validation for a rendered structure.

  ``period_labels`` names the columns of ``rows[*].values``; missing labels
  fall back to ``column N``. ``warnings`` are findings made while the facts
  were generated (a flow no row presents); they are reported, never
  failures. ``before_the_books`` indexes the columns that reach back before
  the books begin: they carry at most the balances they end on, so they are
  named once and not checked. ``not_stated`` indexes the columns a received
  report states no activity for, only the balance they end on; they are
  named and set aside the same way. Block types with no validators
  (``comprehensive_income``) come back ``inconclusive``.
  """
  validator = _VALIDATORS.get(block_type)
  if validator is None:
    return ValidationResult(
      passed=False,
      status=STATUS_INCONCLUSIVE,
      checks=["no_validation_rules"],
      warnings=[
        f"No validation rules exist for '{block_type}' — nothing was checked.",
        *(warnings or []),
      ],
    )

  result = ValidationResult(warnings=list(warnings or []))
  unstated = (not_stated or set()) - (before_the_books or set())
  partial = (before_the_books or set()) | unstated
  columns = _columns(rows, period_labels)
  for column in columns:
    if column.index in unstated:
      result.warnings.append(
        f"Period '{column.label}' has no activity in the report as received"
        + (
          " and is not checked"
          if block_type == "income_statement"
          else ": it shows only the balance it ends on and is not checked"
        )
      )
    elif column.index in partial:
      result.warnings.append(
        f"Period '{column.label}' starts before the books begin: it shows no "
        "activity and is not checked"
      )
  columns = [c for c in columns if c.index not in partial]
  empty_columns = _empty_column_indexes(rows, columns)
  # A window with no activity (a company before it joined, or after it left)
  # has nothing to disagree with: not checked, and not a failure.
  if columns and len(empty_columns) == len(columns):
    return ValidationResult(
      passed=False,
      status=STATUS_INCONCLUSIVE,
      checks=["no_activity"],
      warnings=[
        "No activity in this period, so nothing was checked.",
        *result.warnings,
      ],
    )
  for column in columns:
    if column.index not in empty_columns:
      validator(rows, result, column)
    # A comparative column that is empty end to end is reported once by
    # ``_check_comparative_data``; per-section zero warnings on it are noise.
    if column.index == 0 or column.index not in empty_columns:
      _check_zero_subtotals(rows, result, column)
  _check_comparative_data(result, columns, empty_columns)

  result.passed = not result.failures
  result.status = STATUS_FAILED if result.failures else STATUS_PASSED
  return result


# ── Column helpers ────────────────────────────────────────────────────────


def _columns(rows: list[FactRow], period_labels: list[str] | None) -> list[_Column]:
  count = max((len(r.values) for r in rows), default=0) or 1
  columns: list[_Column] = []
  for index in range(count):
    label = ""
    if period_labels and index < len(period_labels):
      label = period_labels[index] or ""
    label = label or f"column {index + 1}"
    prefix = "" if count == 1 else f"[{label}] "
    columns.append(_Column(index=index, label=label, prefix=prefix))
  return columns


def _empty_column_indexes(rows: list[FactRow], columns: list[_Column]) -> set[int]:
  return {
    column.index
    for column in columns
    if all(_value(r, column.index) == 0.0 for r in rows)
  }


def _value(row: FactRow, col: int) -> float:
  """The row's value in column ``col`` — ``None`` and missing read as zero."""
  if col >= len(row.values):
    return 0.0
  return row.values[col] or 0.0


def _note_check(result: ValidationResult, name: str) -> None:
  """Record that a rule ran — once, however many columns it ran over."""
  if name not in result.checks:
    result.checks.append(name)


def _fail(result: ValidationResult, message: str) -> None:
  """Record a failure, deduplicated so column-independent findings appear once."""
  if message not in result.failures:
    result.failures.append(message)
  result.passed = False


# ── Structural checks ─────────────────────────────────────────────────────


def _validate_income_statement(
  rows: list[FactRow], result: ValidationResult, column: _Column
) -> None:
  _check_totals_foot(rows, result, column, sign_by_balance=True)

  # Net Income = Σ credit lines - Σ debit lines, each line once: a row counts
  # what its own lines do not already state. Leaves catch nonoperating items,
  # and balance_type (not classification) nets contras correctly.
  _note_check(result, "net_income_equation")

  net_income_row = _net_income_row(rows)

  implied_ni = 0.0
  credit_leaves = 0
  debit_leaves = 0
  for index, row in enumerate(rows):
    # The NI row is excluded by identity, even if is_subtotal is unset.
    if row.is_abstract or row is net_income_row:
      continue
    # Its stated lines count on their own rows.
    if _unstated_heading(row, column.index):
      continue
    # A concept with a chart's own accounts under it is unflagged, and they
    # count on their own rows. A parent that netted to zero left no row, so the
    # line after its accounts covers nothing of theirs, and that sum is zero.
    value = _value(row, column.index) - _direct_children_sum(
      rows, index, column, sign_by_balance=True
    )
    if row.is_subtotal:
      # A filing states a total as the last of its lines, at their depth:
      # those lines count on their own rows too.
      value -= _summands_beside(rows, index, column)
      # A total counts what its lines leave unstated, in this column: all of
      # it in a report that states only totals, nothing when they add up. A
      # computed line (gross profit, operating income) does not enter.
      sign = _total_sign(row)
      implied_ni += sign * value
      credit_leaves += sign > 0
      debit_leaves += sign < 0
    elif row.balance_type == "credit":
      implied_ni += value
      credit_leaves += 1
    elif row.balance_type == "debit":
      implied_ni -= value
      debit_leaves += 1
    # Per-share / ratio metrics have no balance type.

  inconclusive = False
  if credit_leaves == 0 and debit_leaves == 0:
    # Subtotal-only statement: fall back to top-most Revenue - Expenses.
    revenue_row = _top_most_subtotal_for_classification(rows, "revenue", column.index)
    expense_row = _top_most_subtotal_for_classification(rows, "expense", column.index)
    if revenue_row is None or expense_row is None:
      missing: list[str] = []
      if revenue_row is None:
        missing.append("revenue")
      if expense_row is None:
        missing.append("expense")
      _fail(
        result,
        "Income statement validation inconclusive: no total for "
        f"{', '.join(missing)}. Map the accounts behind it to reporting concepts.",
      )
      inconclusive = True
    else:
      implied_ni = _value(revenue_row, column.index) - _value(expense_row, column.index)

  if inconclusive:
    return

  if net_income_row is not None:
    reported_ni = _value(net_income_row, column.index)
    diff = abs(reported_ni - implied_ni)
    if diff > _TOLERANCE:
      _fail(
        result,
        f"{column.prefix}Net Income mismatch: reported "
        f"'{net_income_row.element_name}' ({reported_ni:.2f}) ≠ "
        f"Σ(income − expense) ({implied_ni:.2f}), difference: {diff:.2f}",
      )
  elif implied_ni != 0.0:
    # Warning only: multi-step structures often end on another line.
    result.warnings.append(
      f"{column.prefix}No Net Income line found; implied NI = "
      f"Σ(income − expense) = {implied_ni:.2f}"
    )


# How a total's unstated part enters net income, by what it is; a metric
# (gross profit, operating income) is computed from its siblings and does not
# enter.
_INCOME_SIGN = {
  "revenue": 1,
  "gain": 1,
  "expenseReversal": 1,
  "expense": -1,
  "loss": -1,
}


def _total_sign(row: FactRow) -> int:
  """How a total's unstated part enters net income, by what it is; 0 for a
  computed line or one whose nature is unknown. A result line with no trait
  (operating income or loss, profit or loss) is computed, though its name
  reads as a loss."""
  classification = row.classification
  if not classification:
    qname = (row.element_qname or "").lower()
    if "incomeloss" in qname or "profitloss" in qname:
      return 0
    classification = _infer_classification(row.element_qname, row.balance_type)
  return _INCOME_SIGN.get(classification or "", 0)


def _top_most_subtotal_for_classification(
  rows: list[FactRow], classification: str, col: int = 0
) -> FactRow | None:
  """Pick the highest-priority row matching ``classification``.

  Priority order:

  1. Smallest depth wins.
  2. At equal depth, a subtotal beats a leaf (a leaf is still accepted: a
     single-step statement may report ``Revenues`` as a leaf).
  3. Then the larger absolute value in column ``col``, so a zero placeholder
     never beats the real rollup.

  Combined L+E rollups are skipped. Classification falls back to qname
  inference when ``row.classification`` is empty.
  """
  best: FactRow | None = None
  for row in rows:
    if _is_liabilities_and_equity(row.element_qname):
      continue
    row_class = row.classification or _infer_classification(
      row.element_qname, row.balance_type
    )
    if row_class != classification:
      continue
    if best is None:
      best = row
      continue
    row_val = abs(_value(row, col))
    best_val = abs(_value(best, col))
    if row.depth < best.depth:
      best = row
    elif row.depth == best.depth:
      # Subtotal beats leaf at the same depth.
      if (row.is_subtotal and not best.is_subtotal) or (
        row.is_subtotal == best.is_subtotal and row_val > best_val
      ):
        best = row
  return best


def _is_liabilities_and_equity(qname: str | None) -> bool:
  """The combined liabilities-and-equity total, in any framework's spelling."""
  qname_lower = (qname or "").lower()
  return "liabilit" in qname_lower and "equity" in qname_lower


def _sibling_equity_leaves(rows: list[FactRow], equity: FactRow, col: int) -> float:
  """Equity presented beside the equity subtotal rather than inside it — the
  noncontrolling interest a consolidated balance sheet carries at the
  subtotal's own depth. Leaves only: a sibling subtotal is a placeholder the
  top-most pick already chose between."""
  total = 0.0
  for row in rows:
    if row is equity or row.is_subtotal or row.is_abstract:
      continue
    if row.depth != equity.depth:
      continue
    if _is_liabilities_and_equity(row.element_qname):
      continue
    row_class = row.classification or _infer_classification(
      row.element_qname, row.balance_type
    )
    if row_class == "equity":
      total += _value(row, col)
  return total


def _net_income_row(rows: list[FactRow]) -> FactRow | None:
  """Find the row that reports Net Income (or Net Loss).

  Matches by qname token; among several, prefers a subtotal at the smallest
  depth.
  """
  candidates = [
    r
    for r in rows
    if "netincome" in (r.element_qname or "").lower()
    or "netloss" in (r.element_qname or "").lower()
  ]
  if not candidates:
    return None
  candidates.sort(key=lambda r: (not r.is_subtotal, r.depth))
  return candidates[0]


def _validate_balance_sheet(
  rows: list[FactRow], result: ValidationResult, column: _Column
) -> None:
  _check_totals_foot(rows, result, column, sign_by_balance=True)

  # Assets = Liabilities + Equity, using the top-most row per classification.
  _note_check(result, "accounting_equation")

  candidates: dict[str, FactRow] = {}
  for cls in ("asset", "liability", "equity"):
    pick = _top_most_subtotal_for_classification(rows, cls, column.index)
    if pick is not None:
      candidates[cls] = pick

  # A company with no debts has no liability rows, and that is a statement of
  # fact: its assets must then equal its equity, which the equation below holds.
  required = {"asset", "equity"}
  missing = required - candidates.keys()
  if missing:
    # No silent pass when a classification total is missing.
    _fail(
      result,
      "Balance sheet validation inconclusive: no total for "
      f"{', '.join(sorted(missing))}. Map the accounts behind it to reporting "
      "concepts.",
    )
    return

  total_assets = _stated_value(rows, candidates["asset"], column)
  liabilities = candidates.get("liability")
  total_liabilities = _stated_value(rows, liabilities, column) if liabilities else 0.0
  total_equity = _stated_value(
    rows, candidates["equity"], column
  ) + _sibling_equity_leaves(rows, candidates["equity"], column.index)
  diff = abs(total_assets - (total_liabilities + total_equity))
  if diff > _TOLERANCE:
    _fail(
      result,
      f"{column.prefix}Balance sheet does not balance: Assets "
      f"({total_assets:.2f}) ≠ Liabilities ({total_liabilities:.2f}) + "
      f"Equity ({total_equity:.2f}), difference: {diff:.2f}",
    )


def _validate_cash_flow(
  rows: list[FactRow], result: ValidationResult, column: _Column
) -> None:
  """Structural footing of the rendered cash flow statement, and its
  roll-forward: cash at the beginning of the period + net change = cash at
  the end, which is the ΔCash tie to the balance sheet, since both cash rows
  are the balance sheet's own sum."""
  # Cash-flow rows are cash-effect signed, so sections foot as plain sums.
  _check_totals_foot(rows, result, column, sign_by_balance=False)
  _check_operating_plug(rows, result, column)
  # A cash flow with no cash rows (a consolidation entity's books, or a
  # tenant before this library version) has nothing to roll forward; the
  # fact-level tie-out already covers it.
  if any(row.period_role is not None for row in rows):
    _check_rollforward_articulates(
      rows, result, column, what="Cash flow", suffix=", end of period"
    )


def _validate_equity_statement(
  rows: list[FactRow], result: ValidationResult, column: _Column
) -> None:
  """Beginning balance + the changes beneath it = ending balance, for each
  roll-forward the statement carries (the parent's capital, and a group's
  noncontrolling interest beside it).

  The changes are the closing row's direct children between the two balance
  rows, equity-effect signed, so they foot as a plain sum; the closing row is
  not their total (the opening is), which is why the subtotal foot check does
  not apply here.
  """
  _check_rollforward_articulates(
    rows, result, column, what="Equity statement", suffix=", ending balance"
  )


def _check_rollforward_articulates(
  rows: list[FactRow],
  result: ValidationResult,
  column: _Column,
  *,
  what: str,
  suffix: str,
) -> None:
  """Beginning balance + the changes between the two balance rows = ending
  balance, for each roll-forward the rows carry (``period_role`` start/end)."""
  _note_check(result, "rollforward_articulates")
  segments: list[tuple[FactRow, FactRow, list[FactRow]]] = []
  opening: FactRow | None = None
  between: list[FactRow] = []
  for row in rows:
    if row.period_role == "start":
      opening, between = row, []
    elif row.period_role == "end" and opening is not None:
      if row.element_qname == opening.element_qname:
        segments.append((opening, row, between))
      opening = None
    elif opening is not None:
      between.append(row)
  if not segments:
    _fail(
      result,
      f"{what} validation inconclusive: no beginning or ending balance row "
      "to roll forward between.",
    )
    return
  for opening, closing, inner in segments:
    changes = sum(
      _value(r, column.index)
      for r in inner
      if r.depth == closing.depth + 1 and not r.is_abstract
    )
    begin = _value(opening, column.index)
    end = _value(closing, column.index)
    diff = abs(begin + changes - end)
    if diff > _TOLERANCE:
      name = closing.element_name.removesuffix(suffix)
      _fail(
        result,
        f"{column.prefix}{name} does not roll forward: beginning balance "
        f"({begin:.2f}) + changes ({changes:.2f}) ≠ ending balance ({end:.2f}), "
        f"difference: {diff:.2f}",
      )


_VALIDATORS: dict[str, _Validator] = {
  "income_statement": _validate_income_statement,
  "balance_sheet": _validate_balance_sheet,
  "cash_flow_statement": _validate_cash_flow,
  "equity_statement": _validate_equity_statement,
}


# ── Shared check helpers ──────────────────────────────────────────────────


def _check_totals_foot(
  rows: list[FactRow],
  result: ValidationResult,
  column: _Column,
  *,
  sign_by_balance: bool,
) -> None:
  """Verify that subtotal rows equal the sum of their children.

  Rows are post-order (children, then their subtotal), so a subtotal's
  direct children are the preceding rows at depth + 1, back to the first row
  at its own depth or shallower.

  ``sign_by_balance`` applies the XBRL calculation-weight rule: a child whose
  balance type differs from its parent's enters at -1 (a contra, interest
  expense under nonoperating income). Unknown balance types enter at +1.

  Subtotals with no presentation children (Gross Profit) sum to zero and are
  skipped; the calc DAG and net-income equation cover them.
  """
  _note_check(result, "totals_foot")

  for idx, subtotal in enumerate(rows):
    if not subtotal.is_subtotal:
      continue
    # A roll-forward's closing row is not the total of the rows above it;
    # the opening is, and ``_check_rollforward_articulates`` checks that.
    if subtotal.period_role is not None:
      continue
    if not any(v is not None for v in subtotal.values):
      continue
    if _unstated_heading(subtotal, column.index):
      continue
    child_sum = _direct_children_sum(rows, idx, column, sign_by_balance=sign_by_balance)

    subtotal_val = _value(subtotal, column.index)
    diff = abs(subtotal_val - child_sum)
    if diff > _TOLERANCE and child_sum != 0.0:
      result.warnings.append(
        f"{column.prefix}Subtotal '{subtotal.element_name}' ({subtotal_val:.2f}) "
        f"does not match sum of children ({child_sum:.2f}), "
        f"difference: {diff:.2f}"
      )


def _direct_children_sum(
  rows: list[FactRow], index: int, column: _Column, *, sign_by_balance: bool
) -> float:
  """Sum the rows directly under ``rows[index]``: post-order, so the preceding
  rows one level deeper, back to the first at its own depth or shallower."""
  parent = rows[index]
  total = 0.0
  for child_index in range(index - 1, -1, -1):
    child = rows[child_index]
    if child.depth <= parent.depth:
      break
    if child.depth == parent.depth + 1:
      # A heading the report does not state stands for the lines under it.
      value = (
        _direct_children_sum(rows, child_index, column, sign_by_balance=sign_by_balance)
        if _unstated_heading(child, column.index)
        else _value(child, column.index)
      )
      total += _child_weight(child, parent, sign_by_balance) * value
  return total


def _summands_beside(
  rows: list[FactRow],
  index: int,
  column: _Column,
  seen: frozenset[str] = frozenset(),
) -> float:
  """What ``rows[index]``'s calculation sums from rows outside the lines
  under it, at the calculation's weights; the lines under it are
  ``_direct_children_sum``'s. A summand the report leaves unstated stands for
  its own lines, under it or beside it."""
  total_row = rows[index]
  if not total_row.summands:
    return 0.0
  under = {id(row) for row in _rows_under(rows, index)}
  by_element = {row.element_id: i for i, row in enumerate(rows)}
  seen = seen | {total_row.element_id}
  total = 0.0
  for element_id, weight in total_row.summands:
    summand_index = by_element.get(element_id)
    if summand_index is None or element_id in seen:
      continue
    summand = rows[summand_index]
    if id(summand) in under or summand.is_abstract:
      continue
    if _unstated_heading(summand, column.index):
      value = _direct_children_sum(
        rows, summand_index, column, sign_by_balance=True
      ) + _summands_beside(rows, summand_index, column, seen)
    else:
      value = _value(summand, column.index)
    total += weight * value
  return total


def _rows_under(rows: list[FactRow], index: int) -> list[FactRow]:
  """Every row under ``rows[index]``, at any depth: post-order, so the
  preceding rows back to the first at its own depth or shallower."""
  parent = rows[index]
  under: list[FactRow] = []
  for child_index in range(index - 1, -1, -1):
    child = rows[child_index]
    if child.depth <= parent.depth:
      break
    under.append(child)
  return under


def _stated_value(rows: list[FactRow], row: FactRow, column: _Column) -> float:
  """``row``'s value in ``column``, or the lines under it where the report
  states them and not the total."""
  if not _unstated_heading(row, column.index):
    return _value(row, column.index)
  index = next(i for i, r in enumerate(rows) if r is row)
  return _direct_children_sum(rows, index, column, sign_by_balance=True)


def _unstated_heading(row: FactRow, col: int) -> bool:
  """A total with no value in column ``col``: a received report that states
  its lines and not the total over them."""
  return (
    row.is_subtotal
    and not row.is_abstract
    and (col >= len(row.values) or row.values[col] is None)
  )


def _child_weight(child: FactRow, subtotal: FactRow, sign_by_balance: bool) -> float:
  if not sign_by_balance:
    return 1.0
  parent = subtotal.balance_type
  kid = child.balance_type
  if parent not in ("credit", "debit") or kid not in ("credit", "debit"):
    return 1.0
  return 1.0 if kid == parent else -1.0


def _check_zero_subtotals(
  rows: list[FactRow], result: ValidationResult, column: _Column
) -> None:
  """Warn about zero-balance subtotal sections."""
  _note_check(result, "zero_subtotals")
  for row in rows:
    if (
      row.is_subtotal
      and row.depth <= 1
      and not _unstated_heading(row, column.index)
      and _value(row, column.index) == 0.0
    ):
      result.warnings.append(
        f"{column.prefix}Section '{row.element_name}' has zero balance"
      )


def _check_comparative_data(
  result: ValidationResult, columns: list[_Column], empty_columns: set[int]
) -> None:
  """Warn if multi-period data has empty columns."""
  _note_check(result, "comparative_data")
  for column in columns[1:]:
    if column.index in empty_columns:
      result.warnings.append(
        f"Period '{column.label}' has no data — column will be empty"
      )


def _check_operating_plug(
  rows: list[FactRow], result: ValidationResult, column: _Column
) -> None:
  """Warn when the operating-CF reconciling plug is large vs operating cash.

  The plug makes the indirect CF foot to actual cash by construction, so it
  silently absorbs misclassified flows too; a plug that dwarfs operating cash
  signals an un-itemized or mis-tagged item. The row may also carry
  tenant-mapped content, so its value only approximates the plug.
  """
  _note_check(result, "operating_plug")
  plug = next((r for r in rows if r.element_qname == _CF_RECONCILING_LEAF_QNAME), None)
  op = next((r for r in rows if r.element_qname == _CF_OPERATING_SUBTOTAL_QNAME), None)
  if plug is None or op is None:
    return
  plug_val = _value(plug, column.index)
  if abs(plug_val) <= _TOLERANCE:
    return
  op_val = _value(op, column.index)
  if abs(op_val) < _TOLERANCE or abs(plug_val) > _CF_PLUG_WARN_RATIO * abs(op_val):
    result.warnings.append(
      f"{column.prefix}Operating cash flow carries a large unattributed "
      f"reconciling adjustment in 'Other operating capital, net' "
      f"({plug_val:.2f} vs operating cash {op_val:.2f}) — likely an "
      f"un-itemized non-cash item (gain/loss on disposal, etc.), a flow "
      f"misclassification, or a flow this statement has no row for; review."
    )
