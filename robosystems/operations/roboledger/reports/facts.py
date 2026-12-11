"""The fact grid's data shapes, and the small pure rules over them."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date


@dataclass
class ReportFact:
  """A discrete financial data point — structure-agnostic."""

  element_id: str
  element_qname: str
  element_name: str
  classification: str | None
  balance_type: str
  value: float  # natural-sign dollars
  period_start: date
  period_end: date
  period_type: str  # "duration" or "instant"
  # Detail fact already absorbed into a synthesized parent (e.g. PP&E Gross
  # + Accumulated Depreciation -> PPE Net). Kept for the CF derivation but
  # excluded from rendering so it doesn't double-count in an ancestor.
  audit_only: bool = False
  # The portion of ``value`` the RE/NI close may count. An account mapped to
  # N concepts yields N facts; only its primary target carries the close
  # contribution (others 0) so each posting counts once in net income.
  # ``None`` means "same as value".
  close_value: float | None = None
  # Natural-sign value per mapped source account, for a mapped balance fact;
  # None for derived facts.
  source_values: dict[str, float] | None = None
  # Each entity's contribution per source account, when the fact sums several
  # entities' pivots (a consolidated fact); None means ``source_values`` is
  # the fact's own entity's.
  source_shares: dict[tuple[str, str], float] | None = None
  # How the value was made — "pivot", "rollup" or "derived" — and what the
  # construction knew: a rollup's rule and children, a derivation's
  # computations, formula, source concepts and the amounts that make up the
  # value. None is unknown, and is stamped as nothing.
  origin: str | None = None
  derivation: dict | None = None


@dataclass
class PeriodSpec:
  """A reporting period column specification."""

  start: date
  end: date
  label: str


def column_starts(
  period_start: date | None, period_end: date, periods: list[PeriodSpec]
) -> list[date]:
  """The starts a stored fact reads under. A report the ledger writes stores
  a balance on its column's window; a received file states it on its date
  alone, and it belongs to every column ending that day, else to the day
  itself (an opening balance before every column)."""
  if period_start is not None:
    return [period_start]
  return [p.start for p in periods if p.end == period_end] or [period_end]


@dataclass
class ReportFacts:
  """All facts generated for a report."""

  facts: list[ReportFact]
  periods: list[PeriodSpec]
  unmapped_count: int
  taxonomy_id: str
  mapping_id: str
  # Findings made while generating (a flow no row presents); reported with
  # the rendered statement's validation, never failures.
  warnings: list[str] = field(default_factory=list)


def _mark_derived(
  fact: ReportFact,
  computation: str,
  *,
  amount: float | None = None,
  formula: str | None = None,
  source_concepts: tuple[str, ...] | list[str] = (),
) -> None:
  """Record that ``computation`` produced this fact, or is about to add
  ``amount`` into it: call before the addition, so the value the fact
  already had — pivoted, rolled up or derived — is kept as its own part and
  the parts always sum to the value."""
  derivation = dict(fact.derivation or {})
  computations = list(derivation.get("computations", []))
  if amount is not None:
    amounts = dict(derivation.get("amounts", {}))
    if not amounts and fact.origin is not None:
      amounts[_part_name(fact)] = fact.value
    amounts[computation] = amounts.get(computation, 0.0) + amount
    derivation["amounts"] = amounts
  if computation not in computations:
    computations.append(computation)
  derivation["computations"] = computations
  if formula:
    derivation["formula"] = formula
  if source_concepts:
    derivation["source_concepts"] = sorted(
      set(derivation.get("source_concepts", [])) | set(source_concepts)
    )
  fact.origin = "derived"
  fact.derivation = derivation


def _part_name(fact: ReportFact) -> str:
  """The name a fact's value goes under in ``amounts`` when something is
  added into it: ``pivot``, ``rollup:<rule>``, or what derived it."""
  derivation = fact.derivation or {}
  if fact.origin == "pivot":
    return "pivot"
  if fact.origin == "rollup":
    return f"rollup:{derivation.get('rule', 'calculation')}"
  return "+".join(derivation.get("computations", [])) or "derived"


@dataclass
class FactRow:
  """One line in a rendered financial statement."""

  element_id: str
  element_qname: str
  element_name: str
  classification: str | None
  balance_type: str
  values: list[float | None]  # one per period column
  is_subtotal: bool = False
  is_abstract: bool = False
  depth: int = 0
  # The row's place in the Style's full presentation order — post-order over
  # every node, populated or not — so two grids of one Style merge by it even
  # when one of them kept none of the rows in between.
  position: float = 0.0
  # On a roll-forward, ``start`` / ``end`` mark the balance it opens and closes
  # on: one concept on two rows (XBRL's periodStart / periodEnd labels).
  period_role: str | None = None
  # The calculation that totals this row, as (summand element_id, weight):
  # a total's lines may sit beside it and not under it.
  summands: tuple[tuple[str, float], ...] = ()


@dataclass
class FactGrid:
  """Rendered financial statement — facts viewed through a structure."""

  structure_id: str
  structure_name: str
  block_type: str
  periods: list[PeriodSpec]
  rows: list[FactRow] = field(default_factory=list)
  unmapped_count: int = 0
  warnings: list[str] = field(default_factory=list)


@dataclass
class _Balance:
  """Aggregated balance for a reporting element."""

  element_id: str
  qname: str
  name: str
  classification: str | None
  balance_type: str
  total_debits: float
  total_credits: float
  net_balance: float
  # The portion of ``net_balance`` from sources for which this target is
  # the close-primary mapping (see ``ReportFact.close_value``).
  close_net_balance: float | None = None
  # The reporting element's XBRL periodType; None falls back to inference.
  period_type: str | None = None
  # debit - credit per source account.
  by_source: dict[str, float] = field(default_factory=dict)


@dataclass
class _HierarchyNode:
  """Node in the reporting structure tree."""

  element_id: str
  qname: str
  name: str
  classification: str
  balance_type: str
  is_abstract: bool
  depth: int
  children: list[_HierarchyNode] = field(default_factory=list)
  # Money loses its float noise; a per-share amount or a ratio is untouched.
  is_monetary: bool = True


def _facts_to_balance_dict(
  facts: list[ReportFact],
  period_start: date,
  period_end: date,
) -> dict[str, _Balance]:
  """One period's facts as balances, summed per element_id.

  Values are already natural-signed; ``balance_type="debit"`` makes
  ``_natural_sign`` pass them through unchanged.
  """
  balances: dict[str, _Balance] = {}
  for fact in facts:
    if fact.period_start != period_start or fact.period_end != period_end:
      continue
    existing = balances.get(fact.element_id)
    if existing is None:
      balances[fact.element_id] = _Balance(
        element_id=fact.element_id,
        qname=fact.element_qname,
        name=fact.element_name,
        classification=fact.classification,
        balance_type="debit",  # natural sign already applied
        total_debits=0.0,
        total_credits=0.0,
        net_balance=fact.value,  # already natural-sign
      )
    else:
      existing.net_balance += fact.value
  return balances


# Equity-reducing flows (dividends, distributions, buybacks): own lines on
# SE / CF, but cumulatively they net out of RE on the BS. They carry no
# 'equity' classification trait, so they're detected by qname.
_EQUITY_FLOW_REDUCER_QNAMES: frozenset[str] = frozenset(
  {
    "rs-gaap:PaymentsOfDividends",
    "rs-gaap:PaymentsOfDividendsCommonStock",
    "rs-gaap:PaymentsOfDividendsPreferredStockAndPreferenceStock",
    "rs-gaap:PaymentsForRepurchaseOfCommonStock",
    "rs-gaap:PaymentsForRepurchaseOfEquity",
    "rs-gaap:PaymentsForRepurchaseOfPreferredStockAndPreferenceStock",
    "rs-gaap:DistributionsMade",
    "rs-gaap:DistributionsMadeToLimitedLiabilityCompanyLlcMember",
  }
)


def _is_equity_flow_reducer(qname: str | None) -> bool:
  return qname in _EQUITY_FLOW_REDUCER_QNAMES


def _infer_classification(qname: str | None, balance_type: str | None) -> str | None:
  """Classification from qname + balance_type for elements lacking SFAC 6 traits.

  Without it the close can't compute net income and the BS doesn't balance.
  Only used when the trait join returned NULL.
  """
  if not qname:
    return None
  qn = qname.lower()
  bt = (balance_type or "").lower()

  if bt == "credit" and any(t in qn for t in ("revenue", "sales")):
    return "revenue"
  if bt == "debit" and any(
    t in qn for t in ("expense", "cost", "loss", "depreciation", "amortization")
  ):
    return "expense"
  # Equity before liability.
  if bt == "credit" and any(
    t in qn for t in ("equity", "capital", "retainedearnings", "stockholder")
  ):
    return "equity"
  if bt == "debit" and "asset" in qn:
    return "asset"
  if bt == "credit" and "liabilit" in qn:
    return "liability"

  # qname-only fallback for rollup elements whose balance_type doesn't match
  # what they aggregate (e.g. fac:LiabilitiesRollUp is ``debit``).
  if "liabilit" in qn and ("equity" in qn or "stockholder" in qn or "capital" in qn):
    return None  # combined L+E rollup — not a pure classification
  if any(t in qn for t in ("equity", "capital", "retainedearnings", "stockholder")):
    return "equity"
  if "liabilit" in qn:
    return "liability"
  if "asset" in qn:
    return "asset"
  if any(t in qn for t in ("revenue", "sales")):
    return "revenue"
  if any(t in qn for t in ("expense", "cost", "loss")):
    return "expense"
  return None


_INSTANT_CLASSIFICATIONS = frozenset(
  {
    "asset",
    "liability",
    "equity",
    "contraAsset",
    "contraLiability",
    "contraEquity",
    "temporaryEquity",
  }
)


def _infer_period_type(classification: str | None) -> str:
  """Fallback only; the element's own ``period_type`` wins when it has one."""
  return "instant" if classification in _INSTANT_CLASSIFICATIONS else "duration"


def _natural_sign(net_balance: float, balance_type: str) -> float:
  """Debits - credits to natural sign: credit-normal balances flip."""
  if balance_type == "credit":
    # A zero balance has no sign: ``-(0.0)`` is ``-0.0``, which compares
    # equal to zero but formats as "-$0.00" on a statement.
    return -net_balance if net_balance else 0.0
  return net_balance


def _unsigned_zero(value: float | None) -> float | None:
  """Normalize ``-0.0`` so no upstream sign flip renders "-$0.00"."""
  return 0.0 if value == 0.0 else value


def to_cents_precision(value: float) -> float:
  """A dollar amount rounded to cents — the ledger's own precision — so the
  float noise of summing dollars (0.1 + 0.2) never reaches a reader."""
  rounded = round(value, 2)
  return 0.0 if rounded == 0.0 else rounded


def without_float_noise(value: float) -> float:
  """A dollar amount with the float noise of summing dollars removed
  (0.1 + 0.2 reads 0.3, never 0.30000000000000004), and nothing more: a
  forecast's sub-cent amounts are kept, so rows derived from one another
  still agree. Rounding each row to the cent on its own would break that:
  equity's move and net income can round a cent apart."""
  rounded = round(value, 6)
  return 0.0 if rounded == 0.0 else rounded


def is_money_element(item_type: str | None, is_monetary: bool | None) -> bool:
  """Whether an element's values are money: its ``item_type`` when it has
  one, else its ``is_monetary`` flag. An element with neither counts as
  money, as the stored column's default does."""
  if item_type is not None:
    return item_type == "monetary"
  return True if is_monetary is None else is_monetary
