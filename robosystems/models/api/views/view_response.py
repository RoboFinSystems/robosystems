from pydantic import BaseModel, Field

from robosystems.models.api.views.fact_grid import Dimension


class FactRecord(BaseModel):
  element_id: str = Field(
    ...,
    description=(
      "Element qname (e.g., 'us-gaap:Assets'). A value added from several "
      "standardized rows names them all, joined by ' + '."
    ),
  )
  element_name: str | None = Field(default=None, description="Element local name")
  period_start: str | None = Field(
    default=None,
    description=(
      "Period start date (YYYY-MM-DD); null for instant facts. A duration "
      "fact is identified by (start, end) — two facts for the same element "
      "can share an end date and differ only here (e.g. a quarterly and a "
      "year-to-date figure from the same 10-Q)."
    ),
  )
  period_end: str | None = Field(
    default=None, description="Period end date (YYYY-MM-DD)"
  )
  duration_type: str | None = Field(
    default=None,
    description=(
      "Period duration classification (e.g. 'quarterly', 'nine_months', "
      "'annual'); null for instant facts. Use with period_start to tell "
      "overlapping windows apart."
    ),
  )
  value: float | None = Field(default=None, description="Numeric fact value")
  unit: str | None = Field(default=None, description="Unit of measure (e.g., 'USD')")
  entity_ticker: str | None = Field(
    default=None,
    description="Entity ticker; present only when an entity filter was applied",
  )
  entity_name: str | None = Field(
    default=None,
    description="Entity name; present only when an entity filter was applied",
  )
  presentation: str | None = Field(
    default=None,
    description=(
      "'as_closed' when the value is the one the period's close stamped, kept "
      "as the month closed; null otherwise. A live read of the books "
      "(live-financial-statement) can differ from it once a mapping is "
      "reclassified after the close."
    ),
  )
  stamped_at: str | None = Field(
    default=None,
    description="When the close stamped the value (ISO 8601); set with 'as_closed'.",
  )
  concept: str | None = Field(
    default=None,
    description="The concept this value answers, as `canonical_concepts` asked for it or as the name given there was matched; null for a value asked for by element.",
  )
  source: str | None = Field(
    default=None,
    description=(
      "Shared repositories only. 'standardized' for a value on a standardized "
      "(`rs-gaap`) row, 'filed' for the figure as the company tagged it."
    ),
  )
  rows_added: list[str] | None = Field(
    default=None,
    description="The standardized rows summed into this value, when it is more than one.",
  )
  filed_as: list[str] | None = Field(
    default=None,
    description=(
      "The company's own tags behind a standardized value. Null when they could "
      "not be traced in full, as for a total built from other totals."
    ),
  )
  basis: str | None = Field(
    default=None,
    description="How a standardized value was reached (e.g. 'stated', 'placed', 'derived').",
  )
  check_status: str | None = Field(
    default=None,
    description=(
      "Whether a standardized total agrees with the rows under it (e.g. 'holds'); "
      "null when there was nothing to check."
    ),
  )


class GraphFreshness(BaseModel):
  """Whether a ledger's graph is current with its books.

  A ledger's graph is a projection of its database, rebuilt after writes;
  until a rebuild finishes, graph-backed reads answer from the previous one.
  """

  stale: bool = Field(
    ...,
    description=(
      "True when the books have changed since the graph was last rebuilt, so "
      "this answer can be behind them. A rebuild is queued automatically."
    ),
  )
  stale_since: str | None = Field(
    default=None,
    description="When the graph first fell behind the books (ISO 8601); null when current.",
  )
  stale_reason: str | None = Field(
    default=None,
    description="The latest write that left the graph behind (e.g. 'period_closed').",
  )
  last_materialized_at: str | None = Field(
    default=None, description="When the graph was last rebuilt (ISO 8601)."
  )


class ElementSummary(BaseModel):
  count: int = Field(..., description="Number of facts for this element")
  total: float | None = Field(
    default=None,
    description=(
      "Sum of values across the returned facts. Duration elements only — "
      "a balance summed across periods is not a balance, so instants omit it."
    ),
  )
  average: float | None = Field(
    default=None,
    description=(
      "Mean value across the returned facts. Duration elements only; "
      "omitted for instants."
    ),
  )
  min: float = Field(..., description="Minimum value across the returned facts")
  max: float = Field(..., description="Maximum value across the returned facts")


class ConceptMatch(BaseModel):
  """What a name given in `canonical_concepts` was read as."""

  asked: str = Field(..., description="The name as it was given")
  concept: str = Field(..., description="The concept it was read as")
  match: str = Field(
    ...,
    description=(
      "'alias' when the name is one the concept goes by; 'nearest' when it was "
      "the closest concept by meaning, which is worth checking"
    ),
  )
  similarity: float | None = Field(
    default=None,
    description="How close the name is to the concept, 0 to 1; set with 'nearest'.",
  )


class ViewMetadata(BaseModel):
  view_id: str = Field(..., description="Unique view identifier")
  facts_processed: int = Field(..., description="Number of facts processed")
  construction_time_ms: float = Field(
    ..., description="Time to build view in milliseconds"
  )
  source: str = Field(..., description="Data source type")
  period_start: str | None = Field(default=None, description="Period start date")
  period_end: str | None = Field(default=None, description="Period end date")
  truncated: bool = Field(
    default=False,
    description=(
      "True when more facts matched than `limit` allowed. The returned facts "
      "are the most recent by period; narrow the filters or raise `limit` to "
      "see the rest."
    ),
  )
  elements_not_found: list[str] = Field(
    default_factory=list,
    description=(
      "Requested elements and concepts that no returned fact is on, for any entity or "
      "period asked for. Empty when the result was truncated, since the facts "
      "left out may have been on them."
    ),
  )
  concept_matches: list[ConceptMatch] = Field(
    default_factory=list,
    description=(
      "One entry for each name in `canonical_concepts` that is not a concept's "
      "own: the concept it was read as. Empty when every name was a concept."
    ),
  )
  fiscal_year_note: str | None = Field(
    default=None,
    description=(
      "How `fiscal_year` was read for standardized (`rs-gaap`) elements, when "
      "that can differ from the year the filing gives itself."
    ),
  )
  source_note: str | None = Field(
    default=None,
    description=(
      "Set when a concept's values come from both sources, standardized rows and "
      "the companies' own tags: what to check before comparing them."
    ),
  )
  graph_freshness: GraphFreshness | None = Field(
    default=None,
    description=(
      "On a ledger's graph, whether the graph is current with the books; "
      "null on shared repositories, which are not rebuilt from a ledger."
    ),
  )


class ViewResponse(BaseModel):
  """Flat, deduplicated facts plus the aspects they span.

  No server-side pivot: each fact is returned as its own record so the
  consumer can arrange cells on the full aspect signature. Summing across
  entities, units, or elements that merely share a local name is a
  presentation decision this endpoint refuses to make on the caller's behalf.
  """

  metadata: ViewMetadata = Field(..., description="View metadata")
  dimensions: list[Dimension] = Field(
    default_factory=list, description="Aspects spanned by the returned facts"
  )
  facts: list[FactRecord] = Field(
    default_factory=list, description="Deduplicated fact records"
  )
  summary: dict[str, ElementSummary] | None = Field(
    default=None,
    description=(
      "Per-element aggregates, only when include_summary=true. `total` and "
      "`average` span every returned period, so they are present for "
      "duration elements only — instants omit both (a balance summed across "
      "periods is not a balance). Overlapping duration windows "
      "sharing a period_end (quarter + year-to-date) contribute only the "
      "narrowest window, so a quarter is never double-counted inside its "
      "own YTD figure."
    ),
  )
