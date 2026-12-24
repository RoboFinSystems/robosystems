from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, field_validator

# Payload bounds, shared with the ops-layer query and the MCP tool. A single
# common element spans hundreds of thousands of facts on the SEC repository,
# so an unbounded response is never useful and routinely exceeds an MCP
# caller's token budget.
DEFAULT_FACT_LIMIT = 250
MAX_FACT_LIMIT = 5000
# A name that is not a concept's own id is matched by embedding it, which is
# work done inside the request, so the list and each name are bounded. The
# concept table is smaller than the list bound.
MAX_CONCEPT_NAMES = 100
MAX_CONCEPT_NAME_LENGTH = 100


class ViewAxisConfig(BaseModel):
  """Scoping configuration for one aspect of the fact query.

  Filtering only. Ordering and labelling are presentation concerns and
  belong to the consumer that arranges the facts into a table.
  """

  type: str = Field(..., description="Axis type: 'element', 'period', 'entity'")

  include_null_dimension: bool = Field(
    default=False,
    description="Include facts where this aspect is absent (default: false)",
  )

  selected_members: list[str] | None = Field(
    default=None,
    description="Specific members to include (e.g., ['2024-12-31', '2023-12-31'])",
  )

  @field_validator("type")
  @classmethod
  def validate_axis_type(cls, v: str) -> str:
    allowed = ["element", "period", "entity"]
    if v not in allowed:
      # 'dimension' is deliberately absent: the fact query filters on
      # `has_dimensions = false`, so dimensional facts never reach the
      # response and a dimension axis could only ever be a silent no-op.
      raise ValueError(f"Axis type must be one of {allowed}, got: {v}")
    return v


class ViewConfig(BaseModel):
  rows: list[ViewAxisConfig] = Field(
    default_factory=list, description="Row axis configuration"
  )
  columns: list[ViewAxisConfig] = Field(
    default_factory=list, description="Column axis configuration"
  )


class CreateViewRequest(BaseModel):
  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "elements": ["us-gaap:Assets"],
          "entities": ["NVDA"],
          "form": "10-K",
          "period_type": "annual",
        },
        {
          "canonical_concepts": ["revenue"],
          "entities": ["NVDA", "AMD"],
          "form": "10-K",
          "fiscal_period": "FY",
          "view_config": {
            "columns": [
              {
                "type": "period",
                "selected_members": [
                  "2022-12-31",
                  "2023-12-31",
                  "2024-12-31",
                ],
              }
            ],
          },
        },
        {
          "elements": [
            "us-gaap:Assets",
            "us-gaap:Liabilities",
            "us-gaap:StockholdersEquity",
          ],
          "periods": ["2026-03-31"],
          "period_type": "instant",
          "include_summary": True,
        },
      ]
    }
  )

  elements: list[str] = Field(
    default_factory=list,
    description="Element qnames (e.g., 'us-gaap:Assets'). Can combine with canonical_concepts.",
  )
  canonical_concepts: list[
    Annotated[str, Field(max_length=MAX_CONCEPT_NAME_LENGTH)]
  ] = Field(
    default_factory=list,
    max_length=MAX_CONCEPT_NAMES,
    description=(
      "Plain concept names (e.g., 'revenue', 'net_income'). Each is answered from "
      "the standardized (`rs-gaap`) rows, and from the company's own tags where it "
      "has no standardized value; `source` on each fact says which. A name that is "
      "not a concept's own (`sales`, `capex`) is matched to the closest concept, "
      "and `metadata.concept_matches` says what it was read as; a name that matches "
      "none closely is refused with the closest concepts and the list of names. "
      "Shared repositories only."
    ),
  )
  periods: list[str] = Field(
    default_factory=list,
    description="Period end dates (YYYY-MM-DD format)",
  )
  entity: str | None = Field(
    default=None,
    description="Filter by entity ticker, CIK, or name",
  )
  entities: list[str] = Field(
    default_factory=list,
    description="Filter by multiple entity tickers (e.g., ['NVDA', 'AAPL'])",
  )
  form: str | None = Field(
    default=None,
    description="Filter by SEC filing form type (e.g., '10-K', '10-Q'). A standardized (`rs-gaap`) value is matched by the filing it was read from. Shared repositories only.",
  )
  fiscal_year: int | None = Field(
    default=None,
    description=(
      "Filter by fiscal year (e.g., 2024): the year the filing gives itself. A "
      "standardized (`rs-gaap`) value asked for without `form` uses the calendar "
      "year its fiscal year ends in, which can be one later than the filer's own "
      "name for it when the year ends in January or February. Shared repositories only."
    ),
  )
  fiscal_period: str | None = Field(
    default=None,
    description=(
      "Filter by fiscal period (e.g., 'FY', 'Q1', 'Q2', 'Q3'). Without form, "
      "'Q1TTM' to 'Q4TTM' return the trailing twelve months to that quarter's "
      "end for standardized income statement and cash flow lines, and 'TTM' "
      "returns them at every quarter's end; 'Q4TTM' is the fiscal year. "
      "Shared repositories only."
    ),
  )
  period_type: str | None = Field(
    default=None,
    description=(
      "Filter by period type: 'annual', 'quarterly' (a fiscal quarter: a "
      "duration of 80 to 119 days, so a quarter of sixteen or seventeen weeks "
      "is one; another span of that length is returned with its dates unless "
      "a quarter ends the same day), or 'instant'"
    ),
  )
  include_summary: bool = Field(
    default=False,
    description=(
      "Include summary statistics per element. An element reported in more "
      "than one unit has none."
    ),
  )
  limit: int = Field(
    default=DEFAULT_FACT_LIMIT,
    ge=1,
    le=MAX_FACT_LIMIT,
    description=(
      "Maximum facts to return. Applied after deduplication and sorting, so "
      "truncation keeps the most recent periods. Check `metadata.truncated` "
      "to see whether more facts matched."
    ),
  )
  view_config: ViewConfig = Field(
    default_factory=ViewConfig, description="Aspect scoping configuration"
  )

  @field_validator("period_type")
  @classmethod
  def validate_period_type(cls, v: str | None) -> str | None:
    if v is not None and v not in ("annual", "quarterly", "instant"):
      raise ValueError(
        f"period_type must be 'annual', 'quarterly', or 'instant', got: {v}"
      )
    return v
