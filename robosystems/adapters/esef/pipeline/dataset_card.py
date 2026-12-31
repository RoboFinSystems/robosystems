"""ESEF dataset card: snapshot statistics and the Hugging Face README."""

from collections import Counter
from pathlib import Path
from typing import Any

from robosystems.adapters.sec.pipeline.dataset_card import (
  Query,
  count_nodes,
  fill_card,
)

from .configs import ESEF_START_YEAR

CARD_TEMPLATE_PATH = Path(__file__).with_name("dataset_card.md")

COUNTRIES = {
  "AT": "Austria",
  "BE": "Belgium",
  "BG": "Bulgaria",
  "CY": "Cyprus",
  "CZ": "Czechia",
  "DE": "Germany",
  "DK": "Denmark",
  "EE": "Estonia",
  "ES": "Spain",
  "FI": "Finland",
  "FR": "France",
  "GB": "United Kingdom",
  "GR": "Greece",
  "HR": "Croatia",
  "HU": "Hungary",
  "IE": "Ireland",
  "IS": "Iceland",
  "IT": "Italy",
  "LI": "Liechtenstein",
  "LT": "Lithuania",
  "LU": "Luxembourg",
  "LV": "Latvia",
  "MT": "Malta",
  "NL": "Netherlands",
  "NO": "Norway",
  "PL": "Poland",
  "PT": "Portugal",
  "RO": "Romania",
  "SE": "Sweden",
  "SI": "Slovenia",
  "SK": "Slovakia",
}

# The first period end the mandate covers is the year before the index opened.
FIRST_PERIOD_YEAR = ESEF_START_YEAR - 1


def country_of(fxo_id: str) -> str:
  """The country in an index id, ``<LEI>-<period end>-ESEF-<country>-<n>``."""
  parts = fxo_id.split("-")
  return parts[-2] if len(parts) > 2 else ""


def capture_snapshot_stats(query: Query) -> dict[str, Any]:
  """Count what the ESEF graph holds, for the dataset card."""
  node_counts, relationship_types = count_nodes(query)
  reports = query(
    "MATCH (e:Entity)-[:ENTITY_HAS_REPORT]->(r:Report) "
    "RETURN e.identifier AS company, r.accession_number AS id, "
    "r.report_date AS period_end, r.filing_date AS listed"
  )
  per_period = Counter((r["company"], str(r["period_end"])[:10]) for r in reports)
  unprefixed = query(
    "MATCH (r:Report)-[:REPORT_HAS_FACT]->(:Fact)-[:FACT_HAS_ELEMENT]->(e:Element) "
    "WHERE NOT contains(e.qname, ':') RETURN count(DISTINCT r) AS n"
  )
  return {
    "companies": node_counts.get("Entity", 0),
    "reports": node_counts.get("Report", 0),
    "facts": node_counts.get("Fact", 0),
    "countries": dict(Counter(country_of(r["id"]) for r in reports)),
    "period_years": dict(Counter(str(r["period_end"])[:4] for r in reports)),
    "company_periods": len(per_period),
    "company_periods_repeated": sum(n > 1 for n in per_period.values()),
    "unprefixed_reports": int(unprefixed[0]["n"]) if unprefixed else 0,
    "listed_through": max((str(r["listed"])[:10] for r in reports), default=""),
    "node_counts": node_counts,
    "nodes": sum(node_counts.values()),
    "node_types": len(node_counts),
    "relationship_types": relationship_types,
  }


def _country_table(countries: dict[str, int]) -> str:
  ranked = sorted(countries.items(), key=lambda item: (-item[1], item[0]))
  rows = [f"| {COUNTRIES.get(code, code)} | {count:,} |" for code, count in ranked]
  return "\n".join(["| Country | Reports |", "|---|---:|", *rows])


def _absent_countries(countries: dict[str, int]) -> str:
  names = sorted(name for code, name in COUNTRIES.items() if not countries.get(code))
  return ", ".join(names) or "none"


def _years_line(years: dict[str, int], last_year: int) -> str:
  """Reports by year of period end. A year no report can have is a filer's
  typing error, and is counted apart."""
  usual = {
    year: count
    for year, count in years.items()
    if year.isdigit() and FIRST_PERIOD_YEAR <= int(year) <= last_year
  }
  line = " · ".join(f"{year}: {count:,}" for year, count in sorted(usual.items()))
  other = sum(years.values()) - sum(usual.values())
  return f"{line} · other years: {other:,}" if other else line


def render_dataset_card(snapshot: dict[str, Any]) -> str:
  """Render the ESEF dataset's Hugging Face README for one snapshot."""
  stats = snapshot["stats"]
  return fill_card(
    CARD_TEMPLATE_PATH,
    snapshot,
    {
      "companies": f"{stats['companies']:,}",
      "reports": f"{stats['reports']:,}",
      "facts": f"{stats['facts']:,}",
      "facts_millions": f"{stats['facts'] / 1_000_000:.1f}",
      "country_count": str(len(stats["countries"])),
      "country_table": _country_table(stats["countries"]),
      "absent_countries": _absent_countries(stats["countries"]),
      "years_line": _years_line(stats["period_years"], snapshot["snapshot_at"].year),
      "company_periods": f"{stats['company_periods']:,}",
      "company_periods_repeated": f"{stats['company_periods_repeated']:,}",
      "unprefixed_reports": f"{stats['unprefixed_reports']:,}",
      "listed_through": stats["listed_through"],
      "nodes_millions": f"{stats['nodes'] / 1_000_000:.1f}",
      "node_types": str(stats["node_types"]),
      "relationship_types": str(stats["relationship_types"]),
    },
  )
