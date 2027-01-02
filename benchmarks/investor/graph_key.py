"""A key into a filer style, read from the public SEC graph.

The graph holds every annual and quarterly report standardized into its
filer's style by code. For a keyed filing this reads those rows from a local
copy of the graph (``just sec-dump``) and writes them as the key's lines, in
the names ``fixture.style_block`` gives the style's rows. The face values, the
period and the tolerance are the stand-in key's.

  uv run python -m benchmarks.investor.graph_key HSY
  uv run python -m benchmarks.investor.graph_key --graph data/lbug-dbs/sec.lbdb

A key made this way is the graph's reading, not a person's. Where a careful
read of the filing disagrees with it, the graph is what is wrong, and the fix
belongs in the standardization rules; the key is then read again.
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import date
from pathlib import Path
from typing import Any

from benchmarks.investor.fixture import load_key, style_qname
from robosystems.operations.standardization.styles import load_style

HERE = Path(__file__).parent
GRAPH = HERE.parents[1] / "data" / "lbug-dbs" / "sec.lbdb"
STATEMENTS = ("income", "balance", "cashflow")
KEYED = ("KHC", "MDLZ", "HSY", "GIS")
_ROWS = """
MATCH (ent:Entity {ticker: $ticker})<-[:FACT_HAS_ENTITY]-(f:Fact {has_dimensions: false})
  -[:FACT_HAS_ELEMENT]->(e:Element),
  (f)-[:FACT_HAS_PERIOD]->(p:Period), (fs:FactSet)-[:FACT_SET_CONTAINS_FACT]->(f)
WITH e, f, p, fs
WHERE fs.factset_type = 'standardized' AND e.qname STARTS WITH 'rs-gaap:'
RETURN e.qname, f.value, p.end_date, f.basis, f.check_status, fs.provenance
"""


def graph_rows(connection: Any, ticker: str, accession: str) -> list[dict[str, Any]]:
  """The rows the graph holds for one filing, as that filing states them."""
  wanted = accession.replace("-", "")
  found = connection.execute(_ROWS, {"ticker": ticker})
  rows: list[dict[str, Any]] = []
  while found.has_next():
    row, value, end, basis, check, provenance = found.get_next()
    said = json.loads(provenance or "{}")
    if said.get("scope") != "filing" or said.get("statement") not in STATEMENTS:
      continue
    if str(said.get("filing") or "").replace("-", "") != wanted:
      continue
    rows.append(
      {
        "row": row,
        "value": float(value),
        "period_end": str(end),
        "basis": basis,
        "check": check or None,
        "statement": said["statement"],
        "style": said.get("style"),
      }
    )
  return rows


def style_key(
  key: dict[str, Any], rows: list[dict[str, Any]], graph: Path
) -> tuple[dict[str, Any], list[str]]:
  """The stand-in key with its lines replaced by the graph's rows, and the rows
  the checkout's style no longer has."""
  names = {row["style"] for row in rows}
  if len(names) != 1:
    raise SystemExit(
      f"{key['ticker']}: the graph gives styles {sorted(map(str, names))}"
    )
  name = str(names.pop())
  style = load_style(name)
  lines: list[list[Any]] = []
  checks: dict[str, int] = {}
  dropped: list[str] = []
  for row in sorted(rows, key=lambda r: (r["statement"], r["row"], r["period_end"])):
    if row["row"] not in style.rows.get(row["statement"], ()):
      dropped.append(f"{row['statement']} {row['row']}")
      continue
    qname = style_qname(style, row["statement"], row["row"])
    lines.append([qname, row["period_end"], row["value"]])
    if row["check"]:
      checks[row["check"]] = checks.get(row["check"], 0) + 1
  out = {k: v for k, v in key.items() if k not in ("lines", "mapping", "provenance")}
  out["style"] = name
  out["lines"] = lines
  out["provenance"] = {
    "face": key["provenance"]["face"],
    "lines": (
      f"the public SEC graph's standardized rows for this filing, read "
      f"{time.strftime('%Y-%m-%d')} from a local copy ({graph.name}, written "
      f"{time.strftime('%Y-%m-%d', time.localtime(graph.stat().st_mtime))}); "
      "made by code, reviewed by no one"
    ),
    "framework": f"{style.target.name} {style.target.version}",
    "stated_totals": checks,
  }
  return out, sorted(set(dropped))


_FILER = """
MATCH (ent:Entity {ticker: $ticker})<-[:FACT_HAS_ENTITY]-(f:Fact {has_dimensions: false})
  -[:FACT_HAS_ELEMENT]->(e:Element),
  (f)-[:FACT_HAS_PERIOD]->(p:Period), (fs:FactSet)-[:FACT_SET_CONTAINS_FACT]->(f)
WITH ent, e, f, p, fs
WHERE fs.factset_type = 'standardized'
  AND e.qname = 'rs-gaap:NetCashProvidedByUsedInOperatingActivities'
RETURN ent.name, ent.cik, p.start_date, p.end_date, fs.provenance
"""


def filer(connection: Any, ticker: str) -> dict[str, Any] | None:
  """What a key needs to say of a filer with no stand-in key: its name, and
  its latest annual report in the graph with the year that report covers."""
  found = connection.execute(_FILER, {"ticker": ticker})
  latest: dict[str, Any] | None = None
  while found.has_next():
    name, cik, start, end, provenance = found.get_next()
    said = json.loads(provenance or "{}")
    if said.get("scope") != "filing" or not said.get("filing") or not start:
      continue
    # A year's cash flow: a quarterly report states its year to date.
    if (date.fromisoformat(str(end)) - date.fromisoformat(str(start))).days < 300:
      continue
    if latest is None or str(end) > latest["period_end"]:
      latest = {
        "ticker": ticker,
        "company": name,
        "cik": str(cik),
        "accession": str(said["filing"]),
        "period_start": str(start),
        "period_end": str(end),
        "unit": "USD",
        "tolerance": 500_000,
        "face": [],
        "face_sections": [],
        "provenance": {"face": "not read: a key made from the graph alone"},
      }
  return latest


def main() -> None:
  import ladybug

  ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
  ap.add_argument("tickers", nargs="*", default=list(KEYED))
  ap.add_argument("--graph", type=Path, default=GRAPH)
  ap.add_argument(
    "--out",
    type=Path,
    default=HERE / "keys" / "style",
    help="where the keys go, a folder a style; a filer with no stand-in key "
    "is keyed from the graph alone (its latest annual report, no face values)",
  )
  args = ap.parse_args()
  if not args.graph.is_file():
    raise SystemExit(f"{args.graph} is not there: `just sec-dump` fetches it")
  connection = ladybug.Connection(ladybug.Database(str(args.graph), read_only=True))
  for ticker in [t.upper() for t in args.tickers]:
    held = HERE / "keys" / f"{ticker}.json"
    key = load_key(ticker) if held.is_file() else filer(connection, ticker)
    if key is None:
      print(f"{ticker:5} the graph has no standardized annual report")
      continue
    rows = graph_rows(connection, ticker, key["accession"])
    if not rows:
      print(f"{ticker:5} the graph has no standardized rows for {key['accession']}")
      continue
    made, dropped = style_key(key, rows, args.graph)
    folder = args.out / made["style"]
    folder.mkdir(parents=True, exist_ok=True)
    (folder / f"{ticker}.json").write_text(json.dumps(made, indent=1) + "\n")
    year = sum(1 for _, end, _ in made["lines"] if end == key["period_end"])
    print(
      f"{ticker:5} {made['style']}: {len(made['lines'])} lines, {year} for the "
      f"year to {key['period_end']}, stated totals {made['provenance']['stated_totals']}"
      + (f", {len(dropped)} rows the style no longer has: {dropped}" if dropped else "")
    )


if __name__ == "__main__":
  main()
