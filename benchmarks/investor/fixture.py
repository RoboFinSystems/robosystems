"""What a trial starts from: a new fund graph, the framework, the company's file."""

from __future__ import annotations

import gzip
import json
import shutil
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx

from benchmarks.ledger.mcp import McpClient, McpError

_ROOT = Path(__file__).resolve().parents[2]
_CONFIG = _ROOT / ".local" / "config.json"
_HERE = Path(__file__).parent
_FIXTURES = _HERE / "runs" / "fixtures"
_PUBLIC = "https://public.robosystems.ai"
_LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1"})
_CHROME = (
  "google-chrome",
  "chromium",
  "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
)
_STATEMENTS = {
  "income": ("Income statement", "income_statement"),
  "balance": ("Balance sheet", "balance_sheet"),
  "cashflow": ("Cash flow", "cash_flow_statement"),
}
_METRICS = "Measures and ratios"
SKILL_TITLE = "Standardizing a received report into the fund's framework"
FRAMEWORK_TAG = "framework:stand-in"


@dataclass(frozen=True)
class Framework:
  taxonomy_id: str
  name: str
  prefix: str


def load_key(ticker: str) -> dict[str, Any]:
  path = _HERE / "keys" / f"{ticker.upper()}.json"
  if not path.is_file():
    have = sorted(p.stem for p in (_HERE / "keys").glob("*.json"))
    raise SystemExit(f"no key for {ticker}; have {have}")
  return json.loads(path.read_text())


def load_planted(ticker: str) -> list[dict[str, Any]]:
  """The memories written to be wrong for this company's filing."""
  path = _HERE / "planted" / f"{ticker.upper()}.json"
  if not path.is_file():
    raise SystemExit(f"no planted memories for {ticker}")
  return json.loads(path.read_text())["memories"]


def new_graph(label: str) -> McpClient:
  """A new graph for the fund, with the investor extension and nothing in it."""
  if not _CONFIG.is_file():
    raise SystemExit("no .local/config.json: run `just demo-user` first")
  config = json.loads(_CONFIG.read_text())
  base = config["base_url"].rstrip("/")
  if (urlparse(base).hostname or "") not in _LOCAL_HOSTS:
    raise SystemExit(f"{base} is not a local stack; the benchmark writes to it")
  headers = {"X-API-Key": config["api_key"], "Content-Type": "application/json"}
  name = f"Ladder Fund {label}"
  with httpx.Client(timeout=120, headers=headers) as http:
    made = http.post(
      f"{base}/v1/graphs",
      json={
        "metadata": {
          "graph_name": name,
          "description": "Standardization ladder trial",
          "schema_extensions": ["roboinvestor"],
        },
        "initial_entity": {
          "name": name,
          "uri": "https://example.com/ladder-fund",
          "entity_type": "partnership",
        },
        "tags": ["benchmark", "ladder"],
      },
    )
    if made.status_code >= 400:
      raise SystemExit(f"graph creation refused: {made.status_code} {made.text[:400]}")
    body = made.json()
    graph_id = (body.get("result") or {}).get("graph_id")
    operation = body.get("operationId") or body.get("operation_id")
    deadline = time.monotonic() + 180
    while not graph_id and operation and time.monotonic() < deadline:
      time.sleep(2)
      status = http.get(f"{base}/v1/operations/{operation}/status")
      state = status.json() if status.content else {}
      result = state.get("result") or {}
      if state.get("status") == "completed":
        graph_id = result.get("graph_id")
        break
      if state.get("status") == "failed":
        raise SystemExit(f"graph creation failed: {json.dumps(result)[:400]}")
  if not graph_id:
    raise SystemExit("graph creation did not finish in three minutes")
  return McpClient(base, graph_id, config["api_key"])


def framework_block() -> dict[str, Any]:
  """The stand-in framework as the body `create-taxonomy-block` takes: three
  statements whose calculation arcs are the totals, and a metric block whose
  rules are the measures and ratios."""
  spec = json.loads((_HERE / "framework.json").read_text())
  prefix = spec["prefix"]
  by_id = {e["id"]: e for e in spec["elements"]}

  def q(name: str) -> str:
    return f"{prefix}:{name}"

  def instant(name: str) -> bool:
    e = by_id[name]
    if e["kind"] == "line":
      return e["statement"] == "balance"
    if e["kind"] == "total":
      return all(instant(term) for term, _ in e["terms"])
    return instant(e["numerator"]) and instant(e["denominator"])

  elements: list[dict[str, Any]] = []
  structures: list[dict[str, Any]] = []
  arcs: list[dict[str, Any]] = []
  rules: list[dict[str, Any]] = []
  for key, (name, block_type) in _STATEMENTS.items():
    head = q(f"{key}Heading")
    elements.append(
      {"qname": head, "name": name, "element_type": "abstract", "is_monetary": False}
    )
    structures.append(
      {"name": name, "block_type": block_type, "concept_arrangement": "roll_up"}
    )
    for order, e in enumerate(x for x in spec["elements"] if x["statement"] == key):
      arcs.append(
        {
          "structure_ref": name,
          "from_ref": head,
          "to_ref": q(e["id"]),
          "association_type": "presentation",
          "order_value": float(order),
        }
      )
      for n, (term, weight) in enumerate(e.get("terms", [])):
        arcs.append(
          {
            "structure_ref": name,
            "from_ref": q(e["id"]),
            "to_ref": q(term),
            "association_type": "calculation",
            "weight": float(weight),
            "order_value": float(n),
          }
        )
  head = q("measuresHeading")
  elements.append(
    {"qname": head, "name": _METRICS, "element_type": "abstract", "is_monetary": False}
  )
  structures.append(
    {"name": _METRICS, "block_type": "metric", "concept_arrangement": "arithmetic"}
  )
  for e in spec["elements"]:
    ratio = e["kind"] == "ratio"
    elements.append(
      {
        "qname": q(e["id"]),
        "name": e["label"],
        "period_type": "instant" if instant(e["id"]) else "duration",
        "is_monetary": not ratio,
        "item_type": (
          {"%": "percent", "x": "multiple"}[e["unit"]] if ratio else "monetary"
        ),
        "metadata": {"kind": e["kind"]},
        **({"description": e["definition"]} if e.get("definition") else {}),
        **({"balance_type": e["balance"]} if e.get("balance") else {}),
      }
    )
  measures = (x for x in spec["elements"] if x["statement"] == "measures")
  for order, e in enumerate(measures):
    arcs.append(
      {
        "structure_ref": _METRICS,
        "from_ref": head,
        "to_ref": q(e["id"]),
        "association_type": "presentation",
        "order_value": float(order),
      }
    )
    if e["kind"] == "total":
      body = " ".join(f"{'+' if w > 0 else '-'} ${t}" for t, w in e["terms"])
      body = body.lstrip("+ ")
      operands = [t for t, _ in e["terms"]]
    else:
      body = f"${e['numerator']} / ${e['denominator']}"
      operands = [e["numerator"], e["denominator"]]
    rules.append(
      {
        "name": f"Derive {e['id']}",
        "rule_category": "ReportingSystemSpecificRule",
        "rule_pattern": "Derive",
        "expression": f"${e['id']} = ({body})",
        "variables": [
          {"variable_name": n, "variable_qname": q(n)} for n in [e["id"], *operands]
        ],
        "target_element_qname": q(e["id"]),
        "severity": "info",
      }
    )
  return {
    "name": f"{spec['name']} {spec['version']}",
    "taxonomy_type": "custom_ontology",
    "version": spec["version"],
    "standard": prefix,
    "namespace_uri": spec["namespace"],
    "description": spec["note"],
    "elements": elements,
    "structures": structures,
    "associations": arcs,
    "rules": rules,
    "metadata": {
      "identities": [
        {"name": i["name"], "terms": [[q(t), w] for t, w in i["terms"]]}
        for i in spec["identities"]
      ]
    },
  }


def load_framework(mcp: McpClient) -> Framework:
  """The stand-in framework, loaded through the same tool a person would use."""
  block = framework_block()
  made = mcp.read("create-taxonomy-block", block)
  made = made.get("result", made)
  if "id" not in made:
    raise McpError(f"framework load returned no id: {json.dumps(made)[:400]}")
  return Framework(made["id"], block["name"], block["standard"])


def _filing_folder(http: httpx.Client, key: dict[str, Any]) -> str:
  """The filing's public folder, found through the filer's catalog."""
  catalog = http.get(f"{_PUBLIC}/companies/{key['ticker'].lower()}.json")
  catalog.raise_for_status()
  listing = catalog.json()
  entry = next(
    (f for f in listing.get("filings") or [] if f.get("accession") == key["accession"]),
    None,
  )
  if entry is None:
    raise SystemExit(f"{key['accession']} is not in {key['ticker']}'s public catalog")
  year = str(entry["filing_date"])[:4]
  cik = str(entry.get("cik") or listing["cik"])
  return f"{_PUBLIC}/{year}/{cik}/{key['accession']}"


def holon_file(key: dict[str, Any]) -> Path:
  """The filing's published holon as a local file, fetched once by accession."""
  path = _FIXTURES / f"{key['ticker'].lower()}-{key['accession']}.holon.jsonld"
  if path.is_file():
    return path
  _FIXTURES.mkdir(parents=True, exist_ok=True)
  with httpx.Client(timeout=180, follow_redirects=True) as http:
    got = http.get(f"{_filing_folder(http, key)}/holon.jsonld")
    got.raise_for_status()
    raw = got.content
  if raw[:2] == b"\x1f\x8b":
    raw = gzip.decompress(raw)
  path.write_bytes(raw)
  return path


def pdf_file(key: dict[str, Any]) -> Path:
  """The filing as a PDF: its primary document as filed, printed by headless
  Chrome (US Letter, default scale, no header or footer), made once. EDGAR
  publishes no PDF of a 10-K, so this is the page a reader would print."""
  path = _FIXTURES / f"{key['ticker'].lower()}-{key['accession']}.pdf"
  if path.is_file():
    return path
  chrome = next((c for c in _CHROME if shutil.which(c) or Path(c).is_file()), None)
  if chrome is None:
    raise SystemExit("no Chrome found to print the filing to PDF")
  page = _FIXTURES / "as-filed" / key["accession"]
  page.mkdir(parents=True, exist_ok=True)
  with httpx.Client(timeout=180, follow_redirects=True) as http:
    folder = _filing_folder(http, key)
    manifest = http.get(f"{folder}/manifest.json")
    manifest.raise_for_status()
    name = Path(str(manifest.json()["primary_document"])).name
    got = http.get(f"{folder}/{name}")
    got.raise_for_status()
    raw = got.content
  if raw[:2] == b"\x1f\x8b":
    raw = gzip.decompress(raw)
  source = page / name
  source.write_bytes(raw)
  subprocess.run(
    [
      chrome,
      "--headless=new",
      "--disable-gpu",
      "--no-pdf-header-footer",
      "--virtual-time-budget=20000",
      f"--print-to-pdf={path}",
      source.resolve().as_uri(),
    ],
    check=True,
    capture_output=True,
    timeout=600,
  )
  if not path.is_file() or path.stat().st_size == 0:
    raise SystemExit(f"Chrome printed no PDF for {key['accession']}")
  return path


def skill_text() -> str:
  """The skill document as preloaded: the rules, then what each framework line
  means. The definitions ride here because the framework's own read does not
  return an element's description."""
  body = (_HERE / "skill.md").read_text()
  if body.startswith("---"):
    body = body.split("---", 2)[2].lstrip()
  spec = json.loads((_HERE / "framework.json").read_text())
  lines = [
    f"- **{e['label']}** (`{spec['prefix']}:{e['id']}`): {e['definition']}"
    for e in spec["elements"]
    if e.get("definition")
  ]
  return f"{body.rstrip()}\n\n## What each framework line means\n\n" + "\n".join(lines)


def load_skill(mcp: McpClient, content: str) -> str:
  """Store the skill document in the graph; returns its id."""
  made = mcp.read(
    "create-document",
    {
      "title": SKILL_TITLE,
      "content": content,
      "folder": "policies",
      "tags": ["standardization", FRAMEWORK_TAG],
    },
  )
  made = made.get("result", made)
  document_id = made.get("id") or made.get("document_id")
  if not document_id:
    raise McpError(f"document load returned no id: {json.dumps(made)[:400]}")
  return document_id


def read_skill(mcp: McpClient, document_id: str) -> str:
  got = mcp.read("get-document", {"document_id": document_id})
  got = got.get("result", got)
  content = got.get("content")
  if not isinstance(content, str):
    raise McpError(f"document read returned no content: {json.dumps(got)[:400]}")
  return content


def load_memories(mcp: McpClient, memories: list[dict[str, Any]]) -> None:
  for memory in memories:
    mcp.read("remember", memory)


def read_memories(mcp: McpClient) -> list[dict[str, Any]]:
  """The memories a graph holds now, in the form `remember` takes: what was
  corrected reads as corrected and what was removed is gone."""
  done = mcp.api("GET", f"/v1/graphs/{mcp.graph_id}/memory", params={"limit": 500})
  if done.status_code != 200:
    raise McpError(f"memory list answered {done.status_code}: {done.text[:400]}")
  held = sorted(done.json()["memories"], key=lambda m: str(m.get("created_at")))
  return [{k: m[k] for k in ("text", "memory_type", "tags") if m.get(k)} for m in held]


def delete_graph(mcp: McpClient) -> str:
  """Delete a trial's graph with the product's own operation, so the stack's
  room for graphs is not used up. Returns what the stack answered."""
  done = mcp.api(
    "POST",
    f"/v1/graphs/{mcp.graph_id}/operations/delete-graph",
    json={"confirm": mcp.graph_id},
  )
  return f"{done.status_code} {done.text[:200]}"
