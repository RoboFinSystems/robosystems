"""The platform, as an outside caller reaches it: operations and reads over HTTP.

Every write below is a public operation, the same one an MCP tool or the app
calls. Nothing here touches a database.
"""

from __future__ import annotations

import contextlib
import io
import json
import time
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx

from examples._common.config import (
  CONFIG_PATH,
  cached_graph_id,
  now_timestamp,
  require_api_key,
  require_config,
  save_graph_id,
)

SLOT = "standardization_demo"
FUND_NAME = "Standardization Demo Fund"
_LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1"})


class ApiError(RuntimeError):
  """An operation the platform refused, with what it said."""

  def __init__(self, what: str, status: int, body: Any) -> None:
    self.status = status
    self.body = body
    super().__init__(f"{what} refused ({status}): {json.dumps(body)[:2000]}")


class Api:
  def __init__(self) -> None:
    cfg = require_config()
    self.base = cfg.get("base_url", "http://localhost:8000").rstrip("/")
    if (urlparse(self.base).hostname or "") not in _LOCAL_HOSTS:
      raise SystemExit(f"{self.base} is not a local stack; this example writes to it.")
    self.key = require_api_key(cfg)
    self.cfg = cfg
    self.http = httpx.Client(
      timeout=600, headers={"X-API-Key": self.key, "Content-Type": "application/json"}
    )

  def sdk_config(self) -> dict[str, str]:
    return {"base_url": self.base, "token": self.key}

  def _result(self, what: str, response: httpx.Response) -> dict[str, Any]:
    body = response.json() if response.content else {}
    if response.status_code >= 400 or "result" not in body:
      raise ApiError(what, response.status_code, body)
    return body["result"]

  def investor(self, graph: str, name: str, body: dict[str, Any]) -> dict[str, Any]:
    url = f"{self.base}/extensions/roboinvestor/{graph}/operations/{name}"
    return self._result(name, self.http.post(url, json=body))

  def taxonomy(self, graph: str, name: str, body: dict[str, Any]) -> dict[str, Any]:
    """The taxonomy-block operations sit at the `roboledger` address and admit
    a graph that carries `roboinvestor` alone."""
    url = f"{self.base}/extensions/roboledger/{graph}/operations/{name}"
    return self._result(name, self.http.post(url, json=body))

  def graph_op(self, graph: str, name: str, body: dict[str, Any]) -> dict[str, Any]:
    url = f"{self.base}/v1/graphs/{graph}/operations/{name}"
    return self._result(name, self.http.post(url, json=body))

  def graphql(self, graph: str, query: str) -> dict[str, Any]:
    response = self.http.post(
      f"{self.base}/extensions/{graph}/graphql", json={"query": query}
    )
    body = response.json() if response.content else {}
    if response.status_code >= 400 or body.get("errors"):
      raise ApiError("graphql", response.status_code, body.get("errors") or body)
    return body["data"]

  # -- the fund's graph ----------------------------------------------------

  def fund_graph(self, *, new: bool = False) -> tuple[str, bool]:
    """The fund's graph: `roboinvestor` alone, no ledger. Reused between runs.
    Returns its id and whether this call created it."""
    graph = None if new else cached_graph_id(self.cfg, SLOT)
    if graph:
      if self.http.get(f"{self.base}/v1/graphs/{graph}/health").status_code < 400:
        return graph, False
    made = self.http.post(
      f"{self.base}/v1/graphs",
      json={
        "metadata": {
          "graph_name": FUND_NAME,
          "description": "Reports from documents, standardized into the fund's framework",
          "schema_extensions": ["roboinvestor"],
        },
        "initial_entity": {
          "name": FUND_NAME,
          "uri": "https://example.com/standardization-demo-fund",
          "entity_type": "partnership",
        },
        "tags": ["demo", "standardization"],
      },
    )
    if made.status_code >= 400:
      raise ApiError("create graph", made.status_code, made.json())
    body = made.json()
    graph = (body.get("result") or {}).get("graph_id") or body.get("graph_id")
    operation = body.get("operationId") or body.get("operation_id")
    deadline = time.monotonic() + 180
    while not graph and operation and time.monotonic() < deadline:
      time.sleep(2)
      status = self.http.get(f"{self.base}/v1/operations/{operation}/status")
      state = status.json() if status.content else {}
      if state.get("status") == "completed":
        graph = (state.get("result") or {}).get("graph_id")
        break
      if state.get("status") == "failed":
        raise ApiError("create graph", 500, state.get("result"))
    if not graph:
      raise SystemExit("graph creation did not finish in three minutes")
    with contextlib.redirect_stdout(io.StringIO()):  # the helper announces itself
      save_graph_id(CONFIG_PATH, SLOT, graph, now_timestamp())
    return graph, True

  # -- documents -----------------------------------------------------------

  def stored_document(self, graph: str, file_name: str) -> str | None:
    listing = self.http.get(f"{self.base}/v1/graphs/{graph}/documents")
    if listing.status_code >= 400:
      raise ApiError("list documents", listing.status_code, listing.json())
    for document in listing.json().get("documents", []):
      if (document.get("file") or {}).get("file_name") == file_name:
        return document["id"]
    return None

  def store_document(self, graph: str, pdf: Path, file_name: str, title: str) -> str:
    """Keep the PDF in the graph: presign, PUT the bytes, complete."""
    data = pdf.read_bytes()
    upload = self.graph_op(
      graph,
      "create-document-upload",
      {
        "file_name": file_name,
        "content_type": "application/pdf",
        "file_size_bytes": len(data),
      },
    )
    put = httpx.put(
      upload["upload_url"],
      content=data,
      headers={"Content-Type": "application/pdf"},
      timeout=300,
    )
    if put.status_code >= 400:
      raise ApiError("upload", put.status_code, {"detail": put.text[:500]})
    done = self.graph_op(
      graph,
      "complete-document-upload",
      {"upload_id": upload["upload_id"], "title": title, "tags": ["source-document"]},
    )
    return done.get("id") or done.get("document_id") or ""

  # -- reads ---------------------------------------------------------------

  def issuer(self, graph: str, name: str) -> str | None:
    entities = self.graphql(graph, '{ entities(source: "linked") { id name } }')
    return next((e["id"] for e in entities["entities"] if e["name"] == name), None)

  def framework(self, graph: str, name: str) -> str | None:
    listed = self.graphql(graph, "{ frameworks { frameworks { id name } } }")
    frameworks = (listed.get("frameworks") or {}).get("frameworks") or []
    return next((f["id"] for f in frameworks if f["name"] == name), None)

  # -- what the fund knows: its rules document and its memories -------------

  def rules_document(
    self, graph: str, title: str, content: str
  ) -> tuple[str, str, bool]:
    """The fund's written rules for this work, kept in the graph's documents.
    Stored on first use; after that the graph's copy is the one read, so an
    edit made there (by a person, or after a review) is what the next run
    follows. Returns its id, its text, and whether this call stored it."""
    listing = self.http.get(f"{self.base}/v1/graphs/{graph}/documents")
    if listing.status_code >= 400:
      raise ApiError("list documents", listing.status_code, listing.json())
    for document in listing.json().get("documents", []):
      if document.get("document_title") == title:
        got = self.http.get(f"{self.base}/v1/graphs/{graph}/documents/{document['id']}")
        if got.status_code >= 400:
          raise ApiError("get document", got.status_code, got.json())
        return document["id"], got.json()["content"], False
    made = self.graph_op(
      graph,
      "index-document",
      {
        "title": title,
        "content": content,
        "folder": "policies",
        "tags": ["standardization"],
      },
    )
    return made.get("id") or made.get("document_id") or "", content, True

  def recall(self, graph: str, query: str, k: int = 8) -> list[str]:
    """What the graph's memory holds that is near the query, best first."""
    response = self.http.post(
      f"{self.base}/v1/graphs/{graph}/memory/recall", json={"query": query, "k": k}
    )
    if response.status_code >= 400:
      raise ApiError("recall", response.status_code, response.json())
    texts = []
    for hit in response.json().get("hits", []):
      # A hit carries a snippet; the memory itself is read by its id.
      got = self.http.get(f"{self.base}/v1/graphs/{graph}/memory/{hit['document_id']}")
      if got.status_code < 400 and got.json().get("text"):
        texts.append(got.json()["text"])
    return texts

  def remember(self, graph: str, text: str, tags: list[str]) -> str:
    made = self.graph_op(
      graph,
      "remember",
      {"text": text, "source": "agent", "memory_type": "note", "tags": tags},
    )
    return made.get("id", "")
