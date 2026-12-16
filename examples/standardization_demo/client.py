"""The platform, as an outside caller reaches it: the published Python client.

Every write below is a public operation, the same one an MCP tool or the app
calls. Nothing here touches a database. Where the client has a class for the
work, that class is used (`InvestorClient`, `LedgerClient`, `DocumentClient`);
the rest goes through its generated operations.
"""

from __future__ import annotations

import contextlib
import io
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx
from robosystems_client.api.content_operations.complete_document_upload import (
  sync_detailed as complete_document_upload,
)
from robosystems_client.api.content_operations.create_document_upload import (
  sync_detailed as create_document_upload,
)
from robosystems_client.api.content_operations.remember import (
  sync_detailed as remember,
)
from robosystems_client.api.graph_health.get_database_health import (
  sync_detailed as get_database_health,
)
from robosystems_client.api.graphs.create_graph import sync_detailed as create_graph
from robosystems_client.api.memory.get_memory import sync_detailed as get_memory
from robosystems_client.api.memory.recall_memory import (
  sync_detailed as recall_memory,
)
from robosystems_client.client import AuthenticatedClient
from robosystems_client.clients.document_client import DocumentClient
from robosystems_client.clients.graph_client import GraphClient
from robosystems_client.clients.investor_client import InvestorClient
from robosystems_client.clients.ledger_client import LedgerClient
from robosystems_client.clients.query_client import QueryClient
from robosystems_client.models import (
  CompleteDocumentUploadOp,
  CreateDocumentUploadOp,
  CreateGraphRequest,
  MemoryRecallRequest,
  RememberOp,
)

from examples._common.config import (
  CONFIG_PATH,
  cached_graph_id,
  now_timestamp,
  require_api_key,
  require_config,
  save_graph_id,
)
from examples._common.sdk import operation_status

SLOT = "standardization_demo"
FUND_NAME = "Standardization Demo Fund"
TIMEOUT_SECONDS = 600
_LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})


class ApiError(RuntimeError):
  """An operation the platform refused, with what it said."""


def _parsed(what: str, response: Any) -> dict[str, Any]:
  """A generated operation's response as a plain dict, or `ApiError`."""
  if response.status_code >= 400 or response.parsed is None:
    said = response.content.decode(errors="replace")[:2000]
    raise ApiError(f"{what} refused ({int(response.status_code)}): {said}")
  return response.parsed.to_dict()


class Api:
  def __init__(self) -> None:
    cfg = require_config()
    base = cfg.get("base_url", "http://localhost:8000").rstrip("/")
    if (urlparse(base).hostname or "") not in _LOCAL_HOSTS:
      raise SystemExit(f"{base} is not a local stack; this example writes to it.")
    key = require_api_key(cfg)
    self.cfg = cfg
    config = {"base_url": base, "token": key, "timeout": TIMEOUT_SECONDS}
    self.investor = InvestorClient(config)
    self.ledger = LedgerClient(config)
    self.documents = DocumentClient(config)
    self.graphs = GraphClient(config)
    self.query = QueryClient(config)
    self.http = AuthenticatedClient(
      base_url=base,
      token=key,
      prefix="",
      auth_header_name="X-API-Key",
      timeout=httpx.Timeout(TIMEOUT_SECONDS),
    )

  def run(
    self,
    operation: Callable[[str, dict[str, Any]], Any],
    graph: str,
    body: dict[str, Any],
  ) -> dict[str, Any]:
    """One client operation, its typed result as a plain dict. The client
    raises `RuntimeError` with the platform's words when it is refused."""
    try:
      result = operation(graph, body)
    except RuntimeError as exc:
      raise ApiError(str(exc)) from exc
    return result.to_dict()

  # -- the fund's graph ----------------------------------------------------

  def fund_graph(self, *, new: bool = False) -> tuple[str, bool]:
    """The fund's graph: `roboinvestor` alone, no ledger. Reused between runs.
    Returns its id and whether this call created it."""
    graph = None if new else cached_graph_id(self.cfg, SLOT)
    if graph:
      if get_database_health(graph, client=self.http).status_code < 400:
        return graph, False
    body = _parsed(
      "create graph",
      create_graph(
        client=self.http,
        body=CreateGraphRequest.from_dict(
          {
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
          }
        ),
      ),
    )
    graph = (body.get("result") or {}).get("graph_id") or body.get("graph_id")
    operation = body.get("operationId") or body.get("operation_id")
    deadline = time.monotonic() + 180
    while not graph and operation and time.monotonic() < deadline:
      time.sleep(2)
      state = operation_status(self.http, operation)
      if state.get("status") == "completed":
        graph = (state.get("result") or {}).get("graph_id")
        break
      if state.get("status") == "failed":
        raise ApiError(f"create graph failed: {state.get('result')}")
    if not graph:
      raise SystemExit("graph creation did not finish in three minutes")
    with contextlib.redirect_stdout(io.StringIO()):  # the helper announces itself
      save_graph_id(CONFIG_PATH, SLOT, graph, now_timestamp())
    return graph, True

  # -- documents -----------------------------------------------------------

  def stored_document(self, graph: str, file_name: str) -> str | None:
    for document in self.documents.list(graph).documents:
      if document.file and document.file.file_name == file_name:
        return document.id
    return None

  def store_document(self, graph: str, pdf: Path, file_name: str, title: str) -> str:
    """Keep the PDF in the graph: presign, PUT the bytes, complete."""
    data = pdf.read_bytes()
    upload = _parsed(
      "create-document-upload",
      create_document_upload(
        graph,
        client=self.http,
        body=CreateDocumentUploadOp.from_dict(
          {
            "file_name": file_name,
            "content_type": "application/pdf",
            "file_size_bytes": len(data),
          }
        ),
      ),
    )["result"]
    # The presigned address is the object store's, not the platform's, so the
    # bytes go there without the client and without the API key.
    put = httpx.put(
      upload["upload_url"],
      content=data,
      headers={"Content-Type": "application/pdf"},
      timeout=300,
    )
    if put.status_code >= 400:
      raise ApiError(f"upload refused ({put.status_code}): {put.text[:500]}")
    done = _parsed(
      "complete-document-upload",
      complete_document_upload(
        graph,
        client=self.http,
        body=CompleteDocumentUploadOp(
          upload_id=upload["upload_id"], title=title, tags=["source-document"]
        ),
      ),
    )["result"]
    return done.get("id") or done.get("document_id") or ""

  # -- reads ---------------------------------------------------------------

  def issuer(self, graph: str, name: str) -> str | None:
    entities = self.ledger.list_entities(graph, source="linked")
    return next((e.id for e in entities if e.name == name), None)

  def framework(self, graph: str, name: str) -> str | None:
    listed = self.investor.list_frameworks(graph)
    frameworks = listed.frameworks if listed else []
    return next((f.id for f in frameworks if f.name == name), None)

  # -- what the fund knows: its rules document and its memories -------------

  def rules_document(
    self, graph: str, title: str, content: str
  ) -> tuple[str, str, bool]:
    """The fund's written rules for this work, kept in the graph's documents.
    Stored on first use; after that the graph's copy is the one read, so an
    edit made there (by a person, or after a review) is what the next run
    follows. Returns its id, its text, and whether this call stored it."""
    for document in self.documents.list(graph).documents:
      if document.document_title == title:
        got = self.documents.get(graph, document.id)
        if got is None:
          raise ApiError(f"document {document.id} is listed but not found")
        return document.id, got.content, False
    made = self.documents.upload(
      graph, title, content, tags=["standardization"], folder="policies"
    ).to_dict()["result"]
    return made.get("id") or made.get("document_id") or "", content, True

  def recall(self, graph: str, query: str, k: int = 8) -> list[str]:
    """What the graph's memory holds that is near the query, best first."""
    found = _parsed(
      "recall",
      recall_memory(
        graph, client=self.http, body=MemoryRecallRequest(query=query, k=k)
      ),
    )
    texts = []
    for hit in found.get("hits", []):
      # A hit carries a snippet; the memory itself is read by its id.
      got = get_memory(graph, hit["document_id"], client=self.http)
      if got.status_code < 400 and got.parsed is not None:
        text = got.parsed.to_dict().get("text")
        if text:
          texts.append(text)
    return texts

  def remember(self, graph: str, text: str, tags: list[str]) -> str:
    made = _parsed(
      "remember",
      remember(
        graph,
        client=self.http,
        body=RememberOp(text=text, source="agent", memory_type="note", tags=tags),
      ),
    )["result"]
    return made.get("id", "")
