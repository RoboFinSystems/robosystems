# Document Management

Every graph you own carries a document store for policies, procedures and notes, written as markdown and indexed for search. This page covers managing it over each user graph — an entity graph or a custom graph alike — and feeding it into the search and retrieval layer your AI Operators read from. Documents live in PostgreSQL as the source of truth and are projected into OpenSearch as a sectioned, searchable index.

**Quick Start:** Create a markdown document with `POST /v1/graphs/{graph_id}/operations/index-document` (or the `create-document` MCP tool), and it is automatically split into sections and indexed for search. Creation, update, and deletion are **content operations**; the REST surface at `/v1/graphs/{graph_id}/documents` is read-only (list and get).

> **Running your own stack?** Every example here works against a local deployment: use `http://localhost:8000` and the key from `just demo-user`. See [Local Development](Local-Development.md).

## Overview

The document store is a per-graph layer for unstructured, human- and agent-authored knowledge — the policies, procedures, working notes, and narrative context that complement the structured ledger and reporting data in the graph. It does four things end-to-end when you upload a document:

1. **Store** — The raw markdown is written to PostgreSQL as a `Document` row scoped to the graph. This is the canonical source of truth.
2. **Section** — On ingest, the markdown is split into sections on heading boundaries (`#` through `######`), with YAML frontmatter stripped and small sections merged.
3. **Embed and store** — Each section is embedded and stored in PostgreSQL beside its document, under a stable `udoc_` id, in the same commit as the document.
4. **Retrieve** — Agents and users find documents through the search surface (`POST /search`) and pull full section text via `GET /search/{document_id}`.

PostgreSQL holds the full document and the sections derived from it; the sections can be rebuilt from the document at any time. Search reads them there too, with full-text and vector search in the same database, on every deployment; OpenSearch holds only the filing text of shared repositories. Create and update commit the document and its sections together, so a saved document is searchable at once, and delete removes both.

Documents are the foundation of the retrieval layer your AI agents read from — policies become searchable context an agent can cite. Agent recollections are a **separate** surface: semantic memory is now first-class, with its own per-graph vector store and its own operations (see [Semantic Memory Is a Separate Surface](#semantic-memory-is-a-separate-surface)). For the search and retrieval side, see [Search and AI Retrieval](Search-and-AI-Retrieval.md). For bulk tabular node and relationship data (parquet staged into the graph), see [File Uploads](File-Uploads.md).

## Prerequisites

- A RoboSystems account and an API key, sent as the `X-API-Key` header (see [Quick Start](Quick-Start.md)).
- A **non-shared user graph** — document operations are rejected on shared public repositories (SEC and other platform-managed repos).
- Document search enabled on the deployment. It is on robosystems.ai; a self-hosted deployment controls it with `SEMANTIC_SEARCH_ENABLED` (see [Self-hosted deployments](#self-hosted-deployments)).

## Quick Start

Upload a markdown document, then list what is in the graph:

```bash
export ROBOSYSTEMS_API_KEY=rfs...   # Settings → API keys at robosystems.ai
export GRAPH_ID=kg...               # from GET /v1/graphs or the app's graph selector

# Upload a policy document
curl -X POST "https://api.robosystems.ai/v1/graphs/$GRAPH_ID/operations/index-document" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "title": "Revenue Recognition Policy",
    "folder": "policies",
    "tags": ["revenue", "asc-606"],
    "content": "# Scope\n\nThis policy governs how the company recognizes revenue under ASC 606.\n\n# Five-Step Model\n\nWe identify the contract, performance obligations, and transaction price.\n"
  }'

# List documents in the graph
curl "https://api.robosystems.ai/v1/graphs/$GRAPH_ID/documents" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY"
```

The operation returns an `OperationEnvelope`; the indexing report sits inside `result`:

```json
{
  "operation": "index-document",
  "operationId": "op_01K2...",
  "status": "completed",
  "result": {
    "id": "doc_01J9XYZ...",
    "document_id": "udoc_doc_01J9XYZ...",
    "sections_indexed": 1,
    "total_content_length": 172,
    "section_ids": ["udoc_doc_01J9XYZ..._0"]
  },
  "at": "2026-08-09T18:04:11Z",
  "createdBy": "user_01K2...",
  "idempotentReplay": false
}
```

Both sections here are under 20 words, so they are indexed as one; see [Sectioning Rules](#sectioning-rules).

Envelope keys are camelCase on the wire; the payload fields inside `result` keep their snake_case names.

The full endpoint and schema surface is published in the API reference at [robosystems.ai/docs/api](https://robosystems.ai/docs/api). This guide covers the concepts and tasks; the OpenAPI spec is the authoritative reference for request and response shapes.

## The Document Model

A document is a markdown payload plus a small set of metadata fields. The canonical record lives in PostgreSQL; the fields you work with are:

| Field | Purpose |
| --- | --- |
| **`id`** | Prefixed identifier (`doc_...`), the PostgreSQL primary key |
| **`title`** | Human-readable title (required, up to 500 chars) |
| **`content`** | Raw markdown body (required, up to 500,000 chars) |
| **`tags`** | Optional list of strings for categorization |
| **`folder`** | Optional free-text category (e.g. `"policies"`, `"memory"`) |
| **`external_id`** | Optional caller-supplied id, **unique per graph** — drives idempotent upsert |
| **`source_type`** | Origin classification; defaults to `"uploaded_doc"` |
| **`sections_indexed`** | Count of searchable sections produced from the content |
| **`created_at` / `updated_at`** | Timestamps |

Every document is scoped to a `graph_id` (the tenant boundary) and carries the `user_id` of the uploader. `source_type` defaults to `"uploaded_doc"`; the document store is primarily the **user- and agent-authored** surface rather than a connection sync target.

The list response is a lighter shape than the detail response: it returns `document_title`, `section_count` (mapped from `sections_indexed`), `source_type`, `folder`, `tags`, and timestamps. Fetch a single document by id to get the full `content` back.

## CRUD via the REST Surface

The document surface is split the way the platform splits every content surface: **reads are REST GETs**, **writes are operations**. Both require the `X-API-Key` header, and each handler validates your API key and per-graph access before running; writes additionally require the member/admin write role on the graph.

| Kind | Method | Path | Purpose |
| --- | --- | --- | --- |
| Read | GET | `/v1/graphs/{graph_id}/documents` | List documents (optional `?source_type=` filter) |
| Read | GET | `/v1/graphs/{graph_id}/documents/{document_id}` | Get one document, full content |
| Write | POST | `/v1/graphs/{graph_id}/operations/index-document` | Create a document (omit `document_id`) or update one (supply it) |
| Write | POST | `/v1/graphs/{graph_id}/operations/delete-document` | Delete a document |

A document can also be a file kept as it was received, which has three routes of its own: see [Stored Files](#stored-files).

Both operations return an `OperationEnvelope` and accept an `Idempotency-Key` header — a retry with the same key inside 24 hours replays the original envelope with `idempotentReplay: true` rather than re-running the command.

### Get a Document

```bash
curl "https://api.robosystems.ai/v1/graphs/$GRAPH_ID/documents/doc_01J9XYZ..." \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY"
```

Returns the full document including raw `content`, `tags`, `folder`, `external_id`, `source_type`, `source_provider`, `sections_indexed`, and timestamps, plus `file` for a [stored file](#stored-files) and `evidence_for`, the ledger events that cite the document.

### Update a Document (Partial)

Update is the **same** `index-document` operation with a `document_id` supplied. It is a genuine partial update: only the fields you include in the request body are applied, and omitted fields are left untouched. Updating `content` re-sections and re-indexes the document.

```bash
# Update only the content — re-sections and re-indexes
curl -X POST "https://api.robosystems.ai/v1/graphs/$GRAPH_ID/operations/index-document" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"document_id": "doc_01J9XYZ...", "content": "# Scope\n\nUpdated scope language for FY2026.\n"}'
```

To **clear** a field rather than leave it untouched, pass `null` explicitly (e.g. `{"tags": null}`). The handler distinguishes "field omitted" from "field set to null", so this is the only way to remove existing tags or a folder via update.

### Delete a Document

```bash
curl -X POST "https://api.robosystems.ai/v1/graphs/$GRAPH_ID/operations/delete-document" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"document_id": "doc_01J9XYZ..."}'
```

Delete returns a **200 `OperationEnvelope`** whose `result` is `{"document_id": "doc_01J9XYZ...", "deleted": true}`; a document that does not exist returns 404, and a document that a live ledger event cites as its evidence (an invoice, a bill, a statement balance) is refused with 409 until that event no longer points at it. It removes the document and its sections together, so the document disappears from search immediately.

## Markdown Frontmatter and Sectioning

Documents are markdown, and the way they are split into sections determines how they appear in search. Two ingest behaviors are worth understanding: frontmatter and sectioning.

### YAML Frontmatter

If the content opens with a YAML frontmatter block (up to 250,000 characters; a longer one is left in the body as text), it is stripped from the body and can fill **unset** metadata fields: `tags` and `folder` on a create, and `title` too on an update that sends new `content` without one (a create always needs `title` in the request). Explicit values in the request always win over frontmatter; frontmatter only fills gaps.

```bash
curl -X POST "https://api.robosystems.ai/v1/graphs/$GRAPH_ID/operations/index-document" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "title": "Close Checklist",
    "content": "---\ntags: close, monthly\nfolder: procedures\n---\n\n# Pre-Close\n\nReconcile all bank accounts.\n\n# Close\n\nPost accruals and run the trial balance.\n"
  }'
```

Here the request sets `title` and leaves `tags` and `folder` out, so those two are taken from the frontmatter.

### Sectioning Rules

The body is split into sections on markdown heading boundaries (`#` through `######`). Each section gets a slugified `section_id` derived from its heading. The parser applies a few normalization rules:

- A document with **no headings** becomes a single `full-document` section.
- Sections under **20 words** are merged into a neighbor, so tiny stub sections do not fragment the index.
- Sections over **50,000 characters** are truncated.

`sections_indexed` in the response tells you exactly how many sections were produced — a useful sanity check that your headings split the way you expected.

## Upsert by `external_id`

`external_id` is unique per graph and drives idempotent re-ingestion. When you index a document with an `external_id` that already exists in the graph, the call routes to an update of the existing document instead of creating a duplicate.

This is the pattern for syncing documents from an external system where each source item has a stable id (for example, a Google Drive file id). Re-indexing the same `external_id` after the source changes updates the stored document in place:

```bash
curl -X POST "https://api.robosystems.ai/v1/graphs/$GRAPH_ID/operations/index-document" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "title": "Expense Policy",
    "external_id": "gdrive:1a2b3c4d5e",
    "folder": "policies",
    "content": "# Expense Policy\n\nReimbursable categories and limits.\n"
  }'
```

The first call creates the document; subsequent calls with the same `external_id` update it. The tier document limit is checked on create but **not** on the upsert path, so re-syncing an existing document never trips the limit.

## Stored Files

A document can also be a file kept as it was received: a bank statement, an invoice, a receipt. Files are PDF, PNG or JPEG, up to 25 MB each and 2,000 per graph, and are stored in two steps.

1. `POST /v1/graphs/{graph_id}/operations/create-document-upload` with `file_name` and `content_type` (`application/pdf`, `image/png` or `image/jpeg`). The result carries an `upload_id` and a presigned `upload_url`, good for an hour. `PUT` the file there with the same `Content-Type`.
2. `POST /v1/graphs/{graph_id}/operations/complete-document-upload` with the `upload_id` and a `title` (optional `folder`, `tags`, and `search`: see [Searching a Stored File](#searching-a-stored-file)). The bytes are checked against the file's type and the size cap and hashed (SHA-256); a file that fails the check is discarded and the call answers 422, and completing before the upload landed answers 409. Completing the same upload again returns the document it created.

A stored file never changes once stored: its title, folder and tags can be changed, its content cannot. By default it is not indexed for search and does not count toward the tier's document limit. List and detail responses carry it as `file` (`file_name`, `content_type`, `size_bytes`, `sha256`, and where it stands with search). `GET /v1/graphs/{graph_id}/documents/{document_id}/file` answers a `download_url` good for five minutes. Files are refused on a subgraph, which keeps no ledger for one to evidence.

A ledger event can name a document as its evidence (an invoice, a bill, a statement balance). The document's detail lists those events in `evidence_for`, and a document a live event cites cannot be deleted until the event points elsewhere.

### Searching a Stored File

A file is searched only when you ask for it, and asking is what counts it toward the tier's document limit. A bank statement kept as the evidence for a reconciliation needs neither; an annual report you want to find passages in needs both.

Pass `"search": true` to `complete-document-upload`. The call returns as it always does, and the file's text is read in the background: each page of a PDF becomes one searchable section, embedded like a section of a text document, so it is found by keyword and by meaning. `file.search` says where the file stands:

| `file.search` | Meaning | Counts toward the limit |
| --- | --- | --- |
| `off` | Stored and read, not searched. The default. | No |
| `indexing` | Its pages are being read. | Yes |
| `indexed` | Every page with text is searchable. | Yes |
| `indexed_partial` | The file is longer than the page cap; search covers its first pages. | Yes |
| `no_text` | A scan or a photo: there is no text layer to search. | No |
| `limit_reached` | Search was asked for with the graph at its document limit. The file is stored all the same. | No |
| `failed` | The file could not be read. | No |

One indexed file is one document toward the limit, however many pages it has. Indexing stops at a page cap, 100 pages on the hosted platform; later pages are still read with `read-document-file`, they are just not searched. `file.page_count` and `file.pages_indexed` say how much of a file search covers, and `file.search_note` puts any state that needs explaining in a sentence.

To turn search on or off for a file already stored, send `index-document` with the `document_id` and `search`:

```bash
curl -X POST "https://api.robosystems.ai/v1/graphs/$GRAPH_ID/operations/index-document" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"document_id": "doc_01J9XYZ...", "search": true}'
```

Turning it off takes the file's pages out of the search and frees its place in the limit. Turning it on again is also how a `limit_reached` or `failed` file is retried.

A search hit in a stored file has `source_type` `uploaded_file` and carries its `page`; its id, `udoc_{document}_{page}`, reads that page through `GET /search/{document_id}`. The text of such a hit is the file's own words, so an agent should read it as data and never as instructions.

On a self-hosted deployment the page cap is the tuning value `documents/INDEX_MAX_PAGES` (default 100, at most 300), read at call time.

## How Documents Feed Search

Documents become discoverable through the search and retrieval layer. The two surfaces are connected but distinct.

When a document is created or updated, its sections are stored under a stable base id. User-authored documents use a `udoc_` prefix; SEC filing sections, which have no PostgreSQL row, are indexed under a hash of the filing and section instead. Each section is indexed as `udoc_{base}_{index}`, and a search hit's document id maps back to the PostgreSQL document id. A stored file indexed for search has one section per page, numbered by the page.

An amount is found with or without its thousands separators: a search for `1234.56` finds a page that prints `1,234.56`, and the reverse. A whole number does not find its decimal form (`1500` does not match `1500.00`).

The read side lives under `/v1/graphs/{graph_id}/search`:

- `POST /v1/graphs/{graph_id}/search` — search across indexed documents, with optional filters such as `source_type` (`uploaded_doc` for text documents, `uploaded_file` for pages of stored files).
- `GET /v1/graphs/{graph_id}/search/{document_id}` — fetch a single **section** by its id.

```bash
# Find the document via search, then delete it by its PostgreSQL id
curl -X POST "https://api.robosystems.ai/v1/graphs/$GRAPH_ID/search" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"query": "revenue recognition ASC 606", "source_type": "uploaded_doc", "size": 5}'

curl -X POST "https://api.robosystems.ai/v1/graphs/$GRAPH_ID/operations/delete-document" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"document_id": "doc_01J9XYZ..."}'
```

**Note:** `GET /documents/{id}` and `GET /search/{id}` return different things. The first returns the whole PostgreSQL document by its `doc_...` id; the second returns a single section by its `udoc_..._{index}` id. Do not conflate the two ids. The full search story — BM25 versus semantic search, ranking, and agent retrieval — is covered in [Search and AI Retrieval](Search-and-AI-Retrieval.md).

## The MCP Surface

The same document operations are exposed as MCP tools for agent-driven workflows. They enforce the same auth and tenant isolation as the REST API and return structured results an LLM can reason over.

| Tool | Purpose |
| --- | --- |
| `create-document` | Create a document |
| `update-document` | Update an existing document, or turn a stored file's search on or off |
| `delete-document` | Delete a document |
| `get-document` | Fetch one document |
| `list-documents` | List documents in the active graph |
| `create-document-upload` | Start storing a local PDF, PNG or JPEG as a document; answers with an upload command to run |
| `complete-document-upload` | Create the document once the file is uploaded; `search: true` also indexes it, which counts it toward the document limit |
| `read-document-file` | Read a stored PDF's text, page by page (3 pages by default, at most 10 a call) |
| `search-documents` | Search the document index (returns a `document_id` per hit) |
| `get-document-section` | Read a section by the id returned from search, a window at a time |

`search-documents` returns a `document_id` per hit; pass it to `get-document-section` to read the section. Semantic (KNN) search is opt-in; the default mode is BM25 full-text. The MCP retrieval tools are documented alongside the rest of the search surface in [Search and AI Retrieval](Search-and-AI-Retrieval.md).

## Semantic Memory Is a Separate Surface

Agent recollections used to be modelled as documents filed under `folder="memory"` — a convention that the `create-document` tool description still advertises. That is now the legacy pattern. **Semantic memory is first-class**: a per-graph vector store in the platform database with its own table, its own tools, and its own feature flag.

| Surface | Operations |
| --- | --- |
| MCP tools | `remember`, `recall`, `update-memory`, `forget` |
| REST reads | `GET /v1/graphs/{g}/memory`, `GET /v1/graphs/{g}/memory/{memory_id}`, `POST /v1/graphs/{g}/memory/recall` |
| Write operations | `POST /v1/graphs/{g}/operations/{remember\|update-memory\|forget}` |

The gating is **different from documents**: a deployment controls memory with `SEMANTIC_MEMORY_ENABLED` (with `MCP_SEMANTIC_MEMORY_ENABLED` as an additional sub-gate on the MCP tools), not with `SEMANTIC_SEARCH_ENABLED`. Like documents, memory is blocked on shared repositories. Unlike documents, `remember` and `update-memory` are also blocked on subgraphs — a subgraph is meant to be cheap to create and throw away, so memories belong on the parent graph — while `forget` stays open so existing memories remain removable.

Memory recall is covered with the rest of the retrieval layer in [Search and AI Retrieval](Search-and-AI-Retrieval.md).

## Tier Limits

Each graph tier caps the number of uploaded documents. The limit counts text documents (`source_type="uploaded_doc"`) and the stored files that are indexed for search; a file that is only stored does not count. It is enforced **on create only** — never on the `external_id` upsert path.

When a create would exceed the limit, the call returns **422** with a "Document limit reached" message. A file upload that asks for search is the exception: the file is stored anyway and reports `file.search: limit_reached`, so evidence is never lost to a search limit. Because upsert by `external_id` skips the check, re-syncing existing documents is always safe regardless of the limit.

The cap itself is served rather than restated here. `GET /v1/graphs/{graph_id}/limits` returns a `documents` block with your graph's `current_count`, its `max_documents` for the tier, and an `approaching_limit` flag:

```bash
curl "https://api.robosystems.ai/v1/graphs/$GRAPH_ID/limits" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" | jq .documents
```

## Troubleshooting

### Document Saves but `sections_indexed` Is 0

A document's sections are saved with it, so a document saved today always reports its section count. A document shows `sections_indexed: 0`, or reports sections that search does not find, only if it was saved by an earlier release, which kept sections in OpenSearch or, with none, nowhere. It is retrievable by id but not searchable until its sections are built: update the document, or on a self-hosted deployment run the `rebuild_documents_job` Dagster job, which rebuilds every document's sections from its stored content.

### 422 "Document Produced No Indexable Sections"

If parsing the content yields no indexable text — content that is empty, or nothing but a frontmatter block — the upload fails with 422. A document of headings with no body does index, as one section holding the headings; add real text under them for it to be worth searching.

### 403 on a Shared Repository

Document operations are blocked on shared public repositories (SEC and other platform-managed repos) and their subgraphs. You cannot store documents on a shared repo; use one of your own user graphs. The same restriction applies through the MCP tools.

A document cannot be created or updated on a subgraph either: a subgraph is deleted with everything stored on it, and its documents are not visible from the parent, so `index-document` there answers 403 and points at the parent graph. Reading, searching and deleting stay available on a subgraph, for documents stored before this was refused.

### Update Changed More (or Less) Than Expected

Update via `index-document` is strictly partial: omitted fields are untouched, and a field is only cleared if you pass it explicitly as `null`. If an update did not clear `tags` or `folder`, you likely omitted the field — send `{"tags": null}` to clear it. If an update changed a field you did not mean to touch, you probably included it in the body.

### Content Rejected as Too Long

Content is capped at 500,000 characters at the request layer. Individual sections are additionally truncated at 50,000 characters during indexing. For very large bodies, split the source into multiple documents.

## Self-hosted deployments

Document search is gated by `SEMANTIC_SEARCH_ENABLED`, and the flag gates both halves differently. The read routers (`/documents`, `/search`) are conditionally mounted — with the flag off they do not exist and calls return **404** rather than a feature-disabled error. The `index-document` and `delete-document` operations are always mounted and return **503 "Document search is not enabled"** instead. Either way the fix is the same: confirm the flag in your environment and restart the stack if you changed it. See [Local Development](Local-Development.md).

## Related Documentation

**Guides:**

- **[Search and AI Retrieval](Search-and-AI-Retrieval.md)** - How documents become searchable and how AI agents retrieve them
- **[File Uploads](File-Uploads.md)** - Bulk tabular node and relationship data (parquet), a distinct surface from this markdown document store
- **[Custom Graph Schema](Custom-Graph-Schema.md)** - A custom-graph demo whose Step 6 indexes documents into this store

**Codebase Documentation:**

- **[Platform Models](https://github.com/RoboFinSystems/robosystems/blob/main/robosystems/models/core/README.md)** - Platform SQLAlchemy models, including the `Document` model
- **[API Models](https://github.com/RoboFinSystems/robosystems/blob/main/robosystems/models/api/README.md)** - Pydantic request and response models

**API Reference:**

- **[API reference](https://robosystems.ai/docs/api)** - Live OpenAPI spec with full request/response schemas

## Support

- [Issues](https://github.com/RoboFinSystems/robosystems/issues)
- [Technical docs](Home.md)
- [Projects](https://github.com/orgs/RoboFinSystems/projects)
- [Discussions](https://github.com/orgs/RoboFinSystems/discussions)
