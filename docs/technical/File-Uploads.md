# File Uploads

File uploads load bulk node and relationship data into a **custom (generic) graph**: parquet files go straight to S3, are staged, then ingested. Your file bytes never pass through the API server.

The write path is a set of **content operations** at `POST /v1/graphs/{graph_id}/operations/{op_name}` — `create-file-upload`, `ingest-file`, and `delete-file`. Each returns an `OperationEnvelope` and accepts an `Idempotency-Key`. Reads stay on the files router at `GET /v1/graphs/{graph_id}/files`.

**Quick Start:** Request a presigned URL with `create-file-upload`, `PUT` the bytes to S3, then call `ingest-file` with `ingest_to_graph: true` — see [Quick Start](#quick-start) below for the calls.

> **Running your own stack?** Every example here works against a local deployment: use `http://localhost:8000` and the key from `just demo-user`. See [Local Development](Local-Development.md).

## Table of Contents

- [Overview](#overview)
- [When to Use This](#when-to-use-this)
- [The Three-Layer Pipeline](#the-three-layer-pipeline)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [The Upload Flow](#the-upload-flow)
  - [Step 1: Request a Presigned Upload URL](#step-1-request-a-presigned-upload-url)
  - [Step 2: Upload the Bytes to S3](#step-2-upload-the-bytes-to-s3)
  - [Step 3: Stage the File and Ingest](#step-3-stage-the-file-and-ingest)
  - [Step 4: Verify the Data](#step-4-verify-the-data)
- [Auto-Ingest vs Batch](#auto-ingest-vs-batch)
- [Supported Formats and Limits](#supported-formats-and-limits)
- [Inspecting and Managing Files](#inspecting-and-managing-files)
- [Monitoring Async Work](#monitoring-async-work)
- [Worked Example (End to End)](#worked-example-end-to-end)
- [Gotchas and Pitfalls](#gotchas-and-pitfalls)
- [Self-hosted deployments](#self-hosted-deployments)
- [Related Documentation](#related-documentation)
- [Support](#support)

## Overview

This surface lets you load bulk data — nodes and relationships — into a custom graph by uploading flat files. Files are tracked as first-class, graph-scoped resources keyed by a `file_id`, and each one flows through a fixed pipeline:

1. **Upload** the file directly to S3 using a presigned URL.
2. **Stage** it into a DuckDB table (queryable immediately).
3. **Ingest** it into the LadybugDB graph, either per-file or in a single batch.

This is a different surface from document management. The file pipeline moves **structured tabular data into the graph**; it does not store or index documents. For narrative content — policies, procedures and notes, uploaded as markdown and indexed for full-text and semantic search — see [Document Management](Document-Management.md) instead. That page also covers document files (a PDF, or a PNG or JPEG image) stored with a graph; those are kept as documents and never loaded into the graph as rows.

## When to Use This

Use this surface when you are loading data into a **custom / generic graph** — the kind you create with a `schema.json` template (see [Custom Graph Schema](Custom-Graph-Schema.md)).

Three graph types are explicitly **not** supported, and the operations reject them:

| Graph type | Result | Why |
| --- | --- | --- |
| **Entity graphs** | HTTP 400 | Entity graph data is managed through the extensions pipeline (connectors and OLTP APIs). Use `POST /v1/graphs/{graph_id}/operations/materialize` with `{"source": "extensions"}` instead. |
| **Shared repositories** (and their subgraphs) | HTTP 403 | Shared repositories such as the SEC repo are read-only. File uploads and data ingestion are not allowed. |
| **Subgraphs** | HTTP 403 | Staging rebuilds the database and swaps it into place, which would discard the direct writes a subgraph exists for. Upload to the parent graph, or load the subgraph with `create-subgraph-import` and `run-subgraph-import`, which append to its tables. |

The subgraph block applies to `create-file-upload` and `ingest-file`. `delete-file` deliberately stays open on subgraphs so files staged before the block was introduced remain removable.

If you are loading custom domain data — customers, products, orders, or any node/relationship model you defined yourself — this is the right surface.

## The Three-Layer Pipeline

Every file lives across three layers, each with its own independent status. The same `file_id` ties them together.

| Layer | Role | Mutability |
| --- | --- | --- |
| **S3** | Source of truth — the raw uploaded file | Immutable |
| **DuckDB** | Staging tables — queryable immediately after upload | Mutable |
| **LadybugDB** | The graph — a materialized view of staged data | Immutable view |

**The uploaded files are the source of truth; staging and the graph are derived from them.** The staging tables are rebuilt from every uploaded file, and the graph is a materialized view of the staging tables, so the graph can always be rebuilt from what you uploaded. That makes `materialize` (rebuild) a safe, repeatable operation.

**Tables auto-create on first upload.** You do not pre-declare tables. When you request an upload URL with a `table_name`, the table is created if it does not exist, and the table type (node vs relationship) is inferred from the name. You can review staging tables at any time with `GET /v1/graphs/{graph_id}/tables`.

**Naming and columns.** Name the table for the node or relationship type in your schema. A `table_name` in upper case with an underscore (`PERSON_WORKS_FOR_COMPANY`) is registered as a relationship table; any other name (`Person`) as a node table. A node file carries the node's properties as columns, including its primary key. A relationship file carries `from` and `to` columns holding the primary-key values of the source and target nodes, then the relationship's own properties; staging reads those two column names to recognise a relationship, and exposes them as `src` and `dst` to SQL.

## Prerequisites

Before starting, ensure you have:

- A RoboSystems account and an API key (see [Quick Start](Quick-Start.md))
- A custom graph and its `graph_id` (see [Custom Graph Schema](Custom-Graph-Schema.md))

All `curl` examples below read the API key from `$ROBOSYSTEMS_API_KEY` and target `https://api.robosystems.ai`. Substitute your own `graph_id` (the examples use `kg1a2b3c4d5e6f7a8b`).

## Quick Start

To drive the flow yourself against an existing graph, the minimal path is three calls — request a presigned URL, `PUT` the bytes to S3, then call `ingest-file` with `ingest_to_graph: true`:

```bash
export ROBOSYSTEMS_API_KEY=rfs...   # Settings → API keys at robosystems.ai
export GRAPH_ID=kg...               # from GET /v1/graphs or the app's graph selector

# 1. Request a presigned upload URL (auto-creates the Person table)
curl -X POST "https://api.robosystems.ai/v1/graphs/$GRAPH_ID/operations/create-file-upload" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"file_name": "Person.parquet", "content_type": "application/x-parquet", "table_name": "Person"}'
```

The sections below walk each step in detail. For the complete end-to-end script, see [Worked Example (End to End)](#worked-example-end-to-end).

## The Upload Flow

The flow is four steps: request a presigned URL, PUT the bytes to S3, stage the file, then verify. The API never receives your file bytes — it hands back a time-limited S3 URL and you upload directly to S3.

All three write calls are operations, which means two things hold for every one of them. They require the **member/admin write role** on the graph — a graph `viewer` is rejected. And they accept an `Idempotency-Key` header: a retry with the same key inside 24 hours returns the original envelope with `idempotentReplay: true` and does not re-run the command, while reusing a key with a different body returns **409**.

### Step 1: Request a Presigned Upload URL

`POST /v1/graphs/{graph_id}/operations/create-file-upload` returns a presigned S3 URL and a `file_id`. It auto-creates the staging table named in `table_name` if it does not already exist.

```bash
curl -X POST "https://api.robosystems.ai/v1/graphs/kg1a2b3c4d5e6f7a8b/operations/create-file-upload" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "file_name": "Person.parquet",
    "content_type": "application/x-parquet",
    "table_name": "Person"
  }'
```

The response is an `OperationEnvelope`; the presign payload sits inside `result`:

```json
{
  "operation": "create-file-upload",
  "operationId": "op_01K2...",
  "status": "completed",
  "result": {
    "upload_url": "https://...",
    "expires_in": 3600,
    "file_id": "<uuid>",
    "s3_key": "user-staging/<user_id>/kg1a2b3c4d5e6f7a8b/Person/<file_id>/<file_id>.parquet"
  },
  "at": "2026-08-09T18:04:11Z",
  "createdBy": "user_01K2...",
  "idempotentReplay": false
}
```

Envelope keys are camelCase on the wire, and the payload you want is one level down — extract it with `jq -r .result.upload_url` and `jq -r .result.file_id`.

**Note:** `table_name` is required for this operation. The presigned URL expires in 3600 seconds (1 hour) — re-request it if it lapses.

**Declaring the size.** `file_size_bytes` is optional. When you send it, a file over the size limit is refused here with **413** instead of after the upload, and the size is signed into the presigned URL — the `PUT` in step 2 must then send exactly that many bytes, or S3 rejects it. Without it, the size is checked by `ingest-file` after the upload, which refuses an oversize object with **400**.

### Step 2: Upload the Bytes to S3

`PUT` the file directly to the `upload_url` from step 1. This call goes to S3, not to the RoboSystems API.

```bash
curl -X PUT "<upload_url from step 1>" \
  -H "Content-Type: application/x-parquet" \
  --data-binary @Person.parquet
```

**Important:** The `Content-Type` on this `PUT` must match the `content_type` you sent in step 1. The presigned URL is signed with that content type, and S3 rejects the request if it does not match.

### Step 3: Stage the File and Ingest

`POST /v1/graphs/{graph_id}/operations/ingest-file` tells the platform the bytes are in S3. It validates the object exists (via a `head_object`), counts rows, and triggers DuckDB staging. Set `ingest_to_graph: true` to also push the staged data into the graph in the same call. There is no status field — naming the `file_id` is what marks it uploaded.

```bash
curl -X POST "https://api.robosystems.ai/v1/graphs/kg1a2b3c4d5e6f7a8b/operations/ingest-file" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{ "file_id": "<file_id>", "ingest_to_graph": true }'
```

Before staging, `ingest-file` measures the object in S3: its size, its row count against the tier's per-file row cap, and — for parquet — its column names (see [Supported Formats and Limits](#supported-formats-and-limits)). The staging details come back inside `result`. When background work is dispatched — a large file staged through Dagster, or the graph-ingest chain — the envelope carries `status: "pending"` and the `result` picks up an `operation_id` and a `monitor_url`:

```json
{
  "operation": "ingest-file",
  "operationId": "op_01K2ABCDEFGHJKMNPQRSTVWXYZ",
  "status": "pending",
  "result": {
    "status": "success",
    "file_id": "...",
    "upload_status": "uploaded",
    "file_size_bytes": 12345,
    "row_count": 50,
    "message": "File staged to DuckDB. Graph ingestion in progress. Monitor at /v1/operations/op_01K2ABCDEFGHJKMNPQRSTVWXYZ/stream",
    "duckdb_status": "staged",
    "staged": true,
    "operation_id": "op_01K2ABCDEFGHJKMNPQRSTVWXYZ",
    "monitor_url": "/v1/operations/op_01K2ABCDEFGHJKMNPQRSTVWXYZ/stream",
    "ingest_to_graph": true
  },
  "at": "2026-08-09T18:04:19Z",
  "createdBy": "user_01K2...",
  "idempotentReplay": false
}
```

The top-level `operationId` on a pending envelope is what you pass to `/v1/operations/{operation_id}/stream` to follow the work. A small file staged inline with no follow-on ingest comes back `status: "completed"` instead.

### Step 4: Verify the Data

Once the data is in the graph, query it. Reads run through `POST /v1/graphs/{graph_id}/query/cypher`, or through any MCP-compatible AI tool using the `read-graph-cypher` tool (run `get-graph-schema` first). See [Querying the Analytical Graph](Querying-the-Analytical-Graph.md) for both paths.

```bash
curl -X POST "https://api.robosystems.ai/v1/graphs/kg1a2b3c4d5e6f7a8b/query/cypher" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{ "query": "MATCH (p:Person) RETURN count(p) AS people" }'
```

**Note:** Main graphs are read-only to Cypher — use `POST /query/cypher` to verify, not to write. You cannot create nodes via Cypher on a main graph (subgraphs are writable).

## Auto-Ingest vs Batch

There are two ingestion modes. They differ only in *when* staged data reaches the graph.

| Mode | How | When to use |
| --- | --- | --- |
| **Real-time (auto-ingest)** | `ingest-file` with `ingest_to_graph: true` — each file is ingested incrementally as you stage it | A single file, or incremental updates |
| **Batch** | `ingest-file` with `ingest_to_graph: false` (the default) for many files, then one `materialize` operation | Bulk loads of many files — cheaper and faster |

For batch loads, stage all your files first, then rebuild the graph from staging in a single operation:

```bash
curl -X POST "https://api.robosystems.ai/v1/graphs/kg1a2b3c4d5e6f7a8b/operations/materialize" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Idempotency-Key: $(date +%s)" \
  -H "Content-Type: application/json" \
  -d '{"rebuild": true}'
```

The `materialize` operation rebuilds the LadybugDB graph from the staging tables, returns an `OperationEnvelope` (HTTP 202), and supports an `Idempotency-Key` header and a `dry_run` flag.

**Pass `rebuild: true` once the graph already holds materialized rows.** DuckDB staging tables rebuild from *all* uploaded files, so a plain `{}` materialize over a graph that has previously ingested files *and* newly staged ones would re-copy the old rows — duplicate node keys fail the COPY, and duplicate relationships load silently. That combination is rejected with **409**, and the resolution is `rebuild: true`. A first materialize (nothing ingested yet) and a repeat call with nothing new staged are both unaffected.

## Supported Formats and Limits

Parquet is the only supported format; convert CSV or JSON before uploading. The file extension must match the content type.

| Content type | Format | Extension |
| --- | --- | --- |
| `application/x-parquet` | parquet | `.parquet` |

Key constraints:

- **Maximum file size:** 100 MB per file — a 413 from `create-file-upload` when you declared the size, a 400 from `ingest-file` when you did not.
- **Presigned URL expiry:** 3600 seconds (1 hour).
- **Size-based routing is automatic and invisible.** Files under 50 MB take a synchronous "direct staging" fast path; files 50 MB and larger go through an async Dagster job. Either way you may receive an `operation_id` for SSE monitoring.
- **Rows per file:** capped by tier, at the tier's `max_single_table_rows` — `GET /v1/graphs/{graph_id}/limits` reports it. A file over the cap is refused by `ingest-file` with **413**, since it could never materialize.
- **Filename safety:** `file_name` is a plain name of 1–255 characters: no `/` or `\`, no leading dot, no double quote and no control characters. Anything else is a 400.
- **Table name pattern:** `table_name` must match `^[A-Za-z_][A-Za-z0-9_]*$`.
- **Columns per file:** 1,000, counting each field of a nested column. A wider file is refused by `ingest-file` with **413**.
- **File footer:** at most 4 MB, with no more than 10,000 row groups. A Parquet footer grows with columns times row groups, so a file written in very small row groups can pass this with few rows; write it with larger row groups. `ingest-file` reads only the footer, in a separate process held to the platform's limits on memory and time, and answers **413** for a footer past a limit and **503** with `Retry-After` when the file could not be read just then (retry the same call). `GET /v1/graphs/{graph_id}/limits` reports both limits under `copy_operations`.
- **Parquet only, checked:** a file that cannot be read as Parquet is refused by `ingest-file` with **400** and is not staged.
- **Column names** become staging identifiers, so they follow the same rule: a letter or underscore first, then letters, digits and underscores, up to 128 characters. A parquet file with any other column name is refused by `ingest-file` with **400** (it reads the names from the file footer).

## Inspecting and Managing Files

Files are managed independently of tables. You can list them, inspect per-layer status, and remove them.

**List all files in a graph** (optional `table_name` and `status` query filters):

```bash
curl "https://api.robosystems.ai/v1/graphs/kg1a2b3c4d5e6f7a8b/files" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY"
```

**Get one file with its per-layer pipeline status.** The response includes a `layers` object with `s3`, `duckdb`, and `graph` entries — each carries its own `status`, `timestamp`, `row_count`, and `size_bytes`, so you can see exactly how far a file has progressed:

```bash
curl "https://api.robosystems.ai/v1/graphs/kg1a2b3c4d5e6f7a8b/files/<file_id>" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY"
```

A file's upload status is `pending`, `uploaded` or `deleting` (the enum also defines `failed`, which nothing sets today). Nothing sets it directly — `pending` is minted by `create-file-upload`, `ingest-file` moves it to `uploaded` once the object has passed its checks, and `delete-file` sets `deleting` while a large table is rebuilt without the file. An `ingest-file` call that is refused leaves the file `pending`; fix the cause and call it again, or remove the file with `delete-file`.

**Delete a file** with `POST /v1/graphs/{graph_id}/operations/delete-file`. The file's rows leave staging with it: its staging table is rebuilt from the files that remain, or dropped when none do, and the graph is marked stale. The graph itself keeps the rows until it is rebuilt. Then the database record and the S3 object are removed.

```bash
curl -X POST "https://api.robosystems.ai/v1/graphs/kg1a2b3c4d5e6f7a8b/operations/delete-file" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{ "file_id": "<file_id>" }'
```

The envelope's `result` reports what happened: `status`, `tables_affected`, and `graph_marked_stale`.

- **`status` is `deleted`** when the file is gone. If staging could not be changed the call fails with 503 and nothing is removed, so it can be repeated.
- **`status` is `deleting`** when the files that remain are large (50 MB or more together): the rebuild runs in the background, and the result carries an `operation_id` to follow at `/v1/operations/{operation_id}/stream`. The file is removed when it finishes.
- **A file that is still being loaded is refused with 409.** Delete it once its load has finished.
- **`cascade` in the body is accepted and ignored.** It once chose whether the rows left staging; they always do now.
- **When two files carry the same key, the one uploaded first supplies the row.** Deleting that file hands the row to the next file that carries it.

## Monitoring Async Work

When staging or ingestion runs asynchronously (large files, or `ingest_to_graph: true`), the envelope comes back `status: "pending"` and carries an `operationId`, with the same id repeated as `result.operation_id` alongside a `monitor_url`. Stream progress over Server-Sent Events:

```bash
curl -N "https://api.robosystems.ai/v1/operations/<operation_id>/stream" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY"
```

This is the same operation-monitoring stream used across the platform's write operations.

## Worked Example (End to End)

The example below loads a single `Person.parquet` node file and ingests it in one pass.

```bash
export ROBOSYSTEMS_API_KEY=rfs...   # Settings → API keys at robosystems.ai
export GRAPH_ID=kg...               # from GET /v1/graphs or the app's graph selector

# 1. Request a presigned upload URL (auto-creates the Person table)
RESPONSE=$(curl -s -X POST "https://api.robosystems.ai/v1/graphs/$GRAPH_ID/operations/create-file-upload" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"file_name": "Person.parquet", "content_type": "application/x-parquet", "table_name": "Person"}')

UPLOAD_URL=$(echo "$RESPONSE" | jq -r .result.upload_url)
FILE_ID=$(echo "$RESPONSE" | jq -r .result.file_id)

# 2. Upload the bytes directly to S3 (Content-Type must match step 1)
curl -X PUT "$UPLOAD_URL" \
  -H "Content-Type: application/x-parquet" \
  --data-binary @Person.parquet

# 3. Stage the file and ingest it into the graph
curl -X POST "https://api.robosystems.ai/v1/graphs/$GRAPH_ID/operations/ingest-file" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d "{\"file_id\": \"$FILE_ID\", \"ingest_to_graph\": true}"

# 4. Verify the data landed in the graph
curl -X POST "https://api.robosystems.ai/v1/graphs/$GRAPH_ID/query/cypher" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"query": "MATCH (p:Person) RETURN count(p) AS people"}'
```

For the full request and response schemas (`FileUploadRequest`, `IngestFileOp`, `DeleteFileOp`, `OperationEnvelope`, `GetFileInfoResponse`, `DeleteFileResponse`), see the API reference at [https://robosystems.ai/docs/api](https://robosystems.ai/docs/api).

## Gotchas and Pitfalls

- **Entity graphs are rejected (HTTP 400).** Their data is managed through the extensions pipeline; use `POST /v1/graphs/{graph_id}/operations/materialize` with `{"source": "extensions"}` instead. This is the load-bearing scope boundary for this surface.
- **Shared repositories are rejected (HTTP 403)** on all three operations — they are read-only.
- **Subgraphs are rejected (HTTP 403)** on `create-file-upload` and `ingest-file`. Upload to the parent graph, or load the subgraph with `create-subgraph-import` and `run-subgraph-import`. `delete-file` still works on a subgraph.
- **`table_name` is required** in the `create-file-upload` body. Omitting it returns a 400.
- **Extension must match content type.** A `.csv` uploaded with `application/x-parquet` returns a 400.
- **Filename safety.** A path separator, a leading dot, a double quote or a control character is rejected with 400; the name is capped at 255 characters.
- **`ingest_to_graph: true` takes the graph's materialize lock.** While another materialization of the graph is running, `ingest-file` returns **409** and leaves the upload untouched — retry once it finishes, or stage with `ingest_to_graph: false` and `materialize` later.
- **A declared `file_size_bytes` is binding.** The presigned URL is signed for exactly that length, so a `PUT` of any other size fails at S3.
- **Files over the tier's row cap are rejected (HTTP 413)** at `ingest-file`.
- **You must `PUT` to S3 before calling `ingest-file`.** It runs a `head_object`; if the object is not in S3, it returns 404 ("File not found in S3"). An empty file (size 0 or less) returns 400 ("File is empty").
- **Storage tier limit.** `ingest-file` gates on the **measured instance footprint**, not on the sum of staged bytes — the check is scoped to the parent graph, so a subgraph is measured against its parent's box, and blue/green `-wip`/`-prev` build artifacts are excluded so an in-flight rebuild does not reject an upload the durable footprint can absorb. Over the limit returns HTTP 413; usage that cannot be verified returns HTTP 503 with a `Retry-After: 30` header.
- **Presigned URLs expire in 1 hour.** Re-request the URL if it lapses before you upload.
- **`Content-Type` on the S3 `PUT` must match** the `content_type` used to generate the URL, or S3 rejects the signature.
- **Deleting a file does not change the graph until a rebuild.** The rows leave staging at once and the graph is marked stale; run `materialize` to bring the graph in line.
- **Main graphs are read-only to Cypher.** Verify ingested data with `POST /query/cypher` reads; you cannot write nodes via Cypher on a main graph (subgraphs are writable).

## Self-hosted deployments

On a local stack, `just demo-custom-graph` exercises the entire upload → stage → ingest → query flow end-to-end against a real schema and is the canonical runnable reference for the multi-file flow. It creates a custom graph, generates parquet node and relationship files, uploads them, stages them, materializes the graph, and runs a few verification queries — seven steps in all, finishing with document indexing and a `knowledge` subgraph that exercises structured and semantic memory. See [Local Development](Local-Development.md).

## Related Documentation

**Guides:**

- **[Custom Graph Schema](Custom-Graph-Schema.md)** - Design the schema and tables that file uploads populate
- **[Search and AI Retrieval](Search-and-AI-Retrieval.md)** - Query the loaded graph with MCP tools (`read-graph-cypher`, `get-graph-schema`) after ingest
- **[Document Management](Document-Management.md)** - For markdown documents on any user graph (the contrasting surface; this page is bulk tabular data)

**Codebase Documentation:**

- **[Operations](https://github.com/RoboFinSystems/robosystems/blob/main/robosystems/operations/README.md)** - Business workflow orchestration, including OLTP→OLAP materialization
- **[Graph API](https://github.com/RoboFinSystems/robosystems/blob/main/robosystems/graph_api/README.md)** - LadybugDB staging tables, query, and materialize endpoints
- **[API reference](https://robosystems.ai/docs/api)** - API reference with machine-readable OpenAPI spec

## Support

- [Issues](https://github.com/RoboFinSystems/robosystems/issues)
- [Technical docs](Home.md)
- [Projects](https://github.com/orgs/RoboFinSystems/projects)
- [Discussions](https://github.com/orgs/RoboFinSystems/discussions)
