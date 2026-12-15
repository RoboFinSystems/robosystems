# Adapters

External service integrations: API clients, data transformation, and — for
shared repositories — a manifest declaring the repository's configuration. Each
adapter is self-contained, and Dagster assets drive them.

## Two kinds

**Shared repository adapters** ([`sec/`](sec/README.md)) serve platform-wide
public data. They carry a `manifest.py` declaring identity, billing plans, rate
limits, endpoint access, and credit costs. The manifest is the single source of
truth; `config/shared_repositories.py` collects manifests and exposes the query
API used by billing, middleware, and operations.

**Private adapters** (`quickbooks/`, `netsuite/`, `mercury/`, `plaid/`) integrate a per-user external
service. They have a client and a Dagster pipeline but no manifest, because they
operate on individual user graphs rather than shared platform data.

## The manifest pattern

A `SharedRepositoryManifest` (defined in `base.py`) declares:

| Field | Purpose |
|-------|---------|
| `id`, `name`, `description` | Identity — `id` doubles as the `graph_id` |
| `data_source_type`, `data_source_url`, `sync_frequency` | Data source metadata |
| `schema_type`, `schema_extensions` | Graph schema configuration |
| `has_semantic_enrichment` | MCP capability flag |
| `plans` | Billing plans: pricing, credits, features |
| `rate_limits` | Per-plan limits (queries, MCP, agent, downloads) |
| `allowed_endpoints`, `blocked_endpoints` | Endpoint access control |
| `credit_costs` | Per-operation credit costs |
| `graph_tier`, `graph_instance_id` | Infrastructure placement |

The import chain avoids circular dependencies, and it only works because
`base.py` imports nothing from the rest of the codebase:

```
config/shared_repositories.py → adapters/{name}/manifest.py → adapters/base.py
```

The registry loads manifests lazily, on first access. Importing a manifest at
module scope from anywhere in the registry's own import path will reintroduce
the cycle.

## The adapters here

**SEC EDGAR** — XBRL financial filings, a shared repository. Clients, XBRL
processors, inline semantic enrichment, offline knowledge artifacts, canonical
taxonomy mappings, and a full Dagster pipeline. See
[`sec/README.md`](sec/README.md).

```python
from robosystems.adapters.sec import XBRLGraphProcessor
from robosystems.adapters.sec.client.edgar import edgar_client

filings = edgar_client().list_filings("0000320193", forms=["10-K"])
```

```bash
just sec-load NVDA 2025
```

**QuickBooks** — small business accounting, structured as a dbt-on-DuckDB ELT
pipeline:

- `client/api.py` — `QBClient`, the OAuth-authenticated QuickBooks Online API
  client. The only symbol exported from the package `__init__.py`.
- `pipeline/` — Dagster ELT: `extract.py` (CDC plus SyncToken delta sync),
  `transform.py` (invokes the dbt models), `load.py` (inserts the resulting
  DuckDB tables into the extensions PostgreSQL tenant schema), `event_action_mapping.py` (QB
  transaction types → REA event/action), `configs.py`, `jobs.py` (`qb_sync_job`),
  `utils.py`.
- `dbt/` — staging and ledger models transforming raw QuickBooks data into the
  RoboLedger schema (transactions, entries, line items, elements, agents,
  dimensions).

```python
from robosystems.adapters.quickbooks import QBClient  # the only export

client = QBClient(realm_id="123456", qb_credentials=credentials)
```

QuickBooks-connected graphs support outbound write-back governed by
`Connection.write_policy` (`native` / `qb_authoritative` / `shadow` / `hybrid`,
the last reserved and not implemented; QB defaults to `qb_authoritative`). Under
`shadow`, QuickBooks stays the book of record and RoboSystems only observes it:
nothing publishes, the close posts nothing locally, and its drafts become
expectations compared with what QuickBooks holds. Otherwise, locally-authored
events push back through the `execute-event-block` operation, which stamps `metadata.qb_external_id` so the
next CDC delta sync de-duplicates against the source. The close-review outbox
surfaces `will_publish_to_qb` on the period-drafts read, so a user sees what
closing a period will write to QuickBooks before committing.

**NetSuite** — the general ledger of a NetSuite account, on QuickBooks' shape:
it keeps the group parent's books and runs the same dbt-on-DuckDB ELT into the
extensions tenant schema. Behind `CONNECTION_NETSUITE_ENABLED` (off by default).

- `client/` — `NetSuiteClient` over REST and SuiteQL (`suiteql.py`: literal
  quoting and a keyset pager). Credentials are a user's sign-in
  (`authcode.py`: authorization code grant with PKCE on a public client, so the
  deployment holds no client secret) or the deployment's own `NETSUITE_*`
  secrets (`auth.py`: OAuth 2.0 client credentials or token-based auth).
  `token_store.py` refreshes a stored grant under the credential row's lock
  and marks the connection `needs_reauth` when NetSuite refuses it.
- `pipeline/` — Dagster ELT, job `ns_sync`: `extract.py` (SuiteQL reads, full
  then modified-since from a watermark of NetSuite's own `lastmodifieddate`),
  `transform.py` (the dbt models), `load.py`, and `changes.py` (deletions and
  zero-amount voids retract unposted rows; a posted one becomes a reconciling
  item). It refuses an account with several subsidiaries, a non-USD
  subsidiary and multi-book lines unless the connection names a subsidiary
  or accounting book.
- `writeback.py` — journal entry write-back when the connection's policy is
  `qb_authoritative` (NetSuite starts `shadow`): one `journalentry` per draft
  entry, upserted by external id `RL-<entry id>` with `replace=line`, so a
  retry updates rather than duplicates. Accounts that require a segment,
  class or department on every journal take per-connection field defaults
  (`journal_fields`, `line_fields`).

See [Connecting NetSuite Locally](../../docs/technical/Connecting-NetSuite-Locally.md)
and [NetSuite Sync and Write Policy](../../docs/technical/NetSuite-Sync-and-Write-Policy.md).

**Mercury** — the bank as a first-class source. A bank feed is native
accounting: it captures every posted bank transaction into the ledger inbox of
books the tenant keeps natively, with a Tier-0 account suggestion attached, and
authors no chart, no elements and no GL rows. The provider guard
(`operations/connection_service.py`) rules per entity: it refuses a feed that
would land on the group parent while QuickBooks is live, since QuickBooks keeps
the parent's books (a subsidiary's feed is fine), and a feed for an entity with
no chart of accounts.

- `client/api.py` — `MercuryClient` over a `TokenSource`: the partner OAuth
  client's rotating tokens (`ConnectionTokenSource`, which writes the rotated
  refresh token back immediately and flips `needs_reauth` only on
  `invalid_grant` / `invalid_scope` / `invalid_client`) or a personal read-only
  key (`StaticToken`, self-hosted deployments only).
- `pipeline/` — one Dagster asset, `mercury_feed` in job `mercury_sync` (`assets.py`): pull →
  link or create one chart account per bank account → `transform.py`
  (transactions → captured events; internal transfers paired into one event;
  `tier0.py` hints from `glAllocations`, the custom category and
  `mercuryCategory`) → `load.py`. Failures at every stage are recorded on the
  connection; the job retries three times.

```python
from robosystems.adapters.mercury import MercuryClient
from robosystems.adapters.mercury.client import StaticToken

client = MercuryClient("https://api-sandbox.mercury.com/api/v1", StaticToken(token))
transactions = client.transactions(since=date(2026, 1, 1))
```

Disconnect runs the deletion the partnership's data agreement promises
(`purge_bank_feed`): captured feed rows are hard-deleted, Mercury payload keys
are scrubbed from posted ones, and the credential bundle is emptied.

**Plaid** — the aggregator bank feed, on the same contract. One connection per
Plaid Item (one institution login), connected through Plaid Link inside the
app: `POST .../oauth/init` returns a `link_token`, and Link's `public_token`
completes the connection through `POST .../oauth/callback/plaid`. A login that
breaks marks the connection `needs_reauth`, and init then opens Link in update
mode on the same Item.

- `client/api.py` — `PlaidClient`: Link tokens, the public-token exchange,
  accounts, the `/transactions/sync` cursor, Item removal.
- `pipeline/` — one Dagster asset, `plaid_feed` in job `plaid_sync`: sync the
  cursor → link or create a chart account per cash and card account →
  `transform.py` (posted transactions → captured events; transfer legs paired
  across accounts within three days; `tier0.py` hints from Plaid's
  personal-finance category) → `load.py` (removed lines deleted while unposted
  and flagged as reconciling items once posted; a leg that posts on a later
  sync merges with its waiting partner) → the cursor advances after commit.
  Only a dead run worker is retried; a failed body is not.

**The bank-feed lane** (`bank_feed/`) is what both feeds share: the hint
vocabulary (with the names the shipped chart templates use), the chart index,
link-or-create, the event-block load, and the sync-result bookkeeping. A third
feed brings its client, its category table and its transform.

## Adapter structure

1. **Client** — API connection and authentication
2. **Processors** — transformation for graph ingestion
3. **Manifest** — shared repositories only
4. **Enrichment** — optional, inline semantic enrichment during processing
5. **Knowledge** — optional, offline corpus-level artifact generation
6. **Taxonomy** — optional, canonical concept and structure mappings
7. **Models** — optional, service-specific data models

Adding a shared repository adapter: create `adapters/{name}/`, write
`manifest.py` with a `SharedRepositoryManifest`, add the import and `_register()`
call to `_load_manifests()` in `config/shared_repositories.py`, add
`client/{api}.py` and `processors/{type}.py`, add `pipeline/` exposing
`get_dagster_components()` (copy the shape from
[`sec/pipeline/`](sec/pipeline/README.md)), export from `__init__.py`, add tests
under `tests/adapters/{name}/`, and import the pipeline in
`dagster/definitions.py`.

A private adapter is the same minus the manifest and the registry registration;
the pipeline is optional.

## Custom data sources: integrations first

**The supported route for connecting your own data source is an integration, not
an in-core adapter.** An integration is a program in its own repository that
writes through the public API with an API key — start from
[`robosystems-integration-template`](https://github.com/RoboFinSystems/robosystems-integration-template),
and see
[`robosystems-marketing-integration`](https://github.com/RoboFinSystems/robosystems-marketing-integration)
for a working one. Integrations survive every platform release, work identically
against managed and self-hosted deployments, and hold their own source
credentials. The platform's own adapters land in the same model: the QuickBooks
adapter writes the same `Event` shape and commits it through the same handler
engine an integration's events run on, and the bank feeds go through the
event-block kernel's create path.

This directory is maintained by the platform team. Both classes of adapter keep
expanding, but platform-operated deployments run an unmodified core, so it is not
a contribution surface for custom sources. To request native support for a
source, open a [discussion](https://github.com/orgs/RoboFinSystems/discussions).

## Custom adapters on self-hosted forks

If you fork this repository and run your own deployment on your own
infrastructure, this directory is a merge boundary. In-core additions belong in
the `custom_*` namespace, which upstream never touches, so updates merge without
conflict:

```
adapters/
├── sec/           # upstream maintains
├── quickbooks/    # upstream maintains
├── mercury/       # upstream maintains
├── plaid/         # upstream maintains
├── bank_feed/     # upstream maintains
└── custom_*/      # yours; upstream never touches
```

Create `adapters/custom_myservice/` with the same client/processors/pipeline
shape, expose `get_dagster_components()` returning assets, jobs, sensors, and
schedules, and import the pipeline in `dagster/definitions.py` (see the
`# FORK:` comment). Then:

```bash
git remote add upstream https://github.com/RoboFinSystems/robosystems.git
git fetch upstream
git merge upstream/main
```

Even on a self-hosted deployment, consider the integration route first — it
needs no fork at all.

## Related

- [`sec/README.md`](sec/README.md) — SEC adapter
- [`sec/pipeline/README.md`](sec/pipeline/README.md) — SEC Dagster orchestration
- [`../dagster/README.md`](../dagster/README.md) — pipeline orchestration patterns
- [`../schemas/README.md`](../schemas/README.md) — graph schema definitions
- [`../config/README.md`](../config/README.md) — shared repository registry
