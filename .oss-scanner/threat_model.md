# Threat model

`SECURITY.md` at the repository root describes the controls this project implements: read it for
how authentication, roles, tenancy, query analysis and rate limiting are meant to work. This file
says which boundaries matter, how we rate a finding, and what to leave alone.

## What this project does and where untrusted input enters

RoboSystems is a multi-tenant financial knowledge-graph platform, deployed as a hosted service at
api.robosystems.ai. Every customer graph is its own LadybugDB database (and, for the RoboLedger and
RoboInvestor extensions, its own PostgreSQL schema selected with `SET search_path`). A FastAPI
application in `robosystems/` serves the REST API (`/v1`), the per-graph GraphQL and operations
surface (`/extensions`), the MCP servers, an OAuth 2.1 authorization server for MCP clients, SCIM
provisioning and an internal admin API (`/admin/v1`). A separate Graph API microservice
(`robosystems/graph_api/`) fronts the LadybugDB databases and is reachable only from inside the
deployment, behind its own key. Dagster jobs (`robosystems/dagster/`) run ingestion, materialization
and maintenance.

Who calls it, from least to most trusted:

- **Unauthenticated internet clients**: registration, login, password reset, passkeys, OAuth
  discovery and registration, public status and docs.
- **Authenticated users**, by browser JWT, API key (optionally scoped to one graph) or OAuth access
  token (bound to one graph and one MCP resource). Each holds an org role (owner, admin, member) and
  a role per graph (admin, member, viewer). They are trusted with exactly what their roles grant.
- **Subscribers to shared repositories** (the public SEC graph `sec`): read-only on shared data, never
  writers.
- **Content an AI operator or MCP client reads**: graph contents, filings and documents, which may
  carry instructions aimed at a model.
- **Third-party data**: SEC EDGAR filings (XBRL, inline XBRL, HTML) and taxonomy files parsed by the
  ingestion pipeline; files users upload (parquet, CSV, JSON, report bundles); responses from
  QuickBooks, Plaid and Mercury.
- **Operators**: the admin API, the admin CLI, Dagster and infrastructure. Trusted.

The defects we most want found cross one of these boundaries:

- **Tenant isolation**: any caller reading or changing another org's graph, subgraph, ledger schema,
  documents, files, connections, billing or users, by any path, including GraphQL, MCP tools,
  operations, search, backups, presigned URLs and caches.
- **Authorization within a tenant**: a viewer writing, a member performing an admin operation, a
  graph-scoped key or OAuth token reaching a graph it is not bound to, a non-owner changing org
  membership or billing.
- **Authentication**: bypassing login, MFA or passkeys; token, key or session confusion (an MFA
  challenge or SSO handoff token accepted as a session, a revoked token or key still accepted);
  OAuth flaws (redirect URI, PKCE, code or refresh-token reuse, resource binding); SCIM tokens
  accepted elsewhere, or the reverse.
- **The read-only query surfaces**: a write, schema change, procedure call or file access through
  a path that is meant to run read-only Cypher, SQL or GraphQL; Cypher or SQL injection through any
  parameter that reaches a query.
- **Server-side request forgery** from any feature that fetches a URL (OAuth client metadata
  documents, connectors, file ingestion), and path traversal from any feature that names a file or
  S3 key.
- **Parsing untrusted data**: XML external entities, decompression bombs or code execution while
  parsing filings, taxonomies or uploads.
- **Secret exposure**: connector credentials, API keys, OAuth tokens, password hashes or other
  tenants' data in responses, errors, logs or caches.
- **Billing**: consuming AI credits without being charged, or charging another org.

## Components that matter most / least

Most:

- `robosystems/middleware/auth/`, `robosystems/routers/auth/`, `robosystems/routers/oauth/`,
  `robosystems/operations/oauth_server/`, `robosystems/routers/scim/`: authentication.
- `robosystems/models/core/graph/graph_user.py`, `robosystems/graphql/auth.py`,
  `robosystems/middleware/extensions.py`, `robosystems/middleware/graph/`: role resolution and the
  per-graph checks every surface relies on.
- `robosystems/db/` and `robosystems/models/extensions/`: schema-per-graph tenancy.
- `robosystems/security/`: the Cypher analyzer, input validation, error handling.
- `robosystems/routers/graphs/`, `robosystems/routers/extensions/`, `robosystems/graphql/`,
  `robosystems/middleware/mcp/`: every route and tool that takes a `graph_id`.
- `robosystems/graph_api/`: the internal Graph API and its key check.
- `robosystems/operations/`: the business logic all surfaces delegate to.
- `robosystems/adapters/`: parsing third-party data and calling connectors.

Least: `tests/`, `examples/`, `benchmarks/`, `bin/`, `docs/`, `frameworks/` (data, not code),
`migrations/`, `cloudformation/` (reviewed by our own posture audits), and `compose.yaml` and the
`.env*.example` files, whose values are local-development defaults.

## How to exercise it

The repository is at `/src`; `uv sync` installed the development environment into `/src/.venv`,
which is on `PATH`, and `uv` is set not to re-sync or reach the network.

- Start PostgreSQL and Valkey in every new shell: `/src/.oss-scanner/services.sh`. The extensions
  database is already migrated; the platform database is built by the test fixtures.
- Tests: `cd /src && pytest tests/<path> -q -o addopts=""` (`pytest.ini` sets the environment; its
  default `addopts` stops at the first failure). Add `-n 4` for a large directory. Tests that need
  S3 (SeaweedFS at `localhost:8333`) or a deployed environment (`@pytest.mark.isolation`) do not run
  here; leave them.
- Authorization defects are best shown as a route test: a FastAPI `TestClient` authenticated as a
  user with a lower role, or in another org, that gets a 200 where it should get a 403 or 404.
  `tests/routers/`, `tests/graphql/` and `tests/security/test_graph_access_control.py` show the
  fixtures for users, orgs, graphs and API keys.
- Feature flags default in `robosystems/config/env.py`. Say whether a finding needs a flag turned
  on that is off by default.

## How you rate severity

- **Critical**: an unauthenticated client reads or changes any tenant's data, takes over an account,
  or runs code on the API, worker or Graph API; any authenticated user reads or changes another
  org's graph data, ledger, documents or credentials in bulk; a write through the shared `sec`
  repository.
- **High**: cross-tenant access to a single record or to metadata that names another tenant's
  data; privilege escalation within an org (viewer to writer, member to admin, a scoped key or
  OAuth token reaching another graph); a write or file read through a read-only query surface;
  SSRF that reaches internal services or instance metadata; disclosure of credentials, tokens or
  keys; XXE or code execution while parsing a filing or upload.
- **Medium**: bypassing AI credit charges; an authenticated user degrading the service for other
  tenants (memory, worker or shared-instance exhaustion); bypassing a rate limit on the
  authentication endpoints; account or email enumeration; stored content that executes script in
  the Swagger page at `/`.
- **Low**: missing hardening without a demonstrated impact; verbose errors that reveal no secrets
  or tenant data; self-only denial of service.

An authorization defect is rated by what the attacker reaches, not by how unusual the request is.
A defect reachable only with a feature flag that is off by default drops one level.

## Anything to leave alone

- A user running an expensive query against their own graph: every graph runs on its own dedicated
  instance, and slowing yourself down is not a vulnerability.
- Values in `pytest.ini`, `compose.yaml`, `.env*.example` and `tests/`: these are test and local
  defaults, never production secrets.
- Rate limiting, CAPTCHA and billing being off in the test configuration.
- Prompt injection whose only effect is on the same user's own graph, inside the permissions they
  already hold.
- Bugs inside LadybugDB, Arelle or other dependencies with no RoboSystems-specific path to them:
  report those upstream.
- Operator-only surfaces (admin API, admin CLI, Dagster) used by an operator.
