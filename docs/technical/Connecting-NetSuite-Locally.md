# Connecting NetSuite Locally

This tutorial connects a NetSuite account to a **self-hosted** RoboSystems stack, from creating the integration record in NetSuite to watching the first sync run. It covers the integration record, the https callback and tunnel, the environment, the sign-in, and what the sync pipeline does on your machine.

> The NetSuite adapter lives in `robosystems/adapters/netsuite` and is switched off unless `CONNECTION_NETSUITE_ENABLED=true`. It is not available on the hosted platform. This page connects through the API, which works whether or not your roboledger-app build has a NetSuite connect screen.

What happens *after* a connection exists is documented once:

- **[NetSuite Sync and Write Policy](NetSuite-Sync-and-Write-Policy.md)**: sync windows, what a sync loads, deletions and voids, write policy and journal-entry write-back
- **[Chart of Accounts Mapping](Chart-of-Accounts-Mapping.md)**: auto-map on first sync, correcting a mapping
- **[Period Close](Period-Close.md)**: closing the synced books

## Table of Contents

- [Overview](#overview)
- [Two Ways to Authenticate](#two-ways-to-authenticate)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [The Integration Record](#the-integration-record)
- [Environment Configuration](#environment-configuration)
- [Connecting Your First Account](#connecting-your-first-account)
- [What Happens Under the Hood](#what-happens-under-the-hood)
- [Troubleshooting](#troubleshooting)
- [Related Documentation](#related-documentation)

## Overview

Connecting NetSuite works the way connecting QuickBooks does:

1. **Sign in.** A user signs in to their NetSuite account and consents. RoboSystems stores that user's grant on the connection, encrypted with `CONNECTION_CREDENTIALS_KEY`, and refreshes it as it expires.
2. **Sync.** A Dagster job (`ns_sync`) reads the account with SuiteQL, normalizes it with dbt, and loads it into the graph's tenant schema in the extensions database.
3. **Materialize, map, report.** From here on nothing is NetSuite-specific: the stale-graph sensor projects the data into LadybugDB, the MappingOperator maps the chart of accounts on the first sync, and statements and the close read the synced ledger.

A connection mirrors NetSuite (`shadow`) until its write policy is changed. Nothing is written to NetSuite until then. See [Write Policy](NetSuite-Sync-and-Write-Policy.md#write-policy).

## Two Ways to Authenticate

| `credential_source` | Who signs in | Setup | When to use |
| --- | --- | --- | --- |
| **`oauth`** (default) | Each user, per connection, at NetSuite's own login page | One integration record with **Authorization Code Grant** and **Public Client**; an https callback | The normal path. Like QuickBooks: the deployment holds a client id, each client connects their own account |
| **`env`** | Nobody: the deployment's own credentials | `NETSUITE_ENV_CREDENTIAL_CONNECTIONS_ENABLED=true`, plus `NETSUITE_AUTH_TYPE=m2m` (OAuth 2.0 client credentials, certificate) or `tba` (token-based auth) in `.env` | A single-account self-hosted deployment, or a scripted setup with no browser. Off by default: with it on, every graph owner's connection would use the deployment's one integration, so a multi-tenant deployment leaves it off and connections that ask for `env` are refused |

The sign-in uses the **authorization code grant with PKCE** and a public client, so the deployment holds no NetSuite client secret. Oracle is retiring token-based auth for new integrations from NetSuite 2027.1, so prefer `oauth` or `m2m` for anything new.

## Prerequisites

1. **Complete the base local setup** so `just start` works: see [Local Development](Local-Development.md) and [Bootstrap Guide](Bootstrap-Guide.md). On Windows, see [Windows Setup (WSL2)](Windows-Setup-with-WSL2.md).
2. **Run a build that has the NetSuite adapter.** If `.env` sets `ROBOSYSTEMS_IMAGE=robofinsystems/robosystems:latest` (and `ROBOSYSTEMS_PULL_POLICY`) and that image predates the adapter, comment them out and run `just rebuild` so the services run your checkout.
3. **A NetSuite account you administer**, ideally a sandbox (account id ending in `_SB1`). Under **Setup → Company → Enable Features → SuiteCloud**, turn on **REST Web Services** and **OAuth 2.0**.
4. **A role that can run SuiteQL through REST web services.** It needs the **REST Web Services** and **Log in using OAuth 2.0 Access Tokens** permissions, read access to the records the sync reads (accounts, transactions, subsidiaries, entities, accounting periods), **Deleted Records** (View) so the sync can see deletions, and **Make Journal Entry** (Create/Edit) if you will turn on write-back. The sign-in refuses a role that can't query and revokes its grant.
5. **An https callback address.** NetSuite only redirects to `https://` addresses. Locally, the simplest is an address nothing serves, such as `https://localhost:8443/netsuite/callback`: the browser shows "can't reach this page", but its address bar holds the `code`, `state` and `company` you need (see step 4 of [Connecting Your First Account](#connecting-your-first-account)). For a page that really loads, use a tunnel (ngrok or cloudflared, set up as in [Connecting QuickBooks Locally](Connecting-QuickBooks-Locally.md#path-b--production--public-tunnel)).

## Quick Start

```bash
# 1. NetSuite: Setup → Integration → Manage Integrations → New
#    Authorization Code Grant + Public Client, scope REST Web Services,
#    Redirect URI = https://localhost:8443/netsuite/callback (or your tunnel's)
#    Save, and copy the Client ID (a public client has no secret)

# 2. robosystems/.env
CONNECTION_NETSUITE_ENABLED=true
NETSUITE_OAUTH_CLIENT_ID=<client id from the integration record>
EXTRA_CORS_ORIGINS=https://localhost:8443

# 3. Start (or restart) the stack
just start

# 4. Create the connection, start the sign-in, open the URL it returns
#    (see "Connecting Your First Account" below)
```

## The Integration Record

In NetSuite, **Setup → Integration → Manage Integrations → New**:

| Field | Value |
| --- | --- |
| **Name** | Anything, such as `RoboSystems (local)` |
| **State** | Enabled |
| **Token-Based Authentication** | Off (unless you use `env` with `tba`) |
| **Authorization Code Grant** | On |
| **Public Client** | On |
| **Redirect URI** | `https://localhost:8443/netsuite/callback`, or your tunnel's callback page |
| **Scope** | REST Web Services |
| **Refresh Token Validity / Maximum Time for Token Rotation** | Up to 720 hours. A public client's refresh token rotates on every refresh; the whole chain ends when the rotation limit is reached, and the user signs in again |
| **Consent Policy** | Ask First Time |

Save and copy the **Client ID** shown once on the confirmation page. A public client has no secret to copy.

### One record per account (until a SuiteApp ships the record)

An integration record's client id only works in the account that created it. To connect several NetSuite accounts before the record ships in a SuiteApp, each account's administrator creates their own record as above, with this deployment's callback address as its Redirect URI, and enters its **Client ID** when connecting (the **Integration client ID** field on the connect screen, or `client_id` in `netsuite_config`). The connection keeps that client id for the sign-in, every token refresh and the revoke. `NETSUITE_OAUTH_CLIENT_ID` is then optional: it is the default for a connection that gives none, and without it the connect screen requires the field.

The redirect URI must match, character for character, the one the sign-in sends. It is the page NetSuite sends the browser back to with `code`, `state` and `company` in the query string. Its origin must also be in `EXTRA_CORS_ORIGINS`: the sign-in refuses a redirect to an origin the deployment doesn't allow.

## Environment Configuration

In `robosystems/.env`:

```bash
CONNECTION_NETSUITE_ENABLED=true

# Sign-in (credential_source: oauth)
NETSUITE_OAUTH_CLIENT_ID=<client id>

# The callback's origin (https://localhost:8443, or the tunnel's)
EXTRA_CORS_ORIGINS=https://localhost:8443

# Connection credentials are stored encrypted with this key
CONNECTION_CREDENTIALS_KEY=<a Fernet key>
```

Generate the Fernet key with:

```bash
uv run python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

For `credential_source: env` instead, set `NETSUITE_AUTH_TYPE` and its fields (see `.env.example`):

```bash
NETSUITE_AUTH_TYPE=m2m
NETSUITE_CLIENT_ID=<client id>
NETSUITE_CERTIFICATE_ID=<certificate id from the OAuth 2.0 client credentials mapping>
NETSUITE_PRIVATE_KEY=-----BEGIN PRIVATE KEY-----\n...\n-----END PRIVATE KEY-----
```

Keep the PEM on one line with `\n` escapes. These secrets stay on the deployment: rotating one takes effect at the next sync.

## Connecting Your First Account

Set credentials for the examples:

```bash
API_KEY=$(jq -r .api_key .local/config.json)   # from `just demo-user`
GRAPH_ID=<your graph id>
API=http://localhost:8000/v1/graphs/$GRAPH_ID/connections
```

**1. Create the connection.** It is created `pending_oauth`; nothing talks to NetSuite yet.

```bash
curl -X POST "$API" -H "X-API-Key: $API_KEY" -H "Content-Type: application/json" -d '{
  "provider": "netsuite",
  "entity_id": "<entity id>",
  "netsuite_config": {
    "account_id": "1234567_SB1"
  }
}'
```

On a OneWorld account with more than one non-elimination subsidiary, add `"subsidiary_id"` to load one (it must keep USD books); the sync refuses until it is set. A single-subsidiary account needs nothing. On a Multi-Book account, add `"accounting_book_id"`.

If you will turn on write-back and the account makes fields mandatory on journals (a department, a class, a custom segment), give their values now as `"journal_fields"` and `"line_fields"`. See [Required Fields](NetSuite-Sync-and-Write-Policy.md#required-fields).

**2. Start the sign-in.** Pass the redirect URI registered on the integration record.

```bash
curl -X POST "$API/oauth/init" -H "X-API-Key: $API_KEY" -H "Content-Type: application/json" -d '{
  "connection_id": "<connection id>",
  "redirect_uri": "https://localhost:8443/netsuite/callback"
}'
```

The response's `auth_url` points at `<account>.app.netsuite.com`. The PKCE verifier stays on the server with the `state`; only its challenge goes to NetSuite.

**3. Sign in.** Open `auth_url` in a browser, log in, choose the role, and allow access. NetSuite redirects to your callback with `code`, `state` and `company`.

Run `oauth/init` once per sign-in and open only that link. Each `oauth/init` makes a new PKCE challenge, and the code NetSuite issues belongs to the link it came from: a code from an older link, or from a second tab, is refused at the exchange as `invalid_grant`.

**4. Finish the connection.** Until roboledger-app has a NetSuite callback page, copy the whole address the browser landed on (it may say "can't reach this page"; only the address matters) and post its three values. Pass `company` as `realm_id`:

```bash
curl -X POST "$API/oauth/callback/netsuite" -H "X-API-Key: $API_KEY" -H "Content-Type: application/json" -d '{
  "code": "<code>",
  "state": "<state>",
  "realm_id": "<company>"
}'
```

The code is short-lived, so post it within a minute or two. The callback:

- refuses (409) a sign-in to a different account than the connection's, before the code is exchanged;
- exchanges the code, then proves the role can run SuiteQL, revoking the grant if it can't;
- stores the grant, marks the connection `connected`, makes it the entity's ledger of record, and starts the first sync (full history). If that sync can't be started (Dagster down, say), the sign-in still completes and says so; start the sync from the sync endpoint once Dagster is back.

To sync again later:

```bash
curl -X POST "$API/<connection id>/sync" -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" -d '{}'
```

Follow the run in the Dagster UI at [localhost:8002](http://localhost:8002). The outcome lands on the connection's `metadata.last_sync_result`.

## What Happens Under the Hood

The sync is a three-step Dagster job, `ns_sync`, shaped like `qb_sync`:

```text
┌────────────┐     ┌──────────────┐     ┌─────────┐
│ ns_extract │ ──▶ │ ns_transform │ ──▶ │ ns_load │
└────────────┘     └──────────────┘     └─────────┘
   SuiteQL →         dbt-duckdb          OLTP rows
   raw parquet       staging + marts     PostgreSQL
   + change plan                         (tenant schema)
```

**`ns_extract`** runs SuiteQL through the REST web services `suiteql` endpoint. Reference tables (subsidiaries, accounts, accounting periods, customers, vendors, employees, classes, departments, locations) are read whole each sync. Transaction headers are read for the sync's window by keyset on `id`, and their posting GL lines in chunks of 100 header ids. Amounts come from `transactionaccountingline`, so they are already in the subsidiary's base currency. It also writes a change plan listing deletions (from `deletedrecord`) and voids.

**`ns_transform`** runs `dbt build` on DuckDB: `stg_ns_*` staging models, then the same marts QuickBooks produces (`elements`, `transactions`, `entries`, `line_items`, `agents`, `dimensions`, `company_info`). The data tests `assert_debits_equal_credits` and `assert_unique_identifiers` fail the transform rather than load bad data.

**`ns_load`** hands the marts to the same generic loader QuickBooks uses, under source `netsuite`. Elements, agents and dimensions are upserted, each posting transaction is captured as an event and committed at once (NetSuite has already posted it), the change plan retracts what NetSuite deleted or voided, the sync is recorded, and the watermark advances. The graph is marked stale and materializes like any other.

Chart-of-accounts elements carry the `ns:` prefix, so the QuickBooks queries in [Inspecting the Graph](Connecting-QuickBooks-Locally.md#inspecting-the-graph) work with `starts_with(e.qname, 'ns:')`.

## Troubleshooting

### "NetSuite only redirects to https addresses"

The redirect URI is `http://`. Serve the callback through a tunnel and add the tunnel's origin to `EXTRA_CORS_ORIGINS`.

### `invalid_request` or a redirect error on NetSuite's page

The `redirect_uri` sent to `oauth/init` doesn't match the integration record's Redirect URI exactly (scheme, host, path, trailing slash).

### "NetSuite refused the sign-in. Start the connection again."

NetSuite answered the code exchange with `invalid_grant`. In order of likelihood:

- **More than one sign-in link was open.** The code came from a different `oauth/init` than the one the callback finishes, so the PKCE verifier doesn't match. Run `oauth/init` once, open only that link, and finish straight away.
- The code expired (it lasts about a minute) or was already posted once.
- The `redirect_uri` differs from the integration record's.

NetSuite's **Setup → Users/Roles → View Login Audit Trail** (add the *Detail* column) shows the reason for each refused exchange.

### "The NetSuite role you signed in with cannot run SuiteQL"

The role lacks **REST Web Services** or read access to the records the sync reads. Fix the role and sign in again. No grant was kept.

### 409: "You signed in to another NetSuite account"

The browser was logged in to a different account than the connection's `account_id`. Sign in to the right account, or create a second connection for the other one.

### The connection went `needs_reauth`

NetSuite refused the refresh token (revoked, expired, or the role changed). Run `oauth/init` and the callback again on the same connection. Its books and sync history stay in place.

### "must all keep USD books" or a multi-book refusal

The account has more than one subsidiary (`SubsidiaryRequiredError`), a non-USD subsidiary, or more than one accounting book. Set `subsidiary_id` to one USD subsidiary, and `accounting_book_id` on a Multi-Book account.

### The first sync fails with `JobNotFoundError: ns_sync` or `No module named robosystems.dagster`

After a restart of Docker Desktop (a reboot, say), the Dagster containers can come up before the source folder is mounted into them, so they can't load the job definitions. Run `just restart`, then start the sync again.

### NetSuite isn't offered as a provider

`CONNECTION_NETSUITE_ENABLED` isn't `true`, or the stack is running an image without the adapter instead of your checkout (see [Prerequisites](#prerequisites)).

## Related Documentation

- [NetSuite Sync and Write Policy](NetSuite-Sync-and-Write-Policy.md)
- [Connecting QuickBooks Locally](Connecting-QuickBooks-Locally.md): tunnels in detail
- [Connections and Bank Feeds](Connections-and-Bank-Feeds.md)
- [Chart of Accounts Mapping](Chart-of-Accounts-Mapping.md)
