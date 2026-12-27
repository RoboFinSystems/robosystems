# Authentication & API Keys

API keys, browser sessions, and MCP OAuth: how each authenticates to the RoboSystems API, and how roles and graph membership decide what it reaches. The one rule to internalize up front: backend and programmatic access uses the `X-API-Key` header, JWT/Bearer tokens are a frontend concern, and OAuth 2.1 is how MCP clients sign in (covered on [AI Operators & MCP](AI-Operators-and-MCP.md#connecting-from-mcp-clients)).

> **Running your own stack?** Every example here works against a local deployment: use `http://localhost:8000` and the key from `just demo-user`. See [Local Development](Local-Development.md).

## Three Authentication Methods at a Glance

RoboSystems has three doors into the same building. All resolve to the same `User`; they differ in who carries the credential, how it is issued, and — for OAuth — what it can reach.

| Method | Who uses it | Header | Where it comes from | Lifecycle |
| --- | --- | --- | --- | --- |
| **API key** | Scripts, `curl`, MCP clients, SDKs, CI | `X-API-Key` | **Settings → API keys** at robosystems.ai | Long-lived; you revoke or expire it explicitly |
| **JWT / Bearer** | The browser frontends (robosystems-app, roboledger-app, roboinvestor-app) | `Authorization: Bearer …` | `POST /v1/auth/login` issues a token | Short-lived, auto-refreshed by the frontend session layer |
| **OAuth 2.1 bearer** | MCP clients that run a consent flow — claude.ai, Claude Code, ChatGPT, Cursor, VS Code, the Docker MCP Toolkit | `Authorization: Bearer rfso…` (opaque; accepted by the MCP routes only) | The client discovers the authorization server from `https://api.robosystems.ai/v1/mcp`, you sign in, and the consent screen picks the graph — see [AI Operators & MCP](AI-Operators-and-MCP.md#connecting-from-mcp-clients) | 1-hour access token, 90-day refresh token rotated on use; scoped to the one graph chosen at consent; revoke with `POST /v1/oauth/revoke` or from [Connected Apps](#connected-apps) |

For everything in this guide — `curl`, MCP, SDK smoke tests — use the API key. You never need to call `login` for backend testing, and OAuth is the browser-driven sign-in an MCP client runs for you.

Those three are the *credentials*. How a person proves who they are to get a JWT in the first place is a separate, configurable question: password, passkey, or an enterprise identity provider. A deployment publishes its own answer at `GET /v1/auth/providers` — see [Login Methods](#login-methods) below.

## Table of Contents

- [Overview](#overview)
- [Prerequisites](#prerequisites)
- [Getting an API Key](#getting-an-api-key)
- [The X-API-Key Path](#the-x-api-key-path)
- [Worked Examples](#worked-examples)
- [API Key Lifecycle](#api-key-lifecycle)
- [Connected Apps](#connected-apps)
- [Graph-Scoped Access](#graph-scoped-access)
- [Organizations and Roles](#organizations-and-roles)
- [Graph Membership](#graph-membership)
- [The JWT / Bearer Boundary](#the-jwt--bearer-boundary)
- [Accounts, Passwords, and Registration](#accounts-passwords-and-registration)
- [Login Methods](#login-methods)
- [Passkeys and MFA](#passkeys-and-mfa)
- [Enterprise SSO (OIDC)](#enterprise-sso-oidc)
- [The Internal Cross-App SSO Bridge](#the-internal-cross-app-sso-bridge)
- [Troubleshooting](#troubleshooting)
- [Related Documentation](#related-documentation)
- [Support](#support)

## Overview

Authentication in RoboSystems is credential-in-header, validated by a FastAPI dependency before any handler runs. Anonymous access is limited to the health probe (`GET /v1/status`), the public offering (`GET /v1/offering`), and the pre-login auth flow — registration, login, password reset, email verification, invitation preview, the password policy, the auth-provider posture, and the CAPTCHA config. Everything else requires a valid credential. A request carries either an `X-API-Key` header (programmatic) or an `Authorization: Bearer` header (frontend session); both resolve to the same authenticated `User`.

Access is layered. A valid credential authenticates *you*; access to a specific `graph_id` is checked separately by the graph-scoped dependency. That distinction drives the most important status-code rule on the platform: **401 means "no/invalid credential," 403 means "valid user, no access to that graph."** Keep them straight and most auth debugging resolves itself. One exception to know: on a route with a `graph_id` in its URL, an API key that fails validation answers **403**, because the key and the graph are checked in one step (see [Graph-Scoped Access](#graph-scoped-access)).

The full endpoint surface — request/response schemas, every field, every status code — lives in the live [API reference](https://robosystems.ai/docs/api). This page covers the concepts and the day-to-day tasks; it does not re-tabulate the endpoint surface.

## Prerequisites

- A RoboSystems account — sign up at [robosystems.ai/register](https://robosystems.ai/register).
- An API key (next section).
- For the graph-scoped examples, a graph. See [Quick Start](Quick-Start.md) for getting all three.

## Getting an API Key

In the app at robosystems.ai, open **Settings → API keys** and choose **Create**. A key can be scoped to all your graphs or to one graph — see [Choosing a Key Scope](#choosing-a-key-scope). The key starts with `rfs` and is shown once — copy it before you leave the page. Keys can also be created over the API; see [API Key Lifecycle](#api-key-lifecycle).

The examples on this page read the key and a graph id from the environment:

```bash
export ROBOSYSTEMS_API_KEY=rfs...   # Settings → API keys at robosystems.ai
export GRAPH_ID=kg...               # from GET /v1/graphs or the app's graph selector
```

**Important:** `ROBOSYSTEMS_API_KEY` is the same variable name the [MCP bridge](The-MCP-Bridge.md) uses, and it is the pattern across the RoboSystems docs. Keep the key in the environment rather than pasting the literal into commands.

## The X-API-Key Path

For all programmatic access, send your key in the `X-API-Key` header:

```bash
-H "X-API-Key: $ROBOSYSTEMS_API_KEY"
```

The header name is exactly `X-API-Key` (case-insensitive per HTTP, but use this spelling). On each request the auth dependency resolves the key to a `User`, updates the key's `last_used_at`, and attaches the user to the request context. The same header works for REST endpoints, the graph-scoped GraphQL endpoint, and MCP clients.

**Precedence — Bearer wins.** If a request carries *both* an `Authorization: Bearer` header and an `X-API-Key` header, the Bearer token is tried first and takes precedence. If a Bearer header is present it must validate or the request is rejected with 401 — the server does **not** fall back to the API key. The API key path is only taken when no Bearer header is present. This matters when debugging an SDK or browser tool that sets both: a stale Bearer token will 401 even though your API key is good. Strip the `Authorization` header when testing with an API key.

## Worked Examples

### Health Check (Unauthenticated)

`GET /v1/status` is the load-balancer health probe and needs no credential:

```bash
curl https://api.robosystems.ai/v1/status
```

**Output:**

```text
{"status":"healthy","timestamp":"...","details":{"service":"robosystems-api","version":"..."}}
```

Note that the root `/` serves the Swagger UI (HTML), and `/openapi.json` serves the live OpenAPI spec — neither is a health check. Use `/v1/status`.

### Authenticated REST GET (Whoami)

Read your current user with the key from the environment:

```bash
curl -X GET "https://api.robosystems.ai/v1/user" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json"
```

A 200 with your user record confirms the key is valid. A 401 means the key is missing, malformed, expired, or revoked — or that it is graph-scoped, which `/v1/user` does not accept (see [Choosing a Key Scope](#choosing-a-key-scope)).

### List Your Graphs

```bash
curl -X GET "https://api.robosystems.ai/v1/graphs" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json"
```

### Graph-Scoped GraphQL Read

The extensions GraphQL endpoint is graph-scoped at the URL level: the `graph_id` is a path parameter, never a query argument. The same `X-API-Key` authenticates you, and the endpoint validates your access to that specific graph before the resolver runs:

```bash
export GRAPH_ID=kg...               # from GET /v1/graphs or the app's graph selector

curl -X POST "https://api.robosystems.ai/extensions/$GRAPH_ID/graphql" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"query": "{ fiscalCalendar { closedThrough closeTarget } }"}'
```

The `fiscalCalendar` query above is illustrative — substitute any field your deployment exposes. The thing to remember is the URL is the scope:

> Right: `{ entity { … } }` — `graph_id` comes from the URL path.
> Wrong: `{ entity(graphId: "kg_x") { … } }` — GraphQL queries do not take a `graphId` argument.

## API Key Lifecycle

API keys are managed under `/v1/user/api-keys`. The full request/response schemas are in the [API reference](https://robosystems.ai/docs/api); the concepts you need to operate them are below.

### Key Format

A RoboSystems API key is a short literal prefix followed by 64 hex characters. There are two variants:

| Variant | Prefix | Length | Scope |
| --- | --- | --- | --- |
| **Account-wide** | `rfs` | 67 characters | Every graph your user can reach |
| **Graph-scoped** | `rfsc` | 68 characters | One graph (and its subgraphs) |

The prefix difference exists for human and incident legibility only — **the authoritative scope check is the key row's `graph_id`, never the spelling of the prefix.** Keys are stored **hashed** (bcrypt) — never in plaintext. The server cannot show you the raw key after it is created; it only ever exposes the 8-character `prefix` (the key's first eight characters, e.g. `rfs9ce10` or `rfsc9ce1`) used to identify the key in lists.

### Choosing a Key Scope

A graph-scoped key is accepted only on routes that carry its graph's id in the URL: the graph's endpoints under `/v1/graphs/{graph_id}/...`, the extensions operations and GraphQL under `/extensions/...`, and the graph's MCP address. Every other route refuses it with 401 — among them `GET /v1/user`, `GET /v1/graphs`, key and connected-app management, and the `/v1/operations/{operation_id}/...` endpoints. So a graph-scoped key can start an operation that hands off to the background, but it cannot follow that operation's stream or status, cancel it, or resume it.

| You are building | Scope | Why |
| --- | --- | --- |
| An MCP connector, or a tool that works in one graph through synchronous operations and reads | Graph-scoped (`rfsc`) | Reaches one graph and its subgraphs, nothing else |
| A job that starts async operations (backups, materialization, AI Operator runs) and waits for them | Account-wide (`rfs`) | Following an operation goes through `/v1/operations/{operation_id}/...`, which carries no graph id |
| Anything that lists graphs, reads `/v1/user`, manages keys, or works across several graphs | Account-wide (`rfs`) | Those routes carry no graph id |

### Create a Key

Create keys in the app: **Settings → API keys** at robosystems.ai. The route behind that page, `POST /v1/user/api-keys`, takes a signed-in session (`Authorization: Bearer …`) and refuses an API key with `401`: a key reads, renames and revokes keys, but it does not create one. The same holds for the other routes that hand out access — see [what a key cannot do](#what-a-key-cannot-do).

The request fields are `name` (required), `description` (optional), `expires_at` (optional, ISO-8601, must be in the future), and `graph_id` (optional). Supplying a `graph_id` mints a **graph-scoped** key: it works only for that graph and its subgraphs. Omit it for an account-wide key, which reaches every graph your account can. A graph's MCP address accepts either kind; scoping a connector's key to its graph is the safer default.

```json
{
  "name": "CI pipeline key",
  "description": "for nightly smoke tests",
  "expires_at": "2026-12-31T23:59:59Z"
}
```

The response contains the key metadata (`api_key`) plus the raw `key`:

```text
{
  "api_key": {"id": "uak_...", "name": "CI pipeline key", "prefix": "rfs9ce10", ...},
  "key": "rfs<64 hex chars>"
}
```

**Important:** The raw `key` is returned exactly once, at create time. Capture it immediately. After this response you can never retrieve it again — only the `prefix` is visible going forward. If you lose a key, revoke it and create a new one.

### List Keys

```bash
curl -X GET "https://api.robosystems.ai/v1/user/api-keys" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json"
```

Each entry exposes `id`, `name`, `description`, `prefix`, `is_active`, `last_used_at`, `expires_at`, `created_at`, and `graph_id` (the key's graph scope; `null` means account-wide) — but **never** the raw key.

### Update a Key

`PUT /v1/user/api-keys/{api_key_id}` updates mutable metadata (`name` and `description`). Use the `id` (a ULID prefixed `uak`) from the list response:

```bash
curl -X PUT "https://api.robosystems.ai/v1/user/api-keys/uak_..." \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"description": "rotated 2026-06-11"}'
```

### Revoke a Key

```bash
curl -X DELETE "https://api.robosystems.ai/v1/user/api-keys/uak_..." \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json"
```

Revocation deactivates the key and drops its cached validation in the same call, so the key stops working immediately. If that cannot be confirmed, the call answers **503** rather than reporting success — retry it, and the retry re-applies the revocation. For rotation: create the replacement, cut traffic over, then revoke the old key.

## Connected Apps

Each MCP client you authorize over OAuth holds a **grant**: one client, one graph, chosen on the consent screen. Review and revoke them in the app at **User Settings → Connected apps** on robosystems.ai, or over the API:

| Endpoint | Purpose |
| --- | --- |
| `GET /v1/user/oauth/grants` | Your active grants — client name, the graph each reaches, scopes, when you consented, and last use |
| `DELETE /v1/user/oauth/grants/{grant_id}` | Revoke a grant and every access and refresh token minted from it |

```bash
curl "https://api.robosystems.ai/v1/user/oauth/grants" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY"
```

A revoked client's next request fails with 401, and it has to run the consent flow again to reconnect. Revoked grants leave the list — they cannot be reinstated — and revoking one twice succeeds and changes nothing.

## Graph-Scoped Access

Authentication and authorization are separate steps. Your API key authenticates *you* against the platform. Access to a specific graph is a second check performed by the graph-scoped dependency layer: it validates that your user has access to the `graph_id` in the URL before the handler or GraphQL resolver runs.

The practical consequence is the status-code split:

| Status | Meaning | Typical fix |
| --- | --- | --- |
| **401** | No credential, or an invalid/expired/revoked browser session | Check the `X-API-Key` header is present and no stale `Authorization` header rides along |
| **403** | No access to that `graph_id` — or an API key that failed validation | Confirm the key still exists and is active, then that the graph belongs to (or is shared with) your user and the id is correct |

The same key is validated against per-graph access across the REST graph endpoints (`/v1/graphs/{graph_id}/...`), the extensions command and view operations (`/extensions/{domain}/{graph_id}/operations/...`), and a graph's MCP address. On those routes the key and the graph are checked in one step, so a revoked, expired, or mistyped key answers **403** with `Invalid API key or access denied to graph`, exactly as a graph you cannot reach does. The GraphQL endpoint (`/extensions/{graph_id}/graphql`) separates the two: a bad key is **401**, no access to the graph is **403**. See [Graphs and Multi-Tenancy](Graphs-and-Multi-Tenancy.md) for the multi-tenant model and how graph access is granted.

## Organizations and Roles

Every user belongs to an **organization**. The org is the account that owns graphs and carries billing, and it is where "who can do what" is ultimately decided. Registering normally creates a personal org with you as its sole owner; registering through an invitation link joins you to the inviting org instead (see [Registration and invitations](#registration-and-invitations) below).

Organizations are multi-user. A member holds exactly one of three roles:

| Role | What it carries |
| --- | --- |
| **`owner`** | Everything an admin can do, plus checkout, payment methods, and the Stripe customer portal. An org always has at least one owner |
| **`admin`** | Manage members and invitations, view invoices, change org settings, and manage another member's subscriptions |
| **`member`** | Belongs to the org and works in the graphs they have been granted; manages only their own subscriptions |

Two guard rails are worth knowing before you write tooling against this. **Owner promotion and demotion are not available through the member endpoints** — `PUT /v1/orgs/{org_id}/members/{user_id}` rejects both directions with a 400, because transferring ownership needs a dedicated handoff workflow rather than a role flip that could strand an org with no owner. And **no one changes their own role here**: an admin targeting themselves is rejected outright, and an owner targeting themselves runs into the owner guard.

The org surface lives under `/v1/orgs`:

| Endpoint | Purpose |
| --- | --- |
| `GET /v1/orgs` | The organizations you belong to |
| `GET \| PUT /v1/orgs/{org_id}` | Read or update the org (update requires admin or owner; only an owner may change the org type) |
| `GET /v1/orgs/{org_id}/graphs` | The graphs the org owns |
| `GET /v1/orgs/{org_id}/members` | Roster, with each member's role and join date |
| `PUT \| DELETE /v1/orgs/{org_id}/members/{user_id}` | Change a member's role, or remove them (members may remove themselves) |
| `GET /v1/orgs/{org_id}/limits` | Account-level limits, including the graph cap |
| `GET /v1/orgs/{org_id}/usage` | Usage aggregated across every graph in the org (`days` controls the lookback, default 30); admin or owner only |

Removing a member also removes their explicit [graph memberships](#graph-membership) on the org's graphs and cancels the repository subscriptions the org was paying for on their behalf. Admins and owners cannot remove themselves, and an org's last owner cannot be removed. **If the org was the person's last, removal deactivates the account**: their sessions end and their API keys and OAuth tokens are revoked. A platform administrator can reactivate it; nothing old resumes, so the person signs in and creates keys again.

### The invitation flow

Adding someone to an org is an invitation, not a direct write — there is no endpoint that attaches an existing account to an org you administer. An admin or owner invites an **email address that has no account yet**, and the invited person becomes a member by registering through the emailed link:

1. **Invite** — `POST /v1/orgs/{org_id}/invitations` with `{"email": "...", "role": "member"}`. The role defaults to `member`.
2. **Preview** — the registration page calls `GET /v1/auth/invitations/{token}` (anonymous) to show what is being joined: org name, invited email, role, and expiry. Unknown, expired, revoked, and already-accepted tokens all return 404.
3. **Accept** — the invitee registers with `POST /v1/auth/register` carrying `invite_token`. They join the inviting org at the invited role instead of receiving a personal org, and the token itself proves control of the mailbox, so the account skips separate email verification. The email in the registration must match the one that was invited.

Admins and owners can also list pending invitations (`GET /v1/orgs/{org_id}/invitations`), revoke a pending one (`DELETE .../invitations/{invitation_id}`), and resend (`POST .../invitations/{invitation_id}/resend` — this rotates the token, extends the expiry, sends a fresh email, and makes the resender the inviter).

The inviter needs a verified email address, and an invitation stays valid only while its inviter is an active admin or owner of the org. If they leave or change role, another admin can resend it.

Invitations are gated by the `ORG_MEMBER_INVITATIONS_ENABLED` feature flag. With the flag off, sending an invitation and resending one return `501 Not Implemented`; listing, revoking and previewing still answer, and simply find nothing to act on.

## Graph Membership

Org roles decide who can administer the account; **graph membership decides who can reach a given graph.** Grants are managed per graph under `/v1/graphs/{graph_id}/members`, and every one of the four routes requires graph admin:

| Endpoint | Purpose |
| --- | --- |
| `GET /v1/graphs/{graph_id}/members` | Everyone with access — explicit grants plus implicit org admins |
| `POST /v1/graphs/{graph_id}/members` | Grant access to an org member at a chosen role |
| `PUT /v1/graphs/{graph_id}/members/{user_id}` | Change an explicit member's graph role |
| `DELETE /v1/graphs/{graph_id}/members/{user_id}` | Revoke an explicit grant |

Graph roles are their own three-level ladder, distinct from org roles: **`viewer`** (read-only), **`member`** (read/write), and **`admin`** (full control, including managing other members).

A grant, role change, or revocation clears the affected user's cached access, so it normally applies on their next request. A browser session's per-graph access decision is cached for at most ten minutes, which bounds how long an old decision can outlive a change.

Five rules govern the surface, and each one is a distinct error if you trip it:

- **You can only grant access to someone already in the graph's owning organization.** There is no cross-org sharing here; the invitation flow above is how a person enters the org in the first place.
- **No one grants or changes their own graph access.** A graph admin targeting themselves on `POST` or `PUT` is refused with 403.
- **Org owners and admins hold implicit graph admin** on every graph their org owns. They appear in the listing with `source: "org_role"` and a null `granted_at`, as opposed to `source: "explicit"` for a direct grant. Their access is managed by changing their org role — you cannot revoke it from the graph.
- **Subgraphs inherit the parent's permissions.** Calling the member endpoints on a subgraph returns 400 and points you at the parent graph.
- **Shared repositories have no member management.** They are subscription-based, so these endpoints return 403 for `sec` and its peers. See [Shared Repositories](Shared-Repositories.md).

```bash
curl "https://api.robosystems.ai/v1/graphs/kg1234567890abcdef/members" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY"
```

```text
{
  "members": [
    {"user_id": "user_...", "name": "...", "email": "...",
     "role": "admin", "source": "explicit", "granted_at": "..."}
  ],
  "total": 1,
  "graph_id": "kg1234567890abcdef"
}
```

## The JWT / Bearer Boundary

The browser frontends authenticate with JWT Bearer tokens, not API keys. This is the boundary you do not cross when testing the backend.

The flow, at a glance:

| Endpoint | Purpose |
| --- | --- |
| `POST /v1/auth/login` | Exchange credentials for a Bearer token |
| `GET /v1/auth/me` | Identify the current user from a Bearer token |
| `POST /v1/auth/refresh` | Refresh the session (within a grace window) |
| `POST /v1/auth/logout` | End the session |

`login` returns a short-lived Bearer JWT that the frontend session layer carries on subsequent requests and refreshes automatically before it expires. The token is signed with HS256.

A session can be refreshed for 24 hours from sign-in. `refresh` answers `401` after that, the last token expires within 30 minutes, and the user signs in again. `logout` ends the whole session, not only the token it is called with: every token refreshed from that sign-in stops working, in each app the session was carried to.

**For backend testing you never need this path.** There is no reason to call `login` from `curl` when you have an API key — the API key authenticates the same `User` against the same endpoints, apart from the few that [take a session only](#what-a-key-cannot-do). If you find yourself wrangling Bearer tokens in a shell script, you are on the wrong door; switch to `X-API-Key`. The Bearer path exists for browser sessions across the three frontend domains, where token-based session handling and refresh are the right model.

### What a key cannot do

An API key works your graphs; it does not hand out access to them. These take a signed-in session and answer an API key with `401`:

| Action | Route |
| --- | --- |
| Create an API key | `POST /v1/user/api-keys` |
| Invite someone to the organization, or resend an invitation | `POST /v1/orgs/{org_id}/invitations`, `POST /v1/orgs/{org_id}/invitations/{invitation_id}/resend` |
| Change an organization member's role | `PUT /v1/orgs/{org_id}/members/{user_id}` |
| Grant a graph role, or change one | `POST /v1/graphs/{graph_id}/members`, `PUT /v1/graphs/{graph_id}/members/{user_id}` |
| Update the profile (name or email) or change the password, manage passkeys, approve a connected app | the account routes below |

Listing, and taking access away, stay open to a key: revoke a key, revoke an invitation, remove a member.

The four endpoints above are the session flow. The rest of the account lifecycle — how a user comes into existence, and how they change their credentials — is below.

## Accounts, Passwords, and Registration

### Registration and invitations

`POST /v1/auth/register` creates a user. Without an `invite_token` it also creates a personal organization with the new user as owner; with one, the user joins the inviting org at the invited role instead (see [The invitation flow](#the-invitation-flow)). The request carries `name`, `email`, `password`, an optional `captcha_token`, and the optional `invite_token`.

Two anonymous endpoints exist so a registration form can be built correctly before anyone has a credential:

| Endpoint | Purpose |
| --- | --- |
| `GET /v1/auth/captcha/config` | Whether CAPTCHA is required and the site key to use (`null` when disabled) |
| `GET /v1/auth/password/policy` | The password requirements the form should enforce |

`POST /v1/auth/password/check` scores a candidate password against that policy, so a form can give live feedback without attempting a registration.

Email verification, where a deployment enables it, is a two-endpoint pair: `POST /v1/auth/email/verify` consumes the token from the email link and returns a renewed JWT. The caller must be signed in to the account being verified; without that session the endpoint returns 403 and the link stays usable, and `POST /v1/auth/email/resend` re-sends it for the authenticated user. The same endpoint confirms the link sent for an email change (see [Updating your profile](#updating-your-profile)).

### Resetting a forgotten password

The reset flow is anonymous end to end, because by definition the user cannot authenticate:

1. `POST /v1/auth/password/forgot` sends the reset email. It **always** reports success, whether or not the address exists — that is deliberate, so the endpoint cannot be used to enumerate accounts.
2. `GET /v1/auth/password/reset/validate` checks a token without consuming it, so the reset page can fail fast on a dead link. It returns a masked email on success.
3. `POST /v1/auth/password/reset` sets the new password and returns a JWT for auto-login.

### Changing a known password

An authenticated user changes their own password with `PUT /v1/user/password`, supplying `current_password`, `new_password`, and `confirm_password`. The current password is re-verified; the endpoint is unavailable to SSO-only accounts.

**A password change invalidates every JWT that user holds and revokes their OAuth tokens, but leaves their API keys working.** Changing the password bumps the user's `session_version`, and any token minted before the bump stops authenticating — so every open browser session is signed out, including the one that made the change, and every MCP client connected over OAuth has to sign in again. API keys are a separate credential family and are untouched: a script or CI job running on `X-API-Key` keeps working straight through a password change. The same applies to a password *reset* on an account whose email address is verified. On an account whose address is not verified, a reset also removes its API keys, passkeys, recovery codes and pending organization invitations.

The practical consequence: **rotating a password is not a way to cut off programmatic access.** If a key may be compromised, revoke the key (`DELETE /v1/user/api-keys/{id}`) — changing the password will not do it for you.

### Updating your profile

`PUT /v1/user` updates the authenticated user's own profile — `name` and `email`. It takes a signed-in session; an API key is answered with `401`. Changing `email` also needs a fresh proof in the same request: `reauth_password` for an account with a password, or `reauth_assertion` (a passkey assertion) for a passkey-only account. An address already in use answers `409`. It is the write counterpart to the `GET /v1/user` whoami call used in the [worked examples](#authenticated-rest-get-whoami) above.

**A new email address takes effect when it is confirmed, not when it is requested.** An address belongs to an account once its holder has shown they receive mail there, so the request only records the new address as pending:

1. **Request** — `PUT /v1/user` with the new `email` and the proof. The response still carries the current address in `email`, with `email_verified` unchanged, and the new one in `pending_email`. A confirmation link goes to the new address and a notice to the current one. Sign-in, password reset and every notice keep using the current address.
2. **Confirm** — the link opens the same page as a verification link and calls `POST /v1/auth/email/verify` with its token, from a session signed in to the account. The account then moves to the new address, verified, in one step, and a notice goes to the address it left. Links already sent to the old address (a password reset, an earlier verification) stop working.

What ends a pending change without moving the address:

| Event | Result |
| --- | --- |
| The link is not opened within 24 hours | It expires; request the change again |
| A second change is requested | The newest request wins and the earlier link stops working |
| The password is changed or reset, or the account is deactivated | The pending change is dropped with the sessions that asked for it |
| Someone else registers the address first | Confirming answers `409`, the account keeps its address, and the link is spent |

A pending address is not reserved: until it is confirmed it stays free for anyone to register. `pending_email` is returned by the request that starts the change, not by `GET /v1/user`.

On a deployment that runs without email verification (`EMAIL_VERIFICATION_ENABLED` off, the default for a self-hosted or local stack) there is no link to open, so the address changes at once, `pending_email` is not set, and the notice goes to the previous address. With SCIM, an address the identity provider sets on a user is applied directly: the provider's assertion stands in for the confirmation.

## Login Methods

Everything above concerns *credentials in a header*. This section covers the other half — how a human proves identity to obtain a session in the first place. It is deployment-configurable, and a deployment publishes its own posture:

```bash
curl https://api.robosystems.ai/v1/auth/providers
```

```json
{
  "password_auth": true,
  "oidc": { "enabled": false, "provider_label": null },
  "registration": true,
  "passkeys": true
}
```

That endpoint is public and carries no secrets. It exists so a frontend renders the login page from runtime configuration rather than hardcoding a set of methods — the same frontend build serves a password-primary deployment, a passkey deployment, and an SSO-only deployment. It is a **rendering hint, never a security boundary**: the backend flags are the enforcement, and a client that ignores this endpoint gains nothing.

| Method | Flag | Notes |
| --- | --- | --- |
| Password | `PASSWORD_AUTH_ENABLED` | Bcrypt at cost 14, score-based strength policy |
| Passkey (WebAuthn) | `PASSKEYS_ENABLED` | Second factor *and* passwordless first factor |
| MFA enforcement | `MFA_ENFORCEMENT_ENABLED` | Requires org owners and admins to enroll a passkey |
| Enterprise SSO (OIDC) | `SSO_OIDC_ENABLED` | Off on the managed platform; for dedicated and self-hosted deployments |

Disabling password auth is only permitted when passkeys or OIDC are enabled — boot validation refuses a configuration in which nobody could log in.

## Passkeys and MFA

Passkeys are WebAuthn credentials, and they serve two distinct roles behind one flag.

**As a second factor**, after a password login succeeds:

| Endpoint | Purpose |
| --- | --- |
| `POST /v1/auth/mfa/options` | Get the assertion challenge for a pending login |
| `POST /v1/auth/mfa/verify` | Complete the challenge and receive the session |
| `GET /v1/auth/mfa/status` | Whether this user has a factor enrolled |
| `POST /v1/auth/mfa/recovery-codes/regenerate` | Issue a fresh set of recovery codes |

**As a passwordless first factor**, replacing the password entirely:

| Endpoint | Purpose |
| --- | --- |
| `POST /v1/auth/passkeys/login/options` | Begin a passwordless login |
| `POST /v1/auth/passkeys/login/verify` | Complete it and receive the session |

**Enrollment and management** live behind an authenticated session:

| Endpoint | Purpose |
| --- | --- |
| `POST /v1/auth/passkeys/register/options` · `/verify` | Enroll a credential |
| `GET /v1/auth/passkeys` | List enrolled credentials |
| `DELETE /v1/auth/passkeys/{id}` | Remove one |
| `POST /v1/auth/passkeys/reauth/options` | The fresh re-authentication proof enrollment requires |

Things worth knowing before you wire a frontend against this:

- **Enrollment needs more than a session.** It requires a fresh re-authentication proof on top of the session, and **API keys are refused** for it — programmatic credentials cannot enroll a second factor.
- **MFA challenge tokens are not session tokens.** They're short-lived (5 minutes), scoped to a single purpose (`login` versus `enroll`), and explicitly refused if presented as a session bearer.
- **Recovery codes**: ten, single-use, stored hashed, regenerable. They are shown once.
- **Stored credentials hold no secrets** — the public key, a signature counter, transports, and backup flags. There is nothing in the record to steal and replay.
- **The relying-party identity is per-deployment**, taken from the hostname of the deployment's login home (`ROBOSYSTEMS_URL`), and overridable with `PASSKEY_RP_ID` / `PASSKEY_ORIGIN`. Each deployment is its own credential zone; a passkey enrolled on one does not exist on another.
- **Enforcement keys on the password door.** When `MFA_ENFORCEMENT_ENABLED` is on, org owners and admins must enroll a passkey before a password login yields a session. Enrolled users are always challenged once passkeys are on, whether or not enforcement is.

## Enterprise SSO (OIDC)

A real identity-provider sign-in — Okta and other OIDC providers — paired with SCIM 2.0 provisioning, so the customer's IdP is the authoritative roster and unassigning a user ends their access.

This is **off by default and not enabled on the managed platform**. It exists for deployments serving a single organization: a dedicated deployment or a self-hosted fork.

```
GET /v1/auth/oidc/login     → 302 to the identity provider
GET /v1/auth/oidc/callback  → validates the ID token, resolves the user,
                              hands off to the session bridge
```

The design rule that surprises people: **login never creates an account.** SCIM provisions users; OIDC only resolves already-provisioned ones. An authenticated IdP subject with no SCIM-provisioned local user is refused, by design.

Both endpoints are redirect-based and deliberately absent from the OpenAPI spec — they are browser surface, not SDK surface, and you do not exercise them with `curl`.

**Full setup, IdP configuration, and the control story: [Enterprise SSO & SCIM](Enterprise-SSO-and-SCIM.md).**

## The Internal Cross-App SSO Bridge

> **"SSO" means two different things in this platform.** The section above is identity-provider federation. This one is an internal handoff between the platform's own frontends. They are unrelated mechanisms that happen to share a word — and they meet at exactly one point, which is that the OIDC callback finishes by handing the browser to the bridge's completion path, so there is a single place where a session token is issued.

The bridge lets a user authenticated in one frontend app (say robosystems-app) move to a sibling app (roboledger-app, roboinvestor-app) without re-entering credentials. It is a three-step token handoff:

| Step | Endpoint | What it does |
| --- | --- | --- |
| 1. Generate | `POST /v1/auth/sso-token` | The originating app (authenticated) mints a short-lived, single-use token |
| 2. Exchange | `POST /v1/auth/sso-exchange` | The target app exchanges that token for a session |
| 3. Complete | `POST /v1/auth/sso-complete` | The session is finalized in the target app |

The handoff token is not a session token: it is single-use, expires in five minutes, and is refused if presented as a bearer. The session version is captured at exchange and re-checked at completion, so a password change between the two steps kills the handoff rather than completing it.

This is a frontend-to-frontend concern built on the Bearer/session layer. You do not invoke it from `curl` when testing the backend — like the JWT path, it sits on the frontend door. It is documented here so the full authentication picture is complete; for programmatic access, stay on the `X-API-Key` path.

## Troubleshooting

### 401 Unauthorized on a Request You Expect to Work

The credential is missing, malformed, expired, or revoked. Check, in order:

- The `X-API-Key` header is present and spelled correctly.
- You are sending a live key: `$ROBOSYSTEMS_API_KEY` expands to an `rfs...` value, not an empty string.
- The key has not been revoked or expired (list your keys; confirm `is_active` is true and `expires_at` is in the future).
- The route accepts the key's scope: a graph-scoped (`rfsc`) key is refused on any route without a graph id in its URL, including `/v1/operations/{operation_id}/...` (see [Choosing a Key Scope](#choosing-a-key-scope)).
- No stale `Authorization: Bearer` header is also being sent (see the next item).

### 401 Even Though the API Key Is Correct

Bearer-wins precedence is biting you. If the request carries an `Authorization: Bearer` header alongside `X-API-Key`, the Bearer token is validated first and the request does **not** fall back to the API key. A stale or expired Bearer header will 401 regardless of how good your API key is.

**Solution:** Remove the `Authorization` header from the request and send only `X-API-Key`. This is most common with SDKs or browser tooling that set both.

### 403 Forbidden (Not 401)

Your user does not have access to the `graph_id` in the URL — or, on a REST or MCP route with a graph id, your API key itself failed validation, which answers 403 there rather than 401.

**Solution:** First confirm the key is live (`GET /v1/user` with an account-wide key, or list your keys and check `is_active` and `expires_at`). Then confirm the graph id is correct and that the graph belongs to (or is shared with) your user. See [Graphs and Multi-Tenancy](Graphs-and-Multi-Tenancy.md).

### "I Lost My API Key"

The raw key is shown exactly once, at create time, and is stored hashed thereafter — there is no way to recover it.

**Solution:** Revoke the lost key (`DELETE /v1/user/api-keys/{id}`) and create a new one.

### GraphQL Returns Errors About `graphId`

The graph-scoped GraphQL endpoint takes `graph_id` from the URL path, not as a query argument. Passing `graphId` inside the query body is wrong.

**Solution:** Put the graph id in the URL (`/extensions/{graph_id}/graphql`) and remove any `graphId` argument from the query — `{ entity { … } }`, not `{ entity(graphId: "...") { … } }`.

### `/v1/status` Works but Everything Else 401s

`/v1/status` is the load-balancer health probe and needs no credential. If it returns 200 but authenticated calls 401, the API is up and the problem is your credential, not the server. Check the key under **Settings → API keys** at robosystems.ai, or create a new one and export it again.

### Every Browser Session Signed Out After a Password Change

Expected. Changing or resetting a password bumps the user's `session_version`, which invalidates every JWT issued before that moment — including the session that made the change — and revokes the user's OAuth tokens, so MCP clients connected over OAuth must sign in again too. Log in again to get a fresh token. API keys are unaffected and keep working. See [Changing a known password](#changing-a-known-password).

### Health Check Hits the Wrong Path

`GET /health` and `GET /v1/health` do not exist. The root `/` is the Swagger UI (HTML), not a probe.

**Solution:** Use `GET /v1/status` for health checks and `GET /openapi.json` for the live spec.

## Related Documentation

**Guides:**

- **[Quick Start](Quick-Start.md)** - Create an account, your first API key, and a graph on robosystems.ai
- **[Enterprise SSO & SCIM](Enterprise-SSO-and-SCIM.md)** - Identity-provider federation and SCIM 2.0 provisioning for dedicated and self-hosted deployments
- **[Security & Compliance](Security-and-Compliance.md)** - The platform's built-in controls and the optional compliance stacks
- **[Graphs and Multi-Tenancy](Graphs-and-Multi-Tenancy.md)** - The per-graph access model and 401-vs-403 semantics
- **[Graph Operations](Graph-Operations.md)** - Where authenticated requests go: operation envelopes and `X-API-Key` in practice
- **[Credits and Billing](Credits-and-Billing.md)** - What the organization carries: credit pools, account limits, and the role-gated billing endpoints

**API Reference:**

- **[API reference](https://robosystems.ai/docs/api)** - Live OpenAPI reference with request/response schemas for every endpoint
- **OpenAPI spec**: [https://api.robosystems.ai/openapi.json](https://api.robosystems.ai/openapi.json) (machine-readable)

**Codebase Documentation:**

- **[Authentication Middleware](https://github.com/RoboFinSystems/robosystems/blob/main/robosystems/middleware/auth/README.md)** - The authentication system internals
- **[Graph Routing](https://github.com/RoboFinSystems/robosystems/blob/main/robosystems/middleware/graph/README.md)** - Multi-tenant graph routing and per-graph access
- **[GraphQL Extensions](https://github.com/RoboFinSystems/robosystems/blob/main/robosystems/graphql/README.md)** - The graph-scoped GraphQL surface and its auth

## Support

- [Issues](https://github.com/RoboFinSystems/robosystems/issues)
- [Technical docs](Home.md)
- [Projects](https://github.com/orgs/RoboFinSystems/projects)
- [Discussions](https://github.com/orgs/RoboFinSystems/discussions)
