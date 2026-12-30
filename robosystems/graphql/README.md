# Extensions GraphQL

Strawberry GraphQL schema served at `POST /extensions/{graph_id}/graphql`. This is the **read** surface for the extensions subsystem; writes go through the named command operations at `POST /extensions/{roboledger,roboinvestor}/{graph_id}/operations/*`. It is served over HTTP only: the schema has no subscriptions, and `main.py` removes the WebSocket route the Strawberry router adds.

## `graph_id` comes from the URL

```
POST /extensions/{graph_id}/graphql
```

The endpoint is **graph-scoped at the URL level**. `graph_id` is a path parameter, **never a query argument**. Resolvers read it from `info.context["graph_id"]` via `require_graph_id(info)`. There is deliberately no `graphId` field argument, so a client cannot pass one that disagrees with the URL.

`get_context` in `context.py` runs **before any resolver** and:

1. Reads the user from the `X-API-Key` header or an `Authorization: Bearer` JWT.
2. Reads `graph_id` from the URL path.
3. Calls `check_graph_access(user, graph_id)` eagerly — a failure raises HTTP 403 and the request never reaches a resolver.

Anonymous introspection and the `hello` probe are allowed on purpose, so SDK codegen and health checks work without credentials. Data resolvers still call `require_user`, so a request that slips through fails cleanly with `UNAUTHENTICATED`.

In development the endpoint renders the GraphiQL playground in a browser. In staging and production the playground UI is not mounted (`graphql_ide=None` unless `env.is_development()`); introspection over the API itself stays enabled.

## Layout

| Path | Contents |
| ---- | -------- |
| `schema.py` | Query root, composed per enabled domain flags, plus the schema-level cost limiters |
| `context.py` | `GraphQLContext`, `get_context`, `require_user`, `require_graph_id` |
| `auth.py` | `check_graph_access` — called by `get_context` before resolvers run |
| `resolvers/_common.py` | Pagination guards, extension gate, session openers |
| `resolvers/information_block.py` | `InformationBlockQuery` — always on |
| `resolvers/taxonomy_block.py` | `TaxonomyBlockQuery` — always on |
| `resolvers/library.py` | `LibraryQuery` — always on |
| `resolvers/ledger.py` | `LedgerQuery` — gated on `ROBOLEDGER_ENABLED` |
| `resolvers/investor.py` | `InvestorQuery` — gated on `ROBOINVESTOR_ENABLED` |
| `types/` | Strawberry types: `_pydantic.py` helpers, `common.py`, and one module per domain |

## The schema auto-derives from Pydantic response models

Adding a read field is usually a three-line change. `strawberry.experimental.pydantic.type(model=..., all_fields=True)` walks the Pydantic model and generates a GraphQL type exposing every field, snake_case to camelCase (`auto_camel_case=True`, Strawberry's default).

```python
# graphql/types/ledger.py
@strawberry.experimental.pydantic.type(model=PydanticTrialBalanceResponse, all_fields=True)
class TrialBalance:
    """Trial balance for posted entries in a date range."""
```

That is the whole type definition. When the Pydantic model grows `baseline_total: Decimal | None`, it appears on the wire as `baselineTotal` with no edit here.

The single source of truth is the Pydantic model in `robosystems/models/api/extensions/*`. REST write responses and GraphQL reads are literally the same schema, so a new response field lands in both the SDK REST types and the SDK GraphQL types from one change.

## Resolvers are thin

```python
@strawberry.field
def entity(
    self, info: Info[GraphQLContext, None], entity_id: str | None = None
) -> LedgerEntity | None:
    """One entity of the reporting group: the named one, else the group parent."""
    try:
        with _open_session(info, "roboledger") as session:
            response = reads_entity.get_entity(session, entity_id)
    except (ValueError, ProgrammingError):
        _raise_ledger_not_initialized()
    if response is None:
        return None
    return LedgerEntity.from_pydantic(response)
```

Every data resolver has that shape:

1. Open a session with `open_extensions_session(info, extension)` (imported as `_open_session`). It re-asserts auth, gates on the graph having the extension provisioned, and yields `extensions_session(graph_id)`.
2. Call into `operations/{roboledger,roboinvestor}/reads/*.py` — pure functions taking a session and returning a Pydantic model.
3. Wrap the result with the generated `from_pydantic()` classmethod.
4. Let domain errors become typed GraphQL errors with `extensions.code`.

**Resolvers never contain business logic.** The same `reads/*.py` modules are called by MCP tools and REST read paths, which is why the ops layer is the single source of truth — GraphQL, MCP, and REST agree by construction.

## Dynamic schema composition

```python
# graphql/schema.py
def _build_query_type() -> type:
    bases: tuple[type, ...] = (
        InformationBlockQuery,
        TaxonomyBlockQuery,
        LibraryQuery,
        _BaseQuery,
    )
    if env.ROBOLEDGER_ENABLED:
        bases = (LedgerQuery, *bases)
    if env.ROBOINVESTOR_ENABLED:
        bases = (InvestorQuery, *bases)
    return strawberry.type(type("Query", bases, {}))
```

**Always-on mixins** — `InformationBlockQuery`, `TaxonomyBlockQuery`, `LibraryQuery`, and the `_BaseQuery` probe — are composed unconditionally. They work on both the library sentinel (`graph_id='library'`) and any tenant graph with either extension, because visibility follows the session `search_path`; a graph with neither has no extensions schema, so `open_library_session` answers `EXTENSION_NOT_PROVISIONED` there.

**Domain-gated mixins** — `LedgerQuery`, `InvestorQuery` — are guarded by feature flags. A ledger-only deployment simply has no `InvestorQuery` in its schema, so introspection can't discover `portfolios` and a client can branch on the schema shape rather than trial-and-error against runtime errors. The tradeoff is that introspection sees a different schema per deployment: there is no single published SDL.

If both domain flags are off, the router mounting `/extensions/{graph_id}/graphql` never mounts. The gate is `EXTENSIONS_GRAPHQL_ENABLED AND (ROBOLEDGER_ENABLED OR ROBOINVESTOR_ENABLED)`, applied in the application factory in the repo-root `main.py`; the flags are defined in `config/env.py`.

**Rule for new resolvers**: domain-specific reads go on `LedgerQuery` or `InvestorQuery` behind the existing flag guard. Cross-domain reads that must be available regardless of product flags go on `InformationBlockQuery` (or a new always-on mixin) with no guard.

## Query cost limits

The schema carries five limiters, four of them its own (`graphql/limits.py`), since each resolved field can open a session against the small extensions OLTP pool:

| Limiter | Env / SSM tunable | Default |
| ------- | ----------------- | ------- |
| `DepthLimiter` | `EXTENSIONS_GRAPHQL_MAX_DEPTH` (`graphql/MAX_DEPTH`) | 15 |
| `AliasLimiter` | `EXTENSIONS_GRAPHQL_MAX_ALIASES` (`graphql/MAX_ALIASES`) | 30 |
| `MaxTokensLimiter` | `EXTENSIONS_GRAPHQL_MAX_TOKENS` (`graphql/MAX_TOKENS`) | 2000 |

`SourceLimiter` refuses a document over 50,000 characters or 1,000 lines before it is parsed. A request logs at most 20 errors, each as its message and path.

`SingleIntrospection` takes no setting: it refuses an alias on or within `__schema` and `__type`, so a document reads the schema once.

The depth limiter does not count introspection fields, so SDK codegen is unaffected. `OpenTelemetryExtensionSync` is also registered — the `Sync` variant, because the async one breaks `schema.execute_sync(...)`.

Two more extensions guard execution itself (`graphql/execution.py`):

- **`OffloadSyncResolvers`** — every resolver is a plain `def` that opens an OLTP session, and Strawberry runs a sync resolver inline on the event loop. The API is one uvicorn worker, so without this a slow read stalled every request on the task. User-written sync resolvers now run through `run_off_loop` (the same runner limiter the REST operations and MCP tools use); default attribute resolvers and introspection stay inline. It is a no-op when there is no running loop (`execute_sync` in tests, MCP introspection). It must be registered **after** the OpenTelemetry extension — resolve hooks compose with the last extension outermost, and the resolver span has to open inside the thread.
- **`MaskUnexpectedErrors`** — only deliberate `GraphQLError`s (the `StrawberryGraphQLError`s with a `code`) and parse/validation errors reach `errors[]` verbatim. Anything else — a database fault, a stray Python error — is replaced with `Internal error` (`code: INTERNAL_ERROR`, plus `requestId` for log correlation); a statement cancelled by the extensions session's `statement_timeout` becomes `code: STATEMENT_TIMEOUT` with the same fixed message REST returns as 504.

The schema itself is an `ExtensionsSchema`, which splits the server log the same way: the errors `MaskUnexpectedErrors` passes through verbatim are the caller's, logged at WARNING; the ones it masks are faults, logged at ERROR with the traceback. An ERROR line from `strawberry.execution` is therefore always ours to fix.

Every session a resolver opens runs under the interactive per-statement ceiling (`extensions_session` default; `database/EXTENSIONS_STATEMENT_TIMEOUT_MS`, 30s). See `robosystems/db/extensions.py`.

## Pagination guards

Strawberry has no `Field(ge=…, le=…)` equivalent, so bounds are asserted at the resolver boundary in `resolvers/_common.py`. Pagination arguments are declared **nullable** (`Int`, not `Int! = N`) because generated SDK clients pass explicit `null` for omitted variables, and GraphQL rejects explicit null for a non-null argument even when it has a default. `resolve_pagination` defaults them and then bounds-checks:

```python
resolved_limit, resolved_offset = resolve_pagination(limit, offset, default_limit=50)
# limit must be 1..1000, offset >= 0, else INVALID_PAGINATION
```

Every paginated resolver calls it first.

## Adding a read field

Adding `fiscalCalendar.daysUntilClose` to the existing type:

1. **Add the field to the Pydantic response model** in `robosystems/models/api/extensions/fiscal_calendar.py`, with a `Field(description=...)`.
2. **Populate it in the ops-layer read function** in `robosystems/operations/roboledger/reads/fiscal_calendar.py`.
3. **Nothing to do on the GraphQL side.** The Strawberry type uses `all_fields=True`, so the field appears as `daysUntilClose: Int` automatically.
4. **Update SDK consumers if the field is client-facing** — the TypeScript and Python facades query fields explicitly, so the field name has to be added to their GraphQL query documents.

**An amount in cents is `Cents`, not `int`.** GraphQL's `Int` is 32 bits, and a value past 2,147,483,647 ($21,474,836.47 in cents) fails the whole read. Annotate the Pydantic field `Cents` (`robosystems/models/api/common.py`): REST still describes an integer, and `pydantic_type` derives the GraphQL field as the `BigInt` scalar (`robosystems/graphql/scalars.py`), a JSON number of any size. A hand-written Strawberry type takes `BigInt` directly, as `Security` does for its share counts. A schema built outside `schema.py` (a test's) needs `config=StrawberryConfig(scalar_map=SCALAR_MAP)`. `tests/graphql/test_wide_integers.py` fails on a money-named field left as `Int`.

For a whole new query rather than a new attribute:

1. Add a Pydantic response model in `models/api/extensions/*.py` (domain) or `models/api/information_block.py` (cross-domain).
2. Add a read function in `operations/{domain}/reads/` or `operations/information_block/reads.py`.
3. Add a Strawberry wrapper in `graphql/types/` — usually one decorator line.
4. Add a resolver method on the appropriate mixin (gated for domain reads, unguarded for cross-domain).
5. **Write its docstring as API copy** — see below; it is published.
6. Add a test under `tests/graphql/extensions/`.
7. Add it to the reference's domain map in robosystems-app (`src/lib/graphql.ts`), or it renders under "Other".

## A resolver docstring is public API copy

`_describe_from_docstrings` in `schema.py` copies every resolver's `__doc__` onto its
GraphQL field description as the schema is composed. Strawberry itself only reads an
explicit `@strawberry.field(description=...)` and ignores `__doc__`, which is how every
entry point came to ship with no description at all while the types they return carried
581 of them — the index into the schema blank, the shapes it pointed at full.

That text is published on five surfaces at once:

| Surface | How it gets there |
| ------- | ----------------- |
| GraphiQL | the schema, in development |
| Introspection | any client, credentials or not |
| `schema.graphql` | the Python SDK's checked-in snapshot |
| `get-graphql-schema` | the MCP tool an AI agent reads before querying |
| robosystems.ai/docs/extensions/graphql | the published reference, generated from live introspection |

So write the docstring for a consumer, not for a maintainer. Implementation notes, retired
endpoints and app-internal call sites belong in a comment inside the function — five of
them had to be moved out when the shim landed. An explicit `description=` still wins, for
the case where the public wording should differ from the docstring.

**Arguments are documented in the same docstring.** A Google-style `Args:` block is
parsed out of the docstring, applied to the matching arguments by their Python names, and
stripped from the field's own description so it is not published twice. `limit` and
`offset` need no entry: they mean the same thing on every field that takes them —
`resolvers/_common.py` validates every pair against one shared guard — so
`COMMON_ARGUMENT_DESCRIPTIONS` covers them, and an `Args:` entry still wins where a field
needs to say something else.

```python
@strawberry.field
def agents(self, info, agent_type: str | None = None, limit: int | None = None) -> list[Agent]:
  """List counterparty agents with optional filters.

  Args:
    agent_type: Filter by counterparty role, e.g. `customer` or `vendor`.
  """
```

### Write names in Python; the surface translates them

`auto_camel_case` renames `balance_type` to `balanceType` on the way onto the wire, but
nothing renames a sentence that points at it. Most of this prose is Pydantic class
docstrings and `Field(description=...)` text, and those same models serve REST, where
`balance_type` *is* the property name — so one sentence is correct on `/docs/api` and
wrong on `/docs/extensions/graphql`. It shipped that way: 36 descriptions told a GraphQL
reader to ask for a name the schema rejects.

`_camelize_field_references` in `schema.py` closes that, rewriting a backticked
`snake_case` token only when its camelCase form is a real field or argument *of the same
type* and the snake_case form is not. That scoping is what keeps it precise — an event
type like `invoice_issued` is a value, not a field, and is left alone.

**So keep writing names in the model's own vocabulary.** Do not hand-camelize a docstring
to work around this; the pass is what keeps the REST and GraphQL copies of the same
sentence both true, and `tests/graphql/extensions/test_schema_descriptions.py` fails if
either one drifts.

**Markdown, not reStructuredText.** Every surface in the table above renders the text as
markdown, so ``foo`` arrives as literal backticks around the word. Use single backticks.
679 RST spans had to be swept out of the models when this was found, and it was invisible
until someone read a rendered page.

### The return shapes are not all documented, and the list is the record

The query fields are all documented. Many of the types they return are not, and the
tail is long, so there is no subset worth sweeping.

`tests/graphql/extensions/test_schema_descriptions.py` carries those types as
`UNDOCUMENTED_TYPES` and ratchets against it. A type **not** on that list must be
fully documented, so the gap cannot grow and a new type can never ship blank. The
list only shrinks: documenting a type means deleting its line, and a stale entry —
one that is now documented, or that the schema no longer has — fails too.

**Do not clear it in one pass.** These descriptions are public copy on five surfaces,
and hundreds of them written in bulk come out as "The id of the account". A vacuous
description is worse than a blank one: it reads as done, so nobody returns to it.
Pay it down for the type you are already working in, where you can write something
true.

Which edit depends on how the type is built — most are Pydantic-derived,
where `Field(description=...)` documents the **REST schema at the same time**; the
other 17 are hand-written Strawberry types needing `strawberry.field(description=...)`.

## Hand-written types

`strawberry.experimental.pydantic.type` cannot resolve self-referencing fields. `AccountTreeNode` has `children: list[AccountTreeNode]`, which breaks `all_fields=True`, so it is hand-written with a `from_pydantic` classmethod that recurses manually. The cost is that new fields on `PydanticAccountTreeNode` need a parallel edit here. If you add a second recursive model, use the same pattern — forward references and `update_forward_refs()` do not help, because the decorator's generator doesn't honor them.

`InformationBlock` in `types/information_block.py` is hand-written for a different reason: `artifact.mechanics` is a discriminated union on `kind`. It is exposed as a `strawberry.scalars.JSON` payload with the `kind` tag inside, and `from_pydantic` constructs it explicitly. A real `strawberry.union(...)` is deferred until the arms grow field-level query needs. **A new block type therefore requires no change to this layer** — its mechanics ride the JSON scalar.

The envelope's `FactSet` carries the typed `provenance` field (the discriminated `FactProvenance` union: `pivot`, `rollup`, `schedule`, `derived`, `asserted`, `document`, `forecast`, `filed`, `observed`), also surfaced as a JSON scalar.

## Errors

Typed GraphQL errors carry `extensions.code`. Clients branch on the code, not the message.

| Code | Meaning | Raised by |
| ---- | ------- | --------- |
| `UNAUTHENTICATED` | No valid credentials | `require_user` |
| `INVALID_PAGINATION` | `limit` or `offset` out of range | `validate_pagination` |
| `EXTENSION_NOT_PROVISIONED` | The graph does not have this extension | `require_extension` |
| `LEDGER_NOT_INITIALIZED` | Graph has no ledger schema yet | ledger resolvers |
| `INVESTOR_NOT_INITIALIZED` | Same shape for investor | investor resolvers |
| `INVALID_ARGUMENT` | Argument failed a resolver-level check | library resolvers |
| `INVALID_EXPIRES_IN`, `REPORT_BUNDLE_NOT_AVAILABLE`, `REPORT_BUNDLE_SIGNING_FAILED` | Report download failures | `reportDownloadUrl` |

Access control is the exception: `check_graph_access` raises **HTTP 403** from `get_context`, before the GraphQL layer, so a forbidden request never produces a GraphQL error body at all.

Add a new code when introducing a typed failure a frontend would want to handle distinctly — don't overload an existing one.

## Testing

Tests live under `tests/graphql/extensions/`: `test_schema.py` (introspection and per-flag composition), `test_schema_limits.py` (the cost limiters), `test_context.py` (auth and context wiring), and one module per resolver group (`test_ledger.py`, `test_investor.py`, `test_information_block.py`, `test_taxonomy_block.py`).

The pattern is `schema.execute_sync()` with a mocked context (`context_value`) and the ops-layer calls patched, since the ops functions have their own tests. Assert on `result.data` for success and `result.errors[0].extensions["code"]` for typed failures. The `hello` probe is the smoke test — if it fails, auth or context wiring is broken before any domain resolver runs.

## Relationship to the write surface

```
Reads                                    Writes
─────                                    ──────
/extensions/{g}/graphql                  /extensions/roboledger/{g}/operations/{op}
  ↓                                      /extensions/roboinvestor/{g}/operations/{op}
graphql/resolvers/*.py                     ↓
  ↓                                      routers/extensions/{domain}/operations.py
operations/{domain}/reads/*.py             ↓
                                         operations/{domain}/commands/*.py
```

Both sides call into `operations/{domain}/*`. Whether a caller hits GraphQL, a named operation, or an MCP tool, the same ops-layer functions run. Adding business logic in a router, resolver, or MCP tool handler is a mistake — route it through the ops layer.

### Downloads are reads

Serialization-bundle downloads live here as the `reportDownloadUrl(reportId, format)` field on the `Report` query — not as a REST resource and not as a `download-report` operation. A download is a read of stored state, so it belongs on the read surface.

The catch: neither a GraphQL JSON response nor an `OperationEnvelope` can carry a raw binary zip. So **every flavor resolves to a presigned S3 URL** — the holon is stamped at publish time; the Tavi and XBRL 2.1 are materialized and cached on first request (`operations/roboledger/reads/reports.py:get_report_download_url`). The resolver only ever returns a URL string; the client follows it to S3.

There is no analytical-operation home for it either: those compute an answer (`build-fact-grid` over LadybugDB, `live-financial-statement` over the OLTP ledger), whereas a presigned-URL lookup is a plain read of stored state.
