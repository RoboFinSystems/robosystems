# RoboInvestor Demo — Meridian Ventures Fund I

The first demo that exercises the RoboInvestor surface, and the first that
crosses a graph boundary.

```bash
just start                  # local stack
just demo-user              # credentials → .local/config.json
just demo-roboinvestor      # provisions both graphs and runs everything
```

The run ends with a validation pass and exits non-zero if any invariant
fails, so it works as a pre-release gate as well as a walkthrough.

## What it builds

Two tenants, because the interesting part needs two:

| Graph | Who | Extensions | Role |
| --- | --- | --- | --- |
| Issuer | Cadence Labs, Inc. | `roboledger` | A seed-funded B2B SaaS company that keeps its books here and files an annual report |
| Investor | Meridian Ventures Fund I, LP | `roboinvestor` | An early-stage venture fund holding five private instruments |

The issuer is the existing `saas_startup` showcase scenario, provisioned
inline on the first run and reused afterwards. Both graphs belong to the
same user and org — the boundary being crossed is the **graph** boundary,
which is where report-sharing authorization actually lives.

The fund holds private-company ownership, not listed tickers: Cadence's
seed preferred and the warrant issued with it, a post-money SAFE, LLC
units, and a second seed position that gets disposed mid-run. The Cadence
holdings are the seed round Cadence's opening balance sheet carries, so the
report the fund receives later shows the same financing it holds. Two of them — the Cadence
instruments — name an issuer that is also a tenant here.

## The arc

**1 · Pre-association.** The Cadence securities are registered with
`source_graph_id` and no `entity_id`. That is declared intent before any
link exists, and it is a first-class state: `holdings` reports the issuer
as unlinked rather than erroring.

**2 · The Portfolio Block is the write surface.** `create-portfolio-block`
validates the portfolio and its positions whole and writes them in one
transaction. `update-portfolio-block` then applies `add` / `update` /
`dispose` deltas in a single atomic call — two new positions, a 409A
re-mark, and an exit. Positions are never mutated as standalone atoms.
Deleting a portfolio that still holds active positions is refused with a
409 unless `confirm_active_positions` is set.

**3 · Every write marks its graph stale.** Read back through the graph
health endpoint before any materialization. Materialization is
sensor-driven on that flag alone; RoboInvestor shipped with zero of its
six operations setting it, which kept the entire domain out of LadybugDB.
The check asserts both that the graph is stale *and* that the reason came
from a RoboInvestor operation — a graph that also keeps books would
otherwise be marked by its ledger writes and mask the defect.

**4 · The handshake.** Cadence creates a publish list, adds the fund's
graph, and shares its filed report. Each share is an independent copy: the
report row, a cross-graph fact set, and every fact land in the fund's own
schema. The share also creates a linked `Entity` for Cadence in the fund's
graph and resolves **every** security that pre-associated to it — both
instruments, from one share.

**5 · The traversal.** After materialization, one Cypher query walks the
whole chain:

```
Portfolio → Position → Security → Entity → Report → Fact
```

A private holding joined to its issuer's reported financials, in one
query. Because SEC filings are a shared repository on the same platform, a
private position and public-company facts sit in the same query surface —
which is the thing that has no equivalent outside this platform.

**6 · A company that is not on the platform.** Halyard Robotics keeps its
books elsewhere and sends a workbook every month. `create-issuer` adds it as
an entity and its SAFE is attached to it. Its September package is then
ingested with `ingest-report` from rows: each value and the cell it was read
from. The balance sheet and the income statement are only named; the server
lays them out from the library and checks every total against the lines
beneath it. It assembles the rows into a holon, checks it, stores it, and
loads it. A copy of the package
with cash mistyped is sent first and refused with the two numbers that
disagree, and so is one where only the budget is mistyped; a dry run then reports what would load and writes nothing. After
materialization the traversal reaches Halyard's facts exactly as it reaches
Cadence's, and the two KPIs the library does not have sit in the fund's own
vocabulary.

The income statement has a budget column. Its five values load on the same
lines as the actuals, each labelled as budget (`dims` on the row), and
`check_breakdowns` foots the column on its own. They are kept apart: a query
for what the company reported reads the actuals alone. One query then puts the
two side by side:

```
                                       Actual       Budget     Variance
    rs-gaap:CostOfRevenue             240,000      250,000      -10,000
    rs-gaap:GrossProfit               145,000      170,000      -25,000
    rs-gaap:NetIncomeLoss            -265,000     -225,000      -40,000
    rs-gaap:OperatingExpenses         410,000      395,000       15,000
    rs-gaap:Revenues                  385,000      420,000      -35,000
```

The statement names the budget as two lines of its own (the axis and its
member), which is what makes `information-block`, the tool an assistant reads a
statement with, show the budget beside each actual.

The variance is computed, not loaded: it is arithmetic on two values the graph
already holds.

**7 · The same report by either route.** The holon of the report Cadence
shared is downloaded from the fund's graph and ingested as a file onto a
second entity. The run asserts that it lands the same number of facts and
the same values as the copy the share wrote: one report, two ways in, one
result.

**8 · Revocation** (`--revoke`, opt-in). The sender withdraws the copy.
The report leaves the fund's schema; the linked entity and the securities
pointing at it stay. A declared holding is a relationship, not an artifact
of one filing.

## Flags

```bash
just demo-roboinvestor                  # everything
just demo-roboinvestor <graph_id>       # reuse a specific investor graph
just demo-roboinvestor --issuer <id>    # use a specific issuer graph
just demo-roboinvestor --reload-issuer  # rebuild the issuer's ledger first
just demo-roboinvestor --skip-share     # portfolio surface only, no handshake
just demo-roboinvestor --revoke         # also withdraw the share at the end
just demo-roboinvestor --dry-run        # preview the portfolio, write nothing
```

Offline preview of the portfolio arc, no platform needed:

```bash
uv run python -m examples.roboinvestor_demo.data
```

## The investor graph carries `roboinvestor` alone

A fund that keeps no books needs no ledger to receive a report. The
`roboinvestor` extension brings the reporting tables (reports, fact sets and
facts) the same way the SEC repository has them, so a shared or ingested
report materializes into the fund's graph and the traversal resolves there.
Add `roboledger` when the fund keeps its own books in the same graph.

## Re-runs

`_reset.py` wipes the fund's portfolios, securities, positions, anything
the handshake or an ingest delivered (with the vocabulary the ingests built), and the issuer's publish lists — the only
direct-DB step in the demo, and deliberately not a product operation.
Everything else goes through the HTTP API via the SDK facades, the same
surface the frontends and MCP tools use.

Graph ids are cached in `.local/config.json` under the `roboinvestor_demo`
and `saas_startup` slots, so re-runs reuse both graphs.

## Related

- [`examples/saas_startup_demo/`](../saas_startup_demo/) — the issuer
