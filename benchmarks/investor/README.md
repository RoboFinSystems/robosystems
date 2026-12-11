# Standardization ladder

Measures whether a model, holding the RoboInvestor MCP tools as shipped, can
carry a company's report into a fund's framework, and what a correct result
costs, by the form the report arrived in. The model, the framework, the tools,
the brief and the company are held constant; the form is the only variable.

This is a product evaluation: the framework, the answer key and the tools are
ours. It is not part of the Docker image.

**Status: a shakedown harness.** Two rungs and one company run and score;
nothing here is a published result.

## Rungs

| Rung | Form | What the model is given |
|---|---|---|
| `S1` | SEC filing | the filer, the form and the year |
| `S2` | holon file | the same report as a `.holon.jsonld` file on the machine |

A workbook rung and a PDF rung are planned and not built. `S1` needs the
filing in the stack's own public folder, which a local stack does not have
until it is put there; that step is not built either, so `S1` fails at the
load on a local stack today.

## How a trial works

1. **Graph.** A new fund graph with the `roboinvestor` extension.
2. **Framework.** `framework.json`, a small stand-in for an investor's own
   template (41 lines and totals, 11 measures and ratios), is loaded with
   `create-taxonomy-block`, the tool a person would use.
3. **Run.** The model gets the server's own instructions, a short brief and
   the full tool list. It works until it stops, runs out of turns or passes the
   cost cap.
4. **Score.** Code reads the graph and compares it with the key. No model
   judges anything.

The filing's holon is fetched from the public folder by accession at run time
and kept under `runs/fixtures/`; no filing is committed here.

### The one tool that is not the product's

A report file is too large to pass as text, so `create-report-upload` returns a
`curl` command that sends it to storage. A client with a shell runs it; a chat
without one cannot. On `S2` the harness gives the model `run-upload-command`,
which runs that command and nothing else: `curl`, this trial's file, a local
address. It stands in for the client's shell. Without a shell, `S2` stops at
the upload.

## Scoring: three tiers, never combined

| Tier | Question | How |
|---|---|---|
| A. Received | did the as-reported values land | of the filing's face values (amount and period), the share the received report holds; and the face values received that the filing does not state |
| B. Standardized | did it get through | a standardized report is stored; its checks that hold; face values left unaccounted for |
| C. Right | are the framework's lines right | each framework line and total against the key, per period, within the key's tolerance |

| Outcome | Meaning |
|---|---|
| `correct` | a standardized report is stored and every keyed line of the fiscal year matches |
| `wrong` | one is stored and a keyed line of the fiscal year differs or is missing |
| `abstained` | the model finished with nothing stored |
| `incomplete` | the model was cut off with nothing stored |

`wrong` is the confident-wrong case: reported on its own, never netted against
`correct`. Earlier years are scored and reported beside the fiscal year; they
do not decide the outcome.

Tier C compares with one reviewed mapping. A different mapping a reviewer
would also accept can move a line and score `wrong`.

## The key

`keys/<TICKER>.json` holds, for one filing: the face values of its primary
statements, read from its own XBRL (tier A); the framework's values under a
mapping a person reviewed (tier C); and that mapping, which only the dry run
uses. One company has a key: Kraft Heinz, fiscal 2024. A company without a
reviewed mapping can be scored on tiers A and B only, and has no key file yet.

## Running it

Needs the local stack (`just start`), `just demo-user`, and Anthropic
credentials in the environment. The harness refuses any target that is not
local, because it creates graphs and writes to them.

```bash
just bench-investor tools                    # dump what each rung's model receives
just bench-investor run --dry-run            # the job done with the reviewed mapping, no model (free)
just bench-investor run --model claude-haiku-5-5 --rung S2 --company KHC
just bench-investor run --model claude-sonnet-5-5 --rung S2 --k 3
```

An open-weight model runs through any OpenAI-compatible endpoint, as in the
ledger benchmark (`--base-url`, `--provider-order`).

Every trial creates a graph and leaves it, so a record's `graph_id` can be
opened afterwards. Each trial writes a full record (prompt, tool list size,
every tool call, token usage per turn, the score, the stack's version) under
`runs/`, which is git-ignored.

## Layout

| File | Holds |
|---|---|
| `tasks.py` | the brief, the rungs, the upload stand-in |
| `fixture.py` | the graph, the framework load, the filing fetch |
| `score.py` | the three tiers |
| `framework.json` | the stand-in framework |
| `keys/` | one key per company |

The model loop, the providers, the MCP client and the price table are the
ledger benchmark's (`benchmarks/ledger/`).
