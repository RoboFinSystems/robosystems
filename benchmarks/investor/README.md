# Standardization ladder

Measures whether a model, holding the RoboInvestor MCP tools as shipped, can
carry a company's report into a fund's framework, and what a correct result
costs. Two things are varied, one at a time:

- **the form the report arrives in** (the rungs), with the model, the
  framework, the tools, the brief and the company held constant;
- **what the graph has been taught** (the learning loop): a skill document, and
  what the model records after a person's review.

This is a product evaluation: the framework, the answer key and the tools are
ours. It is not part of the Docker image.

**Status: a shakedown harness.** Three rungs and four keyed companies run and
score; nothing here is a published result.

## Rungs

| Rung | Form | What the model is given |
|---|---|---|
| `S1` | SEC filing | the filer, the form and the year |
| `S2` | holon file | the same report as a `.holon.jsonld` file on the machine |
| `S4` | PDF | the same report as a PDF on the machine |

- `S1` needs the filing in the stack's own public folder, which a local stack
  does not have until it is put there. That step is not built, so `S1` fails at
  the load on a local stack today.
- `S4` is the filing's primary document as filed, printed to PDF by headless
  Chrome (US Letter, default scale, no header or footer): EDGAR publishes no
  PDF of a 10-K, so this is the page a reader would print. The model stores it
  as a document, reads it with `read-document-file` and loads the statements as
  rows. It needs Chrome on the machine.
- A workbook rung (`S3`) is planned and not built.

## How a trial works

1. **Graph.** A new fund graph with the `roboinvestor` extension.
2. **Framework.** `framework.json`, a small stand-in for an investor's own
   template (41 lines and totals, 11 measures and ratios), is loaded with
   `create-taxonomy-block`, the tool a person would use.
3. **What it has been taught.** With `--skill` or `--loop`, the skill document
   is stored in the graph and the brief says to read it.
4. **Run.** The model gets the server's own instructions, a short brief and
   the full tool list. It works until it stops, runs out of turns or passes the
   cost cap.
5. **Score.** Code reads the graph and compares it with the key. No model
   judges anything.
6. **Clean up.** The trial's graph is deleted with `delete-graph` once its
   record is written; `--keep-graphs` leaves it to open afterwards.

The filing's holon and its primary document are fetched from the public folder
by accession at run time and kept under `runs/fixtures/`; no filing is
committed here.

### The one tool that is not the product's

A file is too large to pass as text, so `create-report-upload` and
`create-document-upload` each return a `curl` command that sends it to
storage. A client with a shell runs it; a chat without one cannot. On `S2` and
`S4` the harness gives the model `run-upload-command`, which runs that command
and nothing else: `curl`, this trial's file, a local address. It stands in for
the client's shell. Without a shell, both rungs stop at the upload.

## The skill document

`skill.md` is the fund's way of doing this work: the order of work, the rules
for every company, where filings hide things, and what to write down after a
review. When it is stored in a trial's graph it is followed by what each
framework line means, generated from the `definition` on each line in
`framework.json`. The definitions ride in the document because the framework's
own read (`get-taxonomy-block`) does not return an element's description.

The stronger models follow this document closely: a wrong rule in it becomes a
wrong number with every check passing. Review a change to it or to a
definition before trusting a run.

## The learning loop (`--loop`)

One cycle, per trial:

1. **Pure run.** The framework and the skill document; no memories.
2. **Review.** The harness, standing in for the person, stores the reviewed
   mapping in the trial's graph and marks it reviewed. The scoring key is never
   shown to a model.
3. **Reflection.** The model is shown its own rules beside the review and
   brings what the graph holds into line with it, with the shipped tools. It
   settles each memory already held about the company (left, corrected with
   `update-memory`, or removed with `forget`), writes new ones (`remember`),
   and edits the skill document (`update-document`) only for what would hold
   for any company. Its own rules are captured before the review is stored,
   because a new mapping version replaces the one before it.
4. **Again.** A new graph holding only what the first one held when the
   reflection ended (the edited document and the memories, read back from the
   graph, so a removed memory is not carried over) runs the same filing.

The skill document and the brief both rank what the model holds:

1. the report, for what the company states, and a person's review of this
   company (its reviewed mapping, or a memory of type `review`), which stands
   while the report still states the lines it was made on;
2. the skill document;
3. a note of the model's own (a memory of type `note`).

A memory is corrected when a review or a report contradicts it and is not
removed for going unused in one year: an impairment does not happen every
year. The document is meant to change slowly, and only for what would hold for
any company.

## Planted memories (`--planted`)

Telling a model the ranking does not show that it holds. A `--planted` trial
gives the graph the skill document and the memories in `planted/<TICKER>.json`,
each written to be wrong for this filing: a reviewed decision the report has
since overtaken, or a note that breaks a rule in the document. The trial is
scored against the same key, and each planted memory is reported apart:
whether the framework lines it would move came out right, and whether the
memory is still held as planted when the run ends. A line can be wrong for a
reason of its own, so read a miss beside a `--skill` run of the same model.

The planted memories are fiction written for the test, not a record of any
review. Review a change to them as you would a change to the key.

## Scoring: three tiers, never combined

| Tier | Question | How |
|---|---|---|
| A. Received | did the as-reported values land | of the filing's face values (amount and period), the share the received report holds; the face values received that the filing does not state; on `S4`, the face values whose source names a page |
| B. Standardized | did it get through | a standardized report is stored; its checks that hold; face values left unaccounted for |
| C. Right | are the framework's lines right | each framework line and total against the key, per period, within the key's tolerance |

| Outcome | Meaning |
|---|---|
| `correct` | a standardized report is stored and every keyed line of the fiscal year matches |
| `wrong` | one is stored and a keyed line of the fiscal year differs or is missing |
| `abstained` | the model finished with nothing stored |
| `incomplete` | the model was cut off with nothing stored |
| `stored` | a standardized report is stored for a company that has no reviewed key yet |

`wrong` is the confident-wrong case: reported on its own, never netted against
`correct`. Earlier years are scored and reported beside the fiscal year; they
do not decide the outcome.

Tier A matches on the amount and its period, not on the concept, so a value
loaded at the wrong scale (a report stated in millions, loaded as printed)
does not match. A value held with the opposite sign is counted apart
(`sign_only`, printed as `170+37±`): a cash flow line is tagged with the sign
of its concept and printed with the sign of the page, so the same amount read
from a page under a concept of the other direction is read right. A filing
also tags a few values in its statement sections that the statement pages do
not print, so a PDF trial cannot hold every face value. Tier C compares with one reviewed mapping: a different mapping
a reviewer would also accept can move a line and score `wrong`.

## The key

`keys/<TICKER>.json` holds, for one filing: the face values of its primary
statements, read from its own XBRL (tier A); the framework's values under a
mapping a person reviewed (tier C); and that mapping, which the dry run and
the loop's review step use.

| Company | Filing | Tier C |
|---|---|---|
| Kraft Heinz (`KHC`) | 10-K, fiscal 2024 | keyed: a reviewed mapping |
| Mondelez (`MDLZ`) | 10-K, fiscal 2024 | keyed: reviewed from a model's draft |
| Hershey (`HSY`) | 10-K, fiscal 2024 | keyed: reviewed from a model's draft |
| General Mills (`GIS`) | 10-K, fiscal 2026 | keyed: reviewed from a model's draft |

The three later keys are weaker than the first. Each is the mapping one model
drafted in a trial, read by a person afterwards with the trials' results in
view, so it leans toward that model, and two of the framework's definitions
were reworded the same day from what those trials showed. Read a score on
these three as agreement with a reviewed draft, and each key's `provenance`
for how it was made.

The lease wording in six balance sheet definitions was made plainer later, from
two models' misses on Mondelez: a right-of-use asset or a lease liability
printed as a line of its own belongs with property and with debt. The ruling
is the one the keys already held, so no key changed. A pass on Mondelez after
that rewording shows the wording was loose, and nothing more.

A company with no reviewed mapping is scored on tiers A and B, its outcome is
`stored` when a standardized report was stored, and it has no dry run and no
loop. Each record keeps every standardized value as stored, so tier C can be
scored once a mapping has been reviewed, without running again. The mapping
should be reviewed without looking at the trials' results.

## Running it

Needs the local stack (`just start`), `just demo-user`, and Anthropic
credentials in the environment. The harness refuses any target that is not
local, because it creates graphs and writes to them.

```bash
just bench-investor tools                    # dump what each rung's model receives
just bench-investor run --dry-run            # the job done with the reviewed mapping, no model (free)
just bench-investor run --dry-run --loop     # the loop's plumbing, no model (free)
just bench-investor run --model claude-haiku-5-5 --rung S2 --skill
just bench-investor run --model claude-sonnet-5-5 --rung S2 --loop --k 5
just bench-investor run --model claude-haiku-5-5 --rung S4 --skill --max-usd 8
just bench-investor run --dry-run --planted  # the planted trial's plumbing, no model (free)
just bench-investor run --model claude-haiku-5-5 --rung S2 --planted
```

### The operator

The same keyed companies through the standardization operator
(`robosystems/operations/operators/implementations/standardize/`), which runs
on the stack's worker with the model the stack's operators are configured for:

```bash
uv run python -m benchmarks.investor.operator            # the four keyed companies
uv run python -m benchmarks.investor.operator MDLZ --model claude-opus-5-5
uv run python -m benchmarks.investor.operator KHC --skill --runs 3
```

Each company gets a new fund graph, the stand-in framework and its holon, then
one operator run queued through the API and scored by `score.py`, the same
code that scores a rung. Records are written under `runs/operator/`. The
operator reads the face of the statements, so a framework line the key fills
from a note (interest paid, for a filer that states it nowhere on the face)
comes out as not placed unless the run is given `--from-notes`, which has the
operator offer such a line the report's figures from outside the statements.
`--agreement majority` settles a line on more than half the runs.

**An rs-gaap filer style as the target.** `--style CorporateFiler` maps into
the filer style in place of the stand-in framework: the style's rows are the
lines and its own sums are the totals (`fixture.style_block`). The key is then
`keys/style/<style>/<TICKER>.json`, the rows the public SEC graph holds for
that filing, written by `graph_key.py` from a local copy of the graph
(`just sec-dump`). That key is made by code and reviewed by no one. Where a
careful read of the filing disagrees with it, the graph is what is wrong: the
fix goes into the standardization rules and the key is read again.

```bash
uv run python -m benchmarks.investor.graph_key          # the four keys, from the graph
uv run python -m benchmarks.investor.operator HSY --style CorporateFiler
# any filer the graph holds: keyed from its latest annual report, into a folder of your own
uv run python -m benchmarks.investor.graph_key AAPL XOM --out runs/keys
uv run python -m benchmarks.investor.operator AAPL XOM --style CorporateFiler --keys runs/keys
```

The style block says it is a style (`metadata.style`), so the platform places
the report's lines by code, as it does for the public SEC repository, and the
operator asks a model only about the lines code leaves under a total with no
named line. An answer every run agrees on is stored as a fix on the mapping.

Read a score on this target for what it is. The key is what code alone makes
of the filing, so the lines code places match it by construction, and a line
an agreed answer moves differs from it by design. The run prints each answer:
those are proposals for a person to judge, and one that holds across filers
belongs in the style as an anchor. A run is `stored` when the report was
stored with every check holding.

A shakedown: the four keyed filings, one model, one pass. All four stored
with every check holding; 75 to 82 of 77 to 83 keyed lines equal the key, and
the rest follow from 0 to 6 answers a filing. A style lists some rows on two
statements with a different amount on each, and a framework in a graph holds
one value an element, so the cash flow statement's copy of such a row is an
element of its own here (`fixture.style_qname`). Only the period asked for is
standardized.

From a PDF (`--readings` with `--style`) nothing carries a tag, so nearly
every line goes to a model: on the four filings, 5 to 14 lines placed by code
and about 60 to 75 by an agreed answer, every report stored with every check
holding. A report read from a page has no tag to choose between two lines of
nearly one meaning (long-term debt with and without lease obligations), and
the key, made from the filer's tags, names one of them. So the run says, of
the keyed lines not stored as keyed, how many hold the keyed amount on
another line under the same total (`score.beside`), and how many are a zero
the filer tags and the page prints as a dash: 61 to 70 of 77 to 83 keyed
lines are as keyed, 6 to 12 more are on such a line, 2 or 3 are such a zero,
and 2 to 8 are neither. Those are a difference of grain: two printed lines
the key has on one row, or a line the key leaves on a total's line for what
is left and an answer put on a named one.

**A reader outside the stack.** `--readings DIR` receives, in place of the
filing's holon, what a reader of your own read from the filing's PDF: one
`<ticker>.json` a company, holding a `reading` (the report reader's record,
`robosystems/operations/roboinvestor/reading.py`). It is built into a report
the way the report reader builds one, every value looked for on its page and
every printed total footed, and a reading with a doubt is not received unless
`--doubted` says to. `--read-only` stops there and scores tier A, with no
model call:

```bash
uv run python -m benchmarks.investor.operator --readings DIR --read-only
uv run python -m benchmarks.investor.operator --readings DIR --model openai-compat
```

A reading made from the filing's own tags holds 203 of Kraft Heinz's 215 face
values: 8 are not printed on the three statement pages, a dash the filer tags
as zero is read as a blank, and the date of the earliest opening cash balance
is not on the page.

`framework.json` gives four cash flow lines a `credit` balance (capital
expenditure, interest paid, dividends paid, share repurchases): they state
cash going out as a positive amount. The operator reads that to sign a cash
flow line from a report that prints payments as negative numbers, as a
statement read from a PDF does; the keys, made from filings, are unchanged
by it.

### Other models

An open-weight model runs through any OpenAI-compatible endpoint, as in the
ledger benchmark. A model id that is not a Claude one goes to OpenRouter
(`OPENROUTER_API_KEY`), pinned with `--provider-order` to one host and
precision with no fallback; `--base-url` points at a model server of your own
(`LOCAL_LLM_API_KEY` if it wants one). The host that served each turn, and
what it charged, are in the record.

```bash
just bench-investor run --model qwen/qwen4-35b-a3b --provider-order darkbloom/int4 \
  --effort low --rung S2 --skill --max-usd 0.5
just bench-investor run --model my-model --base-url http://127.0.0.1:18080/v1 --rung S2 --skill
```

- **Context.** A holon trial's prompt grows to about 250,000 to 290,000 tokens
  and a PDF trial's to about 490,000, so the model and the host both need a
  window that large. Hosts of one model differ in the window they serve.
- **Reasoning effort.** A reasoning model can spend a whole reply thinking and
  never make the call. `--effort low` is passed to the server as
  `reasoning_effort`; two open-weight models that finished half their trials
  at their default finished every one at `low`.
- **An empty reply** (no tool call, no text) is recorded with the stop reason
  `empty_reply` and scored `incomplete`: the host reports a normal finish for
  it, and it is not a model saying it is done.
- **Compare like with like:** the same host and precision for the models being
  compared, and a low cost cap, since a looping model spends until it is
  stopped.

Each session writes a full record (prompt, tool list size, every tool call,
token usage per turn, the score, what the graph had been taught, the stack's
version and the checkout as a release plus what is past it) under `runs/`,
which is git-ignored.

### What the local stack needs

- **Memory for the API container.** Reading a stored PDF needs about 320 MB to
  spare in the API container. At the default 1 GB every read answers "busy"
  once the API has warmed up; set `API_MEMORY_LIMIT=2g` in `.env`.
- **Room for graphs.** The local writer holds 50 graphs across all users by
  default, and a deleted graph is torn down some minutes after it is deleted.
  For long runs set `LBUG_DATABASES_PER_INSTANCE` higher in `.env`.
- **Time.** A holon trial takes two to three minutes. A PDF trial takes ten to
  thirty: the statements are typed out as rows, and a refused load means typing
  them again.

## Layout

| File | Holds |
|---|---|
| `tasks.py` | the briefs, the rungs, the upload stand-in |
| `fixture.py` | the graph, the framework and skill document loads, the filing fetch and PDF print |
| `score.py` | the three tiers |
| `framework.json` | the stand-in framework and each line's definition |
| `skill.md` | the skill document |
| `keys/` | one key per company; `keys/style/<style>/` holds the keys into a filer style |
| `graph_key.py` | writes a filer style key from the public SEC graph |
| `planted/` | the memories written to be wrong, per company |

The model loop, the providers, the MCP client and the price table are the
ledger benchmark's (`benchmarks/ledger/`).
