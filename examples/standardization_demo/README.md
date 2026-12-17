# Standardization Demo: a PDF into a fund's own framework

An analyst outside a company gets its annual report as a PDF. This demo does
what they would do with it, through public operations only: read the
statements, put them in the fund's own framework, adjust them, and keep every
number tied to the page it was printed on.

```bash
just start                   # local stack
just demo-user               # credentials → .local/config.json
just demo-standardization    # about a minute
```

The run narrates each step as it happens and ends with a list of checks; it
exits non-zero if one fails.

## What it does

| Step | What happens | Operation |
| --- | --- | --- |
| 1 | The fund's graph is created: the `roboinvestor` extension alone, no ledger | `POST /v1/graphs` |
| 2 | The PDF is fetched from its public address, by the caller | none: the platform never fetches an address |
| 3 | The PDF is stored in the graph as a document | `create-document-upload`, `complete-document-upload` |
| 4 | The three primary statements are read as printed, and every value is boxed on its page | none: this happens on the caller's machine |
| 5 | The reading is loaded as the company's report | `create-issuer`, `ingest-report` |
| 6 | The fund's framework is loaded, the company's lines are mapped into it, and the standardized report is stored with its totals and ratios | `create-taxonomy-block`, `set-report-mapping`, `standardize-report` |
| 7 | An adjustment is proposed on one framework line and the ratios are computed a second time | `adjust-report` |
| 8 | The graph is materialized and one query walks a ratio back to the printed numbers | `materialize`, a Cypher query |

Three layers come out of it, each kept apart from the others:

- **As reported.** The company's own lines, in its own wording, each value
  with a source of the form `<address>#page=N&box=x0,y0,x1,y1`. Reading a
  document involves no judgement about what a line means.
- **Standardized.** A second report on the company in the framework's names.
  The mapping is the one place a judgement is made, so it is stored as a draft
  until a person reviews it. The platform refuses to store a standardization
  whose checks do not hold: no reported line counted twice, the framework
  foots, and every total it computes equals the total the company printed.
- **Adjusted.** An amount added to one framework line, with a reason and who
  proposed it. What was reported is never changed, and the ratios are kept
  both ways.

## Two ways to do the reading and the mapping

**The default replays a committed reading.** `readings/nestle_2024.json` holds the
statements of Nestlé's 2024 consolidated financial statements as typed from
the PDF, a mapping into the framework, and one adjustment. The PDF itself is
fetched from the company's website at run time and is not in the repository.
The result is the same every run: 198 values on pages 6, 8, 9 and 10, net debt
to EBITDA of 3.04x resting on 15 printed numbers.

The adjustment (an impairment charge the cash flow statement prints) is an
illustration recorded by the example, not an analyst's view. It is stored as
an assistant's proposal and is not accepted.

**`--ai <url>` has a model do the same three jobs on any born-digital PDF.**

```bash
just demo-standardization --ai https://example.com/annual-report.pdf
just demo-standardization --ai <url> --pages 4,6-9        # name the statement pages
just demo-standardization --ai <url> --model claude-sonnet-5-5
just demo-standardization --ai <url> --reading <reading.json>   # reuse a saved reading
```

It needs `ANTHROPIC_API_KEY` in `.env.local` and costs model tokens: about a
dollar a company on the default model in the runs made while writing this.
Each job returns typed data and is checked by something the model does not
control (`reader.py`):

| Job | Checked by |
| --- | --- |
| Read the statements | code: every value must be found on its page, and every printed total must foot to its lines, allowing for the document's own rounding |
| Draft the mapping | the platform's dry run; what does not hold is sent back to the model to correct |
| Propose adjustments | no one: they are stored as proposals and stay unaccepted |

Around those jobs the run keeps what the fund knows in the graph, the way the
benchmark's learning loop does:

- **The fund's rules are a document in the graph.** The run stores
  `benchmarks/investor/skill.md` (with what each framework line means) on its
  first run, on either path, and from then on reads the graph's copy. Correct
  the document there and the next run follows the correction.
- **Memories are recalled before the mapping.** Whatever the graph remembers
  about the company goes into the mapping prompt.
- **The run ends by reflecting.** The model looks back over its drafts and
  writes what it learned about the company as memories, each marked as an
  unreviewed first pass. In the runs made while writing this, a second run on
  the same document with those memories recalled passed every check on its
  first draft where the first run needed two. That is recall on one filing,
  not evidence about another company or another year.

The model never edits the rules document: a rule for every company is a
person's to change, after a review. `--handoff` writes a prompt for that.

The model holds no tools and never calls the platform. **What it produces is a
draft for a person to review.** The checks prove that parts add up to their
wholes, not that an amount was put on the right line: a wrong mapping can pass
every one of them. The benchmark in `benchmarks/investor/` measures how often
that happens.

## Handing over to an analyst

`--handoff` stops the first pass before adjustments. The run reads, maps and
standardizes as before, then records no adjustment: it lists the places in the
PDF worth looking at and saves prompts for the analyst who takes over in a
chat connected to the graph over MCP.

```bash
just demo-standardization --handoff
just demo-standardization --ai <url> --handoff
```

The prompts follow the order the work is done in: read the mapping rule by
rule, correct a rule and run it dry, mark the mapping reviewed, record an
adjustment (one prompt for each place listed, and a blank one for the
analyst's own), then ask for the ratio reported and adjusted with its pages.
With `--ai` the places are the model's suggestions; with the committed
reading it is the one the example ships. An adjustment a person asks for in a
chat is theirs and takes effect when recorded; nothing waits for acceptance.

## Showing it live

A run from a blank account, then the app, then a chat:

1. `just demo-user --force` makes a new user with nothing in it (the graphs of
   the user it replaces stay where they are and stop being reachable with the
   new key). Sign in to roboinvestor-app with the email and password in
   `.local/config.json`: no graph, no portfolio.
2. `just demo-standardization` creates the graph and prints a few lines of
   results a step. `--explain` adds what each step does and why, for reading
   on your own. `--pace <seconds>` slows it down or speeds it up.
3. In the app, open the company's report from the Reports page and click a
   value: the page it was read from is shown with the box drawn, from the PDF
   stored in step 3. The Comparison page shows the framework, the mapping and
   the trail.
4. The run ends by materializing the graph, so a chat connected to it over MCP
   can answer questions straight away. The run saves prompts to paste as
   `prompts.md` beside its other files (`--explain` prints them too): a question that walks a
   ratio to its pages, the proposed adjustment read back, an analyst accepting
   it, and an analyst recording one of their own.

## Flags

```bash
just demo-standardization                 # the committed reading
just demo-standardization --new-graph     # a new, empty fund graph
just demo-standardization --handoff       # no adjustment recorded; prompts for the analyst
just demo-standardization --skip-graph    # no materialization, no trace
just demo-standardization --explain       # say what each step does and why
just demo-standardization --pace 0        # no pauses
just demo-standardization --ai <url>      # a model reads the PDF
```

## Files

| File | What it is |
| --- | --- |
| `main.py` | The run, step by step |
| `reading.py` | The shape of a reading, and the build that boxes each value and checks each total |
| `reader.py` | The three model jobs behind `--ai` |
| `client.py` | The platform, through the published Python client |
| `readings/nestle_2024.json` | The committed reading, mapping and adjustment |

Each run writes the fetched PDF, the reading, the as-reported holon, the
statement pages with their boxes drawn and the prompts under
`.local/standardization_demo/`.

## What it does not do

- **Scans.** A value is boxed from the PDF's own text layer, so a scanned
  document has nothing to find.
- **Notes.** Only the three primary statements are read. A charge stated only
  in a note is not moved by the mapping; it is a person's adjustment.
- **A firm's own framework.** The framework is a stand-in
  (`benchmarks/investor/framework.json`). A firm's own loads through the same
  operation as data in its graph.
- **Currency or fiscal-year alignment.** Each company stays in its own
  currency and year.

## Re-runs

The graph is cached in `.local/config.json` under `standardization_demo` and
reused. A second run replaces the company's report (the replace key is the
company, the period end and the kind), stores a new draft version of the
mapping, and leaves a standing adjustment alone. The local stack only: the run
refuses any other address.

## Related

- [`benchmarks/investor/`](../../benchmarks/investor/) — the same job done by
  a model holding the MCP tools, scored against a reviewed mapping
- [`examples/roboinvestor_demo/`](../roboinvestor_demo/) — the portfolio side,
  and a report that arrives by share or as rows from a workbook
