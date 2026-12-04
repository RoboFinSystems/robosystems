# rs-acfr (draft, not seeded)

The roll-up tree for a government's **government-wide statements**: the
Statement of Net Position and the Statement of Activities, at the level two
governments' reports compare.

GASB's taxonomy names the lines of these statements and ships no calculations.
Governments also print them differently: one shows cash on a single line, another
splits it into current and noncurrent, a third pools it with the treasurer. One
prints income taxes as a total, another as personal and corporate. `rs-acfr`
says what adds up to what, so each report's own lines derive the same subtotals.

## Status

**A draft. Nothing here is seeded, and no graph can pin it.**

- There is no `rs-acfr/v1.json`. The manifest is at `draft/v1.json`, where
  framework discovery does not look, so no migration and no provision reads
  these packages.
- The platform's package loader does not yet know the `rs-acfr` and `gasb`
  prefixes, so it reads no elements from these files.
- The public vocabulary catalog does not publish it: `rs-acfr` is listed in
  `UNPUBLISHED_FRAMEWORKS` in `robosystems/scripts/publish_vocabulary.py`.
- Scope is the two government-wide statements. Fund statements, notes and
  required supplementary information are not covered.
- The bridge is written against GASB's **2026 exposure draft** taxonomy. GASB
  has said the draft creates no reporting requirement, and its names may change.

## What is here

| Path | What it holds |
|---|---|
| `packages/rs-acfr/v1/` | The elements: each total, the groups beneath it, and two axes with their members (reporting entity, function) |
| `packages/rs-acfr-presentation/v1/` | The order of each statement, and each axis's member tree |
| `packages/rs-acfr-calculations/v1/` | What adds up to what, and three identities that reach a total a second way |
| `bridges/gasb-to-rs-acfr/v1/` | For each GASB concept that is a part of an element, the element it rolls into (`skos:broadMatch`) |
| `outline.md` | The tree as plain text, generated: every element's name and label, indented under its total |
| `draft/v1.json` | The manifest, parked |
| `scripts/build.py` | The curation and the builder that writes everything above from it. It lives here, not in the platform package, because the platform does not read this framework |
| `scripts/roll_up.py` | The roll-up: reads reports, derives the subtotals they do not state, prints the comparison, and can save each report with its derived subtotals added |
| `NOTICE` | What is taken from GASB's taxonomy, and what is not |

## Names

An element that GASB's taxonomy also has carries GASB's name, the way an
`rs-gaap` element carries its `us-gaap` name: `rs-acfr:Assets` is `gasb:Assets`,
`rs-acfr:IncomeTax` is `gasb:IncomeTax`. 36 of the concepts are named this way,
as are the reporting-entity axis and its four members, and the build refuses a
shared name whose period type or balance differs from GASB's. A report tagged
with one of those names has stated the element, with no mapping.

The other elements are this framework's own: the subtotals GASB does not have
(`Taxes` is GASB's, `PropertyTaxes` and `GeneralRevenues` are not), the `Other`
element of each group, and the function axis's members. The bridge is only for
the many-to-one case, a detailed GASB concept that is a part of a broader
element (`gasb:MotorFuelTax` in `rs-acfr:MotorFuelAndTransportationTaxes`).

Of GASB's 461 monetary concepts, 36 are elements, 223 are bridged, 52 are left
out on purpose (gross amounts, allowances and accumulated depreciation, since
the tree is net, and the totals GASB prints across two sections), and 150 have
no rule, most of them fund-statement concepts
outside this scope. The build prints the four counts.

## How a report rolls up

1. A line tagged with a GASB concept is the element of the same name, or
   follows its bridge arc to the element it is a part of.
2. A line GASB has no concept for is tagged with the `rs-acfr` element it is
   (`rs-acfr:PropertyTaxes`), or is a concept of the reporter's own that the
   report's own calculations place under an element. That placement belongs
   to the report, not to this framework.
3. An element's value is the one the report states for it. Where the report
   states none, it is the sum of the lines mapped to it and of the elements
   beneath it.
4. Where a report states a total and also the lines beneath it, the two are
   compared, and a difference is a finding about the mapping or the report.
5. A subtotal is left blank, not derived, when a line that may belong to it is
   not placed in it: a line of its statement that no element holds, or an own
   line placed only at a total above it. A blank is better than a subtotal
   that is missing a line.

`scripts/roll_up.py` does this for any number of reports, each a holon drafted
with xbrlkit. It needs xbrlkit and nothing from the platform.

```bash
uv run python frameworks/rs-acfr/scripts/roll_up.py one.holon.jsonld two.holon.jsonld
uv run python frameworks/rs-acfr/scripts/roll_up.py --write --out-dir out *.holon.jsonld
```

The first prints one row per element and one column per report, with `*` on a
derived value, then what it could not place. `--write` also saves each report
as `<name>.rs-acfr.holon.jsonld` with its derived subtotals added as facts of
the `rs-acfr` elements, in every column the report states. Each such fact is
marked `derived` in its provenance, and a value the report states is never
added a second time. A graph loaded from those files answers a question about
an element for every report: with the reported fact where there is one
(`gasb:IncomeTax` or `rs-acfr:Taxes`), and the derived one otherwise. The
element's local name is the same either way.

Program revenues and expenses are stated by function, on the function axis, so
`ProgramRevenues`, its three types and `Expenses` are deliberately absent from
the statement order. A report that prints only that grid reaches the change in
net position through the net (expense) revenue identity, not through the main
tree. Axes and members carry a period type only because every element has one;
no value is stated for them.

The net position identity (assets and deferred outflows, less liabilities and
deferred inflows) is arithmetic across the debit and credit sides. XBRL's rule
tying a term's weight to its balance cannot express it, so it is the one
calculation here that breaks that rule, and a test names it as the exception.

A value is stated for one member of the reporting-entity axis (governmental
activities, business-type activities, the primary government, component units),
and the roll-up runs within one member.

## Changing it

The curation is two tables in
`scripts/build.py`: the tree and the bridge
rules. Edit them and run the script; it rewrites the packages. The bridge rules
are first match wins, so their order matters; `tests/taxonomy/test_rs_acfr_draft.py`
holds a set of known concept-to-element pairs.

```bash
uv run python frameworks/rs-acfr/scripts/build.py \
  --gasb-xsd /path/to/gasb-exposure-2026.xsd
```

GASB's schema is read for concept names, period types and balances only, and
is not kept in this repository. Without `--gasb-xsd` the bridge is left as it is.

## Before it can be seeded

- Register the `rs-acfr` and `gasb` prefixes in the canonical context, here and
  in xbrlkit.
- Move `draft/v1.json` to `v1.json` and write the seed migration.
- Take `rs-acfr` off the unpublished list, so the catalog gives each element a page.
- Let a received report extend the framework its graph pins. The importer
  extends `rs-gaap` today.
- Confirm the terms GASB's taxonomy is published under, and add their wording
  to `NOTICE`. The notice here was written without them.
- One name follows a misspelling in the exposure draft
  (`...OtherPostemployementBenefits`). Follow GASB when the final taxonomy
  corrects it.
