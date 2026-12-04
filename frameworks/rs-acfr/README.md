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
| `bridges/gasb-to-rs-acfr/v1/` | For each GASB concept, the element it rolls into (`skos:broadMatch`), or the element it is (`owl:equivalentClass`) |
| `outline.md` | The tree as plain text, generated: every element's name and label, indented under its total |
| `draft/v1.json` | The manifest, parked |

## How a report rolls up

1. A line tagged with a GASB concept follows its bridge arc to an element.
2. A line of the reporter's own is mapped to an element by whoever loads the
   report. That mapping belongs to the report, not to this framework.
3. An element's value is the one the report states for it. Where the report
   states none, it is the sum of the lines mapped to it and of the elements
   beneath it.
4. Where a report states a total and also the lines beneath it, the two are
   compared, and a difference is a finding about the mapping or the report.

A value is stated for one member of the reporting-entity axis (governmental
activities, business-type activities, the primary government, component units),
and the roll-up runs within one member.

## Changing it

The curation is two tables in
`robosystems/taxonomy/scripts/build_rs_acfr_draft.py`: the tree and the bridge
rules. Edit them and run the script; it rewrites the packages.

```bash
uv run python -m robosystems.taxonomy.scripts.build_rs_acfr_draft \
  --gasb-xsd /path/to/gasb-exposure-2026.xsd
```

GASB's schema is read for concept names only and is not kept in this
repository. Without `--gasb-xsd` the bridge is left as it is.

## Before it can be seeded

- Register the `rs-acfr` and `gasb` prefixes in the canonical context, here and
  in xbrlkit.
- Move `draft/v1.json` to `v1.json` and write the seed migration.
- Take `rs-acfr` off the unpublished list, so the catalog gives each element a page.
- Let a received report extend the framework its graph pins. The importer
  extends `rs-gaap` today.
- Confirm the terms GASB's taxonomy is published under, and add the notice
  they require.
