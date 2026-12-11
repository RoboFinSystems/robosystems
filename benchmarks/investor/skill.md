---
title: Standardizing a received report into the fund's framework
folder: policies
tags: [standardization, framework:stand-in]
---

# Standardizing a received report into the fund's framework

How this fund carries a company's report into its framework. Read it before
writing a mapping. It holds what is true for every company; what is true of one
company is kept as a memory about that company.

## Order of work

1. `recall` the company by name. A memory from an earlier review of this
   company outranks a general rule here.
2. Read the framework with `get-taxonomy-block`. Each line carries a definition;
   the definition decides where a reported line goes, not the line's label.
3. Create the issuer and load the report as received. Load a report whose own
   totals do not foot with the differences recorded; never change a value.
4. Read the three primary statements whole before mapping any of them.
5. Write the mapping, dry-run the standardization, read every check and every
   value left unaccounted for, correct the mapping, then store.

## Rules for every company

- **The face of the statements is the source.** A framework line is filled from
  lines on the face of the income statement, the balance sheet and the cash
  flow statement. A number that exists only in a note is not moved onto a line;
  say in the rule's note what the face leaves out.
- **One exception: a charge named in a line's definition.** Where a definition
  takes an item out of a larger reported line (an impairment inside selling and
  administrative expenses), use the company's own separately tagged amount for
  it, wherever in the filing it is stated, and subtract it from the larger line
  so nothing is counted twice.
- **Every face value is accounted for.** A reported line feeds one framework
  line, sits under a line that does, or is tied to a framework total. Nothing
  is left over without a reason.
- **Tie every total the company reports** to the framework's total. Where the
  framework's definition makes its total differ from the company's on purpose,
  leave that tie out and say why in a note.
- **Absent is a statement.** A line the company does not have is `none` and
  counts as zero. A line the company has but the report does not state on its
  face is `elsewhere`, and what depends on it is not available. Do not use
  zero for something you did not find.
- **Signs follow the framework.** An expense is positive; a line marked "income
  positive" takes a loss as negative.
- **Every judgement gets a note** on its rule: what was moved, from where, and
  the amount.

## Where filings hide things

- A charge folded into a larger expense line: impairment, restructuring,
  a litigation or integration cost inside cost of sales or selling and
  administrative expenses. The income statement's own line names (for example
  "excluding impairment losses") and the cash flow statement's adjustments show
  them.
- Items between liabilities and equity: redeemable non-controlling interests,
  temporary equity.
- Leases: finance leases usually sit inside property and debt; operating leases
  often sit inside "other" assets and liabilities and appear only in the leases
  note.
- A total that does not foot in the filing itself. Record it; the framework's
  line still takes the company's stated total where the definition says "as
  stated".
- A fiscal year that does not end on the calendar year, and a report whose
  earlier years were restated: map by the line, and let each year take its own
  values.

## After a review

When a person reviews a mapping and changes it, write down what changed:

- what is true of this company, as a memory naming the company and the
  framework;
- what would have been true for any company, as an edit to this document.
