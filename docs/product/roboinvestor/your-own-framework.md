---
title: Compare companies in your own framework
description: Put each company's report into statement lines and ratios you define, adjust it the way an analyst does, and trace any number back to the page it came from.
order: 4
section: Get started
---

Every company reports in its own words. One shows "Net sales", another "Revenue from contracts with customers"; one splits selling costs from administration, another does not. Reports you have loaded keep the company's own lines, which is right for reading one company and useless for comparing five.

A framework is your side of that comparison: the statement lines, totals and ratios your fund uses for every company. Your AI assistant puts a company's report into it, and you can then adjust the result the way an analyst does. Nothing the company reported is changed along the way, and every number in your framework can be traced back to the figures it was made from.

You do this through your assistant.

## The three layers

1. **The report as the company stated it.** Loaded from [a file the company sent](reports-from-a-file.md), [shared from RoboLedger](reports-you-receive.md), or, for a listed company, taken from its published SEC filing by ticker.
2. **The same report in your framework.** A second report on the same company, in your lines and totals, with your ratios computed over it.
3. **Your adjustments.** Each one a record of its own with an amount and a reason, kept beside the standardized report. The reported figures and the adjusted ones are both there.

## What your assistant does

1. **Sets up your framework**, once. You describe your income statement, balance sheet and cash flow lines, which lines add up to which totals, and the ratios you want. A total is always computed from its lines, never typed in.
2. **Loads the company's report.** For a listed company, ask for its latest annual report by ticker. A filing is loaded as filed: where one of the company's own totals does not add up, the report still loads and that total is shown as failing, so you can see it and decide what it means.
3. **Writes a mapping** for that company: which of its lines fill each of yours, with the sign each enters at. A line the company does not have is marked as none. A line it states somewhere that has not been read yet is marked as that, and everything that depends on it is left empty, not zero.
4. **Shows you the mapping before it counts.** A mapping is a draft until a person has read it. Your assistant lays it out line by line, with each value in every period, and records your review when you give it.
5. **Standardizes the report.** Before anything is saved it checks that no reported line is counted twice, that the sums your framework says must hold do (the balance sheet balancing, say), that your totals agree with the totals the company reported, and that every figure on the face of the company's statements is accounted for. A result that fails a check is shown and not saved unless you say so.

The mapping belongs to the company, so next year's report goes through the same one.

## Adjusting a report

Ask your assistant to adjust a line: take an impairment out of operating income, remove a one-off gain. It records the amount, your reason and a category, moves the line and each total above it, and gives you every ratio twice, as reported and as adjusted. An adjustment is replaced or withdrawn, never deleted, and your assistant can propose one for you to accept.

An adjustment moves its own statement only. It carries no tax effect, and nothing moves on another statement.

## When a total does not add up

A filing often has a total in a note that differs from the lines beneath it, usually because of how the company built its own table. You can record what you concluded: rounding, a line the company's calculation leaves out, a reading error. The total still shows as failing, and it shows as looked at, with who looked and when.

## Where a number came from

Ask about any figure in your framework and your assistant can walk it back: a ratio to the lines it used, a line to the company's own figures and their signs, and, for a report read from a document, to the page and the place on it.

## What you should check

- **The mapping.** It is where the judgement is. Read it before you rely on a comparison, above all the lines marked as none and the lines marked as stated elsewhere.
- **The checks that failed.** A report can be saved with a failing check when you ask for it. The standardized report keeps the list.
- **Stale results.** If a company's report is loaded again, the standardized report made from the earlier one is kept and marked as made from a report that is gone. Ask your assistant to standardize it again.

## What it does not do yet

- A mapping is per company and framework, not per report.
- Only money values in the report's main currency are carried into your framework. Share counts and per-share amounts stay on the company's own report.
- One standardized report is kept per company, framework and period.
- Segment and other breakdowns are loaded with the company's report and are not carried into your framework.

## Try asking

- "Set up a framework with these income statement and balance sheet lines, and net debt to EBITDA as a ratio."
- "Load [ticker]'s latest annual report and tell me which of its totals do not add up."
- "Draft a mapping for [company] into our framework and show it to me before you standardize anything."
- "Take the goodwill impairment out of operating income for last year and show me the margin both ways."
- "Where does [company]'s EBITDA come from? Walk it back to their filing."

## Go deeper

- [Standardizing a received report](https://robosystems.ai/docs/technical/roboinvestor-operations#standardizing-a-received-report-into-a-framework-of-your-own): the framework, the mapping, the checks and the limits, with the requests your assistant sends.
- [Adjusting a standardized report](https://robosystems.ai/docs/technical/roboinvestor-operations#adjusting-a-standardized-report) and [dispositions](https://robosystems.ai/docs/technical/roboinvestor-operations#dispositions-on-a-total-that-does-not-foot).
