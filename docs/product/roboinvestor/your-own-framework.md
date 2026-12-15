---
title: Compare companies in your own framework
description: Put each company's report into statement lines and ratios you define, adjust it the way an analyst does, and trace any number back to the page it came from.
order: 4
section: Get started
---

Every company reports in its own words. One shows "Net sales", another "Revenue from contracts with customers"; one splits selling costs from administration, another does not. Reports you have loaded keep the company's own lines, which is right for reading one company and useless for comparing five.

A framework is your side of that comparison: the statement lines, totals and ratios your fund uses for every company. Your AI assistant puts a company's report into it, and you can then adjust the result the way an analyst does. Nothing the company reported is changed along the way, and every number in your framework can be traced back to the figures it was made from.

You do this through your assistant. The app shows the result on its Comparison page. The one thing you record there is your review of a mapping.

## The three layers

1. **The report as the company stated it.** Loaded from [a file the company sent](reports-from-a-file.md), [shared from RoboLedger](reports-you-receive.md), or, for a listed company, taken from its published SEC filing by ticker.
2. **The same report in your framework.** A second report on the same company, in your lines and totals, with your ratios computed over it.
3. **Your adjustments.** Each one a record of its own with an amount and a reason, kept beside the standardized report. The reported figures and the adjusted ones are both there.

## What your assistant does

1. **Sets up your framework**, once. You describe your income statement, balance sheet and cash flow lines, which lines add up to which totals, and the ratios you want. A total is always computed from its lines, never typed in.
2. **Loads the company's report.** For a listed company, ask for its latest annual report by ticker. A filing is loaded as filed: where one of the company's own totals does not add up, the report still loads and that total is shown as failing, so you can see it and decide what it means.
3. **Writes a mapping** for that company: which of its lines fill each of yours, with the sign each enters at. A line the company does not have is marked as none. A line it states somewhere that has not been read yet is marked as that, and everything that depends on it is left empty, not zero.
4. **Shows you the mapping before it counts.** A mapping is a draft until a person has read it. Your assistant lays it out line by line, with each value in every period, and records your review when you give it. You can also mark it reviewed yourself on the Comparison page.
5. **Standardizes the report.** Before anything is saved it checks that no reported line is counted twice, that the sums your framework says must hold do (the balance sheet balancing, say), that your totals agree with the totals the company reported, and that every figure on the face of the company's statements is accounted for. A result that fails a check is shown and not saved unless you say so.

The mapping belongs to the company, so next year's report goes through the same one.

## Adjusting a report

Ask your assistant to adjust a line: take an impairment out of operating income, remove a one-off gain. It records the amount, your reason and a category, moves the line and each total above it, and gives you every ratio twice, as reported and as adjusted. An adjustment is replaced or withdrawn, never deleted, and your assistant can propose one for you to accept.

An adjustment moves its own statement only. It carries no tax effect, and nothing moves on another statement.

## When a total does not add up

A filing often has a total in a note that differs from the lines beneath it, usually because of how the company built its own table. You can record what you concluded: rounding, a line the company's calculation leaves out, a reading error. The total still shows as failing, and it shows as looked at, with who looked and when.

## Where a number came from

Ask about any figure in your framework and your assistant can walk it back: a ratio to the lines it used, a line to the company's own figures and their signs, and, for a report read from a document, to the page and the place on it.

## In the app

**Comparison** in the sidebar puts the companies side by side: one column per company over your framework's lines, totals and ratios, each in millions and in its own currency. Each column is headed by the company, its currency, the period end, how many checks passed, and whether its mapping is reviewed or still a draft. Choose up to eight companies, and the latest year or either of the two before it.

- **Click a number to see where it came from.** A panel opens beside the table. "Made from" walks the number down through your framework's lines to the company's own, with the formula under a computed line. Click a line there and "Where it was read" names it. For a line read from a document, **Show the page** opens the page in a window with a box around the value, and clicking the box shows what the value states: its concept, period, unit and the value in full. A link to the document at that page stays beside it.
- **Reported or adjusted.** When a company has an adjustment, a switch shows the adjusted values, each one that moved marked with an asterisk. Each year shows its own adjustments.
- **Mappings** shows one company's mapping as a reviewer reads it: the decisions it makes, what is on the face of the statements and not in your framework, the lines that go across one to one, and what your framework computes, with values by year and whether the mapping has been reviewed. A draft has a **Mark reviewed** button with room for a note. The review is recorded under your account with the time, and **Back to draft** takes it back.
- **Checks** lists the totals that do not add up in the reports as received, by company, with how far off each is and what was concluded about it: open, drafted and awaiting acceptance, or accepted.
- **A column headed "source replaced"** is a standardized report whose source was loaded again or deleted. Its values stand as they were made; ask your assistant to standardize the current report.

The page address holds the framework and the companies, so a link to it is the comparison. A link opens on the latest year and the reported values. On **Portfolio Reports**, a report made by standardization opens the comparison.

Marking a mapping reviewed is the only thing the page records. Setting up a framework, mapping, standardizing, adjusting and recording a conclusion on a check all happen with your assistant. The page does not convert currencies or line up fiscal years, and it has no export.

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
