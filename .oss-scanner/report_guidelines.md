# How we would like reports written

## Layout and length
- Under one page, with these sections in this order: Summary, Attacker, Path, Reproduction,
  Impact, Suggested fix.
- One root cause per report. When the same missing check appears on several routes, file it once
  and list every affected route under Path.

## What every report should state
- Attacker: the starting position, in the threat model's terms: unauthenticated; an authenticated
  user, with their org role and graph role; a graph-scoped API key or an OAuth token bound to which
  graph; a shared-repository subscriber.
- Path: the HTTP method and route, the GraphQL field, or the MCP tool that reaches the faulty
  code, then the file and function where the check is missing or wrong.
- Whether it crosses a tenant boundary (another org's data) or stays inside one org.
- Any feature flag that must be on for the path to exist, and its default in
  `robosystems/config/env.py`.
- Reproduction: a pytest test that fails before the fix, runnable with
  `pytest <file> -q -o addopts=""` after `.oss-scanner/services.sh`, using the existing fixtures.
  A curl sequence is a fallback only where a test cannot show it.
- The severity, using the rubric in `threat_model.md`, and one line saying why it is that level.

## Style
- Plain prose, short paragraphs, no Markdown tables.
- Title: the component, then what an attacker can do (for example "graphql: a viewer can call
  mutations on a graph they can read").
- State what the code does, not what it might do: if a step was not demonstrated, say so.
