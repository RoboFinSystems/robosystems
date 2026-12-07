# How we would like patches made

## Size and scope of a fix
- Fix the check where it belongs, once. Business logic lives in `robosystems/operations/`, and
  cross-cutting checks in `robosystems/middleware/` and `robosystems/security/`; routers, GraphQL
  resolvers and MCP tool handlers stay thin and delegate. If several surfaces share the defect, fix
  the shared function they all call rather than each call site.
- Otherwise as narrow as possible: no refactoring, renames or unrelated cleanup.
- Read configuration through `from robosystems.config import env`, never `os.getenv`.
- Never write a database migration by hand. If a fix needs a schema change, change the SQLAlchemy
  model and say in the report that a migration must be generated.
- Fail closed: an error during an authorization check denies the request.

## Code style
- Ruff formatting as configured in `pyproject.toml`: 2-space indents, 88-character lines, double
  quotes. Run `ruff format` and `ruff check` on the files you change.
- Few comments: only where the code is not obvious. No emoji.

## Tests
- Add a regression test to the nearest existing file under `tests/`, which mirrors the source
  tree (`robosystems/routers/graphs/x.py` is tested in `tests/routers/graphs/`). Mark it
  `@pytest.mark.security`.
- The test must fail before the fix and pass after it. Run the directory it lives in, not only
  the new test.

## Branch and commit message
- Against `main`.
- Conventional commit subject: `fix(<area>): <what changed>`, for example
  `fix(graphql): require write access for ledger mutations`.
- This repository is public and its history is visible before a fix is deployed: the commit
  message and any code comment say what the code now does, never how the defect could be
  exploited. No payloads, attack steps or lists of affected routes in the message.
