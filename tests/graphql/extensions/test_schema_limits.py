"""Query-bounding limiter tests for the extensions GraphQL schema.

Guards against GraphQL DoS on the small extensions OLTP pool: deeply nested
queries and alias fan-out (each resolved field can open a session). Verifies
both the limiter mechanism at our configured values and that the *real* schema
has the limits wired in.
"""

from __future__ import annotations

import random
import time

import pytest
import strawberry
from graphql import get_introspection_query, parse, validate
from strawberry.extensions import MaxAliasesLimiter, QueryDepthLimiter

from robosystems.config import env
from robosystems.graphql.limits import (
  MAX_CHARACTERS,
  MAX_LINES,
  AliasLimiter,
  DepthLimiter,
)
from robosystems.graphql.schema import schema as real_schema


@strawberry.type
class _Node:
  value: int = 1

  @strawberry.field
  def child(self) -> _Node:
    return _Node()


def _nested(levels: int) -> str:
  inner = "value"
  for _ in range(levels):
    inner = f"child {{ {inner} }}"
  return f"{{ {inner} }}"


class TestDepthLimiter:
  def test_rejects_query_deeper_than_max(self) -> None:
    max_depth = env.EXTENSIONS_GRAPHQL_MAX_DEPTH
    s = strawberry.Schema(
      query=_Node, extensions=[lambda: DepthLimiter(max_depth=max_depth)]
    )
    result = s.execute_sync(_nested(max_depth + 5))
    assert result.errors, "an over-deep query must be rejected"
    assert any("depth" in (e.message or "").lower() for e in result.errors)

  def test_allows_query_within_max(self) -> None:
    max_depth = env.EXTENSIONS_GRAPHQL_MAX_DEPTH
    s = strawberry.Schema(
      query=_Node, extensions=[lambda: DepthLimiter(max_depth=max_depth)]
    )
    result = s.execute_sync(_nested(max(1, max_depth - 5)))
    assert not result.errors, f"an in-bounds query must pass: {result.errors}"


class TestAliasLimiter:
  def test_rejects_alias_fan_out(self) -> None:
    max_aliases = env.EXTENSIONS_GRAPHQL_MAX_ALIASES
    s = strawberry.Schema(
      query=_Node,
      extensions=[lambda: AliasLimiter(max_alias_count=max_aliases)],
    )
    aliases = " ".join(f"a{i}: value" for i in range(max_aliases + 5))
    result = s.execute_sync(f"{{ {aliases} }}")
    assert result.errors, "alias fan-out beyond the cap must be rejected"


class TestRealSchemaWiring:
  """The limiters must actually be attached to the served schema."""

  def test_real_schema_configures_eight_extensions(self) -> None:
    # 5 query-bounding limiters + OpenTelemetry tracing + the two execution
    # guards (resolver offload, error masking).
    assert len(real_schema.extensions) == 8

  def test_offload_is_outside_tracing_and_masking_is_last(self) -> None:
    """Resolve hooks compose with the last extension outermost, so the offload
    must follow tracing for the span to wrap the work in the thread."""
    from strawberry.extensions.tracing.opentelemetry import (
      OpenTelemetryExtensionSync,
    )

    from robosystems.graphql.execution import (
      MaskUnexpectedErrors,
      OffloadSyncResolvers,
    )

    ordered = [ext for ext in real_schema.extensions if isinstance(ext, type)]
    assert ordered.index(OpenTelemetryExtensionSync) < ordered.index(
      OffloadSyncResolvers
    )
    assert ordered[-1] is MaskUnexpectedErrors

  def test_real_schema_rejects_overdeep_query(self) -> None:
    """Depth validation runs before resolvers, so no auth context is needed.

    Uses the recursive AccountTreeNode.children path to build a query past the
    configured maximum; a shallow real query would instead fail later (auth),
    so we assert specifically on the depth error.
    """
    inner = "name"
    for _ in range(env.EXTENSIONS_GRAPHQL_MAX_DEPTH + 12):
      inner = f"children {{ {inner} }}"
    query = f"{{ accountTree {{ roots {{ {inner} }} }} }}"
    result = real_schema.execute_sync(query)
    assert result.errors
    assert any("depth" in (e.message or "").lower() for e in result.errors)


def _document(rng: random.Random) -> str:
  """A random document with fragments that spread later fragments."""
  count = rng.randint(1, 6)

  def selection(first: int, level: int) -> str:
    parts = ["value"]
    for i in range(rng.randint(1, 3)):
      kind = rng.random()
      alias = f"a{rng.randint(0, 99)}{i}: " if rng.random() < 0.4 else ""
      if kind < 0.4 and level < 4:
        parts.append(f"{alias}child {{ {selection(first, level + 1)} }}")
      elif kind < 0.55 and level < 4:
        parts.append(f"... {{ {selection(first, level + 1)} }}")
      elif first < count:
        parts.append(f"...F{rng.randrange(first, count)}")
      else:
        parts.append("__typename")
    return " ".join(parts)

  fragments = [
    f"fragment F{i} on _Node {{ {selection(i + 1, 0)} }}" for i in range(count)
  ]
  return " ".join([f"{{ {selection(0, 0)} }}", *fragments])


def _messages(schema: strawberry.Schema, extension, document: str) -> set[str]:
  found = validate(
    schema._schema, parse(document), extension.validation_rules, max_errors=10**6
  )
  return {error.message for error in found}


def test_the_limits_count_what_strawberrys_count() -> None:
  s = strawberry.Schema(query=_Node)
  rng = random.Random(7)
  refused = 0
  for _ in range(400):
    document = _document(rng)
    for limit in (0, 2, 4, 8):
      ours = _messages(s, DepthLimiter(limit), document)
      assert ours == _messages(s, QueryDepthLimiter(limit), document), document
      refused += bool(ours)
      ours = _messages(s, AliasLimiter(limit), document)
      assert ours == _messages(s, MaxAliasesLimiter(limit), document), document
      refused += bool(ours)
  assert refused > 100


@pytest.mark.timeout(20)
@pytest.mark.parametrize(
  ("root", "on"),
  [("", "Query"), ('taxonomyBlock(id: "x")', "TaxonomyBlock")],
)
def test_a_fragment_spread_many_times_is_read_once(root: str, on: str) -> None:
  levels = 23
  query = f"{{ {root} {{ ...F0 }} }}" if root else "{ ...F0 }"
  for i in range(levels):
    query += f" fragment F{i} on {on} {{ ...F{i + 1} ...F{i + 1} }}"
  query += f" fragment F{levels} on {on} {{ __typename }}"
  started = time.monotonic()
  real_schema.execute_sync(query, context_value={"user": None, "graph_id": "library"})
  assert time.monotonic() - started < 2


_ANONYMOUS = {"user": None, "graph_id": "library"}


@pytest.mark.parametrize(
  "query",
  [
    "{ s: __schema { queryType { name } } }",
    '{ t: __type(name: "Query") { name } }',
    "{ __schema { types { n: name } } }",
    "{ __schema { ...S } } fragment S on __Schema { types { n: name } }",
    "{ ...Q } fragment Q on Query { s: __schema { queryType { name } } }",
    "{ ... { s: __schema { queryType { name } } } }",
  ],
)
def test_the_schema_is_read_once_in_a_document(query: str) -> None:
  result = real_schema.execute_sync(query, context_value=_ANONYMOUS)
  assert result.data is None
  assert [e.message for e in result.errors or []] == [
    "Aliases are not allowed on or within __schema and __type"
  ]


def test_the_introspection_a_client_sends_is_answered() -> None:
  for query in (
    get_introspection_query(),
    "{ kind: __typename __schema { queryType { name } } }",
    '{ __type(name: "Query") { name fields { name } } }',
  ):
    result = real_schema.execute_sync(query, context_value=_ANONYMOUS)
    assert result.errors is None and result.data


@pytest.mark.parametrize(
  ("query", "message"),
  [
    ("\n" * (MAX_LINES + 1) + "{ (", f"{MAX_LINES} lines"),
    ("\r" * (MAX_LINES + 1) + "{ (", f"{MAX_LINES} lines"),
    (" " * MAX_CHARACTERS + "{ (", f"{MAX_CHARACTERS} characters"),
  ],
)
def test_a_document_is_refused_by_its_size_before_it_is_parsed(query, message) -> None:
  # Not a document at all: parsing it would say so.
  result = real_schema.execute_sync(query, context_value=_ANONYMOUS)
  assert [e.message for e in result.errors or []] == [f"Query exceeds {message}"]


def test_the_largest_document_taken_is_answered() -> None:
  query = "\n" * MAX_LINES + "{ __typename }"
  result = real_schema.execute_sync(query, context_value=_ANONYMOUS)
  assert result.errors is None


def test_is_one_of_is_answered_on_every_type() -> None:
  query = "{ __schema { types { isOneOf fields { type { kind isOneOf } } } } }"
  result = real_schema.execute_sync(query, context_value=_ANONYMOUS)
  assert result.errors is None and result.data
  fields = [f for t in result.data["__schema"]["types"] for f in t["fields"] or []]
  assert {"NON_NULL", "LIST"} <= {f["type"]["kind"] for f in fields}
  assert not any(f["type"]["isOneOf"] for f in fields)
