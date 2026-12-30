"""Limits on a GraphQL document, checked before any of it is executed.

Depth and aliases are counted as Strawberry's own limiters count them, with
each fragment read once however many times it is spread.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator

from graphql import GraphQLError
from graphql.language import (
  DocumentNode,
  FieldNode,
  FragmentDefinitionNode,
  FragmentSpreadNode,
  OperationDefinitionNode,
  SelectionNode,
  SelectionSetNode,
)
from graphql.validation import ValidationContext, ValidationRule
from strawberry.extensions import AddValidationRules, SchemaExtension
from strawberry.extensions.utils import is_introspection_key

# A document's own text: blank space is no token, and an error reads the lines.
MAX_CHARACTERS = 50_000
MAX_LINES = 1_000

_Walk = Callable[[SelectionSetNode | None], int]


def oversized(query: str) -> str | None:
  """What is wrong with a document's size, read before it is parsed."""
  if len(query) > MAX_CHARACTERS:
    return f"Query exceeds {MAX_CHARACTERS} characters"
  if query.count("\n") + query.count("\r") > MAX_LINES:
    return f"Query exceeds {MAX_LINES} lines"
  return None


class SourceLimiter(SchemaExtension):
  """Refuse a document by the size of its text, before it is parsed."""

  def on_operation(self) -> Iterator[None]:
    refusal = oversized(self.execution_context.query or "")
    if refusal:
      raise GraphQLError(refusal)
    yield


def _operations(document: DocumentNode) -> list[OperationDefinitionNode]:
  return [d for d in document.definitions if isinstance(d, OperationDefinitionNode)]


def _walker(
  document: DocumentNode,
  combine: Callable[[list[int]], int],
  field: Callable[[FieldNode, _Walk], int],
) -> _Walk:
  """A walk of a selection set: ``field`` gives a field's figure and ``combine``
  joins those beside each other. A fragment's figure does not depend on where
  it is spread, so it is worked out once and kept."""
  fragments = {
    d.name.value: d
    for d in document.definitions
    if isinstance(d, FragmentDefinitionNode)
  }
  known: dict[str, int] = {}

  def of(node: SelectionNode) -> int:
    if isinstance(node, FieldNode):
      return field(node, walk)
    if isinstance(node, FragmentSpreadNode):
      name = node.name.value
      if name not in known:
        # A fragment that reaches itself, or that is not defined, adds nothing
        # here; the standard rules refuse the document.
        known[name] = 0
        if name in fragments:
          known[name] = walk(fragments[name].selection_set)
      return known[name]
    return walk(getattr(node, "selection_set", None))

  def walk(selection_set: SelectionSetNode | None) -> int:
    if selection_set is None:
      return 0
    return combine([of(node) for node in selection_set.selections])

  return walk


def _field_depth(node: FieldNode, walk: _Walk) -> int:
  # Introspection fields are not counted, so SDK codegen passes.
  if node.selection_set is None or is_introspection_key(node.name.value):
    return 0
  return 1 + walk(node.selection_set)


def _any_depth(node: FieldNode, walk: _Walk) -> int:
  return 1 + walk(node.selection_set) if node.selection_set else 0


def _fields(node: FieldNode, walk: _Walk) -> int:
  return 1 + walk(node.selection_set)


def _field_aliases(node: FieldNode, walk: _Walk) -> int:
  return int(node.alias is not None) + walk(node.selection_set)


def _deepest(depths: list[int]) -> int:
  return max(depths, default=0)


def operation_sizes(document: DocumentNode) -> list[tuple[int, int, int]]:
  """(depth, fields, aliases) of each operation, with what it spreads counted
  at every place it is spread and introspection counted as any field is."""
  depth = _walker(document, _deepest, _any_depth)
  fields = _walker(document, sum, _fields)
  aliases = _walker(document, sum, _field_aliases)
  return [
    (1 + depth(o.selection_set), fields(o.selection_set), aliases(o.selection_set))
    for o in _operations(document)
  ]


class DepthLimiter(AddValidationRules):
  """Refuse an operation nested deeper than ``max_depth``."""

  def __init__(self, max_depth: int) -> None:
    class DepthRule(ValidationRule):
      def __init__(self, context: ValidationContext) -> None:
        super().__init__(context)
        walk = _walker(context.document, _deepest, _field_depth)
        for operation in _operations(context.document):
          if walk(operation.selection_set) > max_depth:
            name = operation.name.value if operation.name else "anonymous"
            context.report_error(
              GraphQLError(
                f"'{name}' exceeds maximum operation depth of {max_depth}",
                [operation],
              )
            )

    super().__init__([DepthRule])


class AliasLimiter(AddValidationRules):
  """Refuse a document with more than ``max_alias_count`` aliases, an alias in
  a fragment counted at every place the fragment is spread."""

  def __init__(self, max_alias_count: int) -> None:
    class AliasRule(ValidationRule):
      def __init__(self, context: ValidationContext) -> None:
        super().__init__(context)
        walk = _walker(context.document, sum, _field_aliases)
        total = sum(walk(o.selection_set) for o in _operations(context.document))
        if total > max_alias_count:
          found = total if total < 1_000_000 else "Too many"
          context.report_error(
            GraphQLError(f"{found} aliases found. Allowed: {max_alias_count}")
          )

    super().__init__([AliasRule])


class SingleIntrospection(AddValidationRules):
  """Refuse an alias on ``__schema`` or ``__type``, or beneath one. Without
  aliases a document reads the schema once, however often it asks."""

  def __init__(self) -> None:
    class IntrospectionRule(ValidationRule):
      def __init__(self, context: ValidationContext) -> None:
        super().__init__(context)
        aliases = _walker(context.document, sum, _field_aliases)

        def of_field(node: FieldNode, walk: _Walk) -> int:
          if node.name.value in ("__schema", "__type"):
            return _field_aliases(node, aliases)
          return walk(node.selection_set)

        walk = _walker(context.document, sum, of_field)
        if any(walk(o.selection_set) for o in _operations(context.document)):
          context.report_error(
            GraphQLError("Aliases are not allowed on or within __schema and __type")
          )

    super().__init__([IntrospectionRule])
