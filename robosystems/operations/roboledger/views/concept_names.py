"""Which concept a name given in ``canonical_concepts`` means.

A concept's own id is taken as it is. Any other name is matched in two steps:
first against the names the table gives each concept (its id in words, its
display name, its aliases), ignoring case and punctuation, which needs no
model; then, only for a name that matched none of them, by the nearest of those
names in embedding space. A nearest name is taken only when it is near and
clearly nearer than any other concept's, since a wrong match is a wrong number:
otherwise the name is refused with the concepts closest to it.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from functools import lru_cache
from typing import Any

from robosystems.models.api.views.view_config import (
  MAX_CONCEPT_NAME_LENGTH,
  MAX_CONCEPT_NAMES,
)
from robosystems.operations.roboledger.views.concept_values import (
  UnknownConceptError,
)

ALIAS, NEAREST = "alias", "nearest"

# Cosine similarity on bge-small, whose scores sit high: a word that names
# nothing financial still scores about 0.6 against some concept, and a wrong
# concept of the right statement about 0.85 ("free cash flow" against
# financing cash flow, "top line" against net income).
MIN_SIMILARITY = 0.88
# How far ahead of the next concept the nearest must be. "earnings" is as near
# operating income as net income, and "EPS" as near basic as diluted.
MIN_LEAD = 0.05
CLOSEST_SHOWN = 3


class ConceptNamesTooLargeError(ValueError):
  """More names, or a longer name, than one call takes."""


def _check_size(names: list[str]) -> None:
  if len(names) > MAX_CONCEPT_NAMES:
    raise ConceptNamesTooLargeError(
      f"canonical_concepts takes at most {MAX_CONCEPT_NAMES} names, got {len(names)}."
    )
  for name in names:
    if not isinstance(name, str):
      raise ConceptNamesTooLargeError("canonical_concepts takes names as strings.")
    if len(name) > MAX_CONCEPT_NAME_LENGTH:
      raise ConceptNamesTooLargeError(
        f"A name in canonical_concepts is at most {MAX_CONCEPT_NAME_LENGTH} "
        f"characters, got {len(name)}: {name[:40]}..."
      )


@dataclass(frozen=True)
class ConceptNames:
  """The concepts a call's names mean, and how each name that is not a
  concept's own id was matched."""

  concepts: list[str]
  matches: list[dict[str, Any]] = field(default_factory=list)


def _plain(name: str) -> str:
  return " ".join(re.sub(r"[^a-z0-9&]+", " ", name.casefold()).split())


@lru_cache(maxsize=1)
def _names() -> tuple[tuple[str, str], ...]:
  """Every (name, concept) the table gives, among the concepts that can be asked for."""
  from robosystems.adapters.sec.taxonomy import concept_tags
  from robosystems.adapters.sec.taxonomy.balance_sheet import BALANCE_SHEET_CONCEPTS
  from robosystems.adapters.sec.taxonomy.cash_flow import CASH_FLOW_CONCEPTS
  from robosystems.adapters.sec.taxonomy.income_statement import (
    INCOME_STATEMENT_CONCEPTS,
  )

  known = concept_tags()
  pairs: dict[tuple[str, str], None] = {}
  for concept in (
    INCOME_STATEMENT_CONCEPTS + BALANCE_SHEET_CONCEPTS + CASH_FLOW_CONCEPTS
  ):
    if concept.id not in known:
      continue
    for name in (concept.id, concept.display_name, *concept.aliases):
      if plain := _plain(name):
        pairs[(plain, concept.id)] = None
  return tuple(pairs)


@lru_cache(maxsize=1)
def _by_name() -> dict[str, str]:
  """Name → concept, for the names only one concept has."""
  owners: dict[str, set[str]] = {}
  for name, concept in _names():
    owners.setdefault(name, set()).add(concept)
  return {name: next(iter(found)) for name, found in owners.items() if len(found) == 1}


def _unit(vectors: list[list[float]]):
  import numpy as np

  matrix = np.asarray(vectors, dtype=np.float32)
  return matrix / np.linalg.norm(matrix, axis=1, keepdims=True)


@lru_cache(maxsize=1)
def _name_vectors():
  """The table's names embedded, once per process and only when first needed."""
  from robosystems.operations.search.embeddings import get_embedding_service

  return _unit(get_embedding_service().embed_batch([name for name, _ in _names()]))


def _nearest(names: list[str]) -> list[list[tuple[str, float]]]:
  """For each name, the concepts nearest it with their similarity, nearest first."""
  from robosystems.operations.search.embeddings import get_embedding_service

  asked = _unit(get_embedding_service().embed_batch([_plain(n) or n for n in names]))
  owners = [concept for _, concept in _names()]
  ranked = []
  for scores in asked @ _name_vectors().T:
    best: dict[str, float] = {}
    for concept, score in zip(owners, scores.tolist(), strict=True):
      if score > best.get(concept, -1.0):
        best[concept] = score
    ranked.append(sorted(best.items(), key=lambda item: -item[1]))
  return ranked


def resolve_concepts(names: list[str]) -> ConceptNames:
  """The concepts the names mean. Raises ``UnknownConceptError`` for a name
  that matches no concept closely enough, naming the closest, and
  ``ConceptNamesTooLargeError`` for more or longer names than a call takes."""
  from robosystems.adapters.sec.taxonomy import concept_tags

  _check_size(names)

  known = concept_tags()
  by_name = _by_name()
  found: dict[str, tuple[str, str, float | None]] = {}
  unmatched: list[str] = []
  for name in dict.fromkeys(names):
    if name in known:
      continue
    if concept := by_name.get(_plain(name)):
      found[name] = (concept, ALIAS, None)
    else:
      unmatched.append(name)

  closest: dict[str, list[str]] = {}
  if unmatched:
    for name, ranked in zip(unmatched, _nearest(unmatched), strict=True):
      (concept, score), runner_up = ranked[0], ranked[1][1] if len(ranked) > 1 else 0.0
      if score >= MIN_SIMILARITY and score - runner_up >= MIN_LEAD:
        found[name] = (concept, NEAREST, round(score, 3))
      else:
        closest[name] = [concept for concept, _ in ranked[:CLOSEST_SHOWN]]
  if closest:
    raise UnknownConceptError(list(closest), known, closest=closest)

  concepts = list(
    dict.fromkeys(found[name][0] if name in found else name for name in names)
  )
  matches = [
    {"asked": name, "concept": concept, "match": match}
    | ({"similarity": score} if score is not None else {})
    for name, (concept, match, score) in found.items()
  ]
  return ConceptNames(concepts=concepts, matches=matches)
