"""Which concept a name given in ``canonical_concepts`` means."""

import pytest

from robosystems.operations.roboledger.views import (
  UnknownConceptError,
  concept_names,
  resolve_concepts,
)


class _NoModel:
  def embed_batch(self, texts):
    raise AssertionError(f"the model was asked for {texts}")


class _Model:
  """Puts a text at a chosen angle from each concept name it is told about.

  Every name of the table gets its own axis, so two names are unrelated unless
  ``near`` says otherwise: ``near[text]`` is {name of the table: similarity}.
  """

  def __init__(self, near: dict[str, dict[str, float]]):
    self.names = [name for name, _ in concept_names._names()]
    self.near = near

  def embed_batch(self, texts):
    vectors = []
    for text in texts:
      vector = [0.0] * (len(self.names) + 1)
      if text in self.names:
        vector[self.names.index(text)] = 1.0
      else:
        for name, similarity in self.near.get(text, {}).items():
          vector[self.names.index(name)] = similarity
        # The rest of the unit vector points away from every name.
        vector[-1] = max(0.0, 1.0 - sum(v * v for v in vector)) ** 0.5
      vectors.append(vector)
    return vectors


@pytest.fixture
def model(monkeypatch):
  def use(service):
    concept_names._name_vectors.cache_clear()
    monkeypatch.setattr(
      "robosystems.operations.search.embeddings.get_embedding_service",
      lambda: service,
    )

  yield use
  concept_names._name_vectors.cache_clear()


@pytest.mark.unit
def test_a_concepts_own_id_needs_no_model(model):
  model(_NoModel())

  names = resolve_concepts(["revenue", "net_income", "revenue"])

  assert names.concepts == ["revenue", "net_income"] and names.matches == []


@pytest.mark.unit
@pytest.mark.parametrize(
  ("asked", "concept"),
  [
    ("sales", "revenue"),
    ("Net Sales", "revenue"),
    ("Revenue", "revenue"),
    ("net-income", "net_income"),
    ("capex", "capital_expenditures"),
    ("R&D", "research_and_development"),
  ],
)
def test_a_name_the_concept_goes_by_needs_no_model(model, asked, concept):
  model(_NoModel())

  names = resolve_concepts([asked])

  assert names.concepts == [concept]
  assert names.matches == [{"asked": asked, "concept": concept, "match": "alias"}]


@pytest.mark.unit
def test_two_names_of_one_concept_ask_for_it_once(model):
  model(_NoModel())

  names = resolve_concepts(["sales", "revenue", "net sales"])

  assert names.concepts == ["revenue"]
  assert [match["asked"] for match in names.matches] == ["sales", "net sales"]


@pytest.mark.unit
def test_no_name_belongs_to_two_concepts():
  owners: dict[str, set[str]] = {}
  for name, concept in concept_names._names():
    owners.setdefault(name, set()).add(concept)

  assert {name: found for name, found in owners.items() if len(found) > 1} == {}


@pytest.mark.unit
def test_a_name_near_one_concept_is_read_as_it(model):
  model(_Model({"buybacks": {"share repurchases": 0.94, "dividends paid": 0.3}}))

  names = resolve_concepts(["buybacks", "total_assets"])

  assert names.concepts == ["share_repurchases", "total_assets"]
  assert names.matches == [
    {
      "asked": "buybacks",
      "concept": "share_repurchases",
      "match": "nearest",
      "similarity": 0.94,
    }
  ]


@pytest.mark.unit
def test_a_name_as_near_two_concepts_is_refused_with_them(model):
  model(_Model({"earnings": {"net income": 0.9, "operating income": 0.88}}))

  with pytest.raises(
    UnknownConceptError,
    match=r"earnings \(closest: net_income, operating_income, .*The concepts are: ",
  ):
    resolve_concepts(["revenue", "earnings"])


@pytest.mark.unit
def test_a_name_near_nothing_is_refused(model):
  model(_Model({"free cash flow": {"financing cash flow": 0.86}}))

  with pytest.raises(UnknownConceptError, match=r"free cash flow \(closest: financing"):
    resolve_concepts(["free cash flow"])


@pytest.mark.unit
def test_the_names_are_embedded_once(model):
  class Counting(_Model):
    calls = 0

    def embed_batch(self, texts):
      Counting.calls += len(texts) > 1
      return super().embed_batch(texts)

  model(Counting({"buybacks": {"share repurchases": 0.94}}))

  resolve_concepts(["buybacks"])
  resolve_concepts(["buybacks"])

  assert Counting.calls == 1
