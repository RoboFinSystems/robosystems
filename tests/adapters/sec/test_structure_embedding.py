"""Tests for structure text and embeddings."""

from robosystems.adapters.sec.structure_classification import compose_structure_text


class TestComposeStructureText:
  def test_name_and_definition(self):
    result = compose_structure_text("Income Statement", "0001001 - Statement - Income")
    assert "Income Statement" in result
    assert "0001001" in result

  def test_name_only(self):
    result = compose_structure_text("Balance Sheet", None)
    assert result == "Balance Sheet"

  def test_empty(self):
    result = compose_structure_text(None, None)
    assert result == ""


class TestStructureClassifier:
  def test_embed_batch(self):
    from robosystems.adapters.sec.structure_classification import StructureClassifier

    classifier = StructureClassifier()
    embeddings = classifier.embed_batch(["revenue", "total assets"])
    assert len(embeddings) == 2
    assert len(embeddings[0]) == 384
    assert len(embeddings[1]) == 384
