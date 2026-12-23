"""Structure classification for SEC XBRL."""

from __future__ import annotations

import numpy as np
from xbrlkit.serialize.lpg import (
  parse_structure_definition as parse_structure_definition,
)

from robosystems.logger import logger


def compose_structure_text(name: str | None, definition: str | None) -> str:
  """Compose a text representation of a structure for embedding."""
  parts = []
  if name:
    parts.append(name)
  if definition:
    parts.append(definition)
  return " | ".join(parts) if parts else ""


# Standardization's title rule names the four statements it reads; the graph
# also types the equity statement and each statement's parenthetical.
_STATEMENT_TYPES = {
  "income": "income_statement",
  "balance": "balance_sheet",
  "cashflow": "cash_flow_statement",
  "comprehensive": "comprehensive_income",
}
_PARENTHETICAL = ("(parenthetical)", "[parenthetical]", "parenthetical")
_STATEMENT_MARK = " - statement - "


def classify_statement(definition: str | None) -> str | None:
  """The canonical type of a Statement structure, from its definition
  (``"0000004 - Statement - Consolidated Balance Sheets"``), or None.

  ``statement_of`` decides income, balance sheet, cash flow and comprehensive
  income, so the graph and the standardized rows agree on which is which: one
  statement of operations and comprehensive loss is the income statement. A
  parenthetical takes its statement's type, and a statement of stockholders'
  equity or deficit is ``equity_statement``.
  """
  from robosystems.operations.standardization.report_lines import statement_of

  text = (definition or "").lower()
  if _STATEMENT_MARK not in text:
    return None
  for mark in _PARENTHETICAL:
    text = text.replace(mark, "")

  kind = statement_of(text)
  if kind:
    return _STATEMENT_TYPES[kind]

  title = text.split(_STATEMENT_MARK, 1)[1]
  if ("equity" in title or "deficit" in title) and (
    "holders" in title or "changes in" in title
  ):
    return "equity_statement"
  return None


class SemanticEnricher:
  """Embedding-based canonical matching for structures and free-text queries.

  The fastembed model loads on first use: ``adapters/__init__.py`` imports all
  adapter code eagerly.
  """

  def __init__(self) -> None:
    self._model = None
    self._structure_taxonomy = None

  # -- Lazy model loading ---------------------------------------------------

  @property
  def model(self):
    if self._model is None:
      from fastembed import TextEmbedding

      logger.info("Loading fastembed model BAAI/bge-small-en-v1.5")
      self._model = TextEmbedding("BAAI/bge-small-en-v1.5")
    return self._model

  @property
  def structure_taxonomy(self):
    if self._structure_taxonomy is None:
      from robosystems.adapters.sec.taxonomy import get_structure_taxonomy

      self._structure_taxonomy = get_structure_taxonomy(model=self.model)
    return self._structure_taxonomy

  # -- Embedding ------------------------------------------------------------

  def embed_batch(self, texts: list[str]) -> list[list[float]]:
    embeddings = list(self.model.embed(texts))
    return [emb.tolist() for emb in embeddings]

  # -- Canonical matching --------------------------------------------------

  def match_structure_canonical(self, embedding: list[float]) -> str | None:
    """Best canonical structure type for an embedding, or None below 0.70."""
    taxonomy = self.structure_taxonomy
    if not taxonomy:
      return None

    query_vec = np.array(embedding, dtype=np.float32)
    query_norm = np.linalg.norm(query_vec)
    if query_norm == 0:
      return None

    best_id = None
    best_score = 0.0

    for concept in taxonomy:
      if concept.embedding is None:
        continue
      tax_vec = np.array(concept.embedding, dtype=np.float32)
      tax_norm = np.linalg.norm(tax_vec)
      if tax_norm == 0:
        continue
      cos_sim = float(np.dot(query_vec, tax_vec) / (query_norm * tax_norm))
      if cos_sim > best_score:
        best_score = cos_sim
        best_id = concept.id

    return best_id if best_score >= 0.70 else None

  # -- Disclosure rules ---------------------------------------------------

  @staticmethod
  def detect_dei_structure(structure_elements: list[str]) -> str | None:
    """Any dei: element makes a structure DocumentInformation or EntityInformation."""
    dei_elements = [q for q in structure_elements if q.startswith("dei:")]
    if not dei_elements:
      return None

    entity_indicators = {
      "dei:EntityRegistrantName",
      "dei:EntityCentralIndexKey",
      "dei:EntityFileNumber",
      "dei:EntityTaxIdentificationNumber",
      "dei:EntityIncorporationStateCountryCode",
    }
    document_indicators = {
      "dei:DocumentType",
      "dei:DocumentPeriodEndDate",
      "dei:DocumentFiscalYearFocus",
      "dei:DocumentFiscalPeriodFocus",
      "dei:AmendmentFlag",
    }

    dei_set = set(dei_elements)
    entity_count = len(dei_set & entity_indicators)
    document_count = len(dei_set & document_indicators)

    if entity_count > document_count:
      return "EntityInformation"
    return "DocumentInformation"

  @staticmethod
  def detect_balance_sheet_rollup(structure_elements: list[str]) -> str | None:
    """Detect AssetsRollUp or LiabilitiesAndEquityRollUp by root elements.

    At least two structural companions (AssetsCurrent, LiabilitiesCurrent, ...)
    are required, so VIE or segment disclosures that merely cite the totals
    don't match.
    """
    element_set = set(structure_elements)

    assets_roots = {
      "us-gaap:Assets",
    }
    liab_equity_roots = {
      "us-gaap:LiabilitiesAndStockholdersEquity",
    }
    balance_sheet_companions = {
      "us-gaap:AssetsCurrent",
      "us-gaap:LiabilitiesCurrent",
      "us-gaap:AssetsAbstract",
      "us-gaap:RetainedEarningsAccumulatedDeficit",
      "us-gaap:CommitmentsAndContingencies",
      "us-gaap:AccumulatedOtherComprehensiveIncomeLossNetOfTax",
    }

    has_assets = bool(element_set & assets_roots)
    has_liab_equity = bool(element_set & liab_equity_roots)
    companion_count = len(element_set & balance_sheet_companions)

    if companion_count < 2:
      return None

    # Both totals: assets, which maps to canonical total_assets.
    if has_assets:
      return "AssetsRollUp"
    if has_liab_equity:
      return "LiabilitiesAndEquityRollUp"
    return None
