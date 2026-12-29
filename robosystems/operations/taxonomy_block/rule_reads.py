"""Envelope rule projection: one ``rules`` row as a ``TaxonomyBlockRule``."""

from __future__ import annotations

from collections.abc import Mapping

from robosystems.models.api.taxonomy_block import TaxonomyBlockRule
from robosystems.models.extensions import Rule


def project_rule(
  rule: Rule, qname_by_element_id: Mapping[str, str | None]
) -> TaxonomyBlockRule:
  """Project one Rule row onto :class:`TaxonomyBlockRule`; an element target
  is named by its qname where ``qname_by_element_id`` holds one."""
  target_ref: str | None = None
  if rule.target_kind == "structure" and rule.target_structure_id is not None:
    target_ref = str(rule.target_structure_id)
  elif rule.target_kind == "element" and rule.target_element_id is not None:
    element_id = str(rule.target_element_id)
    target_ref = qname_by_element_id.get(element_id) or element_id
  elif rule.target_kind == "association" and rule.target_association_id is not None:
    target_ref = str(rule.target_association_id)
  elif rule.target_kind == "taxonomy" and rule.target_taxonomy_id is not None:
    target_ref = str(rule.target_taxonomy_id)

  metadata = rule.metadata_ or {}
  name = metadata.get("rule_name") or f"rule-{rule.id}"

  return TaxonomyBlockRule(
    id=rule.id,
    name=name,
    rule_category=rule.rule_category,
    rule_pattern=rule.rule_pattern,
    rule_check_kind=rule.rule_check_kind,
    rule_expression=rule.rule_expression,
    severity=rule.rule_severity,
    origin=rule.rule_origin,
    target_kind=rule.target_kind,
    target_ref=target_ref,
  )


__all__ = ["project_rule"]
