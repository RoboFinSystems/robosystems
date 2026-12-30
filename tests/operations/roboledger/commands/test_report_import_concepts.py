"""A received concept lands as an element request that says what it is."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

from xbrlkit.model import Concept

from robosystems.operations.roboledger.commands.report_import import (
  _element_request,
  _member_qnames,
)


def _concept(**fields) -> Concept:
  return Concept(
    qname="acme:X", namespace="https://example.com/acme/", name="X", **fields
  )


def _request(qname: str, concept: Concept):
  return _element_request(qname, concept, is_member=False)


def test_a_type_derived_from_monetary_is_monetary_with_its_balance() -> None:
  request = _request(
    "acme:X",
    _concept(
      item_type="nonNegativeMonetaryItemType", is_numeric=True, balance="credit"
    ),
  )
  assert (request.item_type, request.is_monetary, request.balance_type) == (
    "monetary",
    True,
    "credit",
  )


def test_a_filer_type_with_a_balance_is_monetary() -> None:
  """XBRL allows a balance on monetary items only, so a filer-defined type
  whose name says nothing is still monetary when the concept has one."""
  request = _request(
    "acme:X",
    _concept(item_type="cashAmountItemType", is_numeric=True, balance="debit"),
  )
  assert (request.item_type, request.is_monetary, request.balance_type) == (
    "monetary",
    True,
    "debit",
  )


def test_a_per_share_amount_is_a_decimal() -> None:
  """The element vocabulary has no per-share domain."""
  request = _request("acme:X", _concept(item_type="perShareItemType", is_numeric=True))
  assert (request.item_type, request.is_monetary) == ("decimal", False)


def test_the_base_types_map_onto_the_element_vocabulary() -> None:
  cases = {
    "monetaryItemType": "monetary",
    "sharesItemType": "shares",
    "percentItemType": "percent",
    "pureItemType": "ratio",
    "integerItemType": "integer",
    "textBlockItemType": "text_block",
    "stringItemType": "string",
  }
  for xbrl, expected in cases.items():
    assert _request("acme:X", _concept(item_type=xbrl)).item_type == expected


def _model(line_is_flagged: bool) -> Any:
  """A line that states a value broken out by one member, with a heading and a
  domain no fact names, all three abstract or untyped as a file writes them."""
  fact = SimpleNamespace(
    concept_qname="acme:Revenue", dims=[SimpleNamespace(member_qname="acme:East")]
  )
  return SimpleNamespace(
    facts=[fact],
    concepts={
      "acme:Revenue": _concept(
        item_type="monetaryItemType", is_domain_member=line_is_flagged
      ),
      "acme:East": _concept(is_abstract=True, is_domain_member=True),
      "acme:RegionDomain": _concept(is_abstract=True, is_domain_member=True),
      "acme:RevenueAbstract": _concept(
        is_abstract=True, is_domain_member=line_is_flagged
      ),
    },
  )


def test_a_file_that_flags_only_its_members_is_believed() -> None:
  """A Tavi report marks its members abstract, the ones no fact names too."""
  assert _member_qnames(_model(line_is_flagged=False)) == {
    "acme:East",
    "acme:RegionDomain",
  }


def test_a_file_that_flags_its_lines_is_read_by_use() -> None:
  assert _member_qnames(_model(line_is_flagged=True)) == {"acme:East"}
