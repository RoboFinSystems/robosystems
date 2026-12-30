"""A received concept lands as an element request that says what it is."""

from __future__ import annotations

from xbrlkit.model import Concept

from robosystems.operations.roboledger.commands.report_import import _element_request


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
