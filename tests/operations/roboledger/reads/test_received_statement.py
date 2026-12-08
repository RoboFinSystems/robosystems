"""``get_statement`` on a report this graph received: it renders under the
sender's Style, never asks the receiving graph's own books when they begin,
and a file loaded onto a counterparty renders instead of raising."""

from __future__ import annotations

from datetime import date
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from robosystems.operations.roboledger.reads.reports import get_statement
from robosystems.operations.roboledger.reports.facts import FactGrid, PeriodSpec

pytestmark = pytest.mark.unit

_MOD = "robosystems.operations.roboledger.reads.reports"


def _report(**kw) -> SimpleNamespace:
  base = {
    "id": "rpt_in",
    "period_start": date(2026, 1, 1),
    "period_end": date(2026, 3, 31),
    "comparative": False,
    "periods": None,
    "entity_id": None,
    "source_graph_id": None,
    "origin": "authored",
  }
  base.update(kw)
  return SimpleNamespace(**base, is_received=base["origin"] != "authored")


def _session(report) -> MagicMock:
  session = MagicMock()
  session.get.return_value = report
  fact = SimpleNamespace(
    element_id="el_rev",
    value=100.0,
    period_start=date(2026, 1, 1),
    period_end=date(2026, 3, 31),
    period_type="duration",
    qname="rs-gaap:Revenues",
    name="Revenues",
    trait="Revenue",
    balance_type="credit",
  )
  session.execute.return_value = iter([fact])
  return session


def _render(report, **patches):
  grid = FactGrid(
    structure_id="st_is",
    structure_name="Income Statement",
    block_type="income_statement",
    periods=[PeriodSpec(start=date(2026, 1, 1), end=date(2026, 3, 31), label="Q1")],
  )
  with (
    patch("robosystems.operations.roboledger.commands.report_columns.refresh_for_read"),
    patch(f"{_MOD}.render_structure_view", return_value=grid) as render,
    patch(f"{_MOD}.load_entity_reporting_style", return_value="style_sender") as style,
    patch(f"{_MOD}.load_primary_reporting_style", return_value="style_fund"),
    patch(f"{_MOD}.find_linked_entity_id", return_value="ent_linked") as linked,
    patch(f"{_MOD}.report_entity_id", return_value="entity_kg_sender"),
    patch(f"{_MOD}.columns_before_the_books") as before,
    patch(
      f"{_MOD}.resolve_entity_id",
      side_effect=AssertionError("a received report is not the graph's books"),
    ),
  ):
    response = get_statement(_session(report), "kg_fund", report.id, "income_statement")
  return response, render, style, linked, before


def test_a_shared_report_renders_under_the_senders_style():
  report = _report(origin="shared", source_graph_id="kg_sender")

  response, render, style, linked, before = _render(report)

  assert response is not None
  assert response.structure_id == "st_is"
  linked.assert_called_once()
  assert linked.call_args.args[1] == "kg_sender"
  style.assert_called_once()
  assert style.call_args.args[1] == "ent_linked"
  assert render.call_args.kwargs["reporting_style_id"] == "style_sender"
  before.assert_not_called()


def test_a_file_loaded_onto_a_counterparty_renders():
  report = _report(origin="uploaded", entity_id="ent_issuer")

  response, render, style, _, before = _render(report)

  assert response is not None
  assert response.structure_id == "st_is"
  assert style.call_args.args[1] == "ent_issuer"
  before.assert_not_called()
