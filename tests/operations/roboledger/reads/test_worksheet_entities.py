"""The worksheet reports each entity's stored consolidation method.

The parent is in the sum by being the parent, not by a method: its record
says `none`, and the worksheet said `full`.
"""

from __future__ import annotations

from datetime import date
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from robosystems.operations.roboledger.reads.reports import _worksheet_entities

pytestmark = pytest.mark.unit


def _entity(id_, role, method, pct=None):
  return SimpleNamespace(
    id=id_,
    name=id_,
    entity_role=role,
    consolidation_method=method,
    ownership_pct=pct,
    joined_on=date(2026, 1, 1),
    left_on=None,
  )


def test_each_entity_reads_its_stored_method():
  session = MagicMock()
  session.execute.return_value.all.return_value = [
    _entity("ent_parent", "operating", "none"),
    _entity("ent_cafe", "operating", "full", 100),
    _entity("ent_adj", "consolidation", "none"),
    _entity("ent_kiosk", "operating", "equity", 40),
  ]

  entities = _worksheet_entities(session, "ent_parent")

  assert [(e.member.id, e.method, e.kind) for e in entities] == [
    ("ent_parent", "none", "member"),
    ("ent_cafe", "full", "member"),
    ("ent_adj", "none", "adjustments"),
    ("ent_kiosk", "equity", "not_summed"),
  ]
