"""Block envelopes leave out the cm:Debit/cm:Credit has-part arcs.

Schedules created before the posting-role arcs were retired still carry them.
Nothing reads them, so the envelope loader must not hand them to a block.
"""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy.dialects import postgresql

from robosystems.operations.information_block.envelope import (
  load_base_envelope_atoms,
)

pytestmark = pytest.mark.unit

_ENV = "robosystems.operations.information_block.envelope"


def _association_query(session: MagicMock) -> str:
  for call in session.execute.call_args_list:
    statement = call.args[0]
    if getattr(statement, "is_select", False) and "associations" in str(statement):
      return str(
        statement.compile(
          dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
        )
      )
  raise AssertionError("the loader never queried associations")


def test_the_association_query_excludes_has_part() -> None:
  session = MagicMock()
  session.get.return_value = MagicMock(block_type="schedule", taxonomy_id="tax_1")
  session.execute.return_value.scalars.return_value.all.return_value = []
  with patch(f"{_ENV}.load_latest_fact_set_for_structure", return_value=None):
    try:
      load_base_envelope_atoms(session, "st_1", expected_block_type="schedule")
    except Exception:
      pass
  query = _association_query(session)
  assert "association_type != 'has-part'" in query
