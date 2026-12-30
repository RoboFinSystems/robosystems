"""Tests for schedule command lifecycle behavior."""

from __future__ import annotations

from dataclasses import dataclass
from unittest.mock import MagicMock

import pytest

from robosystems.models.api.extensions.schedules import (
  DeleteScheduleRequest,
  RebuildScheduleRequest,
  UpdateScheduleRequest,
)
from robosystems.models.extensions import (
  Association,
  AssociationClassification,
  FactSet,
  Rule,
  VerificationResult,
)
from robosystems.models.extensions.roboledger import Fact
from robosystems.operations.roboledger.commands.schedules import (
  delete_schedule,
  rebuild_schedule,
  update_schedule,
)


def _exec_result(
  *, row=None, scalars_all: list[str] | None = None, fetchone_row=None
) -> MagicMock:
  result = MagicMock()
  result.scalar_one_or_none.return_value = row
  result.scalars.return_value.all.return_value = scalars_all or []
  result.fetchone.return_value = fetchone_row
  return result


@dataclass
class _Query:
  model: type
  deleted_models: list[type]

  def filter(self, *_args) -> _Query:
    return self

  def delete(self, *, synchronize_session: bool = False) -> int:
    assert synchronize_session is False
    self.deleted_models.append(self.model)
    return 1


def _delete_executes(
  *,
  landed: int = 0,
  association_ids: list[str] | None = None,
  rule_ids: list[str] | None = None,
) -> list[MagicMock]:
  """`delete_schedule`'s `session.execute` calls, in order."""
  landed_row = MagicMock()
  landed_row.c = landed
  return [
    # `lock_by_id` bounds its wait, so a `SET LOCAL lock_timeout` lands here
    # before the row itself comes back from `session.get`.
    _exec_result(),
    _exec_result(scalars_all=[]),  # draft posting dates, for the fence
    _exec_result(fetchone_row=landed_row),  # landed-entry guard
    _exec_result(),  # SET LOCAL lock_timeout around the void
    _exec_result(),  # draft line items
    _exec_result(),  # draft entries
    _exec_result(scalars_all=association_ids or []),
    _exec_result(scalars_all=rule_ids or []),
  ]


def test_delete_schedule_removes_information_block_dependents_before_structure() -> (
  None
):
  from unittest.mock import patch

  structure = MagicMock()
  structure.id = "struct_sched"
  # `_load_schedule_or_404` locks by primary key and checks the
  # block type in Python, so the mock must carry it.
  structure.block_type = "schedule"

  deleted_models: list[type] = []
  session = MagicMock()
  session.get.return_value = structure
  session.execute.side_effect = _delete_executes(
    association_ids=["assoc_1", "assoc_2"], rule_ids=["rule_1"]
  )
  session.query.side_effect = lambda model: _Query(model, deleted_models)

  with patch(
    "robosystems.operations.roboledger.commands.schedules."
    "ScheduleService.void_pending_obligations",
    return_value=0,
  ):
    result = delete_schedule(
      session,
      DeleteScheduleRequest(structure_id="struct_sched"),
    )

  assert result == {"deleted": True}
  assert deleted_models == [
    VerificationResult,
    Fact,
    FactSet,
    Rule,
    AssociationClassification,
    Association,
  ]
  session.delete.assert_called_once_with(structure)
  session.commit.assert_called_once()


def test_delete_schedule_voids_pending_obligations_before_deletion() -> None:
  """Pending obligations must be voided so they don't outlive their originator."""
  from unittest.mock import patch

  structure = MagicMock()
  structure.id = "struct_sched"
  # `_load_schedule_or_404` locks by primary key and checks the
  # block type in Python, so the mock must carry it.
  structure.block_type = "schedule"

  deleted_models: list[type] = []
  session = MagicMock()
  session.get.return_value = structure
  session.execute.side_effect = _delete_executes()
  session.query.side_effect = lambda model: _Query(model, deleted_models)

  with patch(
    "robosystems.operations.roboledger.commands.schedules."
    "ScheduleService.void_pending_obligations",
    return_value=12,
  ) as void:
    delete_schedule(
      session,
      DeleteScheduleRequest(structure_id="struct_sched"),
    )

  void.assert_called_once()
  kwargs = void.call_args.kwargs
  assert kwargs["structure"] is structure
  assert kwargs["void_reason"] == "schedule_deleted"
  # Schedule deletion does NOT pass voided_by_event_id — there is no
  # successor event, the schedule simply ceases to exist.
  assert "voided_by_event_id" not in kwargs or kwargs.get("voided_by_event_id") is None
  # Classified obligations go too: their drafts are deleted with the schedule,
  # and one left behind would be stranded at every later close.
  assert kwargs["include_classified"] is True


def test_delete_schedule_refuses_when_entries_have_landed() -> None:
  """Posted entries rest on the schedule's facts, so the schedule stays."""
  from unittest.mock import patch

  import pytest

  structure = MagicMock()
  structure.id = "struct_sched"
  structure.block_type = "schedule"

  session = MagicMock()
  session.get.return_value = structure
  session.execute.side_effect = _delete_executes(landed=3)

  with (
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "ScheduleService.void_pending_obligations",
      return_value=0,
    ) as void,
    pytest.raises(ValueError, match="terminate-schedule"),
  ):
    delete_schedule(session, DeleteScheduleRequest(structure_id="struct_sched"))

  void.assert_not_called()
  session.query.assert_not_called()
  session.delete.assert_not_called()
  session.commit.assert_not_called()


def test_delete_schedule_counts_shadowed_entries_as_its_support() -> None:
  """A shadow close's expectations rest on the schedule's facts exactly as
  posted entries do: the guard asks for landed or shadowed, and refuses."""
  from unittest.mock import patch

  import pytest

  structure = MagicMock()
  structure.id = "struct_sched"
  structure.block_type = "schedule"

  session = MagicMock()
  session.get.return_value = structure
  session.execute.side_effect = _delete_executes(landed=1)

  with (
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "ScheduleService.void_pending_obligations",
      return_value=0,
    ),
    pytest.raises(ValueError, match="posted or shadowed"),
  ):
    delete_schedule(session, DeleteScheduleRequest(structure_id="struct_sched"))

  guard = session.execute.call_args_list[2].args[0]
  assert set(guard.compile().params["terminal_entry_statuses"]) == {
    "posted",
    "reversed",
    "shadowed",
  }


def test_delete_schedule_deletes_drafts_after_fencing_their_periods() -> None:
  from datetime import date
  from unittest.mock import patch

  structure = MagicMock()
  structure.id = "struct_sched"
  structure.block_type = "schedule"
  structure.entity_id = "ent_1"

  executes = _delete_executes()
  executes[1] = _exec_result(scalars_all=[date(2026, 9, 30)])
  session = MagicMock()
  session.get.return_value = structure
  session.execute.side_effect = executes
  session.query.side_effect = lambda model: _Query(model, [])

  with (
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "ScheduleService.void_pending_obligations",
      return_value=0,
    ),
    patch(
      "robosystems.operations.roboledger.commands._guards.assert_period_not_closed"
    ) as fence,
  ):
    delete_schedule(session, DeleteScheduleRequest(structure_id="struct_sched"))

  fence.assert_called_once_with(session, date(2026, 9, 30), entity_id="ent_1")
  statements = [str(call.args[0]) for call in session.execute.call_args_list]
  assert "DELETE FROM line_items" in statements[4]
  assert "DELETE FROM entries" in statements[5]


def test_update_schedule_keeps_omitted_metadata_null_in_typed_mechanics() -> None:
  structure = MagicMock()
  structure.id = "struct_sched"
  # `_load_schedule_or_404` locks by primary key and checks the
  # block type in Python, so the mock must carry it.
  structure.block_type = "schedule"
  structure.name = "Old Name"
  structure.taxonomy_id = "tax_1"
  structure.metadata_ = {
    "entry_template": {
      "debit_element_id": "elem_dr",
      "credit_element_id": "elem_cr",
    }
  }

  session = MagicMock()
  session.get.return_value = structure
  session.execute.side_effect = [
    # `lock_by_id` bounds its wait, so a `SET LOCAL lock_timeout`
    # lands here before the row itself comes back from `session.get`.
    _exec_result(),
    _exec_result(fetchone_row=MagicMock(cnt=2)),
    _exec_result(fetchone_row=MagicMock(cnt=1)),
  ]

  response = update_schedule(
    session,
    UpdateScheduleRequest(structure_id="struct_sched", name="New Name"),
  )

  assert response.name == "New Name"
  assert structure.artifact_mechanics["schedule_metadata"] is None


def test_update_schedule_preserves_unrelated_mechanics_keys() -> None:
  structure = MagicMock()
  structure.id = "struct_sched"
  structure.block_type = "schedule"
  structure.name = "Old Name"
  structure.taxonomy_id = "tax_1"
  structure.metadata_ = {"entry_template": {"debit_element_id": "elem_dr"}}
  structure.artifact_mechanics = {
    "kind": "closing_entry_generator",
    "source_transaction_id": "txn_1",
  }

  session = MagicMock()
  session.get.return_value = structure
  session.execute.side_effect = [
    _exec_result(),
    _exec_result(fetchone_row=MagicMock(cnt=2)),
    _exec_result(fetchone_row=MagicMock(cnt=1)),
  ]

  update_schedule(
    session,
    UpdateScheduleRequest(structure_id="struct_sched", name="New Name"),
  )

  assert structure.artifact_mechanics["source_transaction_id"] == "txn_1"


def test_update_schedule_template_change_triggers_supersession() -> None:
  """Changing entry_template voids + re-materializes pending events."""
  from unittest.mock import patch

  from robosystems.models.api.extensions.schedules import EntryTemplateRequest

  structure = MagicMock()
  structure.id = "struct_sched"
  # `_load_schedule_or_404` locks by primary key and checks the
  # block type in Python, so the mock must carry it.
  structure.block_type = "schedule"
  structure.name = "Existing"
  structure.taxonomy_id = "tax_1"
  structure.metadata_ = {
    "entry_template": {
      "debit_element_id": "elem_dr_old",
      "credit_element_id": "elem_cr_old",
      "entry_type": "closing",
      "memo_template": "Old memo",
      "auto_reverse": False,
    },
    "schedule_created_event_id": "evt_origin",
  }

  session = MagicMock()
  session.get.return_value = structure
  session.execute.side_effect = [
    # `lock_by_id` bounds its wait, so a `SET LOCAL lock_timeout`
    # lands here before the row itself comes back from `session.get`.
    _exec_result(),
    # The template-change branch bounds its wait for the pending obligations
    # before superseding them, so a `SET LOCAL lock_timeout` lands here.
    _exec_result(),
    _exec_result(fetchone_row=MagicMock(cnt=12)),
    _exec_result(fetchone_row=MagicMock(cnt=12)),
  ]

  with (
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "ScheduleService.supersede_pending_obligations",
      return_value=12,
    ) as supersede,
    # Redrafting runs on real Postgres in test_manual_draft_settles_obligation_db.py.
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "ScheduleService.refresh_drafts",
      return_value=0,
    ) as refresh,
    patch(
      "robosystems.operations.roboledger.commands.schedules.evaluate_rules_for_structure",
      return_value=[],
    ) as eval_rules,
    # The entity-chart check runs on real Postgres in test_entity_stamp_db.py.
    patch(
      "robosystems.operations.roboledger.commands.schedules._assert_posting_accounts"
    ),
  ):
    update_schedule(
      session,
      UpdateScheduleRequest(
        structure_id="struct_sched",
        entry_template=EntryTemplateRequest(
          debit_element_id="elem_dr_new",
          credit_element_id="elem_cr_new",
          entry_type="closing",
          memo_template="New memo",
          auto_reverse=False,
        ),
      ),
      updated_by="usr_admin",
    )

  refresh.assert_called_once()
  supersede.assert_called_once()
  kwargs = supersede.call_args.kwargs
  assert kwargs["structure"] is structure
  assert kwargs["created_by"] == "usr_admin"
  # Template change re-runs the rule engine.
  eval_rules.assert_called_once()
  rule_kwargs = eval_rules.call_args.kwargs
  assert eval_rules.call_args.args[1] == "struct_sched"
  assert rule_kwargs["created_by"] == "usr_admin"


def test_update_schedule_no_template_change_skips_supersession() -> None:
  """Renaming the schedule must not touch the obligation chain."""
  from unittest.mock import patch

  structure = MagicMock()
  structure.id = "struct_sched"
  # `_load_schedule_or_404` locks by primary key and checks the
  # block type in Python, so the mock must carry it.
  structure.block_type = "schedule"
  structure.name = "Old Name"
  structure.taxonomy_id = "tax_1"
  structure.metadata_ = {
    "entry_template": {
      "debit_element_id": "elem_dr",
      "credit_element_id": "elem_cr",
    },
    "schedule_created_event_id": "evt_origin",
  }

  session = MagicMock()
  session.get.return_value = structure
  session.execute.side_effect = [
    # `lock_by_id` bounds its wait, so a `SET LOCAL lock_timeout`
    # lands here before the row itself comes back from `session.get`.
    _exec_result(),
    _exec_result(fetchone_row=MagicMock(cnt=2)),
    _exec_result(fetchone_row=MagicMock(cnt=1)),
  ]

  with patch(
    "robosystems.operations.roboledger.commands.schedules."
    "ScheduleService.supersede_pending_obligations",
  ) as supersede:
    update_schedule(
      session,
      UpdateScheduleRequest(structure_id="struct_sched", name="New Name"),
    )

  supersede.assert_not_called()


def test_update_schedule_identical_template_skips_supersession() -> None:
  """Submitting the exact same template values is a no-op for the chain."""
  from unittest.mock import patch

  from robosystems.models.api.extensions.schedules import EntryTemplateRequest

  structure = MagicMock()
  structure.id = "struct_sched"
  # `_load_schedule_or_404` locks by primary key and checks the
  # block type in Python, so the mock must carry it.
  structure.block_type = "schedule"
  structure.name = "Existing"
  structure.taxonomy_id = "tax_1"
  structure.metadata_ = {
    "entry_template": {
      "debit_element_id": "elem_dr",
      "credit_element_id": "elem_cr",
      "entry_type": "closing",
      "memo_template": "memo",
      "auto_reverse": False,
    },
    "schedule_created_event_id": "evt_origin",
  }

  session = MagicMock()
  session.get.return_value = structure
  session.execute.side_effect = [
    # `lock_by_id` bounds its wait, so a `SET LOCAL lock_timeout`
    # lands here before the row itself comes back from `session.get`.
    _exec_result(),
    _exec_result(fetchone_row=MagicMock(cnt=2)),
    _exec_result(fetchone_row=MagicMock(cnt=1)),
  ]

  with (
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "ScheduleService.supersede_pending_obligations",
    ) as supersede,
    patch(
      "robosystems.operations.roboledger.commands.schedules._assert_posting_accounts"
    ),
  ):
    update_schedule(
      session,
      UpdateScheduleRequest(
        structure_id="struct_sched",
        entry_template=EntryTemplateRequest(
          debit_element_id="elem_dr",
          credit_element_id="elem_cr",
          entry_type="closing",
          memo_template="memo",
          auto_reverse=False,
        ),
      ),
    )

  supersede.assert_not_called()


def test_promote_obligations_maps_result_and_commits() -> None:
  """The on-demand promote-obligations command wraps the same
  ``promote_pending_obligations`` sweep the Dagster sensor uses, threads
  ``dispatch_handlers`` + actor through, commits, and maps the
  PromotionResult to the response envelope."""
  from unittest.mock import patch

  from robosystems.models.api.extensions.schedules import PromoteObligationsRequest
  from robosystems.operations.event_block.promotion import PromotionResult
  from robosystems.operations.roboledger.commands.schedules import promote_obligations

  session = MagicMock()
  fake = PromotionResult(
    graph_id="g",
    classified_event_ids=["evt_a", "evt_b"],
    dispatched_event_ids=["evt_a"],
    errors=[("evt_b", "boom")],
  )

  with patch(
    "robosystems.operations.event_block.promotion.promote_pending_obligations",
    return_value=fake,
  ) as mock_promote:
    resp = promote_obligations(
      session,
      PromoteObligationsRequest(dispatch_handlers=False),
      created_by="user_1",
    )

  assert mock_promote.call_args.kwargs["dispatch_handlers"] is False
  assert mock_promote.call_args.kwargs["created_by"] == "user_1"
  session.commit.assert_called_once()

  assert resp.classified_count == 2
  assert resp.dispatched_count == 1
  assert resp.error_count == 1
  assert resp.classified_event_ids == ["evt_a", "evt_b"]
  assert resp.errors == [{"event_id": "evt_b", "error": "boom"}]


# ─── rebuild_schedule ─────────────────────────────────────────────────────


def _rebuild_structure() -> MagicMock:
  """A schedule Structure whose stored metadata carries a full,
  reproducible definition (the post-create-schedule shape)."""
  structure = MagicMock()
  structure.id = "struct_rebuild"
  structure.name = "Depreciation Schedule"
  structure.block_type = "schedule"
  structure.taxonomy_id = "tax_1"
  structure.metadata_ = {
    "entry_template": {
      "debit_element_id": "elem_dr",
      "credit_element_id": "elem_cr",
      "entry_type": "closing",
      "memo_template": "Monthly depreciation",
      "auto_reverse": False,
    },
    "schedule_metadata": {
      "method": "straight_line",
      "original_amount": 120_000,
      "residual_value": 0,
      "useful_life_months": 12,
      "asset_element_id": "elem_asset",
      "periodic_amounts": None,
    },
    "monthly_amount": 10_000,
    "period_start": "2026-01-01",
    "period_end": "2026-03-31",
    "schedule_created_event_id": "evt_old_origin",
    "pending_event_count": 3,
  }
  structure.artifact_mechanics = {
    "source_transaction_id": "txn_origin",
    "schedule_created_event_id": "evt_old_origin",
  }
  return structure


def _rebuild_session(
  structure: MagicMock,
  *,
  posted_count: int = 0,
  old_event=None,
  originator_changes: bool = False,
) -> tuple[MagicMock, list[type]]:
  """Wire a MagicMock session for the rebuild orchestration.

  execute call order:
    1. SET LOCAL lock_timeout — `_load_schedule_or_404` bounds its wait and
       then takes the row through `session.get`, not `execute` (see below)
    2. draft posting dates for the period fence → scalars().all() (empty)
    3. posted-entry guard → fetchone → MagicMock(c=posted_count)
    4. SET LOCAL lock_timeout (bounded wait around the obligation void)
    5. select(Rule.id) for cascade delete → scalars().all()
    6. DELETE line_items (draft sweep) → execute (result unused)
    7. DELETE entries (draft sweep) → execute (result unused)
    8. SET LOCAL lock_timeout (bounded wait around the originator lock) —
       only when ``originator_changes`` (the regenerated chain stamped a new
       ``schedule_created_event_id``, so the old originator is voided)
    9. count facts → fetchone
    10. count distinct periods → fetchone
  query().filter().delete() captures the deleted models in order.
  _calendar_history_end uses
  session.query(FiscalCalendar).filter(...).first() and
  session.query(min(FiscalPeriod.start_date)).filter(...).scalar().

  session.get is now shared: `lock_by_id` fetches the locked schedule
  `Structure` through it, and the supersede path fetches the old `Event`. It
  dispatches on the entity so both get the right row.
  """
  deleted_models: list[type] = []
  session = MagicMock()
  session.execute.side_effect = [
    _exec_result(),  # SET LOCAL lock_timeout — the schedule row lock
    # Draft posting dates for the period fence, taken before the count and
    # any row lock. Empty → no fence statement follows.
    _exec_result(scalars_all=[]),
    _exec_result(fetchone_row=MagicMock(c=posted_count)),  # posted-entry guard
    # The void of the old obligation chain bounds its wait for the rows the
    # promotion sweep may hold, so a `SET LOCAL lock_timeout` lands here.
    _exec_result(),
    _exec_result(scalars_all=["rule_old_1"]),  # select(Rule.id)
    _exec_result(),  # DELETE line_items (draft sweep)
    _exec_result(),  # DELETE entries (draft sweep)
    # The originator void locks its row (`lock_by_id`) — another bounded wait.
    *([_exec_result()] if originator_changes else []),
    _exec_result(fetchone_row=MagicMock(cnt=6)),  # count facts
    _exec_result(fetchone_row=MagicMock(cnt=3)),  # count distinct periods
  ]

  def _get(entity, _ident, **_kwargs):
    return structure if entity.__name__ == "Structure" else old_event

  session.get.side_effect = _get

  # session.query(...) is used both by _calendar_history_end (no calendar,
  # no periods → None) and by the cascade deletes (.filter().delete()).
  def _query(model):
    name = getattr(model, "__name__", None)
    if name is None or name == "FiscalCalendar":
      q = MagicMock()
      q.filter.return_value.first.return_value = None
      q.filter.return_value.scalar.return_value = None
      return q
    return _Query(model, deleted_models)

  session.query.side_effect = _query
  return session, deleted_models


@pytest.fixture(autouse=True)
def _no_disposal():
  """A mock session answers every lookup, so the disposal check would always
  find one; it runs against a real database in test_schedule_rebuild_db.py."""
  from unittest.mock import patch

  with patch(
    "robosystems.operations.roboledger.commands.schedules._refuse_a_disposed_schedule"
  ):
    yield


def test_rebuild_schedule_voids_old_obligations_and_regenerates() -> None:
  from unittest.mock import patch

  structure = _rebuild_structure()
  session, deleted_models = _rebuild_session(structure)

  # create_schedule returns the (in-place) structure; stamp the fresh chain.
  rebuilt = structure
  rebuilt.metadata_ = {
    **structure.metadata_,
    "schedule_created_event_id": "evt_new_origin",
    "pending_event_count": 3,
  }

  with (
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "ScheduleService.void_pending_obligations",
      return_value=3,
    ) as void,
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "ScheduleService.create_schedule",
      return_value=rebuilt,
    ) as create,
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "evaluate_rules_for_structure",
      return_value=[],
    ),
  ):
    resp = rebuild_schedule(
      session,
      RebuildScheduleRequest(structure_id="struct_rebuild"),
      created_by="usr_admin",
    )

  # Old pending chain voided before regeneration, with the rebuild reason.
  void.assert_called_once()
  assert void.call_args.kwargs["structure"] is structure
  assert void.call_args.kwargs["void_reason"] == "schedule_rebuilt"

  # Regeneration runs in place on the SAME structure (id preserved).
  create.assert_called_once()
  ckwargs = create.call_args.kwargs
  assert ckwargs["existing_structure"] is structure
  assert ckwargs["taxonomy_id"] == "tax_1"
  assert ckwargs["monthly_amount"] == 10_000
  assert ckwargs["period_start"].isoformat() == "2026-01-01"
  assert ckwargs["period_end"].isoformat() == "2026-03-31"
  # Definition reconstructed from metadata.
  assert ckwargs["entry_template"].debit_element_id == "elem_dr"
  assert ckwargs["schedule_metadata"].original_amount == 120_000
  assert ckwargs["created_by"] == "usr_admin"

  # Old facts/factsets/rules deleted, but NOT associations or the structure.
  assert VerificationResult in deleted_models
  assert Fact in deleted_models
  assert FactSet in deleted_models
  assert Rule in deleted_models
  assert Association not in deleted_models
  session.delete.assert_not_called()

  session.commit.assert_called_once()

  # Response shape mirrors create_schedule.
  assert resp.structure_id == "struct_rebuild"
  assert resp.total_periods == 3
  assert resp.total_facts == 6
  assert resp.schedule_created_event_id == "evt_new_origin"


def test_rebuild_schedule_preserves_structure_id_and_associations() -> None:
  """The structure row + its associations survive a rebuild."""
  from unittest.mock import patch

  structure = _rebuild_structure()
  session, deleted_models = _rebuild_session(structure)

  with (
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "ScheduleService.void_pending_obligations",
      return_value=0,
    ),
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "ScheduleService.create_schedule",
      return_value=structure,
    ),
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "evaluate_rules_for_structure",
      return_value=[],
    ),
  ):
    resp = rebuild_schedule(
      session,
      RebuildScheduleRequest(structure_id="struct_rebuild"),
    )

  # Structure itself is never deleted; associations are preserved.
  session.delete.assert_not_called()
  assert Association not in deleted_models
  assert resp.structure_id == "struct_rebuild"


def test_rebuild_schedule_raises_when_definition_unreconstructable() -> None:
  """A schedule with no stored definition and no facts can't be rebuilt."""
  import pytest

  structure = MagicMock()
  structure.id = "struct_legacy"
  structure.block_type = "schedule"
  structure.metadata_ = {}  # no entry_template

  session = MagicMock()
  session.get.return_value = structure
  # Only the bounded wait's `SET LOCAL lock_timeout` reaches `execute`; the row
  # itself comes back through `session.get` under `lock_by_id`.
  session.execute.side_effect = [_exec_result()]

  with pytest.raises(ValueError, match="entry_template"):
    rebuild_schedule(
      session,
      RebuildScheduleRequest(structure_id="struct_legacy"),
    )

  session.commit.assert_not_called()


def test_rebuild_schedule_guards_posted_entries() -> None:
  """A schedule with posted closing entries refuses to rebuild."""
  from unittest.mock import patch

  import pytest

  structure = _rebuild_structure()
  # Posted-entry guard returns c=2; the rebuild must bail before any
  # void/regeneration work.
  session, _ = _rebuild_session(structure, posted_count=2)

  with (
    patch(
      "robosystems.operations.roboledger.commands.schedules._before_calendar_note",
      return_value="",
    ),
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "ScheduleService.void_pending_obligations",
      return_value=0,
    ) as void,
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "ScheduleService.create_schedule",
      return_value=structure,
    ) as create,
    pytest.raises(ValueError, match="posted"),
  ):
    rebuild_schedule(
      session,
      RebuildScheduleRequest(structure_id="struct_rebuild"),
    )

  # Guard fires before voiding/regeneration and the transaction never commits.
  void.assert_not_called()
  create.assert_not_called()
  session.commit.assert_not_called()


def test_rebuild_schedule_preserves_source_transaction_id() -> None:
  """The source_transaction_id back-ref survives a rebuild — recovered
  from artifact_mechanics and passed through to create_schedule."""
  from unittest.mock import patch

  structure = _rebuild_structure()
  session, _ = _rebuild_session(structure)

  rebuilt = structure
  rebuilt.metadata_ = {
    **structure.metadata_,
    "schedule_created_event_id": "evt_new_origin",
  }

  with (
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "ScheduleService.void_pending_obligations",
      return_value=0,
    ),
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "ScheduleService.create_schedule",
      return_value=rebuilt,
    ) as create,
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "evaluate_rules_for_structure",
      return_value=[],
    ),
  ):
    rebuild_schedule(
      session,
      RebuildScheduleRequest(structure_id="struct_rebuild"),
    )

  create.assert_called_once()
  assert create.call_args.kwargs["source_transaction_id"] == "txn_origin"


def test_rebuild_schedule_supersedes_old_originator() -> None:
  """After a rebuild the old schedule_created event is voided and back-linked
  to the new originator."""
  from unittest.mock import patch

  structure = _rebuild_structure()
  old_evt = MagicMock()
  old_evt.id = "evt_old_origin"
  old_evt.status = "committed"
  old_evt.replaced_by_event_id = None
  session, _ = _rebuild_session(structure, old_event=old_evt, originator_changes=True)

  # create_schedule re-stamps the originator on the in-place structure. Mutate
  # metadata inside the mock so the OLD id is still readable when rebuild_schedule
  # captures it (before the void), and the NEW id afterward.
  def _restamp(*_args, **_kwargs):
    structure.metadata_ = {
      **structure.metadata_,
      "schedule_created_event_id": "evt_new_origin",
    }
    return structure

  with (
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "ScheduleService.void_pending_obligations",
      return_value=0,
    ),
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "ScheduleService.create_schedule",
      side_effect=_restamp,
    ),
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "evaluate_rules_for_structure",
      return_value=[],
    ),
  ):
    rebuild_schedule(
      session,
      RebuildScheduleRequest(structure_id="struct_rebuild"),
    )

  # Old originator loaded by id, voided, and linked to its replacement.
  from robosystems.models.extensions.roboledger.event import Event

  # Locked and refreshed — a status write off a read, like every other event
  # transition.
  # `assert_any_call`, not `assert_called_once_with`: `session.get` now also
  # serves `lock_by_id`'s locked fetch of the schedule `Structure`, so the
  # Event load is one of two calls rather than the only one.
  session.get.assert_any_call(
    Event, "evt_old_origin", with_for_update=True, populate_existing=True
  )
  assert old_evt.status == "voided"
  assert old_evt.replaced_by_event_id == "evt_new_origin"


def test_reconstruct_schedule_definition_legacy_fallback() -> None:
  """A legacy schedule with no scalar inputs derives period bounds from the
  FactSet and monthly_amount from the first duration debit fact."""
  from datetime import date
  from unittest.mock import patch

  from robosystems.operations.roboledger.commands.schedules import (
    _reconstruct_schedule_definition,
  )

  structure = MagicMock()
  structure.id = "struct_legacy"
  # `_load_schedule_or_404` locks by primary key and checks the
  # block type in Python, so the mock must carry it.
  structure.block_type = "schedule"
  structure.artifact_mechanics = None
  structure.metadata_ = {
    "entry_template": {
      "debit_element_id": "elem_dr",
      "credit_element_id": "elem_cr",
    },
    # No monthly_amount / period_start / period_end → legacy fallbacks fire.
  }

  session = MagicMock()
  # 1. FactSet bounds (fetchall) → min_start / max_end rows.
  bounds_result = MagicMock()
  bounds_result.fetchall.return_value = [
    MagicMock(min_start=date(2026, 1, 1), max_end=date(2026, 2, 28)),
    MagicMock(min_start=date(2026, 2, 1), max_end=date(2026, 3, 31)),
  ]
  # 2. first duration debit fact value (scalar) → 10_000.00 dollars.
  debit_result = MagicMock()
  debit_result.scalar.return_value = 10_000.0
  session.execute.side_effect = [bounds_result, debit_result]

  with patch(
    "robosystems.operations.roboledger.commands.schedules.select",
    return_value=MagicMock(),
  ):
    (
      entry_template,
      schedule_metadata,
      monthly_amount,
      period_start,
      period_end,
      source_transaction_id,
    ) = _reconstruct_schedule_definition(session, structure)

  assert entry_template.debit_element_id == "elem_dr"
  assert schedule_metadata is None
  assert period_start == date(2026, 1, 1)
  assert period_end == date(2026, 3, 31)
  assert monthly_amount == 1_000_000  # 10_000.00 * 100 cents
  assert source_transaction_id is None


def test_reinstate_reopened_schedule_scopes_promotes_now_open_facts() -> None:
  """After the close boundary retreats, schedule facts beyond it flip
  ``historical`` → ``in_scope`` so the reopened month's movement is visible."""
  from datetime import date
  from unittest.mock import patch

  from robosystems.operations.roboledger.commands import schedules as sched_cmds

  session = MagicMock()
  exec_result = MagicMock()
  exec_result.rowcount = 3
  session.execute.return_value = exec_result

  with patch.object(
    sched_cmds, "_calendar_history_end", return_value=date(2026, 2, 28)
  ):
    n = sched_cmds.reinstate_reopened_schedule_scopes(session, "ent_1")

  assert n == 3
  stmt_arg, params = session.execute.call_args[0]
  sql = str(stmt_arg)
  assert "UPDATE facts" in sql
  assert "fact_scope = 'in_scope'" in sql
  assert "block_type = 'schedule'" in sql
  assert "entity_id = :entity_id" in sql
  assert params == {"closed_through": date(2026, 2, 28), "entity_id": "ent_1"}


def test_reinstate_reopened_schedule_scopes_handles_null_boundary() -> None:
  """When no period remains closed (boundary → None), all historical schedule
  facts reopen — the SQL guards NULL so every period is now in scope."""
  from unittest.mock import patch

  from robosystems.operations.roboledger.commands import schedules as sched_cmds

  session = MagicMock()
  exec_result = MagicMock()
  exec_result.rowcount = 5
  session.execute.return_value = exec_result

  with patch.object(sched_cmds, "_calendar_history_end", return_value=None):
    n = sched_cmds.reinstate_reopened_schedule_scopes(session, "ent_1")

  assert n == 5
  _stmt, params = session.execute.call_args[0]
  assert params == {"closed_through": None, "entity_id": "ent_1"}


# ── terminate_schedule ─────────────────────────────────────────────────────


def _terminate_structure() -> MagicMock:
  structure = MagicMock()
  structure.id = "struct_term"
  # `_load_schedule_or_404` locks by primary key and checks the block type in
  # Python, so the mock has to carry it rather than relying on a SQL predicate.
  structure.block_type = "schedule"
  structure.name = "AWS RI 2026-02 Prepaid Amortization"
  structure.artifact_mechanics = {
    "entry_template": {
      "debit_element_id": "elem_dr",
      "credit_element_id": "elem_prepaid",
    },
    "schedule_metadata": {"original_amount": 131_508},
  }
  structure.metadata_ = {
    "entry_template": {
      "debit_element_id": "elem_dr",
      "credit_element_id": "elem_prepaid",
    },
    "schedule_metadata": {"original_amount": 131_508},
  }
  return structure


def test_terminate_schedule_truncates_then_voids_scoped() -> None:
  from datetime import date
  from unittest.mock import patch

  from robosystems.models.api.extensions.schedules import TerminateScheduleRequest
  from robosystems.operations.roboledger.commands import schedules as sched_cmds

  structure = _terminate_structure()
  session = MagicMock()
  session.execute.return_value.scalar_one_or_none.return_value = structure
  # The schedule row is now fetched under a lock via `lock_by_id`.
  session.get.return_value = structure

  call_order: list[str] = []

  with (
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "ScheduleService.truncate_schedule",
      side_effect=lambda *a, **k: (
        call_order.append("truncate")
        or {
          "structure_id": "struct_term",
          "new_end_date": date(2026, 6, 30),
          "facts_deleted": 62,
          "reason": k["reason"],
        }
      ),
    ) as truncate,
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "ScheduleService.void_pending_obligations",
      side_effect=lambda *a, **k: call_order.append("void") or 31,
    ) as void,
    patch.object(sched_cmds, "_rewrite_sum_equals_rule", return_value=True) as rewrite,
  ):
    resp = sched_cmds.terminate_schedule(
      session,
      TerminateScheduleRequest(
        structure_id="struct_term",
        new_end_date=date(2026, 6, 30),
        reason="RI transferred to RFS LLC",
      ),
      created_by="usr_admin",
    )

  # Truncation (with its guards) runs BEFORE the obligation void.
  assert call_order == ["truncate", "void"]
  tkwargs = truncate.call_args.kwargs
  assert tkwargs["structure_id"] == "struct_term"
  assert tkwargs["new_end_date"] == date(2026, 6, 30)
  assert tkwargs["updated_by"] == "usr_admin"

  # The void is scoped past the cutoff and reaches classified strays.
  vkwargs = void.call_args.kwargs
  assert vkwargs["structure"] is structure
  assert vkwargs["period_start_after"] == date(2026, 6, 30)
  assert vkwargs["include_classified"] is True
  assert vkwargs["void_reason"] == "schedule_terminated: RI transferred to RFS LLC"

  rewrite.assert_called_once()
  session.commit.assert_called_once()

  assert resp.structure_id == "struct_term"
  assert resp.new_end_date == date(2026, 6, 30)
  assert resp.facts_deleted == 62
  assert resp.obligations_voided == 31
  assert resp.rule_updated is True


def test_terminate_schedule_truncation_guard_stops_everything() -> None:
  from datetime import date
  from unittest.mock import patch

  import pytest

  from robosystems.models.api.extensions.schedules import TerminateScheduleRequest
  from robosystems.operations.roboledger.commands import schedules as sched_cmds

  structure = _terminate_structure()
  session = MagicMock()
  session.execute.return_value.scalar_one_or_none.return_value = structure
  # The schedule row is now fetched under a lock via `lock_by_id`.
  session.get.return_value = structure

  with (
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "ScheduleService.truncate_schedule",
      side_effect=ValueError("Cannot truncate: 3 posted entries exist"),
    ),
    patch(
      "robosystems.operations.roboledger.commands.schedules."
      "ScheduleService.void_pending_obligations"
    ) as void,
  ):
    with pytest.raises(ValueError, match="posted entries"):
      sched_cmds.terminate_schedule(
        session,
        TerminateScheduleRequest(
          structure_id="struct_term",
          new_end_date=date(2026, 6, 30),
          reason="early end",
        ),
      )

  void.assert_not_called()
  session.commit.assert_not_called()


def test_rewrite_sum_equals_rule_reanchors_to_remaining_curve() -> None:
  from decimal import Decimal
  from unittest.mock import patch

  from robosystems.operations.roboledger.commands.schedules import (
    _rewrite_sum_equals_rule,
  )

  structure = _terminate_structure()

  rule = MagicMock()
  rule.id = "rule_sum"
  rule.rule_expression = "sum($periodic_amount) = 1315.08"
  rule.metadata_ = {"expected_total": 1315.08}

  rule_result = MagicMock()
  rule_result.scalars.return_value.first.return_value = rule
  sum_result = MagicMock()
  sum_result.scalar.return_value = Decimal("182.65")

  session = MagicMock()
  session.execute.side_effect = [rule_result, sum_result]
  deleted_models: list[type] = []
  session.query.side_effect = lambda model: _Query(model, deleted_models)

  with patch("robosystems.operations.roboledger.commands.schedules.flag_modified"):
    assert _rewrite_sum_equals_rule(session, structure) is True

  # `expected_total` is what the evaluator compares against — asserting only
  # the expression is what let the original bug ship green.
  assert rule.metadata_["expected_total"] == 182.65
  assert rule.rule_expression == "sum($periodic_amount) = 182.65"
  # The stored basis has to follow, or `rebuild-schedule` redistributes the
  # pre-truncation total across the surviving months and rewrites posted history.
  assert structure.metadata_["schedule_metadata"]["original_amount"] == 18_265
  assert VerificationResult in deleted_models


def test_rewrite_sum_equals_rule_keeps_the_residual_in_the_basis() -> None:
  """Generation expenses original_amount less residual_value, so the stored
  basis must be the surviving total plus the residual for a rebuild to
  reproduce the truncated curve."""
  from decimal import Decimal
  from unittest.mock import patch

  from robosystems.operations.roboledger.commands.schedules import (
    _rewrite_sum_equals_rule,
  )

  structure = _terminate_structure()
  structure.metadata_["schedule_metadata"]["residual_value"] = 10_000

  rule = MagicMock()
  rule.metadata_ = {"expected_total": 1215.08}
  rule_result = MagicMock()
  rule_result.scalars.return_value.first.return_value = rule
  sum_result = MagicMock()
  sum_result.scalar.return_value = Decimal("182.65")
  session = MagicMock()
  session.execute.side_effect = [rule_result, sum_result]
  session.query.side_effect = lambda model: _Query(model, [])

  with patch("robosystems.operations.roboledger.commands.schedules.flag_modified"):
    assert _rewrite_sum_equals_rule(session, structure) is True

  assert rule.metadata_["expected_total"] == 182.65
  assert structure.metadata_["schedule_metadata"]["original_amount"] == 28_265


def test_rewrite_sum_equals_rule_preserves_unrelated_mechanics_keys() -> None:
  from decimal import Decimal
  from unittest.mock import patch

  from robosystems.operations.roboledger.commands.schedules import (
    _rewrite_sum_equals_rule,
  )

  structure = _terminate_structure()
  structure.artifact_mechanics["source_transaction_id"] = "txn_1"

  rule = MagicMock()
  rule.metadata_ = {"expected_total": 1315.08}
  rule_result = MagicMock()
  rule_result.scalars.return_value.first.return_value = rule
  sum_result = MagicMock()
  sum_result.scalar.return_value = Decimal("182.65")
  session = MagicMock()
  session.execute.side_effect = [rule_result, sum_result]
  session.query.side_effect = lambda model: _Query(model, [])

  with patch("robosystems.operations.roboledger.commands.schedules.flag_modified"):
    assert _rewrite_sum_equals_rule(session, structure) is True

  assert structure.artifact_mechanics["source_transaction_id"] == "txn_1"
  assert structure.artifact_mechanics["schedule_metadata"]["original_amount"] == (
    18_265
  )


def test_rewrite_sum_equals_rule_noops_without_rule() -> None:
  from robosystems.operations.roboledger.commands.schedules import (
    _rewrite_sum_equals_rule,
  )

  structure = _terminate_structure()
  rule_result = MagicMock()
  rule_result.scalars.return_value.first.return_value = None
  session = MagicMock()
  session.execute.return_value = rule_result

  assert _rewrite_sum_equals_rule(session, structure) is False
  session.query.assert_not_called()


class TestScheduleLoaderTakesABoundedLock:
  """`_load_schedule_or_404` must lock, and must bound the wait.

  Every caller — update, terminate, delete, rebuild — reads the entry template
  and the originator event id out of this row and writes back a decision
  derived from them, so the read has to be locked.

  It has to be *bounded* for a separate reason that is easy to miss: all four
  are request-path operations declaring `RowLockedError: 409` in their
  `error_map` for contention here. A bare `with_for_update()` never raises it —
  the caller blocks until the interactive statement-timeout ceiling and gets a
  generic 504 instead of the fast, documented 409, pinning a pooled connection
  for the whole wait. That is the failure `operations/locking.py` exists to
  prevent, and the reason `lock_by_id` wraps `bounded_lock_wait`.
  """

  def _source(self) -> str:
    from pathlib import Path

    from robosystems.operations.roboledger.commands import schedules as mod

    source = Path(mod.__file__).read_text()
    start = source.index("def _load_schedule_or_404")
    return source[start : source.index("\ndef ", start + 1)]

  def test_takes_the_row_lock(self):
    body = self._source()
    assert "lock_by_id(" in body or "with_for_update(" in body

  def test_bounds_the_wait(self):
    body = self._source()
    assert "bounded_lock_wait(" in body or "lock_by_id(" in body, (
      "an unbounded lock here blocks to the statement-timeout ceiling and "
      "surfaces as 504, defeating the RowLockedError: 409 these callers declare"
    )
