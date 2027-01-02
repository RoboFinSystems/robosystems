"""What a fixed-asset schedule moves in a forecast, against a real database.

A schedule that names its asset account states net book value on it beside the
balance its entry posts. Only the posted one may move the forecast's PP&E.
"""

from __future__ import annotations

import os
import uuid
from datetime import date
from types import SimpleNamespace
from typing import Any, cast

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

import robosystems.models.extensions  # noqa: F401  (register models on ExtensionsBase)
from robosystems.models.api.extensions.schedules import (
  CreateScheduleRequest,
  EntryTemplateRequest,
  ScheduleMetadataRequest,
)
from robosystems.models.extensions import Association, Element, Structure, Taxonomy
from robosystems.operations.information_block.forecast_articulation import (
  _load_schedule_projection,
  schedule_instant_movement,
)
from robosystems.operations.roboledger.commands.schedules import create_schedule
from tests.ledger_entity import PARENT_ENTITY_ID, seed_parent_entity
from tests.tenant_schema import claim_tenant_schema, release_tenant_schema

pytestmark = pytest.mark.unit

MAR, APR = date(2026, 3, 31), date(2026, 4, 30)
GROSS = "rs-gaap:PropertyPlantAndEquipmentGross"
ACCUMULATED = (
  "rs-gaap:AccumulatedDepreciationDepletionAndAmortizationPropertyPlantAndEquipment"
)


@pytest.fixture()
def session():
  database_url = os.environ.get("TEST_DATABASE_URL")
  if not database_url:
    pytest.skip("TEST_DATABASE_URL not configured")

  schema = f"ext_fcsched_{uuid.uuid4().hex[:12]}"
  engine = create_engine(database_url)
  with engine.begin() as conn:
    claim_tenant_schema(conn, schema)

  db = sessionmaker(bind=engine)()
  db.execute(text(f'SET search_path TO "{schema}"'))
  seed_parent_entity(db)
  db.commit()
  db.execute(text(f'SET search_path TO "{schema}"'))
  try:
    yield db
  finally:
    db.rollback()
    db.close()
    with engine.begin() as conn:
      release_tenant_schema(conn, schema)
    engine.dispose()


@pytest.fixture()
def books(session) -> dict[str, str]:
  """Equipment, its accumulation and the expense, mapped to the library's
  gross and contra concepts, with the net line the forecast presents."""
  taxonomy = Taxonomy(name="Chart", taxonomy_type="chart_of_accounts")
  session.add(taxonomy)
  session.flush()
  mapping = Structure(name="Mapping", block_type="coa_mapping", taxonomy_id=taxonomy.id)
  session.add(mapping)
  session.flush()
  ids = {"mapping": str(mapping.id)}
  for key, name, balance, qname in (
    ("equipment", "Equipment", "debit", GROSS),
    ("accumulated", "Accumulated Depreciation", "credit", ACCUMULATED),
    ("depreciation", "Depreciation Expense", "debit", "rs-gaap:Depreciation"),
  ):
    account = Element(name=name, balance_type=balance, created_by="test")
    concept = Element(
      name=name, qname=qname, element_type="concept", balance_type=balance
    )
    session.add_all([account, concept])
    session.flush()
    session.add(
      Association(
        structure_id=mapping.id,
        from_element_id=account.id,
        to_element_id=concept.id,
        association_type="mapping",
      )
    )
    ids[key] = str(account.id)
  session.commit()
  return ids


def _ppe_movement(
  session, books: dict[str, str], *, credit: str, asset: str | None
) -> float:
  """April's movement in net PP&E for a $12,000 asset written off over a year."""
  create_schedule(
    session,
    CreateScheduleRequest(
      name="Roaster",
      element_ids=[books["depreciation"], books[credit]],
      period_start=date(2026, 1, 1),
      period_end=date(2026, 12, 31),
      monthly_amount=100_000,
      entry_template=EntryTemplateRequest(
        debit_element_id=books["depreciation"], credit_element_id=books[credit]
      ),
      schedule_metadata=ScheduleMetadataRequest(
        original_amount=1_200_000, asset_element_id=asset and books[asset]
      ),
    ),
    created_by="usr",
  )
  session.commit()
  projection = _load_schedule_projection(
    session,
    mapping_id=books["mapping"],
    entity_id=PARENT_ENTITY_ID,
    window_start=MAR,
    window_end=APR,
    base_is_element_ids=set(),
    base_bs_element_ids={"ppe_net"},
    ppe_net_element_id="ppe_net",
  )
  return schedule_instant_movement(
    cast(Any, SimpleNamespace(schedules=projection)), "ppe_net", APR, MAR
  )


@pytest.mark.parametrize(
  ("credit", "asset"),
  [
    ("accumulated", None),
    ("accumulated", "equipment"),
    # Written off directly: the asset is the credited account, and its balance
    # is the only one there is.
    ("equipment", None),
    ("equipment", "equipment"),
  ],
)
def test_a_month_of_depreciation_moves_net_ppe_once(session, books, credit, asset):
  assert _ppe_movement(session, books, credit=credit, asset=asset) == pytest.approx(
    -1_000
  )
