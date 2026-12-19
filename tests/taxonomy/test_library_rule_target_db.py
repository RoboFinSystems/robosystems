"""A re-pointed library rule moves in the library and in every tenant.

A rule's id is keyed on its package and local id, so re-pointing it in the
source keeps the row. The writers once refreshed its expression and message on
conflict and never its target, so a database seeded before the change kept the
old target for good. When that target was a concept the tenant curation leaves
out, the rule was copied into a new tenant without its element and the copy
failed on the foreign key: no graph could be provisioned. Runs against the test
Postgres with two throwaway schemas standing in for ``public`` and a tenant.
"""

from __future__ import annotations

import os
import uuid
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

import robosystems.models.extensions  # noqa: F401  (register models on ExtensionsBase)
from robosystems.operations.taxonomy_block.library_creator import (
  create_library_rules,
  create_library_taxonomy_elements,
)
from robosystems.taxonomy import writer
from robosystems.taxonomy.model import (
  ElementSpec,
  LabelSpec,
  RuleSpec,
  RuleTargetSpec,
  TaxonomyPackage,
)
from robosystems.taxonomy.writer import (
  SET_LIBRARY_RESYNC,
  copy_library_into_tenant,
  resync_library_into_tenant,
)
from tests.tenant_schema import claim_tenant_schema, release_tenant_schema

pytestmark = pytest.mark.unit

PIN = {"fac": "v1"}


def _element(name: str) -> ElementSpec:
  return ElementSpec(
    qname=f"fac:{name}",
    namespace="fac",
    namespace_uri="http://fac.example.com/",
    name=name,
    balance_type="debit",
    period_type="instant",
    source="fac",
    labels=[LabelSpec(role="standard", language="en", text=name)],
  )


def _package(target: str) -> TaxonomyPackage:
  return TaxonomyPackage(
    name="Rule Target Test",
    standard="fac",
    version="v1",
    namespace_uri="http://fac.example.com/",
    taxonomy_type="reporting_standard",
    elements=[_element(n) for n in ("OldTarget", "NewTarget")],
    rules=[
      RuleSpec(
        id="rule-roll-forward",
        rule_category="FundamentalAccountingConceptRelation",
        rule_pattern="RollUp",
        rule_expression=f"${target} = $Parts",
        rule_target=RuleTargetSpec(target_kind="element", target_ref=f"fac:{target}"),
        rule_message=f"Roll up into {target}",
      )
    ],
  )


@pytest.fixture()
def schemas():
  database_url = os.environ.get("TEST_DATABASE_URL")
  if not database_url:
    pytest.skip("TEST_DATABASE_URL not configured")

  suffix = uuid.uuid4().hex[:10]
  source, tenant = f"lib_src_{suffix}", f"lib_tnt_{suffix}"
  engine = create_engine(database_url)
  with engine.begin() as conn:
    for schema in (source, tenant):
      claim_tenant_schema(conn, schema)

  session = sessionmaker(bind=engine)()
  try:
    yield session, source, tenant
  finally:
    session.rollback()
    session.close()
    with engine.begin() as conn:
      for schema in (source, tenant):
        release_tenant_schema(conn, schema)
    engine.dispose()


def _seed(session, source: str, package: TaxonomyPackage) -> dict[str, int]:
  session.execute(text(f'SET search_path TO "{source}"'))
  create_library_taxonomy_elements(session, package)
  counts = create_library_rules(session, package)
  session.flush()
  return counts


def _resync(session, source: str, tenant: str):
  session.execute(text(SET_LIBRARY_RESYNC))
  return resync_library_into_tenant(
    session.connection(), tenant, pin=PIN, source_schema=source
  )


def _rule_targets(session, schema: str) -> list[tuple[str, str, str]]:
  """(rule id, target qname, message) for every rule in a schema."""
  return [
    (str(row.id), row.qname, row.rule_message)
    for row in session.execute(
      text(f"""
        SELECT r.id, e.qname, r.rule_message FROM "{schema}".rules r
        JOIN "{schema}".elements e ON e.id = r.target_element_id
      """)
    )
  ]


def test_a_repointed_rule_moves_in_the_library_and_the_tenant(schemas):
  session, source, tenant = schemas
  _seed(session, source, _package("OldTarget"))
  _resync(session, source, tenant)
  [(rule_id, target, _)] = _rule_targets(session, tenant)
  assert target == "fac:OldTarget"

  _seed(session, source, _package("NewTarget"))
  assert _rule_targets(session, source) == [
    (rule_id, "fac:NewTarget", "Roll up into NewTarget")
  ]

  _resync(session, source, tenant)
  assert _rule_targets(session, tenant) == [
    (rule_id, "fac:NewTarget", "Roll up into NewTarget")
  ]


def test_a_tenant_is_not_given_a_rule_whose_target_it_does_not_hold(
  schemas, monkeypatch
):
  """The shape that stopped provisioning: the library still pointed a rule at
  a concept the curation leaves out of a tenant. The copy now leaves the rule
  out instead of failing, and the rule arrives once it is re-pointed."""
  session, source, tenant = schemas
  monkeypatch.setattr(writer, "_tenant_exclude_qnames", lambda: ("fac:OldTarget",))
  _seed(session, source, _package("OldTarget"))
  session.execute(text('SET search_path TO "public"'))

  # The new-tenant copy reads ``public``; the resync is the same statement
  # over a named source, so it stands in for it here.
  with patch.object(writer.logger, "warning") as warning:
    stats = _resync(session, source, tenant)

  assert stats.rules == 0
  [said] = [call.args[0] for call in warning.call_args_list]
  assert said.startswith("1 library rule(s) not copied into")
  assert _rule_targets(session, tenant) == []
  held = session.execute(text(f'SELECT qname FROM "{tenant}".elements')).scalars()
  assert list(held) == ["fac:NewTarget"]

  _seed(session, source, _package("NewTarget"))
  with patch.object(writer.logger, "warning") as warning:
    stats = _resync(session, source, tenant)

  warning.assert_not_called()
  assert stats.rules == 1
  assert [t for _, t, _ in _rule_targets(session, tenant)] == ["fac:NewTarget"]


def test_the_new_tenant_copy_carries_the_same_guard():
  """``copy_library_into_tenant`` and the resync are separate statements; both
  have to skip a rule the tenant cannot hold."""
  import inspect

  for function in (copy_library_into_tenant, resync_library_into_tenant):
    assert "_rule_target_present(schema)" in inspect.getsource(function)
