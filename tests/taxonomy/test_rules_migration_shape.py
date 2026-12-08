"""Shape tests for rule plumbing across the migration surface.

Static checks — no DB round-trip. The extensions-DB migration harness
lives in the dev loop (``just migrate-up extensions`` + CI dry runs);
these tests lock down the pieces that a typo in the migration file
could otherwise drift out of alignment:

- Immutability trigger includes ``rules`` so library-seeded rows stay
  read-only in tenant schemas.
- ``_WIDENED_TAXONOMY_TYPE_CHECK`` allows ``'rules'`` so the rs-gaap-rules
  seed row can be inserted into ``public.taxonomies``.
- The rs-gaap-rules seed path is registered in ``SEED_FILES``.
- The tenant-copy column list matches the seed-writer column list
  (shape symmetry for the public → tenant INSERT...SELECT).
- ``DEFAULT_TAXONOMY_PIN`` includes ``rs-gaap-rules`` so tenant copies
  actually fetch rule rows.
"""

from __future__ import annotations

# Import migration 0002 via path-based loader because the file name
# starts with a digit. This is the same trick Alembic uses internally.
import importlib.util as _util
from pathlib import Path

from robosystems.db import extensions as extensions_db
from robosystems.taxonomy.loader import (
  RULE_CATEGORY_VALUES,
  RULE_PATTERN_VALUES,
)
from robosystems.taxonomy.pins import DEFAULT_TAXONOMY_PIN

_MIGRATION_PATH = (
  Path(__file__).resolve().parents[2]
  / "migrations"
  / "extensions"
  / "versions"
  / "0002_taxonomy_library.py"
)

_spec = _util.spec_from_file_location("mig_0002", _MIGRATION_PATH)
assert _spec is not None and _spec.loader is not None
mig_0002 = _util.module_from_spec(_spec)
_spec.loader.exec_module(mig_0002)

# Later widenings layer on top of 0002 for fresh AND deployed DBs alike
# (0022 re-adds the constraint after 0002 in the migration sequence), so
# the loader-enum ⊆ DB-CHECK invariant holds over the union.
_MIGRATION_0022_PATH = _MIGRATION_PATH.parent / "0022_metrics.py"
_spec_0022 = _util.spec_from_file_location("mig_0022", _MIGRATION_0022_PATH)
assert _spec_0022 is not None and _spec_0022.loader is not None
mig_0022 = _util.module_from_spec(_spec_0022)
_spec_0022.loader.exec_module(mig_0022)


class TestImmutableTables:
  def test_rules_is_immutable_in_tenant_schemas(self) -> None:
    """Library-seeded rules copied into a tenant schema must be
    trigger-protected against UPDATE/DELETE — same contract as
    structures/associations/elements."""
    assert "rules" in mig_0002._IMMUTABLE_TABLES

  def test_fresh_tenant_provisioning_installs_same_immutability_trigger(self) -> None:
    """Fresh schemas use ``provision_tenant_schema`` instead of the migration
    backfill helper, so its trigger table list must stay in sync."""
    assert "rules" in extensions_db._LIBRARY_IMMUTABLE_TABLES


class TestTaxonomyTypeCheck:
  def test_rules_type_is_allowed(self) -> None:
    """The widened CHECK constraint on ``public.taxonomies.taxonomy_type``
    must include ``'rules'`` so the rs-gaap-rules seed row can be written."""
    assert "'rules'" in mig_0002._WIDENED_TAXONOMY_TYPE_CHECK

  def test_existing_tenant_backfill_widens_taxonomy_type(self) -> None:
    """Existing tenant schemas copy the rs-gaap-rules taxonomy during 0002;
    their CHECK must widen before that copy runs."""

    class _Conn:
      def __init__(self) -> None:
        self.statements: list[str] = []

      def execute(self, stmt) -> None:
        self.statements.append(str(stmt))

    conn = _Conn()
    mig_0002._widen_tenant_checks(conn, "kgtest")

    assert any(
      '"kgtest".taxonomies' in stmt and "'rules'" in stmt for stmt in conn.statements
    )

  def test_downgrade_restores_narrow_taxonomy_type(self) -> None:
    assert "'rules'" not in mig_0002._NARROW_TAXONOMY_TYPE_CHECK


class TestSeedFiles:
  def test_rs_gaap_rules_seed_is_registered(self) -> None:
    """The rs-gaap-rules/v1 JSON-LD seed must be in the SEED_FILES tuple —
    missing it silently skips the rules seeder in every migration run."""
    seeded_names = {path.name for path in mig_0002.SEED_FILES}
    # Every seed is named ``taxonomy.jsonld`` — distinguish by parent dir.
    seeded_paths = {
      (path.parent.parent.name, path.parent.name) for path in mig_0002.SEED_FILES
    }
    assert "taxonomy.jsonld" in seeded_names
    assert ("rs-gaap-rules", "v1") in seeded_paths

  def test_phase_c_packages_pinned_in_framework_manifest(self) -> None:
    """The four disclosure-layer packages + bridge are declared in
    rs-gaap@v1's manifest. ``is_required: false`` lets the
    framework resolve gracefully even if a deployment is missing
    them, but the manifest entries must be present."""
    from robosystems.taxonomy import load_framework_manifest

    manifest = load_framework_manifest("rs-gaap", "v1")
    package_names = {p["standard"] for p in manifest["packages"]}
    bridge_names = {b["bridge"] for b in manifest["bridges"]}
    for required in (
      "rs-gaap-disclosures",
      "rs-gaap-disclosure-mechanics",
      "rs-gaap-reporting-checklist",
      "rs-gaap-reporting-styles",
    ):
      assert required in package_names, f"{required} missing from manifest"
    assert "rs-gaap-disclosures-to-rs-gaap-textblocks" in bridge_names


class TestPhaseCCheckWidens:
  """The disclosure-layer packages added new namespace prefixes and a new
  association_type that need to land in 0002's CHECK constants for fresh
  DBs (and 0007 for already-deployed tenant schemas).

  Drift here would surface as a CHECK violation on first INSERT — the
  most common authoring footgun when adding a new package."""

  def test_element_source_check_admits_phase_c_namespaces(self) -> None:
    # 'rs-metric' rides the same rule: 0002's dynamic seed picks the
    # package up from the current manifest, so fresh DBs insert its
    # elements before 0022's backfill widening ever runs.
    for prefix in ("disclosures", "checklist", "styles", "rs-metric"):
      assert f"'{prefix}'" in mig_0002._WIDENED_ELEMENT_SOURCE_CHECK, (
        f"namespace prefix {prefix!r} missing from element source CHECK"
      )

  def test_association_type_check_admits_definition(self) -> None:
    assert "'definition'" in mig_0002._WIDENED_ASSOCIATION_CHECK


class TestRuleCheckConstraints:
  def test_category_check_lists_every_enum_value(self) -> None:
    """Drift between the loader's enum and the DB CHECK would admit seeds
    the writer validates but the DB rejects (or vice versa)."""
    for category in RULE_CATEGORY_VALUES:
      assert f"'{category}'" in mig_0002._RULE_CATEGORY_CHECK, (
        f"category {category!r} missing from _RULE_CATEGORY_CHECK"
      )

  def test_pattern_check_lists_every_enum_value(self) -> None:
    """0002's seed is dynamic (it reads the current frameworks/ manifest,
    which lists rs-metric), so a fresh DB inserts Derive rules AT 0002 —
    its CHECK must admit every loader-enum pattern, same as 0022's final
    constant for already-deployed DBs. Drift here is exactly the
    fresh-database CheckViolation this test exists to prevent."""
    for pattern in RULE_PATTERN_VALUES:
      assert f"'{pattern}'" in mig_0022._RULE_PATTERN_WIDENED, (
        f"pattern {pattern!r} missing from 0022 _RULE_PATTERN_WIDENED"
      )
      assert f"'{pattern}'" in mig_0002._RULE_PATTERN_CHECK, (
        f"pattern {pattern!r} missing from 0002 _RULE_PATTERN_CHECK"
      )
    assert "'Derive'" in mig_0022._RULE_PATTERN_WIDENED
    assert "'Derive'" in mig_0002._RULE_PATTERN_CHECK

  def test_severity_check_enumerates_info_warning_error(self) -> None:
    for severity in ("info", "warning", "error"):
      assert f"'{severity}'" in mig_0002._RULE_SEVERITY_CHECK

  def test_origin_check_enumerates_forked_and_native(self) -> None:
    for origin in ("forked", "native"):
      assert f"'{origin}'" in mig_0002._RULE_ORIGIN_CHECK

  def test_polymorphism_check_names_all_three_target_fks(self) -> None:
    check = mig_0002._RULE_TARGET_POLYMORPHISM_CHECK
    assert "target_kind" in check
    assert "target_structure_id" in check
    assert "target_element_id" in check
    assert "target_association_id" in check


class TestTenantPin:
  def test_default_pin_includes_rs_gaap_rules(self) -> None:
    """Without this pin entry, ``copy_library_into_tenant`` would filter
    ``public.rules`` by the pinned (standard, version) pairs and exclude
    the rs-gaap-rules seed rows — tenant schemas would ship empty."""
    assert DEFAULT_TAXONOMY_PIN.get("rs-gaap-rules") == "v1"


class TestRuleVariableKeyCase:
  """``rules.rule_variables`` is stored snake_case; the JSON-LD source
  spells the same fields camelCase.

  Migration 0030 crossed the two and wrote the wire spelling into the
  column, which every seeded ``RollUp`` rule in public and in both
  provisioned tenants then failed to evaluate — ``evaluators.py`` indexes
  ``v["variable_name"]`` with no fallback, so the rows raised
  ``KeyError`` and recorded ``status='error'``. 0031 repaired the data.

  These tests hold the two ends together: what the writer emits and what
  the evaluator reads. A DB round-trip would catch it too, but this file's
  contract is static checks, and the failure mode is a key name — which
  is comparable without a database.
  """

  def test_serializer_emits_the_keys_the_evaluator_indexes(self) -> None:
    """The real cross-check: every key ``evaluators.py`` pulls off a
    rule-variable entry must be one the serializer writes."""
    import re as _re

    from robosystems.operations.taxonomy_block.library_creator import (
      rule_variables_json,
    )
    from robosystems.taxonomy.model import RuleVariableSpec

    evaluators_src = (
      Path(__file__).resolve().parents[2]
      / "robosystems"
      / "operations"
      / "information_block"
      / "rules"
      / "evaluators.py"
    ).read_text()

    indexed_keys = set(
      _re.findall(r'\bv\[["\']([a-zA-Z_]+)["\']\]', evaluators_src)
    ) | set(_re.findall(r'\bv\.get\(["\']([a-zA-Z_]+)["\']', evaluators_src))
    assert indexed_keys, "found no rule-variable key access in evaluators.py"

    emitted = set(
      rule_variables_json(
        [RuleVariableSpec(variable_name="Assets", variable_qname="rs-gaap:Assets")]
      )[0]
    )
    missing = indexed_keys - emitted
    assert not missing, (
      f"evaluators.py reads {sorted(missing)} but the writer never emits it — "
      "a rule serialized this way raises KeyError at evaluation time"
    )

  def test_wire_spelling_never_reaches_the_column(self) -> None:
    """``variableName`` / ``variableQname`` belong to the JSON-LD source
    (taxonomy/loader.py, arelle/context.py), not to the JSONB column."""
    from robosystems.operations.taxonomy_block.library_creator import (
      rule_variables_json,
    )
    from robosystems.taxonomy.model import RuleVariableSpec

    emitted = rule_variables_json(
      [RuleVariableSpec(variable_name="Assets", variable_qname="rs-gaap:Assets")]
    )
    assert emitted == [{"variable_name": "Assets", "variable_qname": "rs-gaap:Assets"}]

  def test_fallback_value_is_written_only_when_declared(self) -> None:
    """compute-metrics reads ``fallback_value`` off the stored variable; a
    variable without one keeps its two keys."""
    from robosystems.operations.taxonomy_block.library_creator import (
      rule_variables_json,
    )
    from robosystems.taxonomy.model import RuleVariableSpec

    emitted = rule_variables_json(
      [
        RuleVariableSpec(variable_name="Assets", variable_qname="rs-gaap:Assets"),
        RuleVariableSpec(
          variable_name="Inventory",
          variable_qname="rs-gaap:InventoryNet",
          fallback_value=0.0,
        ),
      ]
    )
    assert emitted == [
      {"variable_name": "Assets", "variable_qname": "rs-gaap:Assets"},
      {
        "variable_name": "Inventory",
        "variable_qname": "rs-gaap:InventoryNet",
        "fallback_value": 0.0,
      },
    ]

  def test_repair_migration_targets_the_wire_spelling(self) -> None:
    """0031 must key its ``WHERE`` on the camelCase spelling and write the
    snake_case one — inverted, it would re-break every rule it touches."""
    sql = (_MIGRATION_PATH.parent / "0031_rule_variable_key_case.py").read_text()
    assert "'variable_name'," in sql and "'variable_qname'," in sql
    assert "? 'variableName'" in sql


class TestTenantWriterRuleCols:
  def test_rule_cols_include_polymorphic_target_fks(self) -> None:
    """The public→tenant INSERT...SELECT must name the polymorphic FK
    columns so the CHECK constraint on the tenant side sees a valid
    combination on insert."""
    from robosystems.taxonomy.writer import _RULE_COLS

    for col in (
      "id",
      "taxonomy_id",
      "rule_category",
      "rule_pattern",
      "rule_expression",
      "rule_severity",
      "rule_origin",
      "target_kind",
      "target_structure_id",
      "target_element_id",
      "target_association_id",
      "rule_variables",
    ):
      assert col in _RULE_COLS, f"_RULE_COLS missing {col!r}"
