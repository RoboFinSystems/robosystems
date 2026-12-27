"""The ESEF per-filing step: the identity a report takes from the index, and
how its primary statements are typed."""

from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from robosystems.adapters.esef.processing import (
  ESEFGraphProcessor,
  apply_index_identity,
  filing_day,
  filing_system,
  index_record_key,
  process_esef_filing,
  split_partition_key,
)

LEI = "529900ABCDEFGHIJKL12"
FXO = f"{LEI}-2025-12-31-ESEF-FR-0"


def loaded_model(**filing):
  """A model as xbrlkit hands it back from a package: no index identity yet."""
  values = {
    "accession": "acme-2025-12-31",
    "cik": "",
    "report_uri": "file:///tmp/xbrlkit-serve-abc/zip-1/acme/reports/acme.xhtml",
    "form": None,
    "filing_date": None,
    "report_date": None,
    "fiscal_year_focus": None,
    "fiscal_year_end_month": None,
  }
  values.update(filing)
  return SimpleNamespace(
    filing=SimpleNamespace(**values),
    entity=SimpleNamespace(name=None, legal_name=None),
  )


def record(**kw):
  values = {
    "fxo_id": FXO,
    "name": "Acme SE",
    "period_end": "2025-12-31",
    "published": "2026-03-27 09:17:00",
    "date_added": "2026-04-07 12:01:28.224396",
    "report_url": f"/{LEI}/2025-12-31/ESEF/FR/0/acme/reports/acme.xhtml",
    "package_url": f"/{LEI}/2025-12-31/ESEF/FR/0/acme.zip",
  }
  values.update(kw)
  return values


@pytest.mark.unit
class TestIndexIdentity:
  def test_a_report_takes_its_id_address_and_dates_from_the_index(self):
    model = loaded_model()
    apply_index_identity(model, record(), LEI)
    filing = model.filing
    assert filing.accession == FXO and filing.cik == LEI
    # The address is the report's own on the index, the same on every run,
    # never the temporary path it was unpacked to.
    assert filing.report_uri == (
      f"https://filings.xbrl.org/{LEI}/2025-12-31/ESEF/FR/0/acme/reports/acme.xhtml"
    )
    assert filing.form == "ESEF"
    assert filing.report_date == date(2025, 12, 31)
    assert filing.filing_date == date(2026, 3, 27)
    assert filing.fiscal_year_focus == "2025" and filing.fiscal_year_end_month == "12"
    assert model.entity.name == "Acme SE" and model.entity.legal_name == "Acme SE"

  def test_what_the_report_itself_states_is_kept(self):
    model = loaded_model(fiscal_year_focus="2024", form="AFR")
    model.entity.name = "ACME SOCIETAS EUROPAEA"
    apply_index_identity(model, record(), LEI)
    assert model.filing.fiscal_year_focus == "2024" and model.filing.form == "AFR"
    assert model.entity.name == "ACME SOCIETAS EUROPAEA"

  def test_a_report_the_index_has_no_address_for_is_named_by_its_package(self):
    model = loaded_model()
    apply_index_identity(model, record(report_url=""), LEI)
    assert model.filing.report_uri.endswith("/ESEF/FR/0/acme.zip")


@pytest.mark.unit
class TestFilingDay:
  def test_the_published_day_when_the_index_has_one(self):
    assert filing_day(record()) == (date(2026, 3, 27), "published")

  def test_otherwise_the_day_the_index_added_it(self):
    assert filing_day(record(published="")) == (date(2026, 4, 7), "date_added")
    assert filing_day(record(published=None)) == (date(2026, 4, 7), "date_added")

  def test_neither_is_no_day(self):
    assert filing_day({"published": "", "date_added": ""}) == (None, None)


@pytest.mark.unit
class TestKeys:
  def test_filing_system_is_read_from_the_index_id(self):
    assert filing_system(FXO) == "ESEF"
    assert filing_system("213800H2PQMIF3OVZY47-2022-03-31-UKSEF-GB-2") == "UKSEF"
    assert filing_system("not-an-id") is None

  def test_the_index_record_sits_beside_the_package(self):
    assert index_record_key(f"esef/year=2026/{LEI}/{FXO}.zip") == (
      f"esef/year=2026/{LEI}/{FXO}.json"
    )

  def test_partition_key_parts(self):
    assert split_partition_key(f"2026-Q2_{LEI}_{FXO}") == ("2026-Q2", LEI, FXO)
    assert split_partition_key("2026-Q2") is None


def _arc(parent, child):
  return SimpleNamespace(from_qname=parent, to_qname=child)


def _classified(structures, networks):
  processor = object.__new__(ESEFGraphProcessor)
  processor.structures_df = pd.DataFrame(structures)
  processor.model = SimpleNamespace(networks=networks)
  processor.classify_structures()
  return processor.structures_df


@pytest.mark.unit
class TestStatementTyping:
  def test_a_statement_in_any_language_is_typed_by_its_root_concept(self):
    role = "http://acme.example/role/Merleg"
    typed = _classified(
      [{"network_uri": role, "definition": "Mérleg", "type": None, "name": "Mérleg"}],
      [
        SimpleNamespace(
          kind="presentation",
          role_uri=role,
          definition="Mérleg",
          arcs=[
            _arc("ifrs-full:StatementOfFinancialPositionAbstract", "ifrs-full:Assets")
          ],
        )
      ],
    )
    assert typed["canonical_type"].tolist() == ["balance_sheet"]
    assert typed["type"].tolist() == ["Statement"]

  def test_an_sec_style_definition_is_read_by_the_title_rule(self):
    role = "http://acme.example/role/OCI"
    typed = _classified(
      [
        {
          "network_uri": role,
          "definition": "1002 - Statement - Consolidated statement of comprehensive income",
          "type": "Statement",
          "name": "Consolidated statement of comprehensive income",
        }
      ],
      [],
    )
    assert typed["canonical_type"].tolist() == ["comprehensive_income"]

  def test_a_note_stays_untyped(self):
    role = "http://acme.example/role/Notes"
    typed = _classified(
      [{"network_uri": role, "definition": "Notes", "type": None, "name": "Notes"}],
      [
        SimpleNamespace(
          kind="presentation",
          role_uri=role,
          definition="Notes",
          arcs=[
            _arc("acme:NotesAbstract", "ifrs-full:DisclosureOfIncomeTaxExplanatory")
          ],
        )
      ],
    )
    assert typed["canonical_type"].tolist() == [None]
    assert typed["type"].tolist() == [None]


class _Bucket:
  def __init__(self, objects):
    self.objects = objects

  def get_object(self, Bucket, Key):
    if Key not in self.objects:
      raise KeyError(Key)
    return {"Body": SimpleNamespace(read=lambda: self.objects[Key])}

  def download_file(self, bucket, key, path):
    raise AssertionError("the package must not be fetched for this filing")


@pytest.mark.unit
class TestProcessRefusals:
  def test_a_malformed_partition_key_fails_without_touching_the_bucket(self):
    result = process_esef_filing("k.zip", "2026-Q2", "sf_1", _Bucket({}), "raw")
    assert result.success is False and "Invalid partition key" in (result.error or "")

  def test_a_package_with_no_index_record_is_not_processed(self):
    result = process_esef_filing(
      f"esef/year=2026/{LEI}/{FXO}.zip",
      f"2026-Q2_{LEI}_{FXO}",
      "sf_1",
      _Bucket({}),
      "raw",
    )
    assert result.success is False and "Index record unavailable" in (
      result.error or ""
    )

  def test_a_record_for_another_filing_is_refused(self):
    key = f"esef/year=2026/{LEI}/{FXO}.json"
    result = process_esef_filing(
      f"esef/year=2026/{LEI}/{FXO}.zip",
      f"2026-Q2_{LEI}_{FXO}",
      "sf_1",
      _Bucket({key: b'{"fxo_id": "someone-else"}'}),
      "raw",
    )
    assert result.success is False and "not this filing" in (result.error or "")
