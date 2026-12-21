"""Tests for SEC pipeline configuration classes and constants."""

from datetime import UTC, datetime

import pytest

from robosystems.adapters.sec.pipeline.configs import (
  SEC_FORM_TYPE_BATCHES,
  SEC_HISTORICAL_FORM_TYPES,
  SEC_PRIMARY_START_YEAR,
  SEC_QUARTERS,
  SEC_START_YEAR,
  SECDownloadConfig,
  SECiXBRLIndexConfig,
  SECNarrativeIndexConfig,
  SECProcessConfig,
  sec_quarter_partitions,
)
from robosystems.config.constants import SEC_PROCESS_BATCH_SIZE


@pytest.mark.unit
class TestSECConstants:
  """Tests for SEC pipeline constants."""

  def test_sec_start_year(self):
    """Test SEC start year is 2009 (when XBRL filings began)."""
    assert SEC_START_YEAR == 2009

  def test_sec_primary_start_year(self):
    """Test SEC primary graph starts at 2024."""
    assert SEC_PRIMARY_START_YEAR == 2024

  def test_historical_form_types(self):
    """Test historical form types include annual reports only."""
    assert "10-K" in SEC_HISTORICAL_FORM_TYPES
    assert "20-F" in SEC_HISTORICAL_FORM_TYPES
    assert "40-F" in SEC_HISTORICAL_FORM_TYPES
    assert "10-Q" not in SEC_HISTORICAL_FORM_TYPES
    assert "DEF 14A" not in SEC_HISTORICAL_FORM_TYPES

  def test_form_type_batches_structure(self):
    """Test form type batches are structured as expected."""
    assert len(SEC_FORM_TYPE_BATCHES) == 2
    # Batch 1: Core financials
    assert "10-K" in SEC_FORM_TYPE_BATCHES[0]
    assert "10-Q" in SEC_FORM_TYPE_BATCHES[0]
    # Batch 2: Supplementary
    assert "DEF 14A" in SEC_FORM_TYPE_BATCHES[1]
    assert "S-1" in SEC_FORM_TYPE_BATCHES[1]

  def test_form_type_batches_no_overlap(self):
    """Test form type batches have no overlapping forms."""
    all_forms = []
    for batch in SEC_FORM_TYPE_BATCHES:
      all_forms.extend(batch)
    assert len(all_forms) == len(set(all_forms))

  def test_quarters_start_from_start_year(self):
    """Test quarters start from SEC_START_YEAR-Q1."""
    assert SEC_QUARTERS[0] == f"{SEC_START_YEAR}-Q1"

  def test_quarters_include_current_year(self):
    """Test quarters include the current year."""
    current_year = datetime.now(UTC).year
    assert f"{current_year}-Q1" in SEC_QUARTERS
    assert f"{current_year}-Q4" in SEC_QUARTERS

  def test_quarters_survive_the_new_year(self):
    """A deploy made this year must still accept next year's partitions."""
    next_year = datetime.now(UTC).year + 1
    assert f"{next_year}-Q1" in SEC_QUARTERS
    assert f"{next_year}-Q4" in SEC_QUARTERS

  def test_quarters_format(self):
    """Test all quarters follow the YYYY-QN format."""
    for q in SEC_QUARTERS:
      parts = q.split("-Q")
      assert len(parts) == 2
      year = int(parts[0])
      quarter = int(parts[1])
      assert SEC_START_YEAR <= year <= datetime.now(UTC).year + 1
      assert 1 <= quarter <= 4

  def test_quarters_are_sequential(self):
    """Test quarters are in sequential order."""
    for i in range(len(SEC_QUARTERS) - 1):
      year1, q1 = SEC_QUARTERS[i].split("-Q")
      year2, q2 = SEC_QUARTERS[i + 1].split("-Q")
      val1 = int(year1) * 4 + int(q1)
      val2 = int(year2) * 4 + int(q2)
      assert val2 == val1 + 1

  def test_quarter_partitions_is_static_partitions(self):
    """Test sec_quarter_partitions is a StaticPartitionsDefinition."""
    from dagster import StaticPartitionsDefinition

    assert isinstance(sec_quarter_partitions, StaticPartitionsDefinition)

  def test_quarter_partitions_keys_match_quarters(self):
    """Test partition keys match SEC_QUARTERS list."""
    partition_keys = sec_quarter_partitions.get_partition_keys()
    assert list(partition_keys) == SEC_QUARTERS


@pytest.mark.unit
class TestSECDownloadConfig:
  """Tests for SECDownloadConfig."""

  def test_default_values(self):
    """Test default configuration values."""
    config = SECDownloadConfig()
    assert config.skip_existing is True
    assert config.skip_submissions is False
    assert config.max_filings == 0
    assert config.dry_run is False
    assert config.tickers == []
    assert config.ciks == []

  def test_default_form_types(self):
    """Test default form types include all expected types."""
    config = SECDownloadConfig()
    assert "10-K" in config.form_types
    assert "10-Q" in config.form_types
    assert "20-F" in config.form_types
    assert "40-F" in config.form_types
    assert "DEF 14A" in config.form_types
    assert "S-1" in config.form_types

  def test_default_concurrency_settings(self):
    """Test default concurrency settings."""
    config = SECDownloadConfig()
    assert config.submissions_rate == 8.0
    assert config.submissions_concurrency == 5
    assert config.download_rate == 5.0
    assert config.download_concurrency == 10

  def test_custom_values(self):
    """Test custom configuration values."""
    config = SECDownloadConfig(
      skip_existing=False,
      skip_submissions=True,
      form_types=["10-K"],
      tickers=["AAPL"],
      max_filings=100,
      dry_run=True,
      download_rate=2.0,
    )
    assert config.skip_existing is False
    assert config.skip_submissions is True
    assert config.form_types == ["10-K"]
    assert config.tickers == ["AAPL"]
    assert config.max_filings == 100
    assert config.dry_run is True
    assert config.download_rate == 2.0


@pytest.mark.unit
class TestSECProcessConfig:
  """Tests for SECProcessConfig."""

  def test_default_values(self):
    """Test default configuration values."""
    config = SECProcessConfig()
    assert config.batch_size == SEC_PROCESS_BATCH_SIZE
    assert config.continue_on_error is True
    assert config.enable_cache is True
    assert config.form_types is None

  def test_custom_batch_size(self):
    """Test custom batch size."""
    config = SECProcessConfig(batch_size=100)
    assert config.batch_size == 100

  def test_form_type_filter(self):
    """Test form type filter."""
    config = SECProcessConfig(form_types=["10-K", "20-F"])
    assert config.form_types == ["10-K", "20-F"]

  def test_stop_on_error(self):
    """Test stop on error configuration."""
    config = SECProcessConfig(continue_on_error=False)
    assert config.continue_on_error is False


@pytest.mark.unit
class TestSECTextIndexConfigs:
  """The forms the search index covers.

  A foreign private issuer files a 20-F, not a 10-K, and its annual report was
  absent from the index entirely until xbrlkit gained a 20-F section map in
  0.16.2 — before that the extractor read one through the 10-K map, where
  Item 4 is mine safety rather than the business.
  """

  def test_narratives_cover_the_foreign_private_issuers(self):
    config = SECNarrativeIndexConfig()
    assert config.form_types == ["10-K", "10-Q", "20-F"]

  def test_disclosures_cover_the_foreign_private_issuers(self):
    config = SECiXBRLIndexConfig()
    assert config.form_types == ["10-K", "10-Q", "20-F"]

  def test_40f_is_left_out_of_the_narrative_index(self):
    """An MJDS wrapper files its substance as exhibits, so xbrlkit extracts no
    sections from one; indexing the form would run the pass for nothing."""
    assert "40-F" not in SECNarrativeIndexConfig().form_types
