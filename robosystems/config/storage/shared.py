"""Registry of external data sources, and helpers to build their S3 paths.

Each source owns a key prefix in both shared buckets:
  s3://robosystems-shared-raw-{env}/
    sec/          # SEC EDGAR filings
    fred/         # Federal Reserve Economic Data (future)
    bls/          # Bureau of Labor Statistics (future)
    census/       # US Census data (future)
    industry/     # Industry benchmarks (future)

  s3://robosystems-shared-processed-{env}/
    sec/          # SEC processed parquet files
    fred/         # FRED processed data (future)
    ...
"""

from dataclasses import dataclass
from enum import Enum
from urllib.parse import quote


class DataSourceType(Enum):
  """Supported external data sources."""

  SEC = "sec"  # SEC EDGAR filings
  FRED = "fred"  # Federal Reserve Economic Data
  BLS = "bls"  # Bureau of Labor Statistics
  CENSUS = "census"  # US Census Bureau
  INDUSTRY = "industry"  # Industry benchmarks


@dataclass
class DataSourceConfig:
  """Configuration for an external data source."""

  source_type: DataSourceType
  raw_prefix: str  # Prefix in shared-raw bucket
  processed_prefix: str  # Prefix in shared-processed bucket
  enabled: bool  # Whether this source is currently active
  rate_limit: int  # Max requests per second to source API
  user_agent: str | None = None  # Required user agent for API calls
  description: str = ""  # Human-readable description


# Registry of all data sources
DATA_SOURCES: dict[DataSourceType, DataSourceConfig] = {
  DataSourceType.SEC: DataSourceConfig(
    source_type=DataSourceType.SEC,
    raw_prefix="sec/",
    processed_prefix="sec/",
    enabled=True,
    rate_limit=10,
    user_agent="RoboSystems hello@robosystems.ai",
    description="SEC EDGAR financial filings (10-K, 10-Q, 8-K, etc.)",
  ),
  DataSourceType.FRED: DataSourceConfig(
    source_type=DataSourceType.FRED,
    raw_prefix="fred/",
    processed_prefix="fred/",
    enabled=False,
    rate_limit=120,
    description="Federal Reserve Economic Data (GDP, inflation, employment)",
  ),
  DataSourceType.BLS: DataSourceConfig(
    source_type=DataSourceType.BLS,
    raw_prefix="bls/",
    processed_prefix="bls/",
    enabled=False,
    rate_limit=25,
    description="Bureau of Labor Statistics (CPI, employment, wages)",
  ),
  DataSourceType.CENSUS: DataSourceConfig(
    source_type=DataSourceType.CENSUS,
    raw_prefix="census/",
    processed_prefix="census/",
    enabled=False,
    rate_limit=50,
    description="US Census Bureau data (demographics, business patterns)",
  ),
  DataSourceType.INDUSTRY: DataSourceConfig(
    source_type=DataSourceType.INDUSTRY,
    raw_prefix="industry/",
    processed_prefix="industry/",
    enabled=False,
    rate_limit=100,
    description="Industry benchmarks and SIC/NAICS classifications",
  ),
}


def get_data_source(source: DataSourceType) -> DataSourceConfig:
  """Get configuration for a data source; raises KeyError if unregistered."""
  return DATA_SOURCES[source]


def get_raw_key(source: DataSourceType, *parts: str) -> str:
  """Build an S3 key for raw data; ``parts`` follow the source prefix.

  Example:
      >>> get_raw_key(DataSourceType.SEC, "year=2024", "320193", "filing.zip")
      'sec/year=2024/320193/filing.zip'
  """
  config = DATA_SOURCES[source]
  if parts:
    return f"{config.raw_prefix}{'/'.join(parts)}"
  return config.raw_prefix.rstrip("/")


def get_current_report_raw_key(partition: str, cik: str, accession: str) -> str:
  """Raw key of one 8-K's ``-xbrl.zip``, by filing quarter. Apart from the
  XBRL filings' ``sec/year=`` tree, which the process stage reads.

  Example:
      >>> get_current_report_raw_key("2025-Q4", "0000320193", "0000320193-25-000077")
      'sec/8k/filed=2025-Q4/0000320193/0000320193-25-000077.zip'
  """
  return get_raw_key(
    DataSourceType.SEC, "8k", f"filed={partition}", cik, f"{accession}.zip"
  )


def get_processed_key(source: DataSourceType, *parts: str) -> str:
  """Build an S3 key for processed data; ``parts`` follow the source prefix.

  Example:
      >>> get_processed_key(DataSourceType.SEC, "processed", "filed=2024-01-15", "nodes", "Entity", "file.parquet")
      'sec/processed/filed=2024-01-15/nodes/Entity/file.parquet'
  """
  config = DATA_SOURCES[source]
  if parts:
    return f"{config.processed_prefix}{'/'.join(parts)}"
  return config.processed_prefix.rstrip("/")


def get_standardization_fixes_prefix() -> str:
  """Where the corpus's fix batches are kept, in the processed bucket."""
  return get_processed_key(DataSourceType.SEC, "standardization", "fixes") + "/"


def get_cache_key(source: DataSourceType, partition: str, source_file_id: str) -> str:
  """Build an S3 key for a processing cache entry.

  Used for spot instance resilience — caches individual filing results
  so they can be restored after an interruption without reprocessing.

  Example:
      >>> get_cache_key(DataSourceType.SEC, "2024-Q1", "sf_01ABC")
      'sec/cache/2024-Q1/sf_01ABC.zip'
  """
  config = DATA_SOURCES[source]
  return f"{config.processed_prefix}cache/{partition}/{source_file_id}.zip"


def get_raw_uri(bucket: str, source: DataSourceType, *parts: str) -> str:
  """Build a full ``s3://`` URI for raw data.

  Example:
      >>> get_raw_uri("robosystems-shared-raw-staging", DataSourceType.SEC, "year=2024")
      's3://robosystems-shared-raw-staging/sec/year=2024'
  """
  key = get_raw_key(source, *parts)
  return f"s3://{bucket}/{key}"


def get_processed_uri(bucket: str, source: DataSourceType, *parts: str) -> str:
  """Build a full ``s3://`` URI for processed data.

  Example:
      >>> get_processed_uri("robosystems-shared-processed-staging", DataSourceType.SEC, "year=2024", "nodes", "Entity")
      's3://robosystems-shared-processed-staging/sec/year=2024/nodes/Entity'
  """
  key = get_processed_key(source, *parts)
  return f"s3://{bucket}/{key}"


def list_enabled_sources() -> list[DataSourceConfig]:
  """Get all enabled data sources."""
  return [config for config in DATA_SOURCES.values() if config.enabled]


def is_source_enabled(source: DataSourceType) -> bool:
  """Check if a data source is enabled."""
  return DATA_SOURCES[source].enabled


# =============================================================================
# Artifact Path Helpers
# =============================================================================


def get_artifact_path(name: str) -> str:
  """Get local path to a precomputed artifact Parquet file.

  Example:
      >>> get_artifact_path("element_knowledge")
      './data/artifacts/element_knowledge.parquet'
  """
  from robosystems.config import env

  return f"{env.ARTIFACT_PATH}/{name}.parquet"


def get_artifact_r2_key(name: str) -> str:
  """Get R2 key for a precomputed artifact Parquet file.

  Example:
      >>> get_artifact_r2_key("element_knowledge")
      'sec/artifacts/element_knowledge.parquet'
  """
  return f"sec/artifacts/{name}.parquet"


# =============================================================================
# Public Data URL Helpers
# =============================================================================


def get_public_data_url(bucket: str, key: str, cdn_url: str | None = None) -> str:
  """Build a browser-reachable URL for an object in the public-data bucket.

  Externalized SEC content (large XBRL text blocks, narrative sections) is
  uploaded to the public-data bucket, and its URL is persisted on the graph
  Fact / OpenSearch document for later retrieval by the frontend. This
  resolves that URL so it works across environments:

    1. CDN (prod/staging): ``{cdn_url}/{key}`` when a CloudFront distribution
       is configured.
    2. The dev stack's S3 server: path-style against the *browser-reachable*
       endpoint (``AWS_S3_PRESIGN_ENDPOINT_URL`` — e.g. ``http://localhost:8333``
       — falling back to ``AWS_ENDPOINT_URL_S3``). The pipeline uploads through
       a docker-DNS hostname (``http://seaweedfs:8333``) that isn't reachable
       from the host browser, so the stored URL must use the localhost one.
    3. Real AWS without a CDN: the virtual-hosted-style public S3 URL.

  A truthy ``cdn_url`` takes precedence over both the custom-endpoint and
  raw-S3 forms. A leading slash on ``key`` is optional.

  Example:
      >>> get_public_data_url("robosystems-public-data", "2025/320193/f.html")
      'https://robosystems-public-data.s3.amazonaws.com/2025/320193/f.html'
  """
  from robosystems.config import env

  key = key.lstrip("/")

  if cdn_url:
    return f"{cdn_url.rstrip('/')}/{key}"

  endpoint = env.AWS_S3_PRESIGN_ENDPOINT_URL or env.AWS_ENDPOINT_URL_S3
  if endpoint:
    # A custom S3 endpoint is addressed path-style.
    return f"{endpoint.rstrip('/')}/{bucket}/{key}"

  return f"https://{bucket}.s3.amazonaws.com/{key}"


# =============================================================================
# DuckDB Staging Path Helpers
# =============================================================================


def get_staging_duckdb_path(graph_id: str = "sec") -> str:
  """Get persistent DuckDB staging database path on EBS.

  Staging tables persist between job runs so LadybugDB materialization can be
  retried without re-running the DuckDB staging step.

  Example:
      >>> get_staging_duckdb_path("sec")
      '/mnt/ladybug-data/staging/sec.duckdb'
  """
  from robosystems.config import env

  base = env.DUCKDB_STAGING_PATH
  return f"{base}/{graph_id}.duckdb"


# =============================================================================
# Public filing artifacts and the filer catalog (public-data bucket)
# =============================================================================
#
# One folder per SEC filing, the key family the externalized text blocks
# already use (``{year}/{cik}/{accession}/fact_*``): the filing's portable
# representations, written by the processor at process time, plus a manifest
# naming what was written. ``companies/`` beside them is the derived catalog
# the public pages and the viewer read — a fold over the processed Report and
# Entity tables, regenerated whole by the catalog asset, never patched.

FILING_ARTIFACT_HOLON = "holon.jsonld"
FILING_ARTIFACT_TAVI = "tavi.json"
FILING_ARTIFACT_TAVI_GAPS = "tavi.gaps.json"
FILING_ARTIFACT_MANIFEST = "manifest.json"
FILING_CATALOG_PREFIX = "companies/"
FILING_CATALOG_INDEX_KEY = "companies/index.json"
FILING_CATALOG_ALIASES_KEY = "companies/aliases.json"
FILING_ROBOTS_KEY = "robots.txt"
# The industry classification, beside the catalog that cites it.
INDUSTRY_VOCABULARY_KEY = "industries/industries.json"
INDUSTRY_COMPANIES_KEY = "industries/companies.json"
# One releases list per filer: the 8-Ks captured for it, newest first. An
# 8-K is in neither the graph nor the catalog, so this is how one is found.
CURRENT_REPORTS_LIST_PREFIX = "current-reports/"

# Every write to the public bucket names its storage class on the PUT rather
# than leaving it to the bucket's day-0 lifecycle rule, which bills a transition
# per object and leaves each one in Standard until it runs. Intelligent-Tiering's
# three automatic tiers are all millisecond-access with no retrieval charge; its
# opt-in Archive tiers need an async restore the CDN cannot wait for, and must
# never be enabled on this bucket.
PUBLIC_DATA_STORAGE_CLASS = "INTELLIGENT_TIERING"

# The lifetime of everything in a filing's folder except its manifest.
PUBLIC_ARTIFACT_CACHE_CONTROL = "public, max-age=86400"


def get_filing_artifact_prefix(year: str | int, cik: str, accession: str) -> str:
  """A filing's public folder: filing year, the filer's CIK as the Entity row
  carries it, the dashed accession number.

  Example:
      >>> get_filing_artifact_prefix(2025, "0000066740", "0000066740-25-000006")
      '2025/0000066740/0000066740-25-000006'
  """
  return f"{year}/{cik}/{accession}"


def get_filing_artifact_key(
  year: str | int, cik: str, accession: str, name: str
) -> str:
  """Key of one artifact in a filing's public folder.

  Example:
      >>> get_filing_artifact_key(2025, "0000066740", "0000066740-25-000006", "holon.jsonld")
      '2025/0000066740/0000066740-25-000006/holon.jsonld'
  """
  return f"{get_filing_artifact_prefix(year, cik, accession)}/{name}"


def get_current_reports_list_key(cik: str) -> str:
  """Key of one filer's 8-K releases list, by its ten-digit CIK.

  Example:
      >>> get_current_reports_list_key("0000320193")
      'current-reports/0000320193.json'
  """
  return f"{CURRENT_REPORTS_LIST_PREFIX}{cik}.json"


def get_viewer_link(viewer_url: str, url: str) -> str:
  """The xbrlkit viewer opened on a published representation.

  Example:
      >>> get_viewer_link("https://xbrlkit.com", "https://cdn/2025/c/a/holon.jsonld")
      'https://xbrlkit.com/?url=https%3A%2F%2Fcdn%2F2025%2Fc%2Fa%2Fholon.jsonld'
  """
  return f"{viewer_url.rstrip('/')}/?url={quote(url, safe='')}"


def get_filing_catalog_key(ticker: str) -> str:
  """Key of one filer's catalog file, by lower-cased ticker.

  Example:
      >>> get_filing_catalog_key("MMM")
      'companies/mmm.json'
  """
  return f"{FILING_CATALOG_PREFIX}{ticker.strip().lower()}.json"
