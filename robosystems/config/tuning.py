"""Runtime tuning parameters from SSM, adjustable without a redeploy.

Override priority: env var ``TUNING_{CATEGORY}_{KEY}`` > SSM
``/robosystems/{env}/tuning/{category}/{key}`` > defaults.py.
"""

import logging
import os
from functools import lru_cache

from .defaults import (
  AdmissionDefaults,
  CacheDefaults,
  CircuitBreakerDefaults,
  DatabaseDefaults,
  DocumentDefaults,
  LimitsDefaults,
  LoadSheddingDefaults,
  MaterializationDefaults,
  MCPDefaults,
  QueueDefaults,
  ReplicaWarmupDefaults,
  SSEDefaults,
  TimeoutDefaults,
  WorkerDefaults,
)

# Not robosystems.logger: that would be a circular import.
logger = logging.getLogger(__name__)


def _get_env_override(env_key: str) -> str | None:
  return os.getenv(env_key)


def _split_tickers(raw: str) -> list[str]:
  return [t.strip().upper() for t in raw.split(",") if t.strip()]


def _get_parameter_manager():
  """Lazy import avoids a circular dependency."""
  try:
    from .parameter_store import get_parameter_manager

    return get_parameter_manager()
  except ImportError:
    logger.debug("Parameter store not available, using defaults only")
    return None


class TuningConfig:
  """Typed access to tuning parameters (env var > SSM > default)."""

  # =========================================================================
  # GENERIC ACCESSORS
  # =========================================================================

  @classmethod
  def get(cls, path: str, default: str) -> str:
    """``path`` is relative to /tuning/, e.g. "cache/BALANCE_TTL"."""
    env_key = "TUNING_" + path.upper().replace("/", "_")
    env_value = _get_env_override(env_key)
    if env_value is not None:
      return env_value

    manager = _get_parameter_manager()
    if manager:
      return manager.get_tuning_parameter(path, default)

    return default

  @classmethod
  def get_int(cls, path: str, default: int) -> int:
    """Int parameter; an unparseable env value falls through to SSM."""
    env_key = "TUNING_" + path.upper().replace("/", "_")
    env_value = _get_env_override(env_key)
    if env_value is not None:
      try:
        return int(env_value)
      except ValueError, TypeError:
        logger.warning(f"Invalid int env var {env_key}: {env_value}")

    manager = _get_parameter_manager()
    if manager:
      return manager.get_tuning_int(path, default)

    return default

  @classmethod
  def get_float(cls, path: str, default: float) -> float:
    """Float parameter; an unparseable env value falls through to SSM."""
    env_key = "TUNING_" + path.upper().replace("/", "_")
    env_value = _get_env_override(env_key)
    if env_value is not None:
      try:
        return float(env_value)
      except ValueError, TypeError:
        logger.warning(f"Invalid float env var {env_key}: {env_value}")

    manager = _get_parameter_manager()
    if manager:
      return manager.get_tuning_float(path, default)

    return default

  # =========================================================================
  # CACHE TTL ACCESSORS
  # =========================================================================

  @classmethod
  def get_cache_balance_ttl(cls) -> int:
    """Get credit balance cache TTL in seconds."""
    return cls.get_int("cache/BALANCE_TTL", CacheDefaults.BALANCE_TTL)

  @classmethod
  def get_cache_summary_ttl(cls) -> int:
    """Get credit summary cache TTL in seconds."""
    return cls.get_int("cache/SUMMARY_TTL", CacheDefaults.SUMMARY_TTL)

  @classmethod
  def get_cache_jwt_ttl(cls) -> int:
    """Get JWT validation cache TTL in seconds."""
    return cls.get_int("cache/JWT_TTL", CacheDefaults.JWT_TTL)

  @classmethod
  def get_cache_api_key_ttl(cls) -> int:
    """Get API key validation cache TTL in seconds."""
    return cls.get_int("cache/API_KEY_TTL", CacheDefaults.API_KEY_TTL)

  @classmethod
  def get_cache_schema_ttl(cls) -> int:
    """Get schema/config cache TTL in seconds."""
    return cls.get_int("cache/SCHEMA_TTL", CacheDefaults.SCHEMA_TTL)

  # =========================================================================
  # ADMISSION CONTROL ACCESSORS
  # =========================================================================

  @classmethod
  def get_admission_memory_threshold(cls) -> float:
    """Get memory usage threshold for admission control (percent)."""
    return cls.get_float(
      "admission/MEMORY_THRESHOLD", AdmissionDefaults.MEMORY_THRESHOLD
    )

  @classmethod
  def get_admission_cpu_threshold(cls) -> float:
    """Get CPU usage threshold for admission control (percent)."""
    return cls.get_float("admission/CPU_THRESHOLD", AdmissionDefaults.CPU_THRESHOLD)

  @classmethod
  def get_admission_queue_threshold(cls) -> float:
    """Get queue capacity threshold for admission control (percent 0-100)."""
    return cls.get_float("admission/QUEUE_THRESHOLD", AdmissionDefaults.QUEUE_THRESHOLD)

  # =========================================================================
  # QUEUE CONFIGURATION ACCESSORS
  # =========================================================================

  @classmethod
  def get_queue_max_size(cls) -> int:
    """Get maximum query queue size."""
    return cls.get_int("queues/MAX_SIZE", QueueDefaults.MAX_SIZE)

  @classmethod
  def get_queue_max_concurrent(cls) -> int:
    """Get maximum concurrent queries."""
    return cls.get_int("queues/MAX_CONCURRENT", QueueDefaults.MAX_CONCURRENT)

  @classmethod
  def get_queue_max_per_user(cls) -> int:
    """Get maximum pending queries per user."""
    return cls.get_int("queues/MAX_PER_USER", QueueDefaults.MAX_PER_USER)

  @classmethod
  def get_queue_timeout(cls) -> int:
    """Get query timeout in queue (seconds)."""
    return cls.get_int("queues/TIMEOUT", QueueDefaults.TIMEOUT)

  # =========================================================================
  # CIRCUIT BREAKER ACCESSORS
  # =========================================================================

  @classmethod
  def get_circuit_breaker_threshold(cls) -> int:
    """Get failures before circuit breaker opens."""
    return cls.get_int("circuits/THRESHOLD", CircuitBreakerDefaults.FAILURE_THRESHOLD)

  @classmethod
  def get_circuit_breaker_timeout(cls) -> int:
    """Get seconds before retrying after circuit opens."""
    return cls.get_int("circuits/TIMEOUT", CircuitBreakerDefaults.TIMEOUT)

  # =========================================================================
  # LOAD SHEDDING ACCESSORS
  # =========================================================================

  @classmethod
  def get_load_shedding_start_pressure(cls) -> float:
    """Get pressure threshold to start load shedding (percent 0-100)."""
    return cls.get_float(
      "load_shedding/START_PRESSURE", LoadSheddingDefaults.START_PRESSURE
    )

  @classmethod
  def get_load_shedding_stop_pressure(cls) -> float:
    """Get pressure threshold to stop load shedding (percent 0-100)."""
    return cls.get_float(
      "load_shedding/STOP_PRESSURE", LoadSheddingDefaults.STOP_PRESSURE
    )

  # =========================================================================
  # MCP ACCESSORS
  # =========================================================================

  @classmethod
  def get_mcp_max_result_rows(cls) -> int:
    """Get maximum rows in MCP query results."""
    return cls.get_int("mcp/MAX_RESULT_ROWS", MCPDefaults.MAX_RESULT_ROWS)

  @classmethod
  def get_mcp_max_result_size_mb(cls) -> float:
    """Get maximum MCP result size in MB."""
    return cls.get_float("mcp/MAX_RESULT_SIZE_MB", MCPDefaults.MAX_RESULT_SIZE_MB)

  @classmethod
  def get_mcp_pool_idle_timeout(cls) -> int:
    """Get MCP connection pool idle timeout (seconds)."""
    return cls.get_int("mcp/POOL_IDLE_TIMEOUT", MCPDefaults.POOL_IDLE_TIMEOUT)

  @classmethod
  def get_mcp_pool_max_lifetime(cls) -> int:
    """Get MCP connection pool max lifetime (seconds)."""
    return cls.get_int("mcp/POOL_MAX_LIFETIME", MCPDefaults.POOL_MAX_LIFETIME)

  # =========================================================================
  # WORKER ACCESSORS
  # =========================================================================

  @classmethod
  def get_max_workers(cls) -> int:
    """Get maximum workers for thread pools."""
    return cls.get_int("workers/MAX_WORKERS", WorkerDefaults.MAX_WORKERS)

  # =========================================================================
  # TIMEOUT ACCESSORS
  # =========================================================================

  @classmethod
  def get_graph_http_timeout(cls) -> int:
    """Get Graph API HTTP request timeout (seconds)."""
    return cls.get_int("timeouts/GRAPH_HTTP", TimeoutDefaults.GRAPH_HTTP)

  @classmethod
  def get_graph_query_timeout(cls) -> int:
    """Get Graph query execution timeout (seconds)."""
    return cls.get_int("timeouts/GRAPH_QUERY", TimeoutDefaults.GRAPH_QUERY)

  @classmethod
  def get_graph_engine_query_timeout(cls) -> int:
    """LadybugDB's per-query ceiling (seconds), set on each new connection."""
    return cls.get_int(
      "timeouts/GRAPH_ENGINE_QUERY", TimeoutDefaults.GRAPH_ENGINE_QUERY
    )

  GRAPH_ENGINE_PLAN_CACHE_MODES = frozenset({"READS", "WRITES", "BOTH", "NONE"})

  @classmethod
  def get_graph_engine_plan_cache_mode(cls) -> str | None:
    """Which statements may reuse a cached plan (READS, WRITES, BOTH or NONE),
    set on each new connection. Empty keeps the engine default; NONE turns the
    plan cache off. An engine without the setting ignores it."""
    value = cls.get("graph/ENGINE_PLAN_CACHE_MODE", "").strip().upper()
    if not value:
      return None
    if value not in cls.GRAPH_ENGINE_PLAN_CACHE_MODES:
      logger.warning(f"Ignoring invalid graph/ENGINE_PLAN_CACHE_MODE: {value}")
      return None
    return value

  # run-graph-container.sh waits 15 minutes for a replica's health check; the
  # budget, the database open and one query's overrun of the deadline must all
  # fit inside it, whatever SSM says.
  REPLICA_WARMUP_MAX_BUDGET_SECONDS = 600

  @classmethod
  def get_replica_warmup_budget_seconds(cls) -> int:
    """Wall-clock budget for a shared replica's boot warmup after its table
    scans; zero keeps only the scans. Clamped so the health wait always
    outlasts it. Read once, at boot."""
    budget = cls.get_int(
      "graph/REPLICA_WARMUP_BUDGET_SECONDS", ReplicaWarmupDefaults.BUDGET_SECONDS
    )
    return min(max(budget, 0), cls.REPLICA_WARMUP_MAX_BUDGET_SECONDS)

  @classmethod
  def get_replica_warmup_tickers(cls) -> list[str]:
    """Filers whose statements the boot warmup reads, most-asked first. A
    comma-separated override; an empty value keeps the default set."""
    raw = cls.get("graph/REPLICA_WARMUP_TICKERS", ReplicaWarmupDefaults.TICKERS)
    return _split_tickers(raw) or _split_tickers(ReplicaWarmupDefaults.TICKERS)

  # =========================================================================
  # SSE ACCESSORS
  # =========================================================================

  @classmethod
  def get_sse_max_connections_per_user(cls) -> int:
    """Get maximum SSE connections per user."""
    return cls.get_int(
      "sse/MAX_CONNECTIONS_PER_USER", SSEDefaults.MAX_CONNECTIONS_PER_USER
    )

  @classmethod
  def get_sse_queue_size(cls) -> int:
    """Get SSE event queue size per connection."""
    return cls.get_int("sse/QUEUE_SIZE", SSEDefaults.QUEUE_SIZE)

  # =========================================================================
  # DATABASE POOL ACCESSORS
  # =========================================================================

  @classmethod
  def get_database_pool_size(cls) -> int:
    """Get SQLAlchemy connection pool size (baseline connections per task)."""
    return cls.get_int("database/POOL_SIZE", DatabaseDefaults.POOL_SIZE)

  @classmethod
  def get_database_max_overflow(cls) -> int:
    """Get SQLAlchemy max overflow (burst connections above pool_size)."""
    return cls.get_int("database/MAX_OVERFLOW", DatabaseDefaults.MAX_OVERFLOW)

  @classmethod
  def get_extensions_pool_size(cls) -> int:
    """Get the extensions OLTP pool size (baseline connections per task)."""
    return cls.get_int(
      "database/EXTENSIONS_POOL_SIZE", DatabaseDefaults.EXTENSIONS_POOL_SIZE
    )

  @classmethod
  def get_extensions_max_overflow(cls) -> int:
    """Get the extensions OLTP max overflow (burst connections above pool_size)."""
    return cls.get_int(
      "database/EXTENSIONS_MAX_OVERFLOW", DatabaseDefaults.EXTENSIONS_MAX_OVERFLOW
    )

  @classmethod
  def get_extensions_statement_timeout_ms(cls) -> int:
    """Per-statement ceiling (ms) for interactive extensions sessions; 0 = none."""
    return cls.get_int(
      "database/EXTENSIONS_STATEMENT_TIMEOUT_MS",
      DatabaseDefaults.EXTENSIONS_STATEMENT_TIMEOUT_MS,
    )

  @classmethod
  def get_database_statement_timeout_ms(cls) -> int:
    """Per-statement ceiling (ms) for the platform engine; 0 = none."""
    return cls.get_int(
      "database/STATEMENT_TIMEOUT_MS", DatabaseDefaults.STATEMENT_TIMEOUT_MS
    )

  @classmethod
  def get_database_pool_timeout(cls) -> int:
    """Get seconds to wait for a connection from the pool."""
    return cls.get_int("database/POOL_TIMEOUT", DatabaseDefaults.POOL_TIMEOUT)

  @classmethod
  def get_database_pool_recycle(cls) -> int:
    """Get connection recycle time in seconds (handles RDS connection drops)."""
    return cls.get_int("database/POOL_RECYCLE", DatabaseDefaults.POOL_RECYCLE)

  # =========================================================================
  # LIMITS ACCESSORS
  # =========================================================================

  @classmethod
  def get_org_graphs_default_limit(cls) -> int:
    """Get default maximum graphs per organization."""
    return cls.get_int("limits/ORG_GRAPHS_DEFAULT", LimitsDefaults.ORG_GRAPHS_DEFAULT)

  # =========================================================================
  # DOCUMENT ACCESSORS
  # =========================================================================

  @classmethod
  def get_document_index_max_pages(cls) -> int:
    """Pages of one stored file that are indexed for search, held between 1
    and the most the indexing task's budget covers."""
    from .constants import DOCUMENT_INDEX_PAGE_CEILING

    pages = cls.get_int("documents/INDEX_MAX_PAGES", DocumentDefaults.INDEX_MAX_PAGES)
    return max(1, min(pages, DOCUMENT_INDEX_PAGE_CEILING))

  # =========================================================================
  # MATERIALIZATION ACCESSORS
  # =========================================================================

  @classmethod
  def get_materialization_min_stale_age(cls) -> int:
    """Seconds without a write before a stale graph is rebuilt."""
    return cls.get_int(
      "materialization/MIN_STALE_AGE", MaterializationDefaults.MIN_STALE_AGE
    )

  @classmethod
  def get_materialization_max_stale_wait(cls) -> int:
    """Seconds stale after which a graph is rebuilt despite ongoing writes."""
    return cls.get_int(
      "materialization/MAX_STALE_WAIT", MaterializationDefaults.MAX_STALE_WAIT
    )

  @classmethod
  def get_materialization_stage_timeout(cls) -> int:
    """Seconds allowed per table to stage from PostgreSQL into DuckDB."""
    return cls.get_int(
      "materialization/STAGE_TIMEOUT", MaterializationDefaults.STAGE_TIMEOUT
    )

  @classmethod
  def get_materialization_copy_timeout(cls) -> int:
    """Seconds a build waits per table for the COPY into the graph."""
    return cls.get_int(
      "materialization/COPY_TIMEOUT", MaterializationDefaults.COPY_TIMEOUT
    )

  @classmethod
  def get_materialization_engine_copy_timeout(cls) -> int:
    """LadybugDB's own per-table ceiling on a materialization COPY (seconds)."""
    return cls.get_int(
      "materialization/ENGINE_COPY_TIMEOUT",
      MaterializationDefaults.ENGINE_COPY_TIMEOUT,
    )

  # =========================================================================
  # UTILITY METHODS
  # =========================================================================

  @classmethod
  @lru_cache(maxsize=1)
  def preload_all(cls) -> dict[str, str]:
    """Warm the cache with one batched SSM call."""
    manager = _get_parameter_manager()
    if manager:
      return manager.get_all_tuning_parameters()
    return {}

  @classmethod
  def refresh(cls):
    """Force re-fetching from SSM on next access."""
    cls.preload_all.cache_clear()

    manager = _get_parameter_manager()
    if manager:
      manager.refresh()
