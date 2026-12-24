"""Shared constants for the background worker system.

Used by both the consumer loop and the Dagster reaper sensor.
"""

# Per-task-type timeouts (seconds). Keys must correspond exactly to
# TASK_REGISTRY in both directions (an unknown task type silently gets the
# default); tests/worker/test_task_timeout_coverage.py enforces it.
#
# "operator" is one task type for every operator, so it is the longest
# ExecutionProfile max_time any of them declares (the report reader's); the
# same test pins it against the operators' own profiles. The creation budgets
# derive from the Graph API calls they make at worst-case retry (~127s each on
# GraphClientConfig defaults; two calls for a graph, three for a subgraph, the
# last a fork scaling with parent data); the same test pins them against the
# client config.
TASK_TIMEOUTS: dict[str, int] = {
  "operator": 1500,
  "extensions_materialize": 1800,
  "graph_creation": 600,
  "subgraph_creation": 900,
  # At least one Graph API chunk (CHUNK_TIMEOUT, 600s) and at most half the
  # materialize lock's TTL; the same test pins both.
  "graph_materialization": 1800,
  "dagster_job_monitor": 3600,  # backup/restore can be long
  # Drain (120s) + reattach (300s) precede verification; under 420s would kill
  # the migration with the volume detached.
  "graph_tier_upgrade": 900,
  # Publishes one QuickBooks entry per draft, and the Intuit SDK has no
  # per-request timeout. This value is also run_blocking's join grace and the
  # close fence wait (fence_wait_ms).
  "period_close": 600,
  # Up to 24 recloses, each a close's own work.
  "plan_history_backfill": 1800,
  # Sized for the longest file the page ceiling allows
  # (DOCUMENT_INDEX_PAGE_CEILING, 300 pages) at its worst: every page at the
  # reader's 20,000 characters is 75 reads, each held to the reader's own 15 s,
  # inside the 65% of this the reads may take; embedding has the rest.
  # tests/operations/test_document_tasks.py pins the sum.
  "document_file_index": 1800,
}
DEFAULT_TASK_TIMEOUT = 120

# Attempts before a task moves to the DLQ
MAX_RETRIES = 3

# A live worker refreshes its heartbeat key; the reaper never takes a task from
# a worker that is still beating, since that worker removes its own tasks.
WORKER_HEARTBEAT_INTERVAL = 30
WORKER_HEARTBEAT_TTL = 90


def worker_heartbeat_key(worker_id: str) -> str:
  return f"worker:alive:{worker_id}"
