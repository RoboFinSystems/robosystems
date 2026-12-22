"""Shared Repository Dagster Assets.

This package contains shared-infrastructure assets for the platform's shared
repositories (SEC today):

1. PUBLISH HELPERS (publish.py):
   - The S3 locations a repository's files are published to, and the R2 snapshot

2. REPLICA REFRESH (shared read fleet):
   - build_shared_replicas_refreshed() - Factory that builds the replica refresh
     asset with dynamic upstream deps from enabled adapter pipelines

The asset that builds a repository's graph file lives inside its adapter package
(e.g., adapters/sec/pipeline/graph_build.py) and publishes the file itself. The
refresh depends on it, which creates clean lineage:

  sec_graph_built -> shared_replicas_refreshed
  (future) industry_graph_built -> shared_replicas_refreshed
"""

from robosystems.dagster.assets.shared_repositories.replicas import (
  SharedReplicaRefreshConfig,
  build_shared_replicas_refreshed,
)

__all__ = [
  "SharedReplicaRefreshConfig",
  "build_shared_replicas_refreshed",
]
