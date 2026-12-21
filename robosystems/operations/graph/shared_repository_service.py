"""Creation of shared, platform-managed graph repositories (SEC, industry, …).

Shared repositories hold public data and are read by many users at once. They
follow the same build sequence as a user graph
(:mod:`robosystems.operations.graph.graph_creation_service`) but differ in
ownership:

- routed to a fixed shared instance rather than allocated one;
- created by the platform, never by a user;
- access is per-user ``UserRepository`` rows, not ``GraphUser``;
- credits come from each subscriber's ``UserRepositoryCredits``, so the
  repository itself has no credit pool.

Every entry point here is idempotent — pipelines call them on each run to
guarantee the repository exists before loading.
"""

from datetime import UTC, datetime
from typing import Any

from ...config.graph_tier import GraphTier
from ...logger import logger


def register_shared_repository(repository_name: str) -> None:
  """Record a shared repository in the platform database: its graph, its schema
  and its staging tables. Needs no graph instance. Idempotent: the stored schema
  follows the code's. Raises ValueError for an unregistered name.
  """
  from ...config.shared_repositories import get_manifest
  from ...database import get_db_session
  from ...models.core import GraphSchema
  from ...models.core.graph import Graph
  from ...schemas.loader import compile_repository_schema
  from ..graph.table_service import TableService

  manifest = get_manifest(repository_name)
  if not manifest:
    raise ValueError(f"Invalid repository name: {repository_name}")
  graph_id = repository_name
  extensions = list(manifest.schema_extensions)

  db_gen = get_db_session()
  db = next(db_gen)
  try:
    Graph.find_or_create_repository(
      graph_id=graph_id,
      graph_name=manifest.name,
      repository_type=repository_name,
      session=db,
      base_schema="base",
      schema_extensions=extensions,
      data_source_type=manifest.data_source_type,
      data_source_url=manifest.data_source_url,
      sync_frequency=manifest.sync_frequency,
      graph_tier=GraphTier.LADYBUG_SHARED,
    )
    logger.info(f"Graph metadata created/verified: {graph_id}")

    schema_ddl = compile_repository_schema(repository_name).to_cypher()
    existing_schema = GraphSchema.get_active_schema(graph_id, db)
    if existing_schema:
      existing_schema.schema_ddl = schema_ddl
    elif extensions:
      GraphSchema.create(
        graph_id=graph_id,
        schema_type=manifest.schema_type,
        schema_ddl=schema_ddl,
        schema_json={"base": "base", "extensions": extensions},
        session=db,
        commit=False,
      )
      created_tables = TableService(db).create_tables_from_schema(
        graph_id=graph_id,
        user_id="system",
        schema_ddl=schema_ddl,
      )
      logger.info(
        f"Persisted schema DDL and {len(created_tables)} staging tables for {graph_id}"
      )

    db.commit()
  finally:
    try:
      next(db_gen)
    except StopIteration:
      pass


class SharedRepositoryService:
  """Service for creating and managing shared graph repositories."""

  async def create_shared_repository(
    self,
    repository_name: str,
    created_by: str | None = None,
    instance_id: str | None = None,
  ) -> dict[str, Any]:
    """Create the database, schema, metadata, and staging tables in that order.

    ``repository_name`` must be registered in the manifest registry;
    ``instance_id`` defaults to the manifest's instance. Raises ValueError for
    an unregistered name.
    """
    from ...config.shared_repositories import get_all_repository_ids, get_manifest

    logger.info(f"Creating shared repository: {repository_name}")

    manifest = get_manifest(repository_name)
    if not manifest:
      raise ValueError(
        f"Invalid repository name: {repository_name}. "
        f"Must be one of: {', '.join(get_all_repository_ids())}"
      )

    if instance_id is None:
      instance_id = manifest.graph_instance_id

    graph_id = repository_name

    graph_client = None

    try:
      from ...graph_api.client.factory import GraphClientFactory

      logger.info(f"Connecting to shared instance for repository {graph_id}")
      client = await GraphClientFactory.create_client(
        graph_id=graph_id, operation_type="write"
      )
      graph_client = client

      try:
        await graph_client.get_database(graph_id)
        logger.info(f"Database {graph_id} already exists")
      except Exception as e:
        if getattr(e, "status_code", None) == 404:
          logger.info(f"Creating database {graph_id}")
          await graph_client.create_database(
            graph_id=graph_id,
            schema_type=manifest.schema_type,
            repository_name=repository_name,
          )
          logger.info(f"Created database {graph_id}")
        else:
          raise

      extensions = list(manifest.schema_extensions)
      if extensions:
        logger.info(f"Installing schema with extensions: {extensions}")
        # Contextual compile (same path as the rebuild-on-materialize flow) —
        # for SEC this is the reporting-only view, not the full extension.
        from ...schemas.loader import compile_repository_schema

        schema_ddl = compile_repository_schema(repository_name).to_cypher()
        result = await graph_client.install_schema(
          graph_id=graph_id, custom_ddl=schema_ddl
        )
        logger.info(f"Schema installed: {result}")

      register_shared_repository(repository_name)

      db_info = await graph_client.get_database_info(graph_id)

      return {
        "repository_name": repository_name,
        "graph_id": graph_id,
        "instance_id": instance_id,
        "status": "created",
        "created_at": datetime.now(UTC).isoformat(),
        "created_by": created_by or "system",
        "database_info": db_info,
        "manifest_id": manifest.id,
      }

    except Exception as e:
      context = {
        ValueError: "invalid configuration",
        ConnectionError: "connection failed",
        TimeoutError: "timed out",
      }.get(type(e), "unexpected error")
      logger.error(
        f"Failed creating shared repository {repository_name} ({context}): {e}",
        exc_info=True,
      )
      raise

    finally:
      if graph_client:
        try:
          await graph_client.close()
        except Exception as e:
          logger.warning(f"Error closing lbug client: {e}")


async def ensure_shared_repository_exists(
  repository_name: str,
  created_by: str | None = None,
  instance_id: str = "ladybug-shared-prod",
) -> dict[str, Any]:
  """Idempotently create a shared repository if it is not already there.

  Checks the PostgreSQL records and the database independently, so a
  half-created repository is completed rather than reported as present.
  """
  postgres_exists = False
  try:
    from ...database import get_db_session
    from ...models.core import Graph, GraphSchema

    db_gen = get_db_session()
    db = next(db_gen)
    try:
      graph = db.query(Graph).filter(Graph.graph_id == repository_name).first()
      schema = GraphSchema.get_active_schema(repository_name, db) if graph else None
      postgres_exists = graph is not None and schema is not None
      if graph and not schema:
        logger.info(
          f"Repository {repository_name} has Graph record but missing GraphSchema"
        )
    finally:
      try:
        next(db_gen)
      except StopIteration:
        pass
  except Exception as e:
    logger.warning(f"Could not check PostgreSQL records for {repository_name}: {e}")

  # Check if LadybugDB database exists
  ladybug_exists = False
  try:
    from ...graph_api.client.factory import GraphClientFactory

    client = await GraphClientFactory.create_client(
      graph_id=repository_name, operation_type="read"
    )

    try:
      db_info = await client.get_database_info(repository_name)
      ladybug_exists = db_info.get("is_healthy", False)
    finally:
      await client.close()
  except (ConnectionError, TimeoutError) as e:
    logger.warning(f"Could not connect to check repository {repository_name}: {e}")
  except Exception as e:
    logger.info(f"Repository {repository_name} not found in LadybugDB: {e}")

  if postgres_exists and ladybug_exists:
    logger.info(f"Repository {repository_name} fully exists (LadybugDB + PostgreSQL)")
    return {
      "status": "exists",
      "repository_name": repository_name,
      "graph_id": repository_name,
    }

  logger.info(
    f"Repository {repository_name} needs setup "
    f"(postgres={postgres_exists}, ladybug={ladybug_exists})"
  )
  service = SharedRepositoryService()
  return await service.create_shared_repository(
    repository_name, created_by=created_by, instance_id=instance_id
  )
