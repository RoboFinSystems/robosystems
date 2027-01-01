"""Backup download URL generation endpoint."""

from datetime import UTC, datetime

from fastapi import (
  APIRouter,
  Depends,
  HTTPException,
  Path,
  Query,
  status,
)
from sqlalchemy.orm import Session

from robosystems.database import get_db_session
from robosystems.logger import logger
from robosystems.middleware.auth.dependencies import (
  get_current_user_with_deprovisioned_graph,
)
from robosystems.middleware.graph.types import GRAPH_OR_SUBGRAPH_ID_PATTERN
from robosystems.middleware.graph.utils import MultiTenantUtils
from robosystems.middleware.graph.utils.subgraph import parse_subgraph_id
from robosystems.middleware.otel.metrics import (
  endpoint_metrics_decorator,
  get_endpoint_metrics,
)
from robosystems.middleware.rate_limits import (
  DownloadRateLimiter,
  subscription_aware_rate_limit_dependency,
)
from robosystems.models.api.graphs.backups import BackupDownloadUrlResponse
from robosystems.models.core import Graph, User, UserRepository

from .utils import get_backup_manager, verify_admin_access

router = APIRouter()

# The link only has to be live when the download starts; a transfer already
# under way runs to its end.
MAX_DOWNLOAD_URL_SECONDS = 900


@router.get(
  "/{backup_id}/download",
  response_model=BackupDownloadUrlResponse,
  operation_id="getBackupDownloadUrl",
  summary="Get temporary download URL for backup",
  description=(
    "Generate a temporary download URL for a backup. "
    "The filename carries the extension listed as `download_extension` on the "
    "backup: `.lbdb.zip` is a ZIP holding the LadybugDB database file "
    "`{graph_id}.lbdb`; `.lbdb.zst` (shared repository snapshots) is a single "
    "zstd-compressed database file; decompress it with `zstd -d`."
  ),
  status_code=status.HTTP_200_OK,
  responses={
    200: {"description": "Download URL generated successfully"},
    403: {
      "description": (
        "Access denied — admin role on the graph, or an eligible repository "
        "subscription, is required"
      )
    },
    404: {"description": "Backup not found"},
    500: {"description": "Failed to generate download URL"},
  },
)
@endpoint_metrics_decorator(
  endpoint_name="/v1/graphs/{graph_id}/backups/{backup_id}/download",
  business_event_type="backup_download_url_generated",
)
async def get_backup_download_url(
  backup_id: str = Path(..., description="Backup identifier"),
  graph_id: str = Path(
    ..., description="Graph database identifier", pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN
  ),
  expires_in: int = Query(
    MAX_DOWNLOAD_URL_SECONDS,
    ge=300,
    le=86400,
    description=(
      "URL expiration time in seconds. A value above 900 is reduced to 900; "
      "the response carries the lifetime the URL was issued with."
    ),
  ),
  # Export grace period: see list_backups.
  current_user: User = Depends(get_current_user_with_deprovisioned_graph),
  session: Session = Depends(get_db_session),
  _: None = Depends(subscription_aware_rate_limit_dependency),
) -> BackupDownloadUrlResponse:
  """
  Generate a temporary download URL for a backup.

  This endpoint provides a secure, time-limited URL that allows direct download
  of compressed .lbdb backup files without going through the API.

  Requirements:
  - Admin role on the graph (dedicated graphs), or a repository subscription
    whose plan includes downloads (shared repositories)
  - Backup must be in full_dump format (complete .lbdb file)
  - File will be compressed

  Unpacking the download:
  - `{graph_id}_{timestamp}.lbdb.zip` (backups of a graph you own) — a standard
    ZIP archive holding the LadybugDB database file `{graph_id}.lbdb`; `unzip` it.
    Backups written before the 0.21 engine carry `.lbug` in both places; same layout.
  - `{graph_id}_{timestamp}.lbdb.zst` (shared repository snapshots) — a single
    zstd-compressed LadybugDB file; `zstd -d` it. Allow disk for roughly 2x the download size.

  Returns the download URL and its expiration. `expires_in` ranges from 5
  to 15 minutes: start the download inside that window, and it runs to its
  end however long it takes. A larger value is accepted and reduced to 15
  minutes.

  Each URL counts against a monthly allowance: the graph's own, shared by
  everyone who can download from it and by its subgraphs, or the
  subscriber's on a shared repository.
  """
  # The id the monthly counter keys on; a reservation and its release must
  # resolve a subgraph to its parent (`sec_historical` → `sec`).
  quota_resource_id = graph_id
  # Shared repositories count per subscriber, dedicated graphs per graph.
  quota_user_id: str | None = str(current_user.id)
  reserved = False
  expires_in = min(expires_in, MAX_DOWNLOAD_URL_SECONDS)
  try:
    is_shared = MultiTenantUtils.is_shared_repository_or_subgraph(graph_id)
    has_tier_limit = False

    if is_shared:
      # Subscriptions live on the parent repository.
      from robosystems.config.shared_repositories import (
        resolve_shared_repository_parent,
      )

      parent_repo_id = resolve_shared_repository_parent(graph_id)
      quota_resource_id = parent_repo_id
      user_repo = UserRepository.get_by_user_and_repository(
        str(current_user.id), parent_repo_id, session
      )
      if not user_repo:
        raise HTTPException(
          status_code=status.HTTP_403_FORBIDDEN,
          detail="Repository subscription required for backup downloads",
        )

      plan = user_repo.limits_plan
      monthly_limit = DownloadRateLimiter.get_shared_repo_monthly_limit(
        parent_repo_id, plan
      )

      if monthly_limit == 0:
        raise HTTPException(
          status_code=status.HTTP_403_FORBIDDEN,
          detail="Backup downloads are not available on your current plan. Please upgrade to Pro.",
        )

      allowed, remaining, resets_at = await DownloadRateLimiter.reserve_download(
        user_id=str(current_user.id),
        repository=parent_repo_id,
        plan=plan,
      )

      if not allowed:
        raise HTTPException(
          status_code=status.HTTP_429_TOO_MANY_REQUESTS,
          detail=f"Monthly download limit exceeded. Limit resets at {resets_at.isoformat()}.",
          headers={
            "X-RateLimit-Limit": str(monthly_limit),
            "X-RateLimit-Remaining": "0",
            "X-RateLimit-Reset": resets_at.isoformat(),
          },
        )
    else:
      # The whole database, unencrypted, behind a URL living up to a day:
      # admin only, like create and restore. Shared repos gate on plan above.
      verify_admin_access(current_user, graph_id, session, allow_deprovisioned=True)

      # Deprovisioned graphs included on purpose: the final backup exists so a
      # departing customer can retrieve their data in the export grace period.
      # verify_admin_access above still gates it.
      graph_record = Graph.get_by_id(graph_id, session, include_deprovisioned=True)
      if not graph_record:
        logger.warning(
          f"Graph record not found for {graph_id} during download limit check"
        )
        raise HTTPException(
          status_code=status.HTTP_404_NOT_FOUND,
          detail="Graph not found",
        )

      if graph_record.graph_tier:
        has_tier_limit = True
        quota_user_id = None
        subgraph = parse_subgraph_id(graph_id)
        if subgraph:
          quota_resource_id = subgraph.parent_graph_id
        tier_limit = DownloadRateLimiter.get_graph_tier_monthly_limit(
          str(graph_record.graph_tier)
        )

        (
          allowed,
          remaining,
          resets_at,
        ) = await DownloadRateLimiter.reserve_graph_download(
          graph_id=quota_resource_id,
          graph_tier=str(graph_record.graph_tier),
        )

        if not allowed:
          raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=(
              f"This graph's monthly backup download limit ({tier_limit}) is "
              f"reached. It is shared by everyone who can download from the "
              f"graph and resets at {resets_at.isoformat()}."
            ),
            headers={
              "X-RateLimit-Limit": str(tier_limit),
              "X-RateLimit-Remaining": "0",
              "X-RateLimit-Reset": resets_at.isoformat(),
            },
          )

    reserved = is_shared or has_tier_limit
    backup_manager = get_backup_manager()

    download_url = await backup_manager.get_backup_download_url(
      graph_id=graph_id, backup_id=backup_id, expires_in=expires_in
    )

    if not download_url:
      raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail="Backup not found or cannot be downloaded",
      )
    reserved = False

    metrics_instance = get_endpoint_metrics()
    metrics_instance.record_business_event(
      endpoint="/v1/graph/backup/download",
      method="GET",
      event_type="backup_download_url_generated",
      event_data={
        "user_id": current_user.id,
        "graph_id": graph_id,
        "backup_id": backup_id,
        "expires_in": expires_in,
        "is_shared_repository": is_shared,
      },
      user_id=current_user.id,
    )

    return BackupDownloadUrlResponse(
      download_url=download_url,
      expires_in=expires_in,
      expires_at=(datetime.now(UTC).timestamp() + expires_in),
      backup_id=backup_id,
      graph_id=graph_id,
    )

  except ValueError:
    raise HTTPException(
      status_code=status.HTTP_400_BAD_REQUEST,
      detail="Invalid backup operation",
    )
  except HTTPException:
    raise
  except Exception as e:
    logger.error(f"Failed to generate download URL for backup {backup_id}: {e!s}")
    raise HTTPException(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to generate download URL",
    )
  finally:
    # A reservation that issued no URL goes back to the allowance.
    if reserved:
      await DownloadRateLimiter.release_download(
        user_id=quota_user_id, resource_id=quota_resource_id
      )
