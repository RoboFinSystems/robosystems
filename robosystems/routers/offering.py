"""Service offerings endpoint — public subscription and pricing information."""

import logging

from fastapi import APIRouter, Depends

from robosystems.models.api.billing.offering import (
  GraphSubscriptions,
  OperationCosts,
  RepositorySubscriptions,
  ServiceOfferingSummary,
)

from ..config import BillingConfig, env
from ..config.shared_repositories import (
  get_all_manifests as _get_all_manifests,
)
from ..config.shared_repositories import (
  get_rate_limits as _get_rate_limits,
)
from ..middleware.rate_limits import public_api_rate_limit_dependency
from ..models.api import ServiceOfferingsResponse
from ..models.api.common import (
  COMMON_ERROR_RESPONSES,
  ErrorCode,
  create_error_response,
)

logger = logging.getLogger(__name__)


offering_router = APIRouter(
  prefix="/offering",
  tags=["Service Offerings"],
)


@offering_router.get(
  "",
  response_model=ServiceOfferingsResponse,
  summary="Get Service Offerings",
  description="Returns all subscription tiers, shared repository plans, and AI credit costs. No authentication required.",
  operation_id="getServiceOfferings",
  responses={**COMMON_ERROR_RESPONSES},
)
async def get_service_offerings(
  _rate_limit: None = Depends(public_api_rate_limit_dependency),
) -> ServiceOfferingsResponse:
  try:
    graph_pricing = BillingConfig.get_all_pricing_info()

    from ..config.graph_tier import GraphTierConfig

    # include_disabled=True: enabled_default answers "is the stack deployed by
    # default", not "can a customer buy this", and filtering on it zeroed
    # Large/XLarge's max_subgraphs and api_rate_multiplier. customer_tiers plus
    # the billing plans are the real gate.
    tier_configs = GraphTierConfig.get_available_tiers(include_disabled=True)

    customer_tiers = ["ladybug-standard", "ladybug-large", "ladybug-xlarge"]
    tier_configs = [tier for tier in tier_configs if tier.get("tier") in customer_tiers]

    graph_tiers = []
    for tier_name, plan_data in graph_pricing["subscription_tiers"].items():
      if not plan_data or tier_name not in customer_tiers:
        continue

      tier_config = next((t for t in tier_configs if t.get("tier") == tier_name), None)

      # Billing says what is purchasable, graph.yml the specs; where they
      # disagree (local dev defines only ladybug-standard), omit the tier rather
      # than advertise fabricated limits.
      if not tier_config:
        logger.info(
          f"Skipping tier {tier_name} in offerings: no tier config for this environment"
        )
        continue

      backup_limits = GraphTierConfig.get_backup_limits(tier_name)
      backup_retention_days = backup_limits.get("backup_retention_days", 0)

      # Physical specs only: duckdb_max_threads and max_memory_mb are tuning
      # knobs and must not be reported.
      instance_config = GraphTierConfig.get_instance_config(tier_name)
      instance_type = instance_config.get("type", "")
      vcpus = instance_config.get("vcpus", 0)
      instance_ram_gb = instance_config.get("instance_ram_gb", 0)
      infrastructure = (
        f"Dedicated {instance_type} ({vcpus} vCPU, {instance_ram_gb} GB RAM)"
        if instance_type and vcpus and instance_ram_gb
        else "Dedicated instance"
        if instance_type
        else "Managed infrastructure"
      )

      features = [
        f"{plan_data.get('monthly_credit_allocation', 0):,} AI credits per graph",
        infrastructure,
        f"{backup_retention_days}-day backup retention",
        "Priority support"
        if plan_data.get("priority_support", False)
        else "Standard support",
      ]

      # tier_config is guaranteed non-None past the skip above.
      if tier_config.get("max_subgraphs", 0) > 0:
        features.append(f"Up to {tier_config.get('max_subgraphs')} subgraphs")

      graph_limits: dict = tier_config.get("limits", {}).get("graph_limits", {})
      if not graph_limits:
        graph_limits = GraphTierConfig.get_graph_limits(tier_name)
      storage_limit = graph_limits.get("instance_storage_limit_gb", 0)
      if storage_limit > 0:
        features.append(f"{int(storage_limit)} GB instance storage")

      tier_info = {
        "name": tier_name,
        "display_name": plan_data.get("display_name", tier_name.title()),
        "description": plan_data.get("description", ""),
        "monthly_price_per_graph": plan_data.get("base_price_cents", 0) / 100.0,
        "monthly_credits_per_graph": plan_data.get("monthly_credit_allocation", 0),
        "infrastructure": infrastructure,
        "features": features,
        "backup_retention_days": backup_retention_days,
        "priority_support": plan_data.get("priority_support", False),
        "max_subgraphs": tier_config.get("max_subgraphs", 0),
        "instance_storage_limit_gb": GraphTierConfig.get_instance_storage_limit_gb(
          tier_name
        ),
        "api_rate_multiplier": GraphTierConfig.get_api_rate_multiplier(tier_name),
        "backend": tier_config.get("backend", "ladybug"),
        "instance_type": instance_type or None,
      }
      graph_tiers.append(tier_info)

    graph_tiers.sort(key=lambda x: x["monthly_price_per_graph"])

    repositories = []
    for repo_id, manifest in _get_all_manifests().items():
      plans = []
      if manifest.plans:
        for plan_key, plan_details in manifest.plans.items():
          rate_limits = _get_rate_limits(repo_id, plan_key)

          plan_info = {
            "plan": plan_key,
            "name": plan_details.get("name", plan_key.title()),
            "monthly_price": plan_details.get("price_monthly", 0),
            "monthly_credits": plan_details.get("monthly_credits", 0),
            "access_level": plan_details.get("access_level", "READ").lower(),
            "features": plan_details.get("features", []),
          }

          if rate_limits:
            plan_info["rate_limits"] = {
              "queries_per_hour": rate_limits.get("queries_per_hour"),
              "mcp_queries_per_hour": rate_limits.get("mcp_queries_per_hour"),
              "searches_per_hour": rate_limits.get("searches_per_hour"),
              "agent_calls_per_hour": rate_limits.get("agent_calls_per_hour"),
            }

          plans.append(plan_info)

      plans.sort(key=lambda x: x["monthly_price"])

      repo_info = {
        "type": repo_id,
        "name": manifest.name,
        "description": manifest.description,
        "enabled": manifest.status == "available",
        "coming_soon": manifest.status == "coming_soon",
        # Only a provider subscription carries a trial.
        "trial_days": manifest.trial_days if env.BILLING_ENABLED else 0,
        "plans": plans,
      }
      repositories.append(repo_info)

    base_costs = {
      k: float(v) for k, v in graph_pricing.get("ai_operation_costs", {}).items()
    }

    no_credit_ops = graph_pricing.get("no_credit_operations", [])

    from ..config.billing.ai import AIBillingConfig

    token_pricing = {}
    for model_name, prices in AIBillingConfig.TOKEN_PRICING.items():
      token_pricing[model_name] = {
        "input_per_1k_tokens": float(prices["input"]),
        "output_per_1k_tokens": float(prices["output"]),
      }

    return ServiceOfferingsResponse(
      billing_enabled=env.BILLING_ENABLED,
      graph_subscriptions=GraphSubscriptions.model_validate(
        {
          "description": "Per-graph infrastructure subscriptions - each graph has its own subscription",
          "pricing_model": "per_graph",
          "tiers": graph_tiers,
          "notes": [
            "Each graph database has its own subscription and monthly cost",
            "Organizations can create multiple graphs with different infrastructure tiers",
            "Credits are allocated per graph, not shared across the organization",
            "Higher tiers provide dedicated infrastructure with better performance",
            "Storage, row and subgraph limits vary by tier",
          ],
        }
      ),
      repository_subscriptions=RepositorySubscriptions.model_validate(
        {
          # Per user, not per org: access, credits and volume limits all key on
          # the subscribing user.
          "description": "Per-user shared repository access subscriptions",
          "pricing_model": "per_user",
          "repositories": repositories,
          "notes": [
            "Repository subscriptions are purchased per user",
            "Each subscribing user gets their own credits and rate limits",
            "Repository subscriptions are separate from graph subscriptions",
            "Can be combined with any graph infrastructure tier",
            "Repository queries do not consume AI credits",
            "Rate limits apply based on subscription plan",
          ],
        }
      ),
      operation_costs=OperationCosts.model_validate(
        {
          "description": "Credit costs for AI operations (per-graph credit allocation)",
          "ai_operations": base_costs,
          "token_pricing": token_pricing,
          "included_operations": no_credit_ops,
          "notes": [
            "Credits are allocated per graph based on its infrastructure tier",
            "Only AI agent operations consume credits",
            "All database operations are included (queries, imports, backups, exports, etc.)",
            "Token-based pricing applies for actual AI API usage",
            "Credits do not roll over between billing periods",
          ],
        }
      ),
      summary=ServiceOfferingSummary.model_validate(
        {
          "total_graph_tiers": len(graph_tiers),
          "total_repositories": len(repositories),
          "enabled_repositories": len([r for r in repositories if r["enabled"]]),
          "coming_soon_repositories": len(
            [r for r in repositories if r.get("coming_soon", False)]
          ),
        }
      ),
    )

  except Exception as e:
    logger.error(f"Failed to get service offerings: {e}")
    raise create_error_response(
      status_code=500,
      detail="Failed to retrieve service offerings",
      code=ErrorCode.INTERNAL_ERROR,
    )
