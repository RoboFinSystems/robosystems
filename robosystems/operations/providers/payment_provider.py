"""Payment processor interface plus the Stripe implementation.

Business logic talks to :class:`PaymentProvider`; only this module knows the
processor's SDK. Get an instance from :func:`get_payment_provider`.
"""

import threading
import time
from abc import ABC, abstractmethod
from typing import Any, Literal, overload

from ...config import env
from ...config.billing import BillingConfig
from ...config.constants import STRIPE_API_VERSION
from ...logger import get_logger

logger = get_logger(__name__)


class PaymentIncompleteError(ValueError):
  """The provider created no live subscription — its first invoice was not paid.

  Raised instead of returning an ``incomplete`` subscription, so a caller that
  activates on return never activates against one that was never paid. A
  ``ValueError`` so existing provider-failure handling applies.
  """


class PaymentProvider(ABC):
  """Abstract payment provider interface."""

  @abstractmethod
  def create_customer(self, user_id: str, email: str) -> str:
    """Create a customer for our ``user_id`` and return the provider's ID."""
    pass

  @abstractmethod
  def create_checkout_session(
    self,
    customer_id: str,
    price_id: str,
    metadata: dict[str, Any],
    trial_days: int = 0,
  ) -> dict[str, Any]:
    """Start a hosted checkout. Returns ``{checkout_url, session_id}``.

    ``trial_days`` opens the subscription with a free trial that needs no
    card: one added before the trial ends starts the plan, and without one
    the subscription cancels when the trial ends.
    """
    pass

  @abstractmethod
  def expire_checkout_session(self, session_id: str) -> str | None:
    """Retire a hosted checkout so its URL can no longer be paid.

    Returns ``"expired"``, or ``"complete"`` when the customer already paid it;
    then nothing changed and the caller must keep the subscription row. ``None``
    when the provider reports no status, which a caller treats as expired.
    """
    pass

  @abstractmethod
  def create_subscription(
    self,
    customer_id: str,
    price_id: str,
    metadata: dict[str, Any],
    payment_method_id: str | None = None,
    trial_days: int = 0,
  ) -> str:
    """Subscribe a customer who already has a payment method on file.

    Without ``payment_method_id`` the customer's default method is used.
    """
    pass

  @abstractmethod
  def end_trial(self, subscription_id: str) -> None:
    """End a subscription's trial now, which bills the first period."""
    pass

  @abstractmethod
  def verify_webhook(self, payload: bytes, signature: str) -> dict[str, Any]:
    """Verify the signature and parse the event. Raises on either failure."""
    pass

  @abstractmethod
  def list_payment_methods(self, customer_id: str) -> list[dict[str, Any]]:
    """List a customer's payment methods, each flagged with ``is_default``."""
    pass

  @abstractmethod
  def ensure_default_payment_method(self, customer_id: str) -> bool:
    """Make an attached payment method the customer's invoice default when
    none is. False when the customer has none to charge."""
    pass

  @abstractmethod
  def recover_failed_subscriptions(
    self, customer_id: str, payment_method_id: str
  ) -> list[str]:
    """Put a new card on the customer's failed subscriptions and pay their
    open invoices with it. Returns the ids of the invoices paid."""
    pass

  @abstractmethod
  def list_invoices(self, customer_id: str, limit: int = 10) -> dict[str, Any]:
    """List invoices. Returns ``{invoices, has_more}``."""
    pass

  @abstractmethod
  def get_upcoming_invoice(
    self, customer_id: str, subscription_id: str
  ) -> dict[str, Any] | None:
    """Preview the next invoice, or None when there is nothing to bill.

    ``subscription_id`` is required: previews are per subscription.
    """
    pass

  @abstractmethod
  def cancel_subscription(
    self,
    subscription_id: str,
    *,
    credit_unused_time: bool = False,
    clawback_cents: int = 0,
    clawback_description: str | None = None,
  ) -> None:
    """Cancel a subscription immediately, optionally crediting the unused
    time of the current period to the customer's balance, less
    ``clawback_cents`` of AI credits consumed ahead of the time elapsed."""
    pass

  @abstractmethod
  def change_subscription_price(
    self,
    subscription_id: str,
    new_price_id: str,
    proration_behavior: str = "create_prorations",
  ) -> dict[str, Any]:
    """Move a subscription to a different price (upgrade or downgrade)."""
    pass

  @abstractmethod
  def create_portal_session(self, customer_id: str, return_url: str) -> str:
    """Return a self-serve portal URL for managing payment methods."""
    pass

  @abstractmethod
  def invoice_for_payment_intent(self, payment_intent_id: str) -> str | None:
    """The provider invoice id a payment paid, or None."""
    pass

  @abstractmethod
  def charge_amount_refunded(self, charge_id: str) -> int:
    """A charge's live refunded total, in cents."""
    pass

  @abstractmethod
  def get_subscription_state(self, subscription_id: str) -> dict[str, Any]:
    """The live ``status`` and ``cancel_at_period_end`` of a subscription, and
    ``has_payment_method``: whether it has a default payment method."""
    pass


class StripePaymentProvider(PaymentProvider):
  """Stripe implementation of payment provider."""

  # key -> (price_id, expires_at)
  _price_cache: dict[str, tuple[str, float]] = {}
  _price_lock = threading.Lock()

  def __init__(self):
    import stripe

    stripe.api_key = env.STRIPE_SECRET_KEY
    stripe.api_version = STRIPE_API_VERSION
    self.stripe = stripe
    logger.info("Initialized Stripe payment provider")

  def create_customer(self, user_id: str, email: str) -> str:
    customer = self.stripe.Customer.create(
      email=email, metadata={"robosystems_user_id": user_id}
    )
    logger.info(
      f"Created Stripe customer {customer.id} for user {user_id}",
      extra={"user_id": user_id, "stripe_customer_id": customer.id},
    )
    return customer.id

  def create_checkout_session(
    self,
    customer_id: str,
    price_id: str,
    metadata: dict[str, Any],
    trial_days: int = 0,
  ) -> dict[str, Any]:
    # Stripe types this parameter as its own TypedDict; it is built as a dict.
    subscription_data: Any = {"metadata": metadata}
    if trial_days > 0:
      subscription_data["trial_period_days"] = trial_days
      subscription_data["trial_settings"] = {
        "end_behavior": {"missing_payment_method": "cancel"}
      }
    session = self.stripe.checkout.Session.create(
      customer=customer_id,
      mode="subscription",
      line_items=[{"price": price_id, "quantity": 1}],
      success_url=f"{env.ROBOSYSTEMS_URL}/checkout/{{CHECKOUT_SESSION_ID}}",
      cancel_url=f"{env.ROBOSYSTEMS_URL}/organization?tab=billing",
      metadata=metadata,
      # Stripe does not copy session metadata onto the subscription; webhook
      # resolution needs it there.
      subscription_data=subscription_data,
      # A trial asks for no card; without a trial the first period is due now.
      payment_method_collection="if_required" if trial_days > 0 else "always",
      payment_method_types=["card"],
      billing_address_collection="auto",
      # Promotion codes are retired; the field would invite one nobody holds.
      allow_promotion_codes=False,
    )

    logger.info(
      f"Created Stripe checkout session {session.id}",
      extra={
        "session_id": session.id,
        "customer_id": customer_id,
        "metadata": metadata,
      },
    )

    return {"checkout_url": session.url, "session_id": session.id}

  def expire_checkout_session(self, session_id: str) -> str | None:
    """Expire an open Checkout Session; report ``complete`` if it was already paid."""
    try:
      session = self.stripe.checkout.Session.expire(session_id)
      logger.info(
        f"Expired Stripe checkout session {session_id}",
        extra={"session_id": session_id},
      )
      return session.status
    except self.stripe.InvalidRequestError:
      # Only an `open` session can be expired; re-read rather than parse the
      # error text.
      session = self.stripe.checkout.Session.retrieve(session_id)
      if session.status in ("complete", "expired"):
        logger.info(
          f"Stripe checkout session {session_id} is already {session.status}",
          extra={"session_id": session_id, "status": session.status},
        )
        return session.status
      raise

  def create_subscription(
    self,
    customer_id: str,
    price_id: str,
    metadata: dict[str, Any],
    payment_method_id: str | None = None,
    trial_days: int = 0,
  ) -> str:
    if not payment_method_id:
      payment_methods = self.list_payment_methods(customer_id)
      if not payment_methods:
        raise ValueError(f"Customer {customer_id} has no payment methods attached")

      default_pm = next((pm for pm in payment_methods if pm.get("is_default")), None)
      payment_method_id = str(
        default_pm["id"] if default_pm else payment_methods[0]["id"]
      )

      logger.info(
        f"Using payment method {payment_method_id} for subscription",
        extra={"customer_id": customer_id, "payment_method_id": payment_method_id},
      )

    # Off-session: nobody is present to complete authentication, so fail
    # rather than create an `incomplete` subscription.
    trial: dict[str, Any] = {"trial_period_days": trial_days} if trial_days > 0 else {}
    subscription = self.stripe.Subscription.create(
      customer=customer_id,
      items=[{"price": price_id}],
      default_payment_method=payment_method_id,
      metadata=metadata,
      payment_behavior="error_if_incomplete",
      **trial,
    )

    if subscription.status not in ("active", "trialing"):
      # Backstop for `error_if_incomplete`: cancel so it cannot be paid later
      # against a row the caller marks failed.
      try:
        self.stripe.Subscription.cancel(subscription.id)
      except Exception as cancel_error:
        logger.warning(
          f"Could not cancel incomplete Stripe subscription {subscription.id}: "
          f"{cancel_error}",
          extra={"subscription_id": subscription.id},
        )
      raise PaymentIncompleteError(
        f"Stripe subscription {subscription.id} was created with status "
        f"'{subscription.status}', not active; the first invoice was not paid"
      )

    logger.info(
      f"Created Stripe subscription {subscription.id}",
      extra={
        "subscription_id": subscription.id,
        "customer_id": customer_id,
        "payment_method_id": payment_method_id,
        "metadata": metadata,
      },
    )

    return subscription.id

  def verify_webhook(self, payload: bytes, signature: str) -> dict[str, Any]:
    try:
      event = self.stripe.Webhook.construct_event(
        payload, signature, env.STRIPE_WEBHOOK_SECRET
      )
      logger.debug(
        f"Verified Stripe webhook: {event['type']}",
        extra={"event_type": event["type"], "event_id": event["id"]},
      )
      return event.to_dict(for_json=True)
    except ValueError as e:
      logger.error(f"Invalid webhook payload: {e}")
      raise
    except self.stripe.SignatureVerificationError as e:
      logger.error(f"Invalid webhook signature: {e}")
      raise ValueError("Invalid webhook signature") from e

  def get_or_create_price(
    self,
    plan_name: str,
    resource_type: str = "graph",
    repository_id: str | None = None,
  ) -> str:
    """Resolve the Stripe price ID for a plan, creating it if absent.

    Graph plans get one Stripe product per plan; repository plans share one
    product per repository with one price per tier. Cached in-process for 24
    hours, so a config price change lags until expiry or restart.

    Raises ValueError when the plan is missing from the billing config, or when
    ``resource_type`` is "repository" without a ``repository_id``.
    """
    if resource_type == "repository" and not repository_id:
      raise ValueError("repository_id is required when resource_type is 'repository'")

    # repository_id is part of the key: plan names collide across repositories.
    key_suffix = (
      f"{resource_type}:{repository_id}:{plan_name}"
      if repository_id
      else f"{resource_type}:{plan_name}"
    )
    cache_key = f"stripe_price:{env.ENVIRONMENT}:{key_suffix}"

    entry = self._price_cache.get(cache_key)
    if entry and entry[1] > time.time():
      logger.debug(f"Using cached Stripe price ID for {plan_name}: {entry[0]}")
      return entry[0]

    with self._price_lock:
      # Re-check: another thread may have populated the entry while we waited.
      entry = self._price_cache.get(cache_key)
      if entry and entry[1] > time.time():
        logger.debug(f"Found price ID after lock acquire: {entry[0]}")
        return entry[0]

      if resource_type == "graph":
        plan_config = BillingConfig.get_subscription_plan(plan_name)
      else:
        plan_config = BillingConfig.get_repository_plan(repository_id or "", plan_name)

      if not plan_config:
        raise ValueError(f"Plan '{plan_name}' not found in billing config")

      target_amount = plan_config.get(
        "base_price_cents", plan_config.get("price_cents")
      )
      if target_amount is None:
        raise ValueError(f"Plan '{plan_name}' has no price in billing config")

      if resource_type == "repository" and repository_id:
        price_id = self._get_or_create_repository_price(
          repository_id, plan_name, plan_config, target_amount
        )
      else:
        price_id = self._get_or_create_graph_price(
          plan_name, plan_config, target_amount
        )

      self._price_cache[cache_key] = (price_id, time.time() + 86400)
      return price_id

  def _get_or_create_repository_price(
    self,
    repository_id: str,
    plan_name: str,
    plan_config: dict[str, Any],
    target_amount: int,
  ) -> str:
    """Find or create a price under a repository's single Stripe product.

    One product lets a tier change be an item swap, not a resubscribe.
    """
    from ...config.shared_repositories import get_manifest

    manifest = get_manifest(repository_id)
    if not manifest:
      raise ValueError(f"No manifest found for repository '{repository_id}'")

    product_name = manifest.name

    search_query = (
      f'name:"{product_name}" AND metadata["environment"]:"{env.ENVIRONMENT}"'
    )
    products = self.stripe.Product.search(query=search_query, limit=1)

    if products.data:
      product = products.data[0]
      logger.info(f"Found existing Stripe product for {repository_id}: {product.id}")
    else:
      logger.info(f"Creating new Stripe product for repository {repository_id}")
      product = self.stripe.Product.create(
        name=product_name,
        description=manifest.description,
        metadata={
          "repository_id": repository_id,
          "resource_type": "repository",
          "environment": env.ENVIRONMENT,
        },
      )
      logger.info(f"Created Stripe product {product.id} for {repository_id}")

    prices = self.stripe.Price.list(product=product.id, active=True, limit=100)
    for price in prices.data:
      if price.unit_amount == target_amount and price.recurring:
        logger.info(
          f"Found existing price {price.id} ({target_amount} cents) "
          f"for {repository_id}/{plan_name}"
        )
        return price.id

    price = self.stripe.Price.create(
      product=product.id,
      unit_amount=target_amount,
      currency="usd",
      recurring={"interval": "month"},
      metadata={
        "plan_name": plan_name,
        "repository_id": repository_id,
        "environment": env.ENVIRONMENT,
      },
    )
    logger.info(
      f"Created price {price.id} ({target_amount} cents) for {repository_id}/{plan_name}",
      extra={"product_id": product.id, "price_id": price.id, "amount": target_amount},
    )
    return price.id

  def _get_or_create_graph_price(
    self,
    plan_name: str,
    plan_config: dict[str, Any],
    target_amount: int,
  ) -> str:
    """Find or create a price for a graph plan (one product per plan).

    Matches on ``unit_amount``: prices are immutable, so a changed
    ``base_price_cents`` needs the price at the new amount, not any active one.
    """
    search_query = f'metadata["plan_name"]:"{plan_name}" AND metadata["environment"]:"{env.ENVIRONMENT}"'
    products = self.stripe.Product.search(query=search_query, limit=1)

    if products.data:
      product = products.data[0]
      logger.info(f"Found existing Stripe product for {plan_name}: {product.id}")

      prices = self.stripe.Price.list(product=product.id, active=True, limit=100)
      for price in prices.data:
        if price.unit_amount == target_amount and price.recurring:
          logger.info(
            f"Found existing price {price.id} ({target_amount} cents) for {plan_name}"
          )
          return price.id

      logger.info(
        f"No active price at {target_amount} cents for {plan_name}, creating one",
        extra={"product_id": product.id, "amount": target_amount},
      )
      price = self.stripe.Price.create(
        product=product.id,
        unit_amount=target_amount,
        currency="usd",
        recurring={"interval": "month"},
        metadata={
          "plan_name": plan_name,
          "resource_type": "graph",
          "environment": env.ENVIRONMENT,
        },
      )
      logger.info(
        f"Created price {price.id} ({target_amount} cents) for {plan_name}",
        extra={"product_id": product.id, "price_id": price.id, "amount": target_amount},
      )
      return price.id

    product_name = plan_config.get("display_name", plan_config.get("name"))
    if not product_name:
      raise ValueError(f"Plan '{plan_name}' has no name in billing config")
    logger.info(f"Creating new Stripe product for {plan_name}")
    product = self.stripe.Product.create(
      name=product_name,
      description=plan_config.get("description", ""),
      metadata={
        "plan_name": plan_name,
        "resource_type": "graph",
        "environment": env.ENVIRONMENT,
      },
    )

    price = self.stripe.Price.create(
      product=product.id,
      unit_amount=target_amount,
      currency="usd",
      recurring={"interval": "month"},
      metadata={
        "plan_name": plan_name,
        "resource_type": "graph",
        "environment": env.ENVIRONMENT,
      },
    )

    logger.info(
      f"Created Stripe product and price for {plan_name}",
      extra={
        "plan_name": plan_name,
        "product_id": product.id,
        "price_id": price.id,
        "amount": target_amount,
      },
    )
    return price.id

  def change_subscription_price(
    self,
    subscription_id: str,
    new_price_id: str,
    proration_behavior: str = "create_prorations",
  ) -> dict[str, Any]:
    """Swap the subscription's first item onto ``new_price_id``.

    Both prices must sit on the same Stripe product. Returns
    ``{subscription_id, status}``.
    """
    subscription = self.stripe.Subscription.retrieve(subscription_id)
    current_item = subscription["items"]["data"][0]

    updated = self.stripe.Subscription.modify(
      subscription_id,
      items=[
        {"id": current_item.id, "price": new_price_id},
      ],
      proration_behavior=proration_behavior,
    )

    logger.info(
      f"Changed subscription {subscription_id} to price {new_price_id}",
      extra={
        "subscription_id": subscription_id,
        "old_price": current_item.price.id,
        "new_price": new_price_id,
        "proration_behavior": proration_behavior,
      },
    )

    return {"subscription_id": updated.id, "status": updated.status}

  def list_payment_methods(self, customer_id: str) -> list[dict[str, Any]]:
    try:
      # Every attached type: a customer who saved Link or a bank account at
      # Checkout has a chargeable default that a card-only list would hide.
      payment_methods = self.stripe.PaymentMethod.list(customer=customer_id)

      customer = self.stripe.Customer.retrieve(customer_id).to_dict()
      default_payment_method = (customer.get("invoice_settings") or {}).get(
        "default_payment_method"
      )

      result = []
      for pm in payment_methods.data:
        result.append(
          {
            "id": pm.id,
            "type": pm.type,
            "card": card.to_dict() if (card := getattr(pm, "card", None)) else {},
            "is_default": pm.id == default_payment_method,
          }
        )

      logger.debug(f"Listed {len(result)} payment methods for customer {customer_id}")
      return result

    except Exception as e:
      logger.error(f"Failed to list payment methods: {e}", exc_info=True)
      raise

  def ensure_default_payment_method(self, customer_id: str) -> bool:
    # A trial, or any subscription without a card of its own, is charged to
    # the customer's default: a card attached elsewhere does not count.
    customer = self.stripe.Customer.retrieve(customer_id).to_dict()
    if (customer.get("invoice_settings") or {}).get("default_payment_method"):
      return True
    methods = self.stripe.PaymentMethod.list(customer=customer_id, limit=1).data
    if not methods:
      return False
    self.stripe.Customer.modify(
      customer_id, invoice_settings={"default_payment_method": methods[0].id}
    )
    logger.info(f"Set a default payment method for customer {customer_id}")
    return True

  def recover_failed_subscriptions(
    self, customer_id: str, payment_method_id: str
  ) -> list[str]:
    # A subscription made through Checkout keeps its own card, which Stripe's
    # retries prefer to the customer's default: a card added later is never
    # tried unless it is set on the subscription.
    paid: list[str] = []
    for status in ("past_due", "unpaid"):
      for subscription in self.stripe.Subscription.list(
        customer=customer_id, status=status, limit=100
      ).auto_paging_iter():
        try:
          self.stripe.Subscription.modify(
            subscription.id, default_payment_method=payment_method_id
          )
        except Exception as e:
          logger.warning(
            f"Could not set the new card on subscription {subscription.id}: {e}"
          )
          continue
        for invoice in self.stripe.Invoice.list(
          subscription=subscription.id, status="open", limit=100
        ).auto_paging_iter():
          try:
            self.stripe.Invoice.pay(invoice.id, payment_method=payment_method_id)
            paid.append(invoice.id)
          except Exception as e:
            # A decline leaves the invoice to the retry schedule, now on the
            # new card.
            logger.warning(f"Paying invoice {invoice.id} with the new card failed: {e}")
    if paid:
      logger.info(
        f"Paid {len(paid)} open invoice(s) for customer {customer_id} with a new card"
      )
    return paid

  def list_invoices(self, customer_id: str, limit: int = 10) -> dict[str, Any]:
    try:
      invoices = self.stripe.Invoice.list(customer=customer_id, limit=limit)

      result = {
        "invoices": [
          {
            "id": inv.id,
            "number": inv.number,
            "status": inv.status,
            "amount_due": inv.amount_due,
            "amount_paid": inv.amount_paid,
            "currency": inv.currency,
            "created": inv.created,
            "due_date": inv.due_date,
            "paid_at": inv.status_transitions.paid_at
            if inv.status_transitions
            else None,
            "invoice_pdf": inv.invoice_pdf,
            "hosted_invoice_url": inv.hosted_invoice_url,
            "subscription": getattr(inv, "subscription", None),
            "lines": [
              {
                "description": line.description,
                "amount": line.amount,
                "quantity": line.quantity,
                "period_start": line.period.start if line.period else None,
                "period_end": line.period.end if line.period else None,
              }
              for line in inv.lines.data
            ],
          }
          for inv in invoices.data
        ],
        "has_more": invoices.has_more,
      }

      logger.debug(
        f"Listed {len(result['invoices'])} invoices for customer {customer_id}"
      )
      return result

    except Exception as e:
      logger.error(f"Failed to list invoices: {e}", exc_info=True)
      raise

  def get_upcoming_invoice(
    self, customer_id: str, subscription_id: str
  ) -> dict[str, Any] | None:
    try:
      invoice = self.stripe.Invoice.create_preview(
        customer=customer_id, subscription=subscription_id
      )

      if not invoice:
        return None

      return {
        "amount_due": invoice.amount_due,
        "currency": invoice.currency,
        "period_start": invoice.period_start,
        "period_end": invoice.period_end,
        "subscription": getattr(invoice, "subscription", None),
        "lines": [
          {
            "description": line.description,
            "amount": line.amount,
            "quantity": line.quantity,
            "period_start": line.period.start if line.period else None,
            "period_end": line.period.end if line.period else None,
          }
          for line in invoice.lines.data
        ],
      }

    except self.stripe.InvalidRequestError as e:
      # Nothing to bill (canceled, fully credited). Rare, so warn.
      logger.warning(
        f"No upcoming invoice for subscription {subscription_id}: {e}",
        extra={"customer_id": customer_id, "subscription_id": subscription_id},
      )
      return None
    except self.stripe.StripeError as e:
      logger.error(f"Failed to get upcoming invoice: {e}", exc_info=True)
      raise
    except Exception as e:
      logger.error(f"Failed to get upcoming invoice: {e}", exc_info=True)
      raise

  def cancel_subscription(
    self,
    subscription_id: str,
    *,
    credit_unused_time: bool = False,
    clawback_cents: int = 0,
    clawback_description: str | None = None,
  ) -> None:
    """Cancel a Stripe subscription immediately.

    With `credit_unused_time`, Stripe prorates the unused period onto a final
    invoice. `clawback_cents` — AI credits consumed ahead of the time elapsed
    — goes onto that invoice as a positive line, capped at the proration so
    the invoice never charges, and the invoice is finalized at once so the
    net credit lands on the customer's balance immediately and offsets their
    next invoice: a subscription created right after pays the difference. A
    credit, not a refund.

    Already-canceled or missing counts as success, so a raise always means
    Stripe is still billing.
    """
    try:
      if credit_unused_time:
        subscription = self.stripe.Subscription.cancel(
          subscription_id, prorate=True, invoice_now=True
        )
        self._finalize_credit_invoice(
          subscription_id,
          subscription,
          clawback_cents=clawback_cents,
          clawback_description=clawback_description,
        )
      else:
        self.stripe.Subscription.cancel(subscription_id)
      logger.info(
        f"Canceled Stripe subscription {subscription_id}",
        extra={
          "subscription_id": subscription_id,
          "credit_unused_time": credit_unused_time,
        },
      )
    except self.stripe.InvalidRequestError as e:
      if self._subscription_already_terminal(subscription_id):
        logger.warning(
          f"Stripe subscription {subscription_id} already canceled or missing; "
          "treating cancel as success",
          extra={"subscription_id": subscription_id},
        )
        return
      logger.error(
        f"Failed to cancel Stripe subscription {subscription_id}: {e}",
        exc_info=True,
      )
      raise
    except Exception as e:
      logger.error(
        f"Failed to cancel Stripe subscription {subscription_id}: {e}",
        exc_info=True,
      )
      raise

  def _finalize_credit_invoice(
    self,
    subscription_id: str,
    subscription: Any,
    *,
    clawback_cents: int = 0,
    clawback_description: str | None = None,
  ) -> None:
    """Finalize the proration invoice an immediate cancel leaves as a draft,
    after offsetting it for AI credits consumed ahead of the time elapsed.

    Stripe creates the invoice as a draft and only auto-finalizes it an hour
    later; until then the credit is invisible on the customer's balance and a
    subscription created in the meantime is charged in full. The clawback is
    a positive line on the same draft, capped at the proration so the net is
    never a charge. Best-effort: the cancel has already succeeded, and Stripe
    finalizes the invoice itself if this step fails (then without the offset,
    which the warning below records).
    """
    latest = getattr(subscription, "latest_invoice", None)
    invoice_id = latest if isinstance(latest, str) else getattr(latest, "id", None)
    if not invoice_id:
      return
    try:
      invoice = self.stripe.Invoice.retrieve(invoice_id)
      if getattr(invoice, "status", None) != "draft":
        return
      clawback = 0
      if clawback_cents > 0:
        total = int(getattr(invoice, "total", 0) or 0)
        clawback = min(int(clawback_cents), max(0, -total))
      if clawback > 0:
        customer = getattr(invoice, "customer", None) or getattr(
          subscription, "customer", None
        )
        customer_id = (
          customer if isinstance(customer, str) else getattr(customer, "id", None)
        )
        if not customer_id:
          raise ValueError(
            f"Invoice {invoice_id} names no customer to bill the credit clawback to"
          )
        self.stripe.InvoiceItem.create(
          customer=customer_id,
          invoice=invoice_id,
          amount=clawback,
          currency=getattr(invoice, "currency", None) or "usd",
          description=clawback_description
          or "AI credits used ahead of the period elapsed",
        )
      self.stripe.Invoice.finalize_invoice(invoice_id)
      logger.info(
        f"Finalized credit invoice {invoice_id} for canceled subscription "
        f"{subscription_id}",
        extra={
          "subscription_id": subscription_id,
          "invoice_id": invoice_id,
          "total": getattr(invoice, "total", None),
          "clawback_cents": clawback,
        },
      )
    except Exception as e:
      logger.warning(
        f"Could not finalize credit invoice {invoice_id} for {subscription_id}: "
        f"{e}; Stripe finalizes it within the hour",
        extra={"subscription_id": subscription_id, "invoice_id": invoice_id},
      )

  def end_trial(self, subscription_id: str) -> None:
    self.stripe.Subscription.modify(subscription_id, trial_end="now")
    logger.info(
      f"Ended trial on Stripe subscription {subscription_id}",
      extra={"subscription_id": subscription_id},
    )

  def cancel_subscription_at_period_end(self, subscription_id: str) -> None:
    """Flag a Stripe subscription to cancel when the current period ends.

    Same idempotency contract as `cancel_subscription`.
    """
    try:
      self.stripe.Subscription.modify(subscription_id, cancel_at_period_end=True)
      logger.info(
        f"Set Stripe subscription {subscription_id} to cancel at period end",
        extra={"subscription_id": subscription_id},
      )
    except self.stripe.InvalidRequestError as e:
      if self._subscription_already_terminal(subscription_id):
        logger.warning(
          f"Stripe subscription {subscription_id} already canceled or missing; "
          "treating period-end cancel as success",
          extra={"subscription_id": subscription_id},
        )
        return
      logger.error(
        f"Failed to set period-end cancel on Stripe subscription "
        f"{subscription_id}: {e}",
        exc_info=True,
      )
      raise
    except Exception as e:
      logger.error(
        f"Failed to set period-end cancel on Stripe subscription "
        f"{subscription_id}: {e}",
        exc_info=True,
      )
      raise

  def invoice_for_payment_intent(self, payment_intent_id: str) -> str | None:
    """The invoice a PaymentIntent paid, or None.

    Charges and PaymentIntents stopped carrying ``invoice`` in API version
    2025-03-31; the link is now an InvoicePayment.
    """
    client = self.stripe.StripeClient(
      env.STRIPE_SECRET_KEY, stripe_version=STRIPE_API_VERSION
    )
    response = client.raw_request(
      "get",
      "/v1/invoice_payments",
      payment={"type": "payment_intent", "payment_intent": payment_intent_id},
      limit=1,
    )
    payments = client.deserialize(response, api_mode="V1").to_dict().get("data") or []
    return payments[0].get("invoice") if payments else None

  def charge_amount_refunded(self, charge_id: str) -> int:
    charge = self.stripe.Charge.retrieve(charge_id).to_dict()
    return int(charge.get("amount_refunded") or 0)

  def get_subscription_state(self, subscription_id: str) -> dict[str, Any]:
    subscription = self.stripe.Subscription.retrieve(subscription_id).to_dict()
    return {
      "status": subscription.get("status"),
      "cancel_at_period_end": bool(subscription.get("cancel_at_period_end")),
      "has_payment_method": bool(subscription.get("default_payment_method")),
    }

  def _subscription_already_terminal(self, subscription_id: str) -> bool:
    """True when Stripe has no live subscription left to cancel.

    Re-retrieves rather than matching InvalidRequestError message text.
    """
    try:
      subscription = self.stripe.Subscription.retrieve(subscription_id)
      return subscription.status == "canceled"
    except self.stripe.InvalidRequestError:
      return True
    except Exception:
      return False

  def create_portal_session(self, customer_id: str, return_url: str) -> str:
    try:
      session = self.stripe.billing_portal.Session.create(
        customer=customer_id,
        return_url=return_url,
      )

      logger.info(
        f"Created Stripe portal session for customer {customer_id}",
        extra={"customer_id": customer_id, "session_id": session.id},
      )

      return session.url

    except Exception as e:
      logger.error(f"Failed to create portal session: {e}", exc_info=True)
      raise


@overload
def get_payment_provider(
  provider_name: Literal["stripe"] = "stripe",
) -> StripePaymentProvider: ...


@overload
def get_payment_provider(provider_name: str) -> PaymentProvider: ...


def get_payment_provider(provider_name: str = "stripe") -> PaymentProvider:
  """Return the provider implementation for ``provider_name``.

  Raises ValueError for an unknown name, NotImplementedError for one that is
  recognised but unbuilt.
  """
  if provider_name == "stripe":
    return StripePaymentProvider()
  elif provider_name == "crossmint":
    raise NotImplementedError("Crossmint provider not yet implemented")
  else:
    raise ValueError(f"Unknown payment provider: {provider_name}")
