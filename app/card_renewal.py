"""Persist card cancellation intent until Paystack confirms renewal is disabled."""

from sqlalchemy.ext.asyncio import AsyncSession

from .models import ReferralCheckout, Subscription, utcnow
from .paystack import PaystackClient, PaystackError


def request_card_cancellation(subscription: Subscription) -> None:
    if subscription.renewal_cancel_requested_at is None:
        subscription.renewal_cancel_requested_at = utcnow()


def confirm_card_cancellation(subscription: Subscription) -> None:
    request_card_cancellation(subscription)
    if subscription.renewal_cancel_confirmed_at is None:
        subscription.renewal_cancel_confirmed_at = utcnow()
    subscription.cancel_at_period_end = True
    subscription.cancelled_at = subscription.cancelled_at or subscription.renewal_cancel_confirmed_at


async def reconcile_card_cancellation(db: AsyncSession, subscription: Subscription) -> bool:
    """Run under the billing user lock, after committing cancellation intent.

    Provider errors propagate so the caller can retry its durable intent or
    leave an incoming billing event unprocessed. The caller owns the commit.
    """
    if subscription.payment_method != "card" or subscription.renewal_cancel_requested_at is None:
        return False
    if subscription.renewal_cancel_confirmed_at is not None:
        return True
    checkout = await db.get(ReferralCheckout, subscription.user_id)
    if checkout and checkout.subscription_id == subscription.id:
        # The referral worker uses this flag to avoid creation or disable a
        # subscription whose create response was lost. Confirmation is separate.
        subscription.cancel_at_period_end = True
        if (not subscription.paystack_subscription_code and not checkout.renewal_attempted_at
                and checkout.renewal_state in {"pending", "attention", "cancelled"}):
            checkout.renewal_state = "cancelled"
            checkout.authorization_code = None
            confirm_card_cancellation(subscription)
            return True
    else:
        checkout = None
    if not subscription.paystack_subscription_code or not subscription.paystack_email_token:
        return False
    client = PaystackClient()
    try:
        await client.disable_subscription(
            subscription.paystack_subscription_code, subscription.paystack_email_token,
        )
    except PaystackError as disable_error:
        try:
            remote = await client._request("GET", f"/subscription/{subscription.paystack_subscription_code}")
        except PaystackError:
            raise disable_error from None
        if (remote.get("subscription_code") != subscription.paystack_subscription_code
                or remote.get("status") not in {"non-renewing", "cancelled", "complete"}):
            raise disable_error
    confirm_card_cancellation(subscription)
    if checkout:
        checkout.renewal_state = "cancelled"
        checkout.authorization_code = None
    return True
