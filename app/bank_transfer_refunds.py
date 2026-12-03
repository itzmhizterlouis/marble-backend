"""Remove refunded transfer months without discarding other paid months."""
from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from .models import BankTransferCheckout, Subscription, utcnow
from .referral_billing import lock_billing_user, next_month


def _aware(value: datetime | None) -> datetime | None:
    return value.replace(tzinfo=UTC) if value and value.tzinfo is None else value


async def apply_bank_transfer_reversal(
    db: AsyncSession,
    reference: str,
    *,
    reason: str,
    amount_kobo: int | None = None,
    full_reversal: bool = False,
) -> str | None:
    """Apply an authenticated, completed full refund; the caller commits.

    Missing amounts and partial refunds are deliberately insufficient. A caller
    may set full_reversal only with independent evidence of a *full* reversal,
    not merely Paystack's transaction status (also used for partial refunds).
    """
    checkout = await db.get(BankTransferCheckout, reference)
    if not checkout or checkout.payment_method != "bank_transfer":
        return None
    if not full_reversal and (
        isinstance(amount_kobo, bool) or not isinstance(amount_kobo, int)
        or amount_kobo < checkout.amount_kobo
    ):
        return None
    await lock_billing_user(db, checkout.user_id)
    await db.refresh(checkout)
    now = utcnow()
    # Keep this on the checkout even when charge.success has not arrived yet.
    checkout.reversed_at = checkout.reversed_at or now
    checkout.reversal_reason = checkout.reversal_reason or reason
    checkout.closed_at = checkout.closed_at or now

    subscriptions = {
        item.id: item for item in await db.scalars(
            select(Subscription).where(Subscription.user_id == checkout.user_id)
        )
    }
    original_ends = {key: _aware(item.paid_through) for key, item in subscriptions.items()}
    payments = {
        item.subscription_id: item for item in await db.scalars(
            select(BankTransferCheckout).where(
                BankTransferCheckout.user_id == checkout.user_id,
                BankTransferCheckout.subscription_id.is_not(None),
            )
        )
    }
    refunded = subscriptions.get(checkout.subscription_id)
    if not refunded:
        return checkout.user_id
    was_current = refunded.status in {"active", "grace", "cancelled"}
    refunded.status = "reversed"
    refunded.grace_until = None
    refunded.cancel_at_period_end = True

    corrected: dict[str, tuple[datetime | None, bool]] = {}

    def entitlement(subscription_id: str, visiting: frozenset[str] = frozenset()) -> tuple[datetime | None, bool]:
        if subscription_id in corrected:
            return corrected[subscription_id]
        if subscription_id in visiting:
            raise ValueError("Cyclic payment entitlement chain")
        subscription = subscriptions.get(subscription_id)
        if not subscription:
            return None, False
        payment = payments.get(subscription_id)
        if not payment:
            return _aware(subscription.paid_through), False
        previous = subscriptions.get(payment.previous_subscription_id)
        predecessor_end, affected = (None, False)
        if previous and previous.plan == subscription.plan:
            predecessor_end, affected = entitlement(previous.id, visiting | {subscription_id})
        affected = affected or payment.reference == reference
        if payment.reversed_at:
            result = predecessor_end, affected
        elif affected:
            paid_at = _aware(payment.paid_at)
            if not paid_at:
                # An activated payment must have its verified payment time.
                # Roll back instead of guessing and silently losing paid time.
                raise ValueError("Payment entitlement is missing its verified payment date")
            original_predecessor_end = original_ends.get(previous.id) if previous else None
            initial_card_end = next_month(
                max(paid_at, original_predecessor_end) if original_predecessor_end else paid_at,
            )
            if (payment.payment_method == "card" and original_ends[subscription_id]
                    and original_ends[subscription_id] > initial_card_end):
                # A subsequent card renewal bought a later provider period.
                # That independently paid period is not a bank-funded month.
                result = original_ends[subscription_id], True
            else:
                result = next_month(max(paid_at, predecessor_end) if predecessor_end else paid_at), True
                subscription.paid_through = result[0]
        else:
            result = _aware(subscription.paid_through), False
        corrected[subscription_id] = result
        return result

    # Activation links, rather than checkout creation order, account for an
    # older checkout paid after a newer checkout and for mixed card renewals.
    for subscription_id in payments:
        entitlement(subscription_id)

    if was_current:
        previous_id = checkout.previous_subscription_id
        visited: set[str] = set()
        while previous_id and previous_id not in visited:
            visited.add(previous_id)
            previous = subscriptions.get(previous_id)
            if not previous or previous.plan != refunded.plan:
                break
            payment = payments.get(previous_id)
            if previous.status == "reversed" or (payment and payment.reversed_at):
                previous_id = payment.previous_subscription_id if payment else None
                continue
            # Restore only the same-plan balance that this payment displaced.
            # Never revive an unrelated plan or re-enable automatic charging.
            if previous.status == "replaced":
                previous.status = "cancelled"
                previous.cancel_at_period_end = True
                previous.grace_until = None
            break
    return checkout.user_id
