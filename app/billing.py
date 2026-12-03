from __future__ import annotations

import hashlib
import hmac
import uuid
from datetime import UTC, datetime, timedelta
from typing import Literal

from celery.exceptions import CeleryError
from fastapi import APIRouter, Depends, Header, HTTPException, Request
from pydantic import BaseModel, Field
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from .affiliate import apply_transfer_event, record_first_payment, reverse_commission
from .bank_transfer_refunds import apply_bank_transfer_reversal
from .card_renewal import confirm_card_cancellation, reconcile_card_cancellation, request_card_cancellation
from .config import get_settings
from .database import get_db
from .deps import get_current_user, require_verified_user
from .email import send_payment_attention_email
from .entitlements import resolve_billing_access
from .events import publish_realtime_event
from .models import BankTransferCheckout, BillingEvent, ReferralCheckout, Subscription, User, utcnow
from .paystack import PaystackClient, PaystackError
from .pricing import PLAN_AMOUNTS, referral_offer
from .referral_billing import initialize_referral_checkout, lock_billing_user, next_month

router = APIRouter(prefix="/v1", tags=["billing"])
BANK_TRANSFER_PREFIX = "rvbr-transfer-"
CARD_CHECKOUT_PREFIX = "rvbr-card-"
MANAGED_CHECKOUT_PREFIXES = (BANK_TRANSFER_PREFIX, CARD_CHECKOUT_PREFIX)
TERMINAL_CHECKOUT_STATUSES = {"failed", "abandoned", "reversed"}


class CheckoutIn(BaseModel):
    plan: str = Field(pattern="^(basic|pro)$")
    payment_method: Literal["card", "bank_transfer"] = "card"


class VerifyIn(BaseModel):
    reference: str = Field(min_length=3, max_length=255)


def _plan_code(plan: str) -> str:
    settings = get_settings()
    value = settings.paystack_basic_plan_code if plan == "basic" else settings.paystack_pro_plan_code
    if not value:
        raise HTTPException(
            status_code=503,
            detail={"code": "billing_not_configured", "message": f"The {plan.title()} plan is not configured"},
        )
    return value


def _parse_time(value: object) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    except ValueError:
        return None


async def activate_transaction(db: AsyncSession, user: User, data: dict, requested_plan: str | None = None) -> Subscription:
    user = await lock_billing_user(db, user.id)
    reference = str(data.get("reference") or "")
    if data.get("status") != "success" or not reference:
        raise HTTPException(
            status_code=409,
            detail={"code": "payment_not_completed", "message": "This payment has not completed"},
        )
    metadata = data.get("metadata") if isinstance(data.get("metadata"), dict) else {}
    checkout = await db.get(BankTransferCheckout, reference, populate_existing=True) if reference.startswith(MANAGED_CHECKOUT_PREFIXES) else None
    if (reference.startswith(MANAGED_CHECKOUT_PREFIXES) or data.get("channel") == "bank_transfer") and not checkout:
        raise HTTPException(400, detail={"code": "unknown_payment", "message": "This checkout was not opened through Reverb"})
    if checkout:
        if checkout.user_id != user.id:
            raise HTTPException(403, detail={"code": "payment_owner_mismatch", "message": "This payment belongs to another account"})
        if checkout.reversed_at:
            raise HTTPException(409, detail={"code": "payment_reversed", "message": "This payment was reversed"})
        if data.get("channel") != checkout.payment_method or data.get("currency") != "NGN":
            raise HTTPException(400, detail={"code": "payment_method_mismatch", "message": "Paystack did not confirm the selected NGN payment method"})
    referral_checkout = await db.scalar(select(ReferralCheckout).where(ReferralCheckout.reference == reference))
    if referral_checkout and referral_checkout.user_id != user.id:
        raise HTTPException(status_code=403, detail={"code": "payment_owner_mismatch", "message": "This payment belongs to another account"})
    quote = checkout or referral_checkout
    plan = quote.plan if quote else requested_plan or metadata.get("reverb_plan")
    plan_payload = data.get("plan") if isinstance(data.get("plan"), dict) else {}
    plan_object = data.get("plan_object") if isinstance(data.get("plan_object"), dict) else {}
    plan_code = str(plan_payload.get("plan_code") or plan_object.get("plan_code") or "")
    if plan not in PLAN_AMOUNTS:
        settings = get_settings()
        plan = "basic" if plan_code == settings.paystack_basic_plan_code else "pro" if plan_code == settings.paystack_pro_plan_code else None
    if plan not in PLAN_AMOUNTS:
        raise HTTPException(status_code=400, detail={"code": "unknown_plan", "message": "Payment plan could not be verified"})
    expected_amount = quote.amount_kobo if quote else PLAN_AMOUNTS[plan]
    original_amount = quote.original_amount_kobo if quote else PLAN_AMOUNTS[plan]
    if int(data.get("amount") or 0) != expected_amount or str(data.get("currency") or "NGN").upper() != "NGN":
        raise HTTPException(
            status_code=400,
            detail={"code": "payment_amount_mismatch", "message": "Payment amount does not match the selected plan"},
        )
    metadata_user = metadata.get("reverb_user_id")
    customer = data.get("customer") if isinstance(data.get("customer"), dict) else {}
    if metadata_user and str(metadata_user) != user.id:
        raise HTTPException(status_code=403, detail={"code": "payment_owner_mismatch", "message": "This payment belongs to another account"})
    if customer.get("email") and str(customer["email"]).casefold() != user.email.casefold():
        raise HTTPException(status_code=403, detail={"code": "payment_owner_mismatch", "message": "This payment belongs to another account"})
    if not metadata_user and not customer.get("email"):
        raise HTTPException(status_code=403, detail={"code": "payment_owner_unconfirmed", "message": "Paystack did not confirm the payment owner"})
    if quote and expected_amount < original_amount and user.first_paid_reference not in {None, reference}:
        raise HTTPException(status_code=409, detail={"code": "referral_discount_used", "message": "Your first-payment discount has already been used. Contact hello@reverb.com.ng."})
    paid_at = _parse_time(data.get("paid_at") or data.get("paidAt"))
    existing = await db.scalar(select(Subscription).where(Subscription.reference == reference))
    if existing:
        if existing.user_id != user.id:
            raise HTTPException(status_code=403, detail={"code": "payment_owner_mismatch", "message": "This payment belongs to another account"})
        commission = await record_first_payment(db, user, reference, expected_amount, existing.id, paid_at, commission_base_kobo=original_amount)
        await db.commit()
        if commission:
            await publish_realtime_event(commission.referrer_user_id, "referrals.updated")
        return existing
    now = utcnow()
    previous = await db.scalar(
        select(Subscription)
        .where(Subscription.user_id == user.id, Subscription.status.in_(["active", "grace", "cancelled"]))
        .order_by(Subscription.created_at.desc())
        .limit(1)
    )
    subscription_data = data.get("subscription") if isinstance(data.get("subscription"), dict) else {}
    provider_renewal = _parse_time(subscription_data.get("next_payment_date"))
    if checkout and checkout.payment_method == "card":
        provider_renewal = provider_renewal or _parse_time(checkout.next_payment_date)
    paid_through = provider_renewal or next_month(paid_at or now)
    if referral_checkout:
        paid_through = next_month(paid_at or now)
    transfer = bool(checkout and checkout.payment_method == "bank_transfer")
    remaining = _parse_time(previous.paid_through) if previous and previous.plan == plan else None
    overlapping_prepaid = bool(previous and previous.payment_method == "bank_transfer" and remaining and remaining > (paid_at or now))
    if transfer or overlapping_prepaid:
        if paid_at is None:
            raise HTTPException(400, detail={"code": "payment_date_missing", "message": "Paystack did not confirm the payment date"})
        paid_through = next_month(max(paid_at, remaining) if remaining else paid_at)
        if checkout and remaining and remaining > paid_at:
            checkout.previous_subscription_id = previous.id
    if transfer:
        subscription_data = {}
    subscription = Subscription(
        user_id=user.id,
        plan=plan,
        status="active",
        payment_method="bank_transfer" if transfer else "card",
        cancel_at_period_end=bool(transfer),
        reference=reference,
        paystack_customer_code=str(customer.get("customer_code") or "") or None,
        paystack_subscription_code=str(subscription_data.get("subscription_code") or "") or (checkout.paystack_subscription_code if checkout and not transfer else None),
        paystack_email_token=str(subscription_data.get("email_token") or "") or (checkout.paystack_email_token if checkout and not transfer else None),
        amount_kobo=original_amount,
        currency="NGN",
        paid_through=paid_through,
    )
    previous_was_renewing = previous and previous.payment_method == "card" and not previous.cancel_at_period_end
    if previous:
        previous.status = "replaced"
        previous.cancel_at_period_end = True
        if previous_was_renewing:
            request_card_cancellation(previous)
    if overlapping_prepaid and not transfer:
        # The new card charge already bought time. Stop its earlier automatic
        # renewal so the prepaid credit is actually usable.
        request_card_cancellation(subscription)
    db.add(subscription)
    await db.flush()
    if checkout:
        checkout.closed_at = now
        checkout.paid_at = paid_at or now
        checkout.subscription_id = subscription.id
    if referral_checkout:
        authorization = data.get("authorization") if isinstance(data.get("authorization"), dict) else {}
        referral_checkout.paid_at = paid_at or now
        referral_checkout.subscription_id = subscription.id
        referral_checkout.customer_id = str(customer.get("id") or "") or None
        referral_checkout.authorization_code = str(authorization.get("authorization_code") or "") or None
        referral_checkout.renewal_start_at = paid_through
        referral_checkout.renewal_state = "pending" if authorization.get("reusable") is True and referral_checkout.authorization_code and referral_checkout.customer_id and subscription.paystack_customer_code else "attention"
    commission = await record_first_payment(db, user, reference, expected_amount, subscription.id, paid_at, commission_base_kobo=original_amount)
    await db.commit()
    if commission:
        await publish_realtime_event(commission.referrer_user_id, "referrals.updated")
    await publish_realtime_event(user.id, "billing.updated")
    if plan == "pro":
        try:
            from .tasks import sync_analytics

            sync_analytics.delay(user.id, True)
        except CeleryError:
            pass
    return subscription


async def pending_payment_checkout(db: AsyncSession, user: User) -> BankTransferCheckout | None:
    return await db.scalar(
        select(BankTransferCheckout)
        .where(BankTransferCheckout.user_id == user.id, BankTransferCheckout.closed_at.is_(None))
        .order_by(BankTransferCheckout.created_at.desc())
        .limit(1)
    )


async def card_cancellation_is_pending(db: AsyncSession, user: User) -> bool:
    return await db.scalar(select(Subscription.id).where(
        Subscription.user_id == user.id,
        Subscription.payment_method == "card",
        Subscription.renewal_cancel_requested_at.is_not(None),
        Subscription.renewal_cancel_confirmed_at.is_(None),
    ).limit(1)) is not None


def checkout_response(checkout: BankTransferCheckout) -> dict:
    return {"authorization_url": checkout.authorization_url, "reference": checkout.reference}


async def find_payment_transaction(reference: str) -> dict | None:
    try:
        data = await PaystackClient().verify_transaction(reference)
    except PaystackError as exc:
        # Paystack may return 400 for an uninitialized transaction.
        if exc.status_code == 404 or (
            exc.status_code == 400 and str(exc).casefold().rstrip(".") == "transaction reference not found"
        ):
            return None
        raise
    if data.get("reference") != reference:
        raise PaystackError("Paystack returned a different payment reference")
    return data


async def reconcile_checkout(db: AsyncSession, user: User, checkout: BankTransferCheckout) -> bool:
    """Return true if the checkout can safely be replaced."""
    data = await find_payment_transaction(checkout.reference)
    if data is None:
        return False
    if data.get("status") == "success":
        await activate_transaction(db, user, data)
        raise HTTPException(409, detail={"code": "payment_already_completed", "message": "Your payment is confirmed. Open Billing to see your access."})
    # We only return a link after storing it. A checkout with no stored link
    # has no customer holding payment instructions from Reverb.
    if data.get("status") in TERMINAL_CHECKOUT_STATUSES or not checkout.authorization_url:
        checkout.closed_at = utcnow()
        return True
    return False


async def initialize_payment_checkout(
    db: AsyncSession, user: User, payload: CheckoutIn, checkout: BankTransferCheckout | None, offer: dict | None,
) -> dict:
    plan = payload.plan
    method = payload.payment_method
    if checkout is not None:
        if (checkout.plan, checkout.payment_method) != (plan, method):
            raise HTTPException(409, detail={"code": "checkout_in_progress", "message": "Finish or check the status of your open checkout before starting another payment."})
        if checkout.authorization_url:
            return checkout_response(checkout)
    if method == "bank_transfer":
        now = utcnow()
        recurring = await db.scalar(select(Subscription.id).where(
            Subscription.user_id == user.id,
            Subscription.payment_method == "card",
            Subscription.status.in_(["active", "grace"]),
            Subscription.cancel_at_period_end.is_(False),
            or_(Subscription.paid_through.is_(None), Subscription.paid_through > now, Subscription.grace_until > now),
        ).limit(1))
        if recurring:
            raise HTTPException(409, detail={"code": "card_renewal_active", "message": "Turn off automatic card renewal in Billing before switching to bank transfer."})
        if offer and offer["checkout_plan"]:
            raise HTTPException(409, detail={"code": "referral_checkout_in_progress", "message": "Resume your open discounted card checkout to avoid a duplicate payment."})
    if checkout is None:
        prefix = BANK_TRANSFER_PREFIX if method == "bank_transfer" else CARD_CHECKOUT_PREFIX
        checkout = BankTransferCheckout(
            reference=f"{prefix}{uuid.uuid4().hex}", user_id=user.id, plan=plan, payment_method=method,
            amount_kobo=offer["first_payment_amounts"][plan] if offer else PLAN_AMOUNTS[plan], original_amount_kobo=PLAN_AMOUNTS[plan],
        )
        db.add(checkout)
        # Keep the reference recoverable if Paystack accepts the request and
        # the caller never receives the checkout URL.
        await db.commit()
        await lock_billing_user(db, user.id)
        await db.refresh(checkout)
        if checkout.closed_at:
            raise HTTPException(409, detail={"code": "checkout_closed", "message": "This checkout has closed. Refresh Billing to check your payment."})
        if checkout.authorization_url:
            return checkout_response(checkout)
        if await reconcile_checkout(db, user, checkout):
            await db.commit()
            raise HTTPException(409, detail={"code": "checkout_closed", "message": "This checkout has closed. Open a new checkout to pay."})
    try:
        client = PaystackClient()
        if method == "bank_transfer":
            data = await client.initialize_bank_transfer(
                email=user.email, plan=plan, user_id=user.id, amount_kobo=checkout.amount_kobo, reference=checkout.reference,
            )
        else:
            data = await client.initialize_checkout(
                email=user.email, plan=plan, user_id=user.id, plan_code=_plan_code(plan), reference=checkout.reference,
            )
    except PaystackError as exc:
        # Release a rejected checkout only when Paystack confirms it never
        # created a transaction. Leave ambiguous responses recoverable.
        if exc.status_code in {400, 401, 403, 404, 422}:
            try:
                transaction = await find_payment_transaction(checkout.reference)
            except PaystackError:
                pass
            else:
                if transaction is None:
                    checkout.closed_at = utcnow()
                    await db.commit()
        raise
    if data.get("reference") != checkout.reference or not data.get("authorization_url"):
        raise PaystackError("Paystack did not confirm your checkout")
    checkout.authorization_url = data["authorization_url"]
    await db.commit()
    return checkout_response(checkout)


@router.get("/billing/plans")
async def plans():
    return {
        "currency": "NGN",
        "plans": [
            {"id": "basic", "name": "Basic", "amount_kobo": PLAN_AMOUNTS["basic"], "interval": "monthly", "capabilities": ["publish", "schedule", "history", "accounts"]},
            {"id": "pro", "name": "Pro", "amount_kobo": PLAN_AMOUNTS["pro"], "interval": "monthly", "capabilities": ["publish", "schedule", "history", "accounts", "analytics", "ai_creation"]},
        ],
    }


@router.get("/billing/me")
async def billing_me(user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    payload = (await resolve_billing_access(db, user)).payload()
    payload["referral_discount"] = await referral_offer(db, user)
    payload["renewal_cancellation_pending"] = await card_cancellation_is_pending(db, user)
    checkout = await db.get(ReferralCheckout, user.id)
    payload["renewal_setup_status"] = checkout.renewal_state if checkout and checkout.paid_at else None
    pending = await pending_payment_checkout(db, user)
    for field, method in (("pending_bank_transfer", "bank_transfer"), ("pending_card_checkout", "card")):
        payload[field] = {
            **checkout_response(pending), "plan": pending.plan, "amount_kobo": pending.amount_kobo,
        } if pending and pending.payment_method == method else None
    return payload


@router.post("/billing/checkout")
async def checkout(payload: CheckoutIn, user: User = Depends(require_verified_user), db: AsyncSession = Depends(get_db)):
    user = await lock_billing_user(db, user.id)
    try:
        pending = await pending_payment_checkout(db, user)
        if pending and await reconcile_checkout(db, user, pending):
            pending = None
        if pending is None and await card_cancellation_is_pending(db, user):
            raise HTTPException(409, detail={"code": "card_renewal_cancellation_pending", "message": "Paystack is still confirming cancellation of automatic card renewal."})
        offer = await referral_offer(db, user)
        if pending is None and payload.payment_method == "card" and offer:
            return await initialize_referral_checkout(db, user, payload.plan, _plan_code(payload.plan))
        if payload.payment_method == "card":
            _plan_code(payload.plan)
        return await initialize_payment_checkout(db, user, payload, pending, offer if payload.payment_method == "bank_transfer" else None)
    except PaystackError as exc:
        raise HTTPException(status_code=exc.status_code, detail={"code": "checkout_failed", "message": str(exc)}) from exc


@router.post("/billing/verify")
async def verify_payment(payload: VerifyIn, user: User = Depends(require_verified_user), db: AsyncSession = Depends(get_db)):
    try:
        data = await PaystackClient().verify_transaction(payload.reference)
    except PaystackError as exc:
        raise HTTPException(status_code=exc.status_code, detail={"code": "payment_verification_failed", "message": str(exc)}) from exc
    if data.get("reference") != payload.reference:
        raise HTTPException(502, detail={"code": "payment_verification_failed", "message": "Paystack returned a different payment reference"})
    if payload.reference.startswith(MANAGED_CHECKOUT_PREFIXES):
        user = await lock_billing_user(db, user.id)
        transfer = await db.get(BankTransferCheckout, payload.reference)
        if not transfer or transfer.user_id != user.id:
            raise HTTPException(403, detail={"code": "payment_owner_mismatch", "message": "This payment belongs to another account"})
        if data.get("status") in TERMINAL_CHECKOUT_STATUSES and transfer.closed_at is None:
            transfer.closed_at = utcnow()
            await db.commit()
        if data.get("status") not in TERMINAL_CHECKOUT_STATUSES | {"success"}:
            raise HTTPException(409, detail={
                "code": "payment_pending",
                "message": "We’re waiting for Paystack to confirm your payment. Check again in a moment.",
            })
    await activate_transaction(db, user, data)
    return (await resolve_billing_access(db, user)).payload()


@router.post("/billing/cancel")
async def cancel_subscription(user: User = Depends(require_verified_user), db: AsyncSession = Depends(get_db)):
    await lock_billing_user(db, user.id)
    subscription = await db.scalar(
        select(Subscription).where(Subscription.user_id == user.id, Subscription.status.in_(["active", "grace"])).order_by(Subscription.created_at.desc())
    )
    if not subscription:
        raise HTTPException(status_code=404, detail={"code": "subscription_not_found", "message": "No active subscription found"})
    if subscription.payment_method == "bank_transfer":
        return (await resolve_billing_access(db, user)).payload()
    request_card_cancellation(subscription)
    await db.commit()
    await lock_billing_user(db, user.id)
    await db.refresh(subscription)
    try:
        await reconcile_card_cancellation(db, subscription)
    except PaystackError:
        # The persisted request is retried once Paystack is reachable or
        # supplies the subscription credentials.
        pass
    await db.commit()
    await publish_realtime_event(user.id, "billing.updated")
    return (await resolve_billing_access(db, user)).payload()


@router.post("/billing/manage")
async def manage_payment(user: User = Depends(require_verified_user), db: AsyncSession = Depends(get_db)):
    subscription = await db.scalar(
        select(Subscription)
        .where(
            Subscription.user_id == user.id,
            or_(Subscription.payment_method == "bank_transfer", Subscription.paystack_subscription_code.is_not(None)),
        )
        .order_by(Subscription.created_at.desc())
        .limit(1)
    )
    if not subscription or subscription.payment_method != "card" or not subscription.paystack_subscription_code:
        raise HTTPException(status_code=404, detail={"code": "subscription_not_found", "message": "No subscription found"})
    try:
        data = await PaystackClient().manage_link(subscription.paystack_subscription_code)
    except PaystackError as exc:
        raise HTTPException(status_code=exc.status_code, detail={"code": "billing_management_failed", "message": str(exc)}) from exc
    return {"url": data.get("link") or data.get("url")}


@router.post("/webhooks/paystack")
async def paystack_webhook(
    request: Request,
    signature: str | None = Header(default=None, alias="x-paystack-signature"),
    db: AsyncSession = Depends(get_db),
):
    body = await request.body()
    secret = get_settings().paystack_secret_key
    expected = hmac.new(secret.encode(), body, hashlib.sha512).hexdigest() if secret else ""
    if not signature or not expected or not hmac.compare_digest(signature, expected):
        raise HTTPException(status_code=401, detail={"code": "invalid_webhook_signature", "message": "Invalid webhook signature"})
    try:
        payload = await request.json()
    except ValueError as exc:
        raise HTTPException(status_code=400, detail={"code": "invalid_webhook_payload", "message": "Webhook body must be JSON"}) from exc
    event_id = hashlib.sha256(body).hexdigest()
    if not await db.scalar(select(BillingEvent.id).where(BillingEvent.provider_event_id == event_id)):
        event = BillingEvent(id=str(__import__("uuid").uuid4()), provider_event_id=event_id, event_type=str(payload.get("event") or "unknown"), payload=payload)
        db.add(event)
        await db.commit()
        try:
            from .tasks import process_billing_event
            process_billing_event.delay(event.id)
        except CeleryError:
            pass
    return {"message": "Accepted"}


async def apply_billing_event(db: AsyncSession, event: BillingEvent) -> None:
    if event.processed_at:
        return
    payload = event.payload or {}
    name = str(payload.get("event") or event.event_type)
    data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
    if name in {"refund.processed", "charge.dispute.create", "charge.dispute.resolve"}:
        transaction = data.get("transaction") if isinstance(data.get("transaction"), dict) else {}
        reference = str(data.get("transaction_reference") or data.get("reference") or transaction.get("reference") or "")
        transaction_id = transaction.get("id") or (data.get("transaction") if isinstance(data.get("transaction"), int) else None)
        if not reference and transaction_id:
            reference = str((await PaystackClient().fetch_transaction(int(transaction_id))).get("reference") or "")
        if not reference:
            raise ValueError("Paystack reversal event has no transaction reference")
        checkout = await db.get(BankTransferCheckout, reference) if reference.startswith(BANK_TRANSFER_PREFIX) else None
        # Serialize against activation before changing the affiliate ledger. A
        # concurrent success must see the reversal or have its credit reversed.
        owner = await lock_billing_user(db, checkout.user_id) if checkout else None
        amount = None
        if name == "refund.processed":
            amount = data.get("amount")
        elif name == "charge.dispute.resolve" and data.get("resolution") in {"merchant-accepted", "merchant_accepted"}:
            amount = data.get("refund_amount")
        if isinstance(amount, str) and amount.isascii() and amount.isdecimal():
            amount = int(amount)
        reverses_commission = name != "charge.dispute.resolve" or type(amount) is int and amount > 0
        referrer_id = await reverse_commission(db, reference, name) if reverses_commission else None
        owner_id = await apply_bank_transfer_reversal(
            db, reference, reason=name, amount_kobo=amount if type(amount) is int else None,
        ) if amount is not None else None
        if owner and owner_id:
            # Even when the refund event arrived first, Paystack confirms this
            # was a paid transaction. The discount cannot be used again.
            await record_first_payment(db, owner, reference, checkout.amount_kobo)
        event.processed_at = utcnow()
        await db.commit()
        if referrer_id:
            await publish_realtime_event(referrer_id, "referrals.updated")
        if owner_id:
            await publish_realtime_event(owner_id, "billing.updated")
        return
    if name in {"transfer.success", "transfer.failed", "transfer.reversed"}:
        creator_id = await apply_transfer_event(db, data, name)
        event.processed_at = utcnow()
        await db.commit()
        if creator_id:
            await publish_realtime_event(creator_id, "referrals.updated")
        return
    reference = str(data.get("reference") or "")
    if reference.startswith(MANAGED_CHECKOUT_PREFIXES) or data.get("channel") == "bank_transfer":
        if name == "charge.success" and reference.startswith(MANAGED_CHECKOUT_PREFIXES):
            checkout = await db.get(BankTransferCheckout, reference)
            owner = await db.get(User, checkout.user_id) if checkout else None
            if owner and not checkout.reversed_at:
                await activate_transaction(db, owner, data)
        event.processed_at = utcnow()
        await db.commit()
        return
    if name == "charge.success" and reference:
        referral_checkout = await db.scalar(select(ReferralCheckout).where(ReferralCheckout.reference == reference))
        if referral_checkout:
            referred_user = await db.get(User, referral_checkout.user_id)
            if not referred_user:
                raise ValueError("Referral payment owner was not found")
            await activate_transaction(db, referred_user, data)
            event.processed_at = utcnow()
            await db.commit()
            return
    customer = data.get("customer") if isinstance(data.get("customer"), dict) else {}
    email = str(customer.get("email") or data.get("email") or "").casefold()
    user = await db.scalar(select(User).where(User.email == email)) if email else None
    if user:
        user = await lock_billing_user(db, user.id)
    code = str(data.get("subscription_code") or "")
    metadata = data.get("metadata") if isinstance(data.get("metadata"), dict) else {}
    plan_data = data.get("plan") if isinstance(data.get("plan"), dict) else {}
    nested_subscription = data.get("subscription") if isinstance(data.get("subscription"), dict) else {}
    code = code or str(nested_subscription.get("subscription_code") or "")
    nested_plan = nested_subscription.get("plan") if isinstance(nested_subscription.get("plan"), dict) else {}
    plan_code = str(plan_data.get("plan_code") or nested_plan.get("plan_code") or "")
    settings = get_settings()
    event_plan = metadata.get("reverb_plan")
    if event_plan not in PLAN_AMOUNTS:
        event_plan = (
            "basic"
            if plan_code == settings.paystack_basic_plan_code
            else "pro"
            if plan_code == settings.paystack_pro_plan_code
            else None
        )
    payment_matches_plan = name != "charge.success" or bool(
        event_plan in PLAN_AMOUNTS
        and int(data.get("amount") or 0) == PLAN_AMOUNTS[event_plan]
        and str(data.get("currency") or "NGN").upper() == "NGN"
    )
    subscription = None
    if reference:
        subscription = await db.scalar(select(Subscription).where(
            Subscription.reference == reference, Subscription.payment_method == "card",
        ))
    if code:
        subscription = subscription or await db.scalar(
            select(Subscription).where(Subscription.paystack_subscription_code == code)
        )
    # Recurring events may omit a transaction reference. A new successful
    # checkout must not fall back to the old subscription during a plan change.
    if not subscription and user and not code and not reference and name not in {"charge.success", "subscription.create"}:
        subscription = await db.scalar(
            select(Subscription).where(Subscription.user_id == user.id, Subscription.payment_method == "card")
            .order_by(Subscription.created_at.desc()).limit(1)
        )
    if not subscription and user and name == "subscription.create" and event_plan in PLAN_AMOUNTS:
        pending = await pending_payment_checkout(db, user)
        if pending and pending.payment_method == "card" and pending.plan == event_plan:
            pending.paystack_subscription_code = code or pending.paystack_subscription_code
            pending.paystack_email_token = str(data.get("email_token") or "") or pending.paystack_email_token
            pending.next_payment_date = _parse_time(data.get("next_payment_date")) or pending.next_payment_date
            event.processed_at = utcnow()
            await db.commit()
            return
        subscription = await db.scalar(
            select(Subscription)
            .where(
                Subscription.user_id == user.id,
                Subscription.plan == event_plan,
                Subscription.payment_method == "card",
                Subscription.paystack_subscription_code.is_(None),
            )
            .order_by(Subscription.created_at.desc())
            .limit(1)
        )
    if not subscription and user and name == "charge.success" and payment_matches_plan:
        current = await db.scalar(
            select(Subscription).where(Subscription.user_id == user.id, Subscription.status.in_(["active", "grace", "cancelled"]))
            .order_by(Subscription.created_at.desc()).limit(1)
        )
        if current and current.payment_method == "bank_transfer":
            await activate_transaction(db, user, data, requested_plan=event_plan)
            event.processed_at = utcnow()
            await db.commit()
            return
    previous_to_disable: Subscription | None = None
    if not subscription and user and payment_matches_plan and name in {
        "subscription.create",
        "charge.success",
        "invoice.update",
        "invoice.payment_failed",
        "charge.failed",
    }:
        plan = event_plan
        if plan in PLAN_AMOUNTS:
            previous_to_disable = await db.scalar(
                select(Subscription)
                .where(Subscription.user_id == user.id, Subscription.status.in_(["active", "grace"]))
                .order_by(Subscription.created_at.desc())
            )
            subscription = Subscription(
                user_id=user.id,
                plan=plan,
                status="pending",
                reference=reference or None,
                paystack_customer_code=str(customer.get("customer_code") or "") or None,
                paystack_subscription_code=code or str(nested_subscription.get("subscription_code") or "") or None,
                paystack_email_token=str(data.get("email_token") or nested_subscription.get("email_token") or "") or None,
                amount_kobo=PLAN_AMOUNTS[plan],
                currency="NGN",
            )
            db.add(subscription)
    if subscription:
        previous_code = subscription.paystack_subscription_code
        subscription.paystack_subscription_code = code or subscription.paystack_subscription_code
        subscription.paystack_email_token = str(data.get("email_token") or "") or subscription.paystack_email_token
        subscription.paystack_customer_code = str(customer.get("customer_code") or "") or subscription.paystack_customer_code
        next_payment = _parse_time(data.get("next_payment_date") or nested_subscription.get("next_payment_date"))
        if (
            payment_matches_plan
            and name in {"subscription.create", "charge.success", "invoice.update"}
            and data.get("status") in {None, "success", "active"}
        ):
            if subscription.status != "replaced":
                subscription.status = "active"
            subscription.grace_until = None
            paid_at = _parse_time(data.get("paid_at") or data.get("paidAt"))
            # charge.success can omit next_payment_date. Derive the period
            # from that payment's timestamp, never from notification time:
            # duplicates and older events must not add or remove access.
            period_end = next_payment or (next_month(paid_at) if name == "charge.success" and paid_at else None)
            current_end = _parse_time(subscription.paid_through)
            subscription.paid_through = max(current_end, period_end) if current_end and period_end else period_end or current_end or utcnow() + timedelta(days=31)
            if previous_to_disable:
                previous_to_disable.status = "replaced"
                previous_to_disable.cancel_at_period_end = True
        elif name in {"invoice.payment_failed", "charge.failed"}:
            subscription.status = "grace"
            subscription.grace_until = utcnow() + timedelta(days=3)
            if user:
                try:
                    await send_payment_attention_email(
                        user.email, user.name, subscription.grace_until.isoformat()
                    )
                except Exception:
                    pass
        elif name in {"subscription.disable", "subscription.not_renew"}:
            confirm_card_cancellation(subscription)
        if subscription.renewal_cancel_requested_at and name not in {"subscription.disable", "subscription.not_renew"}:
            if code and code != previous_code:
                subscription.renewal_cancel_confirmed_at = None
            await reconcile_card_cancellation(db, subscription)
        referral_checkout = await db.get(ReferralCheckout, subscription.user_id)
        if referral_checkout and referral_checkout.subscription_id == subscription.id and subscription.paystack_subscription_code and subscription.paystack_email_token:
            # The webhook may reach us before the create-subscription response.
            # Keep cancellation intent; the recovery job will disable this code.
            if not subscription.cancel_at_period_end:
                referral_checkout.renewal_state = "complete"
                referral_checkout.authorization_code = None
    commission = None
    if name == "charge.success" and user and reference and subscription and subscription.plan in PLAN_AMOUNTS:
        if int(data.get("amount") or 0) == PLAN_AMOUNTS[subscription.plan] and str(data.get("currency") or "NGN").upper() == "NGN":
            metadata_user = str(metadata.get("reverb_user_id") or "")
            if not metadata_user or metadata_user == user.id:
                await db.flush()
                commission = await record_first_payment(db, user, reference, int(data["amount"]), subscription.id, _parse_time(data.get("paid_at") or data.get("paidAt")))
    event.processed_at = utcnow()
    await db.commit()
    if commission:
        await publish_realtime_event(commission.referrer_user_id, "referrals.updated")
    if subscription:
        await publish_realtime_event(subscription.user_id, "billing.updated")
        if subscription.status == "active" and subscription.plan == "pro":
            try:
                from .tasks import sync_analytics

                sync_analytics.delay(subscription.user_id, True)
            except CeleryError:
                pass
    if previous_to_disable and previous_to_disable.paystack_subscription_code and previous_to_disable.paystack_email_token:
        try:
            await PaystackClient().disable_subscription(
                previous_to_disable.paystack_subscription_code,
                previous_to_disable.paystack_email_token,
            )
        except PaystackError:
            pass
