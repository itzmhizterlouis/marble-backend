import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select
from test_referral_discount import account, configure

from app.billing import apply_billing_event
from app.card_renewal import reconcile_card_cancellation, request_card_cancellation
from app.database import SessionLocal
from app.models import BillingEvent, ReferralCheckout, Subscription
from app.paystack import PaystackClient, PaystackError
from app.referral_billing import setup_referral_renewal
from app.tasks import _process_pending_billing_events


def card_subscription(user_id, **values):
    return Subscription(
        user_id=user_id, plan="basic", status="active", payment_method="card",
        amount_kobo=1_000_000, paid_through=datetime.now(UTC) + timedelta(days=25), **values,
    )


def test_unknown_card_credentials_keep_cancellation_pending(client, monkeypatch):
    configure(monkeypatch)
    user, _ = account(client, "renewal-unknown@example.com")

    async def run():
        async with SessionLocal() as db:
            subscription = card_subscription(user.id)
            db.add(subscription)
            await db.flush()
            request_card_cancellation(subscription)
            await db.commit()
            assert await reconcile_card_cancellation(db, subscription) is False
            await db.commit()
            await db.refresh(subscription)
            assert subscription.renewal_cancel_requested_at is not None
            assert subscription.renewal_cancel_confirmed_at is None
            assert not subscription.cancel_at_period_end
            assert subscription.cancelled_at is None

    asyncio.run(run())


def test_cancel_route_does_not_unlock_transfer_before_provider_confirmation(client, monkeypatch):
    configure(monkeypatch)
    user, headers = account(client, "renewal-route-pending@example.com")

    async def save():
        async with SessionLocal() as db:
            db.add(card_subscription(user.id))
            await db.commit()

    asyncio.run(save())
    response = client.post("/v1/billing/cancel", headers=headers)
    assert response.status_code == 200, response.text
    assert response.json()["cancel_at_period_end"] is False
    blocked = client.post("/v1/billing/checkout", headers=headers, json={
        "plan": "basic", "payment_method": "bank_transfer",
    })
    assert blocked.status_code == 409, blocked.text


def test_late_subscription_create_disables_the_requested_card_subscription(client, monkeypatch):
    configure(monkeypatch)
    user, _ = account(client, "renewal-late-webhook@example.com")
    disabled = []

    async def disable(self, code, token):
        disabled.append((code, token))
        return {}

    monkeypatch.setattr(PaystackClient, "disable_subscription", disable)

    async def run():
        async with SessionLocal() as db:
            subscription = card_subscription(user.id, reference="late-renewal-reference")
            request_card_cancellation(subscription)
            db.add(subscription)
            await db.commit()
            event = BillingEvent(provider_event_id="late-create-renewal", event_type="subscription.create", payload={
                "event": "subscription.create", "data": {
                    "customer": {"email": user.email}, "plan": {"plan_code": "PLN_basic"},
                    "subscription_code": "SUB_late_renewal", "email_token": "late-token", "status": "active",
                },
            })
            db.add(event)
            await db.commit()
            await apply_billing_event(db, event)
            await db.refresh(subscription)
            assert subscription.cancel_at_period_end
            assert subscription.renewal_cancel_confirmed_at is not None
            assert event.processed_at is not None
            assert disabled == [("SUB_late_renewal", "late-token")]

    asyncio.run(run())


def test_provider_failure_preserves_intent_for_periodic_reconciliation(client, monkeypatch):
    configure(monkeypatch)
    user, _ = account(client, "renewal-periodic@example.com")
    attempts = []

    async def provider(self, method, path, **kwargs):
        if method == "POST":
            attempts.append(kwargs["json"]["code"])
            if len(attempts) == 1:
                raise PaystackError("Temporary failure", 503)
            return {}
        return {"subscription_code": "SUB_periodic", "status": "active"}

    monkeypatch.setattr(PaystackClient, "_request", provider)

    async def run():
        async with SessionLocal() as db:
            subscription = card_subscription(
                user.id, paystack_subscription_code="SUB_periodic", paystack_email_token="token",
            )
            db.add(subscription)
            request_card_cancellation(subscription)
            await db.commit()
            with pytest.raises(PaystackError, match="Temporary failure"):
                await reconcile_card_cancellation(db, subscription)
            await db.rollback()
        await _process_pending_billing_events()
        async with SessionLocal() as db:
            subscription = await db.scalar(select(Subscription).where(Subscription.user_id == user.id))
            assert subscription.renewal_cancel_confirmed_at is not None
            assert subscription.cancel_at_period_end
        assert attempts.count("SUB_periodic") == 2

    asyncio.run(run())


@pytest.mark.parametrize("status,confirmed", [("non-renewing", True), ("active", False)])
def test_lost_disable_response_requires_matching_provider_confirmation(client, monkeypatch, status, confirmed):
    configure(monkeypatch)
    user, _ = account(client, f"renewal-lost-disable-{status}@example.com")

    async def provider(self, method, path, **kwargs):
        if method == "POST":
            raise PaystackError("Response lost", 503)
        return {"subscription_code": "SUB_disable_response", "status": status}

    monkeypatch.setattr(PaystackClient, "_request", provider)

    async def run():
        async with SessionLocal() as db:
            subscription = card_subscription(
                user.id, paystack_subscription_code="SUB_disable_response", paystack_email_token="token",
            )
            db.add(subscription)
            request_card_cancellation(subscription)
            await db.commit()
            if confirmed:
                assert await reconcile_card_cancellation(db, subscription)
                assert subscription.renewal_cancel_confirmed_at
            else:
                with pytest.raises(PaystackError, match="Response lost"):
                    await reconcile_card_cancellation(db, subscription)
                assert subscription.renewal_cancel_confirmed_at is None

    asyncio.run(run())


@pytest.mark.parametrize("state", ["pending", "uncertain"])
def test_referral_cancellation_preserves_worker_recovery(client, monkeypatch, state):
    configure(monkeypatch)
    user, _ = account(client, f"renewal-referral-{state}@example.com")
    disabled = []

    async def listed(self, customer):
        return [{
            "subscription_code": "SUB_referral_recovered", "email_token": "token",
            "plan": {"plan_code": "PLN_basic"}, "authorization": {"authorization_code": "AUTH_referral"},
            "start": str(int(start.timestamp())),
        }]

    async def disable(self, code, token):
        disabled.append(code)
        return {}

    monkeypatch.setattr(PaystackClient, "list_subscriptions", listed)
    monkeypatch.setattr(PaystackClient, "disable_subscription", disable)
    start = datetime.now(UTC) + timedelta(days=25)

    async def run():
        async with SessionLocal() as db:
            subscription = card_subscription(user.id, paystack_customer_code="CUS_referral")
            db.add(subscription)
            await db.flush()
            checkout = ReferralCheckout(
                user_id=user.id, reference=f"referral-cancel-{state}", plan="basic",
                original_amount_kobo=1_000_000, amount_kobo=800_000, paid_at=datetime.now(UTC),
                subscription_id=subscription.id, renewal_state=state, customer_id="123",
                authorization_code="AUTH_referral", renewal_start_at=start,
                renewal_attempted_at=datetime.now(UTC) if state == "uncertain" else None,
            )
            db.add(checkout)
            request_card_cancellation(subscription)
            await db.commit()
            assert await reconcile_card_cancellation(db, subscription) is (state == "pending")
            assert subscription.cancel_at_period_end
            await db.commit()
            await setup_referral_renewal(db, user.id)
            await db.refresh(subscription)
            await db.refresh(checkout)
            assert subscription.renewal_cancel_confirmed_at is not None
            assert checkout.renewal_state == "cancelled"
            assert disabled == ([] if state == "pending" else ["SUB_referral_recovered"])

    asyncio.run(run())
