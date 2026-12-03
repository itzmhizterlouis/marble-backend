import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select
from test_referral_discount import account, configure

from app.billing import apply_billing_event
from app.config import get_settings
from app.database import SessionLocal
from app.models import AffiliateCommission, BillingEvent, Subscription
from app.paystack import PaystackClient, PaystackError


@pytest.fixture
def transfer_provider(monkeypatch):
    configure(monkeypatch)
    monkeypatch.setattr(get_settings(), "billing_enforcement_enabled", True)
    payments, requests = {}, []

    async def provider(self, method, path, **kwargs):
        if method == "POST" and path == "/transaction/initialize":
            body = kwargs["json"]
            requests.append(body)
            return {"reference": body.get("reference", "existing-card-ref"),
                    "authorization_url": "https://checkout.paystack.com/test"}
        if method == "GET" and path.startswith("/transaction/verify/"):
            reference = path.rsplit("/", 1)[-1]
            if reference not in payments:
                raise PaystackError("Transaction reference not found.", 400)
            return payments[reference]
        pytest.fail(f"Unexpected Paystack request: {method} {path}")

    monkeypatch.setattr(PaystackClient, "_request", provider)
    return payments, requests


def start_transfer(client, headers, plan="basic"):
    return client.post("/v1/billing/checkout", headers=headers, json={"plan": plan, "payment_method": "bank_transfer"})


def read_payment(reference, user, paid_at, amount=1_000_000):
    return {"reference": reference, "status": "success", "amount": amount, "currency": "NGN",
            "channel": "bank_transfer", "paid_at": paid_at.isoformat(), "customer": {"email": user.email}}


def apply_event(event_name, data, event_id):
    async def apply():
        async with SessionLocal() as db:
            event = BillingEvent(provider_event_id=event_id, event_type=event_name,
                                 payload={"event": event_name, "data": data})
            db.add(event)
            await db.commit()
            await apply_billing_event(db, event)
    asyncio.run(apply())


def test_transfer_checkout_resumes_a_one_time_quote(client, transfer_provider):
    _, requests = transfer_provider
    _, headers = account(client, "transfer-quote@example.com")
    opened = start_transfer(client, headers)
    assert opened.status_code == 200, opened.text
    assert start_transfer(client, headers).json() == opened.json()
    assert len(requests) == 1
    assert requests[0]["channels"] == ["bank_transfer"]
    assert requests[0]["amount"] == 1_000_000
    assert "plan" not in requests[0]
    assert client.post("/v1/billing/checkout", headers=headers, json={"plan": "basic"}).status_code == 409


@pytest.mark.parametrize("webhook_first", [True, False])
def test_verified_transfer_grants_one_month_once_and_renews_from_paid_through(client, transfer_provider, webhook_first):
    payments, _ = transfer_provider
    user, headers = account(client, f"transfer-renewal-{webhook_first}@example.com")
    first = start_transfer(client, headers).json()["reference"]
    now = datetime.now(UTC)
    paid = now.replace(day=1, microsecond=0)
    if now.day <= 2:
        paid -= timedelta(days=5)
    payments[first] = read_payment(first, user, paid)
    if webhook_first:
        apply_event("charge.success", payments[first], f"transfer-before-{webhook_first}")
    first_result = client.post("/v1/billing/verify", headers=headers, json={"reference": first})
    assert first_result.status_code == 200, first_result.text
    assert first_result.json()["payment_method"] == "bank_transfer"
    first_end = datetime.fromisoformat(first_result.json()["access_until"])
    assert first_end == (paid + timedelta(days=32)).replace(day=paid.day)
    if not webhook_first:
        apply_event("charge.success", payments[first], f"transfer-after-{webhook_first}")
    assert client.get("/v1/billing/me", headers=headers).json()["access_until"] == first_result.json()["access_until"]
    second = start_transfer(client, headers).json()["reference"]
    assert first != second
    payments[second] = read_payment(second, user, paid + timedelta(days=1))
    result = client.post("/v1/billing/verify", headers=headers, json={"reference": second})
    assert result.status_code == 200, result.text
    assert datetime.fromisoformat(result.json()["access_until"]) == (first_end + timedelta(days=32)).replace(day=paid.day)
    assert client.post("/v1/billing/manage", headers=headers).status_code == 404
    apply_event("invoice.payment_failed", {"customer": {"email": user.email}}, f"late-card-event-{webhook_first}")
    assert client.get("/v1/billing/me", headers=headers).json()["tier"] == "basic"


def test_transfer_rejects_pending_wrong_amount_wrong_channel_and_wrong_owner(client, transfer_provider):
    payments, _ = transfer_provider
    user, headers = account(client, "transfer-checked@example.com")
    _, other_headers = account(client, "transfer-other@example.com")
    reference = start_transfer(client, headers).json()["reference"]
    verified = read_payment(reference, user, datetime.now(UTC))
    for change, status in [({"status": "pending"}, 409), ({"amount": 10}, 400),
                           ({"channel": "card"}, 400), ({"currency": "USD"}, 400)]:
        payments[reference] = {**verified, **change}
        assert client.post("/v1/billing/verify", headers=headers, json={"reference": reference}).status_code == status
    payments[reference] = verified
    assert client.post("/v1/billing/verify", headers=other_headers, json={"reference": reference}).status_code == 403
    assert client.get("/v1/billing/me", headers=headers).json()["tier"] == "expired"


def test_discounted_transfer_preserves_referral_commission(client, transfer_provider):
    payments, requests = transfer_provider
    referrer, _ = account(client, "transfer-referrer@example.com")
    user, headers = account(client, "transfer-discount@example.com", referrer.referral_code)
    reference = start_transfer(client, headers, "pro").json()["reference"]
    assert requests[-1]["amount"] == 1_600_000
    payments[reference] = read_payment(reference, user, datetime.now(UTC), 1_600_000)
    apply_event("charge.success", payments[reference], "transfer-referral-success")
    access = client.get("/v1/billing/me", headers=headers).json()
    assert access["tier"] == "pro" and access["referral_discount"] is None
    assert access["renewal_setup_status"] is None
    async def verify_commission():
        async with SessionLocal() as db:
            commission = await db.scalar(select(AffiliateCommission).where(AffiliateCommission.referred_user_id == user.id))
            subscription = await db.scalar(select(Subscription).where(Subscription.reference == reference))
            assert commission.amount_kobo == 400_000 and commission.payment_amount_kobo == 1_600_000
            assert subscription.paystack_subscription_code is None
    asyncio.run(verify_commission())


def test_terminal_transfer_allows_a_new_checkout(client, transfer_provider):
    payments, requests = transfer_provider
    _, headers = account(client, "transfer-expired-checkout@example.com")
    reference = start_transfer(client, headers).json()["reference"]
    payments[reference] = {"reference": reference, "status": "abandoned"}
    assert start_transfer(client, headers, "pro").status_code == 200
    assert len(requests) == 2 and requests[-1]["reference"] != reference


def test_rejected_transfer_initialization_leaves_card_checkout_available(client, transfer_provider, monkeypatch):
    provider = PaystackClient._request

    async def unavailable_transfer(self, method, path, **kwargs):
        if method == "POST" and kwargs["json"].get("channels") == ["bank_transfer"]:
            raise PaystackError("Transfer is unavailable for this integration.", 400)
        return await provider(self, method, path, **kwargs)

    monkeypatch.setattr(PaystackClient, "_request", unavailable_transfer)
    _, headers = account(client, "transfer-channel-unavailable@example.com")
    assert start_transfer(client, headers).status_code == 400
    assert client.get("/v1/billing/me", headers=headers).json()["pending_bank_transfer"] is None
    assert client.post("/v1/billing/checkout", headers=headers, json={"plan": "basic"}).status_code == 200


def test_card_renewal_must_be_stopped_before_prepaying_by_transfer(client, transfer_provider, monkeypatch):
    payments, requests = transfer_provider
    user, headers = account(client, "transfer-switch-from-card@example.com")
    card = client.post("/v1/billing/checkout", headers=headers, json={"plan": "basic"})
    assert card.status_code == 200, card.text
    assert requests[-1]["channels"] == ["card"]
    reference = card.json()["reference"]
    payments[reference] = {
        **read_payment(reference, user, datetime.now(UTC)), "channel": "card",
        "metadata": {"reverb_user_id": user.id, "reverb_plan": "basic"},
        "subscription": {"subscription_code": "SUB_switch_transfer", "email_token": "switch-token"},
    }
    assert client.post("/v1/billing/verify", headers=headers, json={"reference": reference}).status_code == 200
    assert start_transfer(client, headers).json()["code"] == "card_renewal_active"
    assert len(requests) == 1
    disabled = []

    async def disable(self, code, token):
        disabled.append((code, token))
        return {}

    monkeypatch.setattr(PaystackClient, "disable_subscription", disable)
    cancelled = client.post("/v1/billing/cancel", headers=headers)
    assert cancelled.status_code == 200, cancelled.text
    assert cancelled.json()["cancel_at_period_end"]
    assert disabled == [("SUB_switch_transfer", "switch-token")]
    assert start_transfer(client, headers).status_code == 200


def test_card_checkout_reserves_payment_before_bank_transfer_opens(client, transfer_provider):
    _, requests = transfer_provider
    _, headers = account(client, "transfer-review-card-checkout@example.com")
    card = client.post("/v1/billing/checkout", headers=headers, json={"plan": "basic"})
    assert card.status_code == 200, card.text
    assert start_transfer(client, headers).status_code == 409
    assert client.post("/v1/billing/checkout", headers=headers, json={"plan": "basic"}).json() == card.json()
    assert len(requests) == 1
    assert client.get("/v1/billing/me", headers=headers).json()["pending_card_checkout"]["reference"] == card.json()["reference"]


def test_unexposed_checkout_link_is_recovered_without_resubmitting_reference(client, transfer_provider, monkeypatch):
    payments, requests = transfer_provider
    _, headers = account(client, "transfer-review-lost-link@example.com")
    provider = PaystackClient._request

    async def uncertain_first_create(self, method, path, **kwargs):
        if method == "POST" and not payments:
            reference = kwargs["json"]["reference"]
            payments[reference] = {"reference": reference, "status": "pending"}
            raise PaystackError("Paystack is temporarily unavailable", 503)
        return await provider(self, method, path, **kwargs)

    monkeypatch.setattr(PaystackClient, "_request", uncertain_first_create)
    assert start_transfer(client, headers).status_code == 503
    [old_reference] = payments
    assert client.get("/v1/billing/me", headers=headers).json()["pending_bank_transfer"]["authorization_url"] is None
    recovered = start_transfer(client, headers)
    assert recovered.status_code == 200, recovered.text
    assert recovered.json()["reference"] != old_reference
    assert len(requests) == 1
