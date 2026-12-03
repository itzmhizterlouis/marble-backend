import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select
from test_bank_transfer_billing import apply_event, read_payment, start_transfer
from test_bank_transfer_billing import transfer_provider as transfer_provider
from test_referral_discount import account

from app.database import SessionLocal
from app.models import AffiliateCommission, BankTransferCheckout, Subscription, User
from app.referral_billing import next_month


def purchase(client, payments, user, headers, paid_at):
    reference = start_transfer(client, headers).json()["reference"]
    payments[reference] = read_payment(reference, user, paid_at)
    result = client.post("/v1/billing/verify", headers=headers, json={"reference": reference})
    assert result.status_code == 200, result.text
    return reference


def refund(reference, amount=1_000_000):
    apply_event("refund.processed", {"transaction_reference": reference, "amount": amount,
                                    "currency": "NGN"}, f"refund-{uuid.uuid4()}")


@pytest.mark.parametrize("amount", [1_000_000, "1000000"])
def test_full_refund_removes_transfer_access(client, transfer_provider, amount):
    payments, _ = transfer_provider
    user, headers = account(client, f"full-refund-{uuid.uuid4()}@example.com")
    reference = start_transfer(client, headers).json()["reference"]
    payments[reference] = read_payment(reference, user, datetime.now(UTC))
    assert client.post("/v1/billing/verify", headers=headers, json={"reference": reference}).status_code == 200
    assert client.get("/v1/billing/me", headers=headers).json()["tier"] == "basic"

    refund(reference, amount)

    assert client.get("/v1/billing/me", headers=headers).json()["tier"] == "expired"


@pytest.mark.parametrize("refunded_index", [0, 1, 2])
def test_refund_removes_only_its_month_from_three_valid_payments(client, transfer_provider, refunded_index):
    payments, _ = transfer_provider
    user, headers = account(client, f"stacked-refund-{uuid.uuid4()}@example.com")
    paid_at = datetime.now(UTC).replace(day=1, microsecond=0)
    references = [purchase(client, payments, user, headers, paid_at + timedelta(days=index)) for index in range(3)]
    refund(references[refunded_index])
    valid_dates = [paid_at + timedelta(days=index) for index in range(3) if index != refunded_index]
    expected = next_month(next_month(valid_dates[0]))
    access = client.get("/v1/billing/me", headers=headers).json()
    assert access["tier"] == "basic"
    assert datetime.fromisoformat(access["access_until"]) == expected
    # Duplicate refunds must not remove another paid month.
    refund(references[refunded_index])
    assert client.get("/v1/billing/me", headers=headers).json()["access_until"] == access["access_until"]


def test_refund_uses_activation_links_when_checkout_was_initialized_early(client, transfer_provider):
    payments, _ = transfer_provider
    user, headers = account(client, f"early-refund-{uuid.uuid4()}@example.com")
    paid_at = datetime.now(UTC).replace(day=1, microsecond=0)
    first = purchase(client, payments, user, headers, paid_at)
    second = purchase(client, payments, user, headers, paid_at + timedelta(days=1))

    async def make_second_checkout_older():
        async with SessionLocal() as db:
            checkout = await db.get(BankTransferCheckout, second)
            checkout.created_at = paid_at - timedelta(days=10)
            await db.commit()
    asyncio.run(make_second_checkout_older())
    refund(first)
    access = client.get("/v1/billing/me", headers=headers).json()
    assert access["tier"] == "basic"
    assert datetime.fromisoformat(access["access_until"]) == next_month(paid_at + timedelta(days=1))


def test_refund_before_success_blocks_late_activation(client, transfer_provider):
    payments, _ = transfer_provider
    user, headers = account(client, f"late-refund-{uuid.uuid4()}@example.com")
    reference = start_transfer(client, headers).json()["reference"]
    refund(reference)
    payments[reference] = read_payment(reference, user, datetime.now(UTC))
    apply_event("charge.success", payments[reference], f"late-charge-{uuid.uuid4()}")
    assert client.post("/v1/billing/verify", headers=headers, json={"reference": reference}).status_code == 409
    assert client.get("/v1/billing/me", headers=headers).json()["tier"] == "expired"

    async def verify_tombstone():
        async with SessionLocal() as db:
            checkout = await db.get(BankTransferCheckout, reference)
            assert checkout.reversed_at is not None
            assert await db.scalar(select(Subscription.id).where(Subscription.reference == reference)) is None
    asyncio.run(verify_tombstone())


@pytest.mark.parametrize("event_name,changes", [
    ("refund.processed", {"amount": 500_000}),
    ("refund.processed", {}),
    ("charge.dispute.create", {"amount": 1_000_000}),
    ("charge.dispute.resolve", {"status": "resolved", "resolution": "declined", "refund_amount": 1_000_000}),
    ("charge.dispute.resolve", {"status": "resolved", "resolution": "merchant-accepted", "refund_amount": 500_000}),
])
def test_uncertain_partial_or_declined_events_preserve_paid_month(client, transfer_provider, event_name, changes):
    payments, _ = transfer_provider
    user, headers = account(client, f"partial-refund-{uuid.uuid4()}@example.com")
    reference = purchase(client, payments, user, headers, datetime.now(UTC))
    before = client.get("/v1/billing/me", headers=headers).json()["access_until"]
    apply_event(event_name, {"transaction_reference": reference, "currency": "NGN", **changes}, f"partial-{uuid.uuid4()}")
    access = client.get("/v1/billing/me", headers=headers).json()
    assert access["tier"] == "basic" and access["access_until"] == before

    async def verify_not_reversed():
        async with SessionLocal() as db:
            checkout = await db.get(BankTransferCheckout, reference)
            assert checkout.reversed_at is None
    asyncio.run(verify_not_reversed())


def test_completed_full_dispute_loss_removes_access(client, transfer_provider):
    payments, _ = transfer_provider
    user, headers = account(client, f"dispute-refund-{uuid.uuid4()}@example.com")
    reference = purchase(client, payments, user, headers, datetime.now(UTC))
    apply_event("charge.dispute.resolve", {
        "transaction_reference": reference, "status": "resolved", "resolution": "merchant-accepted",
        "refund_amount": 1_000_000, "currency": "NGN",
    }, f"dispute-{uuid.uuid4()}")
    assert client.get("/v1/billing/me", headers=headers).json()["tier"] == "expired"


def test_refund_preserves_subsequent_same_plan_card_payment(client, transfer_provider):
    payments, _ = transfer_provider
    user, headers = account(client, f"card-after-refund-{uuid.uuid4()}@example.com")
    paid_at = datetime.now(UTC).replace(day=1, microsecond=0)
    transfer = purchase(client, payments, user, headers, paid_at)
    opened = client.post("/v1/billing/checkout", headers=headers, json={"plan": "basic", "payment_method": "card"})
    assert opened.status_code == 200, opened.text
    card = opened.json()["reference"]
    card_paid_at = paid_at + timedelta(days=1)
    payments[card] = {**read_payment(card, user, card_paid_at), "channel": "card"}
    verified = client.post("/v1/billing/verify", headers=headers, json={"reference": card})
    assert verified.status_code == 200, verified.text
    refund(transfer)
    access = client.get("/v1/billing/me", headers=headers).json()
    assert access["tier"] == "basic" and access["payment_method"] == "card"
    assert datetime.fromisoformat(access["access_until"]) == next_month(card_paid_at)


def test_refund_of_old_plan_does_not_change_new_plan_access(client, transfer_provider):
    payments, _ = transfer_provider
    user, headers = account(client, f"other-plan-refund-{uuid.uuid4()}@example.com")
    first = purchase(client, payments, user, headers, datetime.now(UTC))
    second = start_transfer(client, headers, "pro").json()["reference"]
    payments[second] = read_payment(second, user, datetime.now(UTC), 2_000_000)
    assert client.post("/v1/billing/verify", headers=headers, json={"reference": second}).status_code == 200
    before = client.get("/v1/billing/me", headers=headers).json()["access_until"]
    refund(first)
    access = client.get("/v1/billing/me", headers=headers).json()
    assert access["tier"] == "pro" and access["access_until"] == before


def test_discounted_transfer_full_refund_uses_actual_charged_amount(client, transfer_provider):
    payments, _ = transfer_provider
    referrer, _ = account(client, f"discount-refund-referrer-{uuid.uuid4()}@example.com")
    user, headers = account(client, f"discount-refund-{uuid.uuid4()}@example.com", referrer.referral_code)
    reference = start_transfer(client, headers).json()["reference"]
    payments[reference] = read_payment(reference, user, datetime.now(UTC), 800_000)
    assert client.post("/v1/billing/verify", headers=headers, json={"reference": reference}).status_code == 200
    refund(reference, 800_000)
    assert client.get("/v1/billing/me", headers=headers).json()["tier"] == "expired"


def test_refund_preserves_a_separately_renewed_card_period(client, transfer_provider):
    payments, _ = transfer_provider
    user, headers = account(client, f"renewed-card-refund-{uuid.uuid4()}@example.com")
    paid_at = datetime.now(UTC).replace(day=1, microsecond=0)
    transfer = purchase(client, payments, user, headers, paid_at)
    opened = client.post("/v1/billing/checkout", headers=headers, json={"plan": "basic", "payment_method": "card"})
    assert opened.status_code == 200, opened.text
    card = opened.json()["reference"]
    payments[card] = {**read_payment(card, user, paid_at + timedelta(days=1)), "channel": "card"}
    assert client.post("/v1/billing/verify", headers=headers, json={"reference": card}).status_code == 200

    async def record_later_card_period():
        async with SessionLocal() as db:
            subscription = await db.scalar(select(Subscription).where(Subscription.reference == card))
            subscription.paid_through = next_month(subscription.paid_through)
            await db.commit()
    asyncio.run(record_later_card_period())
    before = client.get("/v1/billing/me", headers=headers).json()["access_until"]
    refund(transfer)
    refund(transfer)
    access = client.get("/v1/billing/me", headers=headers).json()
    assert access["tier"] == "basic" and access["access_until"] == before


def test_discounted_refund_before_success_consumes_discount_without_commission(client, transfer_provider):
    payments, requests = transfer_provider
    referrer, _ = account(client, f"early-discount-referrer-{uuid.uuid4()}@example.com")
    user, headers = account(client, f"early-discount-refund-{uuid.uuid4()}@example.com", referrer.referral_code)
    reference = start_transfer(client, headers).json()["reference"]
    assert requests[-1]["amount"] == 800_000
    refund(reference, "800000")

    async def verify_discount_consumed():
        async with SessionLocal() as db:
            owner = await db.get(User, user.id)
            assert owner.first_paid_reference == reference
            assert await db.scalar(select(AffiliateCommission.id).where(
                AffiliateCommission.referred_user_id == user.id,
            )) is None
    asyncio.run(verify_discount_consumed())

    payments[reference] = read_payment(reference, user, datetime.now(UTC), 800_000)
    apply_event("charge.success", payments[reference], f"refunded-discount-success-{uuid.uuid4()}")
    asyncio.run(verify_discount_consumed())
    access = client.get("/v1/billing/me", headers=headers).json()
    assert access["tier"] == "expired" and access["referral_discount"] is None
    reopened = start_transfer(client, headers)
    assert reopened.status_code == 200, reopened.text
    assert reopened.json()["reference"] != reference
    assert requests[-1]["amount"] == 1_000_000
