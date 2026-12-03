"""Durable photo retries survive interrupted workers without changing identity."""
import asyncio
import uuid
from datetime import timedelta

import pytest
from sqlalchemy import select

from app.database import SessionLocal
from app.models import MediaAsset, PlatformVersion, Post, Publication, PublicationAttempt, User, utcnow
from app.providers import ProviderError
from app.tasks import _reconcile_post, _retry_platform


class WorkerLost(BaseException):
    pass


@pytest.fixture(autouse=True)
def isolate_notifications(monkeypatch):
    async def no_notification(*args, **kwargs):
        return False
    monkeypatch.setattr("app.tasks.queue_terminal_notification", no_notification)


def failed_photo(client):
    async def create():
        async with SessionLocal() as db:
            user = User(email=f"retry-{uuid.uuid4()}@example.com", name="Retry", email_verified=True,
                        upload_post_profile=f"retry-{uuid.uuid4()}")
            db.add(user)
            await db.flush()
            media = MediaAsset(user_id=user.id, original_name="photo.png", mime_type="image/png",
                               storage_path="unused.png", size_bytes=100, uploaded_bytes=100,
                               status="ready", width=320, height=400)
            db.add(media)
            await db.flush()
            post = Post(user_id=user.id, media_id=media.id, caption="A photo", hashtags=[],
                        status="publishing", publish_mode="now", schedule_revision=1,
                        content_format_version=2)
            db.add(post)
            await db.flush()
            db.add(PlatformVersion(post_id=post.id, platform="instagram", caption="A photo", use_shared_caption=True))
            db.add(Publication(post_id=post.id, platform="instagram", status="queued", error_code="retry_pending"))
            await db.commit()
            return post.id
    return asyncio.run(create())


def provider_absent(monkeypatch):
    async def history(*args, **kwargs):
        return {"history": [], "in_progress": []}
    async def status(*args, **kwargs):
        raise ProviderError("not_found", "Missing", 404)
    monkeypatch.setattr("app.tasks.UploadPostClient.upload_history", history)
    monkeypatch.setattr("app.tasks.UploadPostClient.status", status)


@pytest.mark.parametrize("accepted_before_crash", [False, True])
def test_worker_loss_replays_frozen_photo_attempt_once(client, monkeypatch, accepted_before_crash):
    post_id = failed_photo(client)
    provider_absent(monkeypatch)
    submissions, accepted = [], set()

    async def submit(client, post, media, contents, **kwargs):
        key = kwargs.get("idempotency_key")
        submissions.append((key, kwargs["request_id"]))
        if len(submissions) == 1:
            if accepted_before_crash:
                accepted.add(key)
            raise WorkerLost()
        accepted.add(key)
        return {"request_id": kwargs["request_id"], "results": {"instagram": {"success": True, "post_id": "one"}}}

    monkeypatch.setattr("app.tasks.submit_post_media", submit)
    with pytest.raises(WorkerLost):
        asyncio.run(_retry_platform(post_id, "instagram"))

    async def age_claim():
        async with SessionLocal() as db:
            post = await db.get(Post, post_id)
            post.schedule_revision = 99  # Another destination's retry must not change this attempt.
            attempt = await db.scalar(select(PublicationAttempt).join(Publication).where(Publication.post_id == post_id))
            assert attempt is not None, "Persist retry identity before the external POST"
            attempt.updated_at = utcnow() - timedelta(minutes=16)
            await db.commit()
    asyncio.run(age_claim())
    asyncio.run(_retry_platform(post_id, "instagram"))
    assert len(submissions) == 2
    assert submissions[0] == submissions[1]
    assert None not in accepted and len(accepted) == 1

    async def verify():
        async with SessionLocal() as db:
            publication = await db.scalar(select(Publication).where(Publication.post_id == post_id))
            assert publication.status == "published"
    asyncio.run(verify())


def test_unclaimed_immediate_photo_retry_is_dispatched_by_reconciliation(client, monkeypatch):
    post_id = failed_photo(client)
    provider_absent(monkeypatch)
    dispatched = []
    monkeypatch.setattr("app.tasks.retry_platform.delay", lambda *args: dispatched.append(args))
    async def age():
        async with SessionLocal() as db:
            publication = await db.scalar(select(Publication).where(Publication.post_id == post_id))
            publication.updated_at = utcnow() - timedelta(minutes=2)
            await db.commit()
    asyncio.run(age())
    asyncio.run(_reconcile_post(post_id))
    assert dispatched == [(post_id, "instagram")]


def test_history_outage_before_submission_keeps_photo_retry_recoverable(client, monkeypatch):
    post_id = failed_photo(client)
    async def unavailable(*args, **kwargs):
        raise ProviderError("provider_unavailable", "Try later", 503)
    monkeypatch.setattr("app.tasks.UploadPostClient.upload_history", unavailable)
    asyncio.run(_retry_platform(post_id, "instagram"))
    async def verify():
        async with SessionLocal() as db:
            publication = await db.scalar(select(Publication).where(Publication.post_id == post_id))
            assert publication.status == "queued"
            assert publication.error_code == "retry_pending"
    asyncio.run(verify())


@pytest.mark.parametrize("provider_knows_request", [False, True])
def test_recovery_does_not_resend_known_or_expired_attempt(client, monkeypatch, provider_knows_request):
    post_id = failed_photo(client)
    provider_absent(monkeypatch)
    submissions = []

    async def submit(*args, **kwargs):
        submissions.append(kwargs["request_id"])
        raise WorkerLost()

    monkeypatch.setattr("app.tasks.submit_post_media", submit)
    with pytest.raises(WorkerLost):
        asyncio.run(_retry_platform(post_id, "instagram"))

    async def age():
        async with SessionLocal() as db:
            attempt = await db.scalar(select(PublicationAttempt).join(Publication).where(Publication.post_id == post_id))
            attempt.updated_at = utcnow() - timedelta(minutes=16)
            if not provider_knows_request:
                attempt.created_at = utcnow() - timedelta(hours=24)
            await db.commit()
    asyncio.run(age())
    if provider_knows_request:
        async def known(*args, **kwargs):
            return {"request_id": submissions[0], "results": {"instagram": {"status": "processing"}}}
        monkeypatch.setattr("app.tasks.UploadPostClient.status", known)

    asyncio.run(_reconcile_post(post_id))
    assert len(submissions) == 1

    async def verify():
        async with SessionLocal() as db:
            publication = await db.scalar(select(Publication).where(Publication.post_id == post_id))
            assert publication.status == "publishing"
            if not provider_knows_request:
                assert publication.error_code == "status_verification_pending"
    asyncio.run(verify())


def test_duplicate_delivery_after_accepted_photo_retry_does_not_send_again(client, monkeypatch):
    post_id = failed_photo(client)
    provider_absent(monkeypatch)
    submissions = []

    async def submit(*args, **kwargs):
        submissions.append(kwargs["request_id"])
        return {"request_id": kwargs["request_id"], "results": {"instagram": {"status": "queued"}}}

    monkeypatch.setattr("app.tasks.submit_post_media", submit)
    asyncio.run(_retry_platform(post_id, "instagram"))
    asyncio.run(_retry_platform(post_id, "instagram"))
    assert len(submissions) == 1


def test_broker_failure_during_recovery_keeps_reserved_photo_retry(client, monkeypatch):
    post_id = failed_photo(client)
    provider_absent(monkeypatch)

    async def age():
        async with SessionLocal() as db:
            publication = await db.scalar(select(Publication).where(Publication.post_id == post_id))
            publication.updated_at = utcnow() - timedelta(minutes=2)
            await db.commit()

    def offline(*args, **kwargs):
        raise OSError("Broker unavailable")

    monkeypatch.setattr("app.tasks.retry_platform.delay", offline)
    asyncio.run(age())
    asyncio.run(_reconcile_post(post_id))
    dispatched = []
    monkeypatch.setattr("app.tasks.retry_platform.delay", lambda *args: dispatched.append(args))
    asyncio.run(age())
    asyncio.run(_reconcile_post(post_id))
    assert dispatched == [(post_id, "instagram")]


@pytest.mark.parametrize("code,status_code,expected_status", [
    ("IDEMPOTENCY_KEY_IN_USE", 409, "publishing"),
    ("provider_http_409", 409, "publishing"),
    ("invalid_photo", 422, "failed"),
])
def test_retry_conflict_remains_uncertain_but_invalid_photo_fails(
    client, monkeypatch, code, status_code, expected_status,
):
    post_id = failed_photo(client)
    provider_absent(monkeypatch)

    async def submit(*args, **kwargs):
        raise ProviderError(code, "Rejected", status_code)

    monkeypatch.setattr("app.tasks.submit_post_media", submit)
    asyncio.run(_retry_platform(post_id, "instagram"))

    async def verify():
        async with SessionLocal() as db:
            publication = await db.scalar(select(Publication).where(Publication.post_id == post_id))
            attempt = await db.scalar(select(PublicationAttempt).where(PublicationAttempt.publication_id == publication.id))
            assert publication.status == expected_status
            assert attempt.status == ("unknown" if expected_status == "publishing" else "failed")
    asyncio.run(verify())


def test_original_status_without_refs_cannot_overwrite_sibling_retry(client, monkeypatch):
    post_id = failed_photo(client)
    provider_absent(monkeypatch)

    async def configure():
        async with SessionLocal() as db:
            publication = await db.scalar(select(Publication).where(Publication.post_id == post_id))
            publication.provider_request_id = "original-request"
            db.add(Publication(post_id=post_id, platform="linkedin", status="queued",
                               error_code="retry_pending", provider_request_id="new-linkedin-retry"))
            await db.commit()
    asyncio.run(configure())

    async def status(*args, **kwargs):
        return {"results": {
            "instagram": {"success": False, "error": "Original failed"},
            "linkedin": {"success": True, "post_id": "older-result"},
        }}

    async def submit(*args, **kwargs):
        return {"request_id": kwargs["request_id"], "results": {"instagram": {"status": "queued"}}}

    monkeypatch.setattr("app.tasks.UploadPostClient.status", status)
    monkeypatch.setattr("app.tasks.submit_post_media", submit)
    asyncio.run(_retry_platform(post_id, "instagram"))

    async def verify():
        async with SessionLocal() as db:
            publication = await db.scalar(select(Publication).where(
                Publication.post_id == post_id, Publication.platform == "linkedin",
            ))
            assert publication.status == "queued"
            assert publication.error_code == "retry_pending"
            assert publication.provider_request_id == "new-linkedin-retry"
    asyncio.run(verify())
