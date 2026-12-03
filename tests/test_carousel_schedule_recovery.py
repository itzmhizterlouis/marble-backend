import asyncio
import hashlib
import hmac
import json
import time
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select
from test_carousels import creator, post_input, upload

from app.config import get_settings
from app.database import SessionLocal
from app.models import SocialConnection, User
from app.providers import UploadPostClient
from app.tasks import _publish_post, _reconcile_active, _reconcile_post


async def allow_tiktok_photo(email):
    async with SessionLocal() as db:
        account = await db.scalar(select(SocialConnection).join(User).where(
            User.email == email, SocialConnection.platform == "tiktok",
        ))
        account.capabilities = ["photo_privacy"]
        await db.commit()


def send_result_webhook(client, post_id, request_id, scheduled):
    body = json.dumps({
        "external_id": post_id,
        "request_id": request_id,
        "job_id": f"instagram-{request_id}",
        "results": [{
            "platform": "instagram",
            "status": "scheduled" if scheduled else "completed",
            "post_url": None if scheduled else "https://example.test/published-carousel",
        }],
    }).encode()
    timestamp = str(int(time.time()))
    signature = hmac.new(b"carousel-test-secret", timestamp.encode() + b"." + body, hashlib.sha256).hexdigest()
    result = client.post("/v1/webhooks/upload-post", content=body, headers={
        "X-Upload-Post-Signature": f"sha256={signature}",
        "X-Upload-Post-Timestamp": timestamp,
    })
    assert result.status_code == 200, result.text


@pytest.mark.parametrize("recovery", [
    "scheduled_webhook", "published_webhook", "lost_response", "lost_dispatch", "immediate_webhook",
])
def test_carousel_worker_recovers_separate_groups(client, monkeypatch, recovery):
    settings = get_settings()
    monkeypatch.setattr(settings, "storage_backend", "local")
    monkeypatch.setattr(settings, "upload_post_webhook_secret", "carousel-test-secret")
    monkeypatch.setattr("app.tasks.publish_post.delay", lambda *_: None)
    email = f"carousel-recovery-{recovery}@example.com"
    immediate = recovery == "immediate_webhook"
    platforms = ("instagram", "x", "tiktok") if immediate else ("instagram", "tiktok")
    headers = creator(client, email, platforms=platforms)
    asyncio.run(allow_tiktok_photo(email))

    async def allowed_privacy(_):
        return ["SELF_ONLY"]

    monkeypatch.setattr("app.connections.tiktok_photo_privacy_options", allowed_privacy)
    photos = [upload(client, headers, f"slide-{number}.jpg") for number in range(2)]
    draft_input = post_input(photos)
    if immediate:
        draft_input["versions"].append({"platform": "x", "caption": "X carousel"})
    draft_input["versions"].append({
        "platform": "tiktok", "caption": "TikTok carousel", "options": {"photo_privacy_level": "SELF_ONLY"},
    })
    draft = client.post("/v1/posts", headers=headers, json=draft_input)
    assert draft.status_code == 201, draft.text
    post_id = draft.json()["id"]
    url = f"/v1/posts/{post_id}"
    scheduled_at = datetime.now(UTC) + timedelta(hours=1)
    publish_input = {"mode": "now"} if immediate else {
        "mode": "scheduled", "scheduled_at": scheduled_at.isoformat(), "timezone": "UTC",
    }
    assert client.post(f"{url}/publish", headers=headers, json=publish_input).status_code == 202

    submissions = []

    async def submit(self, **kwargs):
        platform = kwargs["versions"][0]["platform"]
        assert [path.stem for path, _ in kwargs["photos"]] == photos
        submissions.append((platform, kwargs["request_id"], kwargs["idempotency_key"]))
        if platform == "tiktok" and sum(row[0] == "tiktok" for row in submissions) == 1:
            # Instagram was accepted, but the worker died before it could persist the result.
            raise RuntimeError("worker interrupted after first schedule")
        return {"job_id": f"{platform}-{kwargs['request_id']}"}

    monkeypatch.setattr(UploadPostClient, "publish_photo", submit)
    with pytest.raises(RuntimeError, match="worker interrupted"):
        asyncio.run(_publish_post(post_id))
    assert [row[0] for row in submissions] == ["instagram", "tiktok"]

    if recovery != "lost_response":
        published = recovery in {"published_webhook", "immediate_webhook"}
        send_result_webhook(client, post_id, submissions[0][1], scheduled=not published)
        recovered = client.get(url, headers=headers).json()
        instagram = next(item for item in recovered["publications"] if item["platform"] == "instagram")
        assert instagram["status"] == ("published" if published else "scheduled")
    if recovery == "published_webhook":
        monkeypatch.setattr("app.tasks.utcnow", lambda: scheduled_at + timedelta(minutes=1))

    if recovery in {"lost_dispatch", "immediate_webhook"}:
        monkeypatch.setattr("app.tasks.utcnow", lambda: scheduled_at - timedelta(minutes=58))
        dispatched = []
        monkeypatch.setattr("app.tasks.reconcile_post.delay", dispatched.append)
        asyncio.run(_reconcile_active())
        assert post_id in dispatched
        asyncio.run(_reconcile_post(post_id))
    else:
        asyncio.run(_publish_post(post_id))
    state = client.get(url, headers=headers).json()
    by_platform = {item["platform"]: item for item in state["publications"]}
    if recovery == "published_webhook":
        assert by_platform["instagram"]["status"] == "published"
        assert by_platform["instagram"]["url"] == "https://example.test/published-carousel"
        assert len(submissions) == 2
    elif immediate:
        assert [row[0] for row in submissions] == ["instagram", "tiktok", "tiktok"]
        assert submissions[1] == submissions[2]
        assert by_platform["instagram"]["status"] == "published"
        assert by_platform["x"]["status"] == "queued"

        async def status(self, *, request_id=None, job_id=None):
            if job_id == f"instagram-{submissions[0][1]}":
                return {"results": [{"platform": "x", "status": "completed"}]}
            return {"results": [{"platform": "tiktok", "status": "completed"}]}

        monkeypatch.setattr(UploadPostClient, "status", status)
        asyncio.run(_reconcile_post(post_id))
        assert client.get(url, headers=headers).json()["status"] == "published"
    elif recovery in {"scheduled_webhook", "lost_dispatch"}:
        assert [row[0] for row in submissions] == ["instagram", "tiktok", "tiktok"]
        assert submissions[1] == submissions[2]
        assert state["can_edit_schedule"]
    else:
        assert submissions[:2] == submissions[2:]
        assert submissions[0][2] != submissions[1][2]
        assert state["can_edit_schedule"]
