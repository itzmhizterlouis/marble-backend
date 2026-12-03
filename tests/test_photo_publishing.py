import asyncio
import hashlib
import subprocess
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
import respx
from httpx import Response
from kombu.exceptions import OperationalError as BrokerError
from sqlalchemy import select
from test_api_flows import mark_media_ready, register, verify_and_connect

from app.config import get_settings
from app.content import CompiledPlatformContent
from app.database import SessionLocal
from app.models import Post, SocialConnection, User
from app.photo_schedule import observe_operation_job
from app.providers import ProviderError, UploadPostClient
from app.tasks import (
    _process_media,
    _publish_post,
    _reconcile_active,
    _reconcile_post,
    _retry_platform,
    publication_video_source,
    submit_post_media,
)


def creator_headers(client, email):
    auth = register(client, email)
    asyncio.run(verify_and_connect(email, platforms=("instagram", "youtube")))
    return {"Authorization": f"Bearer {auth['access_token']}"}


def test_photo_upload_processing_and_youtube_rejection(client, tmp_path, monkeypatch):
    monkeypatch.setattr(get_settings(), "storage_backend", "local")
    headers = creator_headers(client, "photos@example.com")
    source = tmp_path / "photo.png"
    subprocess.run(
        ["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "color=size=320x400", "-frames:v", "1", str(source)],
        check=True,
    )
    photo = source.read_bytes()
    init = client.post("/v1/media", headers=headers, json={
        "filename": "photo.png", "mime_type": "image/png", "size_bytes": len(photo),
    })
    assert init.status_code == 201, init.text
    media_id = init.json()["id"]
    put = client.put(f"/v1/media/{media_id}", content=photo, headers={
        **headers,
        "Content-Range": f"bytes 0-{len(photo) - 1}/{len(photo)}",
        "X-Chunk-SHA256": hashlib.sha256(photo).hexdigest(),
        "Content-Type": "application/octet-stream",
    })
    assert put.status_code == 200, put.text
    monkeypatch.setattr("app.tasks.process_media.delay", lambda *_: None)
    complete = client.post(f"/v1/media/{media_id}/complete", headers=headers)
    assert complete.status_code == 202, complete.text
    asyncio.run(_process_media(media_id))
    media = client.get(f"/v1/media/{media_id}", headers=headers).json()
    assert media["status"] == "ready"
    assert media["duration_seconds"] is None
    assert (media["width"], media["height"]) == (320, 400)
    assert media["thumbnail_url"]

    draft = client.post("/v1/posts", headers=headers, json={
        "media_id": media_id,
        "versions": [{"platform": "youtube", "caption": "Caption", "title": "Title"}],
    })
    assert draft.status_code == 201, draft.text
    result = client.post(f"/v1/posts/{draft.json()['id']}/publish", headers=headers, json={"mode": "now"})
    assert result.status_code == 422, result.text
    assert "versions.youtube.media" in result.json()["field_errors"]


@pytest.mark.parametrize(("mime_type", "filename", "size", "expected"), [
    ("image/jpeg", "photo.jpg", 4_000_001, 413),
    ("video/mp4", "video.mp4", 2_000_000_000, 201),
    ("video/mp4", "video.mp4", 2_000_000_001, 413),
])
def test_upload_size_boundaries(client, monkeypatch, mime_type, filename, size, expected):
    monkeypatch.setattr(get_settings(), "storage_backend", "local")
    headers = creator_headers(client, f"upload-{size}@example.com")
    result = client.post("/v1/media", headers=headers, json={
        "filename": filename, "mime_type": mime_type, "size_bytes": size,
    })
    assert result.status_code == expected, result.text


@respx.mock
async def test_scheduled_photo_payload_keeps_destination_copy_and_privacy(monkeypatch, tmp_path):
    settings = get_settings()
    monkeypatch.setattr(settings, "upload_post_api_key", "test")
    monkeypatch.setattr(settings, "upload_post_base_url", "https://provider.test/api")
    route = respx.post("https://provider.test/api/upload_photos").mock(
        return_value=Response(202, json={"job_id": "photo-job"}),
    )
    photo = tmp_path / "photo.jpg"
    photo.write_bytes(b"test-image")
    result = await UploadPostClient().publish_photo(
        profile="creator", photos=[(photo, "image/jpeg")],
        post_id="post", revision=1, request_id="request",
        versions=[
            {"platform": "tiktok", "caption": "TikTok caption", "title": None, "photo_privacy_level": "SELF_ONLY"},
            {"platform": "facebook", "caption": "Facebook caption"},
            {"platform": "instagram", "caption": "Instagram caption"},
            {"platform": "linkedin", "caption": "LinkedIn caption"},
            {"platform": "x", "caption": "X caption"},
        ],
        scheduled_at="2026-12-10T11:00:00Z", timezone="Africa/Lagos",
        facebook_page_id="123", linkedin_page_id="456",
    )
    assert result["job_id"] == "photo-job"
    request = route.calls.last.request
    assert request.headers["idempotency-key"] == "marble:post:1"
    for name, value in {
        "tiktok_description": "TikTok caption", "privacy_level": "SELF_ONLY",
        "facebook_description": "Facebook caption", "facebook_media_type": "POSTS",
        "facebook_page_id": "123", "target_linkedin_page_id": "456",
        "instagram_title": "Instagram caption", "x_title": "X caption",
        "linkedin_description": "LinkedIn caption", "scheduled_date": "2026-12-10T11:00:00Z",
    }.items():
        assert f'name="{name}"\r\n\r\n{value}\r\n'.encode() in request.content
    assert b'name="photos[]"; filename="photo.jpg"' in request.content


async def test_photo_submissions_use_tiktok_jpeg_and_original_instagram_png(monkeypatch, tmp_path):
    source = tmp_path / "photo.png"
    subprocess.run(
        ["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "color=size=320x400", "-frames:v", "1", str(source)],
        check=True,
    )
    tiktok = SimpleNamespace(platform="tiktok", status="connected", reauth_required=False,
                             capabilities=["photo_privacy"], options={"photo_privacy_level": "SELF_ONLY"})
    user = SimpleNamespace(upload_post_profile="creator", connections=[tiktok])
    post = SimpleNamespace(versions=[tiktok, SimpleNamespace(platform="instagram")], user=user, schedule_revision=1)
    media = SimpleNamespace(
        storage_backend="local", object_key=None, storage_path=str(source), mime_type="image/png",
        width=320, height=400,
    )
    submissions = []

    async def privacy_options(_profile):
        return ["SELF_ONLY"]

    async def capture(**kwargs):
        submissions.append((kwargs["photos"][0][0].read_bytes(), kwargs["versions"]))
        return {"request_id": kwargs["request_id"]}

    monkeypatch.setattr("app.connections.tiktok_photo_privacy_options", privacy_options)
    client = SimpleNamespace(publish_photo=capture)
    instagram = CompiledPlatformContent("instagram", "Instagram copy", None, [])
    tiktok_content = CompiledPlatformContent("tiktok", "TikTok copy", None, [])
    for contents in ([tiktok_content], [instagram], [instagram]):
        await submit_post_media(
            client, post, media, contents, post_id="post", scheduled_at=None,
            timezone=None, facebook_page_id=None, request_id="request",
        )
    assert submissions[0][0].startswith(b"\xff\xd8")
    assert submissions[1][0] == submissions[2][0] == source.read_bytes()
    assert [version["platform"] for version in submissions[1][1]] == ["instagram"]


@pytest.mark.parametrize("mode", [
    "now", "scheduled", "lost_response", "scheduled_retry",
    "missing_job", "lost_retry", "cancel_timeout", "reschedule_timeout",
    "active_jobless", "replace", "all_missing", "dispatch_unavailable",
])
def test_photo_groups_isolate_tiktok_and_manage_shared_schedule(client, monkeypatch, mode):
    monkeypatch.setattr(get_settings(), "storage_backend", "local")
    def wake(*, args, retry):
        assert not retry
        if mode == "dispatch_unavailable":
            raise BrokerError("Broker unavailable")

    monkeypatch.setattr("app.posts.reconcile_post.apply_async", wake)
    scheduled = mode != "now"
    email = f"split-photo-{mode}@example.com"
    auth = register(client, email)
    asyncio.run(verify_and_connect(email, platforms=("instagram", "tiktok")))
    headers = {"Authorization": f"Bearer {auth['access_token']}"}
    media = client.post("/v1/media", headers=headers, json={
        "filename": "photo.jpg" if scheduled else "photo.png",
        "mime_type": "image/jpeg" if scheduled else "image/png",
        "size_bytes": 10,
    }).json()
    asyncio.run(mark_media_ready(media["id"]))
    draft = client.post("/v1/posts", headers=headers, json={
        "media_id": media["id"],
        "versions": [
            {"platform": "instagram", "caption": "Caption"},
            {"platform": "tiktok", "caption": "Caption", "options": {"photo_privacy_level": "SELF_ONLY"}},
        ],
    })
    assert draft.status_code == 201, draft.text
    monkeypatch.setattr("app.tasks.publish_post.delay", lambda *_: None)
    submissions = []

    async def enable_privacy():
        async with SessionLocal() as db:
            account = await db.scalar(
                select(SocialConnection).join(User).where(User.email == email, SocialConnection.platform == "tiktok")
            )
            account.capabilities = ["photo_privacy"]
            await db.commit()

    async def allowed(_):
        return ["SELF_ONLY"]

    async def capture(self, **kwargs):
        submissions.append(kwargs)
        platform = kwargs["versions"][0]["platform"]
        if scheduled:
            lost_tiktok = mode in {"lost_response", "missing_job", "active_jobless"} and platform == "tiktok"
            if lost_tiktok or (mode == "all_missing" and len(submissions) <= 2):
                raise ProviderError("provider_unavailable", "Response lost", 503)
            return {"job_id": f"job-{platform}"}
        return {"request_id": kwargs["request_id"], "results": [{"platform": "instagram", "success": True}]}

    @asynccontextmanager
    async def photo_file(**kwargs):
        yield Path(kwargs["filename"])

    monkeypatch.setattr("app.tasks.materialize_object", photo_file)
    monkeypatch.setattr("app.tasks.UploadPostClient.publish_photo", capture)
    url = f"/v1/posts/{draft.json()['id']}"
    if scheduled:
        if mode not in {"scheduled_retry", "lost_retry"}:
            asyncio.run(enable_privacy())
        monkeypatch.setattr("app.connections.tiktok_photo_privacy_options", allowed)
        when = datetime.now(UTC) + timedelta(hours=1)
        result = client.post(f"{url}/publish", headers=headers, json={
            "mode": "scheduled", "scheduled_at": when.isoformat(), "timezone": "UTC",
        })
        assert result.status_code == 202, result.text
        post_id = draft.json()["id"]
        asyncio.run(_publish_post(post_id))
        if mode in {"scheduled_retry", "lost_retry"}:
            assert len(submissions) == 1
            asyncio.run(enable_privacy())
            monkeypatch.setattr("app.tasks.retry_platform.delay", lambda *_: None)
            retried = client.post(f"{url}/publications/tiktok/retry", headers=headers)
            assert retried.status_code == 202, retried.text
            if mode == "lost_retry":
                monkeypatch.setattr("app.tasks.utcnow", lambda: when - timedelta(minutes=58))
                asyncio.run(_reconcile_post(post_id))
            else:
                asyncio.run(_retry_platform(post_id, "tiktok"))
        if mode in {"lost_response", "missing_job", "active_jobless", "all_missing"}:
            assert not client.get(url, headers=headers).json()["can_edit_schedule"]

            async def status(self, *, request_id=None, job_id=None):
                if job_id == "job-instagram":
                    return {"status": "pending", "job_id": job_id}
                if mode == "active_jobless":
                    return {"status": "processing"}
                raise ProviderError("not_found", "Unknown request ID", 404)

            async def list_schedules(self, profile, start, end):
                jobs = [] if mode == "all_missing" else [
                    {"external_id": post_id, "platforms": ["instagram"], "job_id": "job-instagram"},
                ]
                if mode == "lost_response":
                    jobs.append({"external_id": post_id, "platforms": ["tiktok"], "job_id": "job-tiktok"})
                return {"scheduled_posts": jobs}

            monkeypatch.setattr(UploadPostClient, "status", status)
            monkeypatch.setattr(UploadPostClient, "list_schedules", list_schedules)
            if mode == "all_missing":
                elapsed = when - timedelta(minutes=57)
                monkeypatch.setattr("app.photo_schedule.utcnow", lambda: elapsed)
                asyncio.run(_reconcile_post(post_id))
                assert client.get(url, headers=headers).json()["status"] == "failed"
                resubmitted = client.post(f"{url}/publish", headers=headers, json={
                    "mode": "scheduled", "scheduled_at": when.isoformat(), "timezone": "UTC",
                })
                assert resubmitted.status_code == 202, resubmitted.text
                asyncio.run(_publish_post(post_id))
                assert len(submissions) == 4
                assert client.get(url, headers=headers).json()["can_edit_schedule"]
                return
            if mode in {"missing_job", "active_jobless"}:
                cancelled = []

                async def cancel_known(self, job_id):
                    cancelled.append(job_id)

                monkeypatch.setattr(UploadPostClient, "cancel_schedule", cancel_known)
                if mode == "active_jobless":
                    asyncio.run(_reconcile_post(post_id))
                    result = client.delete(f"{url}/schedule", headers=headers)
                    assert result.status_code == 202, result.text
                    assert result.json()["schedule_operation"] == "cancelling"
                    assert cancelled == []
                    asyncio.run(_reconcile_post(post_id))
                    settled = client.get(url, headers=headers).json()
                    assert settled["status"] == "publishing"
                    assert settled["schedule_operation_error"]
                    assert cancelled == ["job-instagram"]
                    assert {item["platform"]: item["status"] for item in settled["publications"]} == {
                        "instagram": "failed", "tiktok": "publishing",
                    }
                    retry = client.post(f"{url}/publications/instagram/retry", headers=headers)
                    assert retry.status_code == 409
                    return
                result = client.delete(f"{url}/schedule", headers=headers)
                assert result.status_code == 202, result.text
                assert result.json()["schedule_operation"] == "cancelling"
                assert cancelled == []
                asyncio.run(_reconcile_post(post_id))
                assert cancelled == ["job-instagram"]
                monkeypatch.setattr("app.photo_schedule.utcnow", lambda: when - timedelta(minutes=57))
                asyncio.run(_reconcile_post(post_id))
                settled = client.get(url, headers=headers).json()
                assert settled["status"] == "draft"
                assert settled["schedule_operation"] is None
                assert cancelled == ["job-instagram"]
                return
            asyncio.run(_reconcile_post(post_id))
            assert client.get(url, headers=headers).json()["can_edit_schedule"]
        assert len(submissions) == 2
        assert [item["versions"][0]["platform"] for item in submissions] == ["instagram", "tiktok"]
        assert len({item["request_id"] for item in submissions}) == 2
        assert len({item["idempotency_key"] for item in submissions}) == 2
        assert len({item["scheduled_at"] for item in submissions}) == 1
        patched, cancelled = {}, []

        async def patch(self, job_id, payload):
            patched[job_id] = payload["scheduled_date"]
            if mode == "reschedule_timeout" and job_id == "job-tiktok":
                raise ProviderError("provider_unavailable", "Response lost", 503)

        async def schedule_details(self, job_id):
            return {"scheduled_date": patched[job_id], "editable": True}

        async def cancel(self, job_id):
            cancelled.append(job_id)
            if mode == "cancel_timeout" and job_id == "job-instagram":
                code = 503 if cancelled.count(job_id) == 1 else 404
                raise ProviderError("provider_unavailable", "Response lost", code)

        async def missing_status(self, **kwargs):
            raise ProviderError("not_found", "Already cancelled", 404)

        monkeypatch.setattr("app.posts.UploadPostClient.update_schedule", patch)
        monkeypatch.setattr("app.posts.UploadPostClient.cancel_schedule", cancel)
        monkeypatch.setattr(UploadPostClient, "schedule_details", schedule_details, raising=False)
        later = when + timedelta(hours=1)
        if mode == "replace":
            changed = client.patch(f"{url}/schedule", headers=headers, json={
                "scheduled_at": later.isoformat(), "caption": "Edited caption",
            })
            assert changed.status_code == 202, changed.text
            assert changed.json()["schedule_operation"] == "updating"
            assert not cancelled
            asyncio.run(_reconcile_post(post_id))
            assert set(cancelled) == {"job-instagram", "job-tiktok"}
            assert client.get(url, headers=headers).json()["caption"] == "Edited caption"
            asyncio.run(_publish_post(post_id))
            assert len(submissions) == 4
            assert submissions[2]["scheduled_at"] == submissions[3]["scheduled_at"] == later.isoformat()
            assert submissions[0]["idempotency_key"] != submissions[2]["idempotency_key"]
            return
        changed = client.patch(f"{url}/schedule", headers=headers, json={"scheduled_at": later.isoformat()})
        assert changed.status_code == 202, changed.text
        assert changed.json()["schedule_operation"] == "updating"
        assert not patched
        # A separate read sees the saved intent before the worker contacts Upload-Post.
        assert client.get(url, headers=headers).json()["schedule_operation"] == "updating"
        if mode == "dispatch_unavailable":
            redispatched = []
            monkeypatch.setattr("app.tasks.reconcile_post.delay", lambda candidate: redispatched.append(candidate))
            asyncio.run(_reconcile_active())
            assert post_id in redispatched
        asyncio.run(_reconcile_post(post_id))
        assert patched == {"job-instagram": later.isoformat(), "job-tiktok": later.isoformat()}
        assert not cancelled
        result = client.delete(f"{url}/schedule", headers=headers)
        assert result.status_code == 202, result.text
        assert result.json()["schedule_operation"] == "cancelling"
        assert not cancelled
        duplicate = client.delete(f"{url}/schedule", headers=headers)
        assert duplicate.status_code == 202, duplicate.text
        assert not cancelled
        asyncio.run(_reconcile_post(post_id))
        result = client.get(url, headers=headers)
        if mode == "cancel_timeout":
            assert result.json()["schedule_operation"] == "cancelling"
            assert cancelled == ["job-instagram", "job-tiktok"]
            # A webhook can make the aggregate terminal while cancellation is pending.
            async def set_terminal_state():
                async with SessionLocal() as db:
                    post = await db.get(Post, post_id)
                    post.status = "failed"
                    await db.commit()

            asyncio.run(set_terminal_state())
            dispatched = []
            monkeypatch.setattr("app.tasks.reconcile_post.delay", lambda candidate: dispatched.append(candidate))
            asyncio.run(_reconcile_active())
            assert post_id in dispatched
            monkeypatch.setattr(UploadPostClient, "status", missing_status)
            asyncio.run(_reconcile_post(post_id))
            result = client.get(url, headers=headers)
        assert result.json()["status"] == "draft"
        assert set(cancelled) == {"job-instagram", "job-tiktok"}
        return

    result = client.post(f"{url}/publish", json={"mode": "now"}, headers=headers)
    assert result.status_code == 202, result.text
    asyncio.run(_publish_post(draft.json()["id"]))
    post = client.get(url, headers=headers).json()
    assert post["status"] == "partially_published"
    assert {row["platform"]: row["status"] for row in post["publications"]} == {
        "instagram": "published", "tiktok": "failed",
    }
    assert len(submissions) == 1
    assert submissions[0]["photos"][0][1] == "image/png"


@pytest.mark.parametrize("confirmed", [True, False])
async def test_cancel_after_earliest_time_preserves_the_provider_acknowledgement(confirmed):
    async def not_found(**kwargs):
        raise ProviderError("not_found", "Job no longer scheduled", 404)

    provider = SimpleNamespace(status=not_found)
    post = SimpleNamespace(publications=[])
    operation = {"kind": "cancel", "earliest_at": (datetime.now(UTC) - timedelta(minutes=2)).isoformat()}
    result = await observe_operation_job(
        provider, post, "job", operation,
        action_error=None if confirmed else ProviderError("not_found", "Job no longer scheduled", 404),
    )
    assert result == ("done" if confirmed else "unavailable")


def test_large_video_can_publish_now_but_cannot_be_scheduled(client, monkeypatch):
    monkeypatch.setattr(get_settings(), "storage_backend", "local")
    headers = creator_headers(client, "large-schedule@example.com")
    media = client.post("/v1/media", headers=headers, json={
        "filename": "video.mp4", "mime_type": "video/mp4", "size_bytes": 2_000_000_000,
    }).json()
    asyncio.run(mark_media_ready(media["id"]))
    draft = client.post("/v1/posts", headers=headers, json={
        "media_id": media["id"], "versions": [{"platform": "youtube", "caption": "Caption", "title": "Original title"}],
    })
    assert draft.status_code == 201, draft.text
    monkeypatch.setattr("app.tasks.publish_post.delay", lambda *_: None)
    url = f"/v1/posts/{draft.json()['id']}/publish"
    blocked = client.post(url, headers=headers, json={
        "mode": "scheduled", "scheduled_at": (datetime.now(UTC) + timedelta(hours=1)).isoformat(), "timezone": "UTC",
    })
    assert blocked.status_code == 422, blocked.text
    assert blocked.json()["code"] == "video_too_large_to_schedule"
    immediate = client.post(url, headers=headers, json={"mode": "now"})
    assert immediate.status_code == 202, immediate.text


async def test_large_r2_video_uses_a_signed_source_for_immediate_publishing(monkeypatch):
    class Storage:
        def __init__(self, _settings):
            pass

        async def presign_download(self, key, *, ttl_seconds):
            assert key == "source.mp4"
            assert ttl_seconds == 3600
            return "https://media.example/signed"

    monkeypatch.setattr("app.tasks.R2Storage", Storage)
    media = SimpleNamespace(storage_backend="r2", object_key="source.mp4", size_bytes=2_000_000_000)
    async with publication_video_source(media, scheduled=False) as source:
        assert source == "https://media.example/signed"
