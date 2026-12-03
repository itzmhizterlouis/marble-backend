import asyncio
from datetime import UTC, datetime, timedelta

import pytest
import respx
from httpx import Response
from test_api_flows import mark_media_ready, register, verify_and_connect

from app.config import get_settings
from app.database import SessionLocal
from app.models import MediaAsset
from app.providers import ProviderError, UploadPostClient
from app.tasks import _cleanup_media, _publish_post, _retry_platform


@pytest.fixture
def ignore_notifications(monkeypatch):
    async def ignore(*_):
        return None

    monkeypatch.setattr("app.tasks.queue_terminal_notification", ignore)


def creator(client, email, platforms=("instagram", "x")):
    auth = register(client, email)
    asyncio.run(verify_and_connect(email, platforms=platforms))
    return {"Authorization": f"Bearer {auth['access_token']}"}


def upload(client, headers, name, mime="image/jpeg", ready=True):
    result = client.post("/v1/media", headers=headers, json={
        "filename": name, "mime_type": mime, "size_bytes": 10,
    })
    assert result.status_code == 201, result.text
    media_id = result.json()["id"]
    if ready:
        asyncio.run(mark_media_ready(media_id))
    return media_id


def post_input(ids, platform="instagram"):
    return {
        "media_id": ids[0], "media_ids": ids,
        "versions": [{"platform": platform, "caption": "Carousel caption"}],
    }


def test_carousel_saves_order_and_protects_secondaries(client, monkeypatch):
    monkeypatch.setattr(get_settings(), "storage_backend", "local")
    headers = creator(client, "carousel-order@example.com")
    images = [upload(client, headers, f"{i}.jpg") for i in range(3)]
    draft = client.post("/v1/posts", headers=headers, json=post_input(images))
    assert draft.status_code == 201, draft.text
    url = f"/v1/posts/{draft.json()['id']}"
    assert [item["id"] for item in draft.json()["media_items"]] == images
    assert client.delete(f"/v1/media/{images[1]}", headers=headers).status_code == 409
    order = [images[2], images[0], images[1]]
    updated = client.patch(url, headers=headers, json=post_input(order))
    assert updated.status_code == 200, updated.text
    assert updated.json()["media"]["id"] == order[0]
    legacy_payload = post_input(order)
    del legacy_payload["media_ids"]
    assert client.patch(url, headers=headers, json=legacy_payload).status_code == 200
    assert [item["id"] for item in client.get(url, headers=headers).json()["media_items"]] == order
    cleared = client.patch(url, headers=headers, json={**legacy_payload, "media_ids": []})
    assert cleared.status_code == 200, cleared.text
    assert [item["id"] for item in cleared.json()["media_items"]] == order[:1]
    assert client.delete(f"/v1/media/{order[1]}", headers=headers).status_code == 200


def test_carousel_checks_ownership_type_readiness_and_platform_count(client, monkeypatch):
    monkeypatch.setattr(get_settings(), "storage_backend", "local")
    headers = creator(client, "carousel-validation@example.com")
    own = upload(client, headers, "one.jpg")
    other_headers = creator(client, "carousel-foreign@example.com")
    foreign = upload(client, other_headers, "two.jpg")
    video = upload(client, headers, "video.mp4", "video/mp4")
    assert client.post("/v1/posts", headers=headers, json=post_input([own, foreign])).status_code == 404
    assert client.post("/v1/posts", headers=headers, json=post_input([own, video])).status_code == 422
    assert client.post("/v1/posts", headers=headers, json=post_input([own, own])).status_code == 422
    assert client.post("/v1/posts", headers=headers, json=post_input([own, *map(str, range(10))])).status_code == 422
    others = [upload(client, headers, f"{i}.jpg", ready=i != 3) for i in range(4)]
    draft = client.post("/v1/posts", headers=headers, json=post_input([own, *others], "x"))
    assert draft.status_code == 201, draft.text
    url = f"/v1/posts/{draft.json()['id']}/publish"
    incomplete = client.post(url, headers=headers, json={"mode": "now"})
    assert incomplete.status_code == 409 and incomplete.json()["code"] == "media_not_ready"
    asyncio.run(mark_media_ready(others[-1]))
    blocked = client.post(url, headers=headers, json={"mode": "now"})
    assert blocked.status_code == 422, blocked.text
    assert "versions.x.media" in blocked.json()["field_errors"]


@pytest.mark.parametrize("scheduled", [False, True])
def test_carousel_worker_sends_all_photos_in_order(client, monkeypatch, scheduled):
    monkeypatch.setattr(get_settings(), "storage_backend", "local")
    email = f"carousel-worker-{str(scheduled).lower()}@example.com"
    headers = creator(client, email)
    images = [upload(client, headers, f"{i}.jpg") for i in range(3)]
    order = [images[2], images[0], images[1]]
    draft = client.post("/v1/posts", headers=headers, json=post_input(order))
    assert draft.status_code == 201, draft.text
    monkeypatch.setattr("app.tasks.publish_post.delay", lambda *_: None)
    submitted = []

    async def capture(self, **kwargs):
        submitted.append(kwargs)
        return {"job_id": "scheduled-carousel"} if scheduled else {
            "request_id": kwargs["request_id"], "results": [{"platform": "instagram", "success": True}],
        }

    monkeypatch.setattr(UploadPostClient, "publish_photo", capture)
    body = {"mode": "now"}
    if scheduled:
        body = {"mode": "scheduled", "scheduled_at": (datetime.now(UTC) + timedelta(hours=1)).isoformat(), "timezone": "UTC"}
    url = f"/v1/posts/{draft.json()['id']}"
    result = client.post(f"{url}/publish", headers=headers, json=body)
    assert result.status_code == 202, result.text
    assert client.patch(url, headers=headers, json=post_input(images)).status_code == 409
    asyncio.run(_publish_post(draft.json()["id"]))
    assert [path.stem for path, _ in submitted[0]["photos"]] == order
    assert client.get(url, headers=headers).json()["status"] == ("scheduled" if scheduled else "published")


def test_carousel_retry_keeps_the_same_order_and_only_sends_the_failed_destination(client, monkeypatch):
    monkeypatch.setattr(get_settings(), "storage_backend", "local")
    headers = creator(client, "carousel-retry@example.com")
    images = [upload(client, headers, f"{i}.jpg") for i in range(3)]
    order = [images[1], images[2], images[0]]
    body = post_input(order)
    body["versions"].append({"platform": "x", "caption": "Try this carousel"})
    draft = client.post("/v1/posts", headers=headers, json=body)
    assert draft.status_code == 201, draft.text
    post_id = draft.json()["id"]
    url = f"/v1/posts/{post_id}"
    monkeypatch.setattr("app.tasks.publish_post.delay", lambda *_: None)
    monkeypatch.setattr("app.tasks.retry_platform.delay", lambda *_: None)
    sent = []

    async def submit(self, **kwargs):
        platforms = [version["platform"] for version in kwargs["versions"]]
        sent.append(([path.stem for path, _ in kwargs["photos"]], set(platforms)))
        return {
            "request_id": kwargs["request_id"],
            "results": [{"platform": platform, "success": platform != "x" or len(sent) > 1} for platform in platforms],
        }

    async def history(self, **kwargs):
        return {"history": []}

    async def status(self, **kwargs):
        raise ProviderError("not_found", "Upload not found", 404)

    monkeypatch.setattr(UploadPostClient, "publish_photo", submit)
    monkeypatch.setattr(UploadPostClient, "upload_history", history)
    monkeypatch.setattr(UploadPostClient, "status", status)
    assert client.post(f"{url}/publish", headers=headers, json={"mode": "now"}).status_code == 202
    asyncio.run(_publish_post(post_id))
    assert client.post(f"{url}/publications/x/retry", headers=headers).status_code == 202
    asyncio.run(_retry_platform(post_id, "x"))
    assert sent == [(order, {"instagram", "x"}), (order, {"x"})]
    assert client.get(url, headers=headers).json()["status"] == "published"


def test_cleanup_keeps_every_photo_of_a_queued_carousel(client, monkeypatch):
    monkeypatch.setattr(get_settings(), "storage_backend", "local")
    headers = creator(client, "carousel-cleanup@example.com")
    photos = [upload(client, headers, f"{number}.jpg") for number in range(2)]
    draft = client.post("/v1/posts", headers=headers, json=post_input(photos))
    assert draft.status_code == 201, draft.text
    url = f"/v1/posts/{draft.json()['id']}"
    monkeypatch.setattr("app.tasks.publish_post.delay", lambda *_: None)
    assert client.post(f"{url}/publish", headers=headers, json={"mode": "now"}).status_code == 202

    async def set_expired_deadlines():
        async with SessionLocal() as db:
            for photo_id in photos:
                asset = await db.get(MediaAsset, photo_id)
                asset.delete_after = datetime.now(UTC) - timedelta(seconds=1)
            await db.commit()

    asyncio.run(set_expired_deadlines())
    asyncio.run(_cleanup_media())
    assert [item["status"] for item in client.get(url, headers=headers).json()["media_items"]] == ["ready", "ready"]


@respx.mock
async def test_provider_photo_parts_are_repeated_in_order(monkeypatch, tmp_path):
    settings = get_settings()
    monkeypatch.setattr(settings, "upload_post_api_key", "test")
    monkeypatch.setattr(settings, "upload_post_base_url", "https://provider.test/api")
    route = respx.post("https://provider.test/api/upload_photos").mock(return_value=Response(200, json={}))
    images = [tmp_path / "third.jpg", tmp_path / "first.png", tmp_path / "second.jpg"]
    for image in images:
        image.write_bytes(image.name.encode())
    await UploadPostClient().publish_photo(
        photos=[(image, "image/png" if image.suffix == ".png" else "image/jpeg") for image in images],
        profile="creator", post_id="post", revision=1, request_id="request",
        versions=[{"platform": "instagram", "caption": "Carousel"}],
        scheduled_at=None, timezone=None, facebook_page_id=None, linkedin_page_id=None,
    )
    body = route.calls.last.request.content
    assert body.count(b'name="photos[]"') == 3
    assert [body.index(f'filename="{image.name}"'.encode()) for image in images] == sorted(
        body.index(f'filename="{image.name}"'.encode()) for image in images
    )


def test_draft_key_and_media_patch_preserve_saved_copy_and_pending_uploads(client, monkeypatch):
    from uuid import uuid4

    monkeypatch.setattr(get_settings(), "storage_backend", "local")
    headers = creator(client, "carousel-resumable@example.com")
    other_headers = creator(client, "carousel-other-resumable@example.com")
    cover = upload(client, headers, "cover.jpg", ready=False)
    slide = upload(client, headers, "slide.png", "image/png")
    other_photo = upload(client, other_headers, "other.jpg")
    key = str(uuid4())
    original = {**post_input([cover, slide]), "draft_key": key}
    result = client.post("/v1/posts", headers=headers, json=original)
    assert result.status_code == 201, result.text
    url = f"/v1/posts/{result.json()['id']}"
    new_copy = {
        **original, "caption": "New shared caption", "hashtags": ["fresh"],
        "versions": [{"platform": "instagram", "caption": "Platform caption", "use_shared_caption": False}],
    }
    assert client.patch(url, headers=headers, json=new_copy).status_code == 200

    replay = client.post("/v1/posts", headers=headers, json=original)
    assert replay.json()["id"] == result.json()["id"]
    assert replay.json()["caption"] == "New shared caption"
    other = client.post("/v1/posts", headers=other_headers, json={
        **post_input([other_photo]), "draft_key": key,
    })
    assert other.status_code == 201, other.text
    assert other.json()["id"] != result.json()["id"]
    assert client.patch(f"{url}/media", headers=headers, json=post_input([slide, other_photo])).status_code == 404

    reordered = client.patch(f"{url}/media", headers=headers, json=post_input([slide, cover]))
    assert reordered.status_code == 200, reordered.text
    post = reordered.json()
    assert [item["id"] for item in post["media_items"]] == [slide, cover]
    assert [item["status"] for item in post["media_items"]] == ["ready", "uploading"]
    assert post["caption"] == "New shared caption"
    assert post["hashtags"] == ["fresh"]
    assert post["versions"][0]["caption"] == "Platform caption"
    assert client.post(f"{url}/publish", headers=headers, json={"mode": "now"}).status_code == 409


def test_shared_photo_remains_available_for_other_post_to_retry(client, monkeypatch, ignore_notifications):
    monkeypatch.setattr(get_settings(), "storage_backend", "local")
    headers = creator(client, "carousel-retention-review@example.com")
    cover_a, cover_b, shared = [upload(client, headers, f"{i}.jpg") for i in range(3)]
    monkeypatch.setattr("app.tasks.publish_post.delay", lambda *_: None)

    async def submit(self, **kwargs):
        return {
            "request_id": kwargs["request_id"],
            "results": [
                {"platform": version["platform"], "success": version["platform"] != "x"}
                for version in kwargs["versions"]
            ],
        }

    monkeypatch.setattr(UploadPostClient, "publish_photo", submit)

    def publish(body):
        draft = client.post("/v1/posts", headers=headers, json=body)
        assert draft.status_code == 201
        url = f"/v1/posts/{draft.json()['id']}"
        assert client.post(f"{url}/publish", headers=headers, json={"mode": "now"}).status_code == 202
        asyncio.run(_publish_post(draft.json()["id"]))
        return client.get(url, headers=headers).json()["status"]

    async def set_due_for_cleanup():
        async with SessionLocal() as db:
            asset = await db.get(MediaAsset, shared)
            asset.delete_after = datetime.now(UTC) - timedelta(seconds=1)
            await db.commit()

    first = post_input([cover_a, shared])
    first["versions"].append({"platform": "x", "caption": "Try this carousel"})
    assert publish(first) == "partially_published"
    assert publish(post_input([cover_b, shared])) == "published"
    asyncio.run(set_due_for_cleanup())
    asyncio.run(_cleanup_media())

    async def read_status():
        async with SessionLocal() as db:
            return (await db.get(MediaAsset, shared)).status

    assert asyncio.run(read_status()) == "ready"


def test_failed_photo_cannot_reset_attempt_tracking_via_publish(client, monkeypatch, ignore_notifications):
    monkeypatch.setattr(get_settings(), "storage_backend", "local")
    headers = creator(client, "carousel-failure-tracking@example.com")
    photos = [upload(client, headers, f"{i}.jpg") for i in range(2)]
    draft = client.post("/v1/posts", headers=headers, json=post_input(photos))
    assert draft.status_code == 201, draft.text
    post_id = draft.json()["id"]
    url = f"/v1/posts/{post_id}"
    monkeypatch.setattr("app.tasks.publish_post.delay", lambda *_: None)

    async def submit(self, **kwargs):
        return {"request_id": kwargs["request_id"], "results": [{
            "platform": "instagram", "success": False, "error": "provider error",
        }]}

    monkeypatch.setattr(UploadPostClient, "publish_photo", submit)
    assert client.post(f"{url}/publish", headers=headers, json={"mode": "now"}).status_code == 202
    asyncio.run(_publish_post(post_id))
    assert client.get(url, headers=headers).json()["status"] == "failed"
    repost = client.post(f"{url}/publish", headers=headers, json={"mode": "now"})
    assert repost.status_code == 409
    assert repost.json()["code"] == "retry_destination_required"


@pytest.mark.parametrize("previous_attempt", ["key_in_use", "key_too_old"])
def test_photo_submission_ambiguity_keeps_provider_tracking(client, monkeypatch, previous_attempt):
    monkeypatch.setattr(get_settings(), "storage_backend", "local")
    headers = creator(client, f"carousel-{previous_attempt}@example.com")
    photos = [upload(client, headers, f"{i}.jpg") for i in range(2)]
    draft = client.post("/v1/posts", headers=headers, json=post_input(photos))
    assert draft.status_code == 201
    post_id = draft.json()["id"]
    url = f"/v1/posts/{post_id}"
    monkeypatch.setattr("app.tasks.publish_post.delay", lambda *_: None)
    assert client.post(f"{url}/publish", headers=headers, json={"mode": "now"}).status_code == 202

    calls = []

    async def still_processing(self, **kwargs):
        calls.append(kwargs["request_id"])
        raise ProviderError("IDEMPOTENCY_KEY_IN_USE", "Request is still being processed", 409)

    monkeypatch.setattr(UploadPostClient, "publish_photo", still_processing)
    if previous_attempt == "key_too_old":
        monkeypatch.setattr("app.tasks.utcnow", lambda: datetime.now(UTC) + timedelta(hours=24))
    asyncio.run(_publish_post(post_id))
    post = client.get(url, headers=headers).json()
    assert post["status"] == "publishing"
    assert post["publications"][0]["status"] == "publishing"
    assert bool(calls) == (previous_attempt == "key_in_use")
