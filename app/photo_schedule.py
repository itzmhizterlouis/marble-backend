"""Durable management of the provider jobs behind a shared photo schedule."""

from datetime import UTC, datetime, timedelta

from sqlalchemy.ext.asyncio import AsyncSession

from .carousel import retain_post_media_until
from .models import PlatformVersion, Post, Publication, utcnow
from .providers import ProviderError, UploadPostClient, upload_request_id

ABSENCE_GRACE = timedelta(minutes=2)
ACTIVE_PROVIDER_STATES = {"queued", "processing", "in_progress", "completed"}
STARTED_PUBLICATION_STATES = {"queued", "publishing", "published", "action_required"}


def utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def active_operation(post: Post) -> dict | None:
    operation = post.schedule_operation
    return operation if operation and not operation.get("error") else None


def reserve_photo_request(post: Post, publication: Publication) -> str:
    key = f"{post.id}:tiktok-photo" if publication.platform == "tiktok" else post.id
    return upload_request_id(key, post.schedule_revision)


def photo_operation(post: Post, kind: str, **details) -> dict:
    previous = post.schedule_operation or {}
    earliest = min(
        [utc(post.scheduled_at_utc)]
        + [datetime.fromisoformat(previous[key]) for key in ("earliest_at", "scheduled_at") if previous.get(key)]
        + [datetime.fromisoformat(value) for value in previous.get("job_times", {}).values()]
    )
    return {
        "kind": kind, "started_at": utcnow().isoformat(), "jobs": {},
        "earliest_at": earliest.isoformat(), "job_times": previous.get("job_times", {}), **details,
    }


def mark_cancelled(publication: Publication) -> None:
    publication.status = "failed"
    publication.error_code = "schedule_cancelled"
    publication.error_message = "This destination was cancelled."
    publication.provider_job_id = publication.provider_request_id = None


async def missing_job_result(
    db: AsyncSession, client: UploadPostClient, post: Post, targets: list[Publication],
    *, not_before: datetime,
) -> str:
    from .tasks import apply_provider_payload, normalized_results, recover_photo_schedule_job

    request_id = targets[0].provider_request_id or reserve_photo_request(post, targets[0])
    try:
        payload = await client.status(request_id=request_id)
    except ProviderError as exc:
        if exc.status_code != 404:
            return "pending"
        payload = {}
    if payload.get("status") in {"cancelled", "canceled"}:
        return "absent"
    job_id = payload.get("job_id")
    if not job_id:
        try:
            job_id = await recover_photo_schedule_job(db, client, post, {item.platform for item in targets})
        except ProviderError:
            return "pending"
    if job_id:
        for item in targets:
            item.provider_job_id = job_id
            item.provider_request_id = request_id
            item.error_code = item.error_message = None
    if normalized_results(payload):
        await apply_provider_payload(post, {**payload, "request_id": request_id})
    if any(item.status != "scheduled" for item in targets) or payload.get("status") in ACTIVE_PROVIDER_STATES:
        for item in targets:
            if item.status == "scheduled":
                item.status = "publishing"
        return "started"
    if job_id:
        return "found"
    if (payload and payload.get("status") != "failed") or utcnow() < not_before:
        return "pending"
    if utcnow() < utc(post.scheduled_at_utc):
        # The request and schedule are both absent before execution, after the
        # provider has had time to register the original request.
        return "absent"
    for item in targets:
        try:
            from .tasks import recover_publication_history
            if await recover_publication_history(post, item, client):
                return "started"
        except ProviderError:
            return "pending"
    # Once execution was possible, empty history is not proof of cancellation.
    return "unavailable"


async def observe_operation_job(
    client: UploadPostClient, post: Post, job_id: str, operation: dict, *,
    action_error: ProviderError | None = None,
) -> str:
    from .tasks import apply_provider_payload, normalized_results

    if operation["kind"] == "move":
        try:
            details = await client.schedule_details(job_id)
        except ProviderError as exc:
            if exc.status_code != 404:
                return "pending"
        else:
            actual = details.get("scheduled_date")
            try:
                if actual:
                    actual_time = utc(datetime.fromisoformat(actual))
                    operation["job_times"][job_id] = actual_time.isoformat()
                    if actual_time == datetime.fromisoformat(operation["scheduled_at"]):
                        return "done"
            except (TypeError, ValueError):
                pass
            if details.get("editable") is not False and utcnow() < datetime.fromisoformat(operation["scheduled_at"]):
                return "unavailable" if action_error and action_error.status_code in {400, 401, 403, 422} else "pending"
            if details.get("editable") is True:
                return "unavailable"
            if details.get("editable") is False:
                return "started"
    try:
        payload = await client.status(job_id=job_id)
    except ProviderError as exc:
        if exc.status_code != 404 or (action_error and action_error.status_code != 404):
            return "pending"
        if operation["kind"] != "move" and utcnow() < datetime.fromisoformat(operation["earliest_at"]):
            return "done"
        from .tasks import recover_publication_history
        targets = [item for item in post.publications if item.provider_job_id == job_id]
        try:
            started = [await recover_publication_history(post, item, client) for item in targets]
        except ProviderError:
            return "pending"
        if any(started):
            return "started"
        return "done" if action_error is None else "unavailable"
    if payload.get("status") in {"cancelled", "canceled"}:
        return "unavailable" if operation["kind"] == "move" else "done"
    if normalized_results(payload):
        await apply_provider_payload(post, {**payload, "job_id": job_id})
    if payload.get("status") in ACTIVE_PROVIDER_STATES | {"failed"} or any(
        item.provider_job_id == job_id and item.status != "scheduled"
        for item in post.publications
    ):
        for item in post.publications:
            if item.provider_job_id == job_id and item.status == "scheduled":
                item.status = "publishing"
        return "started"
    return "pending"


async def advance_photo_operation(db: AsyncSession, post: Post, client: UploadPostClient) -> None:
    from .tasks import derive_post_status

    saved = active_operation(post)
    if not saved:
        return
    operation = {**saved, "jobs": dict(saved.get("jobs", {})), "job_times": dict(saved.get("job_times", {}))}
    kind = operation["kind"]
    moving = kind == "move"
    started_at = datetime.fromisoformat(operation["started_at"])
    groups: dict[str, list[Publication]] = {}
    for item in post.publications:
        if item.status == "scheduled" and not item.provider_job_id:
            key = item.provider_request_id or reserve_photo_request(post, item)
            groups.setdefault(key, []).append(item)
    pending = False
    interrupted = any(item.status in STARTED_PUBLICATION_STATES for item in post.publications)

    for job_id in sorted({item.provider_job_id for item in post.publications if item.provider_job_id}):
        if job_id in operation["jobs"]:
            continue
        targets = [item for item in post.publications if item.provider_job_id == job_id]
        if any(item.status in STARTED_PUBLICATION_STATES for item in targets):
            outcome = "started"
        else:
            try:
                if moving:
                    if utcnow() >= datetime.fromisoformat(operation["scheduled_at"]):
                        raise ProviderError("schedule_time_passed", "The requested time has passed", 409)
                    result = await client.update_schedule(job_id, {
                        "scheduled_date": operation["scheduled_at"], "timezone": operation["timezone"],
                    })
                    returned_time = (result or {}).get("scheduled_date")
                    if returned_time:
                        try:
                            matched = utc(datetime.fromisoformat(returned_time)) == datetime.fromisoformat(operation["scheduled_at"])
                        except (TypeError, ValueError):
                            matched = False
                        if not matched:
                            raise ProviderError("schedule_time_unconfirmed", "Upload-Post returned a different schedule time")
                    outcome = "done"
                    operation["job_times"][job_id] = operation["scheduled_at"]
                else:
                    result = await client.cancel_schedule(job_id)
                    if utcnow() >= datetime.fromisoformat(operation["earliest_at"]) and not (result or {}).get("credits_refunded"):
                        outcome = await observe_operation_job(client, post, job_id, operation)
                    else:
                        outcome = "done"
            except ProviderError as exc:
                outcome = await observe_operation_job(client, post, job_id, operation, action_error=exc)
        if outcome == "pending":
            pending = True
            continue
        operation["jobs"][job_id] = outcome
        if not moving and outcome == "done":
            for item in targets:
                mark_cancelled(item)

    for targets in groups.values():
        if moving:
            pending = True
            continue
        outcome = await missing_job_result(db, client, post, targets, not_before=started_at + ABSENCE_GRACE)
        pending |= outcome in {"pending", "found"}
        interrupted |= outcome in {"started", "unavailable"}
        if outcome == "absent":
            for item in targets:
                mark_cancelled(item)

    post.status = derive_post_status(post)
    operation["interrupted"] = interrupted or saved.get("interrupted", False)
    if pending:
        if operation != saved:
            post.schedule_operation = operation
        return
    if operation["interrupted"] or any(result != "done" for result in operation["jobs"].values()):
        operation["error"] = (
            "Some destinations could not be moved. Check the destination results."
            if moving else "Some destinations could not be cancelled. Check the destination results."
        )
        post.schedule_operation = operation
        return
    post.schedule_operation = None
    if moving:
        post.scheduled_at_utc = datetime.fromisoformat(operation["scheduled_at"])
        post.schedule_timezone = operation["timezone"]
        return

    post.provider_job_id = post.provider_request_id = None
    post.publications.clear()
    post.scheduled_at_utc = None
    post.schedule_timezone = None
    post.status = "draft"
    post.publish_mode = None
    retain_post_media_until(post, utcnow() + timedelta(days=7))
    if kind == "replace":
        content = operation["content"]
        post.title = content["title"]
        post.caption = content["caption"]
        post.hashtags = content["hashtags"]
        post.content_format_version = content["content_format_version"]
        post.versions.clear()
        await db.flush()
        post.versions.extend(PlatformVersion(**version) for version in content["versions"])
        scheduled_at = datetime.fromisoformat(operation["scheduled_at"])
        if scheduled_at <= utcnow():
            post.schedule_operation = {**operation, "error": "The edited post is in drafts. Choose a new time to schedule it."}
            return
        post.scheduled_at_utc = scheduled_at
        post.schedule_timezone = operation["timezone"]
        post.status = post.publish_mode = "scheduled"
        post.schedule_revision += 1
        for version in post.versions:
            publication = Publication(platform=version.platform, status="scheduled")
            publication.provider_request_id = reserve_photo_request(post, publication)
            post.publications.append(publication)
