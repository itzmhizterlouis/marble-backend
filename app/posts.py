from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from celery.exceptions import CeleryError
from fastapi import APIRouter, BackgroundTasks, Depends, Header, HTTPException, Query, Response
from kombu.exceptions import OperationalError as BrokerError
from pydantic import BaseModel
from sqlalchemy import delete, func, select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from .carousel import (
    CAROUSEL_MEDIA_LOAD,
    lock_post_assets,
    post_media_assets,
    post_uses_media,
    set_carousel_media,
    validate_carousel_selection,
)
from .content import (
    ContentValidationError,
    compile_and_validate,
    is_photo,
    normalize_hashtags,
    validate_post_media,
)
from .database import get_db
from .deps import get_current_user, require_verified_user
from .entitlements import (
    require_capability,
    resolve_billing_access,
    upgrade_required,
)
from .events import publish_post_event
from .media import MAX_SCHEDULED_VIDEO_BYTES
from .media_routes import media_out
from .models import GeneratedClip, MediaAsset, PlatformVersion, Post, Publication, SocialConnection, User
from .notifications import queue_terminal_notification
from .photo_schedule import active_operation, photo_operation, reserve_photo_request
from .providers import ProviderError, UploadPostClient
from .schemas import (
    BulkDeleteFailureOut,
    BulkDeleteIn,
    BulkDeleteOut,
    MessageOut,
    PostCreateIn,
    PostListOut,
    PostMediaIn,
    PostOut,
    PostUpsertIn,
    PublicationOut,
    PublishIn,
    ScheduleUpdateIn,
    VersionIn,
)
from .subtitle_routes import validate_subtitle_selection
from .subtitles import selected_video
from .tasks import (
    cancel_provider_schedules,
    derive_post_status,
    has_pending_schedule_submission,
    publish_post,
    reconcile_post,
    retry_platform,
    unclaimed_photo_platforms,
)

router = APIRouter(prefix="/v1/posts", tags=["posts"])
logger = logging.getLogger(__name__)
POST_OPTIONS = (
    selectinload(Post.media),
    CAROUSEL_MEDIA_LOAD,
    selectinload(Post.versions),
    selectinload(Post.publications),
)


def normalize_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def validate_schedule(value: datetime | None, timezone: str | None) -> datetime:
    if not value or not timezone:
        raise HTTPException(
            status_code=422,
            detail={"code": "schedule_required", "message": "Choose a date, time and timezone"},
        )
    try:
        ZoneInfo(timezone)
    except ZoneInfoNotFoundError as exc:
        raise HTTPException(
            status_code=422, detail={"code": "invalid_timezone", "message": "Use a valid IANA timezone"}
        ) from exc
    utc_value = normalize_utc(value)
    now = datetime.now(UTC)
    if utc_value < now + timedelta(minutes=10):
        raise HTTPException(
            status_code=422,
            detail={"code": "schedule_too_soon", "message": "Schedule at least 10 minutes from now"},
        )
    if utc_value > now + timedelta(days=365):
        raise HTTPException(
            status_code=422,
            detail={"code": "schedule_too_far", "message": "Schedule within the next 365 days"},
        )
    return utc_value


def post_out(post: Post) -> PostOut:
    operation = post.schedule_operation or {}
    pending = active_operation(post)
    return PostOut(
        id=post.id,
        subtitle_job_id=post.subtitle_job_id,
        media=media_out(post.media),
        media_items=[media_out(asset) for asset in post_media_assets(post)],
        title=post.title,
        caption=post.caption,
        hashtags=post.hashtags or [],
        content_format_version=post.content_format_version or 1,
        status=post.status,
        publish_mode=post.publish_mode,
        scheduled_at=post.scheduled_at_utc,
        schedule_timezone=post.schedule_timezone,
        provider_job_id=post.provider_job_id,
        can_edit_schedule=post.status == "scheduled" and not has_pending_schedule_submission(post),
        can_cancel_schedule=can_cancel_photo_schedule(post) if is_photo(post.media) else (
            post.status == "scheduled" and not has_pending_schedule_submission(post)
        ),
        schedule_operation=("updating" if pending["kind"] in {"move", "replace"} else "cancelling") if pending else None,
        schedule_operation_error=operation.get("error"),
        versions=[
            VersionIn(
                platform=item.platform,
                caption=item.caption,
                title=item.title,
                use_shared_caption=item.use_shared_caption,
                options=item.options or {},
            )
            for item in post.versions
        ],
        publications=[
            PublicationOut(
                platform=item.platform,
                status=item.status,
                attempts=item.attempts,
                url=item.url,
                error_code=item.error_code,
                error_message=item.error_message,
                fallback_to_inbox=item.fallback_to_inbox,
                published_at=item.published_at,
                submitted_caption=item.submitted_caption,
                submitted_title=item.submitted_title,
                submitted_hashtags=item.submitted_hashtags,
                scheduled_at=(
                    operation.get("job_times", {}).get(item.provider_job_id)
                    if item.status == "scheduled"
                    else None
                ),
            )
            for item in post.publications
        ],
        created_at=post.created_at,
        updated_at=post.updated_at,
    )


def can_cancel_photo_schedule(post: Post) -> bool:
    pending = active_operation(post)
    return (
        post.publish_mode == "scheduled"
        and any(item.status == "scheduled" for item in post.publications)
        and not (pending and pending["kind"] == "cancel")
    )


async def owned_post(
    db: AsyncSession, user: User, post_id: str, *, lock: bool = False, nowait: bool = False,
) -> Post:
    query = (
        select(Post)
        .where(Post.id == post_id, Post.user_id == user.id)
        .options(*POST_OPTIONS)
        .execution_options(populate_existing=True)
    )
    if lock or nowait:
        query = query.with_for_update(nowait=nowait)
    try:
        post = await db.scalar(query)
    except DBAPIError as exc:
        if not nowait or getattr(exc.orig, "sqlstate", None) != "55P03":
            raise
        raise HTTPException(409, detail={
            "code": "schedule_busy",
            "message": "Reverb is still processing this post. Try again in a moment.",
        }) from exc
    if not post:
        raise HTTPException(status_code=404, detail={"code": "post_not_found", "message": "Post not found"})
    return post


def validate_versions(
    payload: PostUpsertIn | ScheduleUpdateIn, *, for_publish: bool = False
) -> list[VersionIn]:
    versions = payload.versions or []
    if not versions:
        if for_publish:
            raise HTTPException(
                status_code=422,
                detail={"code": "platform_required", "message": "Choose at least one platform"},
            )
        return []
    platforms = [item.platform for item in versions]
    if len(platforms) != len(set(platforms)):
        raise HTTPException(
            status_code=422, detail={"code": "duplicate_platform", "message": "Each platform can appear once"}
        )
    return versions


def normalize_payload_hashtags(payload: PostUpsertIn | ScheduleUpdateIn) -> None:
    if payload.hashtags is None:
        return
    try:
        payload.hashtags = normalize_hashtags(payload.hashtags)
    except ContentValidationError as exc:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "content_validation_failed",
                "message": "Check the highlighted content fields",
                "field_errors": exc.field_errors,
            },
        ) from exc


def validate_publish_input(payload: PostUpsertIn, media: MediaAsset | None = None, *, photo_count: int = 1) -> None:
    versions = validate_versions(payload, for_publish=True)
    try:
        if media is not None:
            validate_post_media(media, versions, photo_count=photo_count)
        compile_and_validate(
            shared_caption=payload.caption,
            hashtags=payload.hashtags,
            versions=versions,
            content_format_version=payload.content_format_version,
            photo=is_photo(media),
        )
    except ContentValidationError as exc:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "content_validation_failed",
                "message": "Check the highlighted content fields",
                "field_errors": exc.field_errors,
            },
        ) from exc


def validate_scheduled_media(media: MediaAsset) -> None:
    if not is_photo(media) and media.size_bytes > MAX_SCHEDULED_VIDEO_BYTES:
        raise HTTPException(
            422,
            detail={"code": "video_too_large_to_schedule", "message": "Choose a smaller video to schedule, or post now."},
        )


async def replace_versions(db: AsyncSession, post: Post, versions: list[VersionIn]) -> None:
    await db.execute(delete(PlatformVersion).where(PlatformVersion.post_id == post.id))
    for item in versions:
        db.add(
            PlatformVersion(
                post_id=post.id,
                platform=item.platform,
                caption=item.caption.strip(),
                title=item.title.strip() if item.title else None,
                use_shared_caption=item.use_shared_caption,
                options=item.options,
            )
        )
    await db.flush()


@router.post("", response_model=PostOut, status_code=201)
async def create_post(
    payload: PostCreateIn,
    background_tasks: BackgroundTasks,
    user: User = Depends(require_verified_user),
    db: AsyncSession = Depends(get_db),
):
    draft_key = str(payload.draft_key) if payload.draft_key else None
    if draft_key:
        await db.scalar(select(User.id).where(User.id == user.id).with_for_update(key_share=True))
        existing_id = await db.scalar(select(Post.id).where(
            Post.user_id == user.id, Post.draft_key == draft_key,
        ))
        if existing_id:
            return post_out(await owned_post(db, user, existing_id))
    await require_capability(db, user, "publish")
    normalize_payload_hashtags(payload)
    versions = validate_versions(payload)
    media = await db.scalar(
        select(MediaAsset).where(MediaAsset.id == payload.media_id, MediaAsset.user_id == user.id)
    )
    if not media:
        raise HTTPException(
            status_code=404,
            detail={"code": "media_not_found", "message": "Upload not found"},
        )
    if media.purpose == "clipping":
        raise HTTPException(409, detail={"code": "clipping_source_not_publishable", "message": "Choose a generated clip to publish, rather than the long source video"})
    if await db.scalar(select(GeneratedClip.id).where(GeneratedClip.media_id == media.id).limit(1)):
        raise HTTPException(409, detail={"code": "clip_draft_required", "message": "Use Post clip in Clips to open this video's existing draft"})
    if media.status == "failed" and not (draft_key and is_photo(media)):
        raise HTTPException(
            status_code=409,
            detail={"code": "media_failed", "message": "This video could not be processed"},
        )
    await validate_subtitle_selection(db, user, media.id, payload.subtitle_job_id)
    if payload.media_ids is not None:
        await validate_carousel_selection(db, user.id, media.id, payload.media_ids)
    post = Post(
        subtitle_job_id=payload.subtitle_job_id,
        user_id=user.id,
        media_id=media.id,
        draft_key=draft_key,
        title=payload.title.strip(),
        caption=payload.caption.strip(),
        hashtags=payload.hashtags,
        content_format_version=payload.content_format_version,
    )
    db.add(post)
    await db.flush()
    if payload.media_ids is not None:
        await set_carousel_media(db, post, payload.media_ids)
    await replace_versions(db, post, versions)
    await db.commit()
    if draft_key:
        background_tasks.add_task(publish_post_event, user.id, post.id)
    return post_out(await owned_post(db, user, post.id))


async def editable_post(db: AsyncSession, user: User, post_id: str) -> Post:
    post = await owned_post(db, user, post_id, lock=True)
    access = await resolve_billing_access(db, user)
    if not access.capabilities["publish"] and access.trial_post_id != post.id:
        raise upgrade_required("publish")
    if post.status not in {"draft", "cancelled"}:
        raise HTTPException(
            status_code=409,
            detail={"code": "post_locked", "message": "Use schedule editing for a scheduled post"},
        )
    return post


async def validate_draft_cover(
    db: AsyncSession, post: Post, media: MediaAsset,
) -> None:
    if await db.scalar(select(GeneratedClip.id).where(GeneratedClip.post_id == post.id).limit(1)):
        raise HTTPException(409, detail={"code": "clip_media_locked", "message": "Keep this generated clip with its post. Create a new post to use another video."})
    if media.purpose == "clipping":
        raise HTTPException(409, detail={"code": "clipping_source_not_publishable", "message": "Choose a generated clip to publish"})
    if await db.scalar(select(GeneratedClip.id).where(GeneratedClip.media_id == media.id).limit(1)):
        raise HTTPException(409, detail={"code": "clip_draft_required", "message": "Use Post clip in Clips to open this video's existing draft"})


@router.patch("/{post_id}/media", response_model=PostOut)
async def update_post_media(
    post_id: str,
    payload: PostMediaIn,
    background_tasks: BackgroundTasks,
    user: User = Depends(require_verified_user),
    db: AsyncSession = Depends(get_db),
):
    post = await editable_post(db, user, post_id)
    ids = payload.media_ids if payload.media_ids is not None else [payload.media_id]
    photos = await validate_carousel_selection(db, user.id, payload.media_id, ids)
    if photos:
        cover = next(photo for photo in photos if photo.id == payload.media_id)
    else:
        cover, = await lock_post_assets(db, user.id, [payload.media_id])
        if not is_photo(cover) or cover.purpose != "post":
            raise HTTPException(422, detail={
                "code": "carousel_requires_photos", "message": "Choose JPEG or PNG photos for a carousel.",
            })
    if post.media_id != payload.media_id:
        await validate_draft_cover(db, post, cover)
    post.media_id = payload.media_id
    post.subtitle_job_id = None
    post.status = "draft"
    await set_carousel_media(db, post, ids)
    await db.commit()
    background_tasks.add_task(publish_post_event, user.id, post.id)
    return post_out(await owned_post(db, user, post.id))


@router.patch("/{post_id}", response_model=PostOut)
async def update_post(
    post_id: str,
    payload: PostUpsertIn,
    user: User = Depends(require_verified_user),
    db: AsyncSession = Depends(get_db),
):
    normalize_payload_hashtags(payload)
    versions = validate_versions(payload)
    post = await editable_post(db, user, post_id)
    cover_changed = post.media_id != payload.media_id
    if cover_changed:
        media = await db.scalar(
            select(MediaAsset).where(
                MediaAsset.id == payload.media_id,
                MediaAsset.user_id == user.id,
            )
        )
        if not media:
            raise HTTPException(
                status_code=404,
                detail={"code": "media_not_found", "message": "Upload not found"},
            )
        await validate_draft_cover(db, post, media)
        if media.status == "failed":
            raise HTTPException(
                status_code=409,
                detail={"code": "media_failed", "message": "This video could not be processed"},
            )
    if payload.media_ids is not None:
        await validate_carousel_selection(db, user.id, payload.media_id, payload.media_ids)
    if cover_changed:
        post.media_id = payload.media_id
    if payload.media_ids is not None or cover_changed:
        await set_carousel_media(db, post, payload.media_ids or [])
    await validate_subtitle_selection(db, user, payload.media_id, payload.subtitle_job_id)
    post.subtitle_job_id = payload.subtitle_job_id
    post.title, post.caption, post.hashtags = payload.title.strip(), payload.caption.strip(), payload.hashtags
    post.content_format_version = payload.content_format_version
    post.status = "draft"
    await replace_versions(db, post, versions)
    await db.commit()
    return post_out(await owned_post(db, user, post.id))


class SubtitleSelectionIn(BaseModel):
    subtitle_job_id: str | None = None


@router.patch("/{post_id}/subtitles", response_model=PostOut)
async def select_subtitles(post_id: str, payload: SubtitleSelectionIn,
                           user: User = Depends(require_verified_user), db: AsyncSession = Depends(get_db)):
    post = await owned_post(db, user, post_id, lock=True)
    if post.status not in {"draft", "cancelled"}:
        raise HTTPException(409, detail={"code": "post_locked", "message": "Subtitles can only change on a draft"})
    await validate_subtitle_selection(db, user, post.media_id, payload.subtitle_job_id)
    post.subtitle_job_id = payload.subtitle_job_id
    await db.commit()
    await publish_post_event(user.id, post.id)
    return post_out(post)


@router.get("", response_model=PostListOut)
async def list_posts(
    status: str = Query(default="all", pattern="^(all|published|failed|scheduled|draft|analytics)$"),
    limit: int = Query(default=50, ge=1, le=100),
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    query = (
        select(Post)
        .where(Post.user_id == user.id)
        .options(*POST_OPTIONS)
        .order_by(Post.created_at.desc())
        .limit(limit)
    )
    if status == "published":
        query = query.where(Post.status == "published")
    elif status == "failed":
        query = query.where(Post.status.in_(["failed", "partially_published"]))
    elif status == "scheduled":
        query = query.where(Post.status == "scheduled")
    elif status == "draft":
        query = query.where(Post.status.in_(["draft", "cancelled"]))
    elif status == "analytics":
        query = query.where(Post.publications.any(Publication.status == "published"))
    posts = list(await db.scalars(query))
    return PostListOut(items=[post_out(post) for post in posts])


@router.get("/{post_id}", response_model=PostOut)
async def get_post(post_id: str, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    return post_out(await owned_post(db, user, post_id))


@router.post("/{post_id}/publish", response_model=PostOut, status_code=202)
async def publish(
    post_id: str,
    payload: PublishIn,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    user: User = Depends(require_verified_user),
    db: AsyncSession = Depends(get_db),
):
    post = await owned_post(db, user, post_id, lock=True)
    access = await resolve_billing_access(db, user)
    if not access.capabilities["publish"] and access.trial_post_id != post.id:
        raise upgrade_required("publish", message="Your free trial has ended. Choose a plan to continue")
    if payload.mode == "scheduled" and not access.capabilities["schedule"]:
        raise upgrade_required("schedule", message="Scheduling is available on Basic and Pro")
    if active_operation(post) or post.status not in {"draft", "cancelled", "failed"}:
        return post_out(post)
    if is_photo(post.media) and post.status == "failed" and any(
        item.provider_request_id or item.provider_job_id
        or (item.attempts and item.error_code != "schedule_not_registered")
        for item in post.publications
    ):
        raise HTTPException(409, detail={
            "code": "retry_destination_required",
            "message": "Retry a destination from the post details so Reverb can check whether it already posted.",
        })
    assets = post_media_assets(post)
    if is_photo(post.media):
        assets = await lock_post_assets(db, user.id, [asset.id for asset in assets])
    if any(asset.status != "ready" for asset in assets):
        raise HTTPException(
            status_code=409,
            detail={"code": "media_not_ready", "message": "Finish uploading all media before publishing"},
        )
    publish_input = PostUpsertIn(
            media_id=post.media_id,
            title=post.title,
            caption=post.caption,
            hashtags=post.hashtags or [],
            content_format_version=post.content_format_version or 1,
            versions=[
                VersionIn(
                    platform=item.platform,
                    caption=item.caption,
                    title=item.title,
                    use_shared_caption=item.use_shared_caption,
                    options=item.options or {},
                )
                for item in post.versions
            ],
    )
    try:
        video = await selected_video(db, post)
    except ProviderError as exc:
        raise HTTPException(exc.status_code, detail={"code": exc.code, "message": str(exc)}) from exc
    validate_publish_input(publish_input, video, photo_count=len(assets))
    selected = {item.platform for item in post.versions}
    connections = list(
        await db.scalars(
            select(SocialConnection).where(
                SocialConnection.user_id == user.id, SocialConnection.platform.in_(selected)
            )
        )
    )
    ready = {item.platform for item in connections if item.status == "connected" and not item.reauth_required}
    isolated = {"tiktok"} if is_photo(video) and selected - {"tiktok"} else set()
    missing = sorted(selected - ready - isolated)
    if missing:
        raise HTTPException(
            status_code=409,
            detail={"code": "accounts_not_connected", "message": f"Reconnect: {', '.join(missing)}"},
        )
    if payload.mode == "scheduled":
        validate_scheduled_media(video)
        post.scheduled_at_utc = validate_schedule(payload.scheduled_at, payload.timezone)
        post.schedule_timezone = payload.timezone
        post.status = "scheduled"
    else:
        post.scheduled_at_utc = None
        post.schedule_timezone = None
        post.status = "queued"
    post.publish_mode = payload.mode
    post.schedule_operation = None
    if is_photo(video) and not any(item.provider_request_id or item.provider_job_id for item in post.publications):
        post.provider_request_id = post.provider_job_id = None
    post.schedule_revision += 1
    await db.execute(delete(Publication).where(Publication.post_id == post.id))
    for version in post.versions:
        publication = Publication(
            post_id=post.id,
            platform=version.platform,
            status="scheduled" if payload.mode == "scheduled" else "queued",
        )
        if payload.mode == "scheduled" and is_photo(video):
            publication.provider_request_id = reserve_photo_request(post, publication)
        db.add(publication)
    await db.commit()
    try:
        publish_post.delay(post.id)
    except (CeleryError, BrokerError) as exc:
        if payload.mode == "scheduled" and is_photo(video):
            await publish_post_event(user.id, post.id)
            return post_out(await owned_post(db, user, post.id))
        if payload.mode == "scheduled":
            post.status = "draft"
            post.publish_mode = None
            post.scheduled_at_utc = None
            post.schedule_timezone = None
            await db.execute(delete(Publication).where(Publication.post_id == post.id))
        else:
            post.status = "failed"
            for publication in post.publications:
                publication.status = "failed"
                publication.error_code = "queue_unavailable"
                publication.error_message = "Publishing queue is unavailable"
            await queue_terminal_notification(db, post)
        await db.commit()
        await publish_post_event(user.id, post.id)
        raise HTTPException(
            status_code=503,
            detail={"code": "queue_unavailable", "message": "Publishing queue is unavailable; retry safely"},
        ) from exc
    await publish_post_event(user.id, post.id)
    return post_out(await owned_post(db, user, post.id))


async def queue_photo_schedule(db: AsyncSession, post: Post, kind: str, **details) -> None:
    post.schedule_operation = photo_operation(post, kind, **details)
    await db.commit()


def wake_photo_schedule_worker(post_id: str) -> None:
    try:
        reconcile_post.apply_async(args=[post_id], retry=False)
    except (CeleryError, BrokerError, OSError):
        # The periodic reconciliation task will find the committed operation.
        logger.warning("Could not immediately dispatch photo schedule operation for %s", post_id)


@router.patch("/{post_id}/schedule", response_model=PostOut, responses={202: {"model": PostOut}})
async def update_schedule(
    post_id: str,
    payload: ScheduleUpdateIn,
    response: Response,
    background_tasks: BackgroundTasks,
    user: User = Depends(require_verified_user),
    db: AsyncSession = Depends(get_db),
):
    await require_capability(db, user, "schedule")
    post = await owned_post(db, user, post_id, nowait=True)
    if post.status != "scheduled":
        raise HTTPException(
            status_code=409,
            detail={
                "code": "schedule_already_started",
                "message": "This post has already started publishing",
            },
        )
    if has_pending_schedule_submission(post):
        raise HTTPException(
            status_code=409,
            detail={
                "code": "schedule_submission_pending",
                "message": "The schedule is still being registered. Try again in a moment",
            },
        )
    has_content_changes = any(
        value is not None
        for value in (
            payload.title,
            payload.caption,
            payload.hashtags,
            payload.versions,
            payload.content_format_version,
        )
    )
    scheduled_at = validate_schedule(
        payload.scheduled_at or post.scheduled_at_utc, payload.timezone or post.schedule_timezone
    )
    timezone = payload.timezone or post.schedule_timezone
    client = UploadPostClient()
    try:
        if not has_content_changes:
            if is_photo(post.media):
                await queue_photo_schedule(
                    db, post, "move", scheduled_at=scheduled_at.isoformat(), timezone=timezone,
                )
                response.status_code = 202
                background_tasks.add_task(wake_photo_schedule_worker, post.id)
                return post_out(post)
            await client.update_schedule(
                post.provider_job_id, {"scheduled_date": scheduled_at.isoformat(), "timezone": timezone},
            )
            post.scheduled_at_utc, post.schedule_timezone = scheduled_at, timezone
        else:
            normalize_payload_hashtags(payload)
            versions = (
                validate_versions(payload)
                if payload.versions is not None
                else [
                    VersionIn(
                        platform=item.platform,
                        caption=item.caption,
                        title=item.title,
                        use_shared_caption=item.use_shared_caption,
                        options=item.options,
                    )
                    for item in post.versions
                ]
            )
            next_input = PostUpsertIn(
                media_id=post.media_id,
                title=payload.title if payload.title is not None else post.title,
                caption=payload.caption if payload.caption is not None else post.caption,
                hashtags=payload.hashtags if payload.hashtags is not None else (post.hashtags or []),
                versions=versions,
                content_format_version=(
                    payload.content_format_version
                    if payload.content_format_version is not None
                    else (post.content_format_version or 1)
                ),
            )
            try:
                video = await selected_video(db, post)
            except ProviderError as exc:
                raise HTTPException(exc.status_code, detail={"code": exc.code, "message": str(exc)}) from exc
            validate_publish_input(next_input, video, photo_count=len(post_media_assets(post)))
            validate_scheduled_media(video)
            if is_photo(video):
                await queue_photo_schedule(
                    db, post, "replace", scheduled_at=scheduled_at.isoformat(), timezone=timezone,
                    content=next_input.model_dump(include={
                        "title", "caption", "hashtags", "content_format_version", "versions",
                    }),
                )
                response.status_code = 202
                background_tasks.add_task(wake_photo_schedule_worker, post.id)
                return post_out(post)
            await cancel_provider_schedules(db, post, client)
            if payload.title is not None:
                post.title = payload.title.strip()
            if payload.caption is not None:
                post.caption = payload.caption.strip()
            if payload.hashtags is not None:
                post.hashtags = payload.hashtags
            if payload.content_format_version is not None:
                post.content_format_version = payload.content_format_version
            if payload.versions is not None:
                await replace_versions(db, post, versions)
            post.scheduled_at_utc, post.schedule_timezone = scheduled_at, timezone
            post.provider_job_id = post.provider_request_id = None
            post.schedule_revision += 1
            await db.execute(delete(Publication).where(Publication.post_id == post.id))
            for version in versions:
                db.add(Publication(post_id=post.id, platform=version.platform, status="scheduled"))
            await db.commit()
            try:
                publish_post.delay(post.id)
            except CeleryError as exc:
                post.status = "draft"
                post.publish_mode = None
                post.scheduled_at_utc = None
                post.schedule_timezone = None
                await db.execute(delete(Publication).where(Publication.post_id == post.id))
                await db.commit()
                await publish_post_event(user.id, post.id)
                raise HTTPException(
                    status_code=503,
                    detail={
                        "code": "queue_unavailable",
                        "message": "The schedule was not recreated; your post is safely back in drafts",
                    },
                ) from exc
    except ProviderError as exc:
        if exc.status_code in {400, 404, 409}:
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "schedule_already_started",
                    "message": "This post has already started publishing",
                },
            ) from exc
        raise HTTPException(
            status_code=exc.status_code, detail={"code": exc.code, "message": str(exc)}
        ) from exc
    await db.commit()
    await publish_post_event(user.id, post.id)
    return post_out(await owned_post(db, user, post.id))


@router.delete("/{post_id}/schedule", response_model=PostOut, responses={202: {"model": PostOut}})
async def cancel_schedule(
    post_id: str,
    response: Response,
    background_tasks: BackgroundTasks,
    user: User = Depends(require_verified_user),
    db: AsyncSession = Depends(get_db),
):
    await require_capability(db, user, "schedule")
    post = await owned_post(db, user, post_id, nowait=True)
    if is_photo(post.media):
        pending = active_operation(post)
        if pending and pending["kind"] == "cancel":
            response.status_code = 202
            return post_out(post)
        if can_cancel_photo_schedule(post):
            await queue_photo_schedule(db, post, "cancel")
            response.status_code = 202
            background_tasks.add_task(wake_photo_schedule_worker, post.id)
            return post_out(post)
    if post.status != "scheduled":
        raise HTTPException(
            status_code=409,
            detail={
                "code": "schedule_already_started",
                "message": "This post has already started publishing",
            },
        )
    if has_pending_schedule_submission(post):
        raise HTTPException(
            status_code=409,
            detail={
                "code": "schedule_submission_pending",
                "message": "The schedule is still being registered. Try again in a moment",
            },
        )
    try:
        await cancel_provider_schedules(db, post, UploadPostClient())
    except ProviderError as exc:
        raise HTTPException(
            status_code=409 if exc.status_code in {400, 404} else exc.status_code,
            detail={
                "code": "schedule_already_started" if exc.status_code in {400, 404} else exc.code,
                "message": str(exc),
            },
        ) from exc
    post.status = "draft"
    post.publish_mode = None
    post.scheduled_at_utc = None
    post.schedule_timezone = None
    post.provider_job_id = None
    post.provider_request_id = None
    post.media.delete_after = datetime.now(UTC) + timedelta(days=7)
    await db.execute(delete(Publication).where(Publication.post_id == post.id))
    await db.commit()
    await publish_post_event(user.id, post.id)
    return post_out(await owned_post(db, user, post.id))


@router.post("/{post_id}/publications/{platform}/retry", response_model=PostOut, status_code=202)
async def retry_publication(
    post_id: str,
    platform: str,
    user: User = Depends(require_verified_user),
    db: AsyncSession = Depends(get_db),
):
    post = await owned_post(db, user, post_id, lock=True)
    if active_operation(post):
        raise HTTPException(409, detail={"code": "schedule_operation_pending", "message": "Wait for the schedule update to finish."})
    access = await resolve_billing_access(db, user)
    if not access.capabilities["publish"] and access.trial_post_id != post.id:
        raise upgrade_required("publish")
    publication = next((item for item in post.publications if item.platform == platform), None)
    if not publication or publication.error_code == "schedule_cancelled" or publication.status not in {"failed", "action_required"}:
        raise HTTPException(
            status_code=409,
            detail={"code": "publication_not_retryable", "message": "This destination does not need a retry"},
        )
    assets = post_media_assets(post)
    if is_photo(post.media):
        assets = await lock_post_assets(db, user.id, [asset.id for asset in assets])
        if any(asset.status != "ready" for asset in assets):
            raise HTTPException(409, detail={
                "code": "media_not_ready", "message": "The photos are no longer available to retry.",
            })
    scheduled_retry = post.status == "scheduled"
    if not scheduled_retry and is_photo(post.media) and unclaimed_photo_platforms(post):
        raise HTTPException(409, detail={
            "code": "publish_pending",
            "message": "Wait for Reverb to finish sending the other destinations before retrying.",
        })
    if scheduled_retry:
        await require_capability(db, user, "schedule")
        if (
            not is_photo(post.media) or has_pending_schedule_submission(post)
            or publication.provider_request_id or publication.provider_job_id
        ):
            raise HTTPException(409, detail={
                "code": "schedule_pending",
                "message": "Wait until Reverb has confirmed the scheduled destinations before retrying.",
            })
        validate_schedule(post.scheduled_at_utc, post.schedule_timezone)
    publication.status = "scheduled" if scheduled_retry else "queued"
    publication.error_code = "retry_pending"
    publication.error_message = None
    post.status = derive_post_status(post)
    post.schedule_revision += 1
    if scheduled_retry:
        publication.provider_request_id = reserve_photo_request(post, publication)
    await db.commit()
    try:
        retry_platform.delay(post.id, platform)
    except (CeleryError, BrokerError, OSError) as exc:
        if is_photo(post.media):
            await publish_post_event(user.id, post.id)
            return post_out(await owned_post(db, user, post.id))
        publication.status = "failed"
        publication.error_code = "queue_unavailable"
        publication.error_message = "Publishing queue is unavailable"
        post.status = derive_post_status(post)
        await queue_terminal_notification(db, post)
        await db.commit()
        await publish_post_event(user.id, post.id)
        raise HTTPException(
            status_code=503,
            detail={"code": "queue_unavailable", "message": "Retry later; completed posts were not changed"},
        ) from exc
    await publish_post_event(user.id, post.id)
    return post_out(await owned_post(db, user, post.id))


async def remove_post(db: AsyncSession, user: User, post_id: str) -> None:
    post = await owned_post(db, user, post_id, nowait=True)
    if is_photo(post.media) and can_cancel_photo_schedule(post):
        await queue_photo_schedule(db, post, "cancel")
    if active_operation(post) or (is_photo(post.media) and post.status == "scheduled"):
        raise HTTPException(409, detail={
            "code": "schedule_cancellation_pending",
            "message": "Reverb is still confirming cancellation. Delete the post when cancellation is complete.",
        })
    attempts = max((item.attempts for item in post.publications), default=0)
    has_provider_reference = bool(post.provider_request_id or post.provider_job_id)
    if post.status == "publishing" or (
        post.status == "queued" and (attempts > 0 or has_provider_reference)
    ):
        raise HTTPException(
            status_code=409,
            detail={
                "code": "post_publishing",
                "message": "This post has started publishing and cannot be deleted yet",
            },
        )
    if post.status == "scheduled":
        if not has_pending_schedule_submission(post):
            try:
                await cancel_provider_schedules(db, post, UploadPostClient())
            except ProviderError as exc:
                raise HTTPException(
                    status_code=409,
                    detail={"code": "schedule_already_started", "message": str(exc)},
                ) from exc
        elif attempts > 0:
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "schedule_submission_pending",
                    "message": "This schedule is still being registered and cannot be deleted yet",
                },
            )

    assets = post_media_assets(post)
    await db.delete(post)
    await db.flush()
    for asset in sorted(assets, key=lambda item: item.id):
        remaining_uses = await db.scalar(select(func.count(Post.id)).where(post_uses_media(asset.id)))
        if not remaining_uses:
            asset.delete_after = datetime.now(UTC) + timedelta(hours=24)
    await db.commit()
    await publish_post_event(user.id, post_id, "post.deleted")


@router.post("/bulk-delete", response_model=BulkDeleteOut)
async def bulk_delete_posts(
    payload: BulkDeleteIn,
    user: User = Depends(require_verified_user),
    db: AsyncSession = Depends(get_db),
):
    access = await resolve_billing_access(db, user)
    deleted_ids: list[str] = []
    failures: list[BulkDeleteFailureOut] = []
    for post_id in sorted(payload.post_ids):
        try:
            if not access.capabilities["publish"] and access.trial_post_id != post_id:
                raise upgrade_required("publish", message="Choose a plan to manage additional posts")
            await remove_post(db, user, post_id)
            deleted_ids.append(post_id)
        except HTTPException as exc:
            await db.rollback()
            detail = exc.detail if isinstance(exc.detail, dict) else {}
            failures.append(
                BulkDeleteFailureOut(
                    post_id=post_id,
                    code=str(detail.get("code", "delete_failed")),
                    message=str(detail.get("message", "Post could not be deleted")),
                )
            )
    return BulkDeleteOut(deleted_ids=deleted_ids, failures=failures)


@router.delete("/{post_id}", response_model=MessageOut)
async def delete_post(
    post_id: str, user: User = Depends(require_verified_user), db: AsyncSession = Depends(get_db)
):
    access = await resolve_billing_access(db, user)
    if not access.capabilities["publish"] and access.trial_post_id != post_id:
        raise upgrade_required("publish", message="Choose a plan to manage additional posts")
    await remove_post(db, user, post_id)
    return MessageOut(message="Post deleted")
