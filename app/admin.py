from __future__ import annotations

import re
from collections import Counter
from datetime import UTC, datetime, timedelta
from urllib.parse import quote

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from .config import get_settings
from .database import get_db
from .deps import get_current_user
from .entitlements import TRIAL_DAYS, TRIAL_EXTENSION_DAYS, resolve_billing_access
from .events import publish_realtime_event
from .models import (
    ClippingAccess,
    ComplimentaryGrant,
    EntitlementAuditEvent,
    FeatureFlag,
    MediaAsset,
    Post,
    Publication,
    PublicationMetricSnapshot,
    SocialConnection,
    Subscription,
    User,
    utcnow,
)
from .paystack import PaystackClient, PaystackError
from .providers import ProviderError, UploadPostClient

ADMIN_USERS_PAGE_SIZE = 20
CONNECTED_STATUSES = ("connected", "needs_selection")

router = APIRouter(prefix="/v1/admin", tags=["admin"])


class GrantIn(BaseModel):
    plan: str = Field(pattern="^(basic|pro)$")
    reason: str = Field(min_length=5, max_length=1000)


class ReasonIn(BaseModel):
    reason: str = Field(min_length=5, max_length=1000)


class TrialExtensionIn(BaseModel):
    reason: str = Field(min_length=5, max_length=1000)
    dry_run: bool = True


class AIFeatureIn(BaseModel):
    enabled: bool
    reason: str = Field(min_length=5, max_length=1000)


async def require_admin(user: User = Depends(get_current_user)) -> User:
    if user.email.casefold() not in get_settings().admin_email_set:
        raise HTTPException(status_code=403, detail={"code": "admin_required", "message": "Owner access required"})
    return user


def _connected_profile_url(connection: SocialConnection) -> str | None:
    if connection.status != "connected":
        return None

    platform = connection.platform
    page_id = connection.target_page_id or ""
    # Upload-Post's username is an opaque account identifier. Use the public
    # handle unless the platform provides a public URL based on a known ID.
    handle = (connection.handle or "").strip().removeprefix("@")
    if platform == "facebook":
        return f"https://www.facebook.com/{page_id}" if re.fullmatch(r"[0-9]+", page_id) else None
    if platform == "linkedin" and page_id:
        return f"https://www.linkedin.com/company/{page_id}/" if re.fullmatch(r"[0-9]+", page_id) else None
    if platform == "youtube":
        for identifier in (connection.provider_account_id, connection.username):
            if identifier and re.fullmatch(r"UC[A-Za-z0-9_-]{22}", identifier):
                return f"https://www.youtube.com/channel/{identifier}"
        if re.fullmatch(r"[\w.-]{3,30}", handle) and any(char.isalnum() for char in handle):
            return f"https://www.youtube.com/@{quote(handle, safe='')}"
        return None

    if platform == "instagram" and re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.]{0,29}", handle):
        return f"https://www.instagram.com/{handle}/"
    if platform == "tiktok" and re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.]{0,23}", handle):
        return f"https://www.tiktok.com/@{handle}"
    if platform == "x" and re.fullmatch(r"[A-Za-z0-9_]{1,15}", handle):
        return f"https://x.com/{handle}"
    if platform == "linkedin" and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]{2,99}", handle):
        return f"https://www.linkedin.com/in/{handle}/"
    return None


@router.get("/users")
async def list_users(
    q: str = Query(default="", max_length=160),
    page: int = Query(default=1, ge=1, le=100000),
    has_posts: bool = Query(default=False),
    has_connections: bool = Query(default=False),
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    del admin
    query = (
        select(User, func.count(Post.id).label("post_count"))
        .outerjoin(Post, Post.user_id == User.id)
        .group_by(User.id)
    )
    if q.strip():
        search = f"%{q.strip()}%"
        query = query.where(or_(User.email.ilike(search), User.name.ilike(search)))
    if has_posts:
        query = query.having(func.count(Post.id) > 0)
    if has_connections:
        query = query.where(
            select(SocialConnection.id)
            .where(
                SocialConnection.user_id == User.id,
                SocialConnection.status.in_(CONNECTED_STATUSES),
            )
            .exists()
        )
    matching = await db.scalar(select(func.count()).select_from(query.subquery())) or 0
    pages = max(1, -(-matching // ADMIN_USERS_PAGE_SIZE))
    page = min(page, pages)
    users = (
        await db.execute(
            query.order_by(User.created_at.desc(), User.id)
            .limit(ADMIN_USERS_PAGE_SIZE)
            .offset((page - 1) * ADMIN_USERS_PAGE_SIZE)
        )
    ).all()
    connected: dict[str, list[str]] = {}
    profile_urls: dict[str, dict[str, str]] = {}
    if users:
        rows = await db.scalars(
            select(SocialConnection)
            .where(
                SocialConnection.user_id.in_([user.id for user, _ in users]),
                SocialConnection.status.in_(CONNECTED_STATUSES),
            )
            .order_by(SocialConnection.platform)
        )
        for connection in rows:
            connected.setdefault(connection.user_id, []).append(connection.platform)
            if url := _connected_profile_url(connection):
                profile_urls.setdefault(connection.user_id, {})[connection.platform] = url
    totals = (
        await db.execute(
            select(func.count(User.id), func.count(User.id).filter(User.email_verified.is_(True)))
        )
    ).one()
    clipping_users = set(await db.scalars(select(ClippingAccess.user_id).where(ClippingAccess.enabled.is_(True))))
    return {
        "total_users": totals[0],
        "verified_users": totals[1],
        "matching_users": matching,
        "page": page,
        "pages": pages,
        "page_size": ADMIN_USERS_PAGE_SIZE,
        "items": [
            {
                "id": user.id,
                "name": user.name,
                "email": user.email,
                "email_verified": user.email_verified,
                "created_at": user.created_at,
                "post_count": post_count,
                "connected_platforms": connected.get(user.id, []),
                "connected_profile_urls": profile_urls.get(user.id, {}),
                "billing": (await resolve_billing_access(db, user)).payload(),
                "clipping_enabled": user.id in clipping_users,
            }
            for user, post_count in users
        ]
    }


@router.post("/users/{user_id}/complimentary-access")
async def grant_access(
    user_id: str,
    payload: GrantIn,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    target = await db.get(User, user_id)
    if not target:
        raise HTTPException(status_code=404, detail={"code": "user_not_found", "message": "Creator not found"})
    now = datetime.now(UTC)
    subscription = await db.scalar(
        select(Subscription)
        .where(Subscription.user_id == user_id, Subscription.status.in_(["active", "grace"]))
        .order_by(Subscription.created_at.desc())
    )
    paid_through = subscription.paid_through if subscription and subscription.paid_through else None
    if paid_through and paid_through.tzinfo is None:
        paid_through = paid_through.replace(tzinfo=UTC)
    starts_at = max(now, paid_through) if paid_through else now
    grant = ComplimentaryGrant(
        user_id=user_id,
        plan=payload.plan,
        starts_at=starts_at,
        ends_at=starts_at + timedelta(days=30),
        reason=payload.reason,
        granted_by_user_id=admin.id,
    )
    db.add(grant)
    db.add(
        EntitlementAuditEvent(
            user_id=user_id,
            actor_user_id=admin.id,
            action="complimentary_access_granted",
            reason=payload.reason,
            details={"plan": payload.plan, "starts_at": starts_at.isoformat(), "ends_at": grant.ends_at.isoformat()},
        )
    )
    if subscription:
        subscription.cancel_at_period_end = True
        subscription.cancelled_at = utcnow()
    await db.commit()
    if subscription and subscription.paystack_subscription_code and subscription.paystack_email_token:
        try:
            await PaystackClient().disable_subscription(subscription.paystack_subscription_code, subscription.paystack_email_token)
        except PaystackError:
            pass
    await publish_realtime_event(user_id, "billing.updated")
    return {"grant_id": grant.id, "starts_at": grant.starts_at, "ends_at": grant.ends_at, "plan": grant.plan}


@router.post("/users/{user_id}/trial-reset")
async def reset_trial(
    user_id: str,
    payload: ReasonIn,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    user = await db.get(User, user_id)
    if not user:
        raise HTTPException(status_code=404, detail={"code": "user_not_found", "message": "Creator not found"})
    user.trial_ends_at = utcnow() + timedelta(days=TRIAL_DAYS)
    db.add(
        EntitlementAuditEvent(
            user_id=user_id,
            actor_user_id=admin.id,
            action="trial_reset",
            reason=payload.reason,
            details={"trial_ends_at": user.trial_ends_at.isoformat()},
        )
    )
    await db.commit()
    await publish_realtime_event(user_id, "billing.updated")
    return {"message": f"Pro trial restarted for {TRIAL_DAYS} days"}


@router.get("/views-summary")
async def platform_views_summary(
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    """Latest lifetime views across every creator, using the same rules as each creator's Home total."""
    del admin
    from .analytics import (
        ANALYTICS_PLATFORMS,
        latest_publication_snapshots,
        summary_metric,
        usable_view_result,
    )

    publications = list(
        await db.scalars(
            select(Publication).where(
                Publication.status == "published", Publication.platform.in_(ANALYTICS_PLATFORMS)
            )
        )
    )
    ids = [publication.id for publication in publications]
    latest: dict = {}
    successful: dict = {}
    for start in range(0, len(ids), 500):
        chunk = ids[start : start + 500]
        latest.update(await latest_publication_snapshots(db, chunk))
        successful.update(await latest_publication_snapshots(db, chunk, successful=True))
    per_platform: dict[str, dict] = {}
    for publication in publications:
        result = usable_view_result(publication, latest.get(publication.id), successful.get(publication.id))
        if result is None:
            continue
        entry = per_platform.setdefault(
            publication.platform, {"platform": publication.platform, "views": 0, "posts": 0}
        )
        entry["views"] += result["metrics"][summary_metric(publication.platform)]
        entry["posts"] += 1
    platforms = sorted(per_platform.values(), key=lambda item: item["platform"])
    creators = await db.scalar(select(func.count(func.distinct(Post.user_id)))) or 0
    videos_uploaded = await db.scalar(select(func.count(MediaAsset.id)).where(MediaAsset.status == "ready")) or 0
    posts_created = await db.scalar(select(func.count(Post.id))) or 0
    posts_published = (
        await db.scalar(select(func.count(func.distinct(Publication.post_id))).where(Publication.status == "published"))
        or 0
    )
    return {
        "videos_uploaded": videos_uploaded,
        "posts_created": posts_created,
        "posts_published": posts_published,
        "total_views": sum(item["views"] for item in platforms),
        "counted_posts": sum(item["posts"] for item in platforms),
        "published_destinations": len(publications),
        "creators_with_posts": creators,
        "platforms": platforms,
    }


@router.get("/analytics-diagnostics")
async def analytics_diagnostics(
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    """Explain, per platform, why view totals may look small: missing readings, failures, metric names."""
    del admin
    from .analytics import (
        ANALYTICS_PLATFORMS,
        flatten_metrics,
        latest_publication_snapshots,
        usable_view_result,
    )

    publications = list(
        await db.scalars(
            select(Publication).where(
                Publication.status == "published", Publication.platform.in_(ANALYTICS_PLATFORMS)
            )
        )
    )
    ids = [publication.id for publication in publications]
    latest: dict = {}
    successful: dict = {}
    newest_available: dict = {}
    for start in range(0, len(ids), 500):
        chunk = ids[start : start + 500]
        latest.update(await latest_publication_snapshots(db, chunk))
        successful.update(await latest_publication_snapshots(db, chunk, successful=True))
        ranked = (
            select(
                PublicationMetricSnapshot.id,
                func.row_number()
                .over(
                    partition_by=PublicationMetricSnapshot.publication_id,
                    order_by=(PublicationMetricSnapshot.captured_at.desc(), PublicationMetricSnapshot.id.desc()),
                )
                .label("position"),
            )
            .where(
                PublicationMetricSnapshot.publication_id.in_(chunk),
                PublicationMetricSnapshot.provider_status == "available",
            )
            .subquery()
        )
        for snapshot in await db.scalars(
            select(PublicationMetricSnapshot)
            .join(ranked, ranked.c.id == PublicationMetricSnapshot.id)
            .where(ranked.c.position == 1)
        ):
            newest_available[snapshot.publication_id] = snapshot
    stats: dict[str, dict] = {
        platform: {
            "platform": platform, "published_posts": 0, "with_reading": 0, "no_reading_yet": 0,
            "reading_without_views": 0, "hidden": 0, "failed_refreshes": 0,
            "errors": Counter(), "metric_names": Counter(),
        }
        for platform in ANALYTICS_PLATFORMS
    }
    for publication in publications:
        row = stats[publication.platform]
        row["published_posts"] += 1
        newest = latest.get(publication.id)
        if publication.analytics_hidden_at is not None:
            row["hidden"] += 1
        if newest is None:
            row["no_reading_yet"] += 1
            continue
        if newest.provider_status != "available":
            row["failed_refreshes"] += 1
            row["errors"][(newest.error_message or "No message")[:140]] += 1
        seen = newest_available.get(publication.id)
        if seen is not None:
            raw = seen.raw_metrics if isinstance(seen.raw_metrics, dict) else {}
            container = raw.get("post_metrics") if isinstance(raw.get("post_metrics"), dict) else raw
            for name in {key for key in flatten_metrics(container) if "." not in key}:
                row["metric_names"][name] += 1
        if usable_view_result(publication, newest, successful.get(publication.id)) is not None:
            row["with_reading"] += 1
        elif seen is not None:
            row["reading_without_views"] += 1
    return {
        "platforms": [
            {
                **{key: value for key, value in row.items() if key not in {"errors", "metric_names"}},
                "errors": [{"message": message, "count": count} for message, count in row["errors"].most_common(4)],
                "metric_names": [{"name": name, "posts": count} for name, count in row["metric_names"].most_common(14)],
            }
            for row in stats.values()
            if row["published_posts"]
        ]
    }


@router.post("/trial-extension")
async def extend_all_trials(
    payload: TrialExtensionIn,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    """Give every verified trial creator who never paid (and was not extended yet) more Pro days."""
    now = utcnow()
    users = list(
        await db.scalars(
            select(User).where(
                User.email_verified.is_(True),
                User.trial_ends_at.is_not(None),
                User.trial_extended_at.is_(None),
                ~select(Subscription.id).where(Subscription.user_id == User.id).exists(),
            )
        )
    )
    extension = timedelta(days=TRIAL_EXTENSION_DAYS)
    active = expired = 0
    changes: list[tuple[User, datetime, datetime]] = []
    for user in users:
        ends = user.trial_ends_at if user.trial_ends_at.tzinfo else user.trial_ends_at.replace(tzinfo=UTC)
        if ends > now:
            active += 1
            new_end = ends + extension
        else:
            expired += 1
            new_end = now + extension
        changes.append((user, ends, new_end))
    summary = {"extra_days": TRIAL_EXTENSION_DAYS, "active": active, "expired": expired, "total": len(changes)}
    if payload.dry_run:
        return {**summary, "applied": False}
    for user, old_end, new_end in changes:
        user.trial_ends_at = new_end
        user.trial_extended_at = now
        db.add(
            EntitlementAuditEvent(
                user_id=user.id,
                actor_user_id=admin.id,
                action="trial_extended_bulk",
                reason=payload.reason,
                details={"previous_trial_ends_at": old_end.isoformat(), "trial_ends_at": new_end.isoformat(), "extra_days": TRIAL_EXTENSION_DAYS},
            )
        )
    await db.commit()
    if changes:
        from .tasks import send_trial_extension_emails

        send_trial_extension_emails.delay()
    return {**summary, "applied": True}


@router.post("/users/{user_id}/upload-post-profile/delete")
async def delete_upload_post_profile(
    user_id: str,
    payload: ReasonIn,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    user = await db.get(User, user_id)
    if not user:
        raise HTTPException(status_code=404, detail={"code": "user_not_found", "message": "Creator not found"})
    active = await db.scalar(
        select(func.count(Post.id)).where(
            Post.user_id == user_id, Post.status.in_(["scheduled", "queued", "publishing"])
        )
    )
    if active:
        raise HTTPException(
            status_code=409,
            detail={
                "code": "profile_in_use",
                "message": f"This creator has {active} scheduled or posting {'post' if active == 1 else 'posts'}. Cancel or let them finish first.",
            },
        )
    already_deleted = False
    try:
        await UploadPostClient().delete_profile(user.upload_post_profile)
    except ProviderError as exc:
        if exc.status_code != 404:
            raise HTTPException(
                status_code=502 if exc.status_code < 500 else exc.status_code,
                detail={"code": "profile_delete_failed", "message": f"Upload-Post did not delete the profile: {exc}"},
            ) from exc
        already_deleted = True
    connections = list(await db.scalars(select(SocialConnection).where(SocialConnection.user_id == user_id)))
    for row in connections:
        row.status = "disconnected"
        row.reauth_required = False
        row.provider_account_id = None
        row.username = row.handle = row.display_name = row.avatar_url = None
        row.capabilities = []
        row.connected_at = None
        row.target_page_id = None
    db.add(
        EntitlementAuditEvent(
            user_id=user_id,
            actor_user_id=admin.id,
            action="upload_post_profile_deleted",
            reason=payload.reason,
            details={"profile": user.upload_post_profile, "already_deleted": already_deleted},
        )
    )
    await db.commit()
    await publish_realtime_event(user_id, "connection.updated")
    return {
        "message": "Upload-Post profile was already gone; connections cleared"
        if already_deleted
        else "Upload-Post profile deleted and connections cleared"
    }


@router.patch("/features/ai")
async def update_ai_feature(
    payload: AIFeatureIn,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    flag = await db.get(FeatureFlag, "ai")
    if not flag:
        flag = FeatureFlag(key="ai")
        db.add(flag)
    flag.enabled = payload.enabled
    flag.updated_by_user_id = admin.id
    db.add(
        EntitlementAuditEvent(
            user_id=admin.id,
            actor_user_id=admin.id,
            action="ai_feature_updated",
            reason=payload.reason,
            details={"enabled": payload.enabled},
        )
    )
    await db.commit()
    return {"enabled": flag.enabled}
