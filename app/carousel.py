from datetime import datetime

from fastapi import HTTPException
from sqlalchemy import delete, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from .content import is_photo
from .models import MediaAsset, Post, PostCarouselMedia, utcnow

CAROUSEL_MEDIA_LOAD = selectinload(Post.carousel_items).joinedload(PostCarouselMedia.media)


def post_media_assets(post: Post, cover: MediaAsset | None = None) -> list[MediaAsset]:
    return [cover if cover is not None else post.media, *(
        item.media for item in getattr(post, "carousel_items", ())
    )]


def post_uses_media(media_id: str):
    return or_(Post.media_id == media_id, Post.carousel_items.any(PostCarouselMedia.media_id == media_id))


def retain_post_media_until(post: Post, deadline: datetime | None) -> None:
    post.media_retain_until = deadline
    for asset in post_media_assets(post):
        asset.delete_after = deadline


async def lock_post_assets(db: AsyncSession, user_id: str, ids: list[str]) -> list[MediaAsset]:
    assets = list(await db.scalars(
        select(MediaAsset)
        .where(MediaAsset.id.in_(ids), MediaAsset.user_id == user_id)
        .order_by(MediaAsset.id)
        .with_for_update()
        .execution_options(populate_existing=True)
    ))
    if len(assets) != len(ids):
        raise HTTPException(404, detail={"code": "media_not_found", "message": "Upload not found"})
    return assets


async def validate_carousel_selection(
    db: AsyncSession, user_id: str, cover_id: str, media_ids: list[str],
) -> list[MediaAsset]:
    if media_ids and (media_ids[0] != cover_id or len(set(media_ids)) != len(media_ids)):
        raise HTTPException(422, detail={
            "code": "invalid_carousel_order",
            "message": "Use each photo once and put the cover first.",
        })
    if len(media_ids) > 1:
        photos = await lock_post_assets(db, user_id, media_ids)
        if any(not is_photo(item) or item.purpose != "post" for item in photos):
            raise HTTPException(422, detail={
                "code": "carousel_requires_photos", "message": "Choose JPEG or PNG photos for a carousel.",
            })
        return photos
    return []


async def set_carousel_media(db: AsyncSession, post: Post, media_ids: list[str]) -> None:
    # Reordering only the secondary photos must also advance the parent
    # revision used to order API responses and realtime updates.
    post.updated_at = utcnow()
    await db.execute(delete(PostCarouselMedia).where(PostCarouselMedia.post_id == post.id))
    db.add_all(
        PostCarouselMedia(post_id=post.id, position=position, media_id=media_id)
        for position, media_id in enumerate(media_ids[1:], start=1)
    )
