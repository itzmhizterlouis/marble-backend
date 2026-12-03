from __future__ import annotations

import hashlib
import hmac
import time
import uuid
from contextlib import ExitStack
from pathlib import Path

import httpx

from .config import get_settings


class ProviderError(RuntimeError):
    def __init__(self, code: str, message: str, status_code: int = 502):
        super().__init__(message)
        self.code = code
        self.status_code = status_code


def upload_request_id(post_id: str, revision: int) -> str:
    """Return the stable provider request ID for one logical submission."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"marble:{post_id}:{revision}"))


def upload_idempotency_key(post_id: str, revision: int) -> str:
    return f"marble:{post_id}:{revision}"


class UploadPostClient:
    def __init__(self) -> None:
        self.settings = get_settings()

    def _headers(self, **extra: str) -> dict[str, str]:
        if not self.settings.upload_post_api_key:
            raise ProviderError("provider_not_configured", "Upload-Post API key is not configured", 503)
        return {"Authorization": f"Apikey {self.settings.upload_post_api_key}", **extra}

    async def _json(self, method: str, path: str, **kwargs) -> dict:
        analytics_request = path.startswith(("/analytics/", "/uploadposts/post-analytics", "/uploadposts/total-impressions"))
        if analytics_request:
            from .analytics_runtime import pace_analytics
            await pace_analytics()
        try:
            async with httpx.AsyncClient(base_url=self.settings.upload_post_base_url, timeout=40) as client:
                response = await client.request(
                    method, path, headers=self._headers(**kwargs.pop("headers", {})), **kwargs
                )
        except httpx.HTTPError as exc:
            raise ProviderError("provider_unavailable", "Upload-Post is temporarily unavailable", 503) from exc
        if analytics_request:
            from .analytics_runtime import observe_analytics_limits
            observe_analytics_limits(response)
        if response.is_error:
            try:
                body = response.json()
                message = body.get("message") or body.get("error") or response.text
                code = body.get("error_code") or f"provider_http_{response.status_code}"
            except ValueError:
                message, code = response.text, f"provider_http_{response.status_code}"
            raise ProviderError(code, message, response.status_code)
        try:
            payload = response.json()
        except ValueError as exc:
            raise ProviderError("provider_invalid_response", "Upload-Post returned an invalid response") from exc
        if not isinstance(payload, dict):
            raise ProviderError("provider_invalid_response", "Upload-Post returned an invalid response")
        return payload

    async def verify_account(self) -> dict:
        return await self._json("GET", "/uploadposts/me")

    async def create_profile(self, username: str) -> dict:
        return await self._json("POST", "/uploadposts/users", json={"username": username})

    async def delete_profile(self, username: str) -> dict:
        return await self._json("DELETE", "/uploadposts/users", json={"username": username})

    async def get_profile(self, username: str) -> dict:
        return await self._json("GET", f"/uploadposts/users/{username}")

    async def connection_access_url(self, username: str, platform: str, redirect_url: str) -> str:
        generated = await self._json(
            "POST",
            "/uploadposts/users/generate-jwt",
            json={
                "username": username,
                "redirect_url": redirect_url,
                "platforms": [platform],
                "show_calendar": False,
                "logo_image": f"{self.settings.frontend_url}/assets/reverb-logo-v2.jpg",
                "redirect_button_text": "Return to Reverb",
                "connect_title": f"Connect {platform.title()} to Reverb",
                "connect_description": (
                    "Reverb uses Upload-Post to securely manage this publishing connection. "
                    "Authorize only the account you want Reverb to publish to."
                ),
            },
        )
        access_url = generated.get("access_url")
        if not access_url:
            raise ProviderError("provider_invalid_response", "Upload-Post did not return a connection URL")
        return access_url

    async def connection_url(self, username: str, platform: str, redirect_url: str) -> str:
        """Return Upload-Post's hosted connection URL without bypassing its mobile OAuth bounce."""
        return await self.connection_access_url(username, platform, redirect_url)

    async def facebook_pages(self, username: str) -> list[dict]:
        body = await self._json("GET", "/uploadposts/facebook/pages", params={"profile": username})
        return body.get("pages", [])

    @staticmethod
    def _generic_upload_title(versions: list[dict], youtube_title: str) -> str:
        """Preserve a full caption in Upload-Post's shared fallback field."""
        if len(versions) == 1:
            return youtube_title
        for version in versions:
            if version.get("platform") == "youtube":
                continue
            caption = str(version.get("caption") or "").strip()
            if caption:
                return caption
        return youtube_title

    async def tiktok_settings(self, profile: str) -> dict:
        return await self._json("GET", "/uploadposts/tiktok/settings", params={"profile": profile})

    async def publish_photo(
        self,
        *,
        profile: str,
        photos: list[tuple[Path, str]],
        post_id: str,
        revision: int,
        versions: list[dict],
        scheduled_at: str | None,
        timezone: str | None,
        facebook_page_id: str | None,
        linkedin_page_id: str | None,
        request_id: str,
        idempotency_key: str | None = None,
    ) -> dict:
        data: dict[str, str | list[str]] = {
            "user": profile,
            "external_id": post_id,
            "request_id": request_id,
            "async_upload": "true",
            "platform[]": [version["platform"] for version in versions],
        }
        for version in versions:
            platform, caption = version["platform"], version["caption"]
            if platform == "tiktok":
                data["tiktok_description"] = caption
                if version.get("title"):
                    data["tiktok_title"] = version["title"]
                data["privacy_level"] = version["photo_privacy_level"]
            elif platform == "facebook":
                data["facebook_description"] = caption
                data["facebook_media_type"] = "POSTS"
                if facebook_page_id:
                    data["facebook_page_id"] = facebook_page_id
            elif platform == "linkedin":
                data["linkedin_description"] = caption
                if linkedin_page_id:
                    data["target_linkedin_page_id"] = linkedin_page_id
            else:
                data[f"{platform}_title"] = caption
                if platform == "x":
                    data["x_long_text_as_post"] = "false"
        if scheduled_at:
            data["scheduled_date"] = scheduled_at
            if timezone:
                data["timezone"] = timezone
        try:
            with ExitStack() as files:
                parts = [
                    ("photos[]", (path.name, files.enter_context(path.open("rb")), mime_type))
                    for path, mime_type in photos
                ]
                result = await self._json(
                    "POST", "/upload_photos", data=data,
                    files=parts,
                    headers={
                        "Idempotency-Key": idempotency_key or upload_idempotency_key(post_id, revision),
                        "X-Request-Id": request_id,
                    },
                )
                if not isinstance(result, dict):
                    raise ValueError("Expected an Upload-Post response object")
                return result
        except OSError as exc:
            raise ProviderError("media_unavailable", "The photo file is unavailable", 503) from exc
        except ValueError as exc:
            raise ProviderError("provider_invalid_response", "Awaiting confirmation from Upload-Post") from exc

    async def publish_video(
        self,
        *,
        profile: str,
        video_path: Path | str,
        post_id: str,
        revision: int,
        versions: list[dict],
        scheduled_at: str | None,
        timezone: str | None,
        facebook_page_id: str | None,
        request_id: str | None = None,
    ) -> dict:
        platforms = [version["platform"] for version in versions]
        youtube = next((item for item in versions if item["platform"] == "youtube"), None)
        youtube_title = str((youtube or {}).get("title") or "").strip()
        if youtube and not youtube_title:
            raise ProviderError("youtube_title_required", "YouTube requires a title", 422)
        data: dict[str, str | list[str]] = {
            "user": profile,
            "external_id": post_id,
            "async_upload": "true",
            "platform[]": platforms,
        }
        if youtube:
            # Upload-Post requires a generic title when YouTube is selected,
            # but it can also become another destination's caption. Preserve
            # the complete fallback: the 100-character YouTube title limit
            # belongs to youtube_title, not to this shared caption. Keep each
            # platform's explicit title/description below for customized copy.
            data["title"] = self._generic_upload_title(versions, youtube_title)
        request_id = request_id or upload_request_id(post_id, revision)
        data["request_id"] = request_id
        for version in versions:
            platform = version["platform"]
            if platform == "youtube":
                data["youtube_title"] = youtube_title
                data["youtube_description"] = version["caption"]
            elif platform == "linkedin":
                # Full post copy belongs in commentary, not the 400-unit media title.
                data["linkedin_description"] = version["caption"]
                data["linkedin_title"] = "Video"
            elif platform == "x":
                data["x_title"] = version["caption"]
                data["x_long_text_as_post"] = "false"
            elif platform == "facebook":
                if version.get("title"):
                    data["facebook_title"] = version["title"]
                data["facebook_description"] = version["caption"]
                data["facebook_media_type"] = "REELS"
            else:
                data[f"{platform}_title"] = version["caption"]
        if facebook_page_id:
            data["facebook_page_id"] = facebook_page_id
        if scheduled_at:
            data["scheduled_date"] = scheduled_at
            if timezone:
                data["timezone"] = timezone
        headers = self._headers(
            **{
                "Idempotency-Key": upload_idempotency_key(post_id, revision),
                "X-Request-Id": request_id,
            }
        )
        try:
            async with httpx.AsyncClient(base_url=self.settings.upload_post_base_url, timeout=None) as client:
                if isinstance(video_path, str):
                    # A short-lived R2 URL lets the provider fetch large videos directly.
                    response = await client.post(
                        "/upload", headers=headers, data=data, files={"video": (None, video_path)},
                    )
                else:
                    with video_path.open("rb") as video:
                        mime_type = "video/quicktime" if video_path.suffix.lower() == ".mov" else "video/mp4"
                        response = await client.post(
                            "/upload",
                            headers=headers,
                            data=data,
                            files={"video": (video_path.name, video, mime_type)},
                        )
        except (httpx.HTTPError, OSError) as exc:
            raise ProviderError("provider_unavailable", "Upload-Post is temporarily unavailable", 503) from exc
        if response.is_error:
            try:
                body = response.json()
            except ValueError:
                body = {}
            message = body.get("message") or body.get("error") or response.text
            if isinstance(video_path, str):
                message = "Upload-Post could not accept this video"
            raise ProviderError(body.get("error_code", "publish_failed"), message, response.status_code)
        return response.json()

    async def status(self, *, request_id: str | None = None, job_id: str | None = None) -> dict:
        params = {"request_id": request_id} if request_id else {"job_id": job_id}
        return await self._json("GET", "/uploadposts/status", params=params)

    async def upload_history(self, *, external_id: str, platform: str) -> dict:
        return await self._json("GET", "/uploadposts/history", params={
            "external_id": external_id, "platform": platform, "limit": 100,
        })

    async def retry(
        self,
        *,
        request_id: str | None = None,
        job_id: str | None = None,
        idempotency_key: str | None = None,
    ) -> dict:
        payload = {"request_id": request_id} if request_id else {"job_id": job_id}
        headers = {"Idempotency-Key": idempotency_key} if idempotency_key else {}
        return await self._json(
            "POST", "/uploadposts/posts/retry", json=payload, headers=headers
        )

    async def update_schedule(self, job_id: str, payload: dict) -> dict:
        result = await self._json("PATCH", f"/uploadposts/schedule/{job_id}", json=payload)
        if result.get("success") is False:
            raise ProviderError("provider_invalid_response", "Upload-Post did not confirm the schedule change")
        return result

    async def schedule_details(self, job_id: str) -> dict:
        return await self._json("GET", f"/uploadposts/schedule/{job_id}")

    async def list_schedules(self, profile: str, start: str, end: str) -> dict:
        return await self._json("GET", "/uploadposts/schedule", params={
            "profile_username": profile, "from": start, "to": end,
        })

    async def cancel_schedule(self, job_id: str) -> dict:
        result = await self._json("DELETE", f"/uploadposts/schedule/{job_id}")
        if result.get("success") is False:
            raise ProviderError("provider_invalid_response", "Upload-Post did not confirm cancellation")
        return result

    async def profile_analytics(
        self,
        profile: str,
        platforms: list[str],
        *,
        facebook_page_id: str | None = None,
        days: int = 30,
    ) -> dict:
        params: dict[str, str | int] = {
            "platforms": ",".join(platforms),
            "days": max(1, min(days, 365)),
        }
        if facebook_page_id:
            params["page_id"] = facebook_page_id
        return await self._json("GET", f"/analytics/{profile}", params=params)

    async def total_exposure(
        self,
        profile: str,
        *,
        period: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        metrics: list[str] | None = None,
        platforms: list[str] | None = None,
        breakdown: bool = True,
    ) -> dict:
        params: dict[str, str] = {"breakdown": str(breakdown).lower()}
        if start_date and end_date:
            params["start_date"] = start_date
            params["end_date"] = end_date
        elif period:
            params["period"] = period
        else:
            params["period"] = "last_month"
        if platforms:
            params["platform"] = ",".join(platforms)
        if metrics:
            params["metrics"] = ",".join(metrics)
        return await self._json("GET", f"/uploadposts/total-impressions/{profile}", params=params)

    async def post_analytics(
        self,
        *,
        request_id: str | None = None,
        platform: str | None = None,
        platform_post_id: str | None = None,
        profile: str | None = None,
        cached: bool = False,
    ) -> dict:
        if cached:
            path = "/uploadposts/post-analytics/cached"
        elif request_id:
            path = f"/uploadposts/post-analytics/{request_id}"
        else:
            path = "/uploadposts/post-analytics"
        params = {
            key: value
            for key, value in {
                "platform": platform,
                "platform_post_id": platform_post_id,
                "user": profile,
            }.items()
            if value
        }
        return await self._json("GET", path, params=params)

    async def analytics_metric_definitions(self) -> dict:
        return await self._json("GET", "/uploadposts/platform-metrics")


def verify_upload_post_signature(
    body: bytes,
    signature: str | None,
    timestamp: str | None,
    *,
    tolerance_seconds: int = 300,
) -> bool:
    secret = get_settings().upload_post_webhook_secret
    if not secret or not signature or not timestamp:
        return False
    try:
        signed_at = int(timestamp)
    except ValueError:
        return False
    if abs(time.time() - signed_at) > tolerance_seconds:
        return False
    signed_payload = timestamp.encode() + b"." + body
    expected = hmac.new(secret.encode(), signed_payload, hashlib.sha256).hexdigest()
    supplied = signature.removeprefix("sha256=")
    return hmac.compare_digest(expected, supplied)
