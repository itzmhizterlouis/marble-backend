import hashlib
import json
import re
import shutil
import subprocess
from pathlib import Path

PHOTO_MIME_TYPES = {"image/jpeg", "image/png"}
PHOTO_MAX_BYTES = 4_000_000
MAX_CAROUSEL_PHOTOS = 10
PHOTO_MAX_PIXELS = 36_000_000
LARGE_VIDEO_BYTES = 500 * 1024 * 1024
MAX_SCHEDULED_VIDEO_BYTES = 500_000_000

CONTENT_RANGE = re.compile(r"^bytes (\d+)-(\d+)/(\d+)$")


def parse_content_range(value: str | None) -> tuple[int, int, int]:
    match = CONTENT_RANGE.match(value or "")
    if not match:
        raise ValueError("Content-Range must use bytes start-end/total")
    start, end, total = map(int, match.groups())
    if start < 0 or end < start or end >= total:
        raise ValueError("Invalid Content-Range bounds")
    return start, end, total


def append_chunk(path: Path, chunk: bytes, start: int, end: int, total: int, expected_offset: int) -> int:
    if start != expected_offset:
        raise ValueError(f"Expected byte offset {expected_offset}")
    if len(chunk) != end - start + 1:
        raise ValueError("Chunk length does not match Content-Range")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("ab") as handle:
        handle.write(chunk)
    next_offset = end + 1
    if next_offset > total:
        raise ValueError("Upload exceeds declared size")
    return next_offset


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def video_input_options(path: Path | str) -> list[str]:
    if str(path).startswith("https://"):
        # Only Reverb-generated R2 URLs enter this path. Do not let uploaded
        # manifests or external MOV tracks introduce additional fetches.
        return ["-f", "mov", "-enable_drefs", "0", "-use_absolute_path", "0",
                "-protocol_whitelist", "https,tls,tcp"]
    return []


def probe_video(path: Path | str) -> tuple[int, int, int]:
    executable = shutil.which("ffprobe")
    if not executable:
        raise RuntimeError("ffprobe is required to validate uploaded media")
    result = subprocess.run(
        [
            executable,
            "-v",
            "error",
            "-select_streams",
            "v:0",
            "-show_entries",
            "stream=width,height:format=duration",
            "-of",
            "json",
            *video_input_options(path),
            str(path),
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    payload = json.loads(result.stdout)
    stream = payload["streams"][0]
    return round(float(payload["format"]["duration"])), int(stream["width"]), int(stream["height"])


def photo_input_options(mime_type: str) -> list[str]:
    demuxer = {"image/jpeg": "jpeg_pipe", "image/png": "png_pipe"}[mime_type]
    return ["-protocol_whitelist", "file", "-f", demuxer]


def probe_photo(path: Path, mime_type: str) -> tuple[int, int]:
    signature = {"image/jpeg": b"\xff\xd8\xff", "image/png": b"\x89PNG\r\n\x1a\n"}[mime_type]
    with path.open("rb") as source:
        if source.read(len(signature)) != signature:
            raise ValueError("Photo type does not match the upload")
    result = subprocess.run(
        ["ffprobe", "-v", "error", *photo_input_options(mime_type), "-select_streams", "v:0",
         "-show_entries", "stream=codec_name,width,height", "-of", "json", str(path)],
        check=True, capture_output=True, text=True, timeout=30,
    )
    stream = json.loads(result.stdout)["streams"][0]
    if stream.get("codec_name") != {"image/jpeg": "mjpeg", "image/png": "png"}[mime_type]:
        raise ValueError("Photo type does not match the upload")
    width, height = int(stream["width"]), int(stream["height"])
    if width < 1 or height < 1 or width * height > PHOTO_MAX_PIXELS:
        raise ValueError("Photo dimensions exceed the allowed limit")
    return width, height


def render_photo_jpeg(path: Path, output: Path, mime_type: str, *, width: int, height: int) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        ["ffmpeg", "-y", "-xerror", *photo_input_options(mime_type), "-i", str(path),
         "-frames:v", "1", "-vf", f"scale={width}:{height}:force_original_aspect_ratio=decrease",
         "-map_metadata", "-1", "-q:v", "3", "-update", "1", str(output)],
        check=True, capture_output=True, timeout=60,
    )
    if not output.is_file() or not output.stat().st_size:
        raise ValueError("Photo could not be decoded")


def create_thumbnail(path: Path | str, output: Path) -> None:
    executable = shutil.which("ffmpeg")
    if not executable:
        raise RuntimeError("ffmpeg is required to create thumbnails")
    output.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        [
            executable,
            "-y",
            "-ss",
            "00:00:01",
            *video_input_options(path),
            "-i",
            str(path),
            "-frames:v",
            "1",
            "-vf",
            "scale=720:-2",
            str(output),
        ],
        check=True,
        capture_output=True,
        timeout=60,
    )
