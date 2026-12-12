"""Inbound & outbound media handling for Feishu Card 2.0."""

from __future__ import annotations

import asyncio
import io
import logging
import mimetypes
from pathlib import Path
from typing import Any, Optional

from gateway.platforms.base import (
    cache_audio_from_bytes_async,
    cache_document_from_bytes_async,
    cache_image_from_bytes_async,
    validate_inbound_media_size,
)
from gateway.platforms.helpers import platform_http_client

try:
    from gateway.platforms.base import cache_video_from_bytes_async
except ImportError:  # pragma: no cover - older Hermes builds
    cache_video_from_bytes_async = None

logger = logging.getLogger(__name__)

_FEISHU_FILE_TYPE_MAP = {
    ".opus": "opus",
    ".ogg": "opus",
    ".amr": "opus",
    ".mp4": "mp4",
    ".mov": "mp4",
    ".pdf": "pdf",
    ".doc": "doc",
    ".docx": "doc",
    ".xls": "xls",
    ".xlsx": "xls",
    ".ppt": "ppt",
    ".pptx": "ppt",
}


_AUDIO_EXT_MIME_MAP = {
    ".ogg": "audio/ogg", ".opus": "audio/ogg", ".oga": "audio/ogg", ".mp3": "audio/mpeg",
    ".wav": "audio/wav", ".m4a": "audio/mp4", ".aac": "audio/aac", ".amr": "audio/amr",
    ".webm": "audio/webm", ".flac": "audio/flac",
}
_VIDEO_EXT_MIME_MAP = {
    ".mp4": "video/mp4", ".mov": "video/quicktime", ".webm": "video/webm",
    ".mkv": "video/x-matroska", ".avi": "video/x-msvideo", ".m4v": "video/x-m4v",
}


def _sniff_image_ext_and_mime(data: bytes) -> tuple[str, str]:
    """Detect image ext/MIME from magic bytes (fallback PNG)."""
    if data[:8] == b"\x89PNG\r\n\x1a\n":
        return ".png", "image/png"
    if data[:3] == b"\xff\xd8\xff":
        return ".jpg", "image/jpeg"
    if data[:6] in {b"GIF87a", b"GIF89a"}:
        return ".gif", "image/gif"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return ".webp", "image/webp"
    if data[:2] == b"BM":
        return ".bmp", "image/bmp"
    return ".png", "image/png"


def map_feishu_file_type(file_path: Path, explicit: Optional[str] = None) -> str:
    """Map local file extension to Feishu im.v1.file file_type enum."""
    if explicit:
        return explicit
    return _FEISHU_FILE_TYPE_MAP.get(file_path.suffix.lower(), "stream")


async def download_remote_bytes(url: str) -> tuple[bytes, str]:
    """Download remote media strictly via Hermes' SSRF-guarded ``platform_http_client``."""
    async with platform_http_client() as client:
        resp = await client.get(url, follow_redirects=True)
        resp.raise_for_status()
        data = await resp.aread()
        validate_inbound_media_size(len(data), media_type="remote media")
        content_type = str(resp.headers.get("content-type") or "").split(";")[0].strip()
        if not content_type:
            guessed, _ = mimetypes.guess_type(url)
            content_type = guessed or "application/octet-stream"
        return data, content_type


async def download_message_resource(
    transport: Any,
    message_id: str,
    file_key: str,
    *,
    resource_type: str = "image",
) -> Optional[bytes]:
    """Download an inbound Feishu image/file/audio attachment via im.v1.message_resource.get."""
    if transport is None or not message_id or not file_key:
        return None
    from lark_oapi.api.im.v1 import GetMessageResourceRequest

    client = transport.ensure_client()
    req = (
        GetMessageResourceRequest.builder()
        .message_id(message_id)
        .file_key(file_key)
        .type(resource_type)
        .build()
    )
    if hasattr(client.im.v1.message_resource, "aget"):
        resp = await client.im.v1.message_resource.aget(req)
    else:
        resp = await asyncio.to_thread(client.im.v1.message_resource.get, req)
    if not resp.success():
        logger.warning(
            "[feishu_card2] Failed to download resource %s (%s): code=%s msg=%s",
            file_key,
            resource_type,
            getattr(resp, "code", None),
            getattr(resp, "msg", None),
        )
        return None
    raw_file = getattr(resp, "file", None)
    if raw_file is None:
        return None
    data = raw_file.read() if hasattr(raw_file, "read") else bytes(raw_file)
    validate_inbound_media_size(len(data), media_type=resource_type)
    return data


async def cache_inbound_resource(
    transport: Any,
    *,
    message_id: str,
    file_key: str,
    msg_type: str,
    file_name: Optional[str] = None,
) -> Optional[tuple[str, str]]:
    """Download and store an inbound resource into Hermes media cache; returns ``(local_path, mime)``."""
    resource_type = "image" if msg_type == "image" else "file"
    data = await download_message_resource(
        transport,
        message_id,
        file_key,
        resource_type=resource_type,
    )
    if not data:
        return None

    if msg_type == "image":
        ext, mime = _sniff_image_ext_and_mime(data)
        path = await cache_image_from_bytes_async(data, ext=ext)
        return path, mime
    if msg_type == "audio":
        ext = (Path(file_name).suffix.lower() if file_name else "") or ".ogg"
        path = await cache_audio_from_bytes_async(data, ext=ext)
        mime = _AUDIO_EXT_MIME_MAP.get(Path(path).suffix.lower()) or mimetypes.guess_type(path)[0] or "audio/ogg"
        if not mime.startswith("audio/"):
            mime = "audio/ogg"
        return path, mime
    if msg_type == "media":
        ext = (Path(file_name).suffix.lower() if file_name else "") or ".mp4"
        if cache_video_from_bytes_async is not None:
            path = await cache_video_from_bytes_async(data, ext=ext)
        else:
            path = await cache_document_from_bytes_async(data, Path(file_name or f"{file_key}{ext}").name)
        mime = _VIDEO_EXT_MIME_MAP.get(ext) or mimetypes.guess_type(f"video{ext}")[0] or "video/mp4"
        if not mime.startswith("video/"):
            mime = "video/mp4"
        return path, mime
    safe_name = Path(file_name or f"{file_key}.bin").name
    path = await cache_document_from_bytes_async(data, safe_name)
    guessed, _ = mimetypes.guess_type(safe_name)
    return path, guessed or "application/octet-stream"


async def upload_image_bytes(transport: Any, data: bytes) -> Optional[str]:
    """Upload raw image bytes to POST /open-apis/im/v1/images and return ``image_key``."""
    if transport is None or not data:
        return None
    from lark_oapi.api.im.v1 import CreateImageRequest, CreateImageRequestBody

    client = transport.ensure_client()
    body = (
        CreateImageRequestBody.builder()
        .image_type("message")
        .image(io.BytesIO(data))
        .build()
    )
    req = CreateImageRequest.builder().request_body(body).build()
    if hasattr(client.im.v1.image, "acreate"):
        resp = await client.im.v1.image.acreate(req)
    else:
        resp = await asyncio.to_thread(client.im.v1.image.create, req)
    if not resp.success() or not getattr(resp, "data", None):
        logger.warning(
            "[feishu_card2] Image upload failed code=%s msg=%s",
            getattr(resp, "code", None),
            getattr(resp, "msg", None),
        )
        return None
    return str(getattr(resp.data, "image_key", "") or "") or None


async def upload_file_bytes(
    transport: Any,
    data: bytes,
    *,
    file_name: str,
    file_type: str = "stream",
    duration_ms: Optional[int] = None,
) -> Optional[str]:
    """Upload file/audio/video bytes to POST /open-apis/im/v1/files and return ``file_key``."""
    if transport is None or not data:
        return None
    from lark_oapi.api.im.v1 import CreateFileRequest, CreateFileRequestBody

    client = transport.ensure_client()
    builder = (
        CreateFileRequestBody.builder()
        .file_type(file_type)
        .file_name(Path(file_name).name[:240])
        .file(io.BytesIO(data))
    )
    if duration_ms is not None and duration_ms > 0:
        builder = builder.duration(int(duration_ms))
    req = CreateFileRequest.builder().request_body(builder.build()).build()
    if hasattr(client.im.v1.file, "acreate"):
        resp = await client.im.v1.file.acreate(req)
    else:
        resp = await asyncio.to_thread(client.im.v1.file.create, req)
    if not resp.success() or not getattr(resp, "data", None):
        logger.warning(
            "[feishu_card2] File upload failed code=%s msg=%s",
            getattr(resp, "code", None),
            getattr(resp, "msg", None),
        )
        return None
    return str(getattr(resp.data, "file_key", "") or "") or None
