"""Inbound & outbound media handling for Feishu Card 2.0."""

from __future__ import annotations

import asyncio
import io
import logging
import math
import mimetypes
import re
import shutil
import subprocess
import threading
import zlib
from pathlib import Path
from typing import Any, Optional
from urllib.parse import urljoin, urlparse

from gateway.platforms.base import (
    cache_audio_from_bytes_async,
    cache_document_from_bytes_async,
    cache_image_from_bytes_async,
    validate_inbound_media_size,
)
try:
    from gateway.platforms.base import get_inbound_media_max_bytes
except ImportError:  # pragma: no cover - backward compatibility with older Hermes builds
    get_inbound_media_max_bytes = None
try:
    from gateway.platforms.base import transcode_to_ogg_opus
except ImportError:  # pragma: no cover - backward compatibility with older Hermes builds
    transcode_to_ogg_opus = None
from gateway.platforms.helpers import platform_http_client

try:
    from gateway.platforms.base import cache_video_from_bytes_async
except ImportError:  # pragma: no cover - older Hermes builds
    cache_video_from_bytes_async = None

logger = logging.getLogger(__name__)

# Serialize sync lark_oapi SDK upload calls across worker threads so lark_oapi's
# unlocked LocalCache.get() cannot hit a KeyError race during concurrent token expiry.
_SDK_UPLOAD_LOCK = threading.Lock()


def _run_sdk_upload_locked(fn: Any, req: Any) -> Any:
    with _SDK_UPLOAD_LOCK:
        return fn(req)

# Feishu OpenAPI hard outbound upload size limits
MAX_FEISHU_IMAGE_BYTES = 10 * 1024 * 1024  # 10 MB
MAX_FEISHU_FILE_BYTES = 30 * 1024 * 1024  # 30 MB
_OPUS_NATIVE_EXTS = frozenset({".opus", ".ogg"})

_REMOTE_DOWNLOAD_TIMEOUT_S = 60.0
_REMOTE_MAX_REDIRECTS = 10
_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})

_FEISHU_FILE_TYPE_MAP = {
    ".opus": "opus",
    ".mp4": "mp4",
    ".pdf": "pdf",
    ".doc": "doc",
    ".docx": "doc",
    ".xls": "xls",
    ".xlsx": "xls",
    ".ppt": "ppt",
    ".pptx": "ppt",
}

_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]")
_SAFE_EXT_RE = re.compile(r"^\.[a-z0-9]{1,10}$")
# Cached names become ``doc_<12hex>_<name>``; ext4 caps a path component at 255 *bytes*, so budget
# the sanitized name in UTF-8 bytes (CJK is 3 bytes/char) with headroom for the cache prefix.
_MAX_FILENAME_BYTES = 200
_MAX_FILENAME_CHARS = _MAX_FILENAME_BYTES  # backward-compatible alias (now a UTF-8 byte budget)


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
    if data[:4] in {b"II*\x00", b"MM\x00*"}:
        return ".tiff", "image/tiff"
    if data[:4] == b"\x00\x00\x01\x00":
        return ".ico", "image/x-icon"
    if len(data) >= 12 and data[4:8] == b"ftyp":
        brand = data[8:12]
        if brand in {b"avif", b"avis"}:
            return ".avif", "image/avif"
        if brand in {b"heic", b"heix", b"hevc", b"hevx", b"mif1", b"msf1"}:
            return ".heic", "image/heic"
    return ".png", "image/png"


def _sniff_audio_ext_and_mime(data: bytes) -> Optional[tuple[str, str]]:
    """Detect audio ext/MIME from magic bytes when known."""
    if data[:4] == b"OggS":
        return ".ogg", "audio/ogg"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WAVE":
        return ".wav", "audio/wav"
    if data[:4] == b"fLaC":
        return ".flac", "audio/flac"
    if data[:6] == b"#!AMR\n" or data[:9] == b"#!AMR-WB\n":
        return ".amr", "audio/amr"
    if data[:3] == b"ID3":
        return ".mp3", "audio/mpeg"
    if len(data) >= 2 and data[0] == 0xFF and (data[1] & 0xE0) == 0xE0:
        if (data[1] & 0x06) == 0x00:
            return ".aac", "audio/aac"
        return ".mp3", "audio/mpeg"
    if len(data) >= 12 and data[4:8] == b"ftyp" and data[8:12] in {b"M4A ", b"M4B ", b"isom", b"mp42"}:
        return ".m4a", "audio/mp4"
    if data[:4] == b"\x1a\x45\xdf\xa3":
        return ".webm", "audio/webm"
    return None


def _utf8_len(text: str) -> int:
    return len(text.encode("utf-8", errors="surrogatepass"))


def _truncate_utf8(text: str, max_bytes: int) -> str:
    """Cut ``text`` to at most ``max_bytes`` UTF-8 bytes without splitting a multi-byte character."""
    return text.encode("utf-8", errors="surrogatepass")[: max(max_bytes, 0)].decode("utf-8", errors="ignore")


def _safe_filename(file_name: Optional[str], fallback: str, *, max_len: int = _MAX_FILENAME_BYTES) -> str:
    """Return a sanitized single-segment filename, stripping traversal/control chars and capping UTF-8 bytes."""
    raw = str(file_name or "").encode("utf-8", errors="ignore").decode("utf-8")
    cleaned = _CONTROL_CHARS_RE.sub("", raw).strip()
    if not cleaned:
        return fallback
    cleaned = cleaned.replace("\\", "/")
    name = Path(cleaned).name.strip()
    if name in {"", ".", ".."}:
        return fallback
    if max_len > 0 and _utf8_len(name) > max_len:
        suffix = Path(name).suffix
        suffix_len = _utf8_len(suffix)
        if suffix and suffix_len < max_len:
            stem = _truncate_utf8(name[: -len(suffix)], max_len - suffix_len)
            name = f"{stem}{suffix}" if stem else _truncate_utf8(name, max_len)
        else:
            name = _truncate_utf8(name, max_len)
    if name in {"", ".", ".."}:
        return fallback
    return name


def _sanitize_ext(file_name: Optional[str], default: str) -> str:
    """Extract a validated lowercase extension from an untrusted filename, else ``default``."""
    safe = _safe_filename(file_name, "")
    ext = Path(safe).suffix.lower() if safe else ""
    return ext if _SAFE_EXT_RE.fullmatch(ext) else default


def map_feishu_file_type(file_path: Path, explicit: Optional[str] = None) -> str:
    """Map local file extension to Feishu im.v1.file file_type enum."""
    if explicit:
        return explicit
    suffix = file_path.suffix.lower()
    if suffix == ".ogg":
        return "opus" if is_ogg_opus_file(file_path) else "stream"
    return _FEISHU_FILE_TYPE_MAP.get(suffix, "stream")


def check_outbound_file_size(
    path: Path,
    *,
    max_bytes: int,
    label: str = "file",
) -> Optional[str]:
    """Validate local file size before reading bytes into memory; returns error message or None."""
    try:
        size = path.stat().st_size
    except OSError as exc:
        return f"Unable to inspect {label} size: {exc}"
    if size > max_bytes:
        limit_mb = max_bytes / (1024 * 1024)
        actual_mb = size / (1024 * 1024)
        return f"Feishu {label} upload exceeds {limit_mb:.0f} MB limit ({actual_mb:.1f} MB): {path.name}"
    return None


def is_ogg_opus_file(path: Path) -> bool:
    """Return True if ``path`` starts with an OggS header carrying an ``OpusHead`` packet."""
    try:
        with path.open("rb") as fh:
            head = fh.read(128)
    except OSError:
        return False
    return head[:4] == b"OggS" and b"OpusHead" in head


def prepare_opus_voice_file(path: Path) -> tuple[Path, bool]:
    """Best-effort transcode non-Opus audio to Ogg/Opus for Feishu native voice bubbles.

    Returns ``(effective_path, should_cleanup)``. Falls back to the original path when
    already Opus-compatible or when ``ffmpeg``/``transcode_to_ogg_opus`` is unavailable.
    """
    suffix = path.suffix.lower()
    if suffix == ".opus" or (suffix == ".ogg" and is_ogg_opus_file(path)):
        return path, False
    if not callable(transcode_to_ogg_opus):
        return path, False
    try:
        converted = transcode_to_ogg_opus(str(path))
    except Exception as exc:
        logger.debug("[feishu_card2] Opus transcode failed for %s: %s", path.name, exc)
        return path, False
    if not converted:
        return path, False
    converted_path = Path(converted)
    if not converted_path.is_file():
        return path, False
    try:
        is_same_file = converted_path.resolve() == path.resolve()
    except OSError:
        is_same_file = converted_path == path
    try:
        out_size = converted_path.stat().st_size
    except OSError:
        out_size = 0
    if out_size <= 0:
        if not is_same_file:
            try:
                converted_path.unlink(missing_ok=True)
            except OSError:
                pass
        return path, False
    if is_same_file:
        return path, False
    return converted_path, True


def _resolve_subprocess_path(path: Path) -> str:
    try:
        return str(path.resolve())
    except OSError:
        return str(path)


def probe_media_duration_ms(path: Path) -> Optional[int]:
    """Best-effort ffprobe media duration lookup in milliseconds (returns None if unavailable)."""
    ffprobe = shutil.which("ffprobe")
    if not ffprobe:
        return None
    abs_path = _resolve_subprocess_path(path)
    try:
        proc = subprocess.run(
            [
                ffprobe,
                "-v",
                "error",
                "-show_entries",
                "format=duration",
                "-of",
                "default=noprint_wrappers=1:nokey=1",
                "--",
                abs_path,
            ],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=8,
            check=False,
        )
        if proc.returncode != 0:
            return None
        raw = (proc.stdout or "").strip()
        if not raw:
            return None
        seconds = float(raw)
        if math.isfinite(seconds) and seconds > 0:
            return max(100, int(round(seconds * 1000)))
    except Exception:
        return None
    return None


def extract_video_thumbnail_bytes(path: Path) -> Optional[bytes]:
    """Best-effort extract a JPEG cover frame from a local video via ffmpeg (falls back to ``-ss 0``)."""
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        return None
    abs_path = _resolve_subprocess_path(path)
    for seek in ("0.5", "0"):
        try:
            proc = subprocess.run(
                [
                    ffmpeg,
                    "-nostdin",
                    "-v",
                    "error",
                    "-protocol_whitelist",
                    "file",
                    "-ss",
                    seek,
                    "-i",
                    abs_path,
                    "-frames:v",
                    "1",
                    "-f",
                    "image2pipe",
                    "-vcodec",
                    "mjpeg",
                    "pipe:1",
                ],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                timeout=10,
                check=False,
            )
            if proc.returncode == 0 and proc.stdout and len(proc.stdout) <= MAX_FEISHU_IMAGE_BYTES:
                return proc.stdout
        except Exception:
            return None
    return None


def _resolve_stream_byte_limit(max_bytes: Optional[int] = None) -> int:
    inbound_limit = 0
    if callable(get_inbound_media_max_bytes):
        try:
            inbound_limit = int(get_inbound_media_max_bytes() or 0)
        except Exception:
            inbound_limit = 0
    caller_limit = int(max_bytes or 0) if max_bytes is not None else 0
    if inbound_limit > 0 and caller_limit > 0:
        return min(inbound_limit, caller_limit)
    return inbound_limit or caller_limit


def _check_stream_size(size: int, *, media_type: str, max_bytes: Optional[int] = None) -> None:
    validate_inbound_media_size(size, media_type=media_type)
    if max_bytes is not None and max_bytes > 0 and size > max_bytes:
        raise ValueError(
            f"Remote {media_type} exceeds {max_bytes / (1024 * 1024):.0f} MB limit ({size / (1024 * 1024):.1f} MB)"
        )


async def download_remote_bytes(url: str, *, max_bytes: Optional[int] = None) -> tuple[bytes, str]:
    """Download remote media strictly via Hermes' SSRF-guarded ``platform_http_client`` with streaming size cap.

    The URL is untrusted, so the whole download (redirects included) shares one deadline.
    """
    effective_limit = _resolve_stream_byte_limit(max_bytes) or MAX_FEISHU_FILE_BYTES
    try:
        return await asyncio.wait_for(_fetch_remote_bytes(url, effective_limit), _REMOTE_DOWNLOAD_TIMEOUT_S)
    except asyncio.TimeoutError:
        raise TimeoutError(
            f"Remote media download timed out after {_REMOTE_DOWNLOAD_TIMEOUT_S:g}s"
        ) from None


def _decompress_wbits(encodings: list[str]) -> Optional[int]:
    """Return ``zlib.decompressobj`` wbits for a single supported HTTP content-encoding, else None."""
    if len(encodings) != 1:
        return None
    enc = encodings[0]
    if enc in {"gzip", "x-gzip"}:
        return 16 + zlib.MAX_WBITS
    if enc == "deflate":
        return zlib.MAX_WBITS
    return None


async def _fetch_remote_bytes(url: str, limit: int) -> tuple[bytes, str]:
    # Redirects are followed by hand: with follow_redirects=True httpx buffers and decompresses every
    # intermediate body without limit. Each hop is still a request on the guarded client, so the host's
    # connect-time check and redirect hook apply to all of them.
    target = url
    async with platform_http_client() as client:
        for _hop in range(_REMOTE_MAX_REDIRECTS + 1):
            async with client.stream(
                "GET", target, follow_redirects=False, headers={"Accept-Encoding": "identity"}
            ) as resp:
                location = str(resp.headers.get("location") or "").strip()
                if location and getattr(resp, "status_code", 200) in _REDIRECT_STATUSES:
                    target = urljoin(str(resp.url), location)
                    continue
                resp.raise_for_status()
                encoding = str(resp.headers.get("content-encoding") or "").strip()
                encodings = [
                    part.strip().lower()
                    for part in encoding.split(",")
                    if part.strip() and part.strip().lower() != "identity"
                ]
                cl_hdr = str(resp.headers.get("content-length") or "").strip()
                if cl_hdr:
                    try:
                        declared = int(cl_hdr)
                    except ValueError:
                        declared = 0
                    if declared > 0:
                        _check_stream_size(declared, media_type="remote media", max_bytes=limit)
                buf = bytearray()
                if not encodings:
                    async for chunk in resp.aiter_bytes():
                        if not chunk:
                            continue
                        buf.extend(chunk)
                        if len(buf) > limit:
                            _check_stream_size(len(buf), media_type="remote media", max_bytes=limit)
                else:
                    # Single-layer gzip/deflate (e.g. pre-compressed S3/R2 objects or proxies ignoring
                    # Accept-Encoding: identity) is decompressed with a strict per-call output cap;
                    # stacked or unknown encodings (like double-gzip bombs) are refused unread.
                    wbits = _decompress_wbits(encodings)
                    if wbits is None or not hasattr(resp, "aiter_raw"):
                        raise ValueError(f"Refusing remote media with Content-Encoding: {encoding[:60]}")
                    decomp = zlib.decompressobj(wbits)
                    raw_total = 0
                    try:
                        async for raw_chunk in resp.aiter_raw():
                            if not raw_chunk:
                                continue
                            raw_total += len(raw_chunk)
                            if raw_total > limit:
                                _check_stream_size(raw_total, media_type="remote media", max_bytes=limit)
                            piece = decomp.decompress(raw_chunk, limit - len(buf) + 1)
                            if piece:
                                buf.extend(piece)
                            if len(buf) > limit or decomp.unconsumed_tail:
                                _check_stream_size(
                                    max(len(buf), limit + 1), media_type="remote media", max_bytes=limit
                                )
                        tail = decomp.flush(limit - len(buf) + 1)
                        if tail:
                            buf.extend(tail)
                    except zlib.error as exc:
                        raise ValueError(f"Invalid compressed remote media ({encodings[0]}): {exc}") from None
                    if not decomp.eof:
                        raise ValueError(f"Truncated compressed remote media ({encodings[0]})")
                    if len(buf) > limit:
                        _check_stream_size(len(buf), media_type="remote media", max_bytes=limit)
                data = bytes(buf)
                _check_stream_size(len(data), media_type="remote media", max_bytes=limit)
                content_type = str(resp.headers.get("content-type") or "").split(";")[0].strip()
                if not content_type:
                    final_url = str(getattr(resp, "url", "") or target)
                    url_path = urlparse(final_url).path or final_url
                    guessed, _ = mimetypes.guess_type(url_path)
                    content_type = guessed or "application/octet-stream"
                return data, content_type
    raise ValueError("Remote media redirected too many times")


def _read_raw_file_bounded(raw_file: Any, limit: int, resource_type: str) -> bytes:
    """Read a synchronous file-like object with byte cap and guaranteed close."""
    effective_limit = limit if limit > 0 else MAX_FEISHU_FILE_BYTES
    try:
        if hasattr(raw_file, "read"):
            buf = bytearray()
            chunk_size = 65536
            try:
                while True:
                    chunk = raw_file.read(chunk_size)
                    if not chunk:
                        break
                    buf.extend(chunk)
                    if len(buf) > effective_limit:
                        validate_inbound_media_size(len(buf), media_type=resource_type)
                        raise ValueError(
                            f"Inbound {resource_type} exceeds {effective_limit / (1024 * 1024):.0f} MB limit"
                        )
                return bytes(buf)
            except TypeError:
                try:
                    data = raw_file.read(effective_limit + 1)
                except TypeError:
                    data = raw_file.read()
                if len(data) > effective_limit:
                    validate_inbound_media_size(len(data), media_type=resource_type)
                    raise ValueError(
                        f"Inbound {resource_type} exceeds {effective_limit / (1024 * 1024):.0f} MB limit"
                    )
                return data
        data = bytes(raw_file)
        if len(data) > effective_limit:
            validate_inbound_media_size(len(data), media_type=resource_type)
            raise ValueError(
                f"Inbound {resource_type} exceeds {effective_limit / (1024 * 1024):.0f} MB limit"
            )
        return data
    finally:
        close_fn = getattr(raw_file, "close", None)
        if callable(close_fn):
            try:
                close_fn()
            except Exception:
                pass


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
    effective_limit = _resolve_stream_byte_limit() or MAX_FEISHU_FILE_BYTES
    if (
        getattr(transport, "supports_pooled_http", False) is True
        and callable(getattr(transport, "stream_message_resource", None))
    ):
        return await transport.stream_message_resource(
            message_id,
            file_key,
            resource_type=resource_type,
            max_bytes=effective_limit,
            on_size_check=lambda n: validate_inbound_media_size(n, media_type=resource_type),
        )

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
    data = await asyncio.to_thread(_read_raw_file_bounded, raw_file, effective_limit, resource_type)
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
        sniffed = _sniff_audio_ext_and_mime(data)
        ext = (sniffed[0] if sniffed else "") or _sanitize_ext(file_name, ".ogg")
        path = await cache_audio_from_bytes_async(data, ext=ext)
        mime = (
            _AUDIO_EXT_MIME_MAP.get(Path(path).suffix.lower())
            or mimetypes.guess_type(path)[0]
            or (sniffed[1] if sniffed else "audio/ogg")
        )
        if not mime.startswith("audio/"):
            mime = "audio/ogg"
        return path, mime
    if msg_type == "media":
        ext = _sanitize_ext(file_name, ".mp4")
        if cache_video_from_bytes_async is not None:
            path = await cache_video_from_bytes_async(data, ext=ext)
        else:
            path = await cache_document_from_bytes_async(data, _safe_filename(file_name, f"{file_key}{ext}"))
        cached_ext = Path(path).suffix.lower() or ext
        mime = _VIDEO_EXT_MIME_MAP.get(cached_ext) or mimetypes.guess_type(path)[0] or "video/mp4"
        if not mime.startswith("video/"):
            mime = "video/mp4"
        return path, mime
    safe_name = _safe_filename(file_name, f"{file_key}.bin")
    path = await cache_document_from_bytes_async(data, safe_name)
    guessed, _ = mimetypes.guess_type(safe_name)
    return path, guessed or "application/octet-stream"


_POOLED_UPLOAD_CONCURRENCY = 3
_POOLED_UPLOAD_SEMS: dict[int, asyncio.Semaphore] = {}


def _get_pooled_upload_semaphore() -> asyncio.Semaphore:
    """Return a per-event-loop semaphore capping concurrent pooled multipart uploads."""
    loop = asyncio.get_running_loop()
    loop_key = id(loop)
    sem = _POOLED_UPLOAD_SEMS.get(loop_key)
    if sem is None:
        if len(_POOLED_UPLOAD_SEMS) >= 16:
            _POOLED_UPLOAD_SEMS.clear()
        sem = asyncio.Semaphore(_POOLED_UPLOAD_CONCURRENCY)
        _POOLED_UPLOAD_SEMS[loop_key] = sem
    return sem


async def upload_image_bytes(transport: Any, data: bytes) -> Optional[str]:
    """Upload raw image bytes to POST /open-apis/im/v1/images and return ``image_key``."""
    if transport is None or not data:
        return None
    if len(data) > MAX_FEISHU_IMAGE_BYTES:
        logger.warning(
            "[feishu_card2] Refusing image upload exceeding %d MB limit (%d bytes)",
            MAX_FEISHU_IMAGE_BYTES // (1024 * 1024),
            len(data),
        )
        return None
    if (
        getattr(transport, "supports_pooled_http", False) is True
        and callable(getattr(transport, "upload_multipart", None))
    ):
        ext, mime = _sniff_image_ext_and_mime(data)
        async with _get_pooled_upload_semaphore():
            res = await transport.upload_multipart(
                "/open-apis/im/v1/images",
                fields={"image_type": "message"},
                file_field="image",
                file_name=f"image{ext}",
                data=data,
                content_type=mime,
            )
        if not res.ok:
            logger.warning(
                "[feishu_card2] Image upload failed code=%s msg=%s",
                getattr(res, "code", None),
                getattr(res, "msg", None),
            )
            return None
        return str((getattr(res, "data", None) or {}).get("image_key") or "") or None

    from lark_oapi.api.im.v1 import CreateImageRequest, CreateImageRequestBody

    client = transport.ensure_client()
    body = (
        CreateImageRequestBody.builder()
        .image_type("message")
        .image(io.BytesIO(data))
        .build()
    )
    req = CreateImageRequest.builder().request_body(body).build()
    # Always run the sync SDK call in a worker thread: ``acreate`` still refreshes an expired tenant
    # token with blocking ``requests`` inside the coroutine, which would stall the event loop.
    resp = await asyncio.to_thread(_run_sdk_upload_locked, client.im.v1.image.create, req)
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
    if len(data) > MAX_FEISHU_FILE_BYTES:
        logger.warning(
            "[feishu_card2] Refusing file upload exceeding %d MB limit (%d bytes)",
            MAX_FEISHU_FILE_BYTES // (1024 * 1024),
            len(data),
        )
        return None
    safe_name = _safe_filename(file_name, "attachment.bin")
    if (
        getattr(transport, "supports_pooled_http", False) is True
        and callable(getattr(transport, "upload_multipart", None))
    ):
        fields: dict[str, str] = {"file_type": file_type, "file_name": safe_name}
        if duration_ms is not None and duration_ms > 0:
            fields["duration"] = str(int(duration_ms))
        mime, _ = mimetypes.guess_type(safe_name)
        async with _get_pooled_upload_semaphore():
            res = await transport.upload_multipart(
                "/open-apis/im/v1/files",
                fields=fields,
                file_field="file",
                file_name=safe_name,
                data=data,
                content_type=mime or "application/octet-stream",
            )
        if not res.ok:
            logger.warning(
                "[feishu_card2] File upload failed code=%s msg=%s",
                getattr(res, "code", None),
                getattr(res, "msg", None),
            )
            return None
        return str((getattr(res, "data", None) or {}).get("file_key") or "") or None

    from lark_oapi.api.im.v1 import CreateFileRequest, CreateFileRequestBody

    client = transport.ensure_client()
    builder = (
        CreateFileRequestBody.builder()
        .file_type(file_type)
        .file_name(_safe_filename(file_name, "attachment.bin"))
        .file(io.BytesIO(data))
    )
    if duration_ms is not None and duration_ms > 0:
        builder = builder.duration(int(duration_ms))
    req = CreateFileRequest.builder().request_body(builder.build()).build()
    # Worker thread for the same reason as ``upload_image_bytes`` (SDK token refresh is blocking).
    resp = await asyncio.to_thread(_run_sdk_upload_locked, client.im.v1.file.create, req)
    if not resp.success() or not getattr(resp, "data", None):
        logger.warning(
            "[feishu_card2] File upload failed code=%s msg=%s",
            getattr(resp, "code", None),
            getattr(resp, "msg", None),
        )
        return None
    return str(getattr(resp.data, "file_key", "") or "") or None
