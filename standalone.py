"""Standalone Cron & ``hermes send`` delivery for Feishu Card 2.0."""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from pathlib import Path
from typing import Any, Callable, Optional

from gateway.platforms._shared import DeliveryOutcome, request_never_left, send_error

from .card_budget import (
    measure_cardkit_create_bytes,
    open_fence_state_at,
    prepare_card_markdown,
    split_markdown_for_cards,
)
from .card_builder import build_cron_card
from .config import DEFAULT_LANGUAGE, normalize_language, parse_bool, resolve_credentials
from .docx_export import create_feishu_docx_from_markdown
from .i18n import t
from .media import (
    MAX_FEISHU_FILE_BYTES,
    MAX_FEISHU_IMAGE_BYTES,
    check_outbound_file_size,
    extract_video_thumbnail_bytes,
    is_ogg_opus_file,
    map_feishu_file_type,
    prepare_opus_voice_file,
    probe_media_duration_ms,
    upload_file_bytes,
    upload_image_bytes,
)
from .transport import FeishuTransport

logger = logging.getLogger(__name__)

_IMAGE_EXTS = frozenset({".png", ".jpg", ".jpeg", ".webp", ".gif", ".bmp"})
_AUDIO_EXTS = frozenset({".opus", ".ogg", ".oga", ".mp3", ".wav", ".m4a", ".aac", ".amr", ".flac", ".webm"})
# Codes where a native image/audio/video bubble rejection may still succeed as a plain file attachment.
_MEDIA_FORMAT_FALLBACK_CODES = frozenset({230001, 230004, 230025, 230099, 99992402})


def _is_media_format_fallback(code: int, msg: str) -> bool:
    if code not in _MEDIA_FORMAT_FALLBACK_CODES:
        return False
    lowered = str(msg or "").lower()
    if code == 230001 and any(
        tok in lowered for tok in ("message_id", "parent", "not found", "recalled", "withdrawn", "deleted", "thread")
    ):
        return False
    return True


async def standalone_send(
    pconfig: Any,
    chat_id: str,
    message: str,
    *,
    thread_id: Optional[str] = None,
    media_files: Optional[list[Any]] = None,
    force_document: bool = False,
    transport: Optional[FeishuTransport] = None,
    language: Optional[str] = None,
    get_plugin_config: Optional[Callable[[str, Any], Any]] = None,
    **kwargs: Any,
) -> dict[str, Any]:
    """Deliver Cron reports / standalone messages as Card JSON 2.0 without an active WS gateway."""
    if not chat_id:
        return send_error("chat_id is required", nothing_sent=True)

    creds = resolve_credentials(pconfig)
    if not creds.is_configured and transport is None:
        return send_error("Feishu Card 2.0 credentials not configured", nothing_sent=True)

    if language is not None:
        lang = normalize_language(language)
    elif get_plugin_config is not None:
        lang = normalize_language(get_plugin_config("language", DEFAULT_LANGUAGE))
    else:
        from . import get_plugin_config as _pkg_get_config

        lang = normalize_language(_pkg_get_config("language", DEFAULT_LANGUAGE))

    if "docx_overflow_enabled" in kwargs:
        docx_overflow_enabled = parse_bool(kwargs.get("docx_overflow_enabled"), False)
    elif get_plugin_config is not None:
        docx_overflow_enabled = parse_bool(get_plugin_config("docx_overflow_enabled", False), False)
    else:
        from . import get_plugin_config as _pkg_get_config

        docx_overflow_enabled = parse_bool(_pkg_get_config("docx_overflow_enabled", False), False)

    docx_folder_token = str(kwargs.get("docx_folder_token") or "").strip() or None
    docx_info: Optional[dict[str, str]] = None

    owns_transport = transport is None
    tr = transport or FeishuTransport(creds.app_id, creds.app_secret, creds.domain)
    outcome = DeliveryOutcome()

    title = str(kwargs.get("title") or t("standalone_default_title", lang))
    status = str(kwargs.get("status") or "info")
    receive_id_type = "open_id" if str(chat_id).startswith("ou_") else "chat_id"
    anchor_reply_id = str(thread_id) if (thread_id and str(thread_id).startswith("om_")) else None

    async def _deliver_one(msg_type: str, content: str, *, req_uuid: Optional[str] = None) -> Any:
        if anchor_reply_id:
            return await tr.reply_message(
                anchor_reply_id,
                msg_type,
                content,
                reply_in_thread=True,
                req_uuid=req_uuid,
            )
        return await tr.send_message(
            chat_id,
            msg_type,
            content,
            receive_id_type=receive_id_type,
            req_uuid=req_uuid,
        )

    try:
        if message and message.strip():
            def _cron_card_factory(chunk_md: str) -> dict[str, Any]:
                probe_title = t("standalone_cont_title", lang, title=title, idx=999, total=999)
                return build_cron_card(probe_title, chunk_md, status=status, lang=lang)

            # Card JSON is embedded as a string in the request body: measure the double-escaped size.
            chunks = split_markdown_for_cards(
                message,
                card_factory=_cron_card_factory,
                size_fn=measure_cardkit_create_bytes,
                render_fn=lambda s: prepare_card_markdown(s, escape_tags=True),
            )
            exported_card_sent = False
            if docx_overflow_enabled and len(chunks) > 1:
                docx_info = await create_feishu_docx_from_markdown(
                    tr,
                    title=title,
                    markdown=message,
                    domain=creds.domain,
                    folder_token=docx_folder_token,
                )
                if docx_info is not None:
                    raw_msg = message.strip()
                    excerpt = raw_msg[:1200].rstrip()
                    if len(raw_msg) > 1200:
                        # Prefer cutting at a newline boundary and close any open code fence cleanly.
                        nl = excerpt.rfind("\n")
                        if nl >= 600:
                            excerpt = excerpt[:nl].rstrip()
                        fence = open_fence_state_at(excerpt)
                        if fence is not None:
                            excerpt = f"{excerpt}\n{fence[0]}"
                        excerpt = f"{excerpt}\n…"
                    summary_body = (
                        f"{t('standalone_docx_exported_note', lang)}\n\n"
                        f"{prepare_card_markdown(excerpt, max_tables=1, escape_tags=True)}"
                    )
                    card = build_cron_card(
                        title,
                        summary_body,
                        status=status,
                        lang=lang,
                        doc_url=docx_info["url"],
                        doc_button_label=t("standalone_docx_open_button", lang),
                    )
                    card_json = json.dumps(card, ensure_ascii=False)
                    doc_uuid = str(uuid.uuid4())
                    try:
                        res = await _deliver_one("interactive", card_json, req_uuid=doc_uuid)
                        if not res.ok:
                            fallback_text = f"{title}\n\n{t('standalone_docx_exported_note', lang)}\n{docx_info['url']}"
                            res = await _deliver_one(
                                "text",
                                json.dumps({"text": fallback_text}, ensure_ascii=False),
                                req_uuid=doc_uuid,
                            )
                        if not res.ok:
                            return outcome.failure(
                                send_error(f"Feishu error {res.code}: {res.msg}", nothing_sent=False)
                            )
                        outcome.landed(res.data.get("message_id"))
                        exported_card_sent = True
                    except Exception as exc:
                        return outcome.failure(
                            send_error(exc, nothing_sent=request_never_left(exc)),
                            never_sent=request_never_left(exc),
                        )

            for idx, chunk in enumerate([] if exported_card_sent else chunks):
                chunk_title = (
                    title
                    if idx == 0
                    else t("standalone_cont_title", lang, title=title, idx=idx + 1, total=len(chunks))
                )
                card = build_cron_card(chunk_title, chunk, status=status, lang=lang)
                card_json = json.dumps(card, ensure_ascii=False)
                # One uuid for card and fallback: a 5xx can follow an accepted card, and Feishu
                # posts at most one message per uuid.
                chunk_uuid = str(uuid.uuid4())
                try:
                    res = await _deliver_one("interactive", card_json, req_uuid=chunk_uuid)
                    if not res.ok:
                        # Plain-text fallback
                        fallback = json.dumps({"text": chunk}, ensure_ascii=False)
                        res = await _deliver_one("text", fallback, req_uuid=chunk_uuid)
                    if not res.ok:
                        return outcome.failure(
                            send_error(f"Feishu error {res.code}: {res.msg}", nothing_sent=False)
                        )
                    outcome.landed(res.data.get("message_id"))
                except Exception as exc:
                    return outcome.failure(
                        send_error(exc, nothing_sent=request_never_left(exc)),
                        never_sent=request_never_left(exc),
                    )

        media_list = list(media_files or ())
        if media_list and getattr(tr, "supports_pooled_http", False) is not True:
            tr.ensure_client()
        for raw_item in media_list:
            # Core passes ``(path, is_voice)`` descriptors; bare path strings stay supported.
            is_voice = False
            raw_path: Any = raw_item
            if isinstance(raw_item, (tuple, list)):
                raw_path = raw_item[0] if raw_item else ""
                is_voice = bool(raw_item[1]) if len(raw_item) > 1 else False
            raw_str = str(raw_path or "").strip()
            path = Path(raw_str) if raw_str else Path("")
            if not raw_str or not path.is_file():
                return outcome.failure(
                    send_error(f"Media file not found: {raw_path}", nothing_sent=False)
                )
            suffix = path.suffix.lower()
            is_image = not force_document and suffix in _IMAGE_EXTS
            size_err = check_outbound_file_size(
                path,
                max_bytes=MAX_FEISHU_IMAGE_BYTES if is_image else MAX_FEISHU_FILE_BYTES,
                label="image" if is_image else "file",
            )
            if size_err:
                return outcome.failure(send_error(size_err, nothing_sent=False))
            send_path = path
            cleanup_temp = False
            cached_data: Optional[bytes] = None
            try:
                if is_image:
                    cached_data = await asyncio.to_thread(path.read_bytes)
                    image_key = await upload_image_bytes(tr, cached_data)
                    if not image_key:
                        return outcome.failure(
                            send_error(f"Failed to upload image to Feishu: {path.name}", nothing_sent=False)
                        )
                    res = await _deliver_one(
                        "image",
                        json.dumps({"image_key": image_key}, ensure_ascii=False),
                    )
                    if res.ok:
                        outcome.landed(res.data.get("message_id"))
                        continue
                    if not _is_media_format_fallback(res.code, res.msg):
                        return outcome.failure(
                            send_error(f"Feishu error {res.code}: {res.msg}", nothing_sent=False)
                        )
                elif not force_document and (suffix in _AUDIO_EXTS or is_voice):
                    send_path, cleanup_temp = await asyncio.to_thread(prepare_opus_voice_file, path)
                    out_err = check_outbound_file_size(send_path, max_bytes=MAX_FEISHU_FILE_BYTES, label="audio")
                    if out_err:
                        return outcome.failure(send_error(out_err, nothing_sent=False))
                    is_opus = (
                        cleanup_temp
                        or send_path.suffix.lower() == ".opus"
                        or (
                            send_path.suffix.lower() == ".ogg"
                            and await asyncio.to_thread(is_ogg_opus_file, send_path)
                        )
                    )
                    if is_opus:
                        duration_ms = await asyncio.to_thread(probe_media_duration_ms, send_path)
                        data = await asyncio.to_thread(send_path.read_bytes)
                        file_key = await upload_file_bytes(
                            tr,
                            data,
                            file_name=f"{path.stem}.opus",
                            file_type="opus",
                            duration_ms=duration_ms,
                        )
                        if not file_key:
                            return outcome.failure(
                                send_error(f"Failed to upload audio file to Feishu: {path.name}", nothing_sent=False)
                            )
                        res = await _deliver_one("audio", json.dumps({"file_key": file_key}, ensure_ascii=False))
                        if not res.ok and _is_media_format_fallback(res.code, res.msg):
                            res = await _deliver_one("file", json.dumps({"file_key": file_key}, ensure_ascii=False))
                        if not res.ok:
                            return outcome.failure(
                                send_error(f"Feishu error {res.code}: {res.msg}", nothing_sent=False)
                            )
                        outcome.landed(res.data.get("message_id"))
                        continue
                elif not force_document and suffix == ".mp4":
                    duration_ms = await asyncio.to_thread(probe_media_duration_ms, path)
                    data = await asyncio.to_thread(path.read_bytes)
                    file_key = await upload_file_bytes(
                        tr,
                        data,
                        file_name=path.name,
                        file_type="mp4",
                        duration_ms=duration_ms,
                    )
                    if not file_key:
                        return outcome.failure(
                            send_error(f"Failed to upload video file to Feishu: {path.name}", nothing_sent=False)
                        )
                    thumb_bytes = await asyncio.to_thread(extract_video_thumbnail_bytes, path)
                    thumb_key = await upload_image_bytes(tr, thumb_bytes) if thumb_bytes else None
                    media_payload: dict[str, Any] = {"file_key": file_key}
                    if thumb_key:
                        media_payload["image_key"] = thumb_key
                    res = await _deliver_one("media", json.dumps(media_payload, ensure_ascii=False))
                    if not res.ok and _is_media_format_fallback(res.code, res.msg):
                        res = await _deliver_one("file", json.dumps({"file_key": file_key}, ensure_ascii=False))
                    if not res.ok:
                        return outcome.failure(
                            send_error(f"Feishu error {res.code}: {res.msg}", nothing_sent=False)
                        )
                    outcome.landed(res.data.get("message_id"))
                    continue
                data = cached_data if cached_data is not None else await asyncio.to_thread(path.read_bytes)
                file_type = await asyncio.to_thread(map_feishu_file_type, path)
                file_key = await upload_file_bytes(tr, data, file_name=path.name, file_type=file_type)
                if not file_key:
                    return outcome.failure(
                        send_error(f"Failed to upload media file to Feishu: {path.name}", nothing_sent=False)
                    )
                res = await _deliver_one(
                    "file",
                    json.dumps({"file_key": file_key}, ensure_ascii=False),
                )
                if not res.ok:
                    return outcome.failure(
                        send_error(f"Feishu error {res.code}: {res.msg}", nothing_sent=False)
                    )
                outcome.landed(res.data.get("message_id"))
            except Exception as exc:
                return outcome.failure(
                    send_error(exc, nothing_sent=request_never_left(exc)),
                    never_sent=request_never_left(exc),
                )
            finally:
                if cleanup_temp and send_path != path:
                    try:
                        send_path.unlink(missing_ok=True)
                    except OSError:
                        pass

        if not outcome.has_landed and not media_list:
            # Handle empty text + no media gracefully
            card = build_cron_card(title, t("standalone_empty_message", lang), status=status, lang=lang)
            res = await _deliver_one(
                "interactive",
                json.dumps(card, ensure_ascii=False),
            )
            if not res.ok:
                return outcome.failure(
                    send_error(f"Feishu error {res.code}: {res.msg}", nothing_sent=False)
                )
            outcome.landed(res.data.get("message_id"))

        result: dict[str, Any] = {
            "success": True,
            "message_id": outcome.message_ids[-1] if outcome.message_ids else "",
            "chat_id": chat_id,
            **outcome.split_fields(),
        }
        if docx_info is not None:
            result["docx_document_id"] = docx_info["document_id"]
            result["docx_url"] = docx_info["url"]
        return result
    except Exception as exc:
        never = request_never_left(exc)
        return outcome.failure(send_error(exc, nothing_sent=never), never_sent=never)
    finally:
        if owns_transport:
            aclose_fn = getattr(tr, "aclose", None)
            if callable(aclose_fn):
                await aclose_fn()
