"""Standalone Cron & ``hermes send`` delivery for Feishu Card 2.0."""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any, Callable, Optional

from gateway.platforms._shared import DeliveryOutcome, request_never_left, send_error

from .card_budget import split_markdown_for_cards
from .card_builder import build_cron_card
from .config import DEFAULT_LANGUAGE, normalize_language, resolve_credentials
from .i18n import t
from .media import map_feishu_file_type, upload_file_bytes, upload_image_bytes
from .transport import FeishuTransport

logger = logging.getLogger(__name__)

_IMAGE_EXTS = frozenset({".png", ".jpg", ".jpeg", ".webp", ".gif", ".bmp"})


async def standalone_send(
    pconfig: Any,
    chat_id: str,
    message: str,
    *,
    thread_id: Optional[str] = None,
    media_files: Optional[list[str]] = None,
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

    tr = transport or FeishuTransport(creds.app_id, creds.app_secret, creds.domain)
    tr.ensure_client()
    outcome = DeliveryOutcome()

    title = str(kwargs.get("title") or t("standalone_default_title", lang))
    status = str(kwargs.get("status") or "info")
    receive_id_type = "open_id" if str(chat_id).startswith("ou_") else "chat_id"
    anchor_reply_id = str(thread_id) if (thread_id and str(thread_id).startswith("om_")) else None

    if message and message.strip():
        chunks = split_markdown_for_cards(message)
        for idx, chunk in enumerate(chunks):
            chunk_title = (
                title
                if idx == 0
                else t("standalone_cont_title", lang, title=title, idx=idx + 1, total=len(chunks))
            )
            card = build_cron_card(chunk_title, chunk, status=status, lang=lang)
            card_json = json.dumps(card, ensure_ascii=False)
            try:
                if anchor_reply_id and idx == 0:
                    res = await tr.reply_message(
                        anchor_reply_id,
                        "interactive",
                        card_json,
                        reply_in_thread=True,
                    )
                else:
                    res = await tr.send_message(
                        chat_id,
                        "interactive",
                        card_json,
                        receive_id_type=receive_id_type,
                    )
                if not res.ok:
                    # Plain-text fallback
                    fallback = json.dumps({"text": chunk}, ensure_ascii=False)
                    res = await tr.send_message(
                        chat_id,
                        "text",
                        fallback,
                        receive_id_type=receive_id_type,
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

    for raw_path in media_files or ():
        path = Path(raw_path)
        if not path.is_file():
            continue
        try:
            data = path.read_bytes()
            if not force_document and path.suffix.lower() in _IMAGE_EXTS:
                image_key = await upload_image_bytes(tr, data)
                if image_key:
                    res = await tr.send_message(
                        chat_id,
                        "image",
                        json.dumps({"image_key": image_key}, ensure_ascii=False),
                        receive_id_type=receive_id_type,
                    )
                    if res.ok:
                        outcome.landed(res.data.get("message_id"))
                        continue
            file_type = map_feishu_file_type(path)
            file_key = await upload_file_bytes(tr, data, file_name=path.name, file_type=file_type)
            if file_key:
                res = await tr.send_message(
                    chat_id,
                    "file",
                    json.dumps({"file_key": file_key}, ensure_ascii=False),
                    receive_id_type=receive_id_type,
                )
                if res.ok:
                    outcome.landed(res.data.get("message_id"))
        except Exception as exc:
            return outcome.failure(
                send_error(exc, nothing_sent=request_never_left(exc)),
                never_sent=request_never_left(exc),
            )

    if not outcome.has_landed:
        # Handle empty text + no media gracefully
        card = build_cron_card(title, t("standalone_empty_message", lang), status=status, lang=lang)
        res = await tr.send_message(
            chat_id,
            "interactive",
            json.dumps(card, ensure_ascii=False),
            receive_id_type=receive_id_type,
        )
        if not res.ok:
            return outcome.failure(send_error(f"Feishu error {res.code}: {res.msg}"))
        outcome.landed(res.data.get("message_id"))

    return {
        "message_id": outcome.message_ids[-1] if outcome.message_ids else "",
        "chat_id": chat_id,
        **outcome.split_fields(),
    }
