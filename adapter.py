"""Core Hermes BasePlatformAdapter implementation for Feishu Card 2.0."""

from __future__ import annotations

import asyncio
import json
import logging
import re
import uuid
from collections import OrderedDict
from pathlib import Path
from typing import Any, Callable, Optional

from gateway.config import Platform, PlatformConfig
from gateway.platforms.base import BasePlatformAdapter, ExecApprovalPrompt, SendResult
from gateway.platforms.event import MessageEvent, MessageType, SessionSource
from gateway.platforms.helpers import MessageDeduplicator

from .card_actions import ActivePickerState, CardActionRouter
from .card_budget import split_markdown_for_cards
from .card_builder import (
    build_approval_card,
    build_choice_picker_card,
    build_clarify_card,
    build_clarify_retired_card,
    build_model_picker_card,
    build_static_card,
)
from .card_stream import (
    CardStreamManager,
    VIRTUAL_PROGRESS_MSG_PREFIX,
    VIRTUAL_STATUS_MSG_PREFIX,
    _is_progress_overlay_block,
)
from .config import (
    FeishuCard2BehaviorSettings,
    FeishuCard2Credentials,
    PLATFORM_NAME,
    resolve_behavior_settings,
    resolve_credentials,
)
from .i18n import HEARTBEAT_EXTRA_MARKERS, t
from .media import (
    cache_inbound_resource,
    download_remote_bytes,
    map_feishu_file_type,
    upload_file_bytes,
    upload_image_bytes,
)
from .merge_forward import (
    MERGE_FORWARD_FALLBACK_TEXT,
    MergeForwardMediaItem,
    _walk_post_resources,
    describe_other_message,
    fetch_merge_forward_expansion,
)
from .transport import FeishuApiResult, FeishuTransport
from .turn_registry import get_turn_registry

logger = logging.getLogger(__name__)

_FEISHU_ID_RE = re.compile(r"^[a-zA-Z0-9_-]{4,128}$")
_VALID_REPLY_MSG_RE = re.compile(r"^om_[a-zA-Z0-9_]+$")
_MENTION_PLACEHOLDER_RE = re.compile(r"@_user_\d+\s*")


def _resolve_platform_enum() -> Platform:
    try:
        plat = Platform(PLATFORM_NAME)
        if plat is not None:
            return plat
    except ValueError:
        pass
    # Unit tests may instantiate the adapter without calling register(ctx).
    # Platform.FEISHU was removed in Hermes v0.23.6+ when Feishu moved to a plugin.
    return getattr(Platform, "FEISHU", Platform.LOCAL)


def _is_valid_message_id(message_id: Optional[str]) -> bool:
    return bool(message_id and _VALID_REPLY_MSG_RE.match(message_id.strip()))


def _is_working_heartbeat_text(content: str) -> bool:
    """Detect Hermes Gateway periodic ``⏳ Working`` liveness heartbeats (excluding system advisories)."""
    stripped = (content or "").strip()
    if not stripped or "\n" in stripped or len(stripped) > 200:
        return False
    if not stripped.startswith("⏳"):
        return False
    lowered = stripped.lower()
    if any(
        phrase in lowered
        for phrase in (
            "saved and will be answered",
            "too many messages",
            "hermes is restarting",
            "another hermes process",
            "compression",
            "temporarily unavailable",
            "automatic recovery",
            "retrying in",
        )
    ):
        return False
    return any(marker in lowered for marker in ("—", "——", "iteration", " min", *HEARTBEAT_EXTRA_MARKERS))


def build_static_card_envelope(markdown_text: str, *, title: Optional[str] = None, template: str = "blue") -> str:
    """Build a minimal Schema 2.0 static interactive card JSON string."""
    card: dict[str, Any] = {
        "schema": "2.0",
        "config": {
            "width_mode": "fill",
            "update_multi": True,
        },
        "body": {
            "elements": [
                {
                    "tag": "markdown",
                    "element_id": "md_body",
                    "content": markdown_text or " ",
                }
            ]
        },
    }
    if title:
        card["header"] = {
            "title": {"tag": "plain_text", "content": title[:100]},
            "template": template,
        }
    return json.dumps(card, ensure_ascii=False)


def parse_inbound_post_content(raw_content: str, mention_keys: Optional[dict[str, str]] = None) -> tuple[str, list[str]]:
    """Extract clean readable text and image keys from a Feishu rich-text (`post`) payload."""
    try:
        payload = json.loads(raw_content) if isinstance(raw_content, str) else raw_content
    except (TypeError, ValueError):
        return "", []
    if not isinstance(payload, dict):
        return "", []
    # Feishu post payloads can be wrapped under locale key (`zh_cn`/`en_us`) or directly have `content`.
    body = payload
    if "content" not in payload:
        for locale_key in ("zh_cn", "en_us", "ja_jp"):
            candidate = payload.get(locale_key)
            if isinstance(candidate, dict):
                body = candidate
                break
        else:
            first_dict = next((v for v in payload.values() if isinstance(v, dict) and "content" in v), None)
            if first_dict is not None:
                body = first_dict

    lines: list[str] = []
    image_keys: list[str] = []
    title = str(body.get("title") or "").strip()
    if title:
        lines.append(f"**{title}**")

    rows = body.get("content")
    if isinstance(rows, list):
        for row in rows:
            if not isinstance(row, list):
                continue
            row_parts: list[str] = []
            for elem in row:
                if not isinstance(elem, dict):
                    continue
                tag = str(elem.get("tag") or "").lower()
                if tag in {"text", "md"}:
                    text = str(elem.get("text") or "")
                    row_parts.append(text)
                elif tag == "a":
                    label = str(elem.get("text") or "").strip()
                    href = str(elem.get("href") or "").strip()
                    row_parts.append(f"[{label}]({href})" if href and label else (href or label))
                elif tag == "at":
                    user_id = str(elem.get("user_id") or "")
                    user_name = str(elem.get("user_name") or "")
                    if mention_keys and user_id in mention_keys:
                        row_parts.append("")
                    elif user_name:
                        row_parts.append(f"@{user_name}")
                elif tag == "code_block":
                    lang = str(elem.get("language") or "").strip()
                    code = str(elem.get("text") or elem.get("content") or "")
                    row_parts.append(f"\n```{lang}\n{code}\n```\n")
                elif tag == "emotion":
                    emoji = str(elem.get("emoji_type") or "").strip()
                    if emoji:
                        row_parts.append(f":{emoji}:")
                elif tag == "img":
                    img_key = str(elem.get("image_key") or "").strip()
                    if img_key:
                        image_keys.append(img_key)
            line = "".join(row_parts).strip()
            if line:
                lines.append(line)
    return "\n".join(lines).strip(), image_keys


class FeishuCard2Adapter(BasePlatformAdapter):
    """Feishu / Lark gateway adapter built for Card JSON 2.0 and CardKit v1."""

    SUPPORTS_NATIVE_STREAMING = True

    def __init__(
        self,
        config: PlatformConfig,
        *,
        get_plugin_config: Optional[Callable[[str, Any], Any]] = None,
        transport: Optional[FeishuTransport] = None,
    ) -> None:
        super().__init__(config, _resolve_platform_enum())
        self._get_plugin_config = get_plugin_config
        self._creds: FeishuCard2Credentials = resolve_credentials(config)
        self._transport_override = transport
        self.transport: Optional[FeishuTransport] = transport
        self._dedup = MessageDeduplicator()
        self._bot_open_id: str = ""
        self._bot_name: str = ""
        self._lock_acquired: bool = False
        self._main_loop: Optional[asyncio.AbstractEventLoop] = None
        # Bounded cache mapping inbound message_id -> thread_id so send_stream_frame(reply_to=...)
        # preserves Feishu thread anchors even when the core stream consumer omits thread_id.
        self._message_threads: OrderedDict[str, str] = OrderedDict()
        self._max_thread_cache = 2048
        self._stream_manager = CardStreamManager(self, get_turn_registry())
        self._action_router = CardActionRouter(self)

    @property
    def credentials(self) -> FeishuCard2Credentials:
        return self._creds

    @property
    def behavior_settings(self) -> FeishuCard2BehaviorSettings:
        return resolve_behavior_settings(self._get_plugin_config)

    @property
    def bot_open_id(self) -> str:
        return self._bot_open_id

    def remember_message_thread(self, message_id: Optional[str], thread_id: Optional[str]) -> None:
        if not message_id or not thread_id:
            return
        self._message_threads[message_id] = thread_id
        self._message_threads.move_to_end(message_id)
        while len(self._message_threads) > self._max_thread_cache:
            self._message_threads.popitem(last=False)

    def lookup_thread_for_reply(self, reply_to: Optional[str], explicit_thread_id: Optional[str] = None) -> Optional[str]:
        if explicit_thread_id:
            return explicit_thread_id
        if not reply_to:
            return None
        return self._message_threads.get(reply_to.strip())

    async def connect(self, *, is_reconnect: bool = False, **kwargs: Any) -> bool:
        self._creds = resolve_credentials(self.config)
        if not self._creds.is_configured:
            logger.error("[feishu_card2] Missing FEISHU_CARD2_APP_ID or FEISHU_CARD2_APP_SECRET")
            return False

        if not self._acquire_platform_lock("feishu_card2", self._creds.app_id, "Feishu Card 2.0 bot"):
            logger.error("[feishu_card2] Another active profile already holds lock for app_id=%s", self._creds.app_id)
            return False
        self._lock_acquired = True

        try:
            self._main_loop = asyncio.get_running_loop()
            if self._transport_override is not None:
                self.transport = self._transport_override
            else:
                self.transport = FeishuTransport(
                    self._creds.app_id,
                    self._creds.app_secret,
                    self._creds.domain,
                    language_getter=lambda: self.behavior_settings.language,
                )
            self.transport.ensure_client()
            bot_info = await self.transport.probe_bot_info_raw()
            if bot_info:
                self._bot_open_id = bot_info.get("open_id", "")
                self._bot_name = bot_info.get("app_name", "")
            self.transport.start_ws(
                self._main_loop,
                self._on_ws_message,
                self._on_card_action,
            )
            # Use the base helper so the runtime status (keyed by
            # ``<profile>:feishu_card2`` under multiplexing) is published too.
            self._mark_connected()
            logger.info(
                "[feishu_card2] Connected (domain=%s, bot_open_id=%s)",
                self._creds.domain,
                self._bot_open_id or "unknown",
            )
            return True
        except Exception as exc:
            logger.error("[feishu_card2] Failed to connect: %s", exc, exc_info=True)
            await self.disconnect()
            return False

    async def disconnect(self) -> None:
        self._mark_disconnected()
        if self.transport is not None:
            try:
                self.transport.stop_ws()
            except Exception as exc:
                logger.debug("[feishu_card2] Error stopping WS transport: %s", exc)
            aclose_fn = getattr(self.transport, "aclose", None)
            if callable(aclose_fn):
                try:
                    await aclose_fn()
                except Exception as exc:
                    logger.debug("[feishu_card2] Error closing HTTP transport: %s", exc)
        if self._lock_acquired:
            try:
                self._release_platform_lock()
            finally:
                self._lock_acquired = False

    def supports_native_streaming(
        self,
        chat_type: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None,
    ) -> bool:
        return bool(self.behavior_settings.streaming_enabled and self.transport is not None)

    def format_tool_event(
        self,
        event: Any,
        *,
        mode: str = "all",
        preview_max_len: int = 40,
    ) -> Optional[str]:
        # When streaming + tool timeline are enabled, tools render inside thinking_panel
        # rather than polluting md_body with inline plain-text markers.
        settings = self.behavior_settings
        if settings.streaming_enabled and settings.show_tool_timeline:
            return None
        return super().format_tool_event(event, mode=mode, preview_max_len=preview_max_len)

    async def send_stream_frame(
        self,
        text: str,
        *,
        finalize: bool = False,
        chat_id: Optional[str] = None,
        reply_to: Optional[str] = None,
        **kwargs: Any,
    ) -> bool:
        return await self._stream_manager.handle_stream_frame(
            text,
            finalize=finalize,
            chat_id=chat_id,
            reply_to=reply_to,
        )

    async def interrupt_session_activity(
        self,
        session_key: str,
        chat_id: str,
        metadata: Any = None,
    ) -> None:
        thread_id = metadata.get("thread_id") if isinstance(metadata, dict) else None
        await self._stream_manager.interrupt_for_chat(
            chat_id,
            thread_id=thread_id,
            reason=t("stream_interrupted", self.behavior_settings.language),
        )

    async def send(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None,
    ) -> SendResult:
        """Send standalone Card JSON 2.0 (with budget split & plain-text fallback)."""
        if not chat_id:
            return SendResult(success=False, error="chat_id is required")
        if self.transport is None:
            return SendResult(success=False, error="Feishu transport is not connected")

        meta = metadata or {}
        thread_id = self.lookup_thread_for_reply(reply_to, meta.get("thread_id"))
        explicit_card = meta.get("card_json")
        if (
            meta.get("_interim_send")
            and not isinstance(explicit_card, str)
            and _is_working_heartbeat_text(content or "")
        ):
            virtual_id = await self._stream_manager.update_status_notice(
                chat_id,
                (content or "").strip(),
                thread_id=thread_id,
            )
            if virtual_id:
                return SendResult(success=True, message_id=virtual_id)
        if (
            not isinstance(explicit_card, str)
            and self.behavior_settings.show_tool_timeline
            and _is_progress_overlay_block(content or "")
            and self._stream_manager.has_active_session(chat_id, thread_id=thread_id)
        ):
            return SendResult(
                success=True,
                message_id=f"{VIRTUAL_PROGRESS_MSG_PREFIX}{chat_id}|{thread_id or ''}",
            )
        if (
            not isinstance(explicit_card, str)
            and not meta.get("_interim_send")
            and (content or "").strip()
        ):
            adopted_id = await self._stream_manager.adopt_final_send(
                chat_id,
                content,
                thread_id=thread_id,
            )
            if adopted_id:
                return SendResult(
                    success=True,
                    message_id="" if adopted_id == "__adopted__" else adopted_id,
                )
        if isinstance(explicit_card, str):
            return await self._send_one_card_or_text(
                chat_id=chat_id,
                card_json=explicit_card,
                plain_fallback=content or "",
                reply_to=reply_to,
                reply_in_thread=bool(thread_id),
            )

        chunks = split_markdown_for_cards(content or "")
        last_msg_id = ""
        last_raw: Any = None
        lang = self.behavior_settings.language
        for idx, chunk in enumerate(chunks):
            title = (
                t("static_cont_title", lang, idx=idx + 1, total=len(chunks))
                if len(chunks) > 1 and idx > 0
                else meta.get("title")
            )
            card = build_static_card(
                chunk,
                title=title,
                template=str(meta.get("template") or "blue"),
                summary=chunk[:60],
                prepare_markdown=False,
            )
            card_json = json.dumps(card, ensure_ascii=False)
            res = await self._send_one_card_or_text(
                chat_id=chat_id,
                card_json=card_json,
                plain_fallback=chunk,
                reply_to=reply_to if idx == 0 else None,
                reply_in_thread=bool(thread_id),
            )
            if not res.success:
                return res
            last_msg_id = res.message_id or last_msg_id
            last_raw = res.raw_response

        return SendResult(success=True, message_id=last_msg_id, raw_response=last_raw)

    async def edit_message(
        self,
        chat_id: str,
        message_id: str,
        content: str,
        *,
        finalize: bool = False,
        metadata: Any = None,
    ) -> SendResult:
        """Edit an existing Feishu interactive card or active stream heartbeat notice."""
        if not message_id:
            return SendResult(success=False, error="message_id is required")
        if message_id.startswith(VIRTUAL_PROGRESS_MSG_PREFIX):
            return SendResult(success=True, message_id=message_id)
        if message_id.startswith(VIRTUAL_STATUS_MSG_PREFIX):
            ok = await self._stream_manager.update_status_notice_by_virtual_id(
                message_id,
                (content or "").strip(),
            )
            if ok:
                return SendResult(success=True, message_id=message_id)
            return SendResult(success=False, error="Active stream session unavailable")
        if self.transport is None:
            return SendResult(success=False, error="Feishu transport is not connected")

        card = build_static_card(
            content or "",
            summary=(content or "")[:60],
        )
        card_json = json.dumps(card, ensure_ascii=False)
        res = await self.transport.patch_message(message_id, card_json)
        if not res.ok:
            return SendResult(success=False, error=f"Feishu error {res.code}: {res.msg}")
        return SendResult(success=True, message_id=message_id, raw_response=res.data)

    async def delete_message(self, chat_id: str, message_id: str) -> bool:
        """Delete a sent Feishu message or clear a virtual stream heartbeat notice."""
        if not message_id:
            return False
        if message_id.startswith(VIRTUAL_PROGRESS_MSG_PREFIX):
            return True
        if message_id.startswith(VIRTUAL_STATUS_MSG_PREFIX):
            return await self._stream_manager.clear_status_notice_by_virtual_id(message_id)
        if self.transport is None:
            return False
        try:
            res = await self.transport.delete_message(message_id)
            return bool(res.ok)
        except Exception as exc:
            logger.debug("[feishu_card2] delete_message(%s) failed: %s", message_id, exc)
            return False

    async def _send_one_card_or_text(
        self,
        *,
        chat_id: str,
        card_json: str,
        plain_fallback: str,
        reply_to: Optional[str],
        reply_in_thread: bool,
    ) -> SendResult:
        res = await self._dispatch_outbound(
            chat_id=chat_id,
            msg_type="interactive",
            content=card_json,
            reply_to=reply_to,
            reply_in_thread=reply_in_thread,
        )
        if not res.ok:
            logger.warning(
                "[feishu_card2] Interactive card send failed (code=%s msg=%s), falling back to plain text",
                res.code,
                res.msg,
            )
            text_payload = json.dumps({"text": plain_fallback or ""}, ensure_ascii=False)
            res = await self._dispatch_outbound(
                chat_id=chat_id,
                msg_type="text",
                content=text_payload,
                reply_to=reply_to,
                reply_in_thread=reply_in_thread,
            )
        if not res.ok:
            return SendResult(success=False, error=f"Feishu error {res.code}: {res.msg}")
        return SendResult(
            success=True,
            message_id=str(res.data.get("message_id") or ""),
            raw_response=res.data,
        )

    async def _dispatch_outbound(
        self,
        *,
        chat_id: str,
        msg_type: str,
        content: str,
        reply_to: Optional[str],
        reply_in_thread: bool,
    ) -> FeishuApiResult:
        assert self.transport is not None
        if _is_valid_message_id(reply_to):
            assert reply_to is not None
            return await self.transport.reply_message(
                reply_to.strip(),
                msg_type,
                content,
                reply_in_thread=reply_in_thread,
            )
        receive_id_type = "open_id" if chat_id.startswith("ou_") else "chat_id"
        return await self.transport.send_message(
            chat_id,
            msg_type,
            content,
            receive_id_type=receive_id_type,
        )

    async def get_chat_info(self, chat_id: str) -> dict[str, Any]:
        if not chat_id:
            return {"name": "", "type": "dm"}
        if chat_id.startswith("ou_"):
            return {"name": chat_id, "type": "dm"}
        if self.transport is None:
            return {"name": chat_id, "type": "group" if chat_id.startswith("oc_") else "dm"}
        try:
            res = await self.transport.get_chat_info(chat_id)
            if res.ok and res.data:
                chat_type = "dm" if res.data.get("chat_type") in {"p2p", "private"} else "group"
                return {
                    "name": str(res.data.get("name") or chat_id),
                    "type": chat_type,
                }
        except Exception as exc:
            logger.debug("[feishu_card2] get_chat_info(%s) failed: %s", chat_id, exc)
        return {"name": chat_id, "type": "group" if chat_id.startswith("oc_") else "dm"}

    async def _on_ws_message(self, data: Any) -> None:
        event_obj = getattr(data, "event", None)
        if event_obj is None:
            return
        message = getattr(event_obj, "message", None)
        sender = getattr(event_obj, "sender", None)
        if message is None or sender is None:
            return

        message_id = str(getattr(message, "message_id", "") or "").strip()
        if message_id and self._dedup.is_duplicate(message_id):
            return

        sender_type = str(getattr(sender, "sender_type", "") or "").lower()
        sender_id_obj = getattr(sender, "sender_id", None)
        sender_open_id = str(getattr(sender_id_obj, "open_id", "") or "").strip()
        if sender_type == "app" or (self._bot_open_id and sender_open_id == self._bot_open_id):
            return

        chat_id = str(getattr(message, "chat_id", "") or "").strip()
        raw_chat_type = str(getattr(message, "chat_type", "") or "").lower()
        is_group = raw_chat_type == "group"
        chat_type = "group" if is_group else "dm"

        mentions = getattr(message, "mentions", None) or []
        settings = self.behavior_settings
        if is_group and settings.require_mention_in_group:
            if not self._bot_mentioned(mentions):
                return

        msg_type = str(getattr(message, "message_type", "") or "text").lower()
        raw_content = str(getattr(message, "content", "") or "")
        merge_forward_media: list[MergeForwardMediaItem] = []
        if msg_type == "merge_forward":
            text, merge_forward_media = await self._expand_merge_forward(message_id)
            msg_kind = MessageType.TEXT
            post_img_keys: list[str] = []
        else:
            text, msg_kind, post_img_keys = self._extract_inbound_text(msg_type, raw_content, mentions)
        if not text and msg_kind == MessageType.TEXT and not post_img_keys:
            return

        media_urls, media_types, media_filenames = await self._collect_inbound_media(
            message_id=message_id,
            msg_type=msg_type,
            raw_content=raw_content,
            post_image_keys=post_img_keys,
            merge_forward_media=merge_forward_media,
        )

        root_id = str(getattr(message, "root_id", "") or "").strip() or None
        parent_id = str(getattr(message, "parent_id", "") or "").strip() or None
        thread_id = root_id or parent_id
        self.remember_message_thread(message_id, thread_id)

        source = SessionSource(
            platform=self.platform,
            chat_id=chat_id,
            chat_type=chat_type,
            user_id=sender_open_id or None,
            thread_id=thread_id,
        )
        evt = MessageEvent(
            text=text,
            source=source,
            message_id=message_id or None,
            message_type=msg_kind,
            raw_message=data,
            media_urls=media_urls,
            media_types=media_types,
            media_filenames=media_filenames,
        )
        await self.handle_message(evt)

    async def _collect_inbound_media(
        self,
        *,
        message_id: str,
        msg_type: str,
        raw_content: str,
        post_image_keys: list[str],
        merge_forward_media: Optional[list[MergeForwardMediaItem]] = None,
    ) -> tuple[list[str], list[str], list[str]]:
        if not message_id or self.transport is None:
            return [], [], []
        try:
            parsed = json.loads(raw_content) if raw_content else {}
        except (TypeError, ValueError):
            parsed = {}
        if not isinstance(parsed, dict):
            parsed = {}

        targets: list[tuple[str, str, Optional[str]]] = []
        if msg_type == "image":
            img_key = str(parsed.get("image_key") or "").strip()
            if img_key:
                targets.append((img_key, "image", None))
        elif msg_type in {"file", "audio", "media"}:
            file_key = str(parsed.get("file_key") or "").strip()
            file_name = str(parsed.get("file_name") or "").strip() or None
            if file_key:
                targets.append((file_key, msg_type, file_name))
        elif msg_type == "post":
            seen_post: set[tuple[str, str]] = set()
            for kind, key, name in [("image", k, None) for k in post_image_keys] + _walk_post_resources(raw_content):
                if key and (kind, key) not in seen_post:
                    seen_post.add((kind, key))
                    targets.append((key, kind, name))
        elif msg_type == "merge_forward" and merge_forward_media:
            # Feishu only serves child resources via the TOP-LEVEL merge_forward message_id.
            for m in merge_forward_media:
                if m.file_key:
                    targets.append((m.file_key, m.msg_type, m.file_name))

        media_urls: list[str] = []
        media_types: list[str] = []
        media_filenames: list[str] = []
        for file_key, kind, fname in targets:
            try:
                cached = await cache_inbound_resource(
                    self.transport,
                    message_id=message_id,
                    file_key=file_key,
                    msg_type=kind,
                    file_name=fname,
                )
            except Exception as exc:
                logger.warning("[feishu_card2] Failed caching inbound %s (%s): %s", kind, file_key, exc)
                cached = None
            if cached:
                local_path, mime = cached
                media_urls.append(local_path)
                media_types.append(mime)
                media_filenames.append(fname or Path(local_path).name)
        return media_urls, media_types, media_filenames

    def _bot_mentioned(self, mentions: list[Any]) -> bool:
        if not mentions:
            return False
        for m in mentions:
            m_id = getattr(m, "id", None)
            m_open_id = str(getattr(m_id, "open_id", "") or "").strip()
            m_name = str(getattr(m, "name", "") or "").strip()
            if self._bot_open_id and m_open_id == self._bot_open_id:
                return True
            if self._bot_name and m_name == self._bot_name:
                return True
            # When bot open_id probe hasn't populated in tests, match any explicit @_all or bot mention
            if not self._bot_open_id and str(getattr(m, "key", "") or "").startswith("@_user_"):
                return True
        return False

    async def _expand_merge_forward(self, message_id: str) -> tuple[str, list[MergeForwardMediaItem]]:
        """Expand a ``merge_forward`` message via REST, falling back explicitly on failure."""
        expansion = await fetch_merge_forward_expansion(
            self.transport,
            message_id,
            post_parser=parse_inbound_post_content,
        )
        if expansion.transcript:
            return expansion.transcript, list(expansion.media)
        return MERGE_FORWARD_FALLBACK_TEXT, []

    def _extract_inbound_text(
        self, msg_type: str, raw_content: str, mentions: list[Any]
    ) -> tuple[str, MessageType, list[str]]:
        mention_keys: dict[str, str] = {}
        for m in mentions or ():
            key = str(getattr(m, "key", "") or "").strip()
            m_id = getattr(m, "id", None)
            m_open_id = str(getattr(m_id, "open_id", "") or "").strip()
            if key and (not self._bot_open_id or m_open_id == self._bot_open_id):
                mention_keys[key] = str(getattr(m, "name", "") or "")

        if msg_type == "text":
            try:
                parsed = json.loads(raw_content) if raw_content else {}
            except (TypeError, ValueError):
                parsed = {"text": raw_content}
            text = str(parsed.get("text") or "") if isinstance(parsed, dict) else str(raw_content)
            for key in sorted(mention_keys, key=len, reverse=True):
                text = text.replace(key, "")
            text = _MENTION_PLACEHOLDER_RE.sub("", text).strip()
            return text, MessageType.TEXT, []

        if msg_type == "post":
            text, img_keys = parse_inbound_post_content(raw_content, mention_keys)
            text = _MENTION_PLACEHOLDER_RE.sub("", text).strip()
            extra = [
                f"[file: {n}]" if n else "[file]"
                for t, _k, n in _walk_post_resources(raw_content)
                if t == "file"
            ]
            if extra:
                text = f"{text} {' '.join(extra)}".strip()
            return text, MessageType.TEXT, img_keys

        if msg_type == "image":
            return "[User sent an image]", MessageType.PHOTO, []
        if msg_type == "audio":
            return "[User sent audio]", MessageType.VOICE, []
        if msg_type == "media":
            return "[User sent a video]", MessageType.VIDEO, []
        if msg_type == "file":
            return "[User sent a file]", MessageType.DOCUMENT, []
        if msg_type == "merge_forward":
            return MERGE_FORWARD_FALLBACK_TEXT, MessageType.TEXT, []

        if msg_type == "interactive":
            return raw_content.strip(), MessageType.TEXT, []
        if msg_type:
            return describe_other_message(msg_type, raw_content), MessageType.TEXT, []
        return raw_content.strip(), MessageType.TEXT, []

    async def _send_exec_approval_prompt(self, prompt: ExecApprovalPrompt) -> SendResult:
        """Send standalone Card 2.0 execution approval prompt (never shares active CardKit stream)."""
        command = getattr(prompt, "command", "") or getattr(prompt, "text", "") or ""
        description = getattr(prompt, "description", "") or ""
        request_id = getattr(prompt, "request_id", None)
        session_key = getattr(prompt, "session_key", "") or ""
        self._action_router.remember_approval(
            request_id=request_id,
            session_key=session_key,
            command=command,
        )
        card = build_approval_card(
            command=command,
            description=description,
            session_key=session_key,
            request_id=request_id,
            actions=getattr(prompt, "actions", None),
            lang=self.behavior_settings.language,
        )
        meta = dict(getattr(prompt, "metadata", None) or {})
        meta["card_json"] = json.dumps(card, ensure_ascii=False)
        return await self.send(prompt.chat_id, prompt.text or command, metadata=meta)

    async def send_clarify(
        self,
        chat_id: str,
        question: str,
        choices: Optional[list[Any]],
        clarify_id: str,
        session_key: str,
        metadata: Optional[dict[str, Any]] = None,
    ) -> SendResult:
        """Send single-choice or multi-choice form Card 2.0 prompt."""
        meta = dict(metadata or {})
        multi_select = bool(meta.get("multi_select"))
        card = build_clarify_card(
            clarify_id=clarify_id,
            question=question,
            choices=choices,
            multi_select=multi_select,
            lang=self.behavior_settings.language,
        )
        meta["card_json"] = json.dumps(card, ensure_ascii=False)
        res = await self.send(chat_id, question, metadata=meta)
        if res.success and res.message_id:
            self._action_router.remember_clarify(clarify_id, res.message_id, question)
        return res

    async def retire_clarify_card(self, clarify_id: str, notice: str) -> None:
        """Patch expired/completed clarify card with a buttonless retired notice."""
        if self.transport is None:
            return
        entry = self._action_router.get_clarify_message(clarify_id)
        if not entry:
            return
        msg_id, _question = entry
        card = build_clarify_retired_card(notice, lang=self.behavior_settings.language)
        try:
            await self.transport.patch_message(msg_id, json.dumps(card, ensure_ascii=False))
        except Exception as exc:
            logger.debug("[feishu_card2] retire_clarify_card(%s) patch failed: %s", clarify_id, exc)

    async def send_model_picker(
        self,
        chat_id: str,
        providers: list[Any],
        current_model: str,
        current_provider: str,
        session_key: str,
        on_model_selected: Any,
        metadata: Optional[dict[str, Any]] = None,
    ) -> SendResult:
        """Send paginated interactive model picker card."""
        lang = self.behavior_settings.language
        picker_id = f"mp_{uuid.uuid4().hex[:10]}"
        picker_title = t("model_picker_title", lang)
        state = ActivePickerState(
            picker_id=picker_id,
            kind="model",
            chat_id=chat_id,
            title=picker_title,
            on_selected=on_model_selected,
            providers=list(providers or ()),
            current_model=current_model,
            current_provider=current_provider,
            selected_provider=current_provider,
        )
        self._action_router.register_picker(state)
        card = build_model_picker_card(
            picker_id=picker_id,
            providers=state.providers,
            current_model=current_model,
            current_provider=current_provider,
            selected_provider=current_provider,
            page=0,
            lang=lang,
        )
        meta = dict(metadata or {})
        meta["card_json"] = json.dumps(card, ensure_ascii=False)
        res = await self.send(chat_id, picker_title, metadata=meta)
        if res.success and res.message_id:
            state.message_id = res.message_id
        return res

    async def send_choice_picker(
        self,
        chat_id: str,
        title: str,
        choices: list[dict[str, Any]],
        session_key: str,
        on_choice_selected: Any,
        metadata: Optional[dict[str, Any]] = None,
    ) -> SendResult:
        """Send paginated generic choice picker card."""
        lang = self.behavior_settings.language
        picker_id = f"cp_{uuid.uuid4().hex[:10]}"
        resolved_title = title or t("picker_default_title", lang)
        state = ActivePickerState(
            picker_id=picker_id,
            kind="choice",
            chat_id=chat_id,
            title=resolved_title,
            on_selected=on_choice_selected,
            choices=list(choices or ()),
        )
        self._action_router.register_picker(state)
        card = build_choice_picker_card(
            picker_id=picker_id,
            title=state.title,
            choices=state.choices,
            page=0,
            lang=lang,
        )
        meta = dict(metadata or {})
        meta["card_json"] = json.dumps(card, ensure_ascii=False)
        res = await self.send(chat_id, resolved_title, metadata=meta)
        if res.success and res.message_id:
            state.message_id = res.message_id
        return res

    async def send_image(
        self,
        chat_id: str,
        image_url: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None,
    ) -> SendResult:
        if not chat_id:
            return SendResult(success=False, error="chat_id is required")
        if self.transport is None:
            return SendResult(success=False, error="Feishu transport is not connected")
        try:
            data, _mime = await download_remote_bytes(image_url)
            image_key = await upload_image_bytes(self.transport, data)
            if not image_key:
                return SendResult(success=False, error="Failed to upload remote image to Feishu")
            return await self._send_uploaded_image(chat_id, image_key, caption=caption, reply_to=reply_to, metadata=metadata)
        except Exception as exc:
            logger.warning("[feishu_card2] send_image failed: %s", exc)
            return SendResult(success=False, error=str(exc))

    async def send_image_file(
        self,
        chat_id: str,
        image_path: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None,
        **kwargs: Any,
    ) -> SendResult:
        if not chat_id:
            return SendResult(success=False, error="chat_id is required")
        if self.transport is None:
            return SendResult(success=False, error="Feishu transport is not connected")
        path = Path(image_path)
        if not path.is_file():
            return SendResult(success=False, error=f"Image file not found: {image_path}")
        try:
            data = await asyncio.to_thread(path.read_bytes)
            image_key = await upload_image_bytes(self.transport, data)
            if not image_key:
                return SendResult(success=False, error="Failed to upload image file to Feishu")
            return await self._send_uploaded_image(chat_id, image_key, caption=caption, reply_to=reply_to, metadata=metadata)
        except Exception as exc:
            logger.warning("[feishu_card2] send_image_file failed: %s", exc)
            return SendResult(success=False, error=str(exc))

    async def _send_uploaded_image(
        self,
        chat_id: str,
        image_key: str,
        *,
        caption: Optional[str],
        reply_to: Optional[str],
        metadata: Optional[dict[str, Any]],
    ) -> SendResult:
        meta = metadata or {}
        thread_id = self.lookup_thread_for_reply(reply_to, meta.get("thread_id"))
        if caption and caption.strip():
            elements: list[dict[str, Any]] = [
                {"tag": "img", "element_id": "img_main", "img_key": image_key, "alt": {"tag": "plain_text", "content": caption[:80]}},
                {"tag": "markdown", "element_id": "md_caption", "content": caption.strip()},
            ]
            card = {
                "schema": "2.0",
                "config": {"width_mode": "fill", "update_multi": True},
                "body": {"elements": elements},
            }
            res = await self._dispatch_outbound(
                chat_id=chat_id,
                msg_type="interactive",
                content=json.dumps(card, ensure_ascii=False),
                reply_to=reply_to,
                reply_in_thread=bool(thread_id),
            )
            if res.ok:
                return SendResult(success=True, message_id=str(res.data.get("message_id") or ""), raw_response=res.data)

        res = await self._dispatch_outbound(
            chat_id=chat_id,
            msg_type="image",
            content=json.dumps({"image_key": image_key}, ensure_ascii=False),
            reply_to=reply_to,
            reply_in_thread=bool(thread_id),
        )
        if not res.ok:
            return SendResult(success=False, error=f"Feishu error {res.code}: {res.msg}")
        return SendResult(success=True, message_id=str(res.data.get("message_id") or ""), raw_response=res.data)

    async def send_document(
        self,
        chat_id: str,
        file_path: str,
        caption: Optional[str] = None,
        file_name: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None,
        **kwargs: Any,
    ) -> SendResult:
        if not chat_id:
            return SendResult(success=False, error="chat_id is required")
        if self.transport is None:
            return SendResult(success=False, error="Feishu transport is not connected")
        path = Path(file_path)
        if not path.is_file():
            return SendResult(success=False, error=f"Document not found: {file_path}")
        try:
            data = await asyncio.to_thread(path.read_bytes)
            effective_name = file_name or path.name
            file_key = await upload_file_bytes(
                self.transport,
                data,
                file_name=effective_name,
                file_type=map_feishu_file_type(path),
            )
            if not file_key:
                return SendResult(success=False, error="Failed to upload document to Feishu")
            meta = metadata or {}
            thread_id = self.lookup_thread_for_reply(reply_to, meta.get("thread_id"))
            res = await self._dispatch_outbound(
                chat_id=chat_id,
                msg_type="file",
                content=json.dumps({"file_key": file_key}, ensure_ascii=False),
                reply_to=reply_to,
                reply_in_thread=bool(thread_id),
            )
            if not res.ok:
                return SendResult(success=False, error=f"Feishu error {res.code}: {res.msg}")
            if caption and caption.strip():
                await self.send(chat_id, caption.strip(), reply_to=reply_to, metadata=meta)
            return SendResult(success=True, message_id=str(res.data.get("message_id") or ""), raw_response=res.data)
        except Exception as exc:
            logger.warning("[feishu_card2] send_document failed: %s", exc)
            return SendResult(success=False, error=str(exc))

    async def send_voice(
        self,
        chat_id: str,
        audio_path: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None,
        **kwargs: Any,
    ) -> SendResult:
        if not chat_id or self.transport is None:
            return SendResult(success=False, error="Feishu transport is not ready")
        path = Path(audio_path)
        if not path.is_file():
            return SendResult(success=False, error=f"Audio file not found: {audio_path}")
        try:
            data = await asyncio.to_thread(path.read_bytes)
            file_type = map_feishu_file_type(path)
            file_key = await upload_file_bytes(self.transport, data, file_name=path.name, file_type=file_type)
            if not file_key:
                return SendResult(success=False, error="Failed to upload audio to Feishu")
            meta = metadata or {}
            thread_id = self.lookup_thread_for_reply(reply_to, meta.get("thread_id"))
            msg_type = "audio" if file_type == "opus" else "file"
            res = await self._dispatch_outbound(
                chat_id=chat_id,
                msg_type=msg_type,
                content=json.dumps({"file_key": file_key}, ensure_ascii=False),
                reply_to=reply_to,
                reply_in_thread=bool(thread_id),
            )
            if not res.ok:
                return SendResult(success=False, error=f"Feishu error {res.code}: {res.msg}")
            return SendResult(success=True, message_id=str(res.data.get("message_id") or ""), raw_response=res.data)
        except Exception as exc:
            logger.warning("[feishu_card2] send_voice failed: %s", exc)
            return SendResult(success=False, error=str(exc))

    async def send_video(
        self,
        chat_id: str,
        video_path: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None,
        **kwargs: Any,
    ) -> SendResult:
        return await self.send_document(
            chat_id,
            video_path,
            caption=caption,
            reply_to=reply_to,
            metadata=metadata,
            **kwargs,
        )

    def _on_card_action(self, data: Any) -> Any:
        resp = self._action_router.handle_action_sync(data)
        try:
            event = getattr(data, "event", None)
            action = getattr(event, "action", None)
            val = getattr(action, "value", None)
            if isinstance(val, dict) and val.get("hermes_route") == "approval":
                ctx = getattr(event, "context", None)
                chat_id = str(getattr(ctx, "open_chat_id", "") or "").strip()
                loop = self._main_loop
                try:
                    running = asyncio.get_running_loop()
                except RuntimeError:
                    running = None
                if loop is None:
                    loop = running
                if chat_id and loop is not None and not loop.is_closed():
                    coro = self._stream_manager.clear_approval_waiting_notice(chat_id)
                    if running is loop:
                        loop.create_task(coro)
                    else:
                        asyncio.run_coroutine_threadsafe(coro, loop)
        except Exception:
            pass
        return resp
