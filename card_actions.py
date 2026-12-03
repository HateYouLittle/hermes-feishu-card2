"""Feishu Card 2.0 interactive callback router & security enforcement."""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from gateway.approval_actor import (
    approval_refusal,
    clarify_refusal,
    picker_refusal,
    refusal_text,
)
from gateway.platforms.event import MessageEvent, MessageType, SessionSource
from tools.approval import resolve_gateway_approval_card
from tools.clarify_gateway import get_pending, mark_awaiting_text, resolve_gateway_clarify

from .card_builder import (
    build_approval_resolved_card,
    build_choice_picker_card,
    build_clarify_resolved_card,
    build_clarify_retired_card,
    build_model_picker_card,
    build_picker_resolved_card,
)
from .config import DEFAULT_LANGUAGE
from .i18n import get_approval_choice_label, t

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class CardCallbackContext:
    """Normalized fields extracted from ``P2CardActionTrigger``."""

    clicker_id: str
    chat_id: str
    open_message_id: str
    action_tag: str
    action_value: dict[str, Any]
    form_value: Optional[dict[str, Any]]
    action_name: str = ""
    option: Any = None


@dataclass
class ActivePickerState:
    picker_id: str
    kind: str  # "model" | "choice"
    chat_id: str
    title: str
    on_selected: Any
    providers: list[Any] = field(default_factory=list)
    choices: list[Any] = field(default_factory=list)
    current_model: str = ""
    current_provider: str = ""
    selected_provider: str = ""
    page: int = 0
    message_id: str = ""


def extract_card_callback(data: Any) -> CardCallbackContext:
    """Safely extract operator/context/action fields from a Feishu card callback."""
    event = getattr(data, "event", None) or data
    operator = getattr(event, "operator", None)
    context = getattr(event, "context", None)
    action = getattr(event, "action", None)

    clicker_id = str(getattr(operator, "open_id", "") or getattr(operator, "user_id", "") or "").strip()
    chat_id = str(getattr(context, "open_chat_id", "") or "").strip()
    open_message_id = str(getattr(context, "open_message_id", "") or "").strip()

    action_tag = str(getattr(action, "tag", "") or "").strip()
    action_name = str(getattr(action, "name", "") or "").strip()
    raw_value = getattr(action, "value", None)
    if isinstance(raw_value, str):
        try:
            loaded = json.loads(raw_value)
            action_value = loaded if isinstance(loaded, dict) else {"value": raw_value}
        except ValueError:
            action_value = {"value": raw_value}
    elif isinstance(raw_value, dict):
        action_value = dict(raw_value)
    else:
        action_value = {}

    raw_form = getattr(action, "form_value", None)
    form_value = dict(raw_form) if isinstance(raw_form, dict) else None
    option = getattr(action, "option", None)
    if option is None and isinstance(getattr(action, "options", None), list):
        option = getattr(action, "options", None)

    return CardCallbackContext(
        clicker_id=clicker_id,
        chat_id=chat_id,
        open_message_id=open_message_id,
        action_tag=action_tag,
        action_value=action_value,
        form_value=form_value,
        action_name=action_name,
        option=option,
    )


def build_callback_response(
    *,
    card_dict: Optional[dict[str, Any]] = None,
    toast_text: Optional[str] = None,
    toast_type: str = "info",
) -> Any:
    """Build ``P2CardActionTriggerResponse`` returning within Feishu's 3s synchronous window."""
    from lark_oapi.event.callback.model.p2_card_action_trigger import (
        CallBackCard,
        CallBackToast,
        P2CardActionTriggerResponse,
    )

    resp = P2CardActionTriggerResponse({})
    if toast_text:
        toast = CallBackToast()
        toast.type = toast_type
        toast.content = toast_text[:200]
        resp.toast = toast
    if card_dict is not None:
        cb_card = CallBackCard()
        cb_card.type = "raw"
        cb_card.data = card_dict
        resp.card = cb_card
    return resp


def format_custom_card_inbound_text(ctx: CardCallbackContext, *, lang: Optional[str] = None) -> str:
    """Format custom button clicks and ``form_value`` into neutral non-slash MessageEvent text."""
    parts: list[str] = []
    if ctx.action_value:
        clean_val = json.dumps(ctx.action_value, ensure_ascii=False)
        parts.append(t("card_action_data", lang, val=clean_val))
    if ctx.option is not None:
        parts.append(t("card_action_option", lang, val=ctx.option))
    if ctx.form_value:
        form_str = json.dumps(ctx.form_value, ensure_ascii=False)
        parts.append(t("card_action_form", lang, val=form_str))
    if not parts and ctx.action_name:
        parts.append(t("card_action_name", lang, val=ctx.action_name))
    body = t("card_action_sep", lang).join(parts) if parts else t("card_action_default_body", lang)
    text = t("card_action_prefix", lang, body=body)
    # Never begin synthetic card text with `/` so custom cards cannot trigger slash commands.
    return text.lstrip("/").strip()


class CardActionRouter:
    """Handles approval, clarify, model/choice picker, and custom card callbacks."""

    def __init__(self, adapter: Any) -> None:
        self._adapter = adapter
        self._pickers: dict[str, ActivePickerState] = {}
        self._clarify_messages: dict[str, tuple[str, str]] = {}  # clarify_id -> (message_id, question)
        self._approvals: dict[str, str] = {}  # request_id/session_key -> command summary

    @property
    def _language(self) -> str:
        settings = getattr(self._adapter, "behavior_settings", None)
        return getattr(settings, "language", DEFAULT_LANGUAGE)

    def remember_approval(self, *, request_id: Optional[str], session_key: str, command: str) -> None:
        key = request_id or session_key
        if key:
            self._approvals[key] = command

    def remember_clarify(self, clarify_id: str, message_id: str, question: str) -> None:
        if clarify_id and message_id:
            self._clarify_messages[clarify_id] = (message_id, question)

    def get_clarify_message(self, clarify_id: str) -> Optional[tuple[str, str]]:
        return self._clarify_messages.get(clarify_id)

    def register_picker(self, state: ActivePickerState) -> None:
        self._pickers[state.picker_id] = state
        # Keep bounded
        if len(self._pickers) > 256:
            oldest = next(iter(self._pickers))
            if oldest != state.picker_id:
                self._pickers.pop(oldest, None)

    def _is_actor_admitted(self, clicker_id: str, chat_id: str) -> bool:
        """Check adapter-level admission / allowlists for card button presses."""
        if not clicker_id:
            return False
        creds = self._adapter.credentials
        is_group = bool(chat_id and chat_id.startswith("oc_"))
        if is_group:
            if creds.group_allowed_chats and chat_id not in creds.group_allowed_chats:
                return False
            if creds.allowed_users and not creds.allow_all_users:
                return clicker_id in creds.allowed_users
            return True
        if creds.allow_all_users:
            return True
        if creds.allowed_users:
            return clicker_id in creds.allowed_users
        # When no static list is set, let Gateway actor helpers decide by owner/session authority.
        return True

    def handle_action_sync(self, data: Any) -> Any:
        """Process a card.action.trigger event synchronously within 3 seconds."""
        ctx = extract_card_callback(data)
        route = str(ctx.action_value.get("hermes_route") or "").strip().lower()

        if route == "approval":
            return self._handle_approval(ctx)
        if route == "clarify":
            return self._handle_clarify(ctx)
        if route == "picker":
            return self._handle_picker(ctx)
        return self._handle_custom_or_form(ctx)

    def _handle_approval(self, ctx: CardCallbackContext) -> Any:
        lang = self._language
        request_id = ctx.action_value.get("request_id")
        session_key = str(ctx.action_value.get("session_key") or "")
        choice = str(ctx.action_value.get("choice") or "deny")
        admin_ids = tuple(self._adapter.credentials.allowed_users)
        admitted = self._is_actor_admitted(ctx.clicker_id, ctx.chat_id)

        refusal = approval_refusal(
            session_key,
            ctx.clicker_id,
            admin_ids=admin_ids,
            request_id=request_id,
            choice=choice,
            admitted=admitted,
        )
        if refusal:
            return build_callback_response(
                toast_text=refusal_text(ctx.clicker_id or t("actor_default_user", lang)) if "owner" in refusal.lower() else refusal,
                toast_type="warning",
            )

        resolved_count = resolve_gateway_approval_card(
            session_key,
            choice,
            request_id,
            actor_id=ctx.clicker_id,
            admin_ids=admin_ids,
            admitted=admitted,
        )
        command = self._approvals.pop(request_id or session_key, "") or str(ctx.action_value.get("command") or "")
        decision_label = get_approval_choice_label(choice, lang)
        if resolved_count <= 0:
            card = build_approval_resolved_card(
                command=command,
                decision_label=t("approval_expired_label", lang),
                actor_id=ctx.clicker_id,
                approved=False,
                lang=lang,
            )
            return build_callback_response(
                card_dict=card,
                toast_text=t("approval_expired_toast", lang),
                toast_type="warning",
            )

        card = build_approval_resolved_card(
            command=command,
            decision_label=decision_label,
            actor_id=ctx.clicker_id,
            approved=(choice != "deny"),
            lang=lang,
        )
        return build_callback_response(
            card_dict=card,
            toast_text=t("approval_result_toast", lang, decision=decision_label),
            toast_type="success",
        )

    def _handle_clarify(self, ctx: CardCallbackContext) -> Any:
        lang = self._language
        clarify_id = str(ctx.action_value.get("clarify_id") or "")
        mode = str(ctx.action_value.get("mode") or "single")
        admin_ids = tuple(self._adapter.credentials.allowed_users)
        admitted = self._is_actor_admitted(ctx.clicker_id, ctx.chat_id)

        refusal = clarify_refusal(
            clarify_id,
            ctx.clicker_id,
            admin_ids=admin_ids,
            admitted=admitted,
        )
        if refusal:
            return build_callback_response(toast_text=refusal, toast_type="warning")

        pending = get_pending(clarify_id)
        if pending is None:
            expired_notice = t("clarify_expired_notice", lang)
            return build_callback_response(
                card_dict=build_clarify_retired_card(expired_notice, lang=lang),
                toast_text=expired_notice,
                toast_type="warning",
            )

        question = str(getattr(pending, "question", "") or (self._clarify_messages.get(clarify_id) or ("", ""))[1])
        if mode == "custom_text":
            mark_awaiting_text(clarify_id)
            return build_callback_response(
                card_dict=build_clarify_resolved_card(
                    question,
                    t("clarify_awaiting_text", lang),
                    ctx.clicker_id,
                    lang=lang,
                ),
                toast_text=t("clarify_awaiting_text_toast", lang),
                toast_type="info",
            )

        if mode == "multi_form":
            form = ctx.form_value or {}
            selected = form.get("clarify_choices")
            custom = str(form.get("clarify_custom_text") or "").strip()
            items: list[str] = []
            if isinstance(selected, list):
                items.extend(str(x) for x in selected if str(x).strip())
            elif selected:
                items.append(str(selected))
            if custom:
                items.append(custom)
            answer = ", ".join(items) if items else ""
            if not answer:
                return build_callback_response(
                    toast_text=t("clarify_empty_selection_toast", lang),
                    toast_type="warning",
                )
        else:
            answer = str(ctx.action_value.get("choice_label") or ctx.action_value.get("choice_value") or "").strip()

        resolved = resolve_gateway_clarify(clarify_id, answer)
        if not resolved:
            return build_callback_response(
                card_dict=build_clarify_retired_card(t("clarify_cancelled_notice", lang), lang=lang),
                toast_text=t("clarify_invalid_toast", lang),
                toast_type="warning",
            )
        self._clarify_messages.pop(clarify_id, None)
        return build_callback_response(
            card_dict=build_clarify_resolved_card(question, answer, ctx.clicker_id, lang=lang),
            toast_text=t("clarify_submitted_toast", lang),
            toast_type="success",
        )

    def _handle_picker(self, ctx: CardCallbackContext) -> Any:
        lang = self._language
        picker_id = str(ctx.action_value.get("picker_id") or "")
        state = self._pickers.get(picker_id)
        if state is None:
            return build_callback_response(
                card_dict=build_clarify_retired_card(t("picker_expired_notice", lang), lang=lang),
                toast_text=t("picker_expired_toast", lang),
                toast_type="warning",
            )

        refusal = picker_refusal(state.on_selected, ctx.clicker_id)
        if refusal:
            return build_callback_response(toast_text=refusal, toast_type="warning")

        action_kind = str(ctx.action_value.get("action_kind") or "select")
        if action_kind == "page":
            state.page = max(0, int(ctx.action_value.get("page", 0) or 0))
            if "provider" in ctx.action_value:
                state.selected_provider = str(ctx.action_value["provider"] or "")
            card = self._render_picker_card(state)
            return build_callback_response(card_dict=card)

        if action_kind == "provider":
            state.selected_provider = str(ctx.action_value.get("provider") or "")
            state.page = 0
            card = self._render_picker_card(state)
            return build_callback_response(card_dict=card)

        # Selection confirmed: synchronously replace with terminal card, execute async callback on main loop.
        chosen_value = str(ctx.action_value.get("value") or ctx.action_value.get("model") or "")
        chosen_label = str(ctx.action_value.get("label") or chosen_value)
        chosen_provider = str(ctx.action_value.get("provider") or state.selected_provider or state.current_provider)

        self._pickers.pop(picker_id, None)
        self._schedule_picker_callback(state, chosen_value=chosen_value, chosen_provider=chosen_provider)

        return build_callback_response(
            card_dict=build_picker_resolved_card(state.title, chosen_label, ctx.clicker_id, lang=lang),
            toast_text=t("picker_selected_toast", lang, label=chosen_label),
            toast_type="success",
        )

    def _render_picker_card(self, state: ActivePickerState) -> dict[str, Any]:
        lang = self._language
        if state.kind == "model":
            return build_model_picker_card(
                picker_id=state.picker_id,
                providers=state.providers,
                current_model=state.current_model,
                current_provider=state.current_provider,
                selected_provider=state.selected_provider or state.current_provider,
                page=state.page,
                lang=lang,
            )
        return build_choice_picker_card(
            picker_id=state.picker_id,
            title=state.title,
            choices=state.choices,
            page=state.page,
            lang=lang,
        )

    def _schedule_picker_callback(self, state: ActivePickerState, *, chosen_value: str, chosen_provider: str) -> None:
        callback = state.on_selected
        if callback is None:
            return
        lang = self._language
        loop: Optional[asyncio.AbstractEventLoop] = getattr(self._adapter, "_main_loop", None)

        async def _invoke() -> None:
            try:
                if state.kind == "model":
                    res = callback(state.chat_id, chosen_value, chosen_provider)
                else:
                    res = callback(state.chat_id, chosen_value)
                if asyncio.iscoroutine(res):
                    msg = await res
                else:
                    msg = res
                if isinstance(msg, str) and msg.strip() and state.message_id and self._adapter.transport is not None:
                    card = build_picker_resolved_card(
                        state.title,
                        msg.strip(),
                        t("actor_system_confirmed", lang),
                        lang=lang,
                    )
                    await self._adapter.transport.patch_message(
                        state.message_id,
                        json.dumps(card, ensure_ascii=False),
                    )
            except Exception as exc:
                logger.warning("[feishu_card2] Picker callback error: %s", exc, exc_info=True)

        if loop is not None and not loop.is_closed():
            try:
                running = asyncio.get_running_loop()
            except RuntimeError:
                running = None
            if running is loop:
                loop.create_task(_invoke())
            else:
                asyncio.run_coroutine_threadsafe(_invoke(), loop)

    def _handle_custom_or_form(self, ctx: CardCallbackContext) -> Any:
        lang = self._language
        text = format_custom_card_inbound_text(ctx, lang=lang)
        chat_id = ctx.chat_id
        if not chat_id:
            return build_callback_response(
                toast_text=t("card_action_missing_context_toast", lang),
                toast_type="warning",
            )

        reply_anchor = ctx.open_message_id if ctx.open_message_id else None
        chat_type = "group" if chat_id.startswith("oc_") else "dm"
        thread_id = self._adapter.lookup_thread_for_reply(reply_anchor)
        source = SessionSource(
            platform=self._adapter.platform,
            chat_id=chat_id,
            chat_type=chat_type,
            user_id=ctx.clicker_id or None,
            thread_id=thread_id,
        )
        evt = MessageEvent(
            text=text,
            source=source,
            message_id=f"card_cb_{uuid.uuid4().hex[:12]}",
            message_type=MessageType.TEXT,
            reply_to_message_id=reply_anchor,
            allow_gateway_control=False,
        )
        loop: Optional[asyncio.AbstractEventLoop] = getattr(self._adapter, "_main_loop", None)
        if loop is not None and not loop.is_closed():
            try:
                running = asyncio.get_running_loop()
            except RuntimeError:
                running = None
            coro = self._adapter.handle_message(evt)
            if running is loop:
                loop.create_task(coro)
            else:
                asyncio.run_coroutine_threadsafe(coro, loop)
        else:
            self._adapter._last_custom_event = evt  # helpful hook in sync unit tests without running loop

        return build_callback_response(toast_text=t("card_action_submitted_toast", lang), toast_type="success")
