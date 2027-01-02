"""Feishu Card 2.0 interactive callback router & security enforcement."""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import os
import threading
import time
import uuid
from collections import OrderedDict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Coroutine, Optional

try:
    from gateway.approval_actor import (
        approval_refusal,
        clarify_refusal,
        picker_refusal,
        refusal_text,
    )
except ImportError:  # pragma: no cover - defensive fallback if host moves approval_actor
    def approval_refusal(*_args: Any, **_kwargs: Any) -> Optional[str]:
        return "unauthorized"

    def clarify_refusal(*_args: Any, **_kwargs: Any) -> Optional[str]:
        return "unauthorized"

    def picker_refusal(*_args: Any, **_kwargs: Any) -> Optional[str]:
        return "unauthorized"

    def refusal_text(refusal: Any) -> str:
        return str(refusal or "Unauthorized")

try:
    from gateway.approval_actor import approval_is_list_only
except ImportError:  # pragma: no cover - backward compatibility with older Hermes versions
    def approval_is_list_only(_session_key: str, _request_id: Optional[str]) -> bool:
        return False

try:
    from gateway.approval_actor import slash_confirm_refusal
except ImportError:  # pragma: no cover - backward compatibility with older Hermes versions
    def slash_confirm_refusal(*_args: Any, **_kwargs: Any) -> Optional[str]:
        return None

try:
    from gateway.approval_actor import update_prompt_refusal
except ImportError:  # pragma: no cover - backward compatibility with older Hermes versions
    def update_prompt_refusal(*_args: Any, **_kwargs: Any) -> Optional[str]:
        return None

try:
    from approval.slash_confirm import resolve as resolve_slash_confirm
except ImportError:  # pragma: no cover - backward compatibility with older Hermes versions
    resolve_slash_confirm = None

from gateway.platforms.event import MessageEvent, MessageType, SessionSource
try:
    from tools.approval import resolve_gateway_approval_card
except ImportError:  # pragma: no cover - defensive fallback
    def resolve_gateway_approval_card(*_args: Any, **_kwargs: Any) -> int:
        return 0

try:
    from tools.clarify_gateway import get_pending, mark_awaiting_text, resolve_gateway_clarify
except ImportError:  # pragma: no cover - defensive fallback
    def get_pending(*_args: Any, **_kwargs: Any) -> Any:
        return None

    def mark_awaiting_text(*_args: Any, **_kwargs: Any) -> None:
        return None

    def resolve_gateway_clarify(*_args: Any, **_kwargs: Any) -> bool:
        return False

from .card_builder import (
    CLARIFY_MULTI_CHECKER_LIMIT,
    build_approval_resolved_card,
    build_choice_picker_card,
    build_clarify_resolved_card,
    build_clarify_retired_card,
    build_model_picker_card,
    build_picker_resolved_card,
    build_slash_confirm_resolved_card,
    build_update_prompt_resolved_card,
    build_vault_code_resolved_card,
    normalize_clarify_choices,
)
from .config import DEFAULT_LANGUAGE
from .i18n import get_approval_choice_label, t

logger = logging.getLogger(__name__)

_CHECKER_KEY_PREFIX = "clr_chk_"
_CHECKER_TRUE_STRINGS = frozenset({"true", "1", "yes", "y", "on", "checked"})
_CHECKER_FALSE_STRINGS = frozenset({"false", "0", "no", "n", "off", "unchecked", ""})


def _checker_index_from_key(key: Any) -> Optional[int]:
    """Return the option index for ``clr_chk_<digits>`` form keys, else ``None``."""
    if not isinstance(key, str) or not key.startswith(_CHECKER_KEY_PREFIX):
        return None
    suffix = key[len(_CHECKER_KEY_PREFIX):]
    return int(suffix) if suffix.isascii() and suffix.isdigit() else None


def _checker_value_is_checked(value: Any) -> bool:
    """Conservatively interpret a submitted checker form value (bool/int/str/list/dict/None).

    The exact wire shape of native Card 2.0 ``checker`` values in ``action.form_value`` (booleans,
    stringified booleans, selected lists, omitted keys for unchecked boxes) has not been confirmed
    against a live client; treat truthy shapes as checked and empty/false/missing shapes as unchecked.
    Note: a missing key in ``form_value`` means UNCHECKED (never inherit prior state).
    """
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    if isinstance(value, (int, float)):
        return value == 1
    if isinstance(value, str):
        norm = value.strip().lower()
        if norm in _CHECKER_TRUE_STRINGS:
            return True
        if norm in _CHECKER_FALSE_STRINGS:
            return False
        # Unknown non-empty strings (e.g. a client echoing the option label/value) count as checked.
        return bool(norm)
    if isinstance(value, (list, tuple, set)):
        # Non-empty selection list (possibly containing truthy markers/values) counts as checked;
        # an empty list or an explicit list of falsy markers (e.g. [False]) is unchecked.
        items = [v for v in value if v is not None]
        if not items:
            return False
        if all(isinstance(v, (bool, str)) for v in items):
            return any(_checker_value_is_checked(v) for v in items)
        return True
    if isinstance(value, dict):
        for k in ("checked", "selected", "value", "values", "options"):
            if k in value:
                return _checker_value_is_checked(value[k])
        return False
    return False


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
    event_id: str = ""


_DEFAULT_PICKER_TTL_SECONDS = 1800.0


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
    expires_at: float = field(default_factory=lambda: time.monotonic() + _DEFAULT_PICKER_TTL_SECONDS)


@dataclass
class ActiveSlashConfirmState:
    confirm_id: str
    session_key: str
    chat_id: str
    title: str
    message_id: str = ""


@dataclass
class ActiveVaultCodeState:
    prompt_id: str
    chat_id: str
    user_id: str
    site: str
    submit: Callable[[str], bool]
    expires_at: float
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
    raw_event_id = getattr(getattr(data, "header", None), "event_id", "")
    event_id = raw_event_id.strip() if isinstance(raw_event_id, str) else ""
    raw_value = getattr(action, "value", None)
    if isinstance(raw_value, str):
        try:
            loaded = json.loads(raw_value)
            action_value = loaded if isinstance(loaded, dict) else {"value": raw_value}
        except (ValueError, RecursionError):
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
        event_id=event_id,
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

    _MAX_APPROVAL_ENTRIES = 512
    _MAX_CLARIFY_ENTRIES = 512
    _MAX_PICKER_ENTRIES = 256
    _MAX_SLASH_CONFIRM_ENTRIES = 256
    _MAX_RESOLVED_SLASH_CONFIRMS = 512
    _MAX_VAULT_CODE_ENTRIES = 128
    _MAX_HANDLED_RESULTS = 512
    _HANDLED_RESULT_TTL_SECONDS = 1800.0
    _MAX_CALLBACK_EVENTS = 512
    _CALLBACK_EVENT_TTL_SECONDS = 300.0

    def __init__(self, adapter: Any) -> None:
        self._adapter = adapter
        self._lock = threading.Lock()
        self._pickers: OrderedDict[str, ActivePickerState] = OrderedDict()
        self._clarify_messages: OrderedDict[str, tuple[str, str, str, dict[str, str]]] = OrderedDict()  # clarify_id -> (message_id, question, chat_id, option_value_map)
        self._clarify_choices: dict[str, list[tuple[str, str]]] = {}  # clarify_id -> ordered (label, value) pairs for checker indices
        self._approvals: OrderedDict[str, tuple[str, str]] = OrderedDict()  # request_id/session_key -> (command summary, chat_id)
        self._approval_session_chats: OrderedDict[str, str] = OrderedDict()  # session_key -> chat_id
        self._slash_confirms: OrderedDict[str, ActiveSlashConfirmState] = OrderedDict()
        self._resolved_slash_confirms: OrderedDict[str, float] = OrderedDict()
        self._vault_codes: OrderedDict[str, ActiveVaultCodeState] = OrderedDict()
        self._active_update_prompt: Optional[tuple[str, str]] = None  # (prompt_id, chat_id)
        self._answered_update_prompts: OrderedDict[str, float] = OrderedDict()
        # event_id -> (handled_at, cached response) populated only AFTER successful handling.
        self._seen_callback_events: OrderedDict[str, tuple[float, Any]] = OrderedDict()
        # "<kind>:<id>" -> (handled_at, chat_id, rendered result card); replayed on duplicate clicks.
        self._handled_results: OrderedDict[str, tuple[float, str, dict[str, Any]]] = OrderedDict()

    def _remember_handled_result(self, kind: str, key: Optional[str], chat_id: str, card: dict[str, Any]) -> None:
        """Keep the rendered result card so a duplicate click/redelivery re-renders it instead of 'expired'."""
        if not key:
            return
        now = time.monotonic()
        with self._lock:
            cache_key = f"{kind}:{key}"
            self._handled_results[cache_key] = (now, str(chat_id or "").strip(), card)
            self._handled_results.move_to_end(cache_key)
            while self._handled_results:
                oldest_key, (ts, _cid, _card) = next(iter(self._handled_results.items()))
                if len(self._handled_results) > self._MAX_HANDLED_RESULTS or now - ts > self._HANDLED_RESULT_TTL_SECONDS:
                    self._handled_results.pop(oldest_key, None)
                    continue
                break

    def _handled_result_response(self, kind: str, key: Optional[str], chat_id: str) -> Any:
        """Response replaying the stored result card for ``kind:key`` in ``chat_id``; None when unknown."""
        if not key:
            return None
        with self._lock:
            entry = self._handled_results.get(f"{kind}:{key}")
            if entry is not None and time.monotonic() - entry[0] > self._HANDLED_RESULT_TTL_SECONDS:
                self._handled_results.pop(f"{kind}:{key}", None)
                entry = None
        if entry is None or not chat_id or entry[1] != str(chat_id).strip():
            return None
        # Card only (no toast): the clicker sees the same settled result, nothing is re-resolved.
        return build_callback_response(card_dict=entry[2])

    def _replay_or_expired_response(
        self,
        kind: str,
        key: Optional[str],
        chat_id: str,
        *,
        expired_card_factory: Callable[[], Optional[dict[str, Any]]],
        expired_toast: str,
    ) -> Any:
        """Replay a previously settled card when known, else build and return an expired-card response."""
        replay = self._handled_result_response(kind, key, chat_id)
        if replay is not None:
            return replay
        return build_callback_response(
            card_dict=expired_card_factory(),
            toast_text=expired_toast,
            toast_type="warning",
        )

    def _get_live_ttl_entry(self, store: OrderedDict[str, Any], key: Optional[str]) -> Any:
        """Fetch an unexpired entry from a TTL-keyed store, evicting it if already expired."""
        if not key:
            return None
        now = time.monotonic()
        with self._lock:
            entry = store.get(key)
            if entry is not None and entry.expires_at <= now:
                store.pop(key, None)
                return None
            return entry

    @property
    def _language(self) -> str:
        settings = getattr(self._adapter, "behavior_settings", None)
        return getattr(settings, "language", DEFAULT_LANGUAGE)

    def _adapter_extra(self) -> Any:
        return getattr(getattr(self._adapter, "config", None), "extra", None)

    def _unauthorized_toast(self) -> str:
        return t("card_action_unauthorized_toast", self._language)

    def _refused_response(
        self,
        clicker_id: str,
        chat_id: str,
        refused_text: Optional[str] = None,
        *,
        card_known: bool = False,
    ) -> Any:
        """Response to a click that failed admission; nothing is resolved either way.

        After a restart a DM ``oc_*`` chat is not known to be a DM and is checked as a group. If the
        card is unknown in memory and the clicker passes as a DM user, the card is stale rather than
        forbidden. Live cards known to this process keep their refusal message.
        """
        cid = str(chat_id or "").strip()
        if (
            not card_known
            and cid.startswith("oc_")
            and not self._has_cached_chat_type(cid)
            and self._is_actor_admitted(clicker_id, cid, chat_type="dm")
        ):
            return build_callback_response(
                toast_text=t("card_action_stale_toast", self._language), toast_type="warning"
            )
        return build_callback_response(toast_text=refused_text or self._unauthorized_toast(), toast_type="warning")

    def _get_open_main_loop(self) -> Optional[asyncio.AbstractEventLoop]:
        loop: Optional[asyncio.AbstractEventLoop] = getattr(self._adapter, "_main_loop", None)
        if loop is None or loop.is_closed():
            return None
        return loop

    def _schedule_on_main_loop(self, coro_factory: Callable[[], Coroutine[Any, Any, Any]]) -> bool:
        loop = self._get_open_main_loop()
        if loop is None:
            return False
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        coro = coro_factory()
        try:
            if running is loop:
                loop.create_task(coro)
            else:
                asyncio.run_coroutine_threadsafe(coro, loop)
            return True
        except RuntimeError:
            coro.close()
            return False

    def _build_event_source(
        self,
        *,
        chat_id: str,
        chat_type: str,
        user_id: Optional[str],
        thread_id: Optional[str],
        message_id: str,
        user_id_alt: Optional[str] = None,
    ) -> Any:
        alt = {"user_id_alt": user_id_alt} if user_id_alt else {}
        build_source_fn = getattr(self._adapter, "build_source", None)
        if callable(build_source_fn):
            return build_source_fn(
                chat_id=chat_id,
                chat_type=chat_type,
                user_id=user_id,
                thread_id=thread_id,
                message_id=message_id,
                **alt,
            )
        return SessionSource(
            platform=self._adapter.platform,
            chat_id=chat_id,
            chat_type=chat_type,
            user_id=user_id,
            thread_id=thread_id,
            **alt,
        )

    def _has_cached_chat_type(self, chat_id: str) -> bool:
        has_cached_fn = getattr(self._adapter, "has_cached_chat_type", None)
        if callable(has_cached_fn):
            try:
                return bool(has_cached_fn(chat_id))
            except Exception:  # noqa: BLE001 - __new__ adapters may lack cache attrs
                return False
        return chat_id in getattr(self._adapter, "_chat_types", {})

    def remember_approval(
        self,
        *,
        request_id: Optional[str],
        session_key: str,
        command: str,
        chat_id: str = "",
    ) -> None:
        req_key = str(request_id).strip() if request_id is not None else ""
        sess_key = str(session_key or "").strip()
        cid = str(chat_id or "").strip()
        key = req_key or sess_key
        with self._lock:
            if key:
                self._handled_results.pop(f"approval:{key}", None)
                self._approvals[key] = (command, cid)
                self._approvals.move_to_end(key)
                while len(self._approvals) > self._MAX_APPROVAL_ENTRIES:
                    self._approvals.popitem(last=False)
            if sess_key and cid:
                self._approval_session_chats[sess_key] = cid
                self._approval_session_chats.move_to_end(sess_key)
                while len(self._approval_session_chats) > self._MAX_APPROVAL_ENTRIES:
                    self._approval_session_chats.popitem(last=False)

    def remember_clarify(
        self,
        clarify_id: str,
        message_id: str,
        question: str,
        *,
        chat_id: str = "",
        option_value_map: Optional[dict[str, str]] = None,
        choices: Optional[list[Any]] = None,
    ) -> None:
        if clarify_id and message_id:
            normalized = (
                normalize_clarify_choices(choices)[:CLARIFY_MULTI_CHECKER_LIMIT]
                if choices is not None
                else None
            )
            with self._lock:
                self._handled_results.pop(f"clarify:{clarify_id}", None)
                if normalized is not None:
                    self._clarify_choices[clarify_id] = normalized
                else:
                    self._clarify_choices.pop(clarify_id, None)
                self._clarify_messages[clarify_id] = (
                    message_id,
                    question,
                    str(chat_id or "").strip(),
                    dict(option_value_map or {}),
                )
                self._clarify_messages.move_to_end(clarify_id)
                while len(self._clarify_messages) > self._MAX_CLARIFY_ENTRIES:
                    evicted_id, _ = self._clarify_messages.popitem(last=False)
                    self._clarify_choices.pop(evicted_id, None)

    def _forget_clarify(self, clarify_id: str) -> None:
        """Drop all per-clarify state (call under self._lock)."""
        self._clarify_messages.pop(clarify_id, None)
        self._clarify_choices.pop(clarify_id, None)

    def get_clarify_option_map(self, clarify_id: str) -> dict[str, str]:
        with self._lock:
            entry = self._clarify_messages.get(clarify_id)
        if not entry or len(entry) < 4:
            return {}
        return dict(entry[3])

    def get_clarify_message(self, clarify_id: str) -> Optional[tuple[str, str]]:
        with self._lock:
            entry = self._clarify_messages.get(clarify_id)
        if not entry:
            return None
        return (entry[0], entry[1])

    def get_clarify_chat_id(self, clarify_id: str) -> str:
        with self._lock:
            entry = self._clarify_messages.get(clarify_id)
        if not entry or len(entry) < 3:
            return ""
        return entry[2]

    def register_picker(self, state: ActivePickerState) -> None:
        now = time.monotonic()
        with self._lock:
            for pid, entry in list(self._pickers.items()):
                if entry.expires_at <= now:
                    self._pickers.pop(pid, None)
            self._pickers[state.picker_id] = state
            self._pickers.move_to_end(state.picker_id)
            while len(self._pickers) > self._MAX_PICKER_ENTRIES:
                self._pickers.popitem(last=False)

    def register_slash_confirm(self, state: ActiveSlashConfirmState) -> None:
        if not state.confirm_id:
            return
        with self._lock:
            self._resolved_slash_confirms.pop(state.confirm_id, None)
            self._slash_confirms[state.confirm_id] = state
            self._slash_confirms.move_to_end(state.confirm_id)
            while len(self._slash_confirms) > self._MAX_SLASH_CONFIRM_ENTRIES:
                self._slash_confirms.popitem(last=False)

    def register_vault_code(self, state: ActiveVaultCodeState) -> None:
        now = time.monotonic()
        with self._lock:
            self._handled_results.pop(f"vault_code:{state.prompt_id}", None)
            for pid, entry in list(self._vault_codes.items()):
                if entry.expires_at <= now:
                    self._vault_codes.pop(pid, None)
            self._vault_codes[state.prompt_id] = state
            self._vault_codes.move_to_end(state.prompt_id)
            while len(self._vault_codes) > self._MAX_VAULT_CODE_ENTRIES:
                self._vault_codes.popitem(last=False)

    def register_update_prompt(self, prompt_id: str, chat_id: str) -> None:
        with self._lock:
            self._answered_update_prompts.pop(prompt_id, None)
            self._active_update_prompt = (prompt_id, str(chat_id or "").strip())

    def _remember_answered_update_prompt(self, key: str) -> None:
        """Record an answered update prompt (call under ``self._lock``)."""
        self._answered_update_prompts[key] = time.monotonic()
        self._answered_update_prompts.move_to_end(key)
        while len(self._answered_update_prompts) > 64:
            self._answered_update_prompts.popitem(last=False)

    def _is_group_admin(self, clicker_id: str) -> bool:
        """Return True if ``clicker_id`` is explicitly listed in ``group_allow_admin_from``."""
        uid = str(clicker_id or "").strip()
        if not uid:
            return False
        extra = self._adapter_extra()
        if not isinstance(extra, dict):
            return False
        raw = extra.get("group_allow_admin_from")
        if raw is None:
            return False
        if isinstance(raw, (list, tuple, set, frozenset)):
            items = raw
        elif isinstance(raw, str):
            items = (s for s in raw.split(",") if s.strip())
        else:
            items = (raw,)
        return uid in {str(it).strip() for it in items if str(it).strip()}

    def _resolve_chat_type(self, chat_id: str) -> str:
        cid = str(chat_id or "").strip()
        if cid.startswith("ou_"):
            return "dm"
        lookup = getattr(self._adapter, "lookup_chat_type", None)
        if callable(lookup):
            return str(lookup(cid, default="group") or "group")
        return "group" if cid.startswith("oc_") else "dm"

    def _resolve_cold_card_chat_type(self, chat_id: str) -> str | None:
        """Resolve an uncached ``oc_*`` chat's type via ``get_chat_info`` (bounded, non-deadlocking).

        Card callbacks run on the WS thread while ``get_chat_info`` is async. Off the main loop
        thread we await it via ``run_coroutine_threadsafe`` (or ``asyncio.run`` in sync unit tests
        with no main loop). On a running loop thread we never block; callers then fail closed.
        """
        cid = str(chat_id or "").strip()
        if not cid.startswith("oc_") or self._has_cached_chat_type(cid):
            return None
        # Prefer _fetch_chat_info_strict on real adapters so transient REST failures return None
        # rather than caching get_chat_info()'s fail-closed "group" fallback for a real DM.
        strict_fetch = getattr(self._adapter, "_fetch_chat_info_strict", None)
        instance_dict = getattr(self._adapter, "__dict__", None)
        has_custom_get_info = isinstance(instance_dict, dict) and "get_chat_info" in instance_dict
        get_info = (
            getattr(self._adapter, "get_chat_info", None)
            if has_custom_get_info or not callable(strict_fetch)
            else strict_fetch
        )
        if not callable(get_info):
            return None

        async def _fetch() -> str | None:
            try:
                info = await asyncio.wait_for(get_info(cid), timeout=1.5)
            except Exception as exc:  # noqa: BLE001 - REST lookup failure falls back to fail-closed
                logger.debug("[feishu_card2] Cold-start card chat_type lookup failed for %s: %s", cid, exc)
                return None
            if not isinstance(info, dict):
                return None
            raw = str(info.get("type") or "").strip().lower()
            if raw in {"dm", "p2p"}:
                normalized = "dm"
            elif raw == "group":
                normalized = "group"
            elif any(tok in raw for tok in ("forum", "topic", "thread")):
                normalized = "forum"
            else:
                return None
            remember = getattr(self._adapter, "remember_chat_type", None)
            if callable(remember):
                try:
                    remember(cid, normalized)
                except Exception as exc:  # noqa: BLE001 - cache write must not fail resolution
                    logger.debug("[feishu_card2] remember_chat_type(%s) failed: %s", cid, exc)
            return normalized

        try:
            asyncio.get_running_loop()
            return None
        except RuntimeError:
            pass
        loop = self._get_open_main_loop()
        fut = None
        try:
            if loop is not None:
                fut = asyncio.run_coroutine_threadsafe(_fetch(), loop)
                return fut.result(timeout=2.0)
            return asyncio.run(_fetch())
        except Exception as exc:  # noqa: BLE001 - any lookup error fails closed to group check
            if fut is not None:
                fut.cancel()
            logger.debug("[feishu_card2] Cold-start card chat_type resolution failed for %s: %s", cid, exc)
            return None

    def _is_actor_admitted(self, clicker_id: str, chat_id: str, chat_type: Optional[str] = None) -> bool:
        """Check adapter-level admission / allowlists (fail-closed, unified with inbound authz)."""
        if not clicker_id or not str(chat_id or "").strip():
            return False
        cid = str(chat_id).strip()
        explicit = str(chat_type or "").strip().lower()
        if not explicit and cid.startswith("oc_") and not self._has_cached_chat_type(cid):
            # Cold-start oc_* chat (post-restart / LRU miss): _resolve_chat_type would guess "group"
            # and reject DM card clicks under allow_all_users=true. Resolve the real chat_type
            # first (caches it for downstream handlers); fall back to fail-closed "group" on error.
            resolved_type = self._resolve_cold_card_chat_type(cid) or "group"
        else:
            resolved_type = explicit or self._resolve_chat_type(cid)
        auth_fn = getattr(self._adapter, "_is_inbound_fetch_authorized", None)
        if callable(auth_fn):
            return bool(
                auth_fn(
                    sender_open_id=clicker_id,
                    chat_type=resolved_type,
                    chat_id=chat_id,
                )
            )
        return False

    def _get_cached_callback_event(self, event_id: str) -> Any:
        if not event_id:
            return None
        now = time.monotonic()
        with self._lock:
            while self._seen_callback_events:
                oldest_id, (ts, _resp) = next(iter(self._seen_callback_events.items()))
                if len(self._seen_callback_events) > self._MAX_CALLBACK_EVENTS or now - ts > self._CALLBACK_EVENT_TTL_SECONDS:
                    self._seen_callback_events.pop(oldest_id, None)
                    continue
                break
            entry = self._seen_callback_events.get(event_id)
            if entry is not None and now - entry[0] <= self._CALLBACK_EVENT_TTL_SECONDS:
                return entry[1]
            return None

    def _remember_callback_event(self, event_id: str, resp: Any) -> None:
        if not event_id:
            return
        now = time.monotonic()
        with self._lock:
            self._seen_callback_events[event_id] = (now, resp)
            self._seen_callback_events.move_to_end(event_id)
            while len(self._seen_callback_events) > self._MAX_CALLBACK_EVENTS:
                self._seen_callback_events.popitem(last=False)

    def handle_action_sync(self, data: Any) -> Any:
        """Process a card.action.trigger event synchronously within 3 seconds."""
        ctx = extract_card_callback(data)
        if ctx.event_id:
            cached = self._get_cached_callback_event(ctx.event_id)
            if cached is not None:
                return cached
        route = str(ctx.action_value.get("hermes_route") or "").strip().lower()

        if route == "approval":
            resp = self._handle_approval(ctx)
        elif route == "clarify":
            resp = self._handle_clarify(ctx)
        elif route == "picker":
            resp = self._handle_picker(ctx)
        elif route == "slash_confirm":
            resp = self._handle_slash_confirm(ctx)
        elif route == "vault_code":
            resp = self._handle_vault_code(ctx)
        elif route == "update_prompt":
            resp = self._handle_update_prompt(ctx)
        elif route == "stream_stop":
            resp = self._handle_stream_stop(ctx)
        else:
            resp = self._handle_custom_or_form(ctx)
        if ctx.event_id:
            self._remember_callback_event(ctx.event_id, resp)
        return resp

    def _handle_approval(self, ctx: CardCallbackContext) -> Any:
        lang = self._language
        raw_req = ctx.action_value.get("request_id")
        if raw_req is None:
            request_id: Optional[str] = None
        elif isinstance(raw_req, (str, int)) and not isinstance(raw_req, bool):
            request_id = str(raw_req).strip() or None
        else:
            return build_callback_response(toast_text=self._unauthorized_toast(), toast_type="warning")

        session_key = str(ctx.action_value.get("session_key") or "").strip()
        raw_choice = ctx.action_value.get("choice")
        choice = str("deny" if raw_choice is None else raw_choice).strip().lower()
        approval_key = request_id or session_key
        with self._lock:
            stored = self._approvals.get(approval_key) if approval_key else None
            sess_chat_id = self._approval_session_chats.get(session_key, "") if session_key else ""
        expected_chat_id = (stored[1] if isinstance(stored, tuple) and len(stored) >= 2 else "") or sess_chat_id

        if not ctx.chat_id or (expected_chat_id and ctx.chat_id != expected_chat_id):
            if approval_is_list_only(session_key, request_id):
                return build_callback_response()
            return build_callback_response(toast_text=self._unauthorized_toast(), toast_type="warning")

        if not ctx.clicker_id:
            if approval_is_list_only(session_key, request_id):
                return build_callback_response()
            return build_callback_response(toast_text=self._unauthorized_toast(), toast_type="warning")

        if choice not in {"once", "session", "always", "deny"}:
            if approval_is_list_only(session_key, request_id):
                return build_callback_response()
            return build_callback_response(
                toast_text=t("approval_invalid_choice_toast", lang),
                toast_type="warning",
            )

        admitted = self._is_actor_admitted(ctx.clicker_id, ctx.chat_id)
        extra = self._adapter_extra()
        refusal = approval_refusal(
            session_key,
            ctx.clicker_id,
            extra=extra,
            request_id=request_id,
            choice=choice,
            admitted=admitted,
        )
        if refusal:
            if approval_is_list_only(session_key, request_id):
                return build_callback_response()
            if not admitted:
                with self._lock:
                    card_known = bool(approval_key and approval_key in self._approvals)
                return self._refused_response(
                    ctx.clicker_id, ctx.chat_id, refusal_text(refusal), card_known=card_known
                )
            return build_callback_response(
                toast_text=refusal_text(refusal),
                toast_type="warning",
            )

        resolved_count = resolve_gateway_approval_card(
            session_key,
            choice,
            request_id,
            actor_id=ctx.clicker_id,
            extra=extra,
            admitted=admitted,
        )
        if resolved_count <= 0:
            if not admitted:
                if approval_is_list_only(session_key, request_id):
                    return build_callback_response()
                with self._lock:
                    card_known = bool(approval_key and approval_key in self._approvals)
                return self._refused_response(ctx.clicker_id, ctx.chat_id, card_known=card_known)
            # Replay a settled result only when no live approval was resolved; a live request with
            # a reused ID must never be shadowed by an older cached card.
            replay = self._handled_result_response("approval", request_id, ctx.chat_id)
            if replay is not None:
                return replay
            with self._lock:
                popped = self._approvals.pop(approval_key, None) if approval_key else None
            saved_cmd = popped[0] if isinstance(popped, tuple) else (popped or "")
            command = saved_cmd or str(ctx.action_value.get("command") or "")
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

        with self._lock:
            popped = self._approvals.pop(approval_key, None) if approval_key else None
        saved_cmd = popped[0] if isinstance(popped, tuple) else (popped or "")
        command = saved_cmd or str(ctx.action_value.get("command") or "")
        decision_label = get_approval_choice_label(choice, lang)

        card = build_approval_resolved_card(
            command=command,
            decision_label=decision_label,
            actor_id=ctx.clicker_id,
            approved=(choice != "deny"),
            lang=lang,
        )
        self._remember_handled_result("approval", request_id, ctx.chat_id, card)
        return build_callback_response(
            card_dict=card,
            toast_text=t("approval_result_toast", lang, decision=decision_label),
            toast_type="success",
        )

    def _handle_clarify(self, ctx: CardCallbackContext) -> Any:
        lang = self._language
        clarify_id = str(ctx.action_value.get("clarify_id") or "").strip()
        mode = str(ctx.action_value.get("mode") or "single").strip().lower()
        expected_chat_id = self.get_clarify_chat_id(clarify_id)
        if not ctx.chat_id or (expected_chat_id and ctx.chat_id != expected_chat_id):
            return build_callback_response(toast_text=self._unauthorized_toast(), toast_type="warning")

        admitted = self._is_actor_admitted(ctx.clicker_id, ctx.chat_id)
        if not admitted:
            card_known = bool(expected_chat_id or (clarify_id and get_pending(clarify_id) is not None))
            return self._refused_response(ctx.clicker_id, ctx.chat_id, card_known=card_known)

        extra = self._adapter_extra()
        refusal = clarify_refusal(
            clarify_id,
            ctx.clicker_id,
            extra=extra,
            admitted=admitted,
        )
        if refusal:
            return build_callback_response(toast_text=refusal_text(refusal), toast_type="warning")

        pending = get_pending(clarify_id)
        if pending is None:
            replay = self._handled_result_response("clarify", clarify_id, ctx.chat_id)
            if replay is not None:
                return replay
            with self._lock:
                self._forget_clarify(clarify_id)
            expired_notice = t("clarify_expired_notice", lang)
            return build_callback_response(
                card_dict=build_clarify_retired_card(expired_notice, lang=lang),
                toast_text=expired_notice,
                toast_type="warning",
            )

        clarify_entry = self.get_clarify_message(clarify_id)
        question = str(getattr(pending, "question", "") or (clarify_entry[1] if clarify_entry else ""))
        if mode == "custom_text":
            if not mark_awaiting_text(clarify_id):
                with self._lock:
                    self._forget_clarify(clarify_id)
                return build_callback_response(
                    card_dict=build_clarify_retired_card(t("clarify_cancelled_notice", lang), lang=lang),
                    toast_text=t("clarify_invalid_toast", lang),
                    toast_type="warning",
                )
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

        if mode == "single_custom_form":
            form = ctx.form_value or {}
            custom = str(form.get("clarify_custom_text") or "").strip()
            if not custom:
                return build_callback_response(
                    toast_text=t("clarify_custom_empty_toast", lang),
                    toast_type="warning",
                )
            answer = custom
            display_answer = custom
        elif mode == "multi_submit":
            # Native checker-form cards emit mode=multi_submit (legacy dropdown cards use
            # multi_form). Every multi_submit is therefore FORM-AUTHORITATIVE: unchecked boxes may
            # be omitted from action.form_value entirely (instead of reported as False), and a
            # missing key always means UNCHECKED — never fall back to prior state (which no longer
            # exists on the server either). Unconfirmed against a live client; see PR #32.
            form = ctx.form_value if isinstance(ctx.form_value, dict) else {}
            custom = str(form.get("clarify_custom_text") or "").strip()
            with self._lock:
                ordered = list(self._clarify_choices.get(clarify_id) or [])[:CLARIFY_MULTI_CHECKER_LIMIT]
            if not ordered:
                # Session index lost (e.g. restart/eviction) -> rebuild via the SAME shared
                # normalization + dedup used at render time so clr_chk_<i> indices stay aligned.
                ordered = normalize_clarify_choices(getattr(pending, "choices", None))[:CLARIFY_MULTI_CHECKER_LIMIT]
            checked = sorted(
                {
                    idx
                    for key, value in form.items()
                    if (idx := _checker_index_from_key(key)) is not None
                    and 0 <= idx < len(ordered)
                    and _checker_value_is_checked(value)
                }
            )
            items = [ordered[i][1] for i in checked]
            picked_labels = [ordered[i][0] or ordered[i][1] for i in checked]
            if custom:
                items.append(custom)
                picked_labels.append(custom)
            if not items:
                return build_callback_response(
                    toast_text=t("clarify_empty_selection_toast", lang),
                    toast_type="warning",
                )
            answer = json.dumps(items, ensure_ascii=False)
            display_answer = ", ".join(picked_labels)
        elif mode == "multi_form":
            form = ctx.form_value if isinstance(ctx.form_value, dict) else {}
            selected = form.get("clarify_choices")
            custom = str(form.get("clarify_custom_text") or "").strip()
            option_map = self.get_clarify_option_map(clarify_id)
            items: list[str] = []
            if isinstance(selected, list):
                for x in selected:
                    raw_item = str(x)
                    if raw_item.strip():
                        items.append(option_map.get(raw_item, raw_item))
            elif selected:
                raw_item = str(selected)
                items.append(option_map.get(raw_item, raw_item))
            if custom:
                items.append(custom)
            if not items:
                return build_callback_response(
                    toast_text=t("clarify_empty_selection_toast", lang),
                    toast_type="warning",
                )
            # Core decodes a multi-select answer only from a JSON array string (``clarify_tool._clean_answer``).
            answer = json.dumps(items, ensure_ascii=False)
            display_answer = ", ".join(items)
        elif mode.startswith("multi_"):
            # Retired/unknown multi-select modes (e.g. unpublished multi_toggle) must not fall
            # through to single-choice index resolution.
            return build_callback_response(
                toast_text=t("clarify_invalid_toast", lang),
                toast_type="warning",
            )
        else:
            answer = self._resolve_single_clarify_choice(pending, ctx.action_value)
            display_answer = answer
            if not answer:
                return build_callback_response(
                    toast_text=t("clarify_empty_choice_toast", lang),
                    toast_type="warning",
                )

        resolved = resolve_gateway_clarify(clarify_id, answer)
        if not resolved:
            with self._lock:
                self._forget_clarify(clarify_id)
            return build_callback_response(
                card_dict=build_clarify_retired_card(t("clarify_cancelled_notice", lang), lang=lang),
                toast_text=t("clarify_invalid_toast", lang),
                toast_type="warning",
            )
        with self._lock:
            self._forget_clarify(clarify_id)
        card = build_clarify_resolved_card(question, display_answer, ctx.clicker_id, lang=lang)
        self._remember_handled_result("clarify", clarify_id, ctx.chat_id, card)
        return build_callback_response(
            card_dict=card,
            toast_text=t("clarify_submitted_toast", lang),
            toast_type="success",
        )

    @staticmethod
    def _resolve_single_clarify_choice(pending: Any, action_value: dict[str, Any]) -> str:
        """Answer for a single-choice tap: the full server-side choice at ``choice_index``.

        Card values carry truncated labels; core maps an answer back to its raw choice only on an exact
        match, so the pending entry's own choice is authoritative. Without server-side choices (legacy
        cores / test doubles) fall back to the card value. An invalid index yields ``""``.
        """
        choices = getattr(pending, "choices", None)
        if isinstance(choices, (list, tuple)) and choices:
            raw_idx = action_value.get("choice_index")
            if isinstance(raw_idx, bool):
                return ""
            try:
                idx = int(raw_idx)
            except (TypeError, ValueError):
                return ""
            if not 0 <= idx < len(choices):
                return ""
            item = choices[idx]
            if isinstance(item, dict):
                item = item.get("value") or item.get("label") or ""
            return str(item or "").strip()
        return str(action_value.get("choice_label") or action_value.get("choice_value") or "").strip()

    def _handle_picker(self, ctx: CardCallbackContext) -> Any:
        lang = self._language
        picker_id = str(ctx.action_value.get("picker_id") or "").strip()
        admitted = self._is_actor_admitted(ctx.clicker_id, ctx.chat_id)
        if not admitted:
            with self._lock:
                card_known = bool(picker_id and picker_id in self._pickers)
            return self._refused_response(ctx.clicker_id, ctx.chat_id, card_known=card_known)

        state = self._get_live_ttl_entry(self._pickers, picker_id)
        if state is None:
            return self._replay_or_expired_response(
                "picker",
                picker_id,
                ctx.chat_id,
                expired_card_factory=lambda: build_clarify_retired_card(t("picker_expired_notice", lang), lang=lang),
                expired_toast=t("picker_expired_toast", lang),
            )

        if state.chat_id and ctx.chat_id != state.chat_id:
            return build_callback_response(toast_text=self._unauthorized_toast(), toast_type="warning")

        refusal = picker_refusal(state.on_selected, ctx.clicker_id, extra=self._adapter_extra())
        if refusal:
            return build_callback_response(toast_text=refusal_text(refusal), toast_type="warning")

        action_kind = str(ctx.action_value.get("action_kind") or "").strip().lower()
        if action_kind == "page":
            raw_page = ctx.action_value.get("page", 0)
            if isinstance(raw_page, bool):
                return build_callback_response(
                    toast_text=t("picker_invalid_selection_toast", lang),
                    toast_type="warning",
                )
            try:
                parsed_page = max(0, int(0 if raw_page is None or raw_page == "" else raw_page))
            except (TypeError, ValueError):
                return build_callback_response(
                    toast_text=t("picker_invalid_selection_toast", lang),
                    toast_type="warning",
                )
            with self._lock:
                state.page = parsed_page
                if "provider" in ctx.action_value:
                    resolved_prov = self._match_picker_provider(state, str(ctx.action_value["provider"] or ""))
                    if resolved_prov is not None:
                        state.selected_provider = resolved_prov
                card = self._render_picker_card(state)
            return build_callback_response(card_dict=card)

        if action_kind == "provider":
            chosen_prov = (
                ctx.option
                if isinstance(ctx.option, str) and ctx.option.strip()
                else ctx.action_value.get("provider")
            )
            with self._lock:
                resolved_prov = self._match_picker_provider(state, str(chosen_prov or ""))
                if resolved_prov is not None:
                    state.selected_provider = resolved_prov
                    state.page = 0
                card = self._render_picker_card(state)
            return build_callback_response(card_dict=card)

        if action_kind != "select":
            return build_callback_response(
                toast_text=t("picker_invalid_selection_toast", lang),
                toast_type="warning",
            )

        raw_value = str(ctx.action_value.get("value") or ctx.action_value.get("model") or "").strip()
        raw_provider = str(ctx.action_value.get("provider") or "").strip()
        with self._lock:
            matched = self._match_picker_selection(state, raw_value, raw_provider)
        if matched is None:
            return build_callback_response(
                toast_text=t("picker_invalid_selection_toast", lang),
                toast_type="warning",
            )
        chosen_value, chosen_label, chosen_provider = matched

        if state.on_selected is not None and self._get_open_main_loop() is None:
            logger.warning("[feishu_card2] Picker %s cannot dispatch callback: main loop unavailable", picker_id)
            return build_callback_response(
                toast_text=t("card_action_unavailable_toast", lang),
                toast_type="warning",
            )

        with self._lock:
            popped_state = self._pickers.pop(picker_id, None)
        if popped_state is None:
            return self._replay_or_expired_response(
                "picker",
                picker_id,
                ctx.chat_id,
                expired_card_factory=lambda: build_clarify_retired_card(t("picker_expired_notice", lang), lang=lang),
                expired_toast=t("picker_expired_toast", lang),
            )

        message_id = popped_state.message_id or ctx.open_message_id
        self._schedule_picker_callback(
            popped_state,
            chosen_value=chosen_value,
            chosen_provider=chosen_provider,
            message_id=message_id,
        )

        card = build_picker_resolved_card(popped_state.title, chosen_label, ctx.clicker_id, lang=lang, markdown_body=(popped_state.kind != "model"))
        self._remember_handled_result("picker", picker_id, ctx.chat_id, card)
        return build_callback_response(
            card_dict=card,
            toast_text=t("picker_selected_toast", lang, label=chosen_label),
            toast_type="success",
        )

    @staticmethod
    def _match_picker_provider(state: ActivePickerState, candidate: str) -> Optional[str]:
        """Validate a provider selection against ``state.providers`` (matching full or 120-char truncated slug)."""
        target = candidate.strip()
        if not target:
            return None
        for p in state.providers or ():
            if isinstance(p, dict):
                slug = str(p.get("slug") or p.get("id") or p.get("name") or "").strip()
            else:
                slug = str(getattr(p, "slug", "") or getattr(p, "id", "") or getattr(p, "name", "")).strip()
            if slug and (slug == target or slug[:120] == target):
                return slug
        return None

    @classmethod
    def _match_picker_selection(
        cls,
        state: ActivePickerState,
        raw_value: str,
        raw_provider: str,
    ) -> Optional[tuple[str, str, str]]:
        """Validate a terminal picker selection against server-side state and return ``(value, label, provider)``."""
        target_val = raw_value.strip()
        if not target_val:
            return None
        if state.kind == "model":
            prov_candidate = raw_provider or state.selected_provider or state.current_provider
            resolved_prov = cls._match_picker_provider(state, prov_candidate)
            if resolved_prov is None:
                return None
            for p in state.providers or ():
                if isinstance(p, dict):
                    slug = str(p.get("slug") or p.get("id") or p.get("name") or "").strip()
                    models = p.get("models") or ()
                else:
                    slug = str(getattr(p, "slug", "") or getattr(p, "id", "") or getattr(p, "name", "")).strip()
                    models = getattr(p, "models", None) or ()
                if slug != resolved_prov:
                    continue
                for m in models:
                    if isinstance(m, dict):
                        m_id = str(m.get("id") or m.get("model") or "").strip()
                    else:
                        m_id = str(getattr(m, "id", "") or getattr(m, "model", "") or m).strip()
                    if m_id and m_id == target_val:
                        return (m_id, f"{resolved_prov}/{m_id}", resolved_prov)
            return None

        for item in state.choices or ():
            if not isinstance(item, dict):
                continue
            val = str(item.get("value") or "").strip()
            if val and val == target_val:
                label = str(item.get("label") or val).strip() or val
                return (val, label, "")
        return None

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

    def _schedule_picker_callback(
        self,
        state: ActivePickerState,
        *,
        chosen_value: str,
        chosen_provider: str,
        message_id: str = "",
    ) -> None:
        callback = state.on_selected
        if callback is None:
            return
        lang = self._language
        target_mid = message_id or state.message_id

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
                if isinstance(msg, str) and msg.strip() and target_mid and self._adapter.transport is not None:
                    card = build_picker_resolved_card(
                        state.title,
                        msg.strip(),
                        t("actor_system_confirmed", lang),
                        lang=lang,
                        markdown_body=(state.kind != "model"),
                    )
                    await self._adapter.transport.patch_message(
                        target_mid,
                        json.dumps(card, ensure_ascii=False),
                    )
            except Exception as exc:
                logger.warning("[feishu_card2] Picker callback error: %s", exc, exc_info=True)
                if target_mid and getattr(self._adapter, "transport", None) is not None:
                    err_card = build_clarify_retired_card(t("picker_callback_failed_notice", lang), lang=lang)
                    try:
                        await self._adapter.transport.patch_message(
                            target_mid,
                            json.dumps(err_card, ensure_ascii=False),
                        )
                    except Exception as patch_exc:
                        logger.debug("[feishu_card2] Picker error card patch failed: %s", patch_exc)

        if not self._schedule_on_main_loop(_invoke):
            logger.warning("[feishu_card2] Failed to schedule picker callback for picker_id=%s", state.picker_id)

    def _handle_slash_confirm(self, ctx: CardCallbackContext) -> Any:
        lang = self._language
        confirm_id = str(ctx.action_value.get("confirm_id") or "").strip()
        choice = str(ctx.action_value.get("choice") or "cancel").strip().lower()
        if choice not in {"once", "always", "cancel"}:
            choice = "cancel"
        with self._lock:
            already_resolved = bool(confirm_id and confirm_id in self._resolved_slash_confirms)
            state = self._slash_confirms.get(confirm_id) if confirm_id else None
        session_key = state.session_key if state is not None else str(ctx.action_value.get("session_key") or "").strip()
        # Never trust client-supplied chat_id when server-side state is absent.
        expected_chat_id = state.chat_id if state is not None else ""
        title = state.title if state is not None else str(ctx.action_value.get("title") or "")

        if not ctx.chat_id or (expected_chat_id and ctx.chat_id != expected_chat_id):
            return build_callback_response(toast_text=self._unauthorized_toast(), toast_type="warning")

        admitted = self._is_actor_admitted(ctx.clicker_id, ctx.chat_id)
        if not admitted:
            return self._refused_response(
                ctx.clicker_id, ctx.chat_id, card_known=bool(state is not None or already_resolved)
            )

        refusal = slash_confirm_refusal(
            session_key,
            confirm_id,
            ctx.clicker_id,
            extra=self._adapter_extra(),
            admitted=admitted,
        )
        if refusal:
            return build_callback_response(toast_text=refusal_text(refusal), toast_type="warning")

        if not callable(resolve_slash_confirm):
            return build_callback_response(
                toast_text=t("slash_confirm_unavailable_toast", lang),
                toast_type="warning",
            )

        # A repeat click gets a toast only: any card here would overwrite the result patched in later.
        already_handled_toast = t("slash_confirm_expired_toast", lang)
        if already_resolved:
            return build_callback_response(toast_text=already_handled_toast, toast_type="warning")

        # Require registered server-side state so cross-chat verification cannot be bypassed
        # (upstream approval.slash_confirm._pending is in-memory only anyway).
        if not confirm_id or state is None or not session_key:
            return build_callback_response(
                card_dict=build_clarify_retired_card(t("slash_confirm_expired_notice", lang), lang=lang),
                toast_text=t("slash_confirm_expired_toast", lang),
                toast_type="warning",
            )

        if self._get_open_main_loop() is None:
            logger.warning("[feishu_card2] slash_confirm %s cannot dispatch: main loop unavailable", confirm_id)
            return build_callback_response(
                toast_text=t("card_action_unavailable_toast", lang),
                toast_type="warning",
            )

        with self._lock:
            if confirm_id in self._resolved_slash_confirms:
                return build_callback_response(toast_text=already_handled_toast, toast_type="warning")
            popped_state = self._slash_confirms.pop(confirm_id, None)
            self._resolved_slash_confirms[confirm_id] = time.monotonic()
            self._resolved_slash_confirms.move_to_end(confirm_id)
            while len(self._resolved_slash_confirms) > self._MAX_RESOLVED_SLASH_CONFIRMS:
                self._resolved_slash_confirms.popitem(last=False)

        decision_key = {
            "once": "slash_confirm_once",
            "always": "slash_confirm_always",
            "cancel": "slash_confirm_cancel",
        }[choice]
        decision_label = t(decision_key, lang)
        cancelled = choice == "cancel"

        self._schedule_slash_confirm_resolve(
            session_key=session_key,
            confirm_id=confirm_id,
            choice=choice,
            title=title,
            decision_label=decision_label,
            actor_id=ctx.clicker_id,
            cancelled=cancelled,
            message_id=(popped_state.message_id if popped_state is not None else "") or ctx.open_message_id,
        )

        card = build_slash_confirm_resolved_card(
            title=title,
            decision_label=decision_label,
            actor_id=ctx.clicker_id,
            cancelled=cancelled,
            lang=lang,
        )
        return build_callback_response(
            card_dict=card,
            toast_text=t("slash_confirm_result_toast", lang, decision=decision_label),
            toast_type="info" if cancelled else "success",
        )

    def _schedule_slash_confirm_resolve(
        self,
        *,
        session_key: str,
        confirm_id: str,
        choice: str,
        title: str,
        decision_label: str,
        actor_id: str,
        cancelled: bool,
        message_id: str,
    ) -> None:
        if not callable(resolve_slash_confirm):
            return
        lang = self._language

        async def _invoke() -> None:
            try:
                res = await resolve_slash_confirm(session_key, confirm_id, choice)
            except Exception as exc:
                logger.warning("[feishu_card2] slash_confirm resolve error: %s", exc, exc_info=True)
                if message_id and getattr(self._adapter, "transport", None) is not None:
                    err_card = build_clarify_retired_card(t("slash_confirm_failed_notice", lang), lang=lang)
                    try:
                        await self._adapter.transport.patch_message(
                            message_id,
                            json.dumps(err_card, ensure_ascii=False),
                        )
                    except Exception as patch_exc:
                        logger.debug("[feishu_card2] slash_confirm error patch failed: %s", patch_exc)
                return
            if not message_id or getattr(self._adapter, "transport", None) is None:
                return
            if res is None:
                retired = build_clarify_retired_card(t("slash_confirm_expired_notice", lang), lang=lang)
                try:
                    await self._adapter.transport.patch_message(message_id, json.dumps(retired, ensure_ascii=False))
                except Exception as exc:
                    logger.debug("[feishu_card2] slash_confirm retired patch failed: %s", exc)
                return
            if isinstance(res, str) and res.strip():
                updated = build_slash_confirm_resolved_card(
                    title=title,
                    decision_label=decision_label,
                    actor_id=actor_id,
                    cancelled=cancelled,
                    result_text=res.strip(),
                    lang=lang,
                )
                try:
                    await self._adapter.transport.patch_message(message_id, json.dumps(updated, ensure_ascii=False))
                except Exception as exc:
                    logger.debug("[feishu_card2] slash_confirm result patch failed: %s", exc)

        if not self._schedule_on_main_loop(_invoke):
            logger.warning("[feishu_card2] Failed to schedule slash_confirm resolve for confirm_id=%s", confirm_id)

    def _handle_vault_code(self, ctx: CardCallbackContext) -> Any:
        """Handle one-time 2FA/OTP form submission synchronously within Feishu's 3s callback window.

        Contract: upstream ``ActiveVaultCodeState.submit(code)`` must be a fast, non-blocking
        in-memory setter (e.g. resolving an Event/Future) and must never perform blocking I/O.
        """
        lang = self._language
        prompt_id = str(ctx.action_value.get("prompt_id") or "").strip()
        admitted = self._is_actor_admitted(ctx.clicker_id, ctx.chat_id)
        if not admitted:
            with self._lock:
                card_known = bool(prompt_id and prompt_id in self._vault_codes)
            return self._refused_response(ctx.clicker_id, ctx.chat_id, card_known=card_known)

        state = self._get_live_ttl_entry(self._vault_codes, prompt_id)
        if state is None:
            return self._replay_or_expired_response(
                "vault_code",
                prompt_id,
                ctx.chat_id,
                expired_card_factory=lambda: build_vault_code_resolved_card(site="", accepted=False, lang=lang),
                expired_toast=t("vault_code_expired_toast", lang),
            )

        if state.chat_id and ctx.chat_id != state.chat_id:
            return build_callback_response(toast_text=self._unauthorized_toast(), toast_type="warning")

        if not state.user_id or ctx.clicker_id != state.user_id:
            return build_callback_response(
                toast_text=t("vault_code_not_author_toast", lang),
                toast_type="warning",
            )

        form = ctx.form_value or {}
        code = str(form.get("vault_code_value") or "").strip()
        if not code:
            return build_callback_response(
                toast_text=t("vault_code_empty_toast", lang),
                toast_type="warning",
            )

        with self._lock:
            popped = self._vault_codes.pop(prompt_id, None)
        if popped is None:
            replay = self._handled_result_response("vault_code", prompt_id, ctx.chat_id)
            if replay is not None:
                return replay
            # Another concurrent click popped the entry and is settling the card: never overwrite it.
            return build_callback_response(
                toast_text=t("vault_code_expired_toast", lang),
                toast_type="warning",
            )
        if popped.expires_at <= time.monotonic():
            return build_callback_response(
                card_dict=build_vault_code_resolved_card(site=popped.site, accepted=False, lang=lang),
                toast_text=t("vault_code_expired_toast", lang),
                toast_type="warning",
            )
        try:
            submit_res = popped.submit(code)
            if inspect.isawaitable(submit_res):
                if inspect.iscoroutine(submit_res):
                    submit_res.close()
                logger.warning(
                    "[feishu_card2] vault code submit callback returned awaitable for site=%s; rejecting sync submit",
                    popped.site,
                )
                accepted = False
            else:
                accepted = bool(submit_res)
        except Exception as exc:
            # Never log `code`!
            logger.warning("[feishu_card2] vault code submit callback failed for site=%s: %s", popped.site, exc)
            accepted = False

        card = build_vault_code_resolved_card(site=popped.site, accepted=accepted, lang=lang)
        self._remember_handled_result("vault_code", prompt_id, ctx.chat_id, card)
        return build_callback_response(
            card_dict=card,
            toast_text=t("vault_code_submitted_toast" if accepted else "vault_code_expired_toast", lang),
            toast_type="success" if accepted else "warning",
        )

    def _handle_update_prompt(self, ctx: CardCallbackContext) -> Any:
        lang = self._language
        prompt_id = str(ctx.action_value.get("prompt_id") or "").strip()
        answer = str(ctx.action_value.get("answer") or "").strip().lower()
        if answer not in {"y", "n"}:
            return build_callback_response(toast_text=t("update_prompt_stale_toast", lang), toast_type="warning")

        with self._lock:
            active = self._active_update_prompt

        recovered_ok = False
        pending_chat_type = ""
        response_path: Optional[Path] = None
        if active is None and ctx.chat_id:
            # Recover across gateway restart when HERMES_HOME/.update_pending.json matches this chat.
            try:
                from hermes_constants import get_hermes_home

                home = Path(get_hermes_home())
                pending_path = home / ".update_pending.json"
                response_path = home / ".update_response"
                if pending_path.is_file() and not response_path.exists():
                    pending = json.loads(pending_path.read_text(encoding="utf-8"))
                    if (
                        isinstance(pending, dict)
                        and str(pending.get("platform") or "").strip().lower() == "feishu_card2"
                        and str(pending.get("chat_id") or "").strip() == ctx.chat_id
                    ):
                        recovered_ok = True
                        raw_ct = str(pending.get("chat_type") or "").strip().lower()
                        if raw_ct in {"dm", "p2p"}:
                            pending_chat_type = "dm"
                        elif raw_ct in {"group", "forum", "topic"}:
                            pending_chat_type = raw_ct
            except Exception:
                recovered_ok = False

        if pending_chat_type:
            admitted = self._is_actor_admitted(ctx.clicker_id, ctx.chat_id, chat_type=pending_chat_type)
        elif recovered_ok and ctx.chat_id.startswith("oc_") and not self._has_cached_chat_type(ctx.chat_id):
            # Cold-start after restart: DM oc_* chats are not yet cached in _chat_types.
            admitted = self._is_actor_admitted(ctx.clicker_id, ctx.chat_id) or self._is_actor_admitted(
                ctx.clicker_id,
                ctx.chat_id,
                chat_type="dm",
            )
        else:
            admitted = self._is_actor_admitted(ctx.clicker_id, ctx.chat_id)

        if not admitted:
            return self._refused_response(ctx.clicker_id, ctx.chat_id, card_known=active is not None)

        refusal = update_prompt_refusal(ctx.clicker_id, extra=self._adapter_extra())
        if refusal:
            return build_callback_response(toast_text=refusal_text(refusal), toast_type="warning")

        # Answered cards keep their result: no card in the response, and nothing is written again
        # even after the updater consumed the first answer.
        answered_key = prompt_id or ctx.open_message_id or ctx.chat_id
        with self._lock:
            answered = bool(answered_key and answered_key in self._answered_update_prompts)
        if answered:
            return build_callback_response(toast_text=t("update_prompt_stale_toast", lang), toast_type="warning")

        if active is not None:
            if active[0] != prompt_id:
                return build_callback_response(
                    card_dict=build_clarify_retired_card(t("update_prompt_stale_toast", lang), lang=lang),
                    toast_text=t("update_prompt_stale_toast", lang),
                    toast_type="warning",
                )
            if active[1] and ctx.chat_id != active[1]:
                return build_callback_response(toast_text=self._unauthorized_toast(), toast_type="warning")
            with self._lock:
                if self._active_update_prompt != active:
                    if answered_key and answered_key in self._answered_update_prompts:
                        return build_callback_response(
                            toast_text=t("update_prompt_stale_toast", lang),
                            toast_type="warning",
                        )
                    return build_callback_response(
                        card_dict=build_clarify_retired_card(t("update_prompt_stale_toast", lang), lang=lang),
                        toast_text=t("update_prompt_stale_toast", lang),
                        toast_type="warning",
                    )
                self._active_update_prompt = None
                self._remember_answered_update_prompt(answered_key)
        elif not recovered_ok:
            return build_callback_response(
                card_dict=build_clarify_retired_card(t("update_prompt_stale_toast", lang), lang=lang),
                toast_text=t("update_prompt_stale_toast", lang),
                toast_type="warning",
            )
        else:
            with self._lock:
                if answered_key and answered_key in self._answered_update_prompts:
                    return build_callback_response(
                        toast_text=t("update_prompt_stale_toast", lang),
                        toast_type="warning",
                    )
                if response_path is not None and response_path.exists():
                    return build_callback_response(
                        card_dict=build_clarify_retired_card(t("update_prompt_stale_toast", lang), lang=lang),
                        toast_text=t("update_prompt_stale_toast", lang),
                        toast_type="warning",
                    )
                self._remember_answered_update_prompt(answered_key)

        tmp: Optional[Path] = None
        try:
            from hermes_constants import get_hermes_home

            response_path = Path(get_hermes_home()) / ".update_response"
            tmp = response_path.with_name(f".update_response.{uuid.uuid4().hex[:8]}.tmp")
            tmp.write_text(answer, encoding="utf-8")
            if active is None:
                # Atomic exclusive publish so concurrent / cross-process clicks cannot overwrite
                # an already-committed restart-recovery response.
                try:
                    os.link(tmp, response_path)
                except FileExistsError:
                    return build_callback_response(
                        card_dict=build_clarify_retired_card(t("update_prompt_stale_toast", lang), lang=lang),
                        toast_text=t("update_prompt_stale_toast", lang),
                        toast_type="warning",
                    )
                except OSError:
                    # Fallback for filesystems without hardlink support: serialize under self._lock.
                    with self._lock:
                        if response_path.exists():
                            return build_callback_response(
                                card_dict=build_clarify_retired_card(t("update_prompt_stale_toast", lang), lang=lang),
                                toast_text=t("update_prompt_stale_toast", lang),
                                toast_type="warning",
                            )
                        os.replace(tmp, response_path)
                        tmp = None
                else:
                    try:
                        tmp.unlink(missing_ok=True)
                    except OSError:
                        pass
                    tmp = None
            else:
                os.replace(tmp, response_path)
                tmp = None
        except Exception as exc:
            with self._lock:
                if active is not None and self._active_update_prompt is None:
                    self._active_update_prompt = active
                self._answered_update_prompts.pop(answered_key, None)
            logger.warning("[feishu_card2] Failed writing .update_response: %s", exc)
            return build_callback_response(
                toast_text=t("update_prompt_write_error_toast", lang),
                toast_type="warning",
            )
        finally:
            if tmp is not None:
                try:
                    tmp.unlink(missing_ok=True)
                except OSError:
                    pass

        card = build_update_prompt_resolved_card(answer=answer, actor_id=ctx.clicker_id, lang=lang)
        return build_callback_response(
            card_dict=card,
            toast_text=t("update_prompt_sent_toast", lang, answer=answer),
            toast_type="success",
        )

    def _stop_reaches_card_session(self, source: Any, session: Any) -> bool:
        """Whether a ``/stop`` from ``source`` lands on the session that owns the clicked card.

        A ``/stop`` keyed on a session with no running turn makes the host stop every run in the
        chat, so a key that differs from the card's own is not dispatched. Cards or hosts that do
        not expose a key are not checked.
        """
        owner_key = str(getattr(session, "_owner_session_key", "") or "")
        key_for = getattr(self._adapter, "_source_session_key", None)
        return not owner_key or not callable(key_for) or key_for(source) == owner_key

    def _card_turn_is_over(self, session: Any) -> bool:
        """Whether the host has no turn in flight for the session that owns the clicked card."""
        owner_key = str(getattr(session, "_owner_session_key", "") or "")
        if not owner_key:
            return False
        active_sessions = getattr(self._adapter, "_active_sessions", None)
        if isinstance(active_sessions, dict) and owner_key in active_sessions:
            return False

        runner = getattr(self._adapter, "gateway_runner", None)
        if runner is None:
            handler = getattr(self._adapter, "_message_handler", None)
            runner = getattr(handler, "__self__", None)
        running_agents = getattr(runner, "_running_agents", None) if runner is not None else None
        if isinstance(running_agents, dict):
            if owner_key in running_agents:
                return False
            bound_sids: set[str] = set()
            direct_sid = str(getattr(session, "session_id", "") or "").strip()
            if direct_sid:
                bound_sids.add(direct_sid)
            stream_mgr = getattr(self._adapter, "_stream_manager", None)
            registry = getattr(stream_mgr, "_registry", None)
            get_sids = getattr(registry, "bound_session_ids", None)
            if callable(get_sids):
                bound_sids.update(get_sids(session))
            if bound_sids and any(getattr(ag, "session_id", None) in bound_sids for ag in running_agents.values()):
                return False
            return True

        # Fallback when no runner exposes ``_running_agents``: only conclude the turn is over when
        # the adapter has another active session (where a stray /stop would kill someone else's run).
        # An empty ``_active_sessions`` fails open so drained / replacement-adapter turns are never
        # falsely killed.
        return isinstance(active_sessions, dict) and bool(active_sessions) and owner_key not in active_sessions

    def _handle_stream_stop(self, ctx: CardCallbackContext) -> Any:
        lang = self._language
        expected_chat_id = str(ctx.action_value.get("chat_id") or "").strip()
        chat_id = ctx.chat_id or expected_chat_id
        if not chat_id or (expected_chat_id and ctx.chat_id != expected_chat_id):
            return build_callback_response(toast_text=self._unauthorized_toast(), toast_type="warning")

        if not ctx.open_message_id:
            return build_callback_response(toast_text=self._unauthorized_toast(), toast_type="warning")

        thread_id = (
            str(ctx.action_value.get("thread_id") or "").strip()
            or self._adapter.lookup_thread_for_reply(ctx.open_message_id)
            or None
        )
        stream_mgr = getattr(self._adapter, "_stream_manager", None)
        active_session = None
        if stream_mgr is not None:
            get_stop_sess = getattr(stream_mgr, "get_active_session_for_stop", None)
            if callable(get_stop_sess):
                active_session = get_stop_sess(
                    chat_id,
                    thread_id=thread_id,
                    card_message_id=ctx.open_message_id,
                )

        admitted = self._is_actor_admitted(ctx.clicker_id, chat_id)
        if not admitted:
            return self._refused_response(ctx.clicker_id, chat_id, card_known=active_session is not None)

        if active_session is None:
            return build_callback_response(
                toast_text=t("stream_stop_already_done_toast", lang),
                toast_type="info",
            )

        resolved_chat_type = self._resolve_chat_type(chat_id)
        initiator_id = getattr(active_session, "initiator_id", None)
        if (
            resolved_chat_type in {"group", "forum", "topic"}
            and initiator_id
            and ctx.clicker_id != initiator_id
            and not self._is_group_admin(ctx.clicker_id)
        ):
            return build_callback_response(toast_text=self._unauthorized_toast(), toast_type="warning")

        stop_msg_id = f"card_stop_{uuid.uuid4().hex[:12]}"
        # The clicker stays ``user_id`` so the host authorizes the person who clicked; the card's
        # initiator goes in ``user_id_alt``, which the host prefers when it derives the session key.
        source = self._build_event_source(
            chat_id=chat_id,
            chat_type=resolved_chat_type,
            user_id=ctx.clicker_id or None,
            user_id_alt=initiator_id if initiator_id != ctx.clicker_id else None,
            thread_id=thread_id,
            message_id=stop_msg_id,
        )
        if not self._stop_reaches_card_session(source, active_session):
            return build_callback_response(
                toast_text=t("stream_stop_unavailable_toast", lang),
                toast_type="warning",
            )
        stop_evt = MessageEvent(
            text="/stop",
            source=source,
            user_id=ctx.clicker_id or None,
            message_id=stop_msg_id,
            message_type=MessageType.COMMAND,
            reply_to_message_id=ctx.open_message_id or None,
            allow_gateway_control=True,
        )

        async def _close_leftover_card() -> None:
            try:
                # A card parked for its final answer is finalized by its own fallback timer.
                pending_cards = getattr(stream_mgr, "_pending_final_cards", None) or {}
                if active_session in pending_cards.values():
                    return
                await stream_mgr.interrupt_for_chat(
                    chat_id,
                    thread_id=thread_id,
                    reason=t("stream_interrupted", lang),
                    expected_card_message_id=ctx.open_message_id,
                )
            except Exception as exc:
                logger.warning("[feishu_card2] Leftover stop card cleanup failed: %s", exc)

        # A leftover card: dispatching /stop for an idle session would stop other people's runs.
        if self._card_turn_is_over(active_session):
            self._schedule_on_main_loop(_close_leftover_card)
            return build_callback_response(
                toast_text=t("stream_stop_already_done_toast", lang),
                toast_type="info",
            )

        async def _trigger_stop() -> None:
            try:
                # Re-check on the main loop to close the TOCTOU window between WS callback and dispatch.
                if self._card_turn_is_over(active_session):
                    await _close_leftover_card()
                    return
                handle_fn = getattr(self._adapter, "handle_message", None)
                if callable(handle_fn):
                    await handle_fn(stop_evt)
            except Exception as exc:
                logger.warning("[feishu_card2] Stream stop /stop dispatch failed: %s", exc)

        if not self._schedule_on_main_loop(_trigger_stop):
            self._adapter._last_stop_event = stop_evt

        return build_callback_response(
            toast_text=t("stream_stop_triggered_toast", lang),
            toast_type="info",
        )

    def _handle_custom_or_form(self, ctx: CardCallbackContext) -> Any:
        lang = self._language
        text = format_custom_card_inbound_text(ctx, lang=lang)
        chat_id = ctx.chat_id
        if not chat_id:
            return build_callback_response(
                toast_text=t("card_action_missing_context_toast", lang),
                toast_type="warning",
            )

        if not ctx.clicker_id:
            return build_callback_response(toast_text=self._unauthorized_toast(), toast_type="warning")

        is_cached = self._has_cached_chat_type(chat_id)
        has_open_loop = self._get_open_main_loop() is not None
        needs_cold_lookup = bool(chat_id.startswith("oc_") and not is_cached and has_open_loop)

        if needs_cold_lookup:
            # Cold-start uncached oc_* chat may be either a DM or a group; fail closed before any REST lookup
            # unless the actor is admitted for at least one of those scopes.
            potentially_admitted = self._is_actor_admitted(
                ctx.clicker_id, chat_id, chat_type="group"
            ) or self._is_actor_admitted(ctx.clicker_id, chat_id, chat_type="dm")
            if not potentially_admitted:
                return build_callback_response(toast_text=self._unauthorized_toast(), toast_type="warning")
        else:
            if not self._is_actor_admitted(ctx.clicker_id, chat_id):
                return build_callback_response(toast_text=self._unauthorized_toast(), toast_type="warning")

        reply_anchor = ctx.open_message_id if ctx.open_message_id else None
        thread_id = self._adapter.lookup_thread_for_reply(reply_anchor)
        message_id = f"card_cb_{uuid.uuid4().hex[:12]}"

        def _build_event(resolved_chat_type: str) -> MessageEvent:
            source = self._build_event_source(
                chat_id=chat_id,
                chat_type=resolved_chat_type,
                user_id=ctx.clicker_id or None,
                thread_id=thread_id,
                message_id=message_id,
            )
            return MessageEvent(
                text=text,
                source=source,
                user_id=ctx.clicker_id or None,
                message_id=message_id,
                message_type=MessageType.TEXT,
                reply_to_message_id=reply_anchor,
                allow_gateway_control=False,
            )

        async def _dispatch_custom_event() -> None:
            resolved_type = self._resolve_chat_type(chat_id)
            cached_now = self._has_cached_chat_type(chat_id)
            get_info = getattr(self._adapter, "get_chat_info", None)
            if chat_id.startswith("oc_") and not cached_now and callable(get_info):
                try:
                    info = await get_info(chat_id)
                    if isinstance(info, dict) and info.get("type"):
                        remember = getattr(self._adapter, "remember_chat_type", None)
                        if callable(remember):
                            remember(chat_id, info["type"])
                            resolved_type = self._resolve_chat_type(chat_id)
                        else:
                            resolved_type = str(info["type"]).strip().lower() or resolved_type
                except Exception as exc:
                    logger.debug("[feishu_card2] Cold-start chat_type lookup failed for %s: %s", chat_id, exc)
            if not self._is_actor_admitted(ctx.clicker_id, chat_id, chat_type=resolved_type):
                logger.warning(
                    "[feishu_card2] Dropping unauthorized custom card action after chat_type=%s lookup (chat=%s)",
                    resolved_type,
                    chat_id,
                )
                return
            await self._adapter.handle_message(_build_event(resolved_type))

        if not self._schedule_on_main_loop(_dispatch_custom_event):
            self._adapter._last_custom_event = _build_event(self._resolve_chat_type(chat_id))  # helpful hook in sync unit tests without running loop

        if needs_cold_lookup:
            return build_callback_response(
                toast_text=t("card_action_processing_toast", lang),
                toast_type="info",
            )
        return build_callback_response(toast_text=t("card_action_submitted_toast", lang), toast_type="success")
