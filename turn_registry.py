"""Thread-safe active turn registry & lifecycle hook dispatcher.

Correlates ``send_stream_frame`` sessions with Hermes global plugin hooks
(``pre_llm_call``, ``pre_tool_call``, ``post_tool_call``, ``on_stream_start``,
``on_stream_delta``, ``on_stream_end``) strictly scoped to ``feishu_card2`` via
``gateway.session_context.get_session_env`` and ``surface``.
"""

from __future__ import annotations

import asyncio
import logging
import sys
import threading
import time
import types
from collections import OrderedDict, deque
from pathlib import Path
from typing import Any, Optional

from gateway.session_context import get_session_env

from .config import PLATFORM_NAME

logger = logging.getLogger(__name__)

DEFAULT_TURN_TTL_SECONDS = 30 * 60
_HOOK_RUNTIME_LOCK = threading.Lock()
_PENDING_HOOK_TASKS: set[asyncio.Task[Any]] = set()


def _normalize_platform_value(raw: Any) -> str:
    return str(getattr(raw, "value", raw) or "").strip().lower()


_RUNTIME_STATE_MODULE = "_hermes_feishu_card2_runtime_state"


def _get_shared_global_state() -> dict[str, Any]:
    bridge = sys.modules.get(_RUNTIME_STATE_MODULE)
    if bridge is None:
        bridge = types.ModuleType(_RUNTIME_STATE_MODULE)
        sys.modules[_RUNTIME_STATE_MODULE] = bridge
    states = getattr(bridge, "turn_registry_states", None)
    if not isinstance(states, dict):
        states = {}
        bridge.turn_registry_states = states  # type: ignore[attr-defined]
    slot_key = (__package__ or __name__, str(Path(__file__).resolve()))
    return states.setdefault(slot_key, {})


class TurnContextRegistry:
    """Thread-safe registry mapping active Feishu Card 2.0 stream sessions."""

    def __init__(
        self,
        *,
        ttl_seconds: float = DEFAULT_TURN_TTL_SECONDS,
        _state: Optional[dict[str, Any]] = None,
    ) -> None:
        if _state is None:
            _state = {}
        self._lock = _state.setdefault("lock", threading.RLock())
        self._ttl_seconds = ttl_seconds
        self._by_route: dict[tuple[str, str], Any] = _state.setdefault("by_route", {})
        self._by_reply_to: dict[tuple[str, str], Any] = _state.setdefault("by_reply_to", {})
        self._by_session_id: dict[str, Any] = _state.setdefault("by_session_id", {})
        self._by_session_key: dict[str, Any] = _state.setdefault("by_session_key", {})
        self._by_turn_id: dict[str, Any] = _state.setdefault("by_turn_id", {})
        self._created_at: dict[int, float] = _state.setdefault("created_at", {})
        # Detached background subagent tracking: survives parent card finalize so subagent_stop
        # can backfill the parent card in-place and isolate child tool calls from the parent panel.
        self._active_child_sessions: dict[str, tuple[Any, float]] = _state.setdefault("active_child_sessions", {})
        # Short-lived (chat_id, thread_id) -> FIFO deque[(parent_card_message_id, ts)] anchors so follow-up
        # delegation result cards automatically quote their original dispatch card without overwriting each other.
        self._pending_subagent_anchors: dict[tuple[str, str], deque[tuple[str, float]]] = _state.setdefault(
            "pending_subagent_anchors", {}
        )
        # Paired tool-start deduplication (pre_tool_call + on_tool_start both register without private core imports).
        self._tool_start_ids: dict[int, OrderedDict[str, str]] = _state.setdefault("tool_start_ids", {})
        self._recent_tool_starts: dict[int, deque[tuple[str, str, str, float]]] = _state.setdefault(
            "recent_tool_starts", {}
        )

    def register_stream(
        self,
        session: Any,
        *,
        chat_id: str,
        thread_id: Optional[str] = None,
        reply_to: Optional[str] = None,
        session_key: Optional[str] = None,
        turn_id: Optional[str] = None,
    ) -> None:
        """Index an active CardStreamSession by route/reply/session/turn keys."""
        with self._lock:
            self._evict_expired_locked()
            sid = id(session)
            self._created_at[sid] = time.monotonic()
            if chat_id:
                self._by_route[(chat_id, thread_id or "")] = session
                if reply_to:
                    self._by_reply_to[(chat_id, reply_to.strip())] = session
            if session_key:
                self._by_session_key[session_key] = session
            if turn_id:
                self._by_turn_id[str(turn_id).strip()] = session

            # Also bind immediately if currently inside a matching Hermes session context.
            env_platform = _normalize_platform_value(get_session_env("HERMES_SESSION_PLATFORM", ""))
            if env_platform == PLATFORM_NAME:
                env_sid = str(get_session_env("HERMES_SESSION_ID", "") or "").strip()
                env_skey = str(get_session_env("HERMES_SESSION_KEY", "") or "").strip()
                if env_sid:
                    self._by_session_id[env_sid] = session
                if env_skey:
                    self._by_session_key[env_skey] = session

    def touch_stream(self, session: Any) -> None:
        """Refresh the sliding-TTL activity timestamp for a still-indexed session."""
        if session is None:
            return
        with self._lock:
            sid = id(session)
            indexed = (
                sid in self._created_at
                or any(v is session for v in self._by_route.values())
                or any(v is session for v in self._by_reply_to.values())
                or any(v is session for v in self._by_session_id.values())
                or any(v is session for v in self._by_session_key.values())
                or any(v is session for v in self._by_turn_id.values())
            )
            if indexed:
                self._created_at[sid] = time.monotonic()

    def bind_session_id(self, session_id: Optional[str], session: Any) -> None:
        if not session_id:
            return
        with self._lock:
            self._by_session_id[str(session_id)] = session
            self._created_at[id(session)] = time.monotonic()

    def bound_session_ids(self, session: Any) -> set[str]:
        """Return session IDs currently bound to ``session``."""
        if session is None:
            return set()
        with self._lock:
            return {k for k, v in self._by_session_id.items() if v is session}

    def unregister_stream(self, session: Any) -> None:
        """Remove all index references pointing to ``session``."""
        with self._lock:
            sid = id(session)
            self._created_at.pop(sid, None)
            self._tool_start_ids.pop(sid, None)
            self._recent_tool_starts.pop(sid, None)
            for key in [k for k, v in self._by_route.items() if v is session]:
                self._by_route.pop(key, None)
            for key in [k for k, v in self._by_reply_to.items() if v is session]:
                self._by_reply_to.pop(key, None)
            for key in [k for k, v in self._by_session_id.items() if v is session]:
                self._by_session_id.pop(key, None)
            for key in [k for k, v in self._by_session_key.items() if v is session]:
                self._by_session_key.pop(key, None)
            for key in [k for k, v in self._by_turn_id.items() if v is session]:
                self._by_turn_id.pop(key, None)

    def get_by_route(self, chat_id: str, thread_id: Optional[str] = None) -> Optional[Any]:
        with self._lock:
            self._evict_expired_locked()
            return self._by_route.get((chat_id, thread_id or ""))

    def lookup_for_hook(self, kwargs: dict[str, Any], *, is_stream_hook: bool = False) -> Optional[Any]:
        """Resolve an active ``CardStreamSession`` ONLY when the hook belongs to ``feishu_card2``."""
        env_platform = _normalize_platform_value(get_session_env("HERMES_SESSION_PLATFORM", ""))
        # The gateway normally passes ``surface`` as a string platform key, but defensively unwrap
        # ``.value`` in case a caller or test passes a ``gateway.config.Platform`` enum directly
        # (on Python 3.11+ str(Platform.FEISHU_CARD2) is "Platform.FEISHU_CARD2", not "feishu_card2").
        surface = _normalize_platform_value(kwargs.get("surface"))
        explicit_platform = _normalize_platform_value(kwargs.get("platform"))

        if explicit_platform and explicit_platform != PLATFORM_NAME:
            return None

        if is_stream_hook:
            if surface and surface != PLATFORM_NAME:
                return None
            if not surface and env_platform and env_platform != PLATFORM_NAME:
                return None
            if not surface and not env_platform:
                return None
        else:
            if env_platform and env_platform != PLATFORM_NAME:
                return None

        explicit_sid = str(kwargs.get("parent_session_id") or kwargs.get("session_id") or "").strip()
        session_id = str(
            explicit_sid
            or get_session_env("HERMES_SESSION_ID", "")
            or ""
        ).strip()
        old_session_id = str(kwargs.get("old_session_id") or "").strip()
        turn_id = str(kwargs.get("parent_turn_id") or kwargs.get("turn_id") or "").strip()
        task_id = str(kwargs.get("task_id") or "").strip()
        explicit_session_key = str(kwargs.get("session_key") or "").strip()
        session_key = explicit_session_key or str(get_session_env("HERMES_SESSION_KEY", "") or "").strip()
        chat_id = str(get_session_env("HERMES_SESSION_CHAT_ID", "") or "").strip()
        thread_id = str(get_session_env("HERMES_SESSION_THREAD_ID", "") or "").strip()
        msg_id = str(get_session_env("HERMES_SESSION_MESSAGE_ID", "") or "").strip()

        def _is_isolated_child_sid_locked(sid: str) -> bool:
            return bool(sid and sid in self._active_child_sessions and sid not in self._by_session_id)

        def _can_bind_fallback(candidate: Any) -> bool:
            if not session_id:
                return True
            if _is_isolated_child_sid_locked(session_id):
                return False
            bound_sids = [k for k, v in self._by_session_id.items() if v is candidate]
            return not bound_sids or session_id in bound_sids

        with self._lock:
            self._evict_expired_locked()
            if _is_isolated_child_sid_locked(session_id):
                return None
            if turn_id and turn_id in self._by_turn_id:
                matched = self._by_turn_id[turn_id]
                if session_id and not _is_isolated_child_sid_locked(session_id):
                    self._by_session_id[session_id] = matched
                self._created_at[id(matched)] = time.monotonic()
                return matched
            if session_id and session_id in self._by_session_id:
                matched = self._by_session_id[session_id]
                self._created_at[id(matched)] = time.monotonic()
                return matched
            if old_session_id and old_session_id in self._by_session_id:
                matched = self._by_session_id[old_session_id]
                if session_id and not _is_isolated_child_sid_locked(session_id):
                    self._by_session_id[session_id] = matched
                self._created_at[id(matched)] = time.monotonic()
                return matched
            if task_id and task_id in self._by_session_id:
                matched = self._by_session_id[task_id]
                self._created_at[id(matched)] = time.monotonic()
                return matched
            if explicit_session_key and explicit_session_key in self._by_session_key:
                matched = self._by_session_key[explicit_session_key]
                if _can_bind_fallback(matched):
                    if session_id:
                        self._by_session_id[session_id] = matched
                    self._created_at[id(matched)] = time.monotonic()
                    return matched

            # Fall back to route/reply binding ONLY when Hermes SessionContext confirms feishu_card2.
            if env_platform != PLATFORM_NAME:
                return None
            if session_key and session_key in self._by_session_key:
                matched = self._by_session_key[session_key]
                if _can_bind_fallback(matched):
                    if session_id:
                        self._by_session_id[session_id] = matched
                    self._created_at[id(matched)] = time.monotonic()
                    return matched
            if chat_id and (chat_id, thread_id) in self._by_route:
                matched = self._by_route[(chat_id, thread_id)]
                if _can_bind_fallback(matched):
                    if session_id:
                        self._by_session_id[session_id] = matched
                    self._created_at[id(matched)] = time.monotonic()
                    return matched
            if chat_id and msg_id and (chat_id, msg_id) in self._by_reply_to:
                matched = self._by_reply_to[(chat_id, msg_id)]
                if _can_bind_fallback(matched):
                    if session_id:
                        self._by_session_id[session_id] = matched
                    self._created_at[id(matched)] = time.monotonic()
                    return matched
        return None

    def _prune_subagent_anchors_locked(self, now: float, window_s: float = 60.0) -> None:
        for k, raw in list(self._pending_subagent_anchors.items()):
            # Handle legacy single-tuple entries if shared global state survived a hot-reload.
            if isinstance(raw, tuple):
                q: deque[tuple[str, float]] = deque([raw])
                self._pending_subagent_anchors[k] = q
            else:
                q = raw
            while q and now - q[0][1] > window_s:
                q.popleft()
            if not q:
                self._pending_subagent_anchors.pop(k, None)

    def record_subagent_reply_anchor(
        self,
        chat_id: str,
        thread_id: Optional[str],
        card_message_id: str,
    ) -> None:
        cid = str(chat_id or "").strip()
        mid = str(card_message_id or "").strip()
        if not cid or not mid:
            return
        key = (cid, str(thread_id or "").strip())
        with self._lock:
            now = time.monotonic()
            self._prune_subagent_anchors_locked(now, window_s=60.0)
            q = self._pending_subagent_anchors.get(key)
            if not isinstance(q, deque):
                q = deque()
                self._pending_subagent_anchors[key] = q
            q.append((mid, now))
            while len(q) > 32:
                q.popleft()

    def pop_subagent_reply_anchor(
        self,
        chat_id: str,
        thread_id: Optional[str] = None,
        *,
        window_s: float = 60.0,
    ) -> Optional[str]:
        cid = str(chat_id or "").strip()
        if not cid:
            return None
        key = (cid, str(thread_id or "").strip())
        with self._lock:
            now = time.monotonic()
            raw = self._pending_subagent_anchors.get(key)
            if raw is None:
                return None
            if isinstance(raw, tuple):
                self._pending_subagent_anchors.pop(key, None)
                mid, ts = raw
                return mid if now - ts <= window_s else None
            while raw:
                mid, ts = raw.popleft()
                if now - ts <= window_s:
                    if not raw:
                        self._pending_subagent_anchors.pop(key, None)
                    return mid
            self._pending_subagent_anchors.pop(key, None)
            return None

    def _track_child_session_locked(self, child_id: str, session: Optional[Any]) -> None:
        now = time.monotonic()
        self._active_child_sessions[child_id] = (session, now)
        if len(self._active_child_sessions) > 512:
            # First evict expired child sessions before touching potentially active ones.
            expired = [k for k, (_s, ts) in self._active_child_sessions.items() if now - ts > self._ttl_seconds]
            for k in expired:
                self._active_child_sessions.pop(k, None)
            if len(self._active_child_sessions) > 512:
                oldest_key = min(self._active_child_sessions, key=lambda k: self._active_child_sessions[k][1])
                self._active_child_sessions.pop(oldest_key, None)

    def _is_isolated_child_event(self, kwargs: dict[str, Any]) -> bool:
        """Return True if a lifecycle hook belongs to a tracked child/grandchild subagent."""
        sid = str(kwargs.get("session_id") or get_session_env("HERMES_SESSION_ID", "") or "").strip()
        if not sid:
            return False
        with self._lock:
            self._evict_expired_locked()
            if sid in self._active_child_sessions and sid not in self._by_session_id:
                # Refresh sliding TTL on active child activity so >30m subagents are not evicted mid-run.
                parent_sess, _ts = self._active_child_sessions[sid]
                self._active_child_sessions[sid] = (parent_sess, time.monotonic())
                return True
            return False

    def _is_isolated_child_tool_event(self, kwargs: dict[str, Any]) -> bool:
        """Backward-compatible alias for ``_is_isolated_child_event``."""
        return self._is_isolated_child_event(kwargs)

    def dispatch_hook(self, hook_name: str, kwargs: dict[str, Any]) -> None:
        """Process Hermes plugin lifecycle hooks cleanly without side effects on other platforms."""
        if hook_name not in {"subagent_start", "subagent_stop"} and self._is_isolated_child_event(kwargs):
            return None

        if hook_name == "subagent_start":
            child_id = str(kwargs.get("child_session_id") or kwargs.get("child_subagent_id") or "").strip()
            parent_sid = str(kwargs.get("parent_session_id") or "").strip()
            if parent_sid and child_id and child_id != parent_sid:
                with self._lock:
                    self._evict_expired_locked()
                    if parent_sid in self._active_child_sessions and parent_sid not in self._by_session_id:
                        # Transitive grandchild isolation: track as isolated child without mutating grandparent panel.
                        self._track_child_session_locked(child_id, None)
                        return None

        if hook_name == "subagent_stop":
            child_sid = str(kwargs.get("child_session_id") or kwargs.get("child_subagent_id") or "").strip()
            session = None
            found_child = False
            with self._lock:
                self._evict_expired_locked()
                if child_sid and child_sid in self._active_child_sessions:
                    session, _ts = self._active_child_sessions.pop(child_sid)
                    found_child = True
            if found_child:
                if session is None:
                    return None
            else:
                session = self.lookup_for_hook(kwargs, is_stream_hook=False)
            if session is None:
                return None
            card_mid = str(getattr(session, "card_message_id", "") or "").strip()
            chat_id = str(getattr(session, "chat_id", "") or "").strip()
            thread_id = getattr(session, "thread_id", None)
            with self._lock:
                parent_still_indexed = any(v is session for v in self._by_route.values()) or any(
                    v is session for v in self._by_session_id.values()
                )
            raw_state = getattr(session, "state", None)
            state_val = str(getattr(raw_state, "value", raw_state) or "").strip().upper()
            is_parent_closed = state_val in {"CLOSED", "FINALIZING"} or not parent_still_indexed
            is_detached = bool(
                kwargs.get("detached")
                or kwargs.get("background")
                or kwargs.get("is_background")
                or kwargs.get("async_subagent")
            )
            if chat_id and card_mid and (is_parent_closed or is_detached):
                self.record_subagent_reply_anchor(chat_id, thread_id, card_mid)
            tool_history = kwargs.get("tool_call_history")
            tool_count = len(tool_history) if isinstance(tool_history, (list, tuple)) else 0
            fn = getattr(session, "record_subagent_stop", None)
            if callable(fn):
                _schedule_on_session_loop(
                    session,
                    fn(
                        role=str(kwargs.get("child_role") or "subagent"),
                        child_id=child_sid,
                        status=str(kwargs.get("child_status") or "completed"),
                        duration_ms=kwargs.get("duration_ms"),
                        tool_count=tool_count,
                    ),
                )
            return None

        is_stream_hook = hook_name in {"on_stream_start", "on_stream_delta", "on_stream_end"}
        session = self.lookup_for_hook(kwargs, is_stream_hook=is_stream_hook)
        if session is None:
            return None

        session_id = str(kwargs.get("session_id") or get_session_env("HERMES_SESSION_ID", "") or "").strip()
        if hook_name in {"pre_llm_call", "on_stream_start"}:
            if session_id:
                self.bind_session_id(session_id, session)
            return None

        if hook_name == "on_stream_delta":
            delta_type = str(kwargs.get("delta_type") or kwargs.get("kind") or "").lower()
            delta = str(kwargs.get("delta") or "")
            if delta_type == "reasoning" and delta:
                _schedule_on_session_loop(session, session.append_thinking_delta(delta))
            return None

        if hook_name in {"on_tool_start", "pre_tool_call"}:
            tool_name = str(kwargs.get("tool_name") or "tool")
            args = kwargs.get("args")
            tool_call_id = str(kwargs.get("tool_call_id") or "").strip()
            if self._is_duplicate_paired_tool_start(session, hook_name, tool_name, args, tool_call_id):
                return None
            start_coro = (
                session.record_tool_start(tool_name, args, tool_call_id=tool_call_id)
                if tool_call_id and _accepts_kwarg(session.record_tool_start, "tool_call_id")
                else session.record_tool_start(tool_name, args)
            )
            _schedule_on_session_loop(session, start_coro)
            return None

        if hook_name == "post_tool_call":
            tool_name = str(kwargs.get("tool_name") or "tool")
            result = kwargs.get("result")
            tool_call_id = str(kwargs.get("tool_call_id") or "").strip()
            status = str(kwargs.get("status") or "").strip().lower()
            # Explicit product-semantics mapping: blocked/timeout/cancelled/interrupted (even
            # without an error_message) must never render ✅ done; they are normalized to error
            # (interrupt() already marked cancelled runs as error). Note: downstream compact-bar
            # copy says "failed" for error states — a deliberate conservative normalization rather
            # than distinguishing cancel/block/fail per entry.
            is_error_status = status in {
                "error", "failed", "failure", "blocked", "timeout", "timed_out",
                "cancelled", "canceled", "interrupted", "aborted",
            }
            error = (
                kwargs.get("error")
                or kwargs.get("error_message")
                or (status if is_error_status else None)
            )
            end_kwargs: dict[str, Any] = {"result": result, "error": error}
            if tool_call_id and _accepts_kwarg(session.record_tool_end, "tool_call_id"):
                end_kwargs["tool_call_id"] = tool_call_id
            _schedule_on_session_loop(session, session.record_tool_end(tool_name, **end_kwargs))
            return None

        if hook_name == "subagent_start":
            child_id = str(kwargs.get("child_session_id") or kwargs.get("child_subagent_id") or "").strip()
            parent_sid = str(kwargs.get("parent_session_id") or "").strip()
            if child_id and child_id != parent_sid:
                with self._lock:
                    self._track_child_session_locked(child_id, session)
            fn = getattr(session, "record_subagent_start", None)
            if callable(fn):
                _schedule_on_session_loop(
                    session,
                    fn(
                        role=str(kwargs.get("child_role") or "subagent"),
                        goal=str(kwargs.get("child_goal") or ""),
                        child_id=child_id,
                    ),
                )
            return None

        if hook_name == "post_compaction":
            fn = getattr(session, "record_compaction_notice", None)
            if callable(fn):
                _schedule_on_session_loop(session, fn())
            return None

        if hook_name == "pre_approval_request":
            fn = getattr(session, "mark_approval_waiting", None)
            if callable(fn):
                _schedule_on_session_loop(session, fn())
            return None

        if hook_name == "post_approval_response":
            fn = getattr(session, "clear_approval_waiting", None)
            if callable(fn):
                _schedule_on_session_loop(session, fn())
            return None

        if hook_name == "agent_loop_stopped":
            self.unregister_stream(session)
            fn = getattr(session, "interrupt", None)
            if callable(fn):
                _schedule_on_session_loop(session, fn())
            return None

        if hook_name == "on_stream_end":
            # Do not close the CardKit stream or unbind _by_session_id here: on_stream_end fires
            # at the end of every LLM response in multi-step tool turns, while unregister_stream()
            # cleans up all session bindings deterministically when the turn finishes.
            return None

        return None

    def _is_duplicate_paired_tool_start(
        self,
        session: Any,
        hook_name: str,
        tool_name: str,
        args: Any,
        tool_call_id: str,
    ) -> bool:
        """Deduplicate paired pre_tool_call / on_tool_start firings for the same tool call.

        Only skips when the *other* hook in the pair already recorded the same tool invocation;
        repeated invocations from the same hook name are always preserved.
        """
        sid = id(session)
        with self._lock:
            now = time.monotonic()
            try:
                args_sig = repr(args)
            except Exception:
                args_sig = ""
            # The args ring deduplicates ONLY ID-less cross-hook pairs (both hooks lacking
            # tool_call_id — legacy callers). Events that DO carry an ID dedup strictly by ID:
            # guessing pairs across asymmetric-ID or plugin-modified-args cases can silently
            # swallow real (e.g. blocked-then-retried / parallel same-args) calls. Any extra
            # start recorded from such an asymmetric emission is reconciled downstream
            # (narration advance / finalize) rather than dropping a call here.
            if tool_call_id:
                seen = self._tool_start_ids.get(sid)
                if seen is None:
                    seen = OrderedDict()
                    self._tool_start_ids[sid] = seen
                first_hook = seen.get(tool_call_id)
                if first_hook is not None and first_hook != hook_name:
                    return True
                seen[tool_call_id] = hook_name
                seen.move_to_end(tool_call_id)
                while len(seen) > 256:
                    seen.popitem(last=False)
                return False

            recent = self._recent_tool_starts.get(sid)
            if recent is None:
                recent = deque()
                self._recent_tool_starts[sid] = recent
            while recent and now - recent[0][3] > 2.0:
                recent.popleft()
            for idx, (prev_hook, prev_tool, prev_args, _ts) in enumerate(recent):
                if prev_hook != hook_name and prev_tool == tool_name and prev_args == args_sig:
                    del recent[idx]
                    return True
            recent.append((hook_name, tool_name, args_sig, now))
            while len(recent) > 32:
                recent.popleft()
            return False

    def _evict_expired_locked(self) -> None:
        now = time.monotonic()
        for child_sid, (_sess, ts) in list(self._active_child_sessions.items()):
            if now - ts > self._ttl_seconds:
                self._active_child_sessions.pop(child_sid, None)
        self._prune_subagent_anchors_locked(now, window_s=60.0)
        expired_ids = [sid for sid, ts in self._created_at.items() if now - ts > self._ttl_seconds]
        if not expired_ids:
            return
        expired_set = set(expired_ids)
        for sid in expired_ids:
            self._created_at.pop(sid, None)
            self._tool_start_ids.pop(sid, None)
            self._recent_tool_starts.pop(sid, None)
        for key in [k for k, v in self._by_route.items() if id(v) in expired_set]:
            self._by_route.pop(key, None)
        for key in [k for k, v in self._by_reply_to.items() if id(v) in expired_set]:
            self._by_reply_to.pop(key, None)
        for key in [k for k, v in self._by_session_id.items() if id(v) in expired_set]:
            self._by_session_id.pop(key, None)
        for key in [k for k, v in self._by_session_key.items() if id(v) in expired_set]:
            self._by_session_key.pop(key, None)
        for key in [k for k, v in self._by_turn_id.items() if id(v) in expired_set]:
            self._by_turn_id.pop(key, None)


def _on_scheduled_task_done(task: asyncio.Task[Any]) -> None:
    with _HOOK_RUNTIME_LOCK:
        _PENDING_HOOK_TASKS.discard(task)
    if task.cancelled():
        return
    try:
        exc = task.exception()
    except Exception:
        return
    if exc is not None:
        _log_hook_failure("Lifecycle hook task failed", exc)


def _on_scheduled_future_done(fut: Any) -> None:
    if fut.cancelled():
        return
    try:
        exc = fut.exception()
    except Exception:
        return
    if exc is not None:
        _log_hook_failure("Lifecycle hook cross-thread task failed", exc)


def _accepts_kwarg(fn: Any, name: str) -> bool:
    """True when callable ``fn`` declares keyword ``name`` (or ``**kwargs``), checked against the
    outer call signature (``follow_wrapped=False``). Mock callables (``unittest.mock``) are
    treated conservatively as explicit-parameter only so existing mock-based hooks keep receiving
    positional-legacy calls."""
    import inspect

    if type(fn).__module__.startswith("unittest.mock"):
        return False
    try:
        # Do NOT follow __wrapped__: we must match the actual outer call signature.
        params = inspect.signature(fn, follow_wrapped=False).parameters.values()
    except (TypeError, ValueError):
        return False
    return any(
        (p.name == name and p.kind in (p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY)) or p.kind == p.VAR_KEYWORD
        for p in params
    )


def _schedule_on_session_loop(session: Any, coro: Any) -> None:
    loop: Optional[asyncio.AbstractEventLoop] = getattr(session, "loop", None)
    if loop is None or loop.is_closed():
        coro.close()
        return
    try:
        running = asyncio.get_running_loop()
    except RuntimeError:
        running = None
    try:
        if running is loop:
            task = loop.create_task(coro)
            with _HOOK_RUNTIME_LOCK:
                _PENDING_HOOK_TASKS.add(task)
            task.add_done_callback(_on_scheduled_task_done)
        else:
            fut = asyncio.run_coroutine_threadsafe(coro, loop)
            fut.add_done_callback(_on_scheduled_future_done)
    except RuntimeError:
        coro.close()


_HOOK_WARN_STATE: dict[str, tuple[float, int]] = {}
_HOOK_WARN_WINDOW_S = 60.0


def _log_hook_failure(label: str, exc: BaseException) -> None:
    """Log hook-task failures at WARNING (truncated; never dumps tool args/results), rate-limited
    per (label, exception type): first failure logs immediately; repeats within the window are
    summarized in the next emitted line."""
    key = f"{label}:{type(exc).__name__}"
    now = time.monotonic()
    with _HOOK_RUNTIME_LOCK:
        last, suppressed = _HOOK_WARN_STATE.get(key, (0.0, 0))
        if last and now - last < _HOOK_WARN_WINDOW_S:
            _HOOK_WARN_STATE[key] = (last, suppressed + 1)
            return
        _HOOK_WARN_STATE[key] = (now, 0)
    suffix = f" (+{suppressed} suppressed)" if suppressed else ""
    msg = (str(exc) or "").replace("\n", " ")[:160]
    logger.warning("[feishu_card2] %s: %s: %s%s", label, type(exc).__name__, msg, suffix)


_GLOBAL_REGISTRY = TurnContextRegistry(_state=_get_shared_global_state())


def get_turn_registry() -> TurnContextRegistry:
    return _GLOBAL_REGISTRY


def dispatch_lifecycle_hook(hook_name: str, kwargs: dict[str, Any]) -> None:
    return _GLOBAL_REGISTRY.dispatch_hook(hook_name, kwargs)
