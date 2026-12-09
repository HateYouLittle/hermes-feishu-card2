"""Thread-safe active turn registry & lifecycle hook dispatcher.

Correlates ``send_stream_frame`` sessions with Hermes global plugin hooks
(``pre_llm_call``, ``pre_tool_call``, ``post_tool_call``, ``on_stream_start``,
``on_stream_delta``, ``on_stream_end``) strictly scoped to ``feishu_card2`` via
``gateway.session_context.get_session_env`` and ``surface``.
"""

from __future__ import annotations

import asyncio
import threading
import time
from typing import Any, Optional

from gateway.session_context import get_session_env

from .config import PLATFORM_NAME

DEFAULT_TURN_TTL_SECONDS = 30 * 60


class TurnContextRegistry:
    """Thread-safe registry mapping active Feishu Card 2.0 stream sessions."""

    def __init__(self, *, ttl_seconds: float = DEFAULT_TURN_TTL_SECONDS) -> None:
        self._lock = threading.RLock()
        self._ttl_seconds = ttl_seconds
        self._by_route: dict[tuple[str, str], Any] = {}
        self._by_reply_to: dict[tuple[str, str], Any] = {}
        self._by_session_id: dict[str, Any] = {}
        self._by_session_key: dict[str, Any] = {}
        self._created_at: dict[int, float] = {}

    def register_stream(
        self,
        session: Any,
        *,
        chat_id: str,
        thread_id: Optional[str] = None,
        reply_to: Optional[str] = None,
        session_key: Optional[str] = None,
    ) -> None:
        """Index an active CardStreamSession by route/reply/session keys."""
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

            # Also bind immediately if currently inside a matching Hermes session context.
            env_platform = str(get_session_env("HERMES_SESSION_PLATFORM", "") or "").strip().lower()
            if env_platform == PLATFORM_NAME:
                env_sid = str(get_session_env("HERMES_SESSION_ID", "") or "").strip()
                env_skey = str(get_session_env("HERMES_SESSION_KEY", "") or "").strip()
                if env_sid:
                    self._by_session_id[env_sid] = session
                if env_skey:
                    self._by_session_key[env_skey] = session

    def bind_session_id(self, session_id: Optional[str], session: Any) -> None:
        if not session_id:
            return
        with self._lock:
            self._by_session_id[str(session_id)] = session

    def unregister_stream(self, session: Any) -> None:
        """Remove all index references pointing to ``session``."""
        with self._lock:
            self._created_at.pop(id(session), None)
            self._by_route = {k: v for k, v in self._by_route.items() if v is not session}
            self._by_reply_to = {k: v for k, v in self._by_reply_to.items() if v is not session}
            self._by_session_id = {k: v for k, v in self._by_session_id.items() if v is not session}
            self._by_session_key = {k: v for k, v in self._by_session_key.items() if v is not session}

    def get_by_route(self, chat_id: str, thread_id: Optional[str] = None) -> Optional[Any]:
        with self._lock:
            self._evict_expired_locked()
            return self._by_route.get((chat_id, thread_id or ""))

    def lookup_for_hook(self, kwargs: dict[str, Any], *, is_stream_hook: bool = False) -> Optional[Any]:
        """Resolve an active ``CardStreamSession`` ONLY when the hook belongs to ``feishu_card2``."""
        env_platform = str(get_session_env("HERMES_SESSION_PLATFORM", "") or "").strip().lower()
        surface = str(kwargs.get("surface") or "").strip().lower()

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

        session_id = str(
            kwargs.get("session_id")
            or get_session_env("HERMES_SESSION_ID", "")
            or ""
        ).strip()
        task_id = str(kwargs.get("task_id") or "").strip()
        session_key = str(get_session_env("HERMES_SESSION_KEY", "") or "").strip()
        chat_id = str(get_session_env("HERMES_SESSION_CHAT_ID", "") or "").strip()
        thread_id = str(get_session_env("HERMES_SESSION_THREAD_ID", "") or "").strip()
        msg_id = str(get_session_env("HERMES_SESSION_MESSAGE_ID", "") or "").strip()

        with self._lock:
            self._evict_expired_locked()
            if session_id and session_id in self._by_session_id:
                return self._by_session_id[session_id]
            if task_id and task_id in self._by_session_id:
                return self._by_session_id[task_id]

            # Fall back to route/reply binding ONLY when Hermes SessionContext confirms feishu_card2.
            if env_platform != PLATFORM_NAME:
                return None
            if session_key and session_key in self._by_session_key:
                matched = self._by_session_key[session_key]
                if session_id:
                    self._by_session_id[session_id] = matched
                return matched
            if chat_id and (chat_id, thread_id) in self._by_route:
                matched = self._by_route[(chat_id, thread_id)]
                if session_id:
                    self._by_session_id[session_id] = matched
                return matched
            if chat_id and msg_id and (chat_id, msg_id) in self._by_reply_to:
                matched = self._by_reply_to[(chat_id, msg_id)]
                if session_id:
                    self._by_session_id[session_id] = matched
                return matched
        return None

    def dispatch_hook(self, hook_name: str, kwargs: dict[str, Any]) -> None:
        """Process Hermes plugin lifecycle hooks cleanly without side effects on other platforms."""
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

        if hook_name == "pre_tool_call":
            tool_name = str(kwargs.get("tool_name") or "tool")
            args = kwargs.get("args")
            _schedule_on_session_loop(session, session.record_tool_start(tool_name, args))
            return None

        if hook_name == "post_tool_call":
            tool_name = str(kwargs.get("tool_name") or "tool")
            result = kwargs.get("result")
            error = kwargs.get("error")
            _schedule_on_session_loop(session, session.record_tool_end(tool_name, result=result, error=error))
            return None

        if hook_name == "on_stream_end":
            # Do not close the CardKit stream here; send_stream_frame(finalize=True) flushes & closes.
            if session_id:
                with self._lock:
                    self._by_session_id.pop(session_id, None)
            return None

        return None

    def _evict_expired_locked(self) -> None:
        now = time.monotonic()
        expired_ids = [sid for sid, ts in self._created_at.items() if now - ts > self._ttl_seconds]
        if not expired_ids:
            return
        expired_set = set(expired_ids)
        for sid in expired_ids:
            self._created_at.pop(sid, None)
        self._by_route = {k: v for k, v in self._by_route.items() if id(v) not in expired_set}
        self._by_reply_to = {k: v for k, v in self._by_reply_to.items() if id(v) not in expired_set}
        self._by_session_id = {k: v for k, v in self._by_session_id.items() if id(v) not in expired_set}
        self._by_session_key = {k: v for k, v in self._by_session_key.items() if id(v) not in expired_set}


def _schedule_on_session_loop(session: Any, coro: Any) -> None:
    loop: Optional[asyncio.AbstractEventLoop] = getattr(session, "loop", None)
    if loop is None or loop.is_closed():
        coro.close()
        return
    try:
        running = asyncio.get_running_loop()
    except RuntimeError:
        running = None
    if running is loop:
        loop.create_task(coro)
    else:
        asyncio.run_coroutine_threadsafe(coro, loop)


_GLOBAL_REGISTRY = TurnContextRegistry()


def get_turn_registry() -> TurnContextRegistry:
    return _GLOBAL_REGISTRY


def dispatch_lifecycle_hook(hook_name: str, kwargs: dict[str, Any]) -> None:
    return _GLOBAL_REGISTRY.dispatch_hook(hook_name, kwargs)
