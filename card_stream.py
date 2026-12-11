"""CardKit v1 streaming session state machine, throttling, rollover, and fallback."""

from __future__ import annotations

import asyncio
import json
import logging
import re
import time
import uuid
from enum import Enum
from typing import Any, Awaitable, Callable, Optional

from .card_budget import (
    find_markdown_split_point,
    prepare_card_markdown,
    split_markdown_for_cards,
)
from .card_builder import (
    EL_MD_BODY,
    EL_PANEL_DIVIDER,
    EL_PANEL_NOTICE,
    EL_STATUS_PLACEHOLDER,
    EL_THINKING_DIV,
    EL_THINKING_MD,
    EL_THINKING_PANEL,
    EL_TOOLS_MD,
    build_compact_status_div,
    build_fixed_window_panel_element,
    build_live_notice_div,
    build_live_thinking_div,
    build_live_tool_div,
    build_panel_header,
    build_settings_payload,
    build_static_card,
    build_streaming_card,
    build_thinking_panel_element,
    tool_slot_id,
)
from .config import (
    DEFAULT_FIXED_WINDOW_TOOL_SLOTS,
    DEFAULT_LANGUAGE,
    DEFAULT_PANEL_MAX_BYTES,
    DEFAULT_PANEL_STREAMING_MODE,
    DEFAULT_THINKING_MAX_CHARS,
    DEFAULT_THINKING_PREVIEW_LINES,
    DEFAULT_THINKING_THROTTLE_MS,
    DEFAULT_THROTTLE_MS,
    DEFAULT_TOOL_PREVIEW_CHARS,
    DEFAULT_TOOL_PREVIEW_MAX_PARAMS,
    DEFAULT_TOOL_TIMELINE_MAX_ENTRIES,
    MAX_CARD_BYTES,
    MAX_FIXED_WINDOW_TOOL_SLOTS,
    normalize_language,
    normalize_panel_streaming_mode,
)
from .i18n import t

logger = logging.getLogger(__name__)

# Known Feishu / CardKit v1 error codes
ERR_STREAM_TIMEOUT_CLOSED = 200850
ERR_CARD_PERMISSION_OR_LIMIT = 200810
ERR_BODY_TOO_LARGE = 200860
ERR_CARD_SCHEMA_OR_CONTENT = 300309
ERR_SEQUENCE_CONFLICT = 300317
VIRTUAL_STATUS_MSG_PREFIX = "__feishu_card2_stream_status__:"
VIRTUAL_PROGRESS_MSG_PREFIX = "__feishu_card2_stream_progress__:"

_PRIMARY_ARG_KEYS = (
    "command",
    "cmd",
    "path",
    "file_path",
    "skill_name",
    "name",
    "query",
    "url",
    "pattern",
)

_TRAILING_CURSORS = (" ▉", "▉", " ▍", "▍", " ▌", "▌", " ■", "■", " █", "█")
_TOOL_PROGRESS_LINE_RE = re.compile(
    r"^(?:[\U0001F100-\U0001FAFF\u2300-\u23FF\u2600-\u27BF])"
    r"\uFE0F?(?:\u200D[\U0001F100-\U0001FAFF\u2300-\u23FF\u2600-\u27BF]\uFE0F?)*\s+\S+"
)


class StreamState(str, Enum):
    IDLE = "IDLE"
    CREATING = "CREATING"
    STREAMING = "STREAMING"
    ROLLOVER = "ROLLOVER"
    FINALIZING = "FINALIZING"
    FALLBACK_STATIC = "FALLBACK_STATIC"
    CLOSED = "CLOSED"


class AsyncTokenBucket:
    """Simple per-card async token bucket enforcing <= 10 QPS by default."""

    def __init__(self, rate: float = 10.0, capacity: float = 10.0) -> None:
        self.rate = max(0.1, float(rate))
        self.capacity = max(1.0, float(capacity))
        self.tokens = self.capacity
        self.updated_at = time.monotonic()

    async def acquire(self) -> None:
        while True:
            now = time.monotonic()
            elapsed = max(0.0, now - self.updated_at)
            self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
            self.updated_at = now
            if self.tokens >= 1.0:
                self.tokens -= 1.0
                return
            wait_s = (1.0 - self.tokens) / self.rate
            await asyncio.sleep(min(wait_s, 0.25))


def _format_tool_preview(
    args: Any,
    max_len: int = DEFAULT_TOOL_PREVIEW_CHARS,
    max_params: int = DEFAULT_TOOL_PREVIEW_MAX_PARAMS,
) -> str:
    """Extract a readable single-line command/path preview for the collapsible panel."""
    if args is None:
        return ""
    if isinstance(args, dict):
        chosen = ""
        for key in _PRIMARY_ARG_KEYS:
            val = args.get(key)
            if val is not None and str(val).strip():
                chosen = " ".join(str(val).split())
                break
        if not chosen:
            items = list(args.items()) if max_params <= 0 else list(args.items())[:max_params]
            per_val_cap = (
                0
                if max_len <= 0
                else (36 if max_len == DEFAULT_TOOL_PREVIEW_CHARS else max(36, max_len))
            )
            parts = []
            for k, v in items:
                s = " ".join(str(v).split())
                if per_val_cap > 0 and len(s) > per_val_cap:
                    s = s[: per_val_cap - 3] + "..."
                parts.append(f"{k}={s}")
            chosen = ", ".join(parts)
    else:
        chosen = " ".join(str(args).split())
    chosen = chosen.replace("`", "'")
    if max_len > 0 and len(chosen) > max_len:
        if max_len <= 3:
            return chosen[:max_len]
        return chosen[: max_len - 3] + "..."
    return chosen


def _utf8_bytes(text: str) -> int:
    return len((text or "").encode("utf-8"))


def _clip_head_utf8(text: str, max_bytes: int, suffix: str = "...") -> str:
    """Keep the leading prefix of ``text`` fitting within ``max_bytes`` UTF-8 bytes."""
    if max_bytes <= 0 or not text:
        return ""
    raw = text.encode("utf-8")
    if len(raw) <= max_bytes:
        return text
    suffix_b = suffix.encode("utf-8") if suffix else b""
    if len(suffix_b) >= max_bytes:
        return suffix_b[:max_bytes].decode("utf-8", errors="ignore")
    kept = raw[: max_bytes - len(suffix_b)].decode("utf-8", errors="ignore")
    return f"{kept}{suffix}"


def _tail_utf8(text: str, max_bytes: int, prefix: str = "… ") -> str:
    """Keep the newest UTF-8 tail of ``text`` within ``max_bytes`` cleanly."""
    if max_bytes <= 0 or not text:
        return ""
    raw = text.encode("utf-8")
    if len(raw) <= max_bytes:
        return text
    prefix_b = prefix.encode("utf-8") if prefix else b""
    if len(prefix_b) >= max_bytes:
        return raw[-max_bytes:].decode("utf-8", errors="ignore")
    avail = max_bytes - len(prefix_b)
    tail = raw[-avail:].decode("utf-8", errors="ignore")
    if tail.startswith("\n"):
        tail = tail.lstrip("\n")
        return f"…\n{tail}" if tail else "…"
    return f"{prefix}{tail}"


def _apply_thinking_cap(text: str, max_chars: int) -> str:
    """Optionally cap thinking text to a steady window of the newest ``max_chars`` chars (0 = unlimited)."""
    if max_chars <= 0 or len(text) <= max_chars:
        return text
    if max_chars <= 2:
        return text[-max_chars:]
    avail = max(1, max_chars - 2)
    tail = text[-avail:]
    if tail.startswith("\n"):
        tail = tail.lstrip("\n")
        return f"…\n{tail}" if tail else "…"
    return f"… {tail}"


def _format_tool_entry_line(entry: dict[str, str], *, preview_override: Optional[str] = None) -> str:
    status = entry.get("status", "running")
    icon = "✅" if status == "done" else ("❌" if status == "error" else "⏳")
    tool = entry.get("tool", "tool")
    preview = entry.get("preview", "") if preview_override is None else preview_override
    if preview:
        return f"- {icon} `{tool}` — `{preview}`"
    return f"- {icon} `{tool}`"


def _flatten_thinking_preview(text: str, *, max_chars: int = 240) -> str:
    """Flatten reasoning text into a single line tail-capped for ``plain_text`` preview boxes."""
    flat = " ".join((text or "").split())
    if not flat or max_chars <= 0:
        return "" if max_chars <= 0 else flat
    if len(flat) <= max_chars:
        return flat
    if max_chars <= 2:
        return flat[-max_chars:]
    avail = max(1, max_chars - 2)
    tail = flat[-avail:].lstrip()
    return f"… {tail}" if tail else "…"


def _format_tool_slot_line(entry: dict[str, str], *, max_chars: int = 96) -> str:
    """Format one single-line tool entry for live fixed-window ``div`` slots."""
    status = entry.get("status", "running")
    icon = "✅" if status == "done" else ("❌" if status == "error" else "⏳")
    tool = entry.get("tool", "tool")
    preview = " ".join((entry.get("preview", "") or "").split())
    if not preview:
        return f"{icon} `{tool}`"
    avail = max(16, max_chars - len(tool) - 8)
    if len(preview) > avail:
        preview = preview[: max(4, avail - 3)] + "..."
    return f"{icon} `{tool}` · `{preview}`"


def _clip_tool_entry_line_utf8(entry: dict[str, str], max_bytes: int) -> str:
    full = _format_tool_entry_line(entry)
    if _utf8_bytes(full) <= max_bytes:
        return full
    status = entry.get("status", "running")
    icon = "✅" if status == "done" else ("❌" if status == "error" else "⏳")
    tool = entry.get("tool", "tool")
    base = f"- {icon} `{tool}`"
    prefix = f"{base} — `"
    suffix = "`"
    preview = entry.get("preview", "")
    if not preview:
        return _clip_head_utf8(base, max_bytes, suffix="")
    avail_preview = max_bytes - _utf8_bytes(prefix) - _utf8_bytes(suffix)
    if avail_preview <= 4:
        return _clip_head_utf8(base, max_bytes, suffix="")
    return f"{prefix}{_clip_head_utf8(preview, avail_preview)}{suffix}"


def _strip_stream_cursor(text: str) -> str:
    """Remove trailing block cursor characters injected by GatewayStreamConsumer."""
    if not text:
        return ""
    stripped = text
    for cursor in _TRAILING_CURSORS:
        if stripped.endswith(cursor):
            stripped = stripped[: -len(cursor)]
            break
    return stripped


def _is_progress_overlay_block(block: str) -> bool:
    lines = [ln.strip() for ln in block.splitlines() if ln.strip()]
    if not lines:
        return False
    in_fence = False
    saw_tool_header = False
    for ln in lines:
        if ln.startswith("```"):
            if not in_fence:
                if not saw_tool_header:
                    return False
                in_fence = True
            else:
                in_fence = False
            continue
        if in_fence:
            continue
        if _TOOL_PROGRESS_LINE_RE.match(ln):
            saw_tool_header = True
            continue
        return False
    return saw_tool_header and not in_fence


def _is_approval_boundary_text(text: str) -> bool:
    """Detect Hermes Gateway approval-boundary placeholders so Card 1 stays open."""
    s = (text or "").strip().lower()
    if not s:
        return False
    return ("等待审批" in s) or ("awaiting approval" in s) or ("waiting for approval" in s)


def _strip_tool_progress_overlay(text: str) -> str:
    """Suppress temporary Gateway tool-progress overlay lines already tracked in thinking_panel."""
    if not text or not text.strip():
        return text
    if _is_progress_overlay_block(text):
        return ""
    sep = "\n\n---\n"
    if sep in text:
        head, tail = text.rsplit(sep, 1)
        if _is_progress_overlay_block(tail):
            return head
    return text


class CardStreamSession:
    """Manages one logical streaming reply (spanning 1+ CardKit cards on rollover)."""

    def __init__(
        self,
        *,
        transport: Any,
        chat_id: str,
        reply_to: Optional[str] = None,
        thread_id: Optional[str] = None,
        show_thinking: bool = True,
        show_tool_timeline: bool = True,
        throttle_ms: int = DEFAULT_THROTTLE_MS,
        thinking_throttle_ms: int = DEFAULT_THINKING_THROTTLE_MS,
        qps_limit: float = 10.0,
        max_card_bytes: int = MAX_CARD_BYTES,
        language: str = DEFAULT_LANGUAGE,
        tool_preview_chars: int = DEFAULT_TOOL_PREVIEW_CHARS,
        tool_preview_max_params: int = DEFAULT_TOOL_PREVIEW_MAX_PARAMS,
        tool_timeline_max_entries: int = DEFAULT_TOOL_TIMELINE_MAX_ENTRIES,
        thinking_max_chars: int = DEFAULT_THINKING_MAX_CHARS,
        panel_max_bytes: int = DEFAULT_PANEL_MAX_BYTES,
        panel_streaming_mode: str = DEFAULT_PANEL_STREAMING_MODE,
        thinking_preview_lines: int = DEFAULT_THINKING_PREVIEW_LINES,
        fallback_send_fn: Optional[Callable[[str, str, Optional[str], Optional[str]], Awaitable[bool]]] = None,
        loop: Optional[asyncio.AbstractEventLoop] = None,
    ) -> None:
        self.transport = transport
        self.chat_id = chat_id
        self.reply_to = reply_to
        self.thread_id = thread_id
        self.show_thinking = show_thinking
        self.show_tool_timeline = show_tool_timeline
        self.throttle_ms = max(0, int(throttle_ms))
        self.thinking_throttle_ms = max(0, int(thinking_throttle_ms))
        self.max_card_bytes = max_card_bytes
        self.language = normalize_language(language)
        self.tool_preview_chars = max(0, int(tool_preview_chars))
        self.tool_preview_max_params = max(0, int(tool_preview_max_params))
        self.tool_timeline_max_entries = max(0, int(tool_timeline_max_entries))
        self.thinking_max_chars = max(0, int(thinking_max_chars))
        self.panel_max_bytes = min(max(512, int(panel_max_bytes)), max(2048, self.max_card_bytes // 2))
        self.panel_streaming_mode = normalize_panel_streaming_mode(panel_streaming_mode)
        self.thinking_preview_lines = max(1, min(6, int(thinking_preview_lines)))
        self._fallback_send_fn = fallback_send_fn
        self.loop = loop

        self.state: StreamState = StreamState.IDLE
        self.card_id: Optional[str] = None
        self.card_message_id: Optional[str] = None
        self._card_lock = asyncio.Lock()
        self._bucket = AsyncTokenBucket(rate=qps_limit, capacity=max(1.0, qps_limit))
        self._sequence: int = 0

        self.full_text: str = ""
        self.segment_start_offset: int = 0
        self._carry_prefix: str = ""
        self._last_sent_body: str = ""

        self.thinking_text: str = ""
        self._tool_entries: list[dict[str, str]] = []
        self._active_tools: dict[str, list[int]] = {}
        self._status_notice: str = ""

        self._status_deleted: bool = False
        self._panel_inserted: bool = False
        self._panel_has_thinking: bool = False
        self._panel_has_tools: bool = False
        self._last_sent_thinking: str = ""
        self._last_sent_tools: str = ""
        self._live_header_title: str = ""
        self._live_thinking_preview: str = ""
        self._live_has_thinking: bool = False
        self._live_has_divider: bool = False
        self._live_tool_lines: list[str] = []
        self._live_notice_text: str = ""
        self._last_sent_compact_status: str = ""
        self._last_body_flush_at: float = 0.0
        self._last_panel_flush_at: float = 0.0
        self._pending_flush_task: Optional[asyncio.Task[Any]] = None
        self._pending_panel_task: Optional[asyncio.Task[Any]] = None
        self._interrupted: bool = False
        self._part_index: int = 1
        self.awaiting_approval_resume: bool = False
        self._approval_notice_active: bool = False

    def _next_sequence(self) -> int:
        self._sequence += 1
        return self._sequence

    def _current_raw_segment(self) -> str:
        tail = self.full_text[self.segment_start_offset :]
        if self._carry_prefix:
            return f"{self._carry_prefix}{tail}"
        return tail

    def _format_hidden_tools_line(self, count: int) -> str:
        if count == 1:
            return t("panel_tools_hidden_one", self.language)
        return t("panel_tools_hidden", self.language, count=count)

    def _reset_live_panel_state(self) -> None:
        self._panel_has_thinking = False
        self._panel_has_tools = False
        self._last_sent_thinking = ""
        self._last_sent_tools = ""
        self._live_header_title = ""
        self._live_thinking_preview = ""
        self._live_has_thinking = False
        self._live_has_divider = False
        self._live_tool_lines = []
        self._live_notice_text = ""
        self._last_sent_compact_status = ""

    def _effective_live_tool_slots(self) -> int:
        if self.tool_timeline_max_entries > 0:
            return min(self.tool_timeline_max_entries, MAX_FIXED_WINDOW_TOOL_SLOTS)
        return DEFAULT_FIXED_WINDOW_TOOL_SLOTS

    def _live_thinking_char_budget(self) -> int:
        base = max(120, min(600, self.thinking_preview_lines * 110))
        if self.thinking_max_chars > 0:
            return min(base, self.thinking_max_chars)
        return base

    def _has_live_panel_activity(self) -> bool:
        has_thinking = bool(self.show_thinking and self.thinking_text.strip())
        has_tools = bool(self.show_tool_timeline and self._tool_entries)
        has_notice = bool(self._status_notice.strip())
        return has_thinking or has_tools or has_notice

    def _format_panel_header_title(
        self,
        *,
        total_tools: int,
        shown_tools: int,
        thinking_chars: int,
        has_thinking: bool,
        has_tools: bool,
    ) -> str:
        if has_thinking and has_tools:
            if total_tools > shown_tools:
                return t(
                    "panel_header_thinking_and_tools_latest",
                    self.language,
                    count=total_tools,
                    shown=shown_tools,
                )
            if total_tools == 1:
                return t("panel_header_thinking_and_tools_one", self.language)
            return t("panel_header_thinking_and_tools", self.language, count=total_tools)
        if has_tools:
            if total_tools > shown_tools:
                return t("panel_header_tools_latest", self.language, count=total_tools, shown=shown_tools)
            if total_tools == 1:
                return t("panel_header_tools_one", self.language)
            return t("panel_header_tools", self.language, count=total_tools)
        if has_thinking:
            return t("panel_header_thinking", self.language, chars=thinking_chars)
        return t("panel_header_status_only", self.language)

    def _format_compact_status_text(self) -> str:
        base = ""
        if self.show_tool_timeline and self._tool_entries:
            total = len(self._tool_entries)
            done = sum(1 for e in self._tool_entries if e.get("status") != "running")
            errors = sum(1 for e in self._tool_entries if e.get("status") == "error")
            running_indices = [i for i, e in enumerate(self._tool_entries) if e.get("status") == "running"]
            if running_indices:
                active_idx = running_indices[-1]
                entry = self._tool_entries[active_idx]
                tool = entry.get("tool", "tool")
                preview = " ".join((entry.get("preview", "") or "").split())
                if preview:
                    if len(preview) > 56:
                        preview = preview[:53] + "..."
                    target = f"`{tool}` · `{preview}`"
                else:
                    target = f"`{tool}`"
                base = t("compact_bar_tool_running", self.language, step=active_idx + 1, total=total, target=target)
            elif errors == 1:
                base = t("compact_bar_tools_error_one", self.language, done=done, total=total)
            elif errors > 1:
                base = t("compact_bar_tools_error", self.language, done=done, total=total, errors=errors)
            elif total == 1:
                base = t("compact_bar_tools_done_one", self.language)
            else:
                base = t("compact_bar_tools_done", self.language, total=total)

            if self.show_thinking and self.thinking_text.strip():
                base = t(
                    "compact_bar_with_thinking",
                    self.language,
                    base=base,
                    chars=len(self.thinking_text.strip()),
                )
        elif self.show_thinking and self.thinking_text.strip():
            base = t("compact_bar_thinking", self.language, chars=len(self.thinking_text.strip()))

        notice = " ".join(self._status_notice.split())
        if notice and base:
            return f"{notice} · {base}"
        if notice:
            return notice
        return base

    def _render_tools_markdown_budgeted(self, byte_budget: Optional[int] = None) -> str:
        notice = self._status_notice.strip()
        if not self.show_tool_timeline or not self._tool_entries:
            if not notice:
                return ""
            return _clip_head_utf8(notice, byte_budget) if byte_budget is not None else notice

        total = len(self._tool_entries)
        if self.tool_timeline_max_entries > 0 and total > self.tool_timeline_max_entries:
            visible_entries = self._tool_entries[-self.tool_timeline_max_entries :]
            pre_hidden = total - len(visible_entries)
        else:
            visible_entries = self._tool_entries
            pre_hidden = 0

        visible_lines = [_format_tool_entry_line(entry) for entry in visible_entries]
        initial_lines = ([self._format_hidden_tools_line(pre_hidden)] if pre_hidden > 0 else []) + visible_lines
        if byte_budget is None:
            return "\n".join(initial_lines + ([notice] if notice else []))

        notice_bytes = (_utf8_bytes(notice) + 1) if notice else 0
        entries_budget = max(0, byte_budget - notice_bytes)
        joined_initial = "\n".join(initial_lines)
        if _utf8_bytes(joined_initial) <= entries_budget:
            return "\n".join(initial_lines + ([notice] if notice else []))

        picked_rev: list[str] = []
        picked_bytes = 0
        vis_count = len(visible_lines)
        for line in reversed(visible_lines):
            line_b = _utf8_bytes(line)
            hidden = pre_hidden + (vis_count - (len(picked_rev) + 1))
            marker_b = (_utf8_bytes(self._format_hidden_tools_line(hidden)) + 1) if hidden > 0 else 0
            sep_b = 1 if picked_rev else 0
            if picked_bytes + sep_b + line_b + marker_b <= entries_budget:
                picked_rev.append(line)
                picked_bytes += sep_b + line_b
            else:
                break

        if not picked_rev:
            hidden = total - 1
            marker = self._format_hidden_tools_line(hidden) if hidden > 0 else ""
            marker_b = (_utf8_bytes(marker) + 1) if marker else 0
            single_budget = entries_budget - marker_b
            if single_budget <= 24 and marker:
                single_budget = entries_budget
                marker = ""
            clipped_line = _clip_tool_entry_line_utf8(visible_entries[-1], single_budget)
            out = ([marker] if marker else []) + ([clipped_line] if clipped_line else [])
            if notice:
                out.append(notice)
            return "\n".join(out)

        hidden = total - len(picked_rev)
        out: list[str] = []
        if hidden > 0:
            out.append(self._format_hidden_tools_line(hidden))
        out.extend(reversed(picked_rev))
        if notice:
            out.append(notice)
        return "\n".join(out)

    def _render_tools_markdown(self) -> str:
        return self._render_tools_markdown_budgeted(None)

    def _prepare_panel_sections(self) -> tuple[str, str]:
        """Apply char cap + combined UTF-8 byte budget across thinking & tool sections."""
        raw_thinking = self.thinking_text.strip() if self.show_thinking else ""
        thinking_capped = _apply_thinking_cap(raw_thinking, self.thinking_max_chars) if raw_thinking else ""
        tools_unbounded = self._render_tools_markdown_budgeted(None).strip()

        t_bytes = _utf8_bytes(thinking_capped)
        w_bytes = _utf8_bytes(tools_unbounded)
        budget = self.panel_max_bytes
        if t_bytes + w_bytes <= budget:
            return thinking_capped, tools_unbounded

        if not thinking_capped:
            return "", self._render_tools_markdown_budgeted(budget).strip()
        if not tools_unbounded:
            return _tail_utf8(thinking_capped, budget).strip(), ""

        half = budget // 2
        if t_bytes <= half:
            return thinking_capped, self._render_tools_markdown_budgeted(budget - t_bytes).strip()
        if w_bytes <= half:
            return _tail_utf8(thinking_capped, budget - w_bytes).strip(), tools_unbounded
        return _tail_utf8(thinking_capped, half).strip(), self._render_tools_markdown_budgeted(budget - half).strip()

    def can_accept_status_notice(self) -> bool:
        return self.state in {StreamState.IDLE, StreamState.CREATING, StreamState.STREAMING} and (
            self.show_tool_timeline or self.show_thinking
        )

    async def set_status_notice(self, text: str) -> bool:
        if not self.can_accept_status_notice():
            return False
        self._status_notice = (text or "").strip()
        self._cancel_panel_timer()
        async with self._card_lock:
            if self.state in {StreamState.CLOSED, StreamState.FALLBACK_STATIC}:
                return False
            await self._flush_panel_locked()
        return self.state == StreamState.STREAMING and bool(self.card_id)

    async def clear_status_notice(self) -> None:
        if not self._status_notice:
            return
        self._status_notice = ""
        if self.state == StreamState.STREAMING and self.card_id:
            self._cancel_panel_timer()
            async with self._card_lock:
                await self._flush_panel_locked()

    def _build_card_budget_probe(self, markdown_segment: str) -> dict[str, Any]:
        return build_streaming_card(
            title=t("stream_reply_cont_title", self.language, part=self._part_index) if self._part_index > 1 else None,
            body_text=markdown_segment,
            summary_text=markdown_segment[:60] if markdown_segment else t("stream_summary_generating", self.language),
            lang=self.language,
        )

    async def handle_frame(self, text: str, *, finalize: bool = False) -> bool:
        """Process one ``send_stream_frame`` invocation from GatewayStreamConsumer.

        Uses lazy card creation on empty seeds so fast static turns never emit a
        stray empty or ``✅`` card alongside the final answer.
        """
        if self.state == StreamState.CLOSED:
            return True

        clean_text = text or ""
        if not finalize:
            clean_text = _strip_stream_cursor(clean_text)
            if self.show_tool_timeline:
                clean_text = _strip_tool_progress_overlay(clean_text)

        # Hold card creation lazily while still IDLE:
        if self.state == StreamState.IDLE:
            if not finalize:
                if not clean_text.strip():
                    return True
                async with self._card_lock:
                    if self.state == StreamState.IDLE:
                        created = await self._create_initial_card()
                        if not created:
                            self.state = StreamState.FALLBACK_STATIC
                            self.full_text = clean_text
                            return True
            else:
                self._cancel_timers()
                if clean_text.strip() in {"", "✅"}:
                    # Neither thinking/tools nor real text ever arrived: emit nothing so
                    # Gateway run_turn delivers the single authoritative answer cleanly.
                    self.state = StreamState.CLOSED
                    return True
                self.full_text = clean_text
                self.state = StreamState.FALLBACK_STATIC
                return await self._flush_fallback_static()

        if self.state == StreamState.FALLBACK_STATIC:
            if clean_text:
                self.full_text = clean_text
            if finalize:
                return await self._flush_fallback_static()
            return True

        if finalize:
            self._cancel_timers()
            if (
                not self.full_text.strip()
                and clean_text.strip() == "✅"
                and (self._tool_entries or self.thinking_text.strip())
            ):
                self.full_text = t("stream_completed_body", self.language)
            elif clean_text:
                self.full_text = clean_text
            return await self._finalize_stream()

        if clean_text:
            self.full_text = clean_text

        if not self.full_text.strip():
            return True

        now = time.monotonic()
        elapsed_ms = (now - self._last_body_flush_at) * 1000.0
        if self.throttle_ms <= 0 or elapsed_ms >= self.throttle_ms:
            self._cancel_body_timer()
            return await self._flush_body_once()

        self._schedule_body_flush((self.throttle_ms - elapsed_ms) / 1000.0)
        return True

    def _clear_approval_notice_if_active(self) -> None:
        if self._approval_notice_active:
            self._status_notice = ""
            self._approval_notice_active = False

    async def flush_panel_now(self) -> None:
        if self.state in {StreamState.CLOSED, StreamState.FALLBACK_STATIC}:
            return
        self._cancel_panel_timer()
        async with self._card_lock:
            await self._flush_panel_locked()

    async def append_thinking_delta(self, delta: str) -> None:
        if not self.show_thinking or not delta or self.state in {StreamState.CLOSED, StreamState.FALLBACK_STATIC}:
            return
        self._clear_approval_notice_if_active()
        self.thinking_text += delta
        await self._maybe_flush_panel()

    async def record_tool_start(self, tool_name: str, args: Any = None) -> None:
        if not self.show_tool_timeline or self.state in {StreamState.CLOSED, StreamState.FALLBACK_STATIC}:
            return
        self._clear_approval_notice_if_active()
        preview = _format_tool_preview(
            args,
            max_len=self.tool_preview_chars,
            max_params=self.tool_preview_max_params,
        )
        idx = len(self._tool_entries)
        self._tool_entries.append({"tool": tool_name, "preview": preview, "status": "running"})
        self._active_tools.setdefault(tool_name, []).append(idx)
        await self._maybe_flush_panel()

    async def record_tool_end(self, tool_name: str, *, result: Any = None, error: Any = None) -> None:
        if not self.show_tool_timeline or self.state in {StreamState.CLOSED, StreamState.FALLBACK_STATIC}:
            return
        self._clear_approval_notice_if_active()
        new_status = "error" if error else "done"
        queue = self._active_tools.get(tool_name)
        if queue:
            idx = queue.pop(0)
            if 0 <= idx < len(self._tool_entries):
                self._tool_entries[idx]["status"] = new_status
        else:
            self._tool_entries.append({"tool": tool_name, "preview": "", "status": new_status})
        await self._maybe_flush_panel()

    async def interrupt(self, reason: Optional[str] = None) -> None:
        """Stop timers and finalize card cleanly on /stop or message preemption."""
        resolved_reason = reason if reason is not None else t("stream_interrupted", self.language)
        self._interrupted = True
        self._cancel_timers()
        if self.state == StreamState.CLOSED:
            return
        if self.state in {StreamState.IDLE, StreamState.FALLBACK_STATIC} or self.card_id is None:
            self.state = StreamState.CLOSED
            return

        async with self._card_lock:
            if self.state == StreamState.CLOSED or not self.card_id:
                return
            self.state = StreamState.FINALIZING
            seg = prepare_card_markdown(self._current_raw_segment())
            final_body = f"{seg}\n\n> [{resolved_reason}]" if seg.strip() else f"> [{resolved_reason}]"
            await self._put_content_with_recovery(EL_MD_BODY, final_body)
            if not self._status_deleted:
                await self._delete_element_safe(EL_STATUS_PLACEHOLDER)
            await self._patch_settings_safe(streaming_mode=False, summary=resolved_reason)
            self.state = StreamState.CLOSED

    async def _create_initial_card(self, *, title: Optional[str] = None) -> bool:
        self.state = StreamState.CREATING
        self._sequence = 0
        self._status_deleted = False
        self._panel_inserted = False
        self._last_sent_body = ""
        self._reset_live_panel_state()
        card_dict = build_streaming_card(title=title, lang=self.language)
        card_json = json.dumps(card_dict, ensure_ascii=False)
        try:
            await self._bucket.acquire()
            res = await self.transport.request_json(
                "POST",
                "/open-apis/cardkit/v1/cards",
                body={"type": "card_json", "data": card_json},
            )
        except Exception as exc:
            logger.warning("[feishu_card2] CardKit card.create error: %s", exc)
            return False
        if not res.ok or not res.data.get("card_id"):
            logger.warning(
                "[feishu_card2] CardKit card.create failed code=%s msg=%s",
                res.code,
                res.msg,
            )
            return False

        self.card_id = str(res.data["card_id"])
        send_content = json.dumps({"type": "card", "data": {"card_id": self.card_id}}, ensure_ascii=False)
        try:
            await self._bucket.acquire()
            msg_res = await self._send_card_reference(send_content)
        except Exception as exc:
            logger.warning("[feishu_card2] CardKit message send error: %s", exc)
            self.card_id = None
            return False
        if not msg_res.ok:
            logger.warning(
                "[feishu_card2] CardKit message send failed code=%s msg=%s",
                msg_res.code,
                msg_res.msg,
            )
            self.card_id = None
            return False
        self.card_message_id = str(msg_res.data.get("message_id") or "")
        self.state = StreamState.STREAMING
        return True

    async def _send_card_reference(self, content: str) -> Any:
        if self.reply_to and self.reply_to.startswith("om_"):
            return await self.transport.reply_message(
                self.reply_to,
                "interactive",
                content,
                reply_in_thread=bool(self.thread_id),
            )
        receive_id_type = "open_id" if self.chat_id.startswith("ou_") else "chat_id"
        return await self.transport.send_message(
            self.chat_id,
            "interactive",
            content,
            receive_id_type=receive_id_type,
        )

    async def _flush_body_once(self) -> bool:
        async with self._card_lock:
            if self.state in {StreamState.CLOSED, StreamState.FALLBACK_STATIC} or not self.card_id:
                return self.state == StreamState.CLOSED
            return await self._flush_body_locked(is_final=False)

    async def _flush_body_locked(self, *, is_final: bool) -> bool:
        raw_seg = self._current_raw_segment()
        if not raw_seg.strip():
            return True

        if not self._status_deleted:
            keep_compact_bar = (
                self.panel_streaming_mode == "compact"
                and (
                    (not is_final and self._has_live_panel_activity())
                    or bool(self.show_thinking and self.thinking_text.strip())
                    or bool(self.show_tool_timeline and self._tool_entries)
                )
            )
            if not keep_compact_bar:
                await self._delete_element_safe(EL_STATUS_PLACEHOLDER)

        cut, head_prepared, carry_prefix = find_markdown_split_point(
            raw_seg,
            max_bytes=self.max_card_bytes,
            card_factory=self._build_card_budget_probe,
        )
        if cut < len(raw_seg):
            return await self._perform_rollover_locked(raw_seg, cut, head_prepared, carry_prefix, is_final=is_final)

        if head_prepared == self._last_sent_body:
            return True

        res = await self._put_content_with_recovery(EL_MD_BODY, head_prepared)
        if res == "rollover":
            forced_cut = max(1, int(len(raw_seg) * 0.7))
            cut2, head2, carry2 = find_markdown_split_point(
                raw_seg[:forced_cut],
                max_bytes=max(4096, self.max_card_bytes // 2),
                card_factory=self._build_card_budget_probe,
            )
            return await self._perform_rollover_locked(raw_seg, cut2, head2, carry2, is_final=is_final)
        if res == "fallback":
            self.state = StreamState.FALLBACK_STATIC
            return False

        self._last_sent_body = head_prepared
        self._last_body_flush_at = time.monotonic()
        return True

    async def _perform_rollover_locked(
        self,
        raw_seg: str,
        cut: int,
        head_prepared: str,
        carry_prefix: str,
        *,
        is_final: bool,
    ) -> bool:
        """Close current card at ``cut``, advance ``segment_start_offset``, and open continuation card(s)."""
        self.state = StreamState.ROLLOVER
        await self._put_content_with_recovery(EL_MD_BODY, head_prepared or " ")
        await self._patch_settings_safe(
            streaming_mode=False,
            summary=head_prepared[:60] if head_prepared else t("stream_part_summary", self.language, part=self._part_index),
        )
        if self._panel_inserted or self._has_live_panel_activity():
            await self._finalize_panel_after_close_locked(had_status=bool(self._status_notice))

        consumed_from_full = max(1, cut - len(self._carry_prefix))
        self.segment_start_offset = min(len(self.full_text), self.segment_start_offset + consumed_from_full)
        self._carry_prefix = carry_prefix
        self._part_index += 1

        created = await self._create_initial_card(title=t("stream_cont_title", self.language, part=self._part_index))
        if not created:
            self.state = StreamState.FALLBACK_STATIC
            if is_final:
                return await self._flush_fallback_static()
            return True

        return await self._flush_body_locked(is_final=is_final)

    async def _finalize_stream(self) -> bool:
        """Finalize the active CardKit stream, shielded against Hermes's 5s stream timeout."""
        task = asyncio.create_task(self._finalize_stream_inner())
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            # Keep the background finalization alive even if Gateway's stream timeout cancels the waiter.
            def _log_bg(done_task: asyncio.Task[bool]) -> None:
                if done_task.cancelled():
                    return
                exc = done_task.exception()
                if exc is not None:
                    logger.warning("[feishu_card2] Shielded finalize failed: %s", exc)

            task.add_done_callback(_log_bg)
            raise

    async def _finalize_stream_inner(self) -> bool:
        async with self._card_lock:
            if self.state == StreamState.CLOSED:
                return True
            if self.state == StreamState.FALLBACK_STATIC or not self.card_id:
                return await self._flush_fallback_static()

            self.state = StreamState.FINALIZING
            # Push the final body FIRST so the user's answer lands immediately under tight timeouts.
            ok = await self._flush_body_locked(is_final=True)
            if not ok and self.state == StreamState.FALLBACK_STATIC:
                return await self._flush_fallback_static()

            had_status = bool(self._status_notice)
            self._status_notice = ""
            self._approval_notice_active = False

            seg = self._last_sent_body or prepare_card_markdown(self._current_raw_segment())
            summary = " ".join(seg.split()).strip()[:60] or t("stream_summary_completed", self.language)
            await self._patch_settings_safe(streaming_mode=False, summary=summary)
            await self._finalize_panel_after_close_locked(had_status=had_status)
            self.state = StreamState.CLOSED
            return True

    async def _flush_fallback_static(self) -> bool:
        """Level 2 & 3 fallback: send remaining text as static Card 2.0 chunks or plain text."""
        remaining_raw = self._current_raw_segment() or " "
        chunks = split_markdown_for_cards(remaining_raw, max_bytes=self.max_card_bytes)
        all_ok = True
        for idx, chunk in enumerate(chunks):
            title = (
                t("stream_cont_title", self.language, part=self._part_index + idx)
                if (self._part_index > 1 or idx > 0)
                else None
            )
            card = build_static_card(chunk, title=title, summary=chunk[:60], prepare_markdown=False)
            card_json = json.dumps(card, ensure_ascii=False)
            if self._fallback_send_fn is not None:
                sent_ok = await self._fallback_send_fn(self.chat_id, chunk, self.reply_to, card_json)
            else:
                res = await self._send_card_reference(card_json)
                sent_ok = res.ok
                if not sent_ok:
                    text_res = await self.transport.send_message(
                        self.chat_id,
                        "text",
                        json.dumps({"text": chunk}, ensure_ascii=False),
                    )
                    sent_ok = text_res.ok
            if not sent_ok:
                all_ok = False
        self.state = StreamState.CLOSED
        return all_ok

    async def _maybe_flush_panel(self) -> None:
        if self.state in {StreamState.CLOSED, StreamState.FALLBACK_STATIC}:
            return
        if self.state == StreamState.CREATING or self._card_lock.locked():
            self._schedule_panel_flush(max(0.01, self.thinking_throttle_ms / 1000.0))
            return
        now = time.monotonic()
        elapsed_ms = (now - self._last_panel_flush_at) * 1000.0
        panel_initialized = (
            bool(self._last_sent_compact_status)
            if self.panel_streaming_mode == "compact"
            else self._panel_inserted
        )
        if not panel_initialized or self.thinking_throttle_ms <= 0 or elapsed_ms >= self.thinking_throttle_ms:
            self._cancel_panel_timer()
            async with self._card_lock:
                await self._flush_panel_locked()
        else:
            self._schedule_panel_flush((self.thinking_throttle_ms - elapsed_ms) / 1000.0)

    async def _flush_panel_locked(self) -> None:
        if self.state in {StreamState.CLOSED, StreamState.FALLBACK_STATIC}:
            return
        if self.panel_streaming_mode == "compact":
            await self._flush_compact_panel_locked()
            return
        await self._flush_fixed_window_panel_locked()

    async def _flush_compact_panel_locked(self) -> None:
        if not self._has_live_panel_activity():
            if self.card_id and not self._status_deleted and self._last_sent_compact_status:
                idle_text = t("stream_status_thinking", self.language)
                res = await self._patch_element_safe(
                    EL_STATUS_PLACEHOLDER,
                    {
                        "text": {
                            "tag": "lark_md",
                            "content": idle_text,
                            "text_size": "notation",
                            "text_color": "grey",
                            "lines": 1,
                        }
                    },
                )
                if res.ok:
                    self._last_sent_compact_status = ""
            return

        if self.state == StreamState.IDLE or not self.card_id:
            created = await self._create_initial_card()
            if not created or not self.card_id:
                self.state = StreamState.FALLBACK_STATIC
                return

        status_text = self._format_compact_status_text() or " "
        if self._status_deleted:
            bar = build_compact_status_div(status_text, element_id=EL_STATUS_PLACEHOLDER)
            res = await self._post_elements_safe(
                target_element_id=EL_MD_BODY,
                elements=[bar],
                insert_type="insert_before",
            )
            if res.ok:
                self._status_deleted = False
                self._last_sent_compact_status = status_text
                self._last_panel_flush_at = time.monotonic()
            return

        if status_text != self._last_sent_compact_status:
            res = await self._patch_element_safe(
                EL_STATUS_PLACEHOLDER,
                {
                    "text": {
                        "tag": "lark_md",
                        "content": status_text,
                        "text_size": "notation",
                        "text_color": "grey",
                        "lines": 1,
                    }
                },
            )
            if res.ok:
                self._last_sent_compact_status = status_text
                self._last_panel_flush_at = time.monotonic()

    async def _flush_fixed_window_panel_locked(self) -> None:
        raw_thinking = self.thinking_text.strip() if self.show_thinking else ""
        has_thinking = bool(raw_thinking)
        thinking_preview = (
            _flatten_thinking_preview(raw_thinking, max_chars=self._live_thinking_char_budget())
            if has_thinking
            else ""
        )
        has_tool_entries = bool(self.show_tool_timeline and self._tool_entries)
        slots = self._effective_live_tool_slots()
        total_tools = len(self._tool_entries) if has_tool_entries else 0
        visible_entries = self._tool_entries[-slots:] if has_tool_entries else []
        tool_lines = [_format_tool_slot_line(entry) for entry in visible_entries]
        notice_text = " ".join(self._status_notice.split())

        if not has_thinking and not tool_lines and not notice_text:
            if self._panel_inserted and self.card_id:
                res = await self._delete_element_safe(EL_THINKING_PANEL)
                if res:
                    self._panel_inserted = False
                    self._reset_live_panel_state()
            return

        if self.state == StreamState.IDLE or not self.card_id:
            created = await self._create_initial_card()
            if not created or not self.card_id:
                self.state = StreamState.FALLBACK_STATIC
                return

        header_title = self._format_panel_header_title(
            total_tools=total_tools,
            shown_tools=len(tool_lines),
            thinking_chars=len(raw_thinking),
            has_thinking=has_thinking,
            has_tools=bool(tool_lines),
        )
        need_divider = bool(has_thinking and (tool_lines or notice_text))

        if not self._panel_inserted:
            panel = build_fixed_window_panel_element(
                thinking_preview=thinking_preview,
                tool_lines=tool_lines,
                notice_text=notice_text,
                thinking_lines=self.thinking_preview_lines,
                expanded=True,
                title=header_title,
                lang=self.language,
            )
            res = await self._post_elements_safe(
                target_element_id=EL_MD_BODY,
                elements=[panel],
                insert_type="insert_before",
            )
            if res.ok:
                self._panel_inserted = True
                self._live_header_title = header_title
                self._live_has_thinking = has_thinking
                self._live_thinking_preview = thinking_preview
                self._live_has_divider = need_divider
                self._live_tool_lines = list(tool_lines)
                self._live_notice_text = notice_text
                self._last_panel_flush_at = time.monotonic()
            return

        actions = self._build_fixed_window_batch_actions(
            header_title=header_title,
            has_thinking=has_thinking,
            thinking_preview=thinking_preview,
            need_divider=need_divider,
            tool_lines=tool_lines,
            notice_text=notice_text,
        )
        if not actions:
            return

        res = await self._batch_update_safe(actions)
        if not res.ok:
            logger.warning(
                "[feishu_card2] CardKit batch_update failed code=%s msg=%s; falling back to PUT element",
                getattr(res, "code", None),
                getattr(res, "msg", ""),
            )
            panel = build_fixed_window_panel_element(
                thinking_preview=thinking_preview,
                tool_lines=tool_lines,
                notice_text=notice_text,
                thinking_lines=self.thinking_preview_lines,
                expanded=True,
                title=header_title,
                lang=self.language,
            )
            res = await self._put_element_safe(EL_THINKING_PANEL, panel)
        if res.ok:
            self._live_header_title = header_title
            self._live_has_thinking = has_thinking
            self._live_thinking_preview = thinking_preview
            self._live_has_divider = need_divider
            self._live_tool_lines = list(tool_lines)
            self._live_notice_text = notice_text
            self._last_panel_flush_at = time.monotonic()

    def _build_fixed_window_batch_actions(
        self,
        *,
        header_title: str,
        has_thinking: bool,
        thinking_preview: str,
        need_divider: bool,
        tool_lines: list[str],
        notice_text: str,
    ) -> list[dict[str, Any]]:
        """Build atomic ``batch_update`` actions where every ``add_elements`` target already exists."""
        actions: list[dict[str, Any]] = []
        delete_ids: list[str] = []

        if header_title != self._live_header_title:
            actions.append(
                {
                    "action": "partial_update_element",
                    "params": {
                        "element_id": EL_THINKING_PANEL,
                        "partial_element": {"header": build_panel_header(header_title)},
                    },
                }
            )

        old_n = len(self._live_tool_lines)
        new_n = len(tool_lines)
        old_has_tail = old_n > 0 or bool(self._live_notice_text)
        handled_tail_addition = False

        # 1. Thinking + divider section
        if self._live_has_thinking and has_thinking:
            if thinking_preview != self._live_thinking_preview:
                actions.append(
                    {
                        "action": "partial_update_element",
                        "params": {
                            "element_id": EL_THINKING_DIV,
                            "partial_element": {
                                "text": {
                                    "tag": "plain_text",
                                    "content": thinking_preview or " ",
                                    "text_size": "notation",
                                    "text_color": "grey",
                                    "lines": self.thinking_preview_lines,
                                }
                            },
                        },
                    }
                )
            if need_divider and not self._live_has_divider:
                added_elements: list[dict[str, Any]] = [{"tag": "hr", "element_id": EL_PANEL_DIVIDER}]
                if not old_has_tail:
                    added_elements.extend(build_live_tool_div(i, tool_lines[i]) for i in range(new_n))
                    if notice_text:
                        added_elements.append(build_live_notice_div(notice_text))
                    handled_tail_addition = True
                actions.append(
                    {
                        "action": "add_elements",
                        "params": {
                            "type": "insert_after",
                            "target_element_id": EL_THINKING_DIV,
                            "elements": added_elements,
                        },
                    }
                )
            elif not need_divider and self._live_has_divider:
                delete_ids.append(EL_PANEL_DIVIDER)
        elif not self._live_has_thinking and has_thinking:
            head_anchor = tool_slot_id(0) if old_n > 0 else EL_PANEL_NOTICE
            head_elements: list[dict[str, Any]] = [
                build_live_thinking_div(thinking_preview, lines=self.thinking_preview_lines)
            ]
            if need_divider:
                head_elements.append({"tag": "hr", "element_id": EL_PANEL_DIVIDER})
            actions.append(
                {
                    "action": "add_elements",
                    "params": {
                        "type": "insert_before",
                        "target_element_id": head_anchor,
                        "elements": head_elements,
                    },
                }
            )
        elif self._live_has_thinking and not has_thinking:
            if not old_has_tail and (new_n > 0 or notice_text):
                tail_elems = [build_live_tool_div(i, tool_lines[i]) for i in range(new_n)]
                if notice_text:
                    tail_elems.append(build_live_notice_div(notice_text))
                actions.append(
                    {
                        "action": "add_elements",
                        "params": {
                            "type": "insert_after",
                            "target_element_id": EL_THINKING_DIV,
                            "elements": tail_elems,
                        },
                    }
                )
                handled_tail_addition = True
            delete_ids.append(EL_THINKING_DIV)
            if self._live_has_divider:
                delete_ids.append(EL_PANEL_DIVIDER)

        # 2. Tool slot updates, additions, and deletions
        for idx in range(min(old_n, new_n)):
            if tool_lines[idx] != self._live_tool_lines[idx]:
                actions.append(
                    {
                        "action": "partial_update_element",
                        "params": {
                            "element_id": tool_slot_id(idx),
                            "partial_element": {
                                "text": {
                                    "tag": "lark_md",
                                    "content": tool_lines[idx],
                                    "text_size": "notation",
                                    "lines": 1,
                                }
                            },
                        },
                    }
                )

        if not handled_tail_addition:
            if new_n > old_n:
                new_tool_elems = [build_live_tool_div(i, tool_lines[i]) for i in range(old_n, new_n)]
                add_notice_too = bool(notice_text and not self._live_notice_text)
                if add_notice_too:
                    new_tool_elems.append(build_live_notice_div(notice_text))
                if old_n > 0:
                    actions.append(
                        {
                            "action": "add_elements",
                            "params": {
                                "type": "insert_after",
                                "target_element_id": tool_slot_id(old_n - 1),
                                "elements": new_tool_elems,
                            },
                        }
                    )
                else:
                    # old_has_tail was True when need_divider transition didn't handle it, so EL_PANEL_NOTICE exists.
                    only_tools = [build_live_tool_div(i, tool_lines[i]) for i in range(new_n)]
                    actions.append(
                        {
                            "action": "add_elements",
                            "params": {
                                "type": "insert_before",
                                "target_element_id": EL_PANEL_NOTICE,
                                "elements": only_tools,
                            },
                        }
                    )
            elif new_n < old_n:
                delete_ids.extend(tool_slot_id(i) for i in range(new_n, old_n))

            # 3. Notice element update / add / remove
            if self._live_notice_text and notice_text:
                if notice_text != self._live_notice_text:
                    actions.append(
                        {
                            "action": "partial_update_element",
                            "params": {
                                "element_id": EL_PANEL_NOTICE,
                                "partial_element": {
                                    "text": {
                                        "tag": "lark_md",
                                        "content": notice_text,
                                        "text_size": "notation",
                                        "text_color": "grey",
                                        "lines": 1,
                                    }
                                },
                            },
                        }
                    )
            elif notice_text and not self._live_notice_text and not (new_n > old_n and old_n > 0):
                # old_n > 0 is guaranteed here (otherwise handled_tail_addition or EL_THINKING_DIV was removed)
                if old_n > 0:
                    anchor_idx = min(old_n - 1, new_n - 1) if new_n > 0 else old_n - 1
                    actions.append(
                        {
                            "action": "add_elements",
                            "params": {
                                "type": "insert_after",
                                "target_element_id": tool_slot_id(anchor_idx),
                                "elements": [build_live_notice_div(notice_text)],
                            },
                        }
                    )
            elif self._live_notice_text and not notice_text:
                delete_ids.append(EL_PANEL_NOTICE)

        if delete_ids:
            actions.append(
                {
                    "action": "delete_elements",
                    "params": {"element_ids": delete_ids},
                }
            )
        return actions

    async def _finalize_panel_after_close_locked(self, *, had_status: bool = False) -> None:
        """Replace live preview/status bar with the complete collapsed panel AFTER ``streaming_mode=False``."""
        if not self.card_id:
            return
        thinking_md, tools_md = self._prepare_panel_sections()
        has_thinking = bool(self.show_thinking and thinking_md)
        has_tools = bool(tools_md)

        if not has_thinking and not has_tools:
            if self._panel_inserted:
                res = await self._delete_element_safe(EL_THINKING_PANEL)
                if res:
                    self._panel_inserted = False
                    self._reset_live_panel_state()
            if not self._status_deleted:
                await self._delete_element_safe(EL_STATUS_PLACEHOLDER)
            return

        final_panel = build_thinking_panel_element(
            thinking_text=thinking_md,
            tools_text=tools_md,
            expanded=False,
            include_thinking=has_thinking,
            include_tools=has_tools,
            lang=self.language,
        )

        if self.panel_streaming_mode == "compact" and not self._panel_inserted:
            actions: list[dict[str, Any]] = []
            if not self._status_deleted:
                actions.append({"action": "delete_elements", "params": {"element_ids": [EL_STATUS_PLACEHOLDER]}})
            actions.append(
                {
                    "action": "add_elements",
                    "params": {
                        "type": "insert_before",
                        "target_element_id": EL_MD_BODY,
                        "elements": [final_panel],
                    },
                }
            )
            res = await self._batch_update_safe(actions)
            if res.ok:
                self._status_deleted = True
                self._panel_inserted = True
                self._panel_has_thinking = has_thinking
                self._panel_has_tools = has_tools
                self._last_sent_thinking = thinking_md if has_thinking else ""
                self._last_sent_tools = tools_md if has_tools else ""
                return
            logger.warning(
                "[feishu_card2] CardKit compact finalize swap failed code=%s msg=%s; falling back to POST",
                getattr(res, "code", None),
                getattr(res, "msg", ""),
            )

        if not self._status_deleted:
            await self._delete_element_safe(EL_STATUS_PLACEHOLDER)

        if not self._panel_inserted:
            res = await self._post_elements_safe(
                target_element_id=EL_MD_BODY,
                elements=[final_panel],
                insert_type="insert_before",
            )
            if res.ok:
                self._panel_inserted = True
        else:
            res = await self._put_element_safe(EL_THINKING_PANEL, final_panel)

        if res.ok:
            self._panel_has_thinking = has_thinking
            self._panel_has_tools = has_tools
            self._last_sent_thinking = thinking_md if has_thinking else ""
            self._last_sent_tools = tools_md if has_tools else ""

        if self._panel_inserted and self.card_id:
            collapse_res = await self._patch_element_safe(EL_THINKING_PANEL, {"expanded": False})
            if not getattr(collapse_res, "ok", False):
                logger.warning(
                    "[feishu_card2] CardKit panel collapse failed code=%s msg=%s",
                    getattr(collapse_res, "code", None),
                    getattr(collapse_res, "msg", ""),
                )

    async def _update_panel_markdown_element(self, element_id: str, prev_content: str, new_content: str) -> Any:
        """Use streaming PUT only for pure prefix appends; PATCH silently on rewrites to prevent typewriter replay jitter."""
        if not prev_content or new_content.startswith(prev_content):
            return await self._put_content_simple(element_id, new_content)
        res = await self._patch_element_safe(element_id, {"content": new_content})
        if res.ok:
            return res
        logger.warning(
            "[feishu_card2] CardKit panel PATCH failed element=%s code=%s msg=%s; falling back to PUT",
            element_id,
            getattr(res, "code", None),
            getattr(res, "msg", ""),
        )
        return await self._put_content_simple(element_id, new_content)

    async def _put_content_with_recovery(self, element_id: str, content: str) -> str:
        """Returns 'ok', 'rollover', or 'fallback'."""
        res = await self._put_content_simple(element_id, content)
        if res.ok:
            return "ok"

        if res.code == ERR_SEQUENCE_CONFLICT:
            self._sequence += 10
            retry = await self._put_content_simple(element_id, content)
            if retry.ok:
                return "ok"

        if res.code == ERR_STREAM_TIMEOUT_CLOSED:
            reopened = await self._patch_settings_safe(
                streaming_mode=True,
                summary=content[:60] or t("stream_summary_continuing", self.language),
            )
            if reopened:
                retry = await self._put_content_simple(element_id, content)
                if retry.ok:
                    return "ok"
            return "rollover"

        if res.code == ERR_BODY_TOO_LARGE:
            return "rollover"

        if res.code in {ERR_CARD_PERMISSION_OR_LIMIT, ERR_CARD_SCHEMA_OR_CONTENT} or not res.ok:
            logger.warning(
                "[feishu_card2] CardKit content update unrecoverable (code=%s msg=%s), falling back to static",
                res.code,
                res.msg,
            )
            return "fallback"

        return "ok"

    async def _put_content_simple(self, element_id: str, content: str) -> Any:
        assert self.card_id is not None
        await self._bucket.acquire()
        seq = self._next_sequence()
        return await self.transport.request_json(
            "PUT",
            "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content",
            paths={"card_id": self.card_id, "element_id": element_id},
            body={"content": content, "sequence": seq, "uuid": str(uuid.uuid4())},
        )

    async def _put_element_safe(self, element_id: str, element: dict[str, Any]) -> Any:
        assert self.card_id is not None
        await self._bucket.acquire()
        seq = self._next_sequence()
        return await self.transport.request_json(
            "PUT",
            "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id",
            paths={"card_id": self.card_id, "element_id": element_id},
            body={
                "element": json.dumps(element, ensure_ascii=False),
                "sequence": seq,
                "uuid": str(uuid.uuid4()),
            },
        )

    async def _patch_element_safe(self, element_id: str, partial_element: dict[str, Any]) -> Any:
        assert self.card_id is not None
        await self._bucket.acquire()
        seq = self._next_sequence()
        return await self.transport.request_json(
            "PATCH",
            "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id",
            paths={"card_id": self.card_id, "element_id": element_id},
            body={
                "partial_element": json.dumps(partial_element, ensure_ascii=False),
                "sequence": seq,
                "uuid": str(uuid.uuid4()),
            },
        )

    async def _batch_update_safe(self, actions: list[dict[str, Any]]) -> Any:
        assert self.card_id is not None
        await self._bucket.acquire()
        seq = self._next_sequence()
        return await self.transport.request_json(
            "POST",
            "/open-apis/cardkit/v1/cards/:card_id/batch_update",
            paths={"card_id": self.card_id},
            body={
                "actions": json.dumps(actions, ensure_ascii=False),
                "sequence": seq,
                "uuid": str(uuid.uuid4()),
            },
        )

    async def _post_elements_safe(
        self,
        *,
        target_element_id: str,
        elements: list[dict[str, Any]],
        insert_type: str = "insert_before",
    ) -> Any:
        assert self.card_id is not None
        await self._bucket.acquire()
        seq = self._next_sequence()
        return await self.transport.request_json(
            "POST",
            "/open-apis/cardkit/v1/cards/:card_id/elements",
            paths={"card_id": self.card_id},
            body={
                "type": insert_type,
                "target_element_id": target_element_id,
                "elements": json.dumps(elements, ensure_ascii=False),
                "sequence": seq,
                "uuid": str(uuid.uuid4()),
            },
        )

    async def _delete_element_safe(self, element_id: str) -> bool:
        if not self.card_id:
            return False
        await self._bucket.acquire()
        seq = self._next_sequence()
        # sequence MUST live in JSON body (putting in URL query fails with ErrCode 9499).
        res = await self.transport.request_json(
            "DELETE",
            "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id",
            paths={"card_id": self.card_id, "element_id": element_id},
            body={"sequence": seq},
        )
        if res.ok and element_id == EL_STATUS_PLACEHOLDER:
            self._status_deleted = True
        return res.ok

    async def _patch_settings_safe(self, *, streaming_mode: bool, summary: str) -> bool:
        if not self.card_id:
            return False
        await self._bucket.acquire()
        seq = self._next_sequence()
        settings_str = build_settings_payload(
            streaming_mode=streaming_mode,
            summary=summary,
            lang=self.language,
        )
        res = await self.transport.request_json(
            "PATCH",
            "/open-apis/cardkit/v1/cards/:card_id/settings",
            paths={"card_id": self.card_id},
            body={"settings": settings_str, "sequence": seq, "uuid": str(uuid.uuid4())},
        )
        if not res.ok:
            logger.warning(
                "[feishu_card2] CardKit settings patch failed code=%s msg=%s",
                res.code,
                res.msg,
            )
        return res.ok

    def _schedule_body_flush(self, delay_s: float) -> None:
        if self._pending_flush_task is not None and not self._pending_flush_task.done():
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return

        async def _delayed() -> None:
            await asyncio.sleep(max(0.01, delay_s))
            await self._flush_body_once()

        self._pending_flush_task = loop.create_task(_delayed())

    def _schedule_panel_flush(self, delay_s: float) -> None:
        if self._pending_panel_task is not None and not self._pending_panel_task.done():
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return

        async def _delayed() -> None:
            await asyncio.sleep(max(0.01, delay_s))
            async with self._card_lock:
                await self._flush_panel_locked()

        self._pending_panel_task = loop.create_task(_delayed())

    def _cancel_body_timer(self) -> None:
        if self._pending_flush_task is not None and not self._pending_flush_task.done():
            self._pending_flush_task.cancel()
        self._pending_flush_task = None

    def _cancel_panel_timer(self) -> None:
        if self._pending_panel_task is not None and not self._pending_panel_task.done():
            self._pending_panel_task.cancel()
        self._pending_panel_task = None

    def _cancel_timers(self) -> None:
        self._cancel_body_timer()
        self._cancel_panel_timer()


class CardStreamManager:
    """Manages active CardStreamSession instances across chats/threads for an adapter."""

    def __init__(self, adapter: Any, registry: Any) -> None:
        self._adapter = adapter
        self._registry = registry
        self._sessions: dict[tuple[str, str], CardStreamSession] = {}
        self._pending_final_cards: dict[tuple[str, str], CardStreamSession] = {}
        self._pending_final_timers: dict[tuple[str, str], asyncio.Task[Any]] = {}

    def _key(self, chat_id: str, thread_id: Optional[str]) -> tuple[str, str]:
        return (chat_id, thread_id or "")

    def _cancel_pending_final_timer(self, key: tuple[str, str]) -> None:
        task = self._pending_final_timers.pop(key, None)
        if task is not None and not task.done():
            task.cancel()

    async def _flush_stale_pending_final(self, key: tuple[str, str]) -> None:
        self._cancel_pending_final_timer(key)
        stale = self._pending_final_cards.pop(key, None)
        if stale is not None and stale.state == StreamState.STREAMING:
            await stale.handle_frame("✅", finalize=True)

    def _schedule_pending_final_fallback(
        self,
        key: tuple[str, str],
        session: CardStreamSession,
        delay_s: float = 10.0,
    ) -> None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return

        async def _timeout_close() -> None:
            try:
                await asyncio.sleep(delay_s)
            except asyncio.CancelledError:
                return
            current = self._pending_final_cards.get(key)
            if current is session:
                self._pending_final_cards.pop(key, None)
                self._pending_final_timers.pop(key, None)
                if session.state == StreamState.STREAMING:
                    await session.handle_frame("✅", finalize=True)

        self._pending_final_timers[key] = loop.create_task(_timeout_close())

    async def handle_stream_frame(
        self,
        text: str,
        *,
        finalize: bool = False,
        chat_id: Optional[str] = None,
        reply_to: Optional[str] = None,
    ) -> bool:
        if not chat_id or self._adapter.transport is None:
            return False

        thread_id = self._adapter.lookup_thread_for_reply(reply_to)
        key = self._key(chat_id, thread_id)
        session = self._sessions.get(key)

        if session is None or session.state == StreamState.CLOSED:
            await self._flush_stale_pending_final(key)
            settings = self._adapter.behavior_settings
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                loop = None

            async def _fallback_send(cid: str, chunk: str, rep: Optional[str], card_json: Optional[str]) -> bool:
                res = await self._adapter.send(
                    cid,
                    chunk,
                    reply_to=rep,
                    metadata={"card_json": card_json, "thread_id": thread_id, "_already_split": True},
                )
                return bool(res.success)

            session = CardStreamSession(
                transport=self._adapter.transport,
                chat_id=chat_id,
                reply_to=reply_to,
                thread_id=thread_id,
                show_thinking=settings.show_thinking,
                show_tool_timeline=settings.show_tool_timeline,
                throttle_ms=settings.throttle_ms,
                thinking_throttle_ms=settings.panel_throttle_ms,
                language=settings.language,
                tool_preview_chars=settings.tool_preview_chars,
                tool_preview_max_params=settings.tool_preview_max_params,
                tool_timeline_max_entries=settings.tool_timeline_max_entries,
                thinking_max_chars=settings.thinking_max_chars,
                panel_streaming_mode=settings.panel_streaming_mode,
                thinking_preview_lines=settings.thinking_preview_lines,
                fallback_send_fn=_fallback_send,
                loop=loop,
            )
            self._sessions[key] = session
            self._registry.register_stream(
                session,
                chat_id=chat_id,
                thread_id=thread_id,
                reply_to=reply_to,
            )

        if session.awaiting_approval_resume and not finalize:
            if not (text or "").strip():
                return True
            session.awaiting_approval_resume = False
            session._clear_approval_notice_if_active()

        if (
            finalize
            and session.state in {StreamState.IDLE, StreamState.CREATING, StreamState.STREAMING}
            and not session.full_text.strip()
        ):
            stripped = (text or "").strip()
            if _is_approval_boundary_text(stripped):
                session.awaiting_approval_resume = True
                session._approval_notice_active = True
                await session.set_status_notice(stripped)
                return True
            if stripped in {"", "✅"} and (
                session.state == StreamState.CREATING
                or session.card_id
                or session.thinking_text.strip()
                or session._tool_entries
            ):
                await session.flush_panel_now()
                if (
                    session.state == StreamState.STREAMING
                    and session.card_id
                    and (session.thinking_text.strip() or session._tool_entries)
                ):
                    self._sessions.pop(key, None)
                    self._registry.unregister_stream(session)
                    self._cancel_pending_final_timer(key)
                    self._pending_final_cards[key] = session
                    self._schedule_pending_final_fallback(key, session)
                    logger.info(
                        "[feishu_card2] Parked stream card (%s) for final-send adoption (chat=%s, thread=%s)",
                        session.card_id,
                        chat_id,
                        thread_id or "",
                    )
                    return True

        ok = await session.handle_frame(text, finalize=finalize)
        if finalize or session.state == StreamState.CLOSED:
            self._sessions.pop(key, None)
            self._registry.unregister_stream(session)
        return ok

    async def interrupt_for_chat(
        self,
        chat_id: str,
        thread_id: Optional[str] = None,
        reason: Optional[str] = None,
    ) -> None:
        key = self._key(chat_id, thread_id)
        self._cancel_pending_final_timer(key)
        pending = self._pending_final_cards.pop(key, None)
        if pending is None and thread_id:
            for k in [k for k in self._pending_final_cards if k[0] == chat_id]:
                self._cancel_pending_final_timer(k)
                pending = self._pending_final_cards.pop(k, None)
                if pending is not None:
                    break
        if pending is not None:
            await pending.interrupt(reason=reason)

        session = self._sessions.pop(key, None)
        if session is None and thread_id:
            for k in [k for k in self._sessions if k[0] == chat_id]:
                session = self._sessions.pop(k, None)
                if session is not None:
                    break
        if session is not None:
            try:
                await session.interrupt(reason=reason)
            finally:
                self._registry.unregister_stream(session)

    def has_active_session(self, chat_id: str, thread_id: Optional[str] = None) -> bool:
        return self._find_active_session(chat_id, thread_id) is not None

    async def clear_approval_waiting_notice(self, chat_id: str, thread_id: Optional[str] = None) -> None:
        targets: list[CardStreamSession] = []
        if thread_id:
            sess = self._sessions.get(self._key(chat_id, thread_id))
            if sess is not None and sess._approval_notice_active:
                targets.append(sess)
        else:
            for (cid, _tid), sess in list(self._sessions.items()):
                if cid == chat_id and sess._approval_notice_active:
                    targets.append(sess)
        for sess in targets:
            sess._approval_notice_active = False
            await sess.clear_status_notice()

    async def adopt_final_send(
        self,
        chat_id: str,
        content: str,
        *,
        thread_id: Optional[str] = None,
    ) -> Optional[str]:
        """Deliver a final ``adapter.send()`` into a parked or approval-suspended Card 1."""
        key = self._key(chat_id, thread_id)
        self._cancel_pending_final_timer(key)
        session = self._pending_final_cards.pop(key, None)
        if session is None:
            candidate = self._sessions.get(key)
            if (
                candidate is not None
                and candidate.awaiting_approval_resume
                and candidate.state in {StreamState.CREATING, StreamState.STREAMING}
            ):
                session = self._sessions.pop(key, None)
                self._registry.unregister_stream(session)
        if session is not None and session.state == StreamState.CREATING:
            await session.flush_panel_now()
        if session is None or session.state != StreamState.STREAMING or not session.card_id:
            return None
        session.awaiting_approval_resume = False
        session._clear_approval_notice_if_active()
        ok = await session.handle_frame(content, finalize=True)
        if ok:
            logger.info(
                "[feishu_card2] Adopted final send into card (%s) (chat=%s, thread=%s)",
                session.card_id,
                chat_id,
                thread_id or "",
            )
            return session.card_message_id or "__adopted__"
        return None

    def _find_active_session(
        self,
        chat_id: str,
        thread_id: Optional[str] = None,
    ) -> Optional[CardStreamSession]:
        """Return the active stream session for the exact ``(chat_id, thread_id)`` scope only."""
        key = self._key(chat_id, thread_id)
        session = self._sessions.get(key)
        if session is not None and session.can_accept_status_notice():
            return session
        return None

    async def update_status_notice(
        self,
        chat_id: str,
        text: str,
        *,
        thread_id: Optional[str] = None,
    ) -> Optional[str]:
        session = self._find_active_session(chat_id, thread_id)
        if session is None:
            return None
        if await session.set_status_notice(text):
            return f"{VIRTUAL_STATUS_MSG_PREFIX}{session.chat_id}|{session.thread_id or ''}"
        return None

    async def update_status_notice_by_virtual_id(self, virtual_id: str, text: str) -> bool:
        if not virtual_id.startswith(VIRTUAL_STATUS_MSG_PREFIX):
            return False
        body = virtual_id[len(VIRTUAL_STATUS_MSG_PREFIX) :]
        chat_id, _, thread_id = body.partition("|")
        session = self._find_active_session(chat_id, thread_id or None)
        if session is None:
            return False
        return await session.set_status_notice(text)

    async def clear_status_notice_by_virtual_id(self, virtual_id: str) -> bool:
        if not virtual_id.startswith(VIRTUAL_STATUS_MSG_PREFIX):
            return False
        body = virtual_id[len(VIRTUAL_STATUS_MSG_PREFIX) :]
        chat_id, _, thread_id = body.partition("|")
        session = self._sessions.get((chat_id, thread_id))
        if session is not None:
            await session.clear_status_notice()
        return True
