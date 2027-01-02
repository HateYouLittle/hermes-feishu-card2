"""CardKit v1 streaming session state machine, throttling, rollover, and fallback."""

from __future__ import annotations

import asyncio
import bisect
import json
import logging
import os
import re
import time
import uuid
from collections import OrderedDict, deque
from enum import Enum
from typing import Any, Awaitable, Callable, Optional

from .card_budget import (
    _active_table_header_at,
    _FENCE_LINE_RE,
    _open_fence_state_at,
    degrade_excess_tables,
    downgrade_invalid_image_refs,
    find_markdown_split_point,
    measure_card_envelope_bytes,
    measure_cardkit_create_bytes,
    prepare_card_markdown,
    sanitize_untrusted_prose,
    split_markdown_for_cards,
)
from .card_builder import (
    EL_FOOTER_NOTE,
    EL_MD_BODY,
    EL_PANEL_DIVIDER,
    EL_PANEL_WRAP,
    EL_PANEL_NOTICE,
    EL_STATUS_PLACEHOLDER,
    EL_STOP_BAR,
    EL_THINKING_DIV,
    _clean_summary_text,
    EL_THINKING_PANEL,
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
    wrap_auto_width_panel,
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
    normalize_card_width_mode,
    normalize_language,
    normalize_panel_streaming_mode,
    normalize_panel_width,
    normalize_panels_position,
)
from .i18n import t
from .transport import FeishuApiResult

logger = logging.getLogger(__name__)

# Known Feishu / CardKit v1 error codes
ERR_STREAM_TIMEOUT_CLOSED = 200850
# 200810: Card is currently processing an interactive callback and temporarily rejects updates.
ERR_CARD_INTERACTING = 200810
ERR_CARD_PERMISSION_OR_LIMIT = ERR_CARD_INTERACTING  # backward-compatible alias
ERR_BODY_TOO_LARGE = 200860
# 300309: Card streaming mode is closed (server auto-closed or streaming_mode not active).
ERR_CARD_STREAMING_CLOSED = 300309
ERR_CARD_SCHEMA_OR_CONTENT = ERR_CARD_STREAMING_CLOSED  # backward-compatible alias
ERR_SEQUENCE_CONFLICT = 300317
# Format/schema rejections where a simplified (no-table, no-mention) card retry is worthwhile.
_SIMPLIFIED_RETRY_CODES = frozenset({230099, 200570, 100290, 11310, 200860})
VIRTUAL_STATUS_MSG_PREFIX = "__feishu_card2_stream_status__:"
VIRTUAL_PROGRESS_MSG_PREFIX = "__feishu_card2_stream_progress__:"
VIRTUAL_INTERIM_MSG_PREFIX = "__feishu_card2_stream_interim__:"
# How long after a stream card finalizes an unflagged Hermes runtime footer send
# (pre-flag cores) may still be captured into that card's ``footer_note`` slot.
RECENT_FOOTER_WINDOW_S = 15.0
_MAX_RECENT_FINAL_CARDS = 256
_MAX_STORED_THINKING_CHARS = 128 * 1024
_MAX_INTERIM_BODY_PARTS = 64
_MAX_INTERIM_BODY_CHARS = 64 * 1024
_MAX_ROLLOVER_DEPTH = 12
_SESSION_IDLE_TTL_S = 30 * 60.0
# A match of the final answer that starts mid-line must be this long to be trusted.
_MIN_MIDLINE_MATCH_CHARS = 16
# Background retries for a failed streaming_mode=False (the card would stay on "generating").
_SETTINGS_CLOSE_RETRY_DELAYS_S = (2.0, 5.0, 15.0, 30.0)
# Pause after a failed panel write (doubling up to the cap) instead of retrying on every delta.
_PANEL_FAILURE_COOLDOWN_S = 2.0
_PANEL_FAILURE_COOLDOWN_MAX_S = 10.0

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
_TRANSIENT_GATEWAY_CODES = frozenset({429, 502, 503, 504, 99991400})
# Explicit rate-limit rejections (request not executed): safe to retry for every method, POST included.
_RATE_LIMIT_CODES = frozenset({429, 99991400})
# Gateway 5xx may have applied the write: only idempotent methods are retried blindly.
_IDEMPOTENT_RETRY_METHODS = frozenset({"PUT", "PATCH", "DELETE"})
# Exact Hermes core approval-boundary placeholder (gateway/stream_consumer.py _DEFAULT_BOUNDARY_PLACEHOLDER).
_APPROVAL_BOUNDARY_PLACEHOLDERS = frozenset({"⏸ 等待审批中..."})
_MAX_TRANSIENT_RETRIES = 2
_MAX_TRANSPORT_EXCEPTION_RETRIES = 2
_TRANSPORT_EXCEPTION_RETRY_BASE_S = 0.4
_TRANSIENT_RETRY_BASE_DELAY_S = 0.25
_PROGRESS_REPEAT_LINE_RE = re.compile(r"^\([×x]\d+\)$")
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
    """Keep the newest UTF-8 tail of ``text`` within ``max_bytes``, preserving code fence balance."""
    if max_bytes <= 0 or not text:
        return ""
    raw = text.encode("utf-8")
    if len(raw) <= max_bytes:
        return text
    prefix_b = prefix.encode("utf-8") if prefix else b""
    if len(prefix_b) >= max_bytes:
        return raw[-max_bytes:].decode("utf-8", errors="ignore")
    avail = max_bytes - len(prefix_b)
    cut_byte = len(raw) - avail
    dropped = raw[:cut_byte].decode("utf-8", errors="ignore")
    open_fence = _open_fence_state_at(dropped)
    if open_fence is not None:
        marker, lang = open_fence
        reopen = f"…\n{marker}{lang}\n"
        reopen_b = reopen.encode("utf-8")
        if len(reopen_b) < max_bytes:
            avail2 = max_bytes - len(reopen_b)
            cut_byte2 = len(raw) - avail2
            dropped2 = raw[:cut_byte2].decode("utf-8", errors="ignore")
            tail2 = raw[cut_byte2:].decode("utf-8", errors="ignore").lstrip("\n")
            open_fence2 = _open_fence_state_at(dropped2)
            if open_fence2 is not None:
                marker2, lang2 = open_fence2
                reopen2 = f"…\n{marker2}{lang2}\n"
                if _utf8_bytes(reopen2) < max_bytes:
                    avail3 = max_bytes - _utf8_bytes(reopen2)
                    tail3 = raw[-avail3:].decode("utf-8", errors="ignore").lstrip("\n")
                    candidate = f"{reopen2}{tail3}"
                    still_open = _open_fence_state_at(candidate)
                    if still_open is not None:
                        close_s = f"\n{still_open[0]}"
                        close_b = _utf8_bytes(close_s)
                        if _utf8_bytes(reopen2) + close_b < max_bytes:
                            avail4 = max_bytes - _utf8_bytes(reopen2) - close_b
                            tail4 = raw[-avail4:].decode("utf-8", errors="ignore").lstrip("\n").rstrip()
                            return f"{reopen2}{tail4}{close_s}"
                    return candidate
            else:
                return f"…\n{tail2}" if tail2 else "…"
    tail = raw[cut_byte:].decode("utf-8", errors="ignore")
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
    split_idx = len(text) - avail
    open_fence = _open_fence_state_at(text[:split_idx])
    if open_fence is not None:
        marker, lang = open_fence
        reopen = f"…\n{marker}{lang}\n"
        if len(reopen) < max_chars:
            avail2 = max_chars - len(reopen)
            split_idx2 = len(text) - avail2
            open_fence2 = _open_fence_state_at(text[:split_idx2])
            if open_fence2 is not None:
                marker2, lang2 = open_fence2
                reopen2 = f"…\n{marker2}{lang2}\n"
                if len(reopen2) < max_chars:
                    avail3 = max_chars - len(reopen2)
                    tail3 = text[-avail3:].lstrip("\n")
                    candidate = f"{reopen2}{tail3}"
                    still_open = _open_fence_state_at(candidate)
                    if still_open is not None:
                        close_s = f"\n{still_open[0]}"
                        if len(reopen2) + len(close_s) < max_chars:
                            avail4 = max_chars - len(reopen2) - len(close_s)
                            tail4 = text[-avail4:].lstrip("\n").rstrip()
                            return f"{reopen2}{tail4}{close_s}"
                    return candidate
            else:
                tail2 = text[split_idx2:].lstrip("\n")
                return f"…\n{tail2}" if tail2 else "…"
    tail = text[split_idx:]
    if tail.startswith("\n"):
        tail = tail.lstrip("\n")
        return f"…\n{tail}" if tail else "…"
    return f"… {tail}"


def _tool_status_icon(status: str) -> str:
    if status == "done":
        return "✅"
    if status == "error":
        return "❌"
    if status == "background":
        return "🔄"
    if status == "settled":
        # Reconciled at a phase boundary / finalize without a confirming post_tool_call hook:
        # neither confirmed success nor failure.
        return "⚪"
    return "⏳"


def _format_tool_entry_line(entry: dict[str, str], *, preview_override: Optional[str] = None) -> str:
    icon = _tool_status_icon(entry.get("status", "running"))
    tool = entry.get("tool", "tool")
    preview = entry.get("preview", "") if preview_override is None else preview_override
    if preview:
        return f"- {icon} `{tool}` — `{preview}`"
    return f"- {icon} `{tool}`"


def _flatten_thinking_preview(text: str, *, max_chars: int = 240) -> str:
    """Flatten reasoning text into a single line tail-capped for ``plain_text`` preview boxes."""
    if not text or max_chars <= 0:
        return ""
    window_chars = max_chars * 4 + 64
    source = text
    if len(source) > window_chars:
        trimmed = source.rstrip()
        source = trimmed[-window_chars:] if len(trimmed) > window_chars else trimmed
    flat = " ".join(source.split())
    if not flat:
        return ""
    if len(flat) <= max_chars and len(text) <= window_chars:
        return flat
    if len(flat) <= max_chars:
        # We sliced a large input whose trailing whitespace-collapsed tail fits; still add ellipsis if earlier text existed.
        if len(flat) <= max_chars - 2:
            return f"… {flat}"
        return f"… {flat[-(max_chars - 2):].lstrip()}"
    if max_chars <= 2:
        return flat[-max_chars:]
    avail = max(1, max_chars - 2)
    tail = flat[-avail:].lstrip()
    return f"… {tail}" if tail else "…"


def _format_tool_slot_line(entry: dict[str, str], *, max_chars: int = 96) -> str:
    """Format one single-line tool entry for live fixed-window ``div`` slots."""
    icon = _tool_status_icon(entry.get("status", "running"))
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
    icon = _tool_status_icon(entry.get("status", "running"))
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


def _align_final_with_stream(streamed: str, final: str, committed: int) -> Optional[str]:
    """Rebase ``final`` onto the cumulative ``streamed`` text, keeping its first ``committed`` chars.

    After a tool round the authoritative final is only the last model response (stripped), while
    the stream also holds earlier narration and the host's ``\n\n`` break. Finds where ``final``
    starts inside ``streamed`` and returns ``streamed[:start] + final``, or ``None`` when no start
    leaves the already-committed prefix unchanged.
    """
    body = final.strip()
    if len(body) < 8:
        return None
    probe = body[:16]
    best: tuple[int, int] = (0, -1)  # (common length, start)
    start = streamed.find(probe)
    while start >= 0:
        if start < committed and start + len(body) > committed:
            common = len(os.path.commonprefix((streamed[start : start + len(body)], body)))
            head = streamed[:start].rstrip(" \t")
            at_line_start = not head or head.endswith("\n")
            min_common = 8 if at_line_start else _MIN_MIDLINE_MATCH_CHARS
            if common >= min_common and start + common >= committed:
                best = max(best, (common, start))
        start = streamed.find(probe, start + 1)
    return streamed[: best[1]] + body if best[1] >= 0 else None


def _visible_prefix_len(shown: str, remaining: str) -> int:
    """How many leading chars of ``remaining`` the card already shows at the end of ``shown``.

    Both are raw (chip-free) markdown. ``shown`` may carry earlier narration that the
    authoritative final no longer has, so the match may start at any line of ``shown``.
    """
    lead = len(remaining) - len(remaining.lstrip())
    body = remaining[lead:]
    visible = shown.rstrip()
    if not body or not visible:
        return 0
    candidates = [visible]
    # The host and the splitter append a closing fence to an unfinished code block.
    head, _, last_line = visible.rpartition("\n")
    if last_line.strip() in {"```", "~~~"}:
        candidates.append(head.rstrip())
    for text in candidates:
        # Line starts, plus mid-line places where a response was appended without a break.
        line_starts = {0} | {m.end() for m in re.finditer("\n", text)}
        starts = set(line_starts)
        if len(body) >= _MIN_MIDLINE_MATCH_CHARS:
            probe = body[:_MIN_MIDLINE_MATCH_CHARS]
            found = text.find(probe)
            while found >= 0:
                starts.add(found)
                found = text.find(probe, found + 1)
        for start in sorted(starts):  # earliest first: the longest overlap wins
            chunk = text[start:].lstrip()
            if not chunk:
                continue
            # A short match in the middle of the card is likely coincidence; resend then.
            if start in line_starts:
                ok_len = start == 0 or len(chunk) >= 8 or chunk == body.rstrip()
            else:
                ok_len = len(chunk) >= _MIN_MIDLINE_MATCH_CHARS
            if ok_len and body.startswith(chunk):
                return lead + len(chunk)
    return 0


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


def _format_stats_duration(seconds: float) -> str:
    """Compact elapsed duration for the footer stats line: ``2m43s`` / ``1h2m3s`` / ``59s``."""
    total_seconds = max(0, round(seconds))
    minutes, remaining_seconds = divmod(total_seconds, 60)
    hours, remaining_minutes = divmod(minutes, 60)
    if hours:
        return f"{hours}h{remaining_minutes}m{remaining_seconds}s"
    if minutes:
        return f"{minutes}m{remaining_seconds}s"
    return f"{remaining_seconds}s"


def _is_progress_overlay_block(
    block: str,
    *,
    allow_bare_code_blocks: bool = False,
) -> bool:
    lines = [ln.strip() for ln in block.splitlines() if ln.strip()]
    if not lines:
        return False
    in_fence = False
    saw_tool_header = False
    saw_code_block = False
    just_closed_fence = False
    for ln in lines:
        if ln.startswith("```"):
            if not in_fence:
                if not saw_tool_header:
                    # Consecutive Hermes terminal progress blocks omit the emoji header
                    # and always emit bare ````` fences without a language tag.
                    if not (allow_bare_code_blocks and ln == "```"):
                        return False
                in_fence = True
                just_closed_fence = False
            else:
                in_fence = False
                saw_code_block = True
                just_closed_fence = True
            continue
        if in_fence:
            continue
        if just_closed_fence and _PROGRESS_REPEAT_LINE_RE.match(ln):
            just_closed_fence = False
            continue
        just_closed_fence = False
        if _TOOL_PROGRESS_LINE_RE.match(ln):
            saw_tool_header = True
            continue
        return False
    return (saw_tool_header or (allow_bare_code_blocks and saw_code_block)) and not in_fence


def _current_session_key() -> str:
    """``HERMES_SESSION_KEY`` bound to the running turn's task context, or ``""`` outside a turn.

    Uses the public ``gateway.session_context.get_session_env`` (Catalog Rule 9). Once a turn
    binds session vars, core's ``clear_session_vars`` sets the ContextVar to ``""`` (not ``_UNSET``),
    so ``get_session_env`` returns ``""`` after core clears the turn rather than reading a stale
    process-wide ``os.environ`` mirror. Only a context that never bound session vars can fall back
    to ``os.environ`` (legacy CLI single-turn processes, never written by the gateway runner).
    """
    try:
        from gateway.session_context import get_session_env
    except ImportError:  # older cores without public session context helper: no ownership checks
        return ""
    try:
        return str(get_session_env("HERMES_SESSION_KEY", "") or "").strip()
    except Exception:  # noqa: BLE001 - ownership is best-effort; never fail a frame over it
        return ""


# Strict open_id shape for completion-notify mentions (prevents attribute/markup injection; no spaces/quotes).
_SAFE_NOTIFY_OPEN_ID_RE = re.compile(r"ou_[A-Za-z0-9_-]{1,128}")
_CARD2_PLATFORM_NAME = "feishu_card2"


def _safe_notify_open_id(candidate: Any) -> Optional[str]:
    cid = str(candidate or "").strip()
    return cid if _SAFE_NOTIFY_OPEN_ID_RE.fullmatch(cid) else None


_UNSET_SENTINEL = object()


def _read_session_var(name: str) -> tuple[Optional[bool], str]:
    """Read a core session var via the ONLY published API (``get_session_env``, Catalog Rule 9).

    Returns ``(present, value)``:
      * ``present=True`` — context carries a value (possibly ``""`` for cleared/ambiguous), or a
        known published-only residual: when this context NEVER bound/reset the variable AND the
        process environment exported it, core's documented fallback yields the exported string
        (cannot be distinguished through the published API alone; Hermes core currently
        publishes only ``get_session_env`` — tracked for upstream publication of a bound-only
        reader; such an exported mirror also acts like a bound turn, see resolver notes).
      * ``present=False`` — no bound value in this context (and nothing mirrored in the process
        environment): a private sentinel default avoids reading ``os.environ`` here.
      * ``present=None`` — reading raised (NOT ImportError, which returns ``False`` as an old
        core): callers must distinguish this from absence so a failed actor read FAILS CLOSED
        instead of falling into legacy index/USER_ID attribution. Never imports unpublished symbols.
    """
    try:
        from gateway.session_context import get_session_env
    except ImportError:
        return False, ""
    try:
        raw = get_session_env(name, _UNSET_SENTINEL)
    except Exception:  # noqa: BLE001 - distinguish read error from absence (fail-closed)
        return None, ""
    if raw is _UNSET_SENTINEL:
        return False, ""
    return True, ("" if raw is None else str(raw))


def _bound_card2_context_state() -> Optional[bool]:
    """True when THIS context binds a ``feishu_card2`` turn; False when a foreign platform is
    bound (never attribute cross-platform); None when unbound or unreadable (see
    ``_read_session_var`` for the published-API residual on exported environments)."""
    present, platform = _read_session_var("HERMES_SESSION_PLATFORM")
    if not present:  # False (absent) or None (read error): treat as unbound here
        return None
    platform = platform.strip().lower()
    if not platform:
        return None
    return platform == _CARD2_PLATFORM_NAME


def _resolve_card2_session_initiator(adapter: Any, reply_to: Optional[str]) -> Optional[str]:
    """Resolve the running turn's requester for BOTH ``completion_notify`` @ and group Stop
    ownership (published core API only — ``gateway.session_context.get_session_env``; no core
    edits, no unpublished imports).

    Sessions created without a usable ``reply_to`` (DM/non-reply turns, card-id reply anchors)
    previously left ``initiator_id=None`` (no @). Attribution rules:

    * Foreign platform bound -> ``None`` (never attribute/mention across platforms).
    * Nothing bound here (or cleared context) -> explicit ``reply_to`` lookup only (post-gating
      adapter sender index; core binds ``reply_to`` to the inbound event's message id).
    * Bound card2 turn with a bound actor variable -> the core's authoritative
      ``HERMES_SESSION_ACTOR_ID`` wins (explicit ``actor_id`` or ``user_id`` default; updated for
      drained follow-ups). Core clears it to ``""`` when another sender's steer/redirect joins
      the running turn (forced BEFORE any env fallback) -> empty/invalid yields ``None``
      (ambiguous: no @ AND no single-owner Stop lockout; never guesses from stale ``USER_ID`` or
      old message indexes).
    * Published-API residual: if a variable was NEVER bound/reset here AND the process exported
      ``HERMES_SESSION_*``, core's fallback acts like a bound turn (also overriding explicit
      ``reply_to`` attribution) — tracked for upstream publication of a bound-only reader.
    * Older core where the actor var is absent/unbound (sentinel) -> bound
      ``HERMES_SESSION_MESSAGE_ID`` via the sender index, else bound ``HERMES_SESSION_USER_ID``
      (both strictly validated).
    """
    try:
        lookup = getattr(adapter, "lookup_sender_for_message", None)

        def _from_index(mid: Optional[str]) -> Optional[str]:
            if not callable(lookup):
                return None
            m = str(mid or "").strip()
            return _safe_notify_open_id(lookup(m)) if m else None

        state = _bound_card2_context_state()
        if state is False:
            return None
        explicit = _from_index(reply_to)
        if state is not True:
            return explicit
        actor_present, actor = _read_session_var("HERMES_SESSION_ACTOR_ID")
        if actor_present is None:
            # Read error (vs absent): FAIL CLOSED (no attribution / no Stop-owner lockout).
            return None
        if actor_present:
            actor = actor.strip()
            return _safe_notify_open_id(actor) if actor else None
        mid_present, bound_mid = _read_session_var("HERMES_SESSION_MESSAGE_ID")
        if mid_present:
            hit = _from_index(bound_mid)
            if hit:
                return hit
        uid_present, bound_uid = _read_session_var("HERMES_SESSION_USER_ID")
        return _safe_notify_open_id(bound_uid) if uid_present else None
    except Exception:  # noqa: BLE001 - best-effort attribution; never fail frame handling
        return None


def _bound_card2_turn_initiator(adapter: Any) -> Optional[str]:
    """Backward-compatible wrapper: bound-context initiator resolution (no explicit reply_to)."""
    return _resolve_card2_session_initiator(adapter, None)


def _owner_session_key(session: Any) -> str:
    return str(getattr(session, "_owner_session_key", "") or "")


def _owned_by_other(session: Any, caller_key: str) -> bool:
    """True when ``session`` belongs to a Hermes session other than ``caller_key``.

    Sessions opened without a bound key (older cores, unbound callers) have no owner and keep the
    route-key behaviour; an owned session never matches an unbound (``""``) caller.
    """
    owner = _owner_session_key(session)
    return bool(owner) and owner != caller_key


def _final_send_belongs_to(session: Any, reply_to: str | None, caller_key: str) -> bool:
    """Whether a final ``adapter.send()`` may be adopted into ``session``'s card.

    Checks a known caller's session ownership before anchor equality: in a topic group every
    user shares the thread root anchor (``thread_reply_anchor=True``), so matching ``om_root``
    must never let one user finish another user's card. Internal/subagent wakes open and send
    their final with ``reply_to=None``, and core clears ``HERMES_SESSION_KEY`` before
    ``adapter.send()`` runs — that anchorless pair with ``caller_key == ""`` is their final send.
    """
    card_anchor = str(getattr(session, "reply_to", "") or "").strip()
    send_anchor = str(reply_to or "").strip()
    if caller_key and _owned_by_other(session, caller_key):
        return False
    if card_anchor and send_anchor:
        return card_anchor == send_anchor
    if not card_anchor and not send_anchor:
        return True
    # Only one side carries an anchor: a bound caller already passed the ownership check above
    # (owner matches or card is unowned), while an unbound caller may not bridge mismatched anchors.
    return bool(caller_key) or (not send_anchor and not _owner_session_key(session))


def _is_approval_boundary_text(text: str) -> bool:
    """Detect the exact legacy Hermes core approval-boundary placeholder so Card 1 stays open.

    Current core skips the boundary frame (``NATIVE_STREAM_KEEP_OPEN_ON_APPROVAL``); only an exact
    placeholder match is honoured so real answers that merely mention approvals are never swallowed.
    """
    return (text or "").strip() in _APPROVAL_BOUNDARY_PLACEHOLDERS


def _is_streaming_mode_closed_error(res: Any) -> bool:
    """Return True when CardKit reports the card's streaming mode was closed server-side."""
    if getattr(res, "code", None) == ERR_STREAM_TIMEOUT_CLOSED:
        return True
    msg = str(getattr(res, "msg", "") or "").lower()
    return "streaming mode is closed" in msg


def _strip_tool_progress_overlay(
    text: str,
    *,
    allow_bare_code_blocks: bool = False,
) -> str:
    """Suppress temporary Gateway tool-progress overlay lines already tracked in thinking_panel."""
    if not text or not text.strip():
        return text
    if _is_progress_overlay_block(text, allow_bare_code_blocks=allow_bare_code_blocks):
        return ""
    sep = "\n\n---\n"
    if sep in text:
        head, tail = text.rsplit(sep, 1)
        if _is_progress_overlay_block(tail, allow_bare_code_blocks=allow_bare_code_blocks):
            return head
    return text


_FENCE_OPEN_RE = re.compile(r"^(`{3,}|~{3,})(.*)$")
_PROTECTED_SPAN_RE = re.compile(
    r"(`+)(?:(?!\1).){0,2000}?\1|!?\[[^\]\n]{0,512}\]\([^)\n]{0,1024}\)|<at\b[^>]{0,256}>[\s\S]{0,256}?</at>",
    re.IGNORECASE,
)
_AT_MENTION_RE = re.compile(r"(^|(?<=[\s\*_~|,.!?;:，。！？、；：（(【《\"'“”‘’\u4e00-\u9fff\u3400-\u4dbf]))@([^\s@<>`]{2,64})")
_AT_BOUNDARY_CHARS = set("，。！？、；：,.!?;:（(【《）)】]》>\"'“”‘’*_~|/\\-—–…")
_OU_ID_RE = re.compile(r"ou_[A-Za-z0-9]{1,64}")
_AT_TAG_STRIP_RE = re.compile(r"<at\b[^>]*>([\s\S]*?)</at>", re.IGNORECASE)
# Plugin-generated tool chips only (strict shape); model-emitted tags are escaped during prose sanitization.
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x08\x0b-\x1f\x7f-\x9f]")
_PLUGIN_CHIP_ROW_RE = re.compile(r"[^\S\n]*(?:<text_tag[^>]*>[^<\n]*</text_tag>[^\n]*)+\n?")


def _after_open_fence_close(text: str, pos: int, state: Optional[tuple[str, str]] = None) -> int:
    """Given ``text[:pos]`` sits inside an open code fence, return the offset right after that fence
    closes (next line start), or ``len(text)`` when the fence stays unclosed."""
    st = state if state is not None else _open_fence_state_at(text[:pos])
    if st is None:
        return pos
    marker = st[0]
    off = pos
    # Advance to the end of the current line first (we may sit mid-line inside the fence).
    nl = text.find("\n", off)
    if nl < 0:
        return len(text)
    off = nl + 1
    for m in re.finditer(r"[^\n]*(?:\n|$)", text[off:]):
        line = m.group(0)
        fm = _FENCE_LINE_RE.match(line)
        if fm:
            _indent, mm, info = fm.groups()
            if mm and mm[0] == marker[0] and len(mm) >= len(marker) and not info.strip():
                return off + len(line)
        off += len(line)
    return len(text)


def _rewrite_mentions_in_plain(seg: str, resolver: Callable[[str], Optional[str]], budget: list[int]) -> str:
    def _repl(m: "re.Match[str]") -> str:
        if budget[0] <= 0:
            return m.group(0)
        lead, run = m.group(1) or "", m.group(2)
        # Only accept the whole run or a prefix ending right before a boundary punctuation char,
        # so "@CoCo2.0" is never split into "@CoCo" + "2.0".
        cuts = [idx for idx, ch in enumerate(run) if ch in _AT_BOUNDARY_CHARS and idx >= 2]
        candidates = [run] + [run[:idx] for idx in reversed(cuts)]
        for name in candidates[:8]:
            if budget[0] <= 0:
                return m.group(0)
            budget[0] -= 1
            try:
                oid = resolver(name)
            except Exception:  # noqa: BLE001 - rendering must never fail on lookup errors
                oid = None
            if oid and _OU_ID_RE.fullmatch(str(oid)):
                return f"{lead}<at id={oid}></at>{run[len(name):]}"
        return m.group(0)

    return _AT_MENTION_RE.sub(_repl, seg)


def rewrite_at_mentions(text: str, resolver: Optional[Callable[[str], Optional[str]]]) -> str:
    """Rewrite ``@DisplayName`` in card markdown into Card 2.0 ``<at id=ou_...></at>`` tags.

    Safety: skips fenced code blocks (including an unclosed fence during streaming), inline code
    spans of any backtick length, Markdown links/images, and existing ``<at>...</at>`` spans;
    ignores emails/handles; only rewrites names ``resolver`` maps to a valid ``ou_`` id.
    """
    if not text or "@" not in text or not callable(resolver):
        return text
    budget = [256]
    out_lines: list[str] = []
    in_fence = False
    fence_char = ""
    fence_len = 0
    for line in text.split("\n"):
        stripped = line.lstrip()
        m_fence = _FENCE_OPEN_RE.match(stripped)
        if in_fence:
            out_lines.append(line)
            if m_fence and m_fence.group(1)[0] == fence_char and len(m_fence.group(1)) >= fence_len and not m_fence.group(2).strip():
                in_fence = False
            continue
        if m_fence and not (m_fence.group(1)[0] == "`" and "`" in m_fence.group(2)):
            in_fence = True
            fence_char = m_fence.group(1)[0]
            fence_len = len(m_fence.group(1))
            out_lines.append(line)
            continue
        # Within a non-code line, rewrite only the gaps outside inline code, links/images, and
        # existing <at>...</at> spans.
        rebuilt: list[str] = []
        pos = 0
        for m in _PROTECTED_SPAN_RE.finditer(line):
            rebuilt.append(_rewrite_mentions_in_plain(line[pos:m.start()], resolver, budget))
            rebuilt.append(m.group(0))
            pos = m.end()
        rebuilt.append(_rewrite_mentions_in_plain(line[pos:], resolver, budget))
        out_lines.append("".join(rebuilt))
    return "\n".join(out_lines)


def _short_summary(text: Any, limit: int = 60) -> str:
    """Clean markdown/tags (up to 400 chars, so leading 47-char ``<at id=ou_...></at>`` pairs survive) then clip."""
    return _clean_summary_text(str(text or "")[:400])[:limit]


def _make_throttled_mention_resolver(
    snapshot_factory: Optional[Callable[[Optional[str]], Callable[[str], Optional[str]]]],
    *,
    chat_id: Optional[str] = None,
    refresh_s: float = 1.0,
) -> Optional[Callable[[str], Optional[str]]]:
    """Wrap ``adapter.mention_snapshot`` (chat-scoped) so probes within ``refresh_s`` reuse one O(1) table.

    Always passes an explicit ``chat_id`` to the snapshot factory (missing ``chat_id`` or
    DM/``ou_`` targets return no resolver) so outbound rewriting never falls back to a
    process-wide table.
    """
    if not callable(snapshot_factory):
        return None
    cid = str(chat_id or "").strip()
    if not cid or cid.startswith("ou_"):
        return None
    state: dict[str, Any] = {"at": 0.0, "fn": None}

    def _lookup(name: str) -> Optional[str]:
        now = time.monotonic()
        if state["fn"] is None or (now - state["at"]) >= refresh_s:
            state["fn"] = snapshot_factory(cid)
            state["at"] = now
        return state["fn"](name)

    return _lookup


_ZH_STRONG_END = "。！？…"
_ZH_WEAK_END = "；："
_ASCII_SENT_END = ".!?;:"
_ASCII_STRONG_END = ".!?"
# Only asymmetric closers (safe to swallow after a terminator). Symmetric/opener-capable
# characters ('*', '"', '`') must NOT be swallowed: they may open emphasis/quotes in the next clause.
_SENT_CLOSERS = "”’）)]」』》"
_ABBREV_WORDS = frozenset({
    "dr", "mr", "mrs", "ms", "prof", "st", "sr", "jr", "vs", "etc", "no", "fig", "approx", "inc", "ltd",
})
_DOTTED_CHAIN_RE = re.compile(r"(?:[A-Za-z]\.){2,}$")
_TRAILING_TOKEN_RE = re.compile(r"([A-Za-z0-9.]+\.)$")
_STRONG_RUN_CHARS = _ZH_STRONG_END + _ASCII_STRONG_END


def _is_ascii_cont(ch: str) -> bool:
    # Restrict "continuation after ASCII terminator" to ASCII alnum/symbol chars only: a CJK char
    # right after an English period (e.g. 'OK.然后…') ends the sentence, unlike 'v1.' + '2'.
    return ("a" <= ch <= "z") or ("A" <= ch <= "Z") or ("0" <= ch <= "9") or ch in "._-:/"


def _is_abbreviation_at(prefix: str, dot_index: int) -> bool:
    """True when the ASCII '.' at ``prefix[dot_index]`` closes an abbreviation or dotted initial
    chain (``U.S.``, ``e.g.``, ``i.e.``, ``Dr.``) rather than a sentence."""
    m = _TRAILING_TOKEN_RE.search(prefix[max(0, dot_index - 24) : dot_index + 1])
    if not m:
        return False
    tok = m.group(1)
    if _DOTTED_CHAIN_RE.search(tok):
        return True
    return tok[:-1].lower() in _ABBREV_WORDS


def _ends_with_sentence_end(head: str, next_char: str = "") -> bool:
    """True when ``head`` (rstripped) ends at a sentence boundary (allowing trailing closers).

    ``next_char`` guards ASCII terminators: ``v1.`` followed immediately by ``2`` (version / word
    continuation) is NOT a boundary; abbreviations (``e.g.``) are not boundaries either.
    """
    def _strip_tail_closers(s: str) -> str:
        s = s.rstrip()
        while s and s[-1] in _SENT_CLOSERS:
            s = s[:-1]
        return s

    t = _strip_tail_closers(head)
    if not t:
        return False
    if t[-1] in _ZH_WEAK_END:
        return True
    if t[-1] in _ASCII_SENT_END:
        if t[-1] == "." and _is_abbreviation_at(t, len(t) - 1):
            return False
        return not (next_char and _is_ascii_cont(next_char))
    if t[-1] in _ZH_STRONG_END:
        # CJK strong enders (incl. repeated runs like '！！' / '……') close the sentence here;
        # ASCII .!? tails were already handled by the _ASCII_SENT_END branch above.
        return True
    return False


class _LineSnapIndex:
    """Per-line precomputed scan data for :func:`_snap_mid_sentence` (built lazily, once per line).

    Computes protected inline spans (code/links) from the **line start** (so an offset landing
    inside a code span is known to be inside it) and suffix pointers for strong/weak terminators
    outside protected spans. Turns K tool offsets on a long line from O(K·L) re-scans into
    O(L) once + O(log n) lookups (keeps the gateway event loop responsive on long single-line output).
    """

    def __init__(self, text: str, line_start: int, content_end: int) -> None:
        self.line_start = line_start
        self.content_end = content_end
        self.spans = [(m.start(), m.end()) for m in _PROTECTED_SPAN_RE.finditer(text, line_start, content_end)]
        strong_positions: list[int] = []
        strong_ends: list[int] = []
        weak_positions: list[int] = []
        weak_ends: list[int] = []
        si = 0
        i = line_start
        while i < content_end:
            while si < len(self.spans) and self.spans[si][1] <= i:
                si += 1
            if si < len(self.spans) and self.spans[si][0] <= i < self.spans[si][1]:
                i = self.spans[si][1]
                continue
            ch = text[i]
            is_term, is_strong = _terminator_at(text, i, ch, content_end)
            if is_term and is_strong:
                strong_positions.append(i)
                strong_ends.append(_after_terminator(text, i, content_end, sweep_strong=True))
            elif is_term:
                weak_positions.append(i)
                weak_ends.append(_after_terminator(text, i, content_end, sweep_strong=False))
            i += 1
        self._strong_positions, self._strong_ends = strong_positions, strong_ends
        self._weak_positions, self._weak_ends = weak_positions, weak_ends

    def span_end_containing(self, pos: int) -> Optional[int]:
        for start, end in self.spans:
            if start > pos:
                break
            if start <= pos < end:
                return end
        return None

    def span_end_strictly_inside(self, pos: int) -> Optional[int]:
        """Span end when ``pos`` sits strictly inside a span (``start < pos < end``); at ``start``
        the offset still precedes the span, so boundary offsets there stay untouched."""
        for start, end in self.spans:
            if start >= pos:
                break
            if start < pos < end:
                return end
        return None

    def snap_from(self, pos: int) -> int:
        start = self.span_end_containing(pos) or pos
        k = bisect.bisect_left(self._strong_positions, start)
        if k < len(self._strong_positions):
            return self._strong_ends[k]
        k = bisect.bisect_left(self._weak_positions, start)
        if k < len(self._weak_positions):
            return self._weak_ends[k]
        return self.content_end


def _after_terminator(text: str, i: int, content_end: int, *, sweep_strong: bool) -> int:
    j = i + 1
    if sweep_strong:
        while j < content_end and text[j] in _STRONG_RUN_CHARS:
            if text[j] == "." and _is_abbreviation_at(text, j):
                break
            j += 1
    while j < content_end and text[j] in _SENT_CLOSERS:
        j += 1
    return j


def _terminator_at(text: str, i: int, ch: str, content_end: int) -> tuple[bool, bool]:
    """Return ``(is_terminator, is_strong)`` for ``text[i]``."""
    if ch in _ZH_STRONG_END:
        return True, True
    if ch in _ZH_WEAK_END:
        return True, False
    if ch not in _ASCII_SENT_END:
        return False, False
    if ch == "." and _is_abbreviation_at(text, i):
        return False, False
    if i + 1 < content_end and _is_ascii_cont(text[i + 1]):
        return False, False
    return True, ch in _ASCII_STRONG_END


def _snap_mid_sentence(
    text: str,
    pos: int,
    *,
    line_cache: Optional[dict[tuple[int, int], _LineSnapIndex]] = None,
) -> int:
    """Move a mid-sentence tool offset past the sentence/line it landed inside.

    Offsets already on a boundary (before any prose, right after a newline, or immediately after
    a completed sentence) stay untouched. Within the current line, scanning skips protected
    inline spans (code/links; an offset inside a span moves to the span's end first),
    abbreviations and ASCII continuations, and prefers a strong sentence end (。.！？…) over weak
    punctuation (：；); repeated terminators are consumed as a unit, followed only by asymmetric
    closers. With no terminator, snap to line end (before CR). Pass ``line_cache`` to reuse
    per-line scan indexes across tool offsets in one render.
    """
    n = len(text)
    if pos <= 0 or pos >= n or text[pos - 1] == "\n":
        return pos
    on_boundary = _ends_with_sentence_end(text[:pos], text[pos])
    line_start = text.rfind("\n", 0, pos) + 1
    # Only positions near span-opening tokens (including one starting right at pos, so the +4
    # lookahead covers a leading backtick/bracket/<at) can sit inside a protected span; identical
    # fast-path rule for cached and uncached calls keeps both modes consistent.
    window = text[line_start : min(n, pos + 4)]
    maybe_in_span = ("`" in window) or ("[" in window) or ("<at" in window)
    if on_boundary and not maybe_in_span:
        return pos
    line_end = text.find("\n", pos)
    line_end = n if line_end == -1 else line_end
    content_end = line_end
    while content_end > line_start and text[content_end - 1] == "\r":
        content_end -= 1
    if content_end <= pos:
        # Never step an offset backwards (e.g. inside consecutive '\r' before '\n').
        return max(pos, content_end)
    key = (line_start, content_end)
    if line_cache is not None and key in line_cache:
        idx = line_cache[key]
    else:
        idx = _LineSnapIndex(text, line_start, content_end)
        if line_cache is not None:
            line_cache[key] = idx
    if on_boundary:
        if idx.span_end_strictly_inside(pos) is None:
            return pos
    return idx.snap_from(pos)


def _format_tool_chips(entries: list[dict[str, Any]], *, max_chips: int = 8) -> str:
    """Render tool entries as a compact row of Card 2.0 text_tag chips.

    Consecutive identical tool names in the same state are collapsed into ``Name xN`` (matching
    the live narration style); running calls render as an orange ``⚡`` pill and settled calls as
    a neutral ``⚙️`` pill (Kitty's ``tool_pill`` convention), so in-flight work is visible at a
    glance. Overflow beyond ``max_chips`` is summarized as a trailing ``+N`` chip.
    """
    groups: list[tuple[str, bool, int]] = []
    for e in entries or ():
        raw = str((e or {}).get("tool") or "")
        # Strip angle brackets and all control/line-separator chars so names cannot break tags.
        cleaned = re.sub(r"[\x00-\x1f\x7f-\x9f\u2028\u2029\u200b-\u200f\u202a-\u202e\u2066-\u2069<>]", "", raw)
        cleaned = cleaned.replace("&", "&amp;")
        name = cleaned.strip()[:32].strip() or "tool"
        running = str((e or {}).get("status") or "") == "running"
        if groups and groups[-1][0] == name and groups[-1][1] == running:
            groups[-1] = (name, running, groups[-1][2] + 1)
        else:
            groups.append((name, running, 1))
    if not groups:
        return ""
    shown = groups[:max_chips]
    hidden_groups = groups[max_chips:]
    hidden = sum(n for _, _, n in hidden_groups)
    chips: list[str] = []
    for nm, running, n in shown:
        badge = f" x{n}" if n > 1 else ""
        if running:
            chips.append(f"<text_tag color='orange'>⚡ {nm}{badge}</text_tag>")
        else:
            chips.append(f"<text_tag color='neutral'>⚙️ {nm}{badge}</text_tag>")
    if hidden:
        if any(r for _, r, _ in hidden_groups):
            chips.append(f"<text_tag color='orange'>⚡ +{hidden}</text_tag>")
        else:
            chips.append(f"<text_tag color='neutral'>+{hidden}</text_tag>")
    return " ".join(chips)

def _is_active_state_session(session: Any) -> bool:
    return getattr(session, "state", None) in {
        StreamState.IDLE,
        StreamState.CREATING,
        StreamState.STREAMING,
    }


class CardStreamSession:
    """Manages one logical streaming reply (spanning 1+ CardKit cards on rollover)."""

    # Panel write backoff state.
    _panel_retry_at: float = 0.0
    _panel_failure_streak: int = 0
    _cardkit_failures: int = 0

    def __init__(
        self,
        *,
        transport: Any,
        chat_id: str,
        reply_to: Optional[str] = None,
        thread_id: Optional[str] = None,
        show_thinking: bool = True,
        show_tool_timeline: bool = True,
        footer_stats: bool = True,
        show_stop_button: bool = False,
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
        panels_position: str = "top",
        panel_width: str = "full",
        card_width_mode: str = "fill",
        thinking_preview_lines: int = DEFAULT_THINKING_PREVIEW_LINES,
        fallback_send_fn: Optional[Callable[[str, str, Optional[str], Optional[str]], Awaitable[bool]]] = None,
        on_card_created: Optional[Callable[[str, Optional[str]], None]] = None,
        initiator_id: Optional[str] = None,
        loop: Optional[asyncio.AbstractEventLoop] = None,
        completion_notify: bool = False,
        completion_notify_min_seconds: int = 0,
        mention_resolver: Optional[Callable[[str], Optional[str]]] = None,
        inline_tool_chips: bool = False,
        tool_settle_grace_s: float = 1.0,
    ) -> None:
        self.inline_tool_chips = bool(inline_tool_chips)
        # Grace window before reconciling pre-narration running tool entries (lets in-flight
        # post_tool_call hooks land first). Internal tunable (not a manifest setting).
        self.tool_settle_grace_s = max(0.0, float(tool_settle_grace_s))
        self.mention_resolver = mention_resolver
        self.transport = transport
        self.chat_id = chat_id
        self.reply_to = reply_to
        self.thread_id = thread_id
        self.initiator_id = (initiator_id or "").strip() or None
        self.completion_notify = bool(completion_notify)
        self.completion_notify_min_seconds = max(0, int(completion_notify_min_seconds or 0))
        self.show_thinking = show_thinking
        self.show_tool_timeline = show_tool_timeline
        self.footer_stats = bool(footer_stats)
        self.show_stop_button = bool(show_stop_button)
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
        self.panels_position = normalize_panels_position(panels_position)
        self._panels_enabled = self.panels_position != "off"
        self.panel_width = normalize_panel_width(panel_width)
        self.card_width_mode = normalize_card_width_mode(card_width_mode)
        self.thinking_preview_lines = max(1, min(6, int(thinking_preview_lines)))
        self._fallback_send_fn = fallback_send_fn
        self._on_card_created = on_card_created
        self.loop = loop

        self.state: StreamState = StreamState.IDLE
        self.card_id: Optional[str] = None
        self.card_message_id: Optional[str] = None
        self._card_lock = asyncio.Lock()
        self._footer_capture_lock = asyncio.Lock()
        self._bg_tasks: set[asyncio.Task[Any]] = set()
        self._bucket = AsyncTokenBucket(rate=qps_limit, capacity=max(1.0, qps_limit))
        self._sequence: int = 0
        self._streaming_closed_by_server: bool = False

        self.full_text: str = ""
        self.segment_start_offset: int = 0
        self._carry_prefix: str = ""
        self._last_sent_body: str = ""
        self._last_committed_raw_len: int = 0
        # Chip-free markdown behind ``_last_sent_body``: what the active card really shows.
        self._last_committed_raw: str = ""
        self._last_put_failed_code: Optional[int] = None
        self._used_fallback_static: bool = False

        self.thinking_text: str = ""
        self._thinking_trimmed_chars: int = 0
        self._tool_entries: list[dict[str, str]] = []
        self._archived_non_subagent_tools: int = 0
        self._archived_all_tools: int = 0
        self._active_tools: dict[str, list[int]] = {}
        self._active_tool_ids: dict[str, list[int]] = {}
        self._reconcile_tasks: set[asyncio.Task[Any]] = set()
        # Identity-keyed bookkeeping (survives rollover compaction that remaps list indices).
        self._live_entry_ids: set[int] = set()
        # Pre-narration tool entries still awaiting reconcile (keyed by id(entry); coalesced).
        self._reconcile_targets: dict[int, dict[str, Any]] = {}
        # Settled-without-post entries awaiting a possible late post upgrade (bounded).
        self._unconfirmed_by_id: OrderedDict[str, list[dict[str, Any]]] = OrderedDict()
        self._unconfirmed_by_name: dict[str, deque[dict[str, Any]]] = {}
        # call_ids that already received a post_tool_call -> their settled entry (idempotent replays).
        # Known limitation: if a provider reuses the SAME call ID for repeated calls of the SAME
        # tool, an old call's replay may still match the active ID entry (generations cannot be
        # told apart without core-side unique IDs).
        self._posted_ids: OrderedDict[str, Optional[dict[str, Any]]] = OrderedDict()
        # call_ids of entries archived on earlier rollover cards (bounded): late posts for them
        # must not append ghost chips on continuation cards.
        self._archived_tool_ids: OrderedDict[str, None] = OrderedDict()
        self._active_subagents: dict[str, int] = {}
        self._had_background_subagent: bool = False
        self._seen_terminal_tool: bool = False
        self._final_answer_installed: bool = False
        self._status_notice: str = ""
        # Gateway busy-ack folded into the grey footer slot when panels are hidden (transient;
        # cleared on finalize/cleanup before final stats write).
        self._hidden_panel_notice: str = ""
        self._hidden_panel_footer_used: bool = False
        # Completed unstreamed assistant commentary (core `_interim_send` prose) is buffered
        # here in order and composed ahead of the live native-stream tail on every non-final
        # `md_body` write; `finalize=True` clears it and installs the authoritative answer.
        self._interim_body_parts: list[str] = []
        self._interim_tool_marks: list[int] = []
        # Parallel to _tool_entries: len(full_text) when each tool was recorded.
        self._tool_offsets: list[int] = []
        self._stream_tail_text: str = ""
        self._footer_note: str = ""
        # Whether the grey footer element currently EXISTS on the active card (independent of
        # content: a blank overwrite after a failed DELETE leaves the element present but empty,
        # so subsequent writes must PATCH instead of POSTing a duplicate element_id).
        self._footer_element_present: bool = False
        # Footer stats (grey one-line turn summary, HFC/HLS style): computed at finalize
        # from the session's own clock and tool timeline; ``_gateway_footer`` holds the
        # Hermes runtime footer line whenever one is routed into the slot.
        self._created_at: float = time.monotonic()
        self._last_activity_at: float = self._created_at
        self._stats_elapsed: str = ""
        self._stats_tools: str = ""
        self._gateway_footer: str = ""
        # Set when an unflagged runtime footer send has been captured into this card,
        # so a repeat send inside the capture window falls through to a normal send.
        self._unflagged_footer_captured: bool = False

        self._status_deleted: bool = False
        self._panel_inserted: bool = False
        self._stop_bar_present: bool = False
        self._live_header_title: str = ""
        self._live_thinking_preview: str = ""
        self._live_has_thinking: bool = False
        self._live_has_divider: bool = False
        self._live_tool_lines: list[str] = []
        self._live_notice_text: str = ""
        self._last_sent_compact_status: str = ""
        self._last_body_flush_at: float = 0.0
        self._rate_limit_until: float = 0.0
        self._last_panel_flush_at: float = 0.0
        self._pending_flush_task: Optional[asyncio.Task[Any]] = None
        self._pending_panel_task: Optional[asyncio.Task[Any]] = None
        self._interrupted: bool = False
        self._part_index: int = 1
        self.awaiting_approval_resume: bool = False
        self._approval_notice_active: bool = False
        # Open approval/clarify prompts (hook driven; stream frames never clear them) and whether
        # the card closed while one was open, leaving the completion notice still owed.
        self._approval_prompt_open: bool = False
        self._clarify_in_flight: bool = False
        self._completion_notify_deferred: bool = False

    def _next_sequence(self) -> int:
        self._sequence += 1
        return self._sequence

    def _current_raw_segment(self) -> str:
        tail = self.full_text[self.segment_start_offset :]
        if self._carry_prefix:
            tail = f"{self._carry_prefix}{tail}"
        # Interim commentary and inline tool chips are render-layer additions: this returns ONLY
        # chip-free text (interim paragraphs composed for display but still no chip rows), so
        # rollover splits and ``segment_start_offset`` stay in clean stream/prose coordinates.
        # Inline tool chips render on continuation cards too (filtered to this segment's tools).
        if self._interim_body_parts and self.segment_start_offset == 0 and not getattr(
            self, "_final_answer_installed", False
        ):
            composed = self._compose_interim_body(tail, with_chips=False)
            stripped_tail = (tail or "").strip()
            if stripped_tail and composed.endswith(f"\n\n{stripped_tail}"):
                prefix_len = len(composed) - len(stripped_tail)
            elif not stripped_tail:
                prefix_len = len(composed)
            elif composed != stripped_tail:
                prefix_len = len(composed)
            else:
                prefix_len = 0
            self._last_composed_raw_seg = composed
            self._last_composed_interim_prefix_len = prefix_len
            return composed
        self._last_composed_raw_seg = ""
        self._last_composed_interim_prefix_len = 0
        return tail

    @staticmethod
    def _strip_control_chars(text: str) -> str:
        return _CONTROL_CHARS_RE.sub("", text or "")

    def _render_prose(self, text: str, *, escape_tags: bool = True) -> str:
        cleaned = self._strip_control_chars(text)
        # Mentions are neutralized during untrusted-prose sanitization; only resolver-validated
        # ``@Name`` rewrites inject mention tags afterwards (never model-forged markup).
        cleaned = sanitize_untrusted_prose(cleaned, allow_mentions=False)
        prepared = prepare_card_markdown(cleaned, allow_mentions=False, escape_tags=escape_tags)
        return rewrite_at_mentions(prepared, self.mention_resolver)

    def _render_body(self, raw: str) -> str:
        """Single choke point for outbound body markdown (chip-free prose).

        Used by byte-budget probes, split sizing and pure-prose writes. Chips are composed by
        :meth:`_render_with_chips` as separate trusted segments (no placeholder tokens).
        """
        return self._render_prose(raw, escape_tags=True)

    def _render_body_static(self, raw: str) -> str:
        """Static-fallback variant (escape_tags=True). Chips never pass through as trusted markup."""
        return self._render_prose(raw, escape_tags=True)

    def _chips_active(self) -> bool:
        return bool(
            self.inline_tool_chips
            and self._tool_entries
            and not getattr(self, "_final_answer_installed", False)
        )

    def _chips_budget_reserve(self) -> int:
        """Extra byte budget reserved for render-layer chip rows so chip-free splits stay under cap."""
        if not self._chips_active():
            return 0
        base = self.segment_start_offset
        visible = sum(
            1
            for idx in range(len(self._tool_entries))
            if (self._tool_offsets[idx] if idx < len(self._tool_offsets) else base) >= base
        )
        return min(1536, 48 + 64 * min(visible, 12))

    def _render_with_chips(
        self,
        seg_raw: str,
        *,
        stream_base: Optional[int] = None,
        compose_interim: bool = True,
    ) -> str:
        """Render a chip-free segment (as returned by :meth:`_current_raw_segment` or its head slice)
        with trusted chip rows composed as independent segments."""
        if not self._chips_active():
            return self._render_body(seg_raw)
        segs = self._display_segments(seg_raw, stream_base=stream_base, compose_interim=compose_interim)
        return self._render_segments(segs)

    def _render_head_with_chips(self, head_raw: str) -> str:
        """Render the slice that stays on a card being rolled over, closing any open fence."""
        fence = _open_fence_state_at(head_raw)
        if fence is not None:
            head_raw = f"{head_raw.rstrip()}\n{fence[0]}"
        return self._render_with_chips(head_raw, compose_interim=False)

    def _render_segments(self, segments: list[tuple[str, str]], *, escape_tags: bool = True) -> str:
        out: list[tuple[str, str]] = []
        for kind, text in segments:
            if kind == "chips":
                if text:
                    out.append(("chips", text))
                continue
            rendered = self._render_prose(text, escape_tags=escape_tags)
            if rendered.strip():
                out.append(("prose", rendered.strip()))
        merged = ""
        prev_kind: Optional[str] = None
        for kind, text in out:
            if merged:
                merged += "\n\n" if (prev_kind == "prose" and kind == "prose") else "\n"
            merged += text
            prev_kind = kind
        # Each segment was capped on its own; the table limit is per card.
        return degrade_excess_tables(merged)

    def _display_segments(
        self,
        seg_raw: str,
        *,
        stream_base: Optional[int] = None,
        compose_interim: bool = True,
    ) -> list[tuple[str, str]]:
        """Build ``[("prose"|"chips", text)]`` for a chip-free segment.

        A carry prefix (fence/table continuation added by rollover) stays in one segment with the
        text it opens, and chips are never placed inside it; tool offsets are stream offsets
        relative to ``stream_base``.
        """
        base = self.segment_start_offset if stream_base is None else stream_base
        carry = self._carry_prefix if stream_base is None else ""
        segs: list[tuple[str, str]] = []
        if carry and seg_raw.startswith(carry):
            # Rendering the carry on its own would close its fence and leave the code unfenced.
            return self._splice_chips_segments(
                seg_raw, base=base - len(carry), exclude_offsets_before=base, carry_len=len(carry)
            )
        if compose_interim and self._interim_body_parts and base == 0:
            # Interim narration mode: marks record how many tool entries ran before each paragraph;
            # remaining tool entries splice into the raw stream tail by offset.
            marks = self._interim_tool_marks
            kept: list[tuple[str, int]] = []
            # Dedup only against the live stream tail (seg_raw already embeds the interim parts).
            tail_plain = self._strip_control_chars(self.full_text[base:]).strip()
            for idx, p in enumerate(self._interim_body_parts):
                clean_p = sanitize_untrusted_prose(p, allow_mentions=False)
                if clean_p.strip() and clean_p.strip() != tail_plain:
                    mark = marks[idx] if idx < len(marks) else len(self._tool_entries)
                    kept.append((clean_p, mark))
            prev = 0
            total = len(self._tool_entries)
            for text, mark in kept:
                end = max(prev, min(mark, total))
                chips = _format_tool_chips(self._tool_entries[prev:end])
                if chips:
                    segs.append(("chips", chips))
                segs.append(("prose", text))
                prev = end
            segs.extend(
                self._splice_chips_segments(
                    self.full_text[base:],
                    base=base,
                    min_entry_index=prev if kept else 0,
                )
            )
            return segs
        segs.extend(self._splice_chips_segments(seg_raw, base=base))
        return segs

    def _splice_chips_segments(
        self,
        stream_slice: str,
        *,
        base: int,
        min_entry_index: int = 0,
        exclude_offsets_before: Optional[int] = None,
        carry_len: int = 0,
    ) -> list[tuple[str, str]]:
        """Interleave chip segments into a raw stream slice (chip-free).

        Never snaps backwards across already-rendered prose; advances past newlines at the offset;
        defers a bucket that lands inside an open code fence to just past that fence's close
        (or to the end of the slice while unclosed) so chips never inject into code blocks.
        """
        n = len(stream_slice)
        buckets: dict[int, list[dict[str, Any]]] = {}
        last_pos = 0
        line_cache: dict[tuple[int, int], _LineSnapIndex] = {}
        for idx in range(min_entry_index, len(self._tool_entries)):
            entry = self._tool_entries[idx]
            raw_off = self._tool_offsets[idx] if idx < len(self._tool_offsets) else base + n
            if base > 0 and raw_off < base:
                # Tool ran on an earlier (already rolled-over) card; don't repeat its chip here.
                continue
            if exclude_offsets_before is not None and raw_off < exclude_offsets_before:
                continue
            pos = max(0, min(raw_off - base, n))
            if pos <= carry_len:
                pos = 0  # ran before this card's text: go above the reopened fence/table header
            pos = _snap_mid_sentence(stream_slice, pos, line_cache=line_cache)
            while pos < n and stream_slice[pos] == "\n":
                pos += 1
            if _open_fence_state_at(stream_slice[:pos]) is not None:
                pos = _after_open_fence_close(stream_slice, pos)
            # Chronology invariant (entries arrive in execution order): snapping must never
            # place an earlier-started tool after a later-started tool's position; co-locate
            # instead (they merge into one chip row in execution order).
            pos = max(pos, last_pos)
            last_pos = pos
            buckets.setdefault(pos, []).append(entry)
        segs: list[tuple[str, str]] = []
        cursor = 0
        pending: list[dict[str, Any]] = []
        for pos in sorted(buckets):
            pos = max(pos, cursor)
            chunk = stream_slice[cursor:pos]
            if chunk.strip():
                if pending:
                    chips = _format_tool_chips(pending)
                    if chips:
                        segs.append(("chips", chips))
                    pending = []
                segs.append(("prose", chunk))
            # No prose between this bucket and the previous one -> merge into the same chip row.
            pending.extend(buckets[pos])
            cursor = pos
        closed_fence: Optional[tuple[str, str]] = None
        if pending:
            chips = _format_tool_chips(pending)
            if chips:
                # Chips deferred to the end of an unclosed code block go after a closing fence.
                fence = _open_fence_state_at(stream_slice[:cursor])
                if fence is not None and segs and segs[-1][0] == "prose":
                    segs[-1] = ("prose", f"{segs[-1][1].rstrip()}\n{fence[0]}")
                    closed_fence = fence
                segs.append(("chips", chips))
        if stream_slice[cursor:].strip():
            tail = stream_slice[cursor:]
            if closed_fence is not None:
                tail = f"{closed_fence[0]}{closed_fence[1]}\n{tail.lstrip(chr(10))}"
            segs.append(("prose", tail))
        return segs

    def _format_hidden_tools_line(self, count: int) -> str:
        if count == 1:
            return t("panel_tools_hidden_one", self.language)
        return t("panel_tools_hidden", self.language, count=count)

    def _touch_activity(self) -> None:
        self._last_activity_at = time.monotonic()

    def _reset_live_panel_state(self) -> None:
        self._live_header_title = ""
        self._live_thinking_preview = ""
        self._live_has_thinking = False
        self._live_has_divider = False
        self._live_tool_lines = []
        self._live_notice_text = ""
        self._last_sent_compact_status = ""
        self._panel_retry_at = 0.0
        self._panel_failure_streak = 0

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
        if not self._panels_enabled:
            return False
        has_thinking = bool(self.show_thinking and self.thinking_text.strip())
        has_tools = bool(self.show_tool_timeline and self._tool_entries)
        has_notice = bool(self._status_notice.strip())
        return has_thinking or has_tools or has_notice

    def _wrap_panel(self, panel: dict[str, Any]) -> dict[str, Any]:
        """Wrap a panel for top-level insertion (``panel_width=auto``); PUT replaces stay unwrapped."""
        return wrap_auto_width_panel(panel) if self.panel_width == "auto" else panel

    def _panel_outer_id(self) -> str:
        """Top-level element_id of the inserted panel (wrapper when ``panel_width=auto``)."""
        return EL_PANEL_WRAP if self.panel_width == "auto" else EL_THINKING_PANEL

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
            elif settled_count := sum(1 for e in self._tool_entries if e.get("status") == "settled"):
                # Reconciled entries were NOT confirmed by post_tool_call — never claim ✅ completed.
                confirmed = sum(1 for e in self._tool_entries if e.get("status") == "done")
                base = t(
                    "compact_bar_tools_settled",
                    self.language,
                    confirmed=confirmed,
                    settled=settled_count,
                    total=total,
                )
            elif total == 1:
                base = t("compact_bar_tools_done_one", self.language)
            else:
                base = t("compact_bar_tools_done", self.language, total=total)

            if self.show_thinking and self.thinking_text.strip():
                base = t(
                    "compact_bar_with_thinking",
                    self.language,
                    base=base,
                    chars=self._thinking_trimmed_chars + len(self.thinking_text.strip()),
                )
        elif self.show_thinking and self.thinking_text.strip():
            base = t(
                "compact_bar_thinking",
                self.language,
                chars=self._thinking_trimmed_chars + len(self.thinking_text.strip()),
            )

        notice = " ".join(self._status_notice.split())
        if notice and base:
            return f"{notice} · {base}"
        if notice:
            return notice
        return base

    def _render_tools_markdown_budgeted(self, byte_budget: Optional[int] = None) -> str:
        notice = prepare_card_markdown(
            self._status_notice.strip(), max_tables=0, allow_mentions=False, escape_tags=True
        ).strip()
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

        visible_lines = [
            prepare_card_markdown(_format_tool_entry_line(entry), max_tables=0, allow_mentions=False, escape_tags=True)
            for entry in visible_entries
        ]
        initial_lines = ([self._format_hidden_tools_line(pre_hidden)] if pre_hidden > 0 else []) + visible_lines
        if byte_budget is None:
            return "\n".join(initial_lines + ([notice] if notice else []))

        if notice:
            notice = _clip_head_utf8(notice, byte_budget)
            notice_bytes = _utf8_bytes(notice)
            if notice_bytes >= byte_budget:
                return notice
            entries_budget = max(0, byte_budget - (notice_bytes + 1))
        else:
            entries_budget = byte_budget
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
            clipped_line = _clip_tool_entry_line_utf8(visible_entries[-1], single_budget) if single_budget > 0 else ""
            out = ([marker] if marker and single_budget > 0 else []) + ([clipped_line] if clipped_line else [])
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

    def _prepare_panel_sections(self, *, budget_override: Optional[int] = None) -> tuple[str, str]:
        """Apply char cap + Markdown sanitization (0 tables in panel) + combined UTF-8 byte budget."""
        if not self._panels_enabled:
            return "", ""
        raw_thinking = self.thinking_text.strip() if self.show_thinking else ""
        if raw_thinking:
            thinking_capped = _apply_thinking_cap(raw_thinking, self.thinking_max_chars)
            # Sanitize fences and degrade tables inside thinking_md (max_tables=0) so thinking
            # never eats into Feishu's card-wide 5-table limit (ErrCode 11310).
            thinking_capped = prepare_card_markdown(
                thinking_capped, max_tables=0, allow_mentions=False, escape_tags=True
            ).strip()
        else:
            thinking_capped = ""
        tools_unbounded = prepare_card_markdown(
            self._render_tools_markdown_budgeted(None), max_tables=0, allow_mentions=False, escape_tags=True
        ).strip()

        t_bytes = _utf8_bytes(thinking_capped)
        w_bytes = _utf8_bytes(tools_unbounded)
        budget = max(256, int(budget_override)) if budget_override is not None else self.panel_max_bytes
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
        return (
            self._panels_enabled
            and self.state in {StreamState.IDLE, StreamState.CREATING, StreamState.STREAMING}
            and (self.show_tool_timeline or self.show_thinking)
        )

    async def set_status_notice(self, text: str) -> bool:
        if not self.can_accept_status_notice():
            return False
        # Gateway heartbeats arrive here during long tools: they prove the turn is alive.
        self._touch_activity()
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

    async def fold_busy_ack_notice(self, text: str) -> bool:
        """Fold a Gateway busy-ack into this card instead of emitting a standalone message.

        Panel-visible sessions keep the existing panel status notice. Hidden-panel (both
        thinking/timeline off, or ``panels_position="off"``) sessions fold the notice into the
        transient grey footer slot (opening the card from IDLE if needed); returns False (caller
        sends normally) only when no card can be obtained/updated.
        """
        normalized = (text or "").strip()
        if not normalized:
            return False
        if self.state in {StreamState.CLOSED, StreamState.FALLBACK_STATIC} or getattr(self, "_interrupted", False):
            return False
        if self.can_accept_status_notice():
            return await self.set_status_notice(normalized)
        self._touch_activity()
        async with self._card_lock:
            if self.state in {StreamState.CLOSED, StreamState.FALLBACK_STATIC} or getattr(self, "_interrupted", False):
                return False
            if not self.card_id:
                if self.state != StreamState.IDLE:
                    return False
                if not await self._create_initial_card():
                    # Match _maybe_open_for_tools(): never wedge the session in CREATING
                    # (interrupted/closed sessions keep their state).
                    if not getattr(self, "_interrupted", False) and self.state == StreamState.CREATING:
                        self.state = StreamState.IDLE
                    return False
                if getattr(self, "_interrupted", False):
                    # interrupt() landed mid-create (card already sent; interrupt() closes it once
                    # we release the lock). Never write a transient grey ack onto it.
                    return False
            prev = self._hidden_panel_notice
            opened_here = prev == "" and not self._hidden_panel_footer_used and not self.full_text.strip()
            self._hidden_panel_notice = normalized
            # Mark attempted fold before writing (kept even on failure: CardKit failure may be partial).
            self._hidden_panel_footer_used = True
            ok = await self._write_footer_note_locked()
            if not ok:
                self._hidden_panel_notice = prev
                if opened_here:
                    # Card may have been opened just to carry this ack while caller falls back
                    # to a real message (nothing is lost); surface for observability.
                    logger.warning(
                        "[feishu_card2] footer fold write failed on newly opened card=%s; "
                        "caller falls back to standalone message",
                        self.card_id,
                    )
            return ok

    async def _clear_hidden_panel_notice_locked(self) -> bool:
        """Explicit virtual-id cleanup for a hidden-panel fold: drop the transient ack and
        refresh (or delete) the grey element. Returns True only when confirmed cleaned.

        ``_hidden_panel_footer_used`` is cleared only once cleanup is confirmed: if both DELETE
        and the blank overwrite fail, keeping it True lets a later finalize / interrupt /
        rollover (even with ``footer_stats=False``) or a repeated virtual-id delete retry,
        instead of leaving a stale busy-ack on a settled card.
        """
        had = bool(self._hidden_panel_notice) or self._hidden_panel_footer_used
        if not had:
            return False
        self._hidden_panel_notice = ""
        if self._combined_footer_note():
            cleaned = await self._write_footer_note_locked()
        else:
            cleaned = await self._clear_grey_footer_locked()
        if cleaned:
            self._hidden_panel_footer_used = False
        return cleaned

    async def _clear_grey_footer_locked(self) -> bool:
        """Delete the grey footer element; if DELETE fails, overwrite once to blank grey content
        (WARNING-logged) so no stale busy-ack stays visible. Returns True when confirmed cleared."""
        if not self.card_id:
            return False
        if not self._footer_note:
            return True
        deleted = await self._delete_element_safe(EL_FOOTER_NOTE)
        if deleted:
            self._footer_note = ""
            self._footer_element_present = False
            return True
        logger.warning(
            "[feishu_card2] CardKit footer_note delete failed card=%s; attempting blank overwrite",
            self.card_id,
        )
        res = await self._patch_element_safe(EL_FOOTER_NOTE, {"content": " "})
        if getattr(res, "ok", False):
            # Element is still present on the card (blank); keep presence True so later writes PATCH.
            self._footer_note = ""
            return True
        logger.warning(
            "[feishu_card2] CardKit footer_note blank overwrite failed card=%s code=%s msg=%s",
            self.card_id, getattr(res, "code", None), getattr(res, "msg", ""),
        )
        return False

    async def _clear_hidden_notice_and_finalize_footer_locked(self, *, compute_stats: bool) -> None:
        """Drop the transient hidden-panel busy-ack and leave only the final footer (if any).
        Deletes (or blanks) the grey element when nothing else remains so no stale ack lingers;
        cleanup failures preserve the hidden-ack flags so later virtual-id clears can retry."""
        prev_notice = self._hidden_panel_notice
        used = self._hidden_panel_footer_used
        self._hidden_panel_notice = ""
        self._hidden_panel_footer_used = False
        if not (compute_stats or used):
            return
        cleaned_ok = True
        try:
            if compute_stats:
                self._stats_elapsed, self._stats_tools = self._format_footer_stats()
            if self._combined_footer_note():
                cleaned_ok = await self._write_footer_note_locked()
                if not cleaned_ok:
                    logger.warning(
                        "[feishu_card2] CardKit footer_note final write failed card=%s",
                        self.card_id,
                    )
            elif self._footer_note:
                cleaned_ok = await self._clear_grey_footer_locked()
        except Exception as exc:  # noqa: BLE001 - footer cleanup must never break finalization
            cleaned_ok = False
            logger.warning("[feishu_card2] footer finalize cleanup failed (card=%s): %s", self.card_id, exc)
        if not cleaned_ok and used:
            # Keep only the used flag (never resurrect the transient notice text into later footers)
            # so a subsequent virtual-id clear can still retry removing the grey element.
            self._hidden_panel_footer_used = True

    def _count_footer_tools(self) -> int:
        """Count distinct tool invocations across rollovers without double-counting ``delegate_task`` + ``🤖 role``."""
        non_subagent = self._archived_non_subagent_tools + sum(
            1 for e in self._tool_entries if not str(e.get("tool") or "").startswith("🤖 ")
        )
        if non_subagent > 0:
            return non_subagent
        return self._archived_all_tools + len(self._tool_entries)

    def _format_footer_stats(self) -> tuple[str, str]:
        """Local turn stats for the grey footer line: ``(elapsed, tools)`` segments.

        Mirrors the HFC footer design: elapsed since the session started (``2m43s``)
        and the tool count (``Tools #2``). Sub-second turns show no elapsed segment —
        a "0s" line is noise, not information — and the whole footer collapses when
        there is nothing to show.
        """
        elapsed = max(0.0, time.monotonic() - self._created_at)
        elapsed_text = _format_stats_duration(elapsed) if elapsed >= 1.0 else ""
        tools = self._count_footer_tools()
        tools_text = t("footer_stats_tools", self.language, count=tools) if tools else ""
        return elapsed_text, tools_text

    def _combined_footer_note(self) -> str:
        """Merge the gateway runtime footer line with the local stats into one grey line.

        The gateway line's ``latency`` field already covers elapsed time, so when a
        gateway footer is present only its line plus the tools segment survive; without
        one, the local elapsed and tools segments stand alone. Empty parts never join.
        """
        if self._gateway_footer:
            parts = [self._gateway_footer, self._stats_tools]
        else:
            parts = [self._stats_elapsed, self._stats_tools]
        badge = self._background_badge_text()
        if badge:
            parts.append(badge)
        merged = " · ".join(part for part in parts if part)
        hidden = (self._hidden_panel_notice or "").strip()
        if hidden:
            # Multi-paragraph fold (busy-ack + optional 💡 tip): render on its own line(s) below
            # the stats line (still inside the grey wrapper).
            notice_blocks = [" ".join(b.split()) for b in hidden.split("\n\n") if b.strip()]
            merged = "\n\n".join(([merged] if merged else []) + notice_blocks)
        # Footer is wrapped in <font color='grey'>…</font>; untrusted gateway/model text must
        # never close that tag or inject mentions/pills.
        return prepare_card_markdown(merged, max_tables=0, allow_mentions=False, escape_tags=True)

    def _background_badge_text(self) -> str:
        """Background subagent segment for the ``footer_stats`` line (empty on normal turns)."""
        if not self.footer_stats:
            return ""
        running = len(self._active_subagents)
        if running > 0:
            return t("subagent_badge_running", self.language, count=running)
        if self._had_background_subagent:
            return t("subagent_badge_done", self.language)
        return ""

    def _panel_post_kwargs(self) -> dict[str, str]:
        """Keyword args (target_element_id, insert_type) for inserting panel via POST /elements."""
        if getattr(self, "panels_position", "top") == "bottom":
            if getattr(self, "_footer_note", ""):
                return {"target_element_id": EL_FOOTER_NOTE, "insert_type": "insert_before"}
            return {"target_element_id": EL_MD_BODY, "insert_type": "insert_after"}
        return {"target_element_id": EL_MD_BODY, "insert_type": "insert_before"}

    def _panel_add_params(self, elements: list[dict[str, Any]]) -> dict[str, Any]:
        """CardKit batch add_elements params placing the panel at the configured position."""
        kw = self._panel_post_kwargs()
        return {
            "type": kw["insert_type"],
            "target_element_id": kw["target_element_id"],
            "elements": elements,
        }

    def _insert_panel_into_elements(self, elements: list[dict[str, Any]], panel: dict[str, Any]) -> None:
        """Insert panel into a rebuilt card element list at top, or above footer/stop bar at bottom."""
        if getattr(self, "panels_position", "top") == "bottom":
            insert_at = len(elements)
            for idx, el in enumerate(elements):
                if isinstance(el, dict) and el.get("element_id") in (EL_FOOTER_NOTE, EL_STOP_BAR):
                    insert_at = idx
                    break
            elements.insert(insert_at, panel)
        else:
            elements.insert(0, panel)

    async def _write_footer_note_locked(self) -> bool:
        """Insert or patch the grey ``footer_note`` element with the combined text.

        Caller must hold ``self._card_lock``.
        """
        combined = self._combined_footer_note()
        if not combined or not self.card_id:
            return False
        if combined == self._footer_note:
            return True
        safe_combined = re.sub(r"<(?=\d)", "≤", combined)
        content = f"<font color='grey'>{safe_combined}</font>"
        if self._footer_element_present:
            res = await self._patch_element_safe(EL_FOOTER_NOTE, {"content": content})
        else:
            res = await self._post_elements_safe(
                target_element_id=(
                    self._panel_outer_id()
                    if (getattr(self, "panels_position", "top") == "bottom" and self._panel_inserted)
                    else EL_MD_BODY
                ),
                elements=[{"tag": "markdown", "element_id": EL_FOOTER_NOTE, "content": content}],
                insert_type="insert_after",
            )
        if not res.ok:
            logger.warning(
                "[feishu_card2] CardKit footer_note write failed card=%s code=%s msg=%s",
                self.card_id,
                res.code,
                res.msg,
            )
            return False
        self._footer_note = combined
        self._footer_element_present = True
        return True

    async def set_footer_note(self, text: str) -> bool:
        """Attach/replace the grey ``footer_note`` markdown element on the current card.

        Per the CardKit protocol the slot is inserted on demand via ``POST /elements``
        and updated in place afterwards; the write stays valid after ``streaming_mode``
        is closed (e.g. attaching the Hermes runtime footer right after adoption).
        The incoming text is treated as the gateway runtime footer line and merged
        with the local stats segments when those were computed at finalize.
        """
        normalized = (text or "").strip()
        if not normalized or not self.card_id:
            return False
        async with self._card_lock:
            prev_gateway = self._gateway_footer
            self._gateway_footer = normalized
            if self._combined_footer_note() == self._footer_note:
                return True
            ok = await self._write_footer_note_locked()
            if not ok:
                self._gateway_footer = prev_gateway
            return ok

    def _build_card_budget_probe(
        self,
        markdown_segment: str,
        *,
        precomputed_panel: Optional[dict[str, Any]] = None,
        use_precomputed_panel: bool = False,
    ) -> dict[str, Any]:
        card = build_streaming_card(
            title=t("stream_reply_cont_title", self.language, part=self._part_index) if self._part_index > 1 else None,
            body_text=markdown_segment,
            summary_text=_short_summary(markdown_segment) if markdown_segment else t("stream_summary_generating", self.language),
            show_stop_button=bool(self.show_stop_button or self._stop_bar_present),
            chat_id=self.chat_id,
            thread_id=self.thread_id,
            lang=self.language,
            width_mode=self.card_width_mode,
        )
        if use_precomputed_panel:
            if precomputed_panel is not None:
                elements = card.get("body", {}).get("elements")
                if isinstance(elements, list):
                    self._insert_panel_into_elements(elements, self._wrap_panel(precomputed_panel))
        elif self._panel_inserted or self._has_live_panel_activity():
            thinking_md, tools_md = self._prepare_panel_sections()
            has_thinking = bool(self.show_thinking and thinking_md)
            has_tools = bool(tools_md)
            if has_thinking or has_tools:
                panel = build_thinking_panel_element(
                    thinking_text=thinking_md,
                    tools_text=tools_md,
                    expanded=False,
                    include_thinking=has_thinking,
                    include_tools=has_tools,
                    lang=self.language,
                )
                elements = card.get("body", {}).get("elements")
                if isinstance(elements, list):
                    self._insert_panel_into_elements(elements, self._wrap_panel(panel))
        if self.footer_stats or self._gateway_footer or self._footer_note:
            elements = card.get("body", {}).get("elements")
            if isinstance(elements, list):
                probe_footer = self._combined_footer_note() or self._footer_note or (" " * 80)
                elements.append(
                    {
                        "tag": "markdown",
                        "element_id": EL_FOOTER_NOTE,
                        "content": f"<font color='grey'>{probe_footer}</font>",
                    }
                )
        return card

    def _make_cached_budget_probe(self, *, render: bool = False) -> Callable[[str], dict[str, Any]]:
        """Precompute the card template once per split check to avoid repeated deepcopy/prepare during binary search.

        ``find_markdown_split_point`` passes already-rendered markdown to ``card_factory``, so the
        default ``render=False`` avoids re-rendering it (double escaping / re-neutralizing resolver
        mentions in sizing). Pass ``render=True`` only when feeding raw markdown."""
        precomputed_panel: Optional[dict[str, Any]] = None
        if self._panel_inserted or self._has_live_panel_activity():
            thinking_md, tools_md = self._prepare_panel_sections()
            has_thinking = bool(self.show_thinking and thinking_md)
            has_tools = bool(tools_md)
            if has_thinking or has_tools:
                precomputed_panel = build_thinking_panel_element(
                    thinking_text=thinking_md,
                    tools_text=tools_md,
                    expanded=False,
                    include_thinking=has_thinking,
                    include_tools=has_tools,
                    lang=self.language,
                )
        base_card = self._build_card_budget_probe(
            "",
            precomputed_panel=precomputed_panel,
            use_precomputed_panel=True,
        )
        default_summary = t("stream_summary_generating", self.language)
        summary_cfg = base_card.get("config", {}).get("summary")
        md_body_el: Optional[dict[str, Any]] = None
        for el in base_card.get("body", {}).get("elements", []):
            if isinstance(el, dict) and el.get("element_id") == EL_MD_BODY:
                md_body_el = el
                break

        def _probe(seg: str) -> dict[str, Any]:
            rendered = (self._render_body(seg) if render else seg) if seg else ""
            if md_body_el is not None:
                md_body_el["content"] = rendered or " "
            if isinstance(summary_cfg, dict):
                plain = _AT_TAG_STRIP_RE.sub(r"\1", rendered)
                cleaned_summary = _short_summary(plain)
                summary_cfg["content"] = (cleaned_summary or default_summary)[:60]
            return base_card

        return _probe

    def _archive_panel_content_for_rollover(
        self,
        *,
        thinking_prefix_len: Optional[int] = None,
        tool_prefix_len: Optional[int] = None,
    ) -> None:
        """Archive thinking/completed tools rendered on the previous card while keeping mid-rollover arrivals."""
        if thinking_prefix_len is None or thinking_prefix_len >= len(self.thinking_text):
            self.thinking_text = ""
            self._thinking_trimmed_chars = 0
        else:
            self.thinking_text = self.thinking_text[thinking_prefix_len:]
            self._thinking_trimmed_chars = 0
        self._status_notice = ""
        self._approval_notice_active = False

        cutoff = len(self._tool_entries) if tool_prefix_len is None else min(tool_prefix_len, len(self._tool_entries))
        kept_entries: list[dict[str, str]] = []
        kept_offsets: list[int] = []
        new_active: dict[str, list[int]] = {}
        old_to_new: dict[int, int] = {}
        for old_idx, entry in enumerate(self._tool_entries):
            if old_idx < cutoff and entry.get("status") != "running":
                self._archived_all_tools += 1
                if not str(entry.get("tool") or "").startswith("🤖 "):
                    self._archived_non_subagent_tools += 1
                # Detach archived entries from unconfirmed indexes (no cross-card leftovers) and
                # remember their IDs so a late post cannot spawn ghost chips on the new card.
                self._untrack_unconfirmed(entry)
                ac = str(entry.get("call_id") or "")
                if ac:
                    self._archived_tool_ids[ac] = None
                    self._archived_tool_ids.move_to_end(ac)
                    while len(self._archived_tool_ids) > 512:
                        self._archived_tool_ids.popitem(last=False)
                continue
            new_idx = len(kept_entries)
            kept_entries.append(entry)
            kept_offsets.append(
                self._tool_offsets[old_idx] if old_idx < len(self._tool_offsets) else len(self.full_text)
            )
            if entry.get("status") == "running":
                new_active.setdefault(entry.get("tool", ""), []).append(new_idx)
            old_to_new[old_idx] = new_idx
        self._tool_entries = kept_entries
        # Keep offsets aligned with entries after compaction (never drop old offsets silently).
        self._tool_offsets = kept_offsets
        self._active_tools = new_active
        self._active_tool_ids = {}
        for new_idx, entry in enumerate(self._tool_entries):
            if entry.get("status") == "running" and entry.get("call_id"):
                self._active_tool_ids.setdefault(entry["call_id"], []).append(new_idx)
        self._live_entry_ids = {id(e) for e in self._tool_entries}
        self._active_subagents = {
            cid: old_to_new[old_idx]
            for cid, old_idx in self._active_subagents.items()
            if old_idx in old_to_new
        }

    def _clear_interim_body(self) -> None:
        """Clear interim narration parts and their parallel tool-mark cursors together."""
        self._interim_body_parts = []
        self._interim_tool_marks = []

    def _maybe_schedule_chips_flush(self) -> None:
        """Refresh md_body (throttled) so inline tool chips appear as tools run."""
        if (
            self.inline_tool_chips
            and not getattr(self, "_final_answer_installed", False)
            and self.state == StreamState.STREAMING
        ):
            self._schedule_body_flush(max(0.05, self.throttle_ms / 1000.0))

    def _compose_interim_body(self, stream_text: str, *, with_chips: bool = True) -> str:
        """Ordered interim commentary followed by the live native-stream tail (exact-match deduped).

        When ``inline_tool_chips`` is enabled, tool calls that ran between two narration
        paragraphs are rendered inline as a compact chip row above the following paragraph
        (and any still-running trailing tools after the last paragraph).
        """
        # Tail arrives already sanitized at ingress (handle_frame) and must NOT be re-transformed
        # here: rollover math relies on len(raw_seg) - len(full_text) - len(carry_prefix) being
        # the exact interim prefix length. Interim parts are idempotently re-sanitized as a guard.
        tail = (stream_text or "").strip()
        raw_parts = self._interim_body_parts
        marks = self._interim_tool_marks
        kept: list[tuple[str, int]] = []
        for idx, p in enumerate(raw_parts):
            clean_p = sanitize_untrusted_prose(p, allow_mentions=False)
            if clean_p.strip() and clean_p.strip() != tail:
                mark = marks[idx] if idx < len(marks) else len(self._tool_entries)
                kept.append((clean_p, mark))
        if not with_chips or not self.inline_tool_chips:
            parts = [p for p, _m in kept]
            if tail:
                parts.append(tail)
            return "\n\n".join(parts)
        if not kept and tail and self._tool_entries:
            # Compose-only helper (tests): splice chips into the stream slice using current offsets.
            segs = self._splice_chips_segments(stream_text or "", base=self.segment_start_offset)
            return self._render_segments(segs)
        out: list[str] = []
        prev = 0
        total = len(self._tool_entries)
        for text, mark in kept:
            end = max(prev, min(mark, total))
            chips = _format_tool_chips(self._tool_entries[prev:end])
            if chips:
                out.append(chips)
            out.append(text)
            prev = end
        trailing = _format_tool_chips(self._tool_entries[prev:total])
        if trailing:
            out.append(trailing)
        if tail:
            out.append(tail)
        return "\n".join(out)

    def _update_full_text(self, clean_text: str, *, finalize: bool) -> None:
        """Update cumulative ``full_text``, handling post-rollover replacement/shorter text safely."""
        if finalize:
            # Authoritative final answer replaces any interim commentary shown during tools.
            self._settle_running_tools_before(len(self._tool_entries))
            self._clear_interim_body()
            self._final_answer_installed = True
            self._stream_tail_text = ""
        else:
            self._stream_tail_text = clean_text or ""
        if self.segment_start_offset > 0:
            aligned = (
                _align_final_with_stream(self.full_text, clean_text, self.segment_start_offset)
                if finalize
                else None
            )
            if aligned is not None:
                self.full_text = aligned
                return
            prefix_probe = self.full_text[: min(64, self.segment_start_offset)]
            if len(clean_text) < self.segment_start_offset or (
                prefix_probe and not clean_text.startswith(prefix_probe)
            ):
                # Final/replacement text is shorter than or diverged from the already-committed
                # prefix (e.g. error message or rewritten summary): render it cleanly on the
                # current continuation card instead of slicing past EOF and blanking Card 2.
                self._carry_prefix = ""
                self.segment_start_offset = 0
                self._last_committed_raw_len = 0
                self._last_committed_raw = ""
                self.full_text = clean_text
                return
        self.full_text = clean_text

    async def append_interim_body(self, text: str) -> bool:
        """Append completed unstreamed assistant commentary to the live ``md_body``.

        Returns False when no live card can accept it (caller falls back to a real send),
        including after a rollover where prepending interim parts would corrupt offsets.
        """
        if self.state in {StreamState.CLOSED, StreamState.FALLBACK_STATIC} or self.segment_start_offset > 0:
            return False
        self._touch_activity()
        clean = _strip_stream_cursor(text or "").strip()
        if not clean:
            return True
        # Sanitize at ingress so interim parts and ``full_text`` share exact coordinates with
        # ``_compose_interim_body`` (rollover offset accounting depends on this).
        clean = downgrade_invalid_image_refs(sanitize_untrusted_prose(self._strip_control_chars(clean), allow_mentions=False))
        if clean in self._interim_body_parts or clean == (self._stream_tail_text or "").strip():
            return True
        _interim_budget = (
            min(_MAX_INTERIM_BODY_CHARS, max(1024, self.max_card_bytes // 2))
            if self.inline_tool_chips
            else _MAX_INTERIM_BODY_CHARS
        )
        if (
            len(self._interim_body_parts) >= _MAX_INTERIM_BODY_PARTS
            or (len(self._compose_interim_body("").encode("utf-8")) + len(clean.encode("utf-8"))
                 if self.inline_tool_chips
                 else sum(len(p) for p in self._interim_body_parts) + len(clean)) > _interim_budget
        ):
            # Cap accumulated interim prose so narration-heavy turns cannot grow md_body
            # without bound; caller falls back to a standalone send instead of dropping text.
            return False
        async with self._card_lock:
            if self.state == StreamState.IDLE:
                created = await self._create_initial_card()
                if not created:
                    return False
            # Re-check after awaiting card creation: a concurrent finalize/interrupt may have
            # moved the session out of STREAMING (never overwrite a final answer with interim text).
            if self.state != StreamState.STREAMING or self.segment_start_offset > 0:
                return False
            if clean in self._interim_body_parts or clean == (self._stream_tail_text or "").strip():
                return True
            if (
                len(self._interim_body_parts) >= _MAX_INTERIM_BODY_PARTS
                or (len(self._compose_interim_body("").encode("utf-8")) + len(clean.encode("utf-8"))
                 if self.inline_tool_chips
                 else sum(len(p) for p in self._interim_body_parts) + len(clean)) > _interim_budget
            ):
                return False
            self._interim_body_parts.append(clean)
            self._interim_tool_marks.append(len(self._tool_entries))
            boundary = len(self._tool_entries)
        # Completed narration advancing past a tool batch: reconcile any pre-narration tool
        # entry still stuck running after a short grace (no-ops for subagent entries).
        self._schedule_tool_reconcile(boundary)
        if not self._current_raw_segment().strip():
            return True

        now = time.monotonic()
        cooldown_remaining_s = self._rate_limit_until - now
        if cooldown_remaining_s > 0:
            self._schedule_body_flush(max(0.05, cooldown_remaining_s))
            return True
        elapsed_ms = (now - self._last_body_flush_at) * 1000.0
        if self.throttle_ms <= 0 or elapsed_ms >= self.throttle_ms:
            self._cancel_body_timer()
            await self._flush_body_once()
            return True
        self._schedule_body_flush((self.throttle_ms - elapsed_ms) / 1000.0)
        return True

    async def handle_frame(self, text: str, *, finalize: bool = False) -> bool:
        """Process one ``send_stream_frame`` invocation from GatewayStreamConsumer.

        Uses lazy card creation on empty seeds so fast static turns never emit a
        stray empty or ``✅`` card alongside the final answer.
        """
        if self.state == StreamState.CLOSED:
            return True
        self._touch_activity()

        clean_text = text or ""
        if not finalize:
            clean_text = _strip_stream_cursor(clean_text)
            # Progress overlays are gateway-side noise regardless of panel visibility settings.
            clean_text = _strip_tool_progress_overlay(
                clean_text,
                allow_bare_code_blocks=self._seen_terminal_tool,
            )
        # Sanitize once at ingress: keeps ``full_text`` offsets identical to what is rendered
        # (rollover math subtracts ``len(full_text)``) and avoids re-sanitizing in split probes.
        clean_text = downgrade_invalid_image_refs(
            sanitize_untrusted_prose(self._strip_control_chars(clean_text), allow_mentions=False)
        )
        if finalize:
            # Unified finalize boundary (covers non-empty, empty/"✅", IDLE-close and
            # fallback-static paths alike): settle leftover running tool entries before any
            # panel/compact rendering so closed cards never stay stuck at ⏳.
            self._settle_all_running_tools()

        # Hold card creation lazily while still IDLE:
        if self.state == StreamState.IDLE:
            if not finalize:
                if not clean_text.strip():
                    return True
                async with self._card_lock:
                    if self.state == StreamState.IDLE:
                        created = await self._create_initial_card()
                        if not created:
                            if self.state != StreamState.CLOSED:
                                self.state = StreamState.FALLBACK_STATIC
                                self.full_text = clean_text
                            return True
            else:
                self._cancel_timers()
                fallback_finalize = False
                async with self._card_lock:
                    if self.state == StreamState.IDLE:
                        if clean_text.strip() in {"", "✅"}:
                            # Neither thinking/tools nor real text ever arrived: emit nothing so
                            # Gateway run_turn delivers the single authoritative answer cleanly.
                            self._clear_interim_body()
                            self._stream_tail_text = ""
                            self.state = StreamState.CLOSED
                            return True
                        self._clear_interim_body()
                        self._stream_tail_text = ""
                        self.full_text = clean_text
                        self.state = StreamState.FALLBACK_STATIC
                        fallback_finalize = True
                if fallback_finalize:
                    return await self._finalize_stream()
                # A concurrent append_interim_body() created the card while we waited for the
                # lock: fall through so the finalize path below still closes with the final answer.

        if self.state == StreamState.FALLBACK_STATIC:
            if clean_text and not (finalize and clean_text.strip() == "✅" and self.full_text.strip()):
                self._update_full_text(clean_text, finalize=finalize)
            if finalize:
                self._cancel_timers()
                return await self._finalize_stream()
            return True

        if finalize:
            self._cancel_timers()
            stripped_final = clean_text.strip()
            if stripped_final in {"", "✅"}:
                # Empty terminal frame (e.g. pure MEDIA: reply): final answer is installed too,
                # so chips collapse and interim commentary never remains as the closed card body.
                self._final_answer_installed = True
                had_interim = bool(self._interim_body_parts)
                self._clear_interim_body()
                self._stream_tail_text = ""
                if (
                    (stripped_final == "✅" or had_interim)
                    and not self.full_text.strip()
                    and (self._tool_entries or self.thinking_text.strip() or self.card_id)
                ):
                    self.full_text = t("stream_completed_body", self.language)
            elif clean_text:
                self._update_full_text(clean_text, finalize=True)
            return await self._finalize_stream()

        if clean_text:
            self._update_full_text(clean_text, finalize=False)

        if not self.full_text.strip():
            return True

        now = time.monotonic()
        cooldown_remaining_s = self._rate_limit_until - now
        if cooldown_remaining_s > 0:
            # Rate-limit cooldown: never cancel an already scheduled retry or issue PUTs early.
            self._schedule_body_flush(max(0.05, cooldown_remaining_s))
            return True
        elapsed_ms = (now - self._last_body_flush_at) * 1000.0
        if self.throttle_ms <= 0 or elapsed_ms >= self.throttle_ms:
            self._cancel_body_timer()
            ok = await self._flush_body_once()
            # Mid-stream degrade (or a concurrent create that failed) keeps the text for finalize;
            # False would make core re-send the answer.
            return ok or self.state in {StreamState.FALLBACK_STATIC, StreamState.IDLE}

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
        self._touch_activity()
        self._clear_approval_notice_if_active()
        self.thinking_text += delta
        stored_cap = max(self.thinking_max_chars * 2, 16_384) if self.thinking_max_chars > 0 else _MAX_STORED_THINKING_CHARS
        if len(self.thinking_text) > stored_cap * 2:
            prev_len = len(self.thinking_text)
            self.thinking_text = _apply_thinking_cap(self.thinking_text, stored_cap)
            self._thinking_trimmed_chars += max(0, prev_len - len(self.thinking_text))
        await self._maybe_flush_panel()

    def _should_record_tools(self) -> bool:
        # Tool recording feeds chips, the footer tool count and panel rendering independently;
        # hiding panels must not silently drop recording (and vice versa).
        return bool(self.show_tool_timeline or self.inline_tool_chips or self.footer_stats)

    def _wants_eager_tool_card(self) -> bool:
        """Open the streaming card on the first tool event instead of waiting for prose.

        Body-side tool feedback (inline chips) needs a card to render into, and hidden panels
        leave a tool-only stretch with zero visible progress in group chats. Panel-visible
        sessions already open the card via the panel flush path, so this helper stays a
        no-op for them (no duplicate/competing creation when chips are off).
        """
        if self.inline_tool_chips:
            return True
        return not (self._panels_enabled and (self.show_thinking or self.show_tool_timeline))

    async def _maybe_open_for_tools(self) -> None:
        if self.state != StreamState.IDLE or not self._wants_eager_tool_card():
            return
        async with self._card_lock:
            if self.state != StreamState.IDLE:
                return
            created = await self._create_initial_card()
        if not created:
            # _create_initial_card() leaves state=CREATING on API/send failure; restore IDLE
            # so later frames/tool events can retry (or fall back statically) instead of
            # wedging the session in CREATING (interrupted/closed sessions keep their state).
            if not self._interrupted and self.state == StreamState.CREATING:
                self.state = StreamState.IDLE
            return
        await self._flush_body_once()

    @staticmethod
    def _is_subagent_entry(entry: dict[str, Any]) -> bool:
        return str(entry.get("tool") or "").startswith("🤖 ")

    def _untrack_tool(self, idx: int) -> None:
        if not (0 <= idx < len(self._tool_entries)):
            return
        entry = self._tool_entries[idx]
        name = entry.get("tool", "")
        queue = self._active_tools.get(name)
        if queue:
            try:
                queue.remove(idx)
            except ValueError:
                pass
            # Keep the (possibly empty) list under the name key for established internal shape.
        cid = str(entry.get("call_id") or "")
        if cid:
            idq = self._active_tool_ids.get(cid)
            if idq:
                try:
                    idq.remove(idx)
                except ValueError:
                    pass
                if not idq:
                    self._active_tool_ids.pop(cid, None)

    def _mark_settled(self, idx: int, status: str) -> None:
        if 0 <= idx < len(self._tool_entries):
            self._tool_entries[idx]["status"] = status
        self._untrack_tool(idx)

    def _track_unconfirmed(self, entry: dict[str, Any]) -> None:
        """Register a settled-without-post entry so a late post upgrades it in place (bounded)."""
        name = entry.get("tool", "")
        dq = self._unconfirmed_by_name.setdefault(name, deque())
        dq.append(entry)
        while sum(len(q) for q in self._unconfirmed_by_name.values()) > 256:
            for q in self._unconfirmed_by_name.values():
                if q:
                    q.popleft()
                    break
        cid = str(entry.get("call_id") or "")
        if cid:
            lst = self._unconfirmed_by_id.setdefault(cid, [])
            lst.append(entry)
            self._unconfirmed_by_id.move_to_end(cid)
            while len(self._unconfirmed_by_id) > 256:
                self._unconfirmed_by_id.popitem(last=False)

    def _untrack_unconfirmed(self, entry: dict[str, Any]) -> None:
        dq = self._unconfirmed_by_name.get(entry.get("tool", ""))
        if dq:
            self._unconfirmed_by_name[entry.get("tool", "")] = deque(e for e in dq if e is not entry)
            if not self._unconfirmed_by_name[entry.get("tool", "")]:
                self._unconfirmed_by_name.pop(entry.get("tool", ""), None)
        cid = str(entry.get("call_id") or "")
        if cid in self._unconfirmed_by_id:
            remaining = [e for e in self._unconfirmed_by_id[cid] if e is not entry]
            if remaining:
                self._unconfirmed_by_id[cid] = remaining
            else:
                self._unconfirmed_by_id.pop(cid, None)

    def _pop_unconfirmed_for_name(self, tool_name: str, *, idless_only: bool = False) -> Optional[dict[str, Any]]:
        dq = self._unconfirmed_by_name.get(tool_name)
        if not dq:
            return None
        kept: list[dict[str, Any]] = []
        found: Optional[dict[str, Any]] = None
        for entry in list(dq):
            live = id(entry) in self._live_entry_ids and entry.get("status") == "settled"
            if found is None and live:
                if idless_only and entry.get("call_id"):
                    kept.append(entry)  # never consume another call's ID-tagged slot
                    continue
                found = entry
                continue
            if not live and entry.get("status") == "settled":
                # Archived/replaced entry: drop it without leaving stale ID-side references
                # (clear only the ID side directly; we rebuild the name deque below in one pass).
                cid = str(entry.get("call_id") or "")
                if cid in self._unconfirmed_by_id:
                    remaining = [e for e in self._unconfirmed_by_id[cid] if e is not entry]
                    if remaining:
                        self._unconfirmed_by_id[cid] = remaining
                    else:
                        self._unconfirmed_by_id.pop(cid, None)
                continue
            if not live:
                continue
            kept.append(entry)
        if kept:
            self._unconfirmed_by_name[tool_name] = deque(kept)
        else:
            self._unconfirmed_by_name.pop(tool_name, None)
        return found

    def _remember_posted(self, cid: str, entry: Optional[dict[str, Any]]) -> None:
        if not cid:
            return
        self._posted_ids[cid] = entry
        self._posted_ids.move_to_end(cid)
        while len(self._posted_ids) > 512:
            self._posted_ids.popitem(last=False)

    def _settle_entry_unconfirmed(self, entry: dict[str, Any]) -> bool:
        idx = self._index_of(entry)
        if idx is None or entry.get("status") != "running" or self._is_subagent_entry(entry):
            return False
        self._mark_settled(idx, "settled")
        self._track_unconfirmed(entry)
        return True

    def _index_of(self, entry: dict[str, Any]) -> Optional[int]:
        for i, e in enumerate(self._tool_entries):
            if e is entry:
                return i
        return None

    def _settle_running_tools_before(self, boundary: int) -> int:
        """Mark pre-boundary tool entries (subagents excluded) still running as ``settled``
        (reconciled without a confirming post — neither success nor error)."""
        changed = 0
        for entry in list(self._tool_entries[: max(0, min(boundary, len(self._tool_entries)))]):
            if self._settle_entry_unconfirmed(entry):
                changed += 1
        return changed

    def _settle_all_running_tools(self) -> int:
        return self._settle_running_tools_before(len(self._tool_entries))

    def _schedule_tool_reconcile(self, boundary: int) -> None:
        """Queue pre-boundary running tool entries (by entry reference, so rollover/compaction
        index remaps cannot retarget new tools) under a single coalesced reconcile task."""
        if self.state in {StreamState.CLOSED, StreamState.FALLBACK_STATIC} or getattr(self, "_interrupted", False):
            return
        added = False
        for entry in self._tool_entries[: max(0, min(boundary, len(self._tool_entries)))]:
            if entry.get("status") == "running" and not self._is_subagent_entry(entry):
                if id(entry) not in self._reconcile_targets and len(self._reconcile_targets) < 256:
                    self._reconcile_targets[id(entry)] = entry
                    added = True
        if not self._reconcile_targets:
            return
        if any(not t.done() for t in self._reconcile_tasks):
            return  # coalesce into the pending task
        if not added:
            return
        self._spawn_reconcile_task()

    def _spawn_reconcile_task(self) -> None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return

        async def _reconcile() -> None:
            try:
                for _round in range(4):
                    await asyncio.sleep(self.tool_settle_grace_s)
                    if (
                        self.state in {StreamState.CLOSED, StreamState.FALLBACK_STATIC}
                        or getattr(self, "_interrupted", False)
                        or getattr(self, "_final_answer_installed", False)
                    ):
                        return
                    targets = list(self._reconcile_targets.values())
                    self._reconcile_targets.clear()
                    changed = any([self._settle_entry_unconfirmed(e) for e in targets]) if targets else False
                    if changed:
                        self._maybe_schedule_chips_flush()
                        await self._maybe_flush_panel()
                    if not self._reconcile_targets:
                        return
                # Loop budget reached with previously queued targets still pending (sustained
                # narration): continue draining ONLY those queued refs in a fresh task (never
                # re-scanning the timeline, which could sweep up newer tools).
                if self._reconcile_targets:
                    self._reconcile_tasks.discard(asyncio.current_task())  # type: ignore[arg-type]
                    self._spawn_reconcile_task()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(
                    "[feishu_card2] tool reconcile failed: %s: %.200s", type(exc).__name__, str(exc)
                )

        task = loop.create_task(_reconcile())
        self._reconcile_tasks.add(task)
        task.add_done_callback(self._reconcile_tasks.discard)

    async def record_tool_start(
        self,
        tool_name: str,
        args: Any = None,
        *,
        tool_call_id: str = "",
    ) -> None:
        if self.state in {StreamState.CLOSED, StreamState.FALLBACK_STATIC}:
            return
        if tool_name == "clarify":
            self._clarify_in_flight = True
        # Terminal-session tracking drives overlay stripping even when tool recording is off.
        if str(tool_name or "").strip() == "terminal":
            self._seen_terminal_tool = True
        if not self._should_record_tools():
            return
        self._touch_activity()
        self._clear_approval_notice_if_active()
        preview = _format_tool_preview(
            args,
            max_len=self.tool_preview_chars,
            max_params=self.tool_preview_max_params,
        )
        idx = len(self._tool_entries)
        cid = (tool_call_id or "").strip()
        entry: dict[str, Any] = {"tool": tool_name, "preview": preview, "status": "running"}
        if cid:
            entry["call_id"] = cid
            self._active_tool_ids.setdefault(cid, []).append(idx)
        self._tool_entries.append(entry)
        self._live_entry_ids.add(id(entry))
        self._tool_offsets.append(len(self.full_text))
        # Register before awaiting card creation so a fast tool_end during the network round-trip
        # closes this entry instead of appending a duplicate and stranding it in "running".
        self._active_tools.setdefault(tool_name, []).append(idx)
        await self._maybe_open_for_tools()
        self._maybe_schedule_chips_flush()
        await self._maybe_flush_panel()

    async def record_tool_end(
        self,
        tool_name: str,
        *,
        result: Any = None,
        error: Any = None,
        tool_call_id: str = "",
    ) -> None:
        if tool_name == "clarify":
            self._clarify_in_flight = False
        if not self._should_record_tools() or self.state in {StreamState.CLOSED, StreamState.FALLBACK_STATIC}:
            return
        self._touch_activity()
        self._clear_approval_notice_if_active()
        new_status = "error" if error else "done"
        cid = (tool_call_id or "").strip()
        resolved = False
        first_entry: Optional[dict[str, Any]] = None
        if cid:
            # ID match filtered by tool name: constant/reused call IDs (some providers) must never
            # settle a *different* tool that happens to share the ID.
            idq = self._active_tool_ids.get(cid) or []
            matched = [
                i for i in list(idq)
                if 0 <= i < len(self._tool_entries) and self._tool_entries[i].get("tool") == tool_name
            ]
            if matched:
                for idx in matched:
                    first_entry = first_entry or self._tool_entries[idx]
                    self._mark_settled(idx, new_status)
                self._untrack_unconfirmed(first_entry) if first_entry else None
                self._remember_posted(cid, first_entry)
                resolved = True
            else:
                # Late post for a previously reconciled (settled-without-post) entry: upgrade in place.
                cand = [
                    e for e in (self._unconfirmed_by_id.get(cid) or ())
                    if e.get("tool") == tool_name and e.get("status") == "settled" and id(e) in self._live_entry_ids
                ]
                if cand:
                    for e in cand:
                        self._untrack_unconfirmed(e)
                        e["status"] = new_status
                    self._remember_posted(cid, cand[0])
                    resolved = True
                elif cid in self._posted_ids:
                    # Idempotent replay of an already-posted ID (or provider resend): never
                    # append another chip or disturb sibling calls.
                    prev = self._posted_ids.get(cid)
                    if prev and prev.get("tool") == tool_name and id(prev) in self._live_entry_ids:
                        if new_status == "error" and prev.get("status") != "error":
                            prev["status"] = "error"
                    self._remember_posted(cid, prev if prev else None)
                    resolved = True
        if not resolved and cid and cid in self._archived_tool_ids:
            # Entry already archived on an earlier rollover card (checked BEFORE FIFO/unconfirmed
            # upgrades so a late archived-ID post cannot mislabel a running ID-less sibling):
            # record the post idempotently instead of appending an empty-preview ghost chip.
            self._remember_posted(cid, None)
            resolved = True
        if not resolved and not cid:
            # ID-less posts cannot be disambiguated across batches (FIFO assumption): upgrade the
            # oldest reconciled-unconfirmed entry for this tool before touching running siblings.
            # Limitation: if an older call's post was truly lost, a newer ID-less call's post may
            # upgrade the older entry (explicitly documented; never invents data or inflates rows).
            upgraded = self._pop_unconfirmed_for_name(tool_name)
            if upgraded is not None:
                self._untrack_unconfirmed(upgraded)
                upgraded["status"] = new_status
                resolved = True
        if not resolved:
            queue = self._active_tools.get(tool_name)
            # Never steal a FIFO slot from a call that carries its own ID when an *unknown* ID
            # is reported (prevents mis-settling a sibling in concurrent batches).
            can_fifo = bool(queue) and not (
                cid and any(self._tool_entries[i].get("call_id") for i in queue if 0 <= i < len(self._tool_entries))
            )
            if can_fifo:
                idx = queue[0]
                entry = self._tool_entries[idx]
                self._mark_settled(idx, new_status)
                self._untrack_unconfirmed(entry)
                if cid:
                    self._remember_posted(cid, entry)
                resolved = True
        if not resolved and cid:
            # Cross-ID fallback is restricted to ID-LESS unconfirmed entries: an unknown-ID post
            # must never consume a different call's ID-tagged slot (which would later block that
            # call's own late post from upgrading in place).
            upgraded = self._pop_unconfirmed_for_name(tool_name, idless_only=True)
            if upgraded is not None:
                self._untrack_unconfirmed(upgraded)
                upgraded["status"] = new_status
                self._remember_posted(cid, upgraded)
                resolved = True
        if not resolved:
            entry: dict[str, Any] = {"tool": tool_name, "preview": "", "status": new_status}
            if cid:
                entry["call_id"] = cid
                self._remember_posted(cid, entry)
            self._tool_entries.append(entry)
            self._live_entry_ids.add(id(entry))
            self._tool_offsets.append(len(self.full_text))
            await self._maybe_open_for_tools()
        self._maybe_schedule_chips_flush()
        await self._maybe_flush_panel()

    async def record_subagent_start(
        self,
        *,
        role: str = "subagent",
        goal: str = "",
        child_id: str = "",
    ) -> None:
        if not self._should_record_tools() or self.state in {StreamState.CLOSED, StreamState.FALLBACK_STATIC}:
            return
        self._touch_activity()
        self._clear_approval_notice_if_active()
        clean_role = " ".join((role or "subagent").split())[:32] or "subagent"
        label = f"🤖 {clean_role}"
        preview = _format_tool_preview(
            goal,
            max_len=self.tool_preview_chars,
            max_params=self.tool_preview_max_params,
        )
        idx = len(self._tool_entries)
        self._tool_entries.append({"tool": label, "preview": preview, "status": "running"})
        self._tool_offsets.append(len(self.full_text))
        key = (child_id or "").strip() or f"{clean_role}:{idx}"
        self._active_subagents[key] = idx
        self._active_tools.setdefault(label, []).append(idx)
        await self._maybe_open_for_tools()
        self._maybe_schedule_chips_flush()
        await self._maybe_flush_panel()

    async def record_subagent_stop(
        self,
        *,
        role: str = "subagent",
        child_id: str = "",
        status: str = "completed",
        duration_ms: Any = None,
        tool_count: int = 0,
    ) -> None:
        if not self._should_record_tools() or self.state == StreamState.FALLBACK_STATIC:
            return
        self._touch_activity()
        is_closed_or_finalizing = self.state in {StreamState.FINALIZING, StreamState.CLOSED}
        if is_closed_or_finalizing and not self.card_id:
            return
        self._clear_approval_notice_if_active()
        norm_status = str(status or "completed").strip().lower()
        new_status = "error" if norm_status in {"failed", "error", "interrupted"} else "done"
        clean_role = " ".join((role or "subagent").split())[:32] or "subagent"
        label = f"🤖 {clean_role}"

        idx: Optional[int] = None
        cid = (child_id or "").strip()
        if cid and cid in self._active_subagents:
            idx = self._active_subagents.pop(cid, None)
        if idx is None:
            queue = self._active_tools.get(label)
            if queue:
                idx = queue.pop(0)
        else:
            queue = self._active_tools.get(label)
            if queue and idx in queue:
                queue.remove(idx)

        meta_parts: list[str] = []
        try:
            ms = int(duration_ms) if duration_ms is not None else 0
            if ms >= 1000:
                meta_parts.append(_format_stats_duration(ms / 1000.0))
        except (TypeError, ValueError):
            pass
        if isinstance(tool_count, int) and tool_count > 0:
            if tool_count == 1:
                meta_parts.append(t("subagent_tools_one", self.language))
            else:
                meta_parts.append(t("subagent_tools_many", self.language, count=tool_count))
        meta_suffix = " · ".join(meta_parts)

        if idx is not None and 0 <= idx < len(self._tool_entries):
            self._tool_entries[idx]["status"] = new_status
            if meta_suffix:
                existing = self._tool_entries[idx].get("preview", "")
                self._tool_entries[idx]["preview"] = f"{existing} ({meta_suffix})" if existing else meta_suffix
        else:
            self._tool_entries.append({"tool": label, "preview": meta_suffix, "status": new_status})
            self._tool_offsets.append(len(self.full_text))

        if is_closed_or_finalizing:
            async with self._card_lock:
                if self.card_id and self.state == StreamState.CLOSED:
                    await self._refresh_closed_panel_locked()
                elif self.card_id and self.state not in {StreamState.CLOSED, StreamState.FALLBACK_STATIC}:
                    await self._flush_panel_locked()
            return
        self._maybe_schedule_chips_flush()
        await self._maybe_flush_panel()

    async def _refresh_closed_panel_locked(self, *, budget_override: Optional[int] = None) -> None:
        """In-place update of a finalized card's collapsed panel when a background subagent finishes."""
        if not self.card_id:
            return
        if self.footer_stats:
            tools = self._count_footer_tools()
            new_tools_text = t("footer_stats_tools", self.language, count=tools) if tools else ""
            if new_tools_text != self._stats_tools:
                self._stats_tools = new_tools_text
            # Refresh tool count and background badge in a single write; no-op when unchanged.
            await self._write_footer_note_locked()
        thinking_md, tools_md = self._prepare_panel_sections(budget_override=budget_override)
        has_thinking = bool(self.show_thinking and thinking_md)
        has_tools = bool(tools_md)
        if not has_thinking and not has_tools:
            return
        panel = build_thinking_panel_element(
            thinking_text=thinking_md,
            tools_text=tools_md,
            expanded=False,
            include_thinking=has_thinking,
            include_tools=has_tools,
            lang=self.language,
        )
        if self._panel_inserted:
            res = await self._put_element_safe(EL_THINKING_PANEL, panel)
        else:
            res = await self._post_elements_safe(
                **self._panel_post_kwargs(),
                elements=[self._wrap_panel(panel)],
            )
            if res.ok:
                self._panel_inserted = True
        if not res.ok and getattr(res, "code", None) == ERR_BODY_TOO_LARGE and budget_override is None:
            smaller = min(self.panel_max_bytes // 2, 4096)
            logger.warning(
                "[feishu_card2] Background subagent panel backfill hit 200860; retrying with panel budget=%d",
                smaller,
            )
            await self._refresh_closed_panel_locked(budget_override=smaller)
            return
        if not res.ok:
            logger.debug(
                "[feishu_card2] Background subagent panel backfill skipped (card=%s code=%s msg=%s)",
                self.card_id,
                getattr(res, "code", None),
                getattr(res, "msg", ""),
            )

    async def record_compaction_notice(self) -> None:
        if not self.can_accept_status_notice():
            return
        await self.set_status_notice(t("hook_compaction_notice", self.language))

    async def mark_approval_waiting(self) -> None:
        self._approval_prompt_open = True
        if self.state in {StreamState.CLOSED, StreamState.FALLBACK_STATIC}:
            return
        self.awaiting_approval_resume = True
        self._approval_notice_active = True
        if self.can_accept_status_notice():
            await self.set_status_notice(t("hook_approval_waiting", self.language))

    async def clear_approval_waiting(self) -> None:
        self._approval_prompt_open = False
        self.awaiting_approval_resume = False
        if self._approval_notice_active:
            self._approval_notice_active = False
            await self.clear_status_notice()

    async def interrupt(self, reason: Optional[str] = None) -> None:
        """Stop timers and finalize card cleanly on /stop or message preemption."""
        resolved_reason = reason if reason is not None else t("stream_interrupted", self.language)
        self._interrupted = True
        self._cancel_timers()
        if self.state == StreamState.CLOSED:
            return
        if self.state in {StreamState.IDLE, StreamState.FALLBACK_STATIC} and self.card_id is None:
            self.state = StreamState.CLOSED
            return

        async with self._card_lock:
            if self.state == StreamState.CLOSED:
                return
            if not self.card_id:
                self.state = StreamState.CLOSED
                return
            self.state = StreamState.FINALIZING
            self._status_notice = ""
            self._approval_notice_active = False
            for entry in self._tool_entries:
                if entry.get("status") == "running":
                    entry["status"] = "error"
            raw_seg = self._current_raw_segment()
            seg = self._render_with_chips(raw_seg)
            notice_block = f"> [{resolved_reason}]"
            if seg.strip():
                open_fence = _open_fence_state_at(seg)
                if open_fence is not None:
                    seg = f"{seg.rstrip()}\n{open_fence[0]}"
                final_body = f"{seg}\n\n{notice_block}"
            else:
                final_body = notice_block
            probe = self._make_cached_budget_probe()
            if measure_card_envelope_bytes(probe(final_body)) > self.max_card_bytes:
                reserve = _utf8_bytes(f"\n```\n\n{notice_block}") + 64
                _, trimmed_seg, _ = find_markdown_split_point(
                    raw_seg,
                    max_bytes=max(1024, self.max_card_bytes - reserve),
                    card_factory=probe,
                    render_fn=self._render_body,
                )
                final_body = f"{trimmed_seg}\n\n{notice_block}" if trimmed_seg.strip() else notice_block
            await self._put_content_with_recovery(EL_MD_BODY, final_body)
            await self._close_streaming_mode(resolved_reason)
            await self._remove_stop_bar_locked()
            try:
                await self._finalize_panel_after_close_locked()
            except Exception as exc:
                logger.warning("[feishu_card2] CardKit interrupt panel finalize failed: %s", exc)
            # Review MUST-1: clean the transient hidden-panel busy-ack from the CARD (not just memory).
            await self._clear_hidden_notice_and_finalize_footer_locked(compute_stats=False)
            self.state = StreamState.CLOSED
            self._cancel_timers()

    async def _remove_stop_bar_locked(self) -> None:
        if self._stop_bar_present and self.card_id:
            deleted = await self._delete_element_safe(EL_STOP_BAR)
            if deleted:
                self._stop_bar_present = False

    async def _create_initial_card(self, *, title: Optional[str] = None) -> bool:
        try:
            return await self._open_card(title=title)
        finally:
            # A failed create must not leave the session in CREATING: later frames would then
            # report failure and make core re-send a half answer. IDLE lets them retry.
            if self.state == StreamState.CREATING and not self._interrupted:
                self.state = StreamState.IDLE

    async def _open_card(self, *, title: Optional[str] = None) -> bool:
        if self._interrupted:
            self.state = StreamState.CLOSED
            return False
        self.state = StreamState.CREATING
        self.card_id = None
        self.card_message_id = None
        self._sequence = 0
        self._status_deleted = False
        self._panel_inserted = False
        self._stop_bar_present = False
        self._footer_note = ""
        self._footer_element_present = False
        self._last_sent_body = ""
        self._last_committed_raw_len = 0
        self._last_committed_raw = ""
        self._last_put_failed_code = None
        self._reset_live_panel_state()
        include_stop = bool(self.show_stop_button and self.chat_id)
        card_dict = build_streaming_card(
            title=title,
            show_stop_button=include_stop,
            chat_id=self.chat_id,
            thread_id=self.thread_id,
            lang=self.language,
            width_mode=self.card_width_mode,
        )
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

        if self._interrupted:
            self.card_id = None
            self.card_message_id = None
            self.state = StreamState.CLOSED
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
        self._stop_bar_present = include_stop
        if self.card_message_id and self.thread_id and callable(self._on_card_created):
            try:
                self._on_card_created(self.card_message_id, self.thread_id)
            except Exception:
                pass
        self._streaming_closed_by_server = False
        if self._interrupted:
            # Message was already sent; keep card_id set so interrupt() (waiting on _card_lock) closes it cleanly.
            return True
        if self.state in {StreamState.CLOSED, StreamState.FALLBACK_STATIC}:
            # A concurrent finalize/interrupt already settled this session while the card was
            # being created; never resurrect it into STREAMING.
            return False
        self.state = StreamState.STREAMING
        return True

    async def _send_card_reference(self, content: str, *, msg_type: str = "interactive") -> Any:
        anchor = (
            self.reply_to.strip()
            if (self.reply_to and self.reply_to.strip().startswith("om_"))
            else (self.thread_id.strip() if (self.thread_id and self.thread_id.strip().startswith("om_")) else None)
        )
        if anchor:
            return await self.transport.reply_message(
                anchor,
                msg_type,
                content,
                reply_in_thread=bool(self.thread_id),
            )
        receive_id_type = "open_id" if self.chat_id.startswith("ou_") else "chat_id"
        return await self.transport.send_message(
            self.chat_id,
            msg_type,
            content,
            receive_id_type=receive_id_type,
        )

    async def _flush_body_once(self) -> bool:
        async with self._card_lock:
            if self.state in {StreamState.CLOSED, StreamState.FALLBACK_STATIC} or not self.card_id:
                return self.state == StreamState.CLOSED
            return await self._flush_body_locked(is_final=False)

    async def _flush_body_locked(self, *, is_final: bool, _depth: int = 0) -> bool:
        if not is_final:
            cooldown_remaining_s = self._rate_limit_until - time.monotonic()
            if cooldown_remaining_s > 0:
                # Guard delayed/direct non-final flushes too so no PUT fires during cooldown.
                self._schedule_body_flush(max(0.05, cooldown_remaining_s))
                return True
        raw_seg = self._current_raw_segment()
        if not raw_seg.strip():
            # Tool events (or interim narration) may have opened the card before any streamed
            # prose exists: render chips/interim-only content directly (prose cannot overflow
            # an empty segment, so no rollover/splitting is needed here).
            has_visible = bool(self._interim_body_parts) or (
                self.inline_tool_chips and not self._final_answer_installed and bool(self._tool_entries)
            )
            if is_final or not has_visible:
                return True
            chips_only = self._render_with_chips("")
            if not chips_only.strip():
                return True
            keep_compact_bar = (
                not self._status_deleted
                and self.panel_streaming_mode == "compact"
                and self._has_live_panel_activity()
            )
            if not self._status_deleted and not keep_compact_bar:
                await self._delete_element_safe(EL_STATUS_PLACEHOLDER)
            if chips_only != self._last_sent_body:
                res = await self._put_content_with_recovery(EL_MD_BODY, chips_only)
                if res == "ok":
                    self._last_sent_body = chips_only
                    self._last_body_flush_at = time.monotonic()
                    self._body_recovery_pending = False
                elif res == "scheduled" and not self._body_recovery_pending:
                    self._body_recovery_pending = True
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

        # Fast path: skip building full card probe & panel serialization when clearly under budget.
        probe: Optional[Callable[[str], dict[str, Any]]] = None
        head_prepared = self._render_body(raw_seg) if is_final else self._render_with_chips(raw_seg)
        has_panel = self._panel_inserted or self._has_live_panel_activity()
        overhead_bound = (self.panel_max_bytes + 3072) if has_panel else 2048
        body_json_bytes = len(json.dumps(head_prepared, ensure_ascii=False).encode("utf-8"))
        chip_reserve = 0 if is_final else self._chips_budget_reserve()
        if body_json_bytes + overhead_bound + chip_reserve > self.max_card_bytes:
            probe = self._make_cached_budget_probe()
            cut, split_head, carry_prefix = find_markdown_split_point(
                raw_seg,
                max_bytes=max(1024, self.max_card_bytes - chip_reserve),
                card_factory=probe,
                render_fn=self._render_body,
            )
            head_prepared = (
                (self._render_body(raw_seg) if is_final else self._render_with_chips(raw_seg))
                if cut >= len(raw_seg)
                else split_head
            )
            if cut < len(raw_seg):
                return await self._perform_rollover_locked(
                    raw_seg,
                    cut,
                    head_prepared,
                    carry_prefix,
                    is_final=is_final,
                    _depth=_depth,
                )

        if head_prepared == self._last_sent_body:
            return True

        res = await self._put_content_with_recovery(EL_MD_BODY, head_prepared)
        if res == "rollover":
            if _depth >= _MAX_ROLLOVER_DEPTH:
                self.state = StreamState.FALLBACK_STATIC
                return False
            if self._last_put_failed_code == ERR_STREAM_TIMEOUT_CLOSED:
                # Server closed current card and reopen+PATCH failed: preserve uncommitted text and carry prefix.
                committed = min(self._last_committed_raw_len, len(raw_seg))
                if not raw_seg.startswith(self._last_committed_raw):
                    committed = _visible_prefix_len(self._last_committed_raw, raw_seg)
                if committed <= len(self._carry_prefix):
                    committed = 0
                    carry_next = self._carry_prefix
                else:
                    carry_next = ""
                    head_raw = raw_seg[:committed]
                    tail_raw = raw_seg[committed:]
                    fence_state = _open_fence_state_at(head_raw)
                    if fence_state is not None:
                        carry_next = f"{fence_state[0]}{fence_state[1]}\n"
                    else:
                        table_hdr = _active_table_header_at(head_raw, tail_raw)
                        if table_hdr is not None:
                            carry_next = f"{table_hdr}\n"
                return await self._perform_rollover_locked(
                    raw_seg,
                    committed,
                    self._last_sent_body or " ",
                    carry_next,
                    is_final=is_final,
                    skip_head_write=True,
                    _depth=_depth,
                )
            if probe is None:
                probe = self._make_cached_budget_probe()
            current_bytes = measure_card_envelope_bytes(probe(head_prepared))
            reduced_max = max(2048, min(self.max_card_bytes - 2048, int(current_bytes * 0.7)))
            cut2, head2, carry2 = find_markdown_split_point(
                raw_seg,
                max_bytes=reduced_max,
                card_factory=probe,
                render_fn=self._render_body,
            )
            if cut2 >= len(raw_seg):
                self.state = StreamState.FALLBACK_STATIC
                return False
            return await self._perform_rollover_locked(
                raw_seg,
                cut2,
                head2,
                carry2,
                is_final=is_final,
                _depth=_depth,
            )
        if res == "fallback":
            if not is_final and self._last_put_failed_code in _RATE_LIMIT_CODES:
                # Rate limited after retries: back off via monotonic cooldown and retry on a timer
                # instead of degrading. Works both from handle_frame and from _delayed() itself.
                cooldown_s = max(1.0, self.throttle_ms / 1000.0)
                self._rate_limit_until = max(self._rate_limit_until, time.monotonic() + cooldown_s)
                self._schedule_body_flush(max(0.05, self._rate_limit_until - time.monotonic()))
                return True
            self.state = StreamState.FALLBACK_STATIC
            return False

        self._last_sent_body = head_prepared
        self._last_committed_raw_len = len(raw_seg)
        self._last_committed_raw = raw_seg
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
        skip_head_write: bool = False,
        _depth: int = 0,
    ) -> bool:
        """Close current card at ``cut``, advance ``segment_start_offset``, and open continuation card(s)."""
        if _depth >= _MAX_ROLLOVER_DEPTH:
            self.state = StreamState.FALLBACK_STATIC
            return False

        # If carry_prefix alone exhausted budget (cut <= len(_carry_prefix)), drop carry_prefix
        # and re-split the raw unprefixed tail so we never silently drop characters.
        pre_write_res: Optional[str] = None
        if not skip_head_write and self._carry_prefix and cut <= len(self._carry_prefix):
            self._carry_prefix = ""
            raw_seg = self.full_text[self.segment_start_offset :]
            probe = self._make_cached_budget_probe()
            cut, head_prepared, carry_prefix = find_markdown_split_point(
                raw_seg,
                max_bytes=max(1024, self.max_card_bytes - self._chips_budget_reserve()),
                card_factory=probe,
                render_fn=self._render_body,
            )
            if cut >= len(raw_seg):
                # Dropping _carry_prefix freed enough budget for the entire remaining segment to fit
                # on the current card — write in place instead of opening an empty continuation card.
                full_render = head_prepared if is_final else self._render_with_chips(raw_seg)
                pre_write_res = await self._put_content_with_recovery(EL_MD_BODY, full_render or " ")
                if pre_write_res == "ok":
                    self._last_sent_body = full_render or " "
                    head_prepared = full_render
                    self._last_committed_raw_len = len(raw_seg)
                    self._last_committed_raw = raw_seg
                    self._last_body_flush_at = time.monotonic()
                    return True
                if pre_write_res == "fallback":
                    self.state = StreamState.FALLBACK_STATIC
                    return False

        self.state = StreamState.ROLLOVER
        effective_cut = cut
        effective_carry = carry_prefix
        if not skip_head_write:
            head_display = (
                head_prepared
                if (is_final or not self._chips_active() or pre_write_res is not None)
                else self._render_head_with_chips(raw_seg[:cut])
            )
            write_res = (
                pre_write_res
                if pre_write_res is not None
                else await self._put_content_with_recovery(EL_MD_BODY, head_display or " ")
            )
            if pre_write_res is None and write_res != "rollover":
                head_prepared = head_display
            if write_res == "fallback":
                self.state = StreamState.FALLBACK_STATIC
                return False
            if write_res == "rollover":
                if self._last_put_failed_code != ERR_STREAM_TIMEOUT_CLOSED:
                    # Server rejected the split chunk with 200860; retry once with a 30% smaller budget.
                    # Measure the already-rendered chunk without double-escaping (splitter
                    # feeds RAW markdown to render_fn, RENDERED text to card_factory).
                    cur_bytes = measure_card_envelope_bytes(
                        self._make_cached_budget_probe(render=False)(head_display or " ")
                    )
                    smaller_max = max(1024, int(cur_bytes * 0.7))
                    cut_r, head_r, carry_r = find_markdown_split_point(
                        raw_seg,
                        max_bytes=smaller_max,
                        card_factory=self._make_cached_budget_probe(),
                        render_fn=self._render_body,
                    )
                    head_r_disp = (
                        head_r
                        if (is_final or not self._chips_active())
                        else self._render_head_with_chips(raw_seg[:cut_r])
                    )
                    retry_res = await self._put_content_with_recovery(EL_MD_BODY, head_r_disp or " ")
                    if retry_res == "ok":
                        effective_cut = cut_r
                        effective_carry = carry_r
                        head_prepared = head_r_disp
                        self._last_sent_body = head_r_disp or " "
                        self._last_committed_raw_len = effective_cut
                        self._last_committed_raw = raw_seg[:effective_cut]
                        if effective_cut >= len(raw_seg) and not effective_carry:
                            # Entire remaining segment landed on the current card — do not open an empty continuation card.
                            self.state = StreamState.STREAMING
                            self._last_body_flush_at = time.monotonic()
                            return True
                    else:
                        self.state = StreamState.FALLBACK_STATIC
                        return False
                else:
                    # Card died with 200850 during rollover write: keep uncommitted text & carry prefix for next card.
                    effective_cut = min(self._last_committed_raw_len, len(raw_seg))
                    if not raw_seg.startswith(self._last_committed_raw):
                        effective_cut = _visible_prefix_len(self._last_committed_raw, raw_seg)
                    if effective_cut <= len(self._carry_prefix):
                        effective_cut = 0
                        effective_carry = self._carry_prefix
                    else:
                        effective_carry = ""
                        head_raw = raw_seg[:effective_cut]
                        tail_raw = raw_seg[effective_cut:]
                        fence_state = _open_fence_state_at(head_raw)
                        if fence_state is not None:
                            effective_carry = f"{fence_state[0]}{fence_state[1]}\n"
                        else:
                            table_hdr = _active_table_header_at(head_raw, tail_raw)
                            if table_hdr is not None:
                                effective_carry = f"{table_hdr}\n"
            else:
                self._last_sent_body = head_prepared or " "
                self._last_committed_raw_len = effective_cut
                self._last_committed_raw = raw_seg[:effective_cut]

        await self._close_streaming_mode(
            _short_summary(head_prepared) if head_prepared else t("stream_part_summary", self.language, part=self._part_index)
        )
        await self._remove_stop_bar_locked()
        had_status = bool(self._status_notice)
        self._status_notice = ""
        self._approval_notice_active = False
        thinking_snap = len(self.thinking_text)
        tool_snap = len(self._tool_entries)
        if self._panel_inserted or had_status or self._has_live_panel_activity():
            await self._finalize_panel_after_close_locked()
        # Review S1: drop transient hidden-panel busy-ack from the closed card (part 1) BEFORE
        # archiving/resetting footer state, so it neither lingers there nor migrates to part 2+.
        await self._clear_hidden_notice_and_finalize_footer_locked(compute_stats=False)
        self._archive_panel_content_for_rollover(
            thinking_prefix_len=thinking_snap,
            tool_prefix_len=tool_snap,
        )

        interim_prefix_len = 0
        stripped_lead = 0
        if self.segment_start_offset == 0 and self._interim_body_parts:
            # Prefer the exact prefix length captured when ``raw_seg`` was composed (same tail
            # deduplication basis), falling back to measuring against interim parts when needed.
            if raw_seg == getattr(self, "_last_composed_raw_seg", ""):
                interim_prefix_len = int(getattr(self, "_last_composed_interim_prefix_len", 0) or 0)
            else:
                interim = self._compose_interim_body("", with_chips=False)
                if raw_seg.startswith(f"{interim}\n\n"):
                    interim_prefix_len = len(interim) + 2
                elif raw_seg == interim and raw_seg != self.full_text.strip():
                    interim_prefix_len = len(interim)
            stripped_lead = len(self.full_text) - len(self.full_text.lstrip())
        if effective_cut > len(self._carry_prefix) + interim_prefix_len:
            consumed_from_full = effective_cut - len(self._carry_prefix) - interim_prefix_len + stripped_lead
        elif skip_head_write or effective_cut == 0 or interim_prefix_len:
            consumed_from_full = 0
        else:
            consumed_from_full = 1
        self.segment_start_offset = min(len(self.full_text), self.segment_start_offset + consumed_from_full)
        if interim_prefix_len > 0:
            # Interim commentary was composed onto the card we just closed; never recompose it
            # on the continuation card — even when the prefix alone exhausted the budget
            # (consumed_from_full == 0), which would otherwise loop until _MAX_ROLLOVER_DEPTH.
            self._clear_interim_body()
        self._carry_prefix = effective_carry
        self._part_index += 1

        created = await self._create_initial_card(title=t("stream_cont_title", self.language, part=self._part_index))
        if not created:
            if self.state != StreamState.CLOSED:
                self.state = StreamState.FALLBACK_STATIC
                if is_final:
                    return await self._flush_fallback_static()
            return True

        return await self._flush_body_locked(is_final=is_final, _depth=_depth + 1)

    async def _finalize_stream(self) -> bool:
        """Finalize the active CardKit stream, shielded against Hermes's 5s stream timeout."""
        task = asyncio.create_task(self._finalize_stream_inner())
        self._bg_tasks.add(task)
        waiter_cancelled = False

        def _on_done(done_task: asyncio.Task[bool]) -> None:
            self._bg_tasks.discard(done_task)
            if done_task.cancelled() or not waiter_cancelled:
                return
            exc = done_task.exception()
            if exc is not None:
                logger.warning("[feishu_card2] Shielded finalize failed: %s", exc)

        task.add_done_callback(_on_done)
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            waiter_cancelled = True
            raise

    async def _best_effort_cleanup_card_before_fallback_locked(self) -> None:
        """Best-effort close streaming_mode and finalize status/panel/stop bar before sending static fallback."""
        if not self.card_id:
            return
        had_status = bool(self._status_notice)
        self._status_notice = ""
        self._approval_notice_active = False
        try:
            summary = (
                (_short_summary(self._last_sent_body) or t("stream_summary_completed", self.language))
                if self._last_sent_body
                else t("stream_summary_completed", self.language)
            )
            await self._close_streaming_mode(summary)
            await self._remove_stop_bar_locked()
            if self._panel_inserted or had_status or not self._status_deleted:
                await self._finalize_panel_after_close_locked()
            await self._clear_hidden_notice_and_finalize_footer_locked(compute_stats=False)
        except Exception as exc:
            logger.warning(
                "[feishu_card2] CardKit fallback cleanup failed for card=%s: %s",
                self.card_id,
                exc,
            )

    async def _finalize_stream_inner(self) -> bool:
        # Core closes the stream before it shows an approval/clarify prompt: not a completion.
        waiting = self._approval_prompt_open or self._clarify_in_flight
        async with self._card_lock:
            if self.state == StreamState.CLOSED:
                return True
            if self.state == StreamState.FALLBACK_STATIC or not self.card_id:
                await self._best_effort_cleanup_card_before_fallback_locked()
                ok = await self._flush_fallback_static()
                self._cancel_timers()
                return ok

            self.state = StreamState.FINALIZING
            # Push the final body FIRST so the user's answer lands immediately under tight timeouts.
            ok = await self._flush_body_locked(is_final=True)
            if self.state == StreamState.CLOSED:
                self._cancel_timers()
                return ok
            if not ok and self.state == StreamState.FALLBACK_STATIC:
                await self._best_effort_cleanup_card_before_fallback_locked()
                fb_ok = await self._flush_fallback_static()
                self._cancel_timers()
                return fb_ok

            self._status_notice = ""
            self._approval_notice_active = False
            # Async background subagents outlive this parent turn; show 🔄 instead of stuck ⏳.
            if self._active_subagents:
                self._had_background_subagent = True
            for sub_idx in self._active_subagents.values():
                if 0 <= sub_idx < len(self._tool_entries) and self._tool_entries[sub_idx].get("status") == "running":
                    self._tool_entries[sub_idx]["status"] = "background"

            seg = self._last_sent_body or self._render_body(self._current_raw_segment())
            summary = _short_summary(seg) or t("stream_summary_completed", self.language)
            await self._close_streaming_mode(summary)
            await self._remove_stop_bar_locked()
            await self._finalize_panel_after_close_locked()
            await self._clear_hidden_notice_and_finalize_footer_locked(compute_stats=self.footer_stats)
            self.state = StreamState.CLOSED
            self._cancel_timers()
            waiting = waiting or self._approval_prompt_open or self._clarify_in_flight
            if waiting:
                self._completion_notify_deferred = True
            else:
                self._schedule_completion_notify()
            return True

    def _schedule_completion_notify(self) -> None:
        """Optionally send an '@user' completion push after the card has closed, in its thread.

        Runs as a tracked background task with an 8s timeout so notification failures or slow
        Feishu responses never delay card finalization. Anchor resolution mirrors _send_card_reference.
        """
        try:
            if not self.completion_notify or self._interrupted or not self.chat_id:
                return
            if not (self.card_message_id or self.full_text.strip()):
                return
            elapsed_s = max(0.0, time.monotonic() - self._created_at)
            if elapsed_s < self.completion_notify_min_seconds:
                return
            duration_text = _format_stats_duration(elapsed_s) if elapsed_s >= 1.0 else ""
            suffix = (
                t("completion_notify_duration_suffix", self.language, duration=duration_text)
                if duration_text
                else ""
            )
            initiator = _safe_notify_open_id(self.initiator_id) or ""
            mention = f'<at user_id="{initiator}"></at> ' if initiator else ""
            text = f"{mention}{t('completion_notify_done', self.language)}{suffix}"

            anchor = (
                self.reply_to.strip()
                if (self.reply_to and self.reply_to.strip().startswith("om_"))
                else (
                    self.thread_id.strip()
                    if (self.thread_id and self.thread_id.strip().startswith("om_"))
                    else None
                )
            )
            transport = self.transport
            chat_id = self.chat_id
            thread_id = self.thread_id
            key_part = self.card_id or anchor or chat_id
            req_uuid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"fc2-complete:{key_part}"))
            if self.loop is not None and self.loop.is_running():
                loop = self.loop
            else:
                loop = asyncio.get_running_loop()
            payload = json.dumps({"text": text}, ensure_ascii=False)

            async def _send() -> None:
                try:
                    if anchor:
                        coro = transport.reply_message(
                            anchor,
                            "text",
                            payload,
                            reply_in_thread=bool(thread_id),
                            req_uuid=req_uuid,
                        )
                    else:
                        rid_type = "open_id" if chat_id.startswith("ou_") else "chat_id"
                        coro = transport.send_message(
                            chat_id,
                            "text",
                            payload,
                            receive_id_type=rid_type,
                            req_uuid=req_uuid,
                        )
                    res = await asyncio.wait_for(coro, timeout=8.0)
                    if not getattr(res, "ok", False):
                        logger.debug(
                            "[feishu_card2] completion notify rejected: code=%s",
                            getattr(res, "code", None),
                        )
                except Exception as exc:  # noqa: BLE001 - notify must never affect card delivery
                    logger.debug("[feishu_card2] completion notify failed: %s", exc)

            task = loop.create_task(_send())
            self._bg_tasks.add(task)
            task.add_done_callback(self._bg_tasks.discard)
        except Exception as exc:  # noqa: BLE001 - never break finalization
            logger.debug("[feishu_card2] completion notify schedule skipped: %s", exc)

    async def _flush_fallback_static(self) -> bool:
        """Level 2 & 3 fallback: send remaining text as static Card 2.0 chunks or plain text."""
        remaining_raw = self._current_raw_segment()
        committed = (
            _visible_prefix_len(self._last_committed_raw, remaining_raw)
            if self.card_id and self._last_sent_body
            else 0
        )
        if committed > 0:
            # The streaming card already shows this prefix: only send the uncommitted tail.
            head_raw = remaining_raw[:committed]
            tail_raw = remaining_raw[committed:]
            if not tail_raw.strip():
                remaining_raw = ""
            else:
                reopen = ""
                fence_state = _open_fence_state_at(head_raw)
                if fence_state is not None:
                    reopen = f"{fence_state[0]}{fence_state[1]}\n"
                else:
                    table_hdr = _active_table_header_at(head_raw, tail_raw)
                    if table_hdr is not None:
                        reopen = f"{table_hdr}\n"
                remaining_raw = f"{reopen}{tail_raw.lstrip(chr(10))}"
            if not remaining_raw:
                self._used_fallback_static = True
                self.card_id = None
                self.card_message_id = None
                self.state = StreamState.CLOSED
                return True
        remaining_raw = remaining_raw or " "
        worst_title = t("stream_cont_title", self.language, part=self._part_index + 99)

        def _static_probe(md_chunk: str) -> dict[str, Any]:
            return build_static_card(
                md_chunk,
                title=worst_title,
                summary=_short_summary(md_chunk),
                prepare_markdown=False,
                width_mode=self.card_width_mode,
            )

        chunks = split_markdown_for_cards(
            remaining_raw,
            max_bytes=self.max_card_bytes,
            card_factory=_static_probe,
            size_fn=measure_cardkit_create_bytes,
            render_fn=lambda s: self._render_body_static(s),
        )
        all_ok = True
        for idx, chunk in enumerate(chunks):
            title = (
                t("stream_cont_title", self.language, part=self._part_index + idx)
                if (self._part_index > 1 or idx > 0)
                else None
            )
            card = build_static_card(
                chunk, title=title, summary=_short_summary(chunk), prepare_markdown=False, width_mode=self.card_width_mode
            )
            card_json = json.dumps(card, ensure_ascii=False)
            try:
                if self._fallback_send_fn is not None:
                    sent_ok = await self._fallback_send_fn(self.chat_id, chunk, self.reply_to, card_json)
                else:
                    res = await self._send_card_reference(card_json)
                    sent_ok = res.ok
                    partial_attempted = False
                    if not sent_ok and getattr(res, "code", None) in _SIMPLIFIED_RETRY_CODES:
                        # Retry once with simplified card(s) (tables -> aligned code blocks, no
                        # mentions/tags) before plain text; re-split because table->code padding
                        # can exceed the CardKit payload limit.
                        simplified = prepare_card_markdown(
                            _PLUGIN_CHIP_ROW_RE.sub("", chunk), max_tables=0, escape_tags=True, allow_mentions=False
                        )
                        if simplified != chunk:
                            sub_chunks = split_markdown_for_cards(
                                simplified,
                                max_bytes=self.max_card_bytes,
                                card_factory=_static_probe,
                                size_fn=measure_cardkit_create_bytes,
                                render_fn=lambda s: s,
                            )
                            sent_ok = True
                            delivered = 0
                            for sub in sub_chunks:
                                sub_card = build_static_card(
                                    sub,
                                    title=title,
                                    summary=_short_summary(sub),
                                    prepare_markdown=False,
                                    width_mode=self.card_width_mode,
                                )
                                retry = await self._send_card_reference(json.dumps(sub_card, ensure_ascii=False))
                                if not retry.ok:
                                    sent_ok = False
                                    break
                                delivered += 1
                            if not sent_ok and delivered > 0:
                                # Partial delivery: send only the unsent remainder as text and
                                # never fall through to the full-chunk text fallback (which
                                # would duplicate already-delivered sub-chunks).
                                partial_attempted = True
                                remainder = "\n\n".join(sub_chunks[delivered:])
                                rem_res = await self._send_card_reference(
                                    json.dumps({"text": remainder}, ensure_ascii=False),
                                    msg_type="text",
                                )
                                sent_ok = rem_res.ok
                            elif sent_ok:
                                logger.warning(
                                    "[feishu_card2] Fallback static card rejected (code=%s); delivered simplified card",
                                    getattr(res, "code", None),
                                )
                    if not sent_ok and not partial_attempted:
                        text_res = await self._send_card_reference(
                            json.dumps({"text": chunk}, ensure_ascii=False),
                            msg_type="text",
                        )
                        sent_ok = text_res.ok
            except Exception as exc:
                logger.warning(
                    "[feishu_card2] Fallback static send failed for chunk %d/%d: %s",
                    idx + 1,
                    len(chunks),
                    exc,
                )
                sent_ok = False
            if not sent_ok:
                all_ok = False
        self._used_fallback_static = True
        self.card_id = None
        self.card_message_id = None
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
        if self.state in {StreamState.CLOSED, StreamState.FALLBACK_STATIC} or not self._panels_enabled:
            return
        cooldown_s = self._panel_retry_at - time.monotonic()
        if cooldown_s > 0:
            self._schedule_panel_flush(cooldown_s)
            return
        failures_before = self._cardkit_failures
        if self.panel_streaming_mode == "compact":
            await self._flush_compact_panel_locked()
        else:
            await self._flush_fixed_window_panel_locked()
        if self._cardkit_failures == failures_before:
            self._panel_failure_streak = 0
            return
        delay_s = min(_PANEL_FAILURE_COOLDOWN_S * (2**self._panel_failure_streak), _PANEL_FAILURE_COOLDOWN_MAX_S)
        self._panel_failure_streak = min(self._panel_failure_streak + 1, 8)
        self._panel_retry_at = time.monotonic() + delay_s
        self._schedule_panel_flush(delay_s)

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

        status_text = (
            prepare_card_markdown(
                self._format_compact_status_text() or " ", max_tables=0, allow_mentions=False, escape_tags=True
            )
            or " "
        )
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
        # Sanitize once here so batch_update partial updates, full panel rebuilds, and the
        # _live_* diff caches all carry the exact same CardKit-safe strings.
        tool_lines = [
            prepare_card_markdown(
                _format_tool_slot_line(entry), max_tables=0, allow_mentions=False, escape_tags=True
            )
            or " "
            for entry in visible_entries
        ]
        notice_text = prepare_card_markdown(
            " ".join(self._status_notice.split()), max_tables=0, allow_mentions=False, escape_tags=True
        ).strip()

        if not has_thinking and not tool_lines and not notice_text:
            if self._panel_inserted and self.card_id:
                res = await self._delete_element_safe(self._panel_outer_id())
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
            thinking_chars=self._thinking_trimmed_chars + len(raw_thinking),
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
                **self._panel_post_kwargs(),
                elements=[self._wrap_panel(panel)],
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
                if not self._status_deleted:
                    await self._delete_element_safe(EL_STATUS_PLACEHOLDER)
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
            if not self._status_deleted:
                await self._delete_element_safe(EL_STATUS_PLACEHOLDER)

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

    async def _finalize_panel_after_close_locked(
        self,
        *,
        budget_override: Optional[int] = None,
    ) -> None:
        """Replace live preview/status bar with the complete collapsed panel AFTER ``streaming_mode=False``."""
        if not self.card_id:
            return
        if not self._panels_enabled:
            if self._panel_inserted:
                if await self._delete_element_safe(self._panel_outer_id()):
                    self._panel_inserted = False
                    self._reset_live_panel_state()
            if not self._status_deleted:
                await self._delete_element_safe(EL_STATUS_PLACEHOLDER)
                self._status_deleted = True
            return
        thinking_md, tools_md = self._prepare_panel_sections(budget_override=budget_override)
        has_thinking = bool(self.show_thinking and thinking_md)
        has_tools = bool(tools_md)

        if not has_thinking and not has_tools:
            if self._panel_inserted:
                res = await self._delete_element_safe(self._panel_outer_id())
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
                    "params": self._panel_add_params([self._wrap_panel(final_panel)]),
                }
            )
            res = await self._batch_update_safe(actions)
            if res.ok:
                self._status_deleted = True
                self._panel_inserted = True
                return
            if getattr(res, "code", None) == ERR_BODY_TOO_LARGE and budget_override is None:
                smaller = min(self.panel_max_bytes // 2, 4096)
                logger.warning(
                    "[feishu_card2] CardKit compact finalize hit 200860; retrying with panel budget=%d",
                    smaller,
                )
                await self._finalize_panel_after_close_locked(budget_override=smaller)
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
                **self._panel_post_kwargs(),
                elements=[self._wrap_panel(final_panel)],
            )
            if res.ok:
                self._panel_inserted = True
        else:
            res = await self._put_element_safe(EL_THINKING_PANEL, final_panel)

        if not res.ok and getattr(res, "code", None) == ERR_BODY_TOO_LARGE and budget_override is None:
            smaller = min(self.panel_max_bytes // 2, 4096)
            logger.warning(
                "[feishu_card2] CardKit panel finalize hit 200860; retrying with panel budget=%d",
                smaller,
            )
            await self._finalize_panel_after_close_locked(budget_override=smaller)
            return

        if not res.ok:
            logger.warning(
                "[feishu_card2] CardKit panel finalize failed code=%s msg=%s",
                getattr(res, "code", None),
                getattr(res, "msg", ""),
            )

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

    async def _cardkit_request(
        self,
        method: str,
        uri: str,
        *,
        body: Optional[dict[str, Any]] = None,
        paths: Optional[dict[str, str]] = None,
        queries: Optional[list[tuple[str, str]]] = None,
        with_sequence: bool = True,
        include_uuid: bool = True,
    ) -> FeishuApiResult:
        """Execute a CardKit REST write with 300317 sequence, 200810 interacting, and transient 5xx/429 retries."""
        retried_seq = False
        retried_interacting = False
        transient_retries = 0
        transport_exc_retries = 0
        idempotent_method = method.upper() in ("PUT", "PATCH")
        retry_5xx = method.upper() in _IDEMPOTENT_RETRY_METHODS
        # One logical write = one uuid: CardKit dedupes replays (5xx/429/300317) by uuid.
        req_uuid = str(uuid.uuid4()) if include_uuid else None
        while True:
            await self._bucket.acquire()
            req_body = dict(body) if body is not None else {}
            if with_sequence:
                req_body["sequence"] = self._next_sequence()
            if req_uuid is not None:
                req_body["uuid"] = req_uuid
            try:
                res = await self.transport.request_json(
                    method,
                    uri,
                    paths=paths,
                    queries=queries,
                    body=req_body,
                )
            except Exception as exc:
                logger.warning("[feishu_card2] CardKit %s %s exception (%s): %s", method, uri, type(exc).__name__, exc)
                if idempotent_method and transport_exc_retries < _MAX_TRANSPORT_EXCEPTION_RETRIES:
                    delay_s = _TRANSPORT_EXCEPTION_RETRY_BASE_S * (2 ** transport_exc_retries)
                    transport_exc_retries += 1
                    logger.warning(
                        "[feishu_card2] CardKit %s %s transport exception; retrying (%d/%d) in %.2fs",
                        method, uri, transport_exc_retries, _MAX_TRANSPORT_EXCEPTION_RETRIES, delay_s,
                    )
                    await asyncio.sleep(delay_s)
                    continue
                self._cardkit_failures += 1
                return FeishuApiResult(ok=False, code=-1, msg=str(exc) or type(exc).__name__)
            if not getattr(res, "ok", False):
                code = getattr(res, "code", None)
                if idempotent_method and code == -1 and transport_exc_retries < _MAX_TRANSPORT_EXCEPTION_RETRIES:
                    delay_s = _TRANSPORT_EXCEPTION_RETRY_BASE_S * (2 ** transport_exc_retries)
                    transport_exc_retries += 1
                    logger.warning(
                        "[feishu_card2] CardKit %s %s transport code=-1 (msg=%s); retrying (%d/%d) in %.2fs",
                        method, uri, str(getattr(res, "msg", ""))[:80], transport_exc_retries, _MAX_TRANSPORT_EXCEPTION_RETRIES, delay_s,
                    )
                    await asyncio.sleep(delay_s)
                    continue
                if with_sequence and not retried_seq and code == ERR_SEQUENCE_CONFLICT:
                    retried_seq = True
                    self._sequence += 10
                    continue
                if not retried_interacting and code == ERR_CARD_INTERACTING:
                    retried_interacting = True
                    await asyncio.sleep(0.3)
                    continue
                if (
                    code in _TRANSIENT_GATEWAY_CODES
                    and (retry_5xx or code in _RATE_LIMIT_CODES)
                    and transient_retries < _MAX_TRANSIENT_RETRIES
                ):
                    delay_s = _TRANSIENT_RETRY_BASE_DELAY_S * (2**transient_retries)
                    transient_retries += 1
                    logger.warning(
                        "[feishu_card2] CardKit %s %s transient code=%s; retrying (%d/%d) in %.2fs",
                        method,
                        uri,
                        code,
                        transient_retries,
                        _MAX_TRANSIENT_RETRIES,
                        delay_s,
                    )
                    await asyncio.sleep(delay_s)
                    continue
                if method != "DELETE":  # housekeeping deletes retry on the next flush
                    self._cardkit_failures += 1
            return res

    async def _patch_element_content_with_retry(self, element_id: str, content: str) -> str:
        """Non-streaming in-place content PATCH (300317 & 200810 retry handled in _cardkit_request)."""
        res = await self._patch_element_safe(element_id, {"content": content})
        if res.ok:
            self._last_put_failed_code = None
            return "ok"
        self._last_put_failed_code = getattr(res, "code", None)
        if res.code == ERR_BODY_TOO_LARGE:
            return "rollover"
        logger.warning(
            "[feishu_card2] CardKit PATCH content failed element=%s code=%s msg=%s",
            element_id,
            getattr(res, "code", None),
            getattr(res, "msg", ""),
        )
        return "fallback"

    async def _put_content_with_recovery(self, element_id: str, content: str) -> str:
        """Returns 'ok', 'rollover', or 'fallback'."""
        self._last_put_failed_code = None
        if self._streaming_closed_by_server:
            return await self._patch_element_content_with_retry(element_id, content)

        res = await self._put_content_simple(element_id, content)
        if res.ok:
            return "ok"

        if _is_streaming_mode_closed_error(res):
            original_res = res
            reopened = await self._patch_settings_safe(
                streaming_mode=True,
                summary=_short_summary(content) or t("stream_summary_continuing", self.language),
            )
            if reopened:
                retry = await self._put_content_simple(element_id, content)
                if retry.ok:
                    return "ok"
            patch_result = await self._patch_element_content_with_retry(element_id, content)
            if patch_result == "ok":
                self._streaming_closed_by_server = True
                logger.info(
                    "[feishu_card2] CardKit streaming mode closed by server; switched to in-place PATCH updates element=%s (code=%s)",
                    element_id,
                    getattr(original_res, "code", None),
                )
                return "ok"
            if patch_result == "rollover":
                return "rollover"
            if original_res.code == ERR_STREAM_TIMEOUT_CLOSED:
                self._last_put_failed_code = ERR_STREAM_TIMEOUT_CLOSED
                return "rollover"
            self._last_put_failed_code = getattr(original_res, "code", None)
            logger.warning(
                "[feishu_card2] CardKit streaming mode closed and in-place PATCH failed element=%s code=%s msg=%s; falling back to static",
                element_id,
                getattr(original_res, "code", None),
                getattr(original_res, "msg", ""),
            )
            return "fallback"

        self._last_put_failed_code = getattr(res, "code", None)
        if res.code == ERR_BODY_TOO_LARGE:
            return "rollover"

        if res.code == -1:
            # Transport/network failure persisted through PUT retries; try one in-place PATCH rescue on the same card.
            patch_result = await self._patch_element_content_with_retry(element_id, content)
            if patch_result in ("ok", "rollover"):
                return patch_result

        if res.code in {ERR_CARD_INTERACTING, ERR_CARD_STREAMING_CLOSED} or not res.ok:
            logger.warning(
                "[feishu_card2] CardKit content update unrecoverable (code=%s msg=%s), falling back to static",
                res.code,
                res.msg,
            )
            return "fallback"

        return "ok"

    async def _put_content_simple(self, element_id: str, content: str) -> Any:
        assert self.card_id is not None
        return await self._cardkit_request(
            "PUT",
            "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content",
            paths={"card_id": self.card_id, "element_id": element_id},
            body={"content": content},
        )

    async def _put_element_safe(self, element_id: str, element: dict[str, Any]) -> Any:
        assert self.card_id is not None
        return await self._cardkit_request(
            "PUT",
            "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id",
            paths={"card_id": self.card_id, "element_id": element_id},
            body={"element": json.dumps(element, ensure_ascii=False)},
        )

    async def _patch_element_safe(self, element_id: str, partial_element: dict[str, Any]) -> Any:
        assert self.card_id is not None
        return await self._cardkit_request(
            "PATCH",
            "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id",
            paths={"card_id": self.card_id, "element_id": element_id},
            body={"partial_element": json.dumps(partial_element, ensure_ascii=False)},
        )

    async def _batch_update_safe(self, actions: list[dict[str, Any]]) -> Any:
        assert self.card_id is not None
        return await self._cardkit_request(
            "POST",
            "/open-apis/cardkit/v1/cards/:card_id/batch_update",
            paths={"card_id": self.card_id},
            body={"actions": json.dumps(actions, ensure_ascii=False)},
        )

    async def _post_elements_safe(
        self,
        *,
        target_element_id: str,
        elements: list[dict[str, Any]],
        insert_type: str = "insert_before",
    ) -> Any:
        assert self.card_id is not None
        return await self._cardkit_request(
            "POST",
            "/open-apis/cardkit/v1/cards/:card_id/elements",
            paths={"card_id": self.card_id},
            body={
                "type": insert_type,
                "target_element_id": target_element_id,
                "elements": json.dumps(elements, ensure_ascii=False),
            },
        )

    async def _delete_element_safe(self, element_id: str) -> bool:
        if not self.card_id:
            return False
        # sequence MUST live in JSON body (putting in URL query fails with ErrCode 9499).
        res = await self._cardkit_request(
            "DELETE",
            "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id",
            paths={"card_id": self.card_id, "element_id": element_id},
            body={},
            include_uuid=False,
        )
        if res.ok and element_id == EL_STATUS_PLACEHOLDER:
            self._status_deleted = True
        if res.ok and element_id == EL_STOP_BAR:
            self._stop_bar_present = False
        return res.ok

    async def _patch_settings_safe(self, *, streaming_mode: bool, summary: str) -> bool:
        if not self.card_id:
            return False
        settings_str = build_settings_payload(
            streaming_mode=streaming_mode,
            summary=summary,
            lang=self.language,
            width_mode=self.card_width_mode,
        )
        res = await self._cardkit_request(
            "PATCH",
            "/open-apis/cardkit/v1/cards/:card_id/settings",
            paths={"card_id": self.card_id},
            body={"settings": settings_str},
        )
        if not res.ok:
            logger.warning(
                "[feishu_card2] CardKit settings patch failed code=%s msg=%s",
                res.code,
                res.msg,
            )
        return res.ok

    async def _close_streaming_mode(self, summary: str) -> None:
        """Turn streaming mode off for a card that is done, retrying in the background if needed."""
        if await self._patch_settings_safe(streaming_mode=False, summary=summary) or not self.card_id:
            return
        task = asyncio.create_task(self._retry_close_streaming(self.card_id, self._sequence, summary))
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)

    async def _retry_close_streaming(self, card_id: str, last_sequence: int, summary: str) -> None:
        settings = build_settings_payload(
            streaming_mode=False,
            summary=summary,
            lang=self.language,
            width_mode=self.card_width_mode,
        )
        for delay_s in _SETTINGS_CLOSE_RETRY_DELAYS_S:
            await asyncio.sleep(delay_s)
            res: Optional[FeishuApiResult] = None
            if card_id == self.card_id:
                async with self._card_lock:
                    if card_id == self.card_id:
                        res = await self._cardkit_request(
                            "PATCH",
                            "/open-apis/cardkit/v1/cards/:card_id/settings",
                            paths={"card_id": card_id},
                            body={"settings": settings, "sequence": self._next_sequence()},
                            with_sequence=False,
                        )
            if res is None:
                # Rolled over or detached: skip past the writes that followed the failure.
                last_sequence += 100
                res = await self._cardkit_request(
                    "PATCH",
                    "/open-apis/cardkit/v1/cards/:card_id/settings",
                    paths={"card_id": card_id},
                    body={"settings": settings, "sequence": last_sequence},
                    with_sequence=False,
                )
            if res.ok:
                return
        logger.warning("[feishu_card2] card=%s may still show as generating: settings retries failed", card_id)

    def _schedule_body_flush(self, delay_s: float) -> None:
        if self._pending_flush_task is not None and not self._pending_flush_task.done():
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return

        async def _delayed() -> None:
            try:
                await asyncio.sleep(max(0.01, delay_s))
                # Release our own slot so a rate-limited flush inside _flush_body_once() can reschedule.
                if self._pending_flush_task is asyncio.current_task():
                    self._pending_flush_task = None
                await self._flush_body_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("[feishu_card2] Delayed body flush error: %s", exc)

        self._pending_flush_task = loop.create_task(_delayed())

    def _schedule_panel_flush(self, delay_s: float) -> None:
        if self._pending_panel_task is not None and not self._pending_panel_task.done():
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return

        async def _delayed() -> None:
            try:
                await asyncio.sleep(max(0.01, delay_s))
                # Only the wait is cancellable. Cancelling a request already sent leaves the
                # server updated and ``_panel_inserted`` stale, so the final panel write fails.
                # The card lock still orders this flush before finalize.
                task = asyncio.current_task()
                if task is not None and self._pending_panel_task is task:
                    self._pending_panel_task = None
                    self._bg_tasks.add(task)
                    task.add_done_callback(self._bg_tasks.discard)
                async with self._card_lock:
                    await self._flush_panel_locked()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("[feishu_card2] Delayed panel flush error: %s", exc)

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
        self._reconcile_targets.clear()
        for task in list(self._reconcile_tasks):
            if not task.done():
                task.cancel()
        self._reconcile_tasks.clear()


class CardStreamManager:
    """Manages active CardStreamSession instances across chats/threads for an adapter."""

    def __init__(self, adapter: Any, registry: Any) -> None:
        self._adapter = adapter
        self._registry = registry
        self._sessions: dict[tuple[str, str], CardStreamSession] = {}
        self._turn_sessions: dict[str, CardStreamSession] = {}
        self._pending_final_cards: dict[tuple[str, str], CardStreamSession] = {}
        self._pending_final_timers: dict[tuple[str, str], asyncio.Task[Any]] = {}
        # Recently finalized stream cards (runtime footer attachment after finalize):
        # ``(chat_id, thread_id) -> (session, monotonic finalize time)``.
        self._recent_final_cards: OrderedDict[tuple[str, str], tuple[CardStreamSession, float]] = OrderedDict()
        # Cards closed at a prompt boundary that still owe their completion notice.
        self._deferred_notify: OrderedDict[tuple[str, str], CardStreamSession] = OrderedDict()
        self._deferred_notify_at: dict[tuple[str, str], float] = {}

    def _track_deferred_notify(self, key: tuple[str, str], session: CardStreamSession) -> None:
        if getattr(session, "_completion_notify_deferred", False):
            self._deferred_notify[key] = session
            self._deferred_notify_at[key] = time.monotonic()
            while len(self._deferred_notify) > _MAX_RECENT_FINAL_CARDS:
                evicted_key, _ = self._deferred_notify.popitem(last=False)
                self._deferred_notify_at.pop(evicted_key, None)
            return
        owed = self._deferred_notify.get(key)
        # A later card of the same session finished the turn and sends its own notice.
        if owed is not None and getattr(session, "card_id", None) and not _owned_by_other(
            owed, _owner_session_key(session)
        ):
            self._deferred_notify.pop(key, None)
            self._deferred_notify_at.pop(key, None)

    def notify_after_final_send(
        self, chat_id: str, *, thread_id: Optional[str] = None, reply_to: Optional[str] = None
    ) -> None:
        """Send the completion notice owed by a turn whose answer went out through ``send()``."""
        key = self._key(chat_id, thread_id)
        session = self._deferred_notify.get(key)
        caller_key = _current_session_key()
        if session is None or not _final_send_belongs_to(session, reply_to, caller_key):
            return
        self._deferred_notify.pop(key, None)
        self._deferred_notify_at.pop(key, None)
        session._schedule_completion_notify()

    def _key(self, chat_id: str, thread_id: Optional[str]) -> tuple[str, str]:
        return (chat_id, thread_id or "")

    def _touch_registry_session(self, session: Optional[CardStreamSession]) -> None:
        if session is None:
            return
        touch = getattr(self._registry, "touch_stream", None)
        if callable(touch):
            touch(session)

    def _prune_stale_sessions(self, *, ttl_s: float = _SESSION_IDLE_TTL_S) -> None:
        """Evict idle/abandoned stream sessions that never received ``finalize=True``.

        Both ``ttl_s`` and ``hard_ttl_s = max(ttl_s * 4, 2 * 3600)`` are measured from last
        activity (``_last_activity_at``, falling back to ``_created_at``), so heartbeats keep
        genuinely active long tasks alive. ``hard_ttl_s`` is a ceiling on inactivity for
        busy/approval-parked sessions: once exceeded, stuck running-tool or approval flags
        (e.g. after TurnContextRegistry evicts the turn) can no longer exempt the session.
        """
        now = time.monotonic()
        hard_ttl_s = max(ttl_s * 4, 2 * 3600.0)

        def _expired(sess: Any) -> bool:
            if sess.state == StreamState.CLOSED:
                return True
            last_act = getattr(sess, "_last_activity_at", getattr(sess, "_created_at", now))
            age_s = now - last_act
            if age_s > hard_ttl_s:
                return True
            if age_s <= ttl_s:
                return False
            # A long tool run or a pending approval is a paused turn, not an abandoned one.
            running_tools = any(bool(q) for q in (getattr(sess, "_active_tools", None) or {}).values())
            return not (running_tools or getattr(sess, "awaiting_approval_resume", False))

        # A main session can appear in both _sessions and _turn_sessions: close it only once.
        seen_ids: set[int] = set()
        to_close: list[Any] = []
        for key, sess in list(self._sessions.items()):
            if _expired(sess):
                if self._sessions.get(key) is sess:
                    self._sessions.pop(key, None)
                if id(sess) not in seen_ids:
                    seen_ids.add(id(sess))
                    to_close.append(sess)

        # Turn-only concurrent sessions intentionally do not occupy a slot in self._sessions;
        # prune them by CLOSED state or TTL only (never by absence from _sessions).
        turn_map = self.__dict__.get("_turn_sessions")
        if turn_map:
            for tid, tsess in list(turn_map.items()):
                if _expired(tsess):
                    if turn_map.get(tid) is tsess:
                        turn_map.pop(tid, None)
                    if id(tsess) not in seen_ids:
                        seen_ids.add(id(tsess))
                        to_close.append(tsess)

        for sess in to_close:
            self._close_pruned_session(sess)
            self._registry.unregister_stream(sess)

        # Sweep expired entries in recent_final_cards and deferred_notify so finished sessions do not linger.
        for key, (_sess, finalized_at) in list(self._recent_final_cards.items()):
            if now - finalized_at > RECENT_FOOTER_WINDOW_S:
                self._recent_final_cards.pop(key, None)
        for key in list(self._deferred_notify.keys()):
            ts = self._deferred_notify_at.get(key)
            if ts is not None and now - ts > ttl_s:
                self._deferred_notify.pop(key, None)
                self._deferred_notify_at.pop(key, None)

    def _close_pruned_session(self, sess: Any) -> None:
        """Really close an evicted card (streaming_mode, stop bar, panel) under its lock in the background."""
        sess._cancel_timers()
        # Mark interrupted synchronously so an in-flight _create_initial_card() cannot revive
        # the session to STREAMING after this prune, even when card_id is still None.
        sess._interrupted = True
        if sess.state == StreamState.CLOSED:
            return
        bg_tasks = getattr(sess, "_bg_tasks", None)
        if getattr(sess, "card_id", None) and bg_tasks is not None:
            try:
                task = asyncio.get_running_loop().create_task(sess.interrupt())
            except RuntimeError:
                task = None
            if task is not None:
                bg_tasks.add(task)

                def _on_done(done_task: asyncio.Task[Any]) -> None:
                    bg_tasks.discard(done_task)
                    if not done_task.cancelled():
                        exc = done_task.exception()
                        if exc is not None:
                            logger.warning("[feishu_card2] Pruned session interrupt failed: %s", exc)

                task.add_done_callback(_on_done)
                return
        sess.state = StreamState.CLOSED

    async def close_all(self) -> None:
        """Shut down all active/parked sessions, cancel timers, and unregister cleanly on disconnect."""
        for key in list(self._pending_final_timers.keys()):
            self._cancel_pending_final_timer(key)
        self._pending_final_timers.clear()

        seen_ids: set[int] = set()
        sessions_to_close: list[CardStreamSession] = []
        turn_map = self.__dict__.get("_turn_sessions") or {}
        for sess in list(self._sessions.values()) + list(self._pending_final_cards.values()) + list(turn_map.values()):
            if id(sess) not in seen_ids:
                seen_ids.add(id(sess))
                sessions_to_close.append(sess)

        recent_sessions = [sess for sess, _ in self._recent_final_cards.values()]
        self._sessions.clear()
        self._pending_final_cards.clear()
        self._recent_final_cards.clear()
        self._deferred_notify.clear()
        self._deferred_notify_at.clear()
        if "_turn_sessions" in self.__dict__:
            self._turn_sessions.clear()

        for sess in sessions_to_close:
            sess._cancel_timers()
            self._registry.unregister_stream(sess)
            if (sess.state not in {StreamState.IDLE, StreamState.CLOSED} and sess.card_id) or sess.state == StreamState.CREATING:
                try:
                    await sess.interrupt()
                except Exception as exc:
                    logger.debug("[feishu_card2] Stream close_all interrupt skipped: %s", exc)
                    sess._interrupted = True
                    sess.state = StreamState.CLOSED
            else:
                sess._interrupted = True
                sess.state = StreamState.CLOSED
            bg_tasks = list(getattr(sess, "_bg_tasks", ()))
            for task in bg_tasks:
                if not task.done():
                    task.cancel()
            if bg_tasks:
                await asyncio.gather(*bg_tasks, return_exceptions=True)

        for sess in recent_sessions:
            if id(sess) in seen_ids:
                continue
            bg_tasks = list(getattr(sess, "_bg_tasks", ()))
            for task in bg_tasks:
                if not task.done():
                    task.cancel()
            if bg_tasks:
                await asyncio.gather(*bg_tasks, return_exceptions=True)

    def _record_recent_final_card(self, session: CardStreamSession) -> None:
        """Remember a finalized stream card so a trailing unflagged footer send can find it."""
        if getattr(session, "_used_fallback_static", False) or not getattr(session, "card_id", None):
            return
        chat_id = getattr(session, "chat_id", "")
        thread_id = getattr(session, "thread_id", None)
        now = time.monotonic()
        for key, (_sess, ts) in list(self._recent_final_cards.items()):
            if now - ts > RECENT_FOOTER_WINDOW_S:
                self._recent_final_cards.pop(key, None)
        rkey = self._key(chat_id, thread_id)
        self._recent_final_cards[rkey] = (session, now)
        self._recent_final_cards.move_to_end(rkey)
        while len(self._recent_final_cards) > _MAX_RECENT_FINAL_CARDS:
            self._recent_final_cards.popitem(last=False)

    async def capture_unflagged_footer(
        self,
        chat_id: str,
        text: str,
        *,
        thread_id: str | None = None,
    ) -> str | None:
        """Attach an unflagged Hermes runtime footer send to the just-finalized card.

        Pre-flag cores deliver the footer as a plain ``adapter.send()`` right after the
        reply card finalizes. Returns the captured card's ``message_id`` (``""`` when the
        card carries none) on success, or ``None`` when no eligible card exists in the
        window, the card already captured a footer, or the ``footer_note`` write failed —
        the caller then falls back to a normal send so the footer is never lost.
        """
        key = self._key(chat_id, thread_id)
        entry = self._recent_final_cards.get(key)
        if entry is None:
            return None
        session, finalized_at = entry
        if time.monotonic() - finalized_at > RECENT_FOOTER_WINDOW_S:
            self._recent_final_cards.pop(key, None)
            return None
        capture_lock = getattr(session, "_footer_capture_lock", None)
        if capture_lock is None:
            capture_lock = asyncio.Lock()
            session._footer_capture_lock = capture_lock
        async with capture_lock:
            if getattr(session, "_unflagged_footer_captured", False):
                return None
            try:
                ok = await session.set_footer_note(text)
            except Exception as exc:  # noqa: BLE001 - a failed capture must fall back, not raise
                logger.warning("[feishu_card2] Unflagged footer capture failed (chat=%s): %s", chat_id, exc)
                return None
            if not ok:
                return None
            session._unflagged_footer_captured = True
            return session.card_message_id or ""

    def _cancel_pending_final_timer(self, key: tuple[str, str]) -> None:
        task = self._pending_final_timers.pop(key, None)
        if task is not None and not task.done():
            task.cancel()

    async def _flush_stale_pending_final(self, key: tuple[str, str], *, caller_key: str | None = None) -> None:
        stale = self._pending_final_cards.get(key)
        if stale is None:
            self._cancel_pending_final_timer(key)
            return
        effective_caller = _current_session_key() if caller_key is None else caller_key
        if _owned_by_other(stale, effective_caller):
            # Another session's parked card is still waiting for its own final send: leave both
            # the card and its fallback timer untouched.
            return
        self._cancel_pending_final_timer(key)
        if self._pending_final_cards.get(key) is stale:
            self._pending_final_cards.pop(key, None)
            if stale.state == StreamState.STREAMING:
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
                # ``record_tool_end`` drains inner queues but leaves empty lists as keys, so
                # check non-empty queues (not dict truthiness) before treating tools as running.
                _has_running_tools = any(bool(q) for q in (getattr(session, "_active_tools", None) or {}).values())
                _last_act = getattr(session, "_last_activity_at", getattr(session, "_created_at", None))
                _idle_expired = _last_act is not None and (time.monotonic() - float(_last_act) > _SESSION_IDLE_TTL_S)
                if (
                    session.state == StreamState.STREAMING
                    and not _idle_expired
                    and (_has_running_tools or getattr(session, "awaiting_approval_resume", False))
                ):
                    # Turn is paused on tools or approval, not finished: re-check after a fresh window.
                    self._schedule_pending_final_fallback(key, session, delay_s=delay_s)
                    return
                self._pending_final_cards.pop(key, None)
                self._pending_final_timers.pop(key, None)
                if session.state == StreamState.STREAMING:
                    try:
                        await session.handle_frame("✅", finalize=True)
                    except Exception as exc:
                        session._cancel_timers()
                        session.state = StreamState.CLOSED
                        logger.warning("[feishu_card2] Pending-final fallback close failed: %s", exc)

        self._pending_final_timers[key] = loop.create_task(_timeout_close())

    def _claim_session_for_turn(
        self, session: Optional[CardStreamSession], turn_id: Optional[str]
    ) -> Optional[CardStreamSession]:
        """Bind an active stream session to ``turn_id`` when provided, refusing cross-turn sharing.

        Anonymous frames without ``turn_id`` keep legacy behavior. Approval-parked sessions may
        rebind to the resuming ``turn_id`` so approval continuation reuses the same card.
        """
        if session is None:
            return None
        if not turn_id:
            return session
        turn_map = self.__dict__.setdefault("_turn_sessions", {})
        owner = getattr(session, "_owner_turn_id", None)
        if owner and owner != turn_id:
            if not getattr(session, "awaiting_approval_resume", False):
                return None
            # Approval resume continues the SAME Hermes session; in a non-topic group every user's
            # session shares this route key, so another session must never take the card over.
            if _owned_by_other(session, _current_session_key()):
                return None
            session._owner_turn_id = turn_id
        else:
            session._owner_turn_id = turn_id
        turn_map[turn_id] = session
        return session

    async def handle_stream_frame(
        self,
        text: str,
        *,
        finalize: bool = False,
        chat_id: Optional[str] = None,
        reply_to: Optional[str] = None,
        turn_id: Optional[str] = None,
        thread_id: Optional[str] = None,
    ) -> bool:
        if not chat_id or self._adapter.transport is None:
            return False

        self._prune_stale_sessions()
        lookup_thread = getattr(self._adapter, "lookup_thread_for_reply", None)
        if callable(lookup_thread):
            try:
                thread_id = lookup_thread(reply_to, explicit_thread_id=thread_id)
            except TypeError:
                thread_id = thread_id or lookup_thread(reply_to)
        key = self._key(chat_id, thread_id)
        caller_key = _current_session_key()

        def _lookup_route_session() -> Optional[CardStreamSession]:
            # For a known ``turn_id`` search the whole route (including concurrent turn-only
            # cards that never occupied ``_sessions[key]``) so approval resume under a new
            # ``turn_id`` reclaims its own card and never takes another session's card.
            if not turn_id:
                cand = self._sessions.get(key)
                if cand is not None and caller_key and _owned_by_other(cand, caller_key):
                    return None
                return self._claim_session_for_turn(cand, turn_id)
            candidates = [
                cand
                for cand in self._route_sessions(key)
                if cand.state != StreamState.CLOSED and not (caller_key and _owned_by_other(cand, caller_key))
            ]
            candidates.sort(key=lambda cand: bool(caller_key) and _owner_session_key(cand) != caller_key)
            for cand in candidates:
                claimed = self._claim_session_for_turn(cand, turn_id)
                if claimed is not None and claimed.state != StreamState.CLOSED:
                    return claimed
            return None

        own = (
            self._claim_session_for_turn(self.__dict__.get("_turn_sessions", {}).get(turn_id), turn_id)
            if turn_id
            else None
        )
        if own is not None and caller_key and _owned_by_other(own, caller_key):
            own = None
        if own is not None and own.state != StreamState.CLOSED and own.chat_id == chat_id:
            session = own
            if session.thread_id and thread_id != session.thread_id:
                thread_id = session.thread_id
                key = self._key(chat_id, thread_id)
        else:
            session = _lookup_route_session()

        if session is None or session.state == StreamState.CLOSED:
            await self._flush_stale_pending_final(key, caller_key=caller_key)
            # Re-check after await in case a concurrent frame already created a session for this key.
            session = _lookup_route_session()

        if session is None or session.state == StreamState.CLOSED:
            if not reply_to:
                pop_anchor = getattr(self._registry, "pop_subagent_reply_anchor", None)
                if callable(pop_anchor):
                    anchored = pop_anchor(chat_id, thread_id)
                    if anchored:
                        reply_to = anchored
                        if not thread_id:
                            new_thread_id = self._adapter.lookup_thread_for_reply(reply_to)
                            if new_thread_id:
                                thread_id = new_thread_id
                                key = self._key(chat_id, thread_id)
                                await self._flush_stale_pending_final(key, caller_key=caller_key)
                                existing = _lookup_route_session()
                                if existing is not None and existing.state != StreamState.CLOSED:
                                    session = existing

        if session is None or session.state == StreamState.CLOSED:
            settings = self._adapter.behavior_settings
            initiator_id = _resolve_card2_session_initiator(self._adapter, reply_to)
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
                footer_stats=settings.footer_stats,
                show_stop_button=getattr(settings, "show_stop_button", True),
                throttle_ms=settings.throttle_ms,
                thinking_throttle_ms=settings.panel_throttle_ms,
                language=settings.language,
                tool_preview_chars=settings.tool_preview_chars,
                tool_preview_max_params=settings.tool_preview_max_params,
                tool_timeline_max_entries=settings.tool_timeline_max_entries,
                thinking_max_chars=settings.thinking_max_chars,
                panel_streaming_mode=settings.panel_streaming_mode,
                panels_position=getattr(settings, "panels_position", "top"),
                panel_width=getattr(settings, "panel_width", "full"),
                card_width_mode=getattr(settings, "card_width_mode", "fill"),
                inline_tool_chips=getattr(settings, "inline_tool_chips", False),
                thinking_preview_lines=settings.thinking_preview_lines,
                fallback_send_fn=_fallback_send,
                on_card_created=getattr(self._adapter, "remember_message_thread", None),
                initiator_id=initiator_id,
                loop=loop,
                completion_notify=getattr(settings, "completion_notify", False),
                completion_notify_min_seconds=getattr(settings, "completion_notify_min_seconds", 0),
                mention_resolver=(
                    _make_throttled_mention_resolver(
                        getattr(self._adapter, "mention_snapshot", None), chat_id=chat_id
                    )
                    if getattr(settings, "resolve_user_names", True)
                    else None
                ),
            )
            session._owner_session_key = _current_session_key()
            owed = self._deferred_notify.get(key)
            if (
                owed is not None
                and turn_id
                and getattr(owed, "_owner_turn_id", None) != turn_id
                and not _owned_by_other(owed, session._owner_session_key)
            ):
                self._deferred_notify.pop(key, None)
            occupied = self._sessions.get(key)
            if (
                occupied is None
                or occupied.state == StreamState.CLOSED
                or not turn_id
                or getattr(occupied, "_owner_turn_id", None) in (None, turn_id)
                or (
                    getattr(occupied, "awaiting_approval_resume", False)
                    and not _owned_by_other(occupied, session._owner_session_key)
                )
            ):
                self._sessions[key] = session
            if turn_id:
                session._owner_turn_id = turn_id
                self.__dict__.setdefault("_turn_sessions", {})[turn_id] = session
            try:
                self._registry.register_stream(
                    session,
                    chat_id=chat_id,
                    thread_id=thread_id,
                    reply_to=reply_to,
                    turn_id=turn_id,
                )
            except TypeError:
                self._registry.register_stream(
                    session,
                    chat_id=chat_id,
                    thread_id=thread_id,
                    reply_to=reply_to,
                )

        self._touch_registry_session(session)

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
                if session.can_accept_status_notice():
                    session.awaiting_approval_resume = True
                    session._approval_notice_active = True
                    if await session.set_status_notice(stripped):
                        return True
                    session.awaiting_approval_resume = False
                    session._approval_notice_active = False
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
                    if self._sessions.get(key) is session:
                        self._sessions.pop(key, None)
                    self._registry.unregister_stream(session)
                    slot_owner = self._pending_final_cards.get(key)
                    if slot_owner is None or slot_owner is session or not _owned_by_other(slot_owner, caller_key):
                        if slot_owner is not None and slot_owner is not session:
                            await self._flush_stale_pending_final(key, caller_key=caller_key)
                        else:
                            self._cancel_pending_final_timer(key)
                        post_owner = self._pending_final_cards.get(key)
                        if post_owner is None or post_owner is session or not _owned_by_other(post_owner, caller_key):
                            self._pending_final_cards[key] = session
                            self._schedule_pending_final_fallback(key, session)
                            logger.info(
                                "[feishu_card2] Parked stream card (%s) for final-send adoption (chat=%s, thread=%s)",
                                session.card_id,
                                chat_id,
                                thread_id or "",
                            )
                            return True
                    # Another session owns the parked slot on this shared route: leave its card
                    # and timer intact and finalize our card directly below instead of evicting it.

        try:
            ok = await session.handle_frame(text, finalize=finalize)
        except Exception:
            if finalize:
                session._cancel_timers()
                session.state = StreamState.CLOSED
            raise
        finally:
            if finalize or session.state == StreamState.CLOSED:
                if self._sessions.get(key) is session:
                    self._sessions.pop(key, None)
                skey = self._key(chat_id, session.thread_id)
                if skey != key and self._sessions.get(skey) is session:
                    self._sessions.pop(skey, None)
                turn_map = self.__dict__.get("_turn_sessions")
                if turn_map:
                    for tid, tsess in list(turn_map.items()):
                        if tsess is session:
                            turn_map.pop(tid, None)
                self._registry.unregister_stream(session)
                self._record_recent_final_card(session)
                self._track_deferred_notify(key, session)
        return ok

    def get_active_session_for_stop(
        self,
        chat_id: str,
        *,
        thread_id: Optional[str] = None,
        card_message_id: Optional[str] = None,
    ) -> Optional[CardStreamSession]:
        """Return the active or parked session for exact ``(chat_id, thread_id)`` matching ``card_message_id``."""
        key = self._key(chat_id, thread_id)
        expected_mid = (card_message_id or "").strip()
        candidates = [self._sessions.get(key), self._pending_final_cards.get(key)]
        if expected_mid:  # a card's message_id is unique: concurrent turn-only cards are eligible too
            candidates += self._route_sessions(key)
        for candidate in candidates:
            if candidate is None or candidate.state == StreamState.CLOSED:
                continue
            cand_mid = str(getattr(candidate, "card_message_id", "") or "").strip()
            if expected_mid and cand_mid != expected_mid:
                continue
            return candidate
        return None

    async def interrupt_for_chat(
        self,
        chat_id: str,
        thread_id: Optional[str] = None,
        reason: Optional[str] = None,
        *,
        expected_card_message_id: Optional[str] = None,
        session_key: Optional[str] = None,
    ) -> None:
        """Interrupt the card(s) on ``(chat_id, thread_id)``.

        ``session_key`` (the interrupted Hermes session) narrows the target to that session's
        cards: a non-topic group shares one route key across users, so ``/stop`` from one user must
        not close another user's card. Cards opened without an owner keep route-key matching.
        """
        key = self._key(chat_id, thread_id)
        expected_mid = (expected_card_message_id or "").strip()
        owner_key = (session_key or "").strip()

        def _eligible(sess: Any) -> bool:
            cand_mid = str(getattr(sess, "card_message_id", "") or "").strip()
            if expected_mid and cand_mid != expected_mid:
                return False
            return not (owner_key and _owned_by_other(sess, owner_key))

        if owner_key or expected_mid:
            # Concurrent turn-only cards never occupy ``_sessions[key]``; reach them directly.
            primary = self._sessions.get(key)
            for sess in self._route_sessions(key):
                if sess is primary or sess is self._pending_final_cards.get(key):
                    continue
                if not _eligible(sess) or (owner_key and _owner_session_key(sess) != owner_key):
                    continue
                self._drop_turn_session(sess)
                try:
                    await sess.interrupt(reason=reason)
                finally:
                    self._registry.unregister_stream(sess)

        owed = self._deferred_notify.get(key)
        if owed is not None and _eligible(owed) and not expected_mid:
            self._deferred_notify.pop(key, None)

        def _pop_recent_final_if_eligible() -> None:
            entry = self._recent_final_cards.get(key)
            if entry is not None and _eligible(entry[0]):
                self._recent_final_cards.pop(key, None)

        pending = self._pending_final_cards.get(key)
        if pending is not None and _eligible(pending):
            self._cancel_pending_final_timer(key)
            if self._pending_final_cards.get(key) is pending:
                self._pending_final_cards.pop(key, None)
            _pop_recent_final_if_eligible()
            await pending.interrupt(reason=reason)

        session = self._sessions.get(key)
        if session is not None:
            if _eligible(session):
                if self._sessions.get(key) is session:
                    self._sessions.pop(key, None)
                self._drop_turn_session(session)
                _pop_recent_final_if_eligible()
                try:
                    await session.interrupt(reason=reason)
                finally:
                    self._registry.unregister_stream(session)
        elif not expected_mid:
            _pop_recent_final_if_eligible()

    def has_active_session(self, chat_id: str, thread_id: Optional[str] = None) -> bool:
        # State-only predicate: panel visibility flags must not mute body-level callers
        # (e.g. gateway progress-overlay suppression in the adapter).
        return self._find_active_session(chat_id, thread_id, predicate=_is_active_state_session) is not None

    def has_active_terminal_session(self, chat_id: str, thread_id: Optional[str] = None) -> bool:
        sess = self._find_active_session(chat_id, thread_id, predicate=_is_active_state_session)
        return bool(sess is not None and getattr(sess, "_seen_terminal_tool", False))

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
        footer_note: str | None = None,
        reply_to: Optional[str] = None,
    ) -> Optional[str]:
        """Deliver a final ``adapter.send()`` into a parked or approval-suspended Card 1.

        Only the turn that owns the card may finish it (see ``_final_send_belongs_to``): in a
        non-topic group another user's reply, a ``/status`` answer or a cron push shares the route.
        """
        key = self._key(chat_id, thread_id)
        caller_key = _current_session_key()
        session = None
        parked = self._pending_final_cards.get(key)
        # A refused parked card keeps its own fallback timer.
        if parked is not None and _final_send_belongs_to(parked, reply_to, caller_key):
            self._cancel_pending_final_timer(key)
            session = self._pending_final_cards.pop(key, None)
        if session is None:
            waiting = [
                cand
                for cand in self._route_sessions(key)
                if cand.awaiting_approval_resume
                and cand.state in {StreamState.CREATING, StreamState.STREAMING}
                and _final_send_belongs_to(cand, reply_to, caller_key)
            ]
            waiting.sort(key=lambda cand: _owner_session_key(cand) != caller_key)  # caller's own card first
            if waiting:
                session = waiting[0]
                if self._sessions.get(key) is session:
                    self._sessions.pop(key, None)
                self._drop_turn_session(session)
                self._registry.unregister_stream(session)
        if session is not None and session.state == StreamState.CREATING:
            await session.flush_panel_now()
        if session is None or session.state != StreamState.STREAMING or not session.card_id:
            return None
        session._approval_prompt_open = False  # a final send means nothing is waiting
        session._clarify_in_flight = False
        session.awaiting_approval_resume = False
        session._clear_approval_notice_if_active()
        try:
            ok = await session.handle_frame(content, finalize=True)
        except Exception as exc:
            session._cancel_timers()
            session.state = StreamState.CLOSED
            logger.warning("[feishu_card2] adopt_final_send failed for card (%s): %s", session.card_id, exc)
            return None
        if ok:
            if footer_note and not getattr(session, "_used_fallback_static", False):
                try:
                    await session.set_footer_note(footer_note)
                except Exception as exc:  # noqa: BLE001 - best-effort attach must never fail the send
                    logger.warning(
                        "[feishu_card2] Footer note attach failed for adopted card (%s): %s",
                        session.card_id,
                        exc,
                    )
            logger.info(
                "[feishu_card2] Adopted final send into card (%s) (chat=%s, thread=%s)",
                session.card_id,
                chat_id,
                thread_id or "",
            )
            self._record_recent_final_card(session)
            self._track_deferred_notify(key, session)
            return session.card_message_id or "__adopted__"
        return None

    def _route_sessions(self, key: tuple[str, str]) -> list[CardStreamSession]:
        """Open sessions on ``key``: the route slot first, then concurrent turn-only sessions."""
        found: list[CardStreamSession] = []
        primary = self._sessions.get(key)
        if primary is not None and primary.state != StreamState.CLOSED:
            found.append(primary)
        for sess in list((self.__dict__.get("_turn_sessions") or {}).values()):
            if sess.state == StreamState.CLOSED or any(sess is f for f in found):
                continue
            if self._key(sess.chat_id, sess.thread_id) == key:
                found.append(sess)
        return found

    def _drop_turn_session(self, session: Any) -> None:
        turn_map = self.__dict__.get("_turn_sessions")
        if turn_map:
            for tid, tsess in list(turn_map.items()):
                if tsess is session:
                    turn_map.pop(tid, None)

    def _find_active_session(
        self,
        chat_id: str,
        thread_id: Optional[str] = None,
        *,
        predicate: Optional[Callable[[CardStreamSession], bool]] = None,
    ) -> Optional[CardStreamSession]:
        """Return the caller's active stream session for the exact ``(chat_id, thread_id)`` scope.

        Inside a turn (bound ``HERMES_SESSION_KEY``) only that session's card, or an unowned one,
        qualifies, so heartbeats and footers never land on a concurrent user's card. Unbound
        callers keep the route-slot behaviour. ``predicate`` defaults to the panel status-slot
        gate; body-level callers pass a state-only predicate so disabled panels don't mute them.
        """
        accepts = predicate or (lambda s: s.can_accept_status_notice())
        key = self._key(chat_id, thread_id)
        caller_key = _current_session_key()
        if not caller_key:
            session = self._sessions.get(key)
            if session is not None and accepts(session):
                return session
            return None
        candidates = [s for s in self._route_sessions(key) if accepts(s)]
        for sess in candidates:
            if _owner_session_key(sess) == caller_key:
                return sess
        for sess in candidates:
            if not _owner_session_key(sess):
                return sess
        return None

    def _session_for_virtual_id(self, virtual_id: str) -> Optional[CardStreamSession]:
        """Resolve a status virtual id; inside a turn this is the caller's own card on the route."""
        body = virtual_id[len(VIRTUAL_STATUS_MSG_PREFIX) :]
        chat_id, _, thread_id = body.partition("|")
        return self._find_active_session(chat_id, thread_id or None)

    async def append_interim_body(
        self,
        chat_id: str,
        text: str,
        *,
        thread_id: Optional[str] = None,
    ) -> Optional[str]:
        """Fold completed interim assistant prose into the active card's live ``md_body``."""
        session = self._find_active_session(
            chat_id,
            thread_id,
            predicate=lambda s: (
                s.state in {StreamState.IDLE, StreamState.CREATING, StreamState.STREAMING}
                and s.segment_start_offset == 0
            ),
        )
        if session is None:
            return None
        self._touch_registry_session(session)
        if await session.append_interim_body(text):
            return f"{VIRTUAL_INTERIM_MSG_PREFIX}{session.chat_id}|{session.thread_id or ''}"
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
        self._touch_registry_session(session)
        if await session.set_status_notice(text):
            return f"{VIRTUAL_STATUS_MSG_PREFIX}{session.chat_id}|{session.thread_id or ''}"
        return None

    async def fold_busy_ack_notice(
        self,
        chat_id: str,
        text: str,
        *,
        thread_id: Optional[str] = None,
    ) -> Optional[str]:
        """Fold a busy-ack into the active card (panel notice when visible, grey slot when hidden)."""
        # State-only predicate: _find_active_session defaults to the panel-visible gate, which
        # would filter out hidden-panel sessions before folding could run (live leak root).
        session = self._find_active_session(chat_id, thread_id, predicate=_is_active_state_session)
        if session is None:
            return None
        self._touch_registry_session(session)
        if await session.fold_busy_ack_notice(text):
            return f"{VIRTUAL_STATUS_MSG_PREFIX}{session.chat_id}|{session.thread_id or ''}"
        return None

    async def set_footer_note(self, chat_id: str, text: str, *, thread_id: str | None = None) -> bool:
        """Attach the Hermes runtime footer to the active or just-finalized stream card's ``footer_note`` slot."""
        session = self._find_active_session(chat_id, thread_id)
        from_recent = False
        if session is None:
            key = self._key(chat_id, thread_id)
            entry = self._recent_final_cards.get(key)
            if entry is not None:
                cand, finalized_at = entry
                if time.monotonic() - finalized_at <= RECENT_FOOTER_WINDOW_S:
                    session = cand
                    from_recent = True
                else:
                    self._recent_final_cards.pop(key, None)
        if session is None:
            return False
        if not from_recent:
            self._touch_registry_session(session)
        try:
            ok = await session.set_footer_note(text)
            if ok and from_recent:
                session._unflagged_footer_captured = True
            return ok
        except Exception as exc:  # noqa: BLE001 - best-effort attach must never fail the send
            logger.warning(
                "[feishu_card2] Footer note attach failed (chat=%s, thread=%s): %s",
                chat_id,
                thread_id or "",
                exc,
            )
            return False

    async def update_status_notice_by_virtual_id(self, virtual_id: str, text: str) -> bool:
        if not virtual_id.startswith(VIRTUAL_STATUS_MSG_PREFIX):
            return False
        session = self._session_for_virtual_id(virtual_id)
        if session is None or not session.can_accept_status_notice():
            return False
        self._touch_registry_session(session)
        return await session.set_status_notice(text)

    async def clear_status_notice_by_virtual_id(self, virtual_id: str) -> bool:
        if not virtual_id.startswith(VIRTUAL_STATUS_MSG_PREFIX):
            return False
        body = virtual_id[len(VIRTUAL_STATUS_MSG_PREFIX) :]
        chat_id, _, thread_id = body.partition("|")
        if _current_session_key():
            session = self._find_active_session(
                chat_id, thread_id or None, predicate=_is_active_state_session
            )
        else:
            # Same canonical key shape as _key (thread_id None -> "").
            session = self._sessions.get(self._key(chat_id, thread_id or None))
        if session is None:
            # Idempotent handled no-op (upstream contract); when a caller context is bound we never
            # fall back to another user's card on the route.
            return True
        had_panel = bool(getattr(session, "_status_notice", ""))
        had_hidden = bool(getattr(session, "_hidden_panel_notice", "")) or bool(
            getattr(session, "_hidden_panel_footer_used", False)
        )
        if had_panel:
            await session.clear_status_notice()
        if had_hidden:
            async with session._card_lock:
                cleaned_hidden = await session._clear_hidden_panel_notice_locked()
            # Honest for hidden folds (Review S5): True only when card cleanup is confirmed.
            return cleaned_hidden
        return True
