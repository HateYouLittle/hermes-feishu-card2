"""Pure stateless text, fence, snapping, mention, and tool-chip helpers for CardStreamSession."""

from __future__ import annotations

import bisect
import os
import re
import time
from typing import Any, Callable, Optional

from .card_budget import FENCE_LINE_RE, is_valid_fence_open, open_fence_state_at
from .card_builder import _clean_summary_text
from .config import DEFAULT_TOOL_PREVIEW_CHARS, DEFAULT_TOOL_PREVIEW_MAX_PARAMS

# A match of the final answer that starts mid-line must be this long to be trusted.
_MIN_MIDLINE_MATCH_CHARS = 16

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
_PROGRESS_REPEAT_LINE_RE = re.compile(r"^\([×x]\d+\)$")
_TOOL_PROGRESS_LINE_RE = re.compile(
    r"^(?:[\U0001F100-\U0001FAFF\u2300-\u23FF\u2600-\u27BF])"
    r"\uFE0F?(?:\u200D[\U0001F100-\U0001FAFF\u2300-\u23FF\u2600-\u27BF]\uFE0F?)*\s+\S+"
)

_FENCE_OPEN_RE = re.compile(r"^(`{3,}|~{3,})(.*)$")
_PROTECTED_SPAN_RE = re.compile(
    r"(`+)(?:(?!\1).){0,2000}?\1|!?\[[^\]\n]{0,512}\]\([^)\n]{0,1024}\)|<at\b[^>]{0,256}>[\s\S]{0,256}?</at>",
    re.IGNORECASE,
)
_AT_MENTION_RE = re.compile(
    r"(^|(?<=[\s\*_~|,.!?;:，。！？、；：（(【《\"'“”‘’\u4e00-\u9fff\u3400-\u4dbf]))@([^\s@<>`]{2,64})"
)
_AT_BOUNDARY_CHARS = set("，。！？、；：,.!?;:（(【《）)】]》>\"'“”‘’*_~|/\\-—–…")
_OU_ID_RE = re.compile(r"ou_[A-Za-z0-9]{1,64}")
_AT_TAG_STRIP_RE = re.compile(r"<at\b[^>]*>([\s\S]*?)</at>", re.IGNORECASE)
# Plugin-generated tool chips only (strict shape); model-emitted tags are escaped during prose sanitization.
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x08\x0b-\x1f\x7f-\x9f]")
_PLUGIN_CHIP_ROW_RE = re.compile(r"[^\S\n]*(?:<text_tag[^>]*>[^<\n]*</text_tag>[^\n]*)+\n?")

_ZH_STRONG_END = "。！？…"
_ZH_WEAK_END = "；："
_ASCII_SENT_END = ".!?;:"
_ASCII_STRONG_END = ".!?"
# Only asymmetric closers (safe to swallow after a terminator). Symmetric/opener-capable
# characters ('*', '"', '`') must NOT be swallowed: they may open emphasis/quotes in the next clause.
_SENT_CLOSERS = "”’）)]」』》"
_ABBREV_WORDS = frozenset(
    {
        "dr",
        "mr",
        "mrs",
        "ms",
        "prof",
        "st",
        "sr",
        "jr",
        "vs",
        "etc",
        "no",
        "fig",
        "approx",
        "inc",
        "ltd",
    }
)
_DOTTED_CHAIN_RE = re.compile(r"(?:[A-Za-z]\.){2,}$")
_TRAILING_TOKEN_RE = re.compile(r"([A-Za-z0-9.]+\.)$")
_STRONG_RUN_CHARS = _ZH_STRONG_END + _ASCII_STRONG_END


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
    open_fence = open_fence_state_at(dropped)
    if open_fence is not None:
        marker, lang = open_fence
        reopen = f"…\n{marker}{lang}\n"
        reopen_b = reopen.encode("utf-8")
        if len(reopen_b) < max_bytes:
            avail2 = max_bytes - len(reopen_b)
            cut_byte2 = len(raw) - avail2
            dropped2 = raw[:cut_byte2].decode("utf-8", errors="ignore")
            tail2 = raw[cut_byte2:].decode("utf-8", errors="ignore").lstrip("\n")
            open_fence2 = open_fence_state_at(dropped2)
            if open_fence2 is not None:
                marker2, lang2 = open_fence2
                reopen2 = f"…\n{marker2}{lang2}\n"
                if _utf8_bytes(reopen2) < max_bytes:
                    avail3 = max_bytes - _utf8_bytes(reopen2)
                    tail3 = raw[-avail3:].decode("utf-8", errors="ignore").lstrip("\n")
                    candidate = f"{reopen2}{tail3}"
                    still_open = open_fence_state_at(candidate)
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
    open_fence = open_fence_state_at(text[:split_idx])
    if open_fence is not None:
        marker, lang = open_fence
        reopen = f"…\n{marker}{lang}\n"
        if len(reopen) < max_chars:
            avail2 = max_chars - len(reopen)
            split_idx2 = len(text) - avail2
            open_fence2 = open_fence_state_at(text[:split_idx2])
            if open_fence2 is not None:
                marker2, lang2 = open_fence2
                reopen2 = f"…\n{marker2}{lang2}\n"
                if len(reopen2) < max_chars:
                    avail3 = max_chars - len(reopen2)
                    tail3 = text[-avail3:].lstrip("\n")
                    candidate = f"{reopen2}{tail3}"
                    still_open = open_fence_state_at(candidate)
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
    the stream also holds earlier narration and the host's ``\\n\\n`` break. Finds where ``final``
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


def _after_open_fence_close(text: str, pos: int, state: Optional[tuple[str, str]] = None) -> int:
    """Given ``text[:pos]`` sits inside an open code fence, return the offset right after that fence
    closes (next line start), or ``len(text)`` when the fence stays unclosed."""
    st = state if state is not None else open_fence_state_at(text[:pos])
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
        fm = FENCE_LINE_RE.match(line)
        if fm:
            _indent, mm, info = fm.groups()
            if mm and mm[0] == marker[0] and len(mm) >= len(marker) and not info.strip():
                return off + len(line)
        off += len(line)
    return len(text)


_NON_LF_LINE_SEPS = "\r\x0b\x0c\x1c\x1d\x1e\x85\u2028\u2029"


class _FencePrefixIndex:
    """Precomputed O(N) fence-state index providing O(log N) prefix queries.

    Replaces repeated ``open_fence_state_at(text[:pos])`` and ``_after_open_fence_close(text, pos)``
    calls in ``_splice_chips_segments``, dropping K tool offsets from O(K·N) to O(N + K log N).
    """

    def __init__(self, text: str) -> None:
        self._text = text
        self._len = len(text)
        self._line_starts: list[int] = []
        self._line_ends: list[int] = []
        self._line_starts_with_fence_char: list[bool] = []
        self._state_before: list[Optional[tuple[str, str]]] = []
        self._state_after: list[Optional[tuple[str, str]]] = []
        self._close_end: list[int] = []
        # Fast-path when the entire slice contains no fence markers at all.
        self._has_fence_chars = ("```" in text) or ("~~~" in text)
        # Fast-path for after_open_fence_close requires pure '\n' line separators so
        # str.splitlines() boundaries match re.finditer(r"[^\n]*(?:\n|$)") everywhere.
        self._simple_lines = not any(ch in text for ch in _NON_LF_LINE_SEPS)
        if not self._has_fence_chars or not text:
            return

        # Precompute line boundaries matching str.splitlines() semantics while tracking exact offsets.
        raw_lines = text.splitlines(keepends=True)
        in_fence = False
        marker = "```"
        lang = ""
        open_span_lines: list[int] = []
        offset = 0
        for raw_line in raw_lines:
            line_idx = len(self._line_starts)
            next_offset = offset + len(raw_line)
            self._line_starts.append(offset)
            self._line_ends.append(next_offset)
            st_before = (marker, lang) if in_fence else None
            self._state_before.append(st_before)

            line_content = raw_line.rstrip("\r\n")
            stripped_lead = line_content.lstrip(" \t")
            starts_fence = stripped_lead.startswith(("`", "~"))
            self._line_starts_with_fence_char.append(starts_fence)

            match = FENCE_LINE_RE.match(line_content) if starts_fence else None
            closed_here = False
            if not in_fence and match:
                _indent, m, info = match.groups()
                if is_valid_fence_open(m, info):
                    in_fence = True
                    marker = m
                    lang = info.strip()
            elif in_fence and match:
                _indent, m, info = match.groups()
                if m[0] == marker[0] and len(m) >= len(marker) and not info.strip():
                    in_fence = False
                    lang = ""
                    closed_here = True

            st_after = (marker, lang) if in_fence else None
            self._state_after.append(st_after)
            self._close_end.append(self._len)
            if closed_here:
                for prev_idx in open_span_lines:
                    self._close_end[prev_idx] = next_offset
                open_span_lines.clear()
            elif in_fence:
                open_span_lines.append(line_idx)
            offset = next_offset

    @staticmethod
    def _advance_line_state(
        state: Optional[tuple[str, str]], line: str
    ) -> Optional[tuple[str, str]]:
        match = FENCE_LINE_RE.match(line)
        if not match:
            return state
        _indent, m, info = match.groups()
        if state is None:
            if is_valid_fence_open(m, info):
                return (m, info.strip())
            return None
        marker = state[0]
        if m[0] == marker[0] and len(m) >= len(marker) and not info.strip():
            return None
        return state

    def fence_state_at(self, pos: int) -> Optional[tuple[str, str]]:
        """Equivalent to ``open_fence_state_at(text[:pos])`` in O(log N)."""
        if not self._has_fence_chars or pos <= 0 or not self._line_starts:
            return None
        clamped = min(pos, self._len)
        if clamped == self._len:
            return self._state_after[-1]
        idx = bisect.bisect_right(self._line_starts, clamped) - 1
        if idx < 0:
            return None
        line_start = self._line_starts[idx]
        if clamped == line_start or not self._line_starts_with_fence_char[idx]:
            return self._state_before[idx]
        partial_clean = self._text[line_start:clamped].rstrip("\r\n")
        return self._advance_line_state(self._state_before[idx], partial_clean)

    def after_open_fence_close(self, pos: int) -> int:
        """Equivalent to ``_after_open_fence_close(text, pos)`` in O(log N)."""
        st = self.fence_state_at(pos)
        if st is None:
            return pos
        clamped = min(max(pos, 0), self._len)
        if clamped >= self._len:
            return self._len
        if self._simple_lines:
            idx = bisect.bisect_right(self._line_starts, clamped) - 1
            if idx >= 0 and self._state_after[idx] == st:
                # Match _after_open_fence_close: if current line has no trailing '\n', return len(text).
                line_end = self._line_ends[idx]
                if line_end <= clamped or self._text[line_end - 1] != "\n":
                    return self._len
                return self._close_end[idx]
        return _after_open_fence_close(self._text, clamped, state=st)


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
            if (
                m_fence
                and m_fence.group(1)[0] == fence_char
                and len(m_fence.group(1)) >= fence_len
                and not m_fence.group(2).strip()
            ):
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
            rebuilt.append(_rewrite_mentions_in_plain(line[pos : m.start()], resolver, budget))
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

    t_val = _strip_tail_closers(head)
    if not t_val:
        return False
    if t_val[-1] in _ZH_WEAK_END:
        return True
    if t_val[-1] in _ASCII_SENT_END:
        if t_val[-1] == "." and _is_abbreviation_at(t_val, len(t_val) - 1):
            return False
        return not (next_char and _is_ascii_cont(next_char))
    if t_val[-1] in _ZH_STRONG_END:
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
