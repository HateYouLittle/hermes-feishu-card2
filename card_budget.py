"""Card JSON 2.0 & CardKit v1 budget enforcement, sanitization, and Markdown splitting.

Guards against Feishu/Lark platform hard limits and known error codes:
- ErrCode 230099: rejects legacy Schema 1.0 ``wide_screen_mode``; enforces ``width_mode: "fill"``.
- ErrCode 11310: caps Markdown tables at 5 per card; degrades 6th+ table to aligned code blocks.
- ErrCode 200570: downgrades ``![alt](target)`` whose target is not a Feishu ``img_vN_`` key.
- ErrCode 100290: neutralizes ``<at>``/``<person>`` tags with unverifiable user IDs.
- Tag forgery: breaks lark-md tag openers (e.g. ``<text_tag>``) in untrusted text.
- Element IDs: enforces ``^[a-zA-Z][a-zA-Z0-9_]{0,19}$``.
- Element count: soft limit 180 (hard 200), prevents collapsible_panel -> form nesting.
- Request payload size: soft limit 28 KB UTF-8 (hard 30 KB, ErrCode 200860).
"""

from __future__ import annotations

import copy
import json
import re
import unicodedata
from typing import Any, Callable, Optional

from .config import MAX_CARD_BYTES, MAX_CARD_ELEMENTS, MAX_CARD_TABLES

ELEMENT_ID_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9_]{0,19}$")
FENCE_LINE_RE = re.compile(r"^([ \t]*)(`{3,}|~{3,})([^\n]*)$")
_FENCE_LINE_RE = FENCE_LINE_RE  # backward-compatible alias
# Match both multi-column (| a | b |) and single-column (| --- |) GFM pipe table separator rows,
# requiring at least one pipe so plain horizontal rules (`---`) never match.
# Applied to the stripped line after a character-set precheck: no leading/trailing ``\s*`` pair
# left to backtrack over, so long whitespace runs stay linear.
_TABLE_SEP_RE = re.compile(r"\|?\s*:?-+:?\s*(?:\|\s*:?-+:?\s*)*\|?")
_TABLE_SEP_FORBIDDEN_RE = re.compile(r"[^|:\-\s]")


def _is_table_separator(line: str) -> bool:
    """True for a GFM pipe-table separator row (``| --- | :-: |``), never a bare ``---`` rule."""
    stripped = line.strip()
    if "|" not in stripped or "-" not in stripped or _TABLE_SEP_FORBIDDEN_RE.search(stripped):
        return False
    return _TABLE_SEP_RE.fullmatch(stripped) is not None
_HEADING_RE = re.compile(r"^#{1,6}\s+")


def is_valid_fence_open(marker: str, info: str) -> bool:
    """CommonMark rule: backtick code fence info strings cannot contain backticks."""
    return not (marker.startswith("`") and "`" in info)


_is_valid_fence_open = is_valid_fence_open  # backward-compatible alias


def validate_element_id(element_id: str) -> str:
    """Validate Feishu Card 2.0 element_id constraint: ``^[a-zA-Z][a-zA-Z0-9_]{0,19}$``."""
    if not isinstance(element_id, str) or not ELEMENT_ID_RE.match(element_id):
        raise ValueError(
            f"Invalid Feishu card element_id {element_id!r}; must match ^[a-zA-Z][a-zA-Z0-9_]{{0,19}}$"
        )
    return element_id


def sanitize_code_fences(markdown_text: str) -> str:
    """Strip extraneous whitespace around ```` ``` ```` / ``~~~`` fence markers per Feishu Card 2.0 docs."""
    if not markdown_text:
        return ""
    lines = markdown_text.replace("\r\n", "\n").splitlines()
    out: list[str] = []
    in_fence = False
    fence_char = ""
    fence_len = 0

    for line in lines:
        match = _FENCE_LINE_RE.match(line)
        if not in_fence and match:
            _indent, marker, info = match.groups()
            if _is_valid_fence_open(marker, info):
                fence_char = marker[0]
                fence_len = len(marker)
                lang = info.strip()
                in_fence = True
                out.append(f"{marker}{lang}")
                continue
        if in_fence and match:
            _indent, marker, info = match.groups()
            if marker[0] == fence_char and len(marker) >= fence_len and not info.strip():
                in_fence = False
                fence_char = ""
                fence_len = 0
                out.append(marker)
                continue
        out.append(line)

    return "\n".join(out)


def _display_width(text: str) -> int:
    """Compute monospace display width accounting for East Asian wide chars, ZWJ/VS, and emoji."""
    width = 0
    skip_next = False
    for ch in text:
        code = ord(ch)
        if ch == "\u200d":  # ZWJ joins next emoji into current glyph cluster
            skip_next = True
            continue
        if code in {0xFE0E, 0xFE0F} or unicodedata.combining(ch) or unicodedata.category(ch) == "Cf":
            continue
        if skip_next:
            skip_next = False
            continue
        if unicodedata.east_asian_width(ch) in {"W", "F"} or code >= 0x1F300:
            width += 2
        else:
            width += 1
    return width


def _pad_display_width(text: str, target_width: int) -> str:
    pad = max(0, target_width - _display_width(text))
    return f"{text}{' ' * pad}"


def _split_table_row(line: str) -> list[str]:
    """Split a Markdown pipe-table row on unescaped ``|`` delimiters."""
    stripped = line.strip()
    if stripped.startswith("|"):
        stripped = stripped[1:]
    if stripped.endswith("|"):
        bs_count = 0
        idx = len(stripped) - 2
        while idx >= 0 and stripped[idx] == "\\":
            bs_count += 1
            idx -= 1
        if bs_count % 2 == 0:
            stripped = stripped[:-1]
    cells: list[str] = []
    buf: list[str] = []
    escaped = False
    for ch in stripped:
        if escaped:
            if ch == "|":
                buf.append("|")
            else:
                buf.append("\\")
                buf.append(ch)
            escaped = False
        elif ch == "\\":
            escaped = True
        elif ch == "|":
            cells.append("".join(buf).strip())
            buf = []
        else:
            buf.append(ch)
    if escaped:
        buf.append("\\")
    cells.append("".join(buf).strip())
    return cells


def _format_table_as_code_block(table_lines: list[str]) -> list[str]:
    """Convert raw Markdown pipe-table lines into a breakout-proof aligned ``text`` fenced code block."""
    rows: list[list[str]] = []
    for idx, line in enumerate(table_lines):
        if idx == 1 and _is_table_separator(line):
            continue
        rows.append(_split_table_row(line))

    if not rows:
        body_lines = list(table_lines)
    else:
        col_count = max(len(r) for r in rows)
        widths = [0] * col_count
        for row in rows:
            for col_idx, cell in enumerate(row):
                widths[col_idx] = max(widths[col_idx], _display_width(cell))

        body_lines = []
        for r_idx, row in enumerate(rows):
            padded = [
                _pad_display_width(row[c] if c < len(row) else "", widths[c])
                for c in range(col_count)
            ]
            body_lines.append(" | ".join(padded).rstrip())
            if r_idx == 0 and len(rows) > 1:
                body_lines.append("-+-".join("-" * max(widths[c], 3) for c in range(col_count)))

    max_bt = max((len(m.group(0)) for ln in body_lines for m in re.finditer(r"`+", ln)), default=0)
    fence = "`" * max(3, max_bt + 1)
    return [f"{fence}text", *body_lines, fence]


def _is_table_header_pair(lines: list[str], idx: int) -> bool:
    if idx + 1 >= len(lines):
        return False
    first = lines[idx]
    second = lines[idx + 1]
    return "|" in first and _is_table_separator(second)


def degrade_excess_tables(markdown_text: str, max_tables: int = MAX_CARD_TABLES) -> str:
    """Keep up to ``max_tables`` Markdown tables verbatim and render extras as aligned code blocks."""
    if not markdown_text or "|" not in markdown_text:
        return markdown_text
    lines = markdown_text.replace("\r\n", "\n").splitlines()
    out: list[str] = []
    in_fence = False
    fence_char = ""
    fence_len = 0
    table_count = 0
    i = 0

    while i < len(lines):
        line = lines[i]
        fence_match = _FENCE_LINE_RE.match(line)
        if not in_fence and fence_match:
            _indent, marker, info = fence_match.groups()
            if _is_valid_fence_open(marker, info):
                in_fence = True
                fence_char = marker[0]
                fence_len = len(marker)
                out.append(line)
                i += 1
                continue
        if in_fence:
            if fence_match:
                _indent, marker, info = fence_match.groups()
                if marker[0] == fence_char and len(marker) >= fence_len and not info.strip():
                    in_fence = False
            out.append(line)
            i += 1
            continue

        if _is_table_header_pair(lines, i):
            table_start = i
            j = i + 2
            while j < len(lines) and ("|" in lines[j] and lines[j].strip() != ""):
                j += 1
            table_lines = lines[table_start:j]
            table_count += 1
            if table_count <= max_tables:
                out.extend(table_lines)
            else:
                out.extend(_format_table_as_code_block(table_lines))
            i = j
            continue

        out.append(line)
        i += 1

    return "\n".join(out)


# ---------------------------------------------------------------------------
# Untrusted Markdown hardening (image refs / user tags / lark-md tag openers)
# ---------------------------------------------------------------------------

# Valid Feishu image key: must carry a version segment (``img_v2_`` upload, ``img_v3_`` msg attachment).
_IMAGE_KEY_RE = re.compile(r"img_v[0-9]+_[A-Za-z0-9_-]+")
_IMAGE_ALT_MAX = 512
_IMAGE_TARGET_MAX = 2048

# Verifiable mention id: ``ou_`` + 32 lowercase hex (real open_id shape). ``all`` is deliberately
# excluded: @all requires group-owner permission or the whole card send fails, and
# ``rewrite_at_mentions`` only ever emits resolver-verified ``ou_...`` ids.
_TRUSTED_MENTION_ID = r"ou_[0-9a-f]{32}"
# Bounded, disjoint id alternatives (quoted vs bare) + bounded optional extra attributes so the
# pattern stays linear on adversarial inputs.
_USER_TAG_OPEN_RE = re.compile(
    r"<(?P<tag>at|person)\s+(?:user_id|id)\s*=\s*"
    r"(?P<id>\"[^\"\n]{0,128}\"|'[^'\n]{0,128}'|[^\s>\n]{1,128})"
    r"[^>\n]{0,256}>",
    re.IGNORECASE,
)
_USER_TAG_CLOSE_RE = re.compile(r"</(?P<tag>at|person)\s*>", re.IGNORECASE)
_USER_TAG_ANY_RE = re.compile(
    r"<(?P<otag>at|person)\s+(?:user_id|id)\s*=\s*"
    r"(?P<id>\"[^\"\n]{0,128}\"|'[^'\n]{0,128}'|[^\s>\n]{1,128})"
    r"[^>\n]{0,256}>|</(?P<ctag>at|person)\s*>",
    re.IGNORECASE,
)
_MATCHED_QUOTED_ID_RE = re.compile(
    r"^(?:\"(?P<dq>" + _TRUSTED_MENTION_ID + r")\"|'(?P<sq>" + _TRUSTED_MENTION_ID + r")'|(?P<bare>" + _TRUSTED_MENTION_ID + r"))$"
)
# Any lark-md tag-like opener (``<text_tag>``, ``</font>``, ``<person ...>``); leaves ``1 < 2``
# and standard Markdown ``<https://...>`` autolinks alone.
_TAG_OPENER_RE = re.compile(r"<(?![A-Za-z][A-Za-z0-9+.-]{1,31}://)(?=/?[A-Za-z][\w:-]{0,63}(?:\s|>|/))")
# Feishu card markdown prints HTML entities literally, so break the opener with a zero-width space.
_TAG_OPENER_BREAK = "<\u200b"


def _iter_code_segments(text: str):
    """Yield ``(is_code, segment)`` covering fenced blocks and inline code spans, losslessly."""
    n = len(text)
    plain_start = 0
    in_fence = False
    fence_char = ""
    fence_len = 0
    line_start = 0
    while line_start <= n:
        nl = text.find("\n", line_start)
        line_end = n if nl == -1 else nl + 1
        line = text[line_start : (n if nl == -1 else nl)].rstrip("\r")
        m = _FENCE_LINE_RE.match(line)
        opened_fence = False
        if not in_fence and m:
            _ind, marker, info = m.groups()
            if _is_valid_fence_open(marker, info):
                if line_start > plain_start:
                    yield False, text[plain_start:line_start]
                in_fence, fence_char, fence_len = True, marker[0], len(marker)
                plain_start = line_start
                opened_fence = True
        elif in_fence and m:
            _ind, marker, info = m.groups()
            if marker[0] == fence_char and len(marker) >= fence_len and not info.strip():
                in_fence = False
                yield True, text[plain_start:line_end]
                plain_start = line_end
        if not in_fence and not opened_fence:
            # Scan inline backtick spans inside this non-fence line (including lines that start
            # with 3+ backticks but are not valid fence openers, e.g. ```` ```code``` ````).
            i = line_start
            while i < line_end:
                bt = text.find("`", i, line_end)
                if bt == -1:
                    break
                j = bt
                while j < line_end and text[j] == "`":
                    j += 1
                run = j - bt
                # Find a closing backtick run of exactly ``run`` on the same line.
                k = j
                closed = -1
                while k < line_end:
                    c = text.find("`" * run, k, line_end)
                    if c == -1:
                        break
                    after = c + run
                    if after < line_end and text[after] == "`":
                        k = c + 1
                        continue
                    closed = after
                    break
                if closed == -1:
                    break
                if bt > plain_start:
                    yield False, text[plain_start:bt]
                yield True, text[bt:closed]
                plain_start = closed
                i = closed
        if nl == -1:
            break
        line_start = line_end
    if plain_start < n:
        yield in_fence, text[plain_start:n]


def _map_non_code(text: str, fn: Callable[[str], str]) -> str:
    if not text:
        return text
    parts = [seg if is_code else fn(seg) for is_code, seg in _iter_code_segments(text)]
    return "".join(parts)


def _downgrade_images_in_segment(seg: str) -> str:
    """Single-pass O(N) scanner: rewrite only real ``![alt](target)`` images with invalid targets.

    Bracket depth is tracked within a bounded window so nested ``]`` in alt (``![a [b]](x)``)
    is still recognized as an image, while a literal ``![note]`` followed later on the line by a
    normal ``[text](url)`` link never swallows the link.
    """
    n = len(seg)
    out: list[str] = []
    pos = 0
    while True:
        i = seg.find("![", pos)
        if i == -1:
            out.append(seg[pos:])
            break
        # Find the first depth-0 ']' within the alt window (same line).
        limit = min(n, i + 2 + _IMAGE_ALT_MAX)
        line_end = seg.find("\n", i + 2)
        scan_end = limit if line_end == -1 else min(limit, line_end)
        if seg.find("]", i + 2, scan_end) == -1:
            # No ']' in the window. If the rest of the line has no ']' either, no '![' on this
            # line can start an image — skip the whole line in O(1) (defeats "![" * N inputs).
            if line_end != -1 and seg.find("]", scan_end, line_end) == -1:
                out.append(seg[pos:line_end])
                pos = line_end
                continue
            out.append(seg[pos : i + 2])
            pos = i + 2
            continue
        depth = 0
        close_bracket = -1
        j = i + 2
        while j < scan_end:
            ch = seg[j]
            if ch == "[":
                depth += 1
            elif ch == "]":
                if depth == 0:
                    close_bracket = j
                    break
                depth -= 1
            j += 1
        if close_bracket == -1 or close_bracket + 1 >= n or seg[close_bracket + 1] != "(":
            # Not an image opener; keep literal text through this '![' and continue scanning.
            end = close_bracket + 1 if close_bracket != -1 else i + 2
            out.append(seg[pos:end])
            pos = end
            continue
        # Find the closing ')' within the target window. Newlines are only tolerated when the
        # whole target is whitespace (``![](\n)`` is an empty image key -> 200570).
        t_start = close_bracket + 2
        t_limit = min(n, t_start + _IMAGE_TARGET_MAX)
        close_paren = seg.find(")", t_start, t_limit)
        if close_paren == -1:
            out.append(seg[pos:t_start])
            pos = t_start
            continue
        alt = seg[i + 2 : close_bracket]
        target = seg[t_start:close_paren]
        if "\n" in target and target.strip():
            out.append(seg[pos:t_start])
            pos = t_start
            continue
        if _IMAGE_KEY_RE.fullmatch(target):
            out.append(seg[pos : close_paren + 1])
        elif target.startswith(("http://", "https://")) and not any(c.isspace() for c in target):
            out.append(seg[pos:i])
            out.append(f"[{alt or 'image'}]({target})")
        else:
            out.append(seg[pos:i])
            out.append(alt)
        pos = close_paren + 1
    return "".join(out)


def downgrade_invalid_image_refs(markdown_text: str) -> str:
    """Downgrade ``![alt](target)`` whose target is not a Feishu image key (ErrCode 200570).

    Valid ``img_vN_`` keys pass through; ``http(s)`` URLs become links; anything else (empty
    target, local paths, ``attachment:``, title syntax etc.) degrades to its alt text. Code spans
    are untouched. Runs in linear time; iterates to a bounded fixed point so nested alts like
    ``![![a](/in)](/out)`` cannot expose an inner invalid ref on a single pass.
    """
    if not markdown_text or "![" not in markdown_text:
        return markdown_text
    current = markdown_text
    # Each pass strips one nesting level; bound by remaining "![" openers (strictly decreasing
    # nesting depth) so 4+ nested alts also converge instead of stopping at a fixed 3 passes.
    budget = current.count("![")
    for _ in range(max(1, budget)):
        nxt = _map_non_code(current, _downgrade_images_in_segment)
        if nxt == current or "![" not in nxt:
            return nxt
        current = nxt
        budget = min(budget - 1, current.count("!["))
        if budget <= 0:
            break
    # Last resort if any unparseable ref remains: neutralize its opener so it cannot trip 200570.
    if "![" in _map_non_code(current, _downgrade_images_in_segment):
        current = _map_non_code(current, lambda seg: seg.replace("![", "!\\["))
    return current


def _is_trusted_mention_token(raw: str) -> bool:
    return _MATCHED_QUOTED_ID_RE.match(raw) is not None


def _fullwidth_brackets(tag: str) -> str:
    return tag.replace("<", "＜").replace(">", "＞")


def neutralize_invalid_user_tags(text: str, *, allow_mentions: bool = True) -> str:
    """Neutralize ``<at>``/``<person>`` tags whose user id CardKit would reject (ErrCode 100290).

    Runs on the whole string including code spans because CardKit validates user resources even
    inside backticked text. Valid ids (``ou_`` + 32 lowercase hex) pass through when
    ``allow_mentions`` is True; invalid openers (and their matching or stray closers) are
    rewritten with full-width brackets. Single linear pass with an opener stack. If ``text``
    contains NUL bytes the catch-all disables stashing and full-widths every ``<at``/``<person``
    opener (fail-closed, matching ``escape_lark_tag_openers``).
    """
    if not text or "<" not in text:
        return text
    out: list[str] = []
    last = 0
    stack: list[tuple[str, bool]] = []
    for m in _USER_TAG_ANY_RE.finditer(text):
        out.append(text[last : m.start()])
        tok = m.group(0)
        otag = m.group("otag")
        if otag is not None:
            trusted = bool(allow_mentions and _is_trusted_mention_token(m.group("id")))
            stack.append((otag.lower(), trusted))
            out.append(tok if trusted else _fullwidth_brackets(tok))
        else:
            ctag = (m.group("ctag") or "").lower()
            if stack and stack[-1][0] == ctag:
                _tag, trusted = stack.pop()
                out.append(tok if trusted else _fullwidth_brackets(tok))
            else:
                # Stray or mismatched closer: always neutralize so no unbalanced tag stays live.
                out.append(_fullwidth_brackets(tok))
        last = m.end()
    out.append(text[last:])
    result = "".join(out)
    # Catch over-long / malformed user-tag openers that exceeded the bounded regex above:
    # stash trusted openers, full-width any remaining <at / <person opener. Closers need no
    # catch-all because the stack pass above already neutralized every stray/mismatched closer.
    # NUL bytes disable stashing and fall back to unconditional neutralization (fail-closed).
    _remaining_open = r"<(?=(?:at|person)(?=[\s>]))"
    if "\x00" in result:
        result = re.sub(_remaining_open, "＜", result, flags=re.IGNORECASE)
    elif re.search(r"<(?:at|person)(?=[\s>])", result, re.IGNORECASE):
        stashed: list[str] = []

        def _stash(m: "re.Match[str]") -> str:
            stashed.append(m.group(0))
            return f"\x00{len(stashed) - 1}\x00"

        tmp = _USER_TAG_OPEN_RE.sub(
            lambda m: _stash(m) if (allow_mentions and _is_trusted_mention_token(m.group("id"))) else m.group(0),
            result,
        )
        tmp = re.sub(_remaining_open, "＜", tmp, flags=re.IGNORECASE)
        result = re.sub(r"\x00(\d+)\x00", lambda m: stashed[int(m.group(1))], tmp)
    return result


def escape_lark_tag_openers(text: str, *, allow_mentions: bool = True) -> str:
    """Break lark-md tag openers (``<text_tag>``, ``</font>`` …) in untrusted prose.

    Only whitelisted ``<at>``/``<person>`` *openers* (and inert closers) are stashed when
    ``allow_mentions`` is True, so forged tags nested inside a mention are still broken. Fenced
    code blocks and inline code spans are left untouched so code stays copy-pasteable. Idempotent.
    If ``text`` contains NUL bytes the stash is disabled and all openers are broken (fail-closed).
    """
    if not text or "<" not in text:
        return text
    can_stash = allow_mentions and "\x00" not in text

    def _escape_plain(seg: str) -> str:
        if not can_stash:
            return _TAG_OPENER_RE.sub(_TAG_OPENER_BREAK, seg)
        stashed: list[str] = []

        def _stash(m: "re.Match[str]") -> str:
            stashed.append(m.group(0))
            return f"\x00{len(stashed) - 1}\x00"

        def _stash_open(m: "re.Match[str]") -> str:
            return _stash(m) if _is_trusted_mention_token(m.group("id")) else m.group(0)

        tmp = _USER_TAG_OPEN_RE.sub(_stash_open, seg)
        tmp = _USER_TAG_CLOSE_RE.sub(_stash, tmp)
        tmp = _TAG_OPENER_RE.sub(_TAG_OPENER_BREAK, tmp)
        return re.sub(r"\x00(\d+)\x00", lambda m: stashed[int(m.group(1))], tmp)

    return _map_non_code(text, _escape_plain)


def sanitize_untrusted_prose(text: str, *, allow_mentions: bool = True) -> str:
    """Neutralize invalid user tags (incl. code) first, then break forged lark-md openers in prose.

    Order matters: escaping openers first would hide ``<at`` behind a zero-width space before
    ``neutralize_invalid_user_tags`` sees it.
    """
    return escape_lark_tag_openers(
        neutralize_invalid_user_tags(text, allow_mentions=allow_mentions),
        allow_mentions=allow_mentions,
    )


def prepare_card_markdown(
    markdown_text: str,
    max_tables: int = MAX_CARD_TABLES,
    *,
    allow_mentions: bool = True,
    escape_tags: bool = False,
) -> str:
    """Normalize Markdown for Schema 2.0 rendering (fences, image refs, user tags, table limit).

    ``escape_tags=True`` additionally breaks forged lark-md tag openers; keep it False on text
    that already carries plugin-issued trusted markup (e.g. inline ``<text_tag>`` tool chips).
    """
    cleaned = sanitize_code_fences(markdown_text or "")
    cleaned = downgrade_invalid_image_refs(cleaned)
    cleaned = neutralize_invalid_user_tags(cleaned, allow_mentions=allow_mentions)
    if escape_tags:
        cleaned = escape_lark_tag_openers(cleaned, allow_mentions=allow_mentions)
    return degrade_excess_tables(cleaned, max_tables=max_tables)


def count_card_elements(node: Any, *, inside_collapsible: bool = False) -> int:
    """Count total elements in a Card JSON 2.0 tree and validate nesting/element_ids."""
    if isinstance(node, list):
        return sum(count_card_elements(item, inside_collapsible=inside_collapsible) for item in node)
    if not isinstance(node, dict):
        return 0

    tag = str(node.get("tag") or "")
    if "element_id" in node and node["element_id"] is not None:
        validate_element_id(str(node["element_id"]))
    if inside_collapsible and tag == "form":
        raise ValueError("Card 2.0 forbids nesting 'form' inside 'collapsible_panel'")

    total = 1 if tag else 0
    next_collapsible = inside_collapsible or (tag == "collapsible_panel")

    body = node.get("body")
    if isinstance(body, dict) and isinstance(body.get("elements"), list):
        total += count_card_elements(body["elements"], inside_collapsible=next_collapsible)
    if isinstance(node.get("elements"), list):
        total += count_card_elements(node["elements"], inside_collapsible=next_collapsible)
    if isinstance(node.get("columns"), list):
        total += count_card_elements(node["columns"], inside_collapsible=next_collapsible)
    return total


def find_duplicate_element_ids(card: Any) -> list[str]:
    """Return duplicate ``element_id`` values found anywhere in a Card JSON 2.0 tree (in first-duplicate order)."""
    seen: set[str] = set()
    dups: list[str] = []
    dup_seen: set[str] = set()

    def _walk(node: Any) -> None:
        if isinstance(node, list):
            for item in node:
                _walk(item)
            return
        if not isinstance(node, dict):
            return
        eid = node.get("element_id")
        if isinstance(eid, str) and eid:
            if eid in seen:
                if eid not in dup_seen:
                    dup_seen.add(eid)
                    dups.append(eid)
            else:
                seen.add(eid)
        body = node.get("body")
        if isinstance(body, dict) and isinstance(body.get("elements"), list):
            _walk(body["elements"])
        for container_key in ("elements", "columns", "actions"):
            if isinstance(node.get(container_key), list):
                _walk(node[container_key])
        for section_key in ("header", "footer"):
            if isinstance(node.get(section_key), dict):
                _walk(node[section_key])

    _walk(card)
    return dups


def sanitize_card_schema2(card: dict[str, Any]) -> dict[str, Any]:
    """Validate and enforce Schema 2.0 invariants (no ``wide_screen_mode``, valid element IDs)."""
    cleaned = copy.deepcopy(card)
    cleaned["schema"] = "2.0"
    cfg = cleaned.setdefault("config", {})
    if isinstance(cfg, dict):
        cfg.pop("wide_screen_mode", None)
        cfg.setdefault("width_mode", "fill")
    elem_count = count_card_elements(cleaned)
    if elem_count > MAX_CARD_ELEMENTS:
        raise ValueError(f"Card element count {elem_count} exceeds soft limit {MAX_CARD_ELEMENTS}")
    return cleaned


def measure_card_envelope_bytes(card: dict[str, Any]) -> int:
    """Measure UTF-8 byte size of serialized Card JSON 2.0."""
    return len(json.dumps(card, ensure_ascii=False).encode("utf-8"))


def measure_cardkit_create_bytes(card: dict[str, Any]) -> int:
    """Measure UTF-8 byte size of ``POST /cardkit/v1/cards`` JSON body."""
    envelope = {"type": "card_json", "data": json.dumps(card, ensure_ascii=False)}
    return len(json.dumps(envelope, ensure_ascii=False).encode("utf-8"))


def open_fence_state_at(text: str) -> Optional[tuple[str, str]]:
    """Return ``(fence_marker, lang)`` if ``text`` ends inside an unclosed code fence."""
    in_fence = False
    marker = "```"
    lang = ""
    for line in text.splitlines():
        match = FENCE_LINE_RE.match(line)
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
    return (marker, lang) if in_fence else None


_open_fence_state_at = open_fence_state_at  # backward-compatible alias


def active_table_header_at(text: str, tail_text: Optional[str] = None) -> Optional[str]:
    """If ``text`` ends inside an ongoing Markdown pipe table, return ``header\\nseparator``.

    When ``tail_text`` is supplied, only returns a carry-over header if ``tail_text``
    immediately continues the table on the next line (no blank line separator and the
    continuing line contains ``|``).
    """
    if not text or text.endswith("\n\n") or text.endswith("\r\n\r\n"):
        return None
    lines = text.splitlines()
    if not lines or "|" not in lines[-1]:
        return None
    if tail_text is not None:
        if not tail_text:
            return None
        if text.endswith("\n"):
            if tail_text.startswith("\n") or tail_text.startswith("\r\n"):
                return None
            rem = tail_text
        else:
            if tail_text.startswith("\n\n") or tail_text.startswith("\r\n\r\n"):
                return None
            if tail_text.startswith("\r\n"):
                rem = tail_text[2:]
            elif tail_text.startswith("\n"):
                rem = tail_text[1:]
            else:
                rem = tail_text
        first_tail_line = rem.split("\n", 1)[0].rstrip("\r")
        if not first_tail_line.strip() or "|" not in first_tail_line:
            return None
    idx = len(lines) - 1
    while idx >= 0 and "|" in lines[idx] and lines[idx].strip() != "":
        idx -= 1
    start = idx + 1
    if start + 1 < len(lines) and _is_table_header_pair(lines, start):
        return f"{lines[start]}\n{lines[start + 1]}"
    return None


_active_table_header_at = active_table_header_at  # backward-compatible alias


def _candidate_break_positions_tiered(text: str) -> tuple[list[int], list[int]]:
    """Return ``(preferred_breaks, line_breaks)`` in descending order.

    ``preferred_breaks`` holds paragraph boundaries (``\\n\\n``) and heading starts;
    ``line_breaks`` holds all single-line boundaries.
    """
    preferred: set[int] = set()
    lines_set: set[int] = set()
    # Paragraph breaks (\n\n and \r\n\r\n)
    for sep in ("\n\n", "\r\n\r\n"):
        pos = 0
        while True:
            idx = text.find(sep, pos)
            if idx == -1:
                break
            preferred.add(idx)
            pos = idx + len(sep)
    # Heading starts & single newlines (never split between a table header row and its separator row)
    raw_lines = text.splitlines(keepends=True)
    offset = 0
    for idx, line in enumerate(raw_lines):
        if _HEADING_RE.match(line) and offset > 0:
            preferred.add(offset)
        offset += len(line)
        if idx + 1 < len(raw_lines) and _is_table_separator(raw_lines[idx + 1]):
            continue
        lines_set.add(offset)
    n = len(text)
    pref_sorted = sorted((b for b in preferred if 0 < b < n), reverse=True)
    line_sorted = sorted((b for b in lines_set if 0 < b < n), reverse=True)
    return pref_sorted, line_sorted


def _candidate_break_positions(text: str) -> list[int]:
    """Find preferred cut indices: paragraph/heading boundaries first, then line boundaries."""
    pref_sorted, line_sorted = _candidate_break_positions_tiered(text)
    pref_set = set(pref_sorted)
    return pref_sorted + [b for b in line_sorted if b not in pref_set]


def find_markdown_split_point(
    raw_segment: str,
    *,
    max_bytes: int = MAX_CARD_BYTES,
    card_factory: Optional[Callable[[str], dict[str, Any]]] = None,
    size_fn: Optional[Callable[[dict[str, Any]], int]] = None,
    render_fn: Optional[Callable[[str], str]] = None,
) -> tuple[int, str, str]:
    """Compute a Markdown-aware split index inside ``raw_segment``.

    Returns ``(split_pos_in_raw, chunk_for_current_card, carry_prefix_for_next_card)``.
    If ``raw_segment`` already fits within ``max_bytes``, returns ``(len(raw_segment), prepared, "")``.
    """
    _render = render_fn or prepare_card_markdown
    measure_fn = size_fn or measure_card_envelope_bytes

    def _fits_prepared(prepared: str) -> bool:
        if card_factory is not None:
            card = card_factory(prepared)
            return (
                measure_fn(card) <= max_bytes
                and count_card_elements(card) <= MAX_CARD_ELEMENTS
            )
        # Account for JSON escaping overhead conservatively if no card_factory supplied.
        return len(json.dumps({"content": prepared}, ensure_ascii=False).encode("utf-8")) <= max_bytes

    def _fits(candidate_raw: str) -> bool:
        return _fits_prepared(_render(candidate_raw))

    prepared_full = _render(raw_segment)
    if _fits_prepared(prepared_full):
        return len(raw_segment), prepared_full, ""

    # Binary search rough upper bound on character index that fits
    low = 1
    high = len(raw_segment)
    best = 1
    while low <= high:
        mid = (low + high) // 2
        if _fits(raw_segment[:mid]):
            best = mid
            low = mid + 1
        else:
            high = mid - 1

    # Prefer natural paragraph / heading boundaries first, then single-line boundaries
    cut = best
    pref_breaks, line_breaks = _candidate_break_positions_tiered(raw_segment[: best + 1])
    min_pref = max(1, int(best * 0.6))
    min_line = max(1, best // 2)
    chosen = False
    for cand in pref_breaks:
        if cand >= min_pref:
            cut = cand
            chosen = True
            break
    if not chosen:
        for cand in line_breaks:
            if cand >= min_line:
                cut = cand
                break

    head_raw = raw_segment[:cut]
    tail_raw = raw_segment[cut:]
    fence_state = _open_fence_state_at(head_raw)
    carry_prefix = ""
    if fence_state is not None:
        marker, lang = fence_state
        head_rendered = _render(f"{head_raw.rstrip()}\n{marker}")
        carry_prefix = f"{marker}{lang}\n"
    else:
        table_hdr = _active_table_header_at(head_raw, tail_raw)
        if table_hdr is not None:
            carry_prefix = f"{table_hdr}\n"
        head_rendered = _render(head_raw.rstrip())

    # Guard against closing-fence addition pushing the chunk slightly over budget
    while cut > 1 and not _fits_prepared(head_rendered):
        cut = max(1, int(cut * 0.85))
        head_raw = raw_segment[:cut]
        tail_raw = raw_segment[cut:]
        fence_state = _open_fence_state_at(head_raw)
        if fence_state is not None:
            carry_prefix = f"{fence_state[0]}{fence_state[1]}\n"
            head_rendered = _render(f"{head_raw.rstrip()}\n{fence_state[0]}")
        else:
            table_hdr = _active_table_header_at(head_raw, tail_raw)
            carry_prefix = f"{table_hdr}\n" if table_hdr is not None else ""
            head_rendered = _render(head_raw.rstrip())

    return cut, head_rendered, carry_prefix


def split_markdown_for_cards(
    markdown_text: str,
    *,
    max_bytes: int = MAX_CARD_BYTES,
    card_factory: Optional[Callable[[str], dict[str, Any]]] = None,
    size_fn: Optional[Callable[[dict[str, Any]], int]] = None,
    render_fn: Optional[Callable[[str], str]] = None,
) -> list[str]:
    """Split arbitrary Markdown into Card-2.0-safe chunks with fence/table continuity."""
    if not markdown_text:
        return [" "]

    chunks: list[str] = []
    remaining = markdown_text.replace("\r\n", "\n")
    carry_prefix = ""

    while remaining:
        used_carry = bool(carry_prefix)
        prefixed = f"{carry_prefix}{remaining}" if used_carry else remaining
        # Find split inside `prefixed`
        cut, rendered, next_carry = find_markdown_split_point(
            prefixed,
            max_bytes=max_bytes,
            card_factory=card_factory,
            size_fn=size_fn,
            render_fn=render_fn,
        )
        if used_carry and cut <= len(carry_prefix):
            # carry_prefix itself leaves no budget for remaining content; drop it to prevent infinite loop.
            carry_prefix = ""
            used_carry = False
            prefixed = remaining
            cut, rendered, next_carry = find_markdown_split_point(
                remaining,
                max_bytes=max_bytes,
                card_factory=card_factory,
                size_fn=size_fn,
                render_fn=render_fn,
            )
        chunks.append(rendered or " ")
        if cut >= len(prefixed):
            break
        consumed = cut - (len(carry_prefix) if used_carry else 0)
        if consumed <= 0:
            consumed = 1
        remaining = remaining[consumed:].lstrip("\n")
        carry_prefix = next_carry

    return chunks or [" "]
