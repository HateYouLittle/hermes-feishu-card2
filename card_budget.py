"""Card JSON 2.0 & CardKit v1 budget enforcement, sanitization, and Markdown splitting.

Guards against Feishu/Lark platform hard limits and known error codes:
- ErrCode 230099: rejects legacy Schema 1.0 ``wide_screen_mode``; enforces ``width_mode: "fill"``.
- ErrCode 11310: caps Markdown tables at 5 per card; degrades 6th+ table to aligned code blocks.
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
_FENCE_LINE_RE = re.compile(r"^([ \t]*)(`{3,}|~{3,})([^\n]*)$")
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


def _is_valid_fence_open(marker: str, info: str) -> bool:
    """CommonMark rule: backtick code fence info strings cannot contain backticks."""
    return not (marker.startswith("`") and "`" in info)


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


def prepare_card_markdown(markdown_text: str, max_tables: int = MAX_CARD_TABLES) -> str:
    """Normalize Markdown text for Schema 2.0 rendering (fences + table limit)."""
    cleaned = sanitize_code_fences(markdown_text or "")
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


def _open_fence_state_at(text: str) -> Optional[tuple[str, str]]:
    """Return ``(fence_marker, lang)`` if ``text`` ends inside an unclosed code fence."""
    in_fence = False
    marker = "```"
    lang = ""
    for line in text.splitlines():
        match = _FENCE_LINE_RE.match(line)
        if not in_fence and match:
            _indent, m, info = match.groups()
            if _is_valid_fence_open(m, info):
                in_fence = True
                marker = m
                lang = info.strip()
        elif in_fence and match:
            _indent, m, info = match.groups()
            if m[0] == marker[0] and len(m) >= len(marker) and not info.strip():
                in_fence = False
                lang = ""
    return (marker, lang) if in_fence else None


def _active_table_header_at(text: str, tail_text: Optional[str] = None) -> Optional[str]:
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
    # Heading starts & single newlines
    offset = 0
    for line in text.splitlines(keepends=True):
        if _HEADING_RE.match(line) and offset > 0:
            preferred.add(offset)
        offset += len(line)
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
) -> tuple[int, str, str]:
    """Compute a Markdown-aware split index inside ``raw_segment``.

    Returns ``(split_pos_in_raw, chunk_for_current_card, carry_prefix_for_next_card)``.
    If ``raw_segment`` already fits within ``max_bytes``, returns ``(len(raw_segment), prepared, "")``.
    """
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
        return _fits_prepared(prepare_card_markdown(candidate_raw))

    prepared_full = prepare_card_markdown(raw_segment)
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
        head_rendered = prepare_card_markdown(f"{head_raw.rstrip()}\n{marker}")
        carry_prefix = f"{marker}{lang}\n"
    else:
        table_hdr = _active_table_header_at(head_raw, tail_raw)
        if table_hdr is not None:
            carry_prefix = f"{table_hdr}\n"
        head_rendered = prepare_card_markdown(head_raw.rstrip())

    # Guard against closing-fence addition pushing the chunk slightly over budget
    while cut > 1 and not _fits_prepared(head_rendered):
        cut = max(1, int(cut * 0.85))
        head_raw = raw_segment[:cut]
        tail_raw = raw_segment[cut:]
        fence_state = _open_fence_state_at(head_raw)
        if fence_state is not None:
            carry_prefix = f"{fence_state[0]}{fence_state[1]}\n"
            head_rendered = prepare_card_markdown(f"{head_raw.rstrip()}\n{fence_state[0]}")
        else:
            table_hdr = _active_table_header_at(head_raw, tail_raw)
            carry_prefix = f"{table_hdr}\n" if table_hdr is not None else ""
            head_rendered = prepare_card_markdown(head_raw.rstrip())

    return cut, head_rendered, carry_prefix


def split_markdown_for_cards(
    markdown_text: str,
    *,
    max_bytes: int = MAX_CARD_BYTES,
    card_factory: Optional[Callable[[str], dict[str, Any]]] = None,
    size_fn: Optional[Callable[[dict[str, Any]], int]] = None,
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
