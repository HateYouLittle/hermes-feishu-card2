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
from typing import Any, Callable, Optional

from .config import MAX_CARD_BYTES, MAX_CARD_ELEMENTS, MAX_CARD_TABLES

ELEMENT_ID_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9_]{0,19}$")
_FENCE_LINE_RE = re.compile(r"^([ \t]*)(`{3,}|~{3,})([^\n]*)$")
_TABLE_SEP_RE = re.compile(r"^\s*\|?(?:\s*:?-{3,}:?\s*\|)+\s*:?-{3,}:?\s*\|?\s*$")
_TABLE_ROW_RE = re.compile(r"^\s*\|.*\|\s*$")
_HEADING_RE = re.compile(r"^#{1,6}\s+")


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


def _format_table_as_code_block(table_lines: list[str]) -> list[str]:
    """Convert raw Markdown pipe-table lines into an aligned ``text`` fenced code block."""
    rows: list[list[str]] = []
    for idx, line in enumerate(table_lines):
        if idx == 1 and _TABLE_SEP_RE.match(line):
            continue
        stripped = line.strip()
        if stripped.startswith("|"):
            stripped = stripped[1:]
        if stripped.endswith("|"):
            stripped = stripped[:-1]
        cells = [cell.strip() for cell in stripped.split("|")]
        rows.append(cells)

    if not rows:
        return ["```text", *table_lines, "```"]

    col_count = max(len(r) for r in rows)
    widths = [0] * col_count
    for row in rows:
        for col_idx, cell in enumerate(row):
            widths[col_idx] = max(widths[col_idx], len(cell))

    formatted: list[str] = ["```text"]
    for r_idx, row in enumerate(rows):
        padded = [
            (row[c] if c < len(row) else "").ljust(widths[c])
            for c in range(col_count)
        ]
        formatted.append(" | ".join(padded).rstrip())
        if r_idx == 0 and len(rows) > 1:
            formatted.append("-+-".join("-" * max(widths[c], 3) for c in range(col_count)))
    formatted.append("```")
    return formatted


def _is_table_header_pair(lines: list[str], idx: int) -> bool:
    if idx + 1 >= len(lines):
        return False
    first = lines[idx]
    second = lines[idx + 1]
    return "|" in first and bool(_TABLE_SEP_RE.match(second))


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
            _indent, marker, _info = fence_match.groups()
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
            in_fence = True
            marker = m
            lang = info.strip()
        elif in_fence and match:
            _indent, m, info = match.groups()
            if m[0] == marker[0] and len(m) >= len(marker) and not info.strip():
                in_fence = False
                lang = ""
    return (marker, lang) if in_fence else None


def _active_table_header_at(text: str) -> Optional[str]:
    """If ``text`` ends inside a Markdown pipe table, return ``header\\nseparator``."""
    lines = text.splitlines()
    if not lines or "|" not in lines[-1]:
        return None
    idx = len(lines) - 1
    while idx >= 0 and "|" in lines[idx] and lines[idx].strip() != "":
        idx -= 1
    start = idx + 1
    if start + 1 < len(lines) and _is_table_header_pair(lines, start):
        return f"{lines[start]}\n{lines[start + 1]}"
    return None


def _candidate_break_positions(text: str) -> list[int]:
    """Find preferred cut indices in descending order: paragraph/heading boundaries, then lines."""
    breaks: set[int] = set()
    # Paragraph breaks (\n\n)
    pos = 0
    while True:
        idx = text.find("\n\n", pos)
        if idx == -1:
            break
        breaks.add(idx)
        pos = idx + 2
    # Heading starts & single newlines
    offset = 0
    for line in text.splitlines(keepends=True):
        if _HEADING_RE.match(line) and offset > 0:
            breaks.add(offset)
        offset += len(line)
        breaks.add(offset)
    return sorted((b for b in breaks if 0 < b < len(text)), reverse=True)


def find_markdown_split_point(
    raw_segment: str,
    *,
    max_bytes: int = MAX_CARD_BYTES,
    card_factory: Optional[Callable[[str], dict[str, Any]]] = None,
) -> tuple[int, str, str]:
    """Compute a Markdown-aware split index inside ``raw_segment``.

    Returns ``(split_pos_in_raw, chunk_for_current_card, carry_prefix_for_next_card)``.
    If ``raw_segment`` already fits within ``max_bytes``, returns ``(len(raw_segment), prepared, "")``.
    """
    def _fits(candidate_raw: str) -> bool:
        prepared = prepare_card_markdown(candidate_raw)
        if card_factory is not None:
            card = card_factory(prepared)
            return (
                measure_card_envelope_bytes(card) <= max_bytes
                and count_card_elements(card) <= MAX_CARD_ELEMENTS
            )
        # Account for JSON escaping overhead conservatively if no card_factory supplied.
        return len(json.dumps({"content": prepared}, ensure_ascii=False).encode("utf-8")) <= max_bytes

    if _fits(raw_segment):
        return len(raw_segment), prepare_card_markdown(raw_segment), ""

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

    # Prefer natural paragraph / heading / line boundary slightly below `best`
    cut = best
    for cand in _candidate_break_positions(raw_segment[: best + 1]):
        if cand >= max(1, best // 2):
            cut = cand
            break

    head_raw = raw_segment[:cut]
    fence_state = _open_fence_state_at(head_raw)
    carry_prefix = ""
    if fence_state is not None:
        marker, lang = fence_state
        head_rendered = prepare_card_markdown(f"{head_raw.rstrip()}\n{marker}")
        carry_prefix = f"{marker}{lang}\n"
    else:
        table_hdr = _active_table_header_at(head_raw)
        if table_hdr is not None:
            carry_prefix = f"{table_hdr}\n"
        head_rendered = prepare_card_markdown(head_raw.rstrip())

    # Guard against closing-fence addition pushing the chunk slightly over budget
    while cut > 1 and not (
        (measure_card_envelope_bytes(card_factory(head_rendered)) <= max_bytes)
        if card_factory is not None
        else (len(json.dumps({"content": head_rendered}, ensure_ascii=False).encode("utf-8")) <= max_bytes)
    ):
        cut = max(1, int(cut * 0.85))
        head_raw = raw_segment[:cut]
        fence_state = _open_fence_state_at(head_raw)
        carry_prefix = f"{fence_state[0]}{fence_state[1]}\n" if fence_state else ""
        head_rendered = prepare_card_markdown(
            f"{head_raw.rstrip()}\n{fence_state[0]}" if fence_state else head_raw.rstrip()
        )

    return cut, head_rendered, carry_prefix


def split_markdown_for_cards(
    markdown_text: str,
    *,
    max_bytes: int = MAX_CARD_BYTES,
    card_factory: Optional[Callable[[str], dict[str, Any]]] = None,
) -> list[str]:
    """Split arbitrary Markdown into Card-2.0-safe chunks with fence/table continuity."""
    if not markdown_text:
        return [" "]

    chunks: list[str] = []
    remaining = markdown_text.replace("\r\n", "\n")
    carry_prefix = ""

    while remaining:
        prefixed = f"{carry_prefix}{remaining}" if carry_prefix else remaining
        # Find split inside `prefixed`
        cut, rendered, next_carry = find_markdown_split_point(
            prefixed,
            max_bytes=max_bytes,
            card_factory=card_factory,
        )
        chunks.append(rendered or " ")
        if cut >= len(prefixed):
            break
        remaining = prefixed[cut:].lstrip("\n")
        carry_prefix = next_carry

    return chunks or [" "]
