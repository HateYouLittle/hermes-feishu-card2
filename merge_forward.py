"""REST expansion and transcription for inbound Feishu ``merge_forward`` messages."""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

logger = logging.getLogger(__name__)

MERGE_FORWARD_MAX_CHARS = 12_000
MERGE_FORWARD_MAX_DEPTH = 5
MERGE_FORWARD_MAX_MEDIA = 10
MERGE_FORWARD_HEADER = "[Forwarded chat history]"
MERGE_FORWARD_TRUNCATION_MARKER = "\n[Forwarded content truncated]"
MERGE_FORWARD_FALLBACK_TEXT = (
    "[User forwarded a merged chat history (merge_forward), but its contents "
    "could not be retrieved. Ask the user to paste the relevant text directly.]"
)
INTERACTIVE_CARD_GENERIC_TEXT = "[interactive card]"
INTERACTIVE_CARD_UNAVAILABLE_TEXT = "[interactive card (content unavailable)]"

_MENTION_PLACEHOLDER_RE = re.compile(r"@_user_\d+[ \t]*")
_CARD_MAX_DEPTH = 6
# A transcript line opening with "[" (even after invisible characters) reads as a new speaker.
_SPEAKER_LOOKALIKE_RE = re.compile(r"[\s\u200b-\u200f\u202a-\u202e\u2060-\u2069\ufeff]*\[")


@dataclass(frozen=True)
class MergeForwardMediaItem:
    file_key: str
    msg_type: str  # image | file | audio | media
    file_name: Optional[str] = None
    child_message_id: str = ""


@dataclass(frozen=True)
class MergeForwardExpansion:
    transcript: Optional[str]
    media: list = field(default_factory=list)
    omitted_media: int = 0


def _field(obj: Any, key: str, default: Any = None) -> Any:
    if obj is None:
        return default
    if isinstance(obj, dict):
        return obj.get(key, default)
    return getattr(obj, key, default)


_MAX_JSON_PARSE_CHARS = 2 * 1024 * 1024
_MAX_MERGE_FORWARD_ITEMS = 2000


def _parse_json_dict(raw_content: str) -> dict[str, Any]:
    if isinstance(raw_content, dict):
        return raw_content
    if not raw_content or (isinstance(raw_content, str) and len(raw_content) > _MAX_JSON_PARSE_CHARS):
        return {}
    try:
        loaded = json.loads(raw_content)
    except (TypeError, ValueError, RecursionError):
        return {}
    return loaded if isinstance(loaded, dict) else {}


def _resolve_sender_label(item: Any) -> str:
    sender = _field(item, "sender")
    if sender is None:
        return ""
    name = str(_field(sender, "name") or "").strip()
    if name:
        return name
    sid = _field(sender, "id")
    if isinstance(sid, (str, int)) and not isinstance(sid, bool):
        sid_str = str(sid).strip()
        if sid_str:
            return sid_str
    elif sid is not None:
        for attr in ("open_id", "user_id"):
            val = str(_field(sid, attr) or "").strip()
            if val:
                return val
    sender_id_obj = _field(sender, "sender_id")
    if sender_id_obj is not None:
        for attr in ("open_id", "user_id"):
            val = str(_field(sender_id_obj, attr) or "").strip()
            if val:
                return val
    return ""


def _transcript_entry(sender: str, body: str) -> str:
    """``[sender] body``, where no line of the untrusted body can pass for another speaker."""
    sender = " ".join(sender.split())
    lines = body.splitlines()
    for idx in range(1 if sender else 0, len(lines)):
        if _SPEAKER_LOOKALIKE_RE.match(lines[idx]):
            lines[idx] = f"| {lines[idx]}"
    body = "\n".join(lines)
    return f"[{sender}] {body}" if sender else body


def _build_mention_replacements(mentions: Any) -> dict[str, str]:
    mapping: dict[str, str] = {}
    if not isinstance(mentions, (list, tuple)):
        return mapping
    for m in mentions:
        key = str(_field(m, "key") or "").strip()
        if not key:
            continue
        name = str(_field(m, "name") or "").strip()
        mapping[key] = f"@{name}" if name else ""
    return mapping


def _replace_mentions(text: str, mention_map: dict[str, str]) -> str:
    if not text:
        return ""
    if mention_map:
        keys_pattern = "|".join(re.escape(key) for key in sorted(mention_map, key=len, reverse=True))
        pattern = re.compile(f"{keys_pattern}|@_user_\\d+[ \\t]*")
        return pattern.sub(lambda m: mention_map.get(m.group(0), ""), text).strip()
    return _MENTION_PLACEHOLDER_RE.sub("", text).strip()


def _extract_text_obj(val: Any, depth: int = 0) -> str:
    if depth > 6 or val is None or isinstance(val, bool):
        return ""
    if isinstance(val, str):
        return val.strip()
    if isinstance(val, (int, float)):
        return str(val).strip()
    if isinstance(val, dict):
        for key in ("content", "text"):
            inner = val.get(key)
            if inner is not None:
                extracted = _extract_text_obj(inner, depth + 1)
                if extracted:
                    return extracted
    return ""


_AST_BLOCK_TAGS = frozenset(
    {"p", "paragraph", "ul", "ol", "li", "blockquote", "heading", "h1", "h2", "h3", "h4", "h5", "h6", "code_block", "hr", "table", "div"}
)
_AST_INLINE_CONTAINER_TAGS = frozenset({"markdown"}) | _AST_BLOCK_TAGS
_AST_INLINE_WRAPPER_TAGS = frozenset({"strong", "em", "b", "i", "span", "del", "s", "u"})


def _extract_inline_row_text(row: list[Any], *, include_images: bool = True) -> str:
    parts: list[str] = []
    for elem in row:
        if not isinstance(elem, dict):
            continue
        tag = str(elem.get("tag") or "").lower()
        if tag in {"text", "md", "plain_text", "lark_md"}:
            parts.append(str(elem.get("text") or elem.get("content") or ""))
        elif tag == "a":
            label = str(elem.get("text") or "").strip()
            href = str(elem.get("href") or "").strip()
            parts.append(f"[{label}]({href})" if href and label else (href or label))
        elif tag == "at":
            user_name = str(elem.get("user_name") or "").strip()
            if user_name:
                parts.append(f"@{user_name}")
        elif tag == "button":
            btn_text = _extract_text_obj(elem.get("text"))
            if btn_text:
                parts.append(btn_text)
        elif tag == "code_block":
            code = str(elem.get("text") or elem.get("content") or "").strip()
            if code:
                parts.append(code)
        elif tag == "emotion":
            emoji = str(elem.get("emoji_type") or "").strip()
            if emoji:
                parts.append(f":{emoji}:")
        elif tag == "hr":
            parts.append("---")
        elif tag == "img" and include_images:
            parts.append("[image]")
    return "".join(parts).strip()


def _format_card_table(columns: Any, rows: Any) -> str:
    """Format a Card 2.0 table element into readable pipe-delimited rows."""
    col_keys: list[str] = []
    headers: list[str] = []
    if isinstance(columns, list):
        for col in columns:
            if not isinstance(col, dict):
                continue
            key = str(col.get("name") or col.get("data_index") or "").strip()
            label = _extract_text_obj(col.get("display_name")) or _extract_text_obj(col.get("title")) or key
            if key or label:
                col_keys.append(key)
                headers.append(label or key)

    def _cell_text(val: Any) -> str:
        if val is None:
            return ""
        if isinstance(val, dict):
            return _extract_text_obj(val) or _flatten_text(val)
        if isinstance(val, list):
            return _flatten_text(val)
        return str(val).strip()

    lines: list[str] = []
    if any(headers):
        lines.append(" | ".join(headers))
    if isinstance(rows, list):
        for row in rows:
            if isinstance(row, dict):
                cells = [_cell_text(row.get(k)) for k in col_keys] if col_keys else [_cell_text(v) for v in row.values()]
            elif isinstance(row, list):
                cells = [_cell_text(v) for v in row]
            else:
                continue
            if any(cells):
                lines.append(" | ".join(cells))
    return "\n".join(lines).strip()


def _is_legacy_upgrade_stub(text: str) -> bool:
    cleaned = text.strip()
    if not cleaned or len(cleaned) > 160:
        return False
    lowered = cleaned.lower()
    return (
        "请升级至最新版本客户端" in cleaned
        or "upgrade to the latest version" in lowered
        or "update to the latest version" in lowered
    )


def _extract_raw_card_ast_node(node: Any, depth: int = 0) -> str:
    if depth > 10 or not isinstance(node, dict):
        return ""
    tag = str(node.get("tag") or "").lower()
    prop = node.get("property") if isinstance(node.get("property"), dict) else {}

    if tag == "br":
        return "\n"
    if tag == "hr":
        return "\n---\n"
    if tag == "code_span":
        content = str(prop.get("content") or prop.get("text") or "")
        return f"`{content}`" if content else ""
    if tag in {"plain_text", "lark_md", "text"}:
        return str(prop.get("content") or prop.get("text") or node.get("content") or node.get("text") or "")
    if tag in {"a", "link"}:
        label = str(prop.get("content") or prop.get("text") or "").strip()
        href = str(prop.get("href") or prop.get("url") or "").strip()
        return f"[{label}]({href})" if href and label else (href or label)
    if tag == "img":
        alt = _extract_text_obj(prop.get("alt") or node.get("alt"))
        return f"[image: {alt}]" if alt else "[image]"
    if tag == "table":
        return _format_card_table(prop.get("columns") or node.get("columns"), prop.get("rows") or node.get("rows"))

    sub_elements = prop.get("elements")
    if not isinstance(sub_elements, list):
        sub_elements = node.get("elements")
    if not isinstance(sub_elements, list):
        sub_elements = prop.get("columns")
    if not isinstance(sub_elements, list):
        sub_elements = node.get("columns")

    if tag == "code_block":
        lang = str(prop.get("language") or node.get("language") or "").strip()
        code = str(prop.get("content") or prop.get("text") or node.get("content") or node.get("text") or "")
        if not code and isinstance(sub_elements, list):
            code = "".join(_extract_raw_card_ast_node(sub, depth + 1) for sub in sub_elements)
        return f"\n```{lang}\n{code}\n```\n" if code else ""

    if tag in _AST_INLINE_WRAPPER_TAGS and isinstance(sub_elements, list):
        return "".join(_extract_raw_card_ast_node(sub, depth + 1) for sub in sub_elements)

    if tag in _AST_INLINE_CONTAINER_TAGS and isinstance(sub_elements, list):
        container_parts: list[str] = []
        prop_text = _extract_text_obj(prop.get("text")) or _extract_text_obj(prop.get("content"))
        if prop_text:
            container_parts.append(prop_text)
        has_block = any(
            isinstance(sub, dict) and str(sub.get("tag") or "").lower() in _AST_BLOCK_TAGS
            for sub in sub_elements
        )
        if not has_block:
            rendered_inline = "".join(_extract_raw_card_ast_node(sub, depth + 1) for sub in sub_elements).strip()
            if rendered_inline:
                container_parts.append(rendered_inline)
            return "\n".join(container_parts).strip()
        chunks: list[str] = []
        inline_buf: list[str] = []
        for sub in sub_elements:
            sub_tag = str(sub.get("tag") or "").lower() if isinstance(sub, dict) else ""
            rendered = _extract_raw_card_ast_node(sub, depth + 1)
            if sub_tag in _AST_BLOCK_TAGS:
                if inline_buf:
                    inline_text = "".join(inline_buf).strip()
                    if inline_text:
                        chunks.append(inline_text)
                    inline_buf.clear()
                blk = rendered.strip()
                if blk:
                    chunks.append(blk)
            else:
                inline_buf.append(rendered)
        if inline_buf:
            inline_text = "".join(inline_buf).strip()
            if inline_text:
                chunks.append(inline_text)
        if chunks:
            container_parts.append("\n".join(chunks).strip())
        return "\n".join(container_parts).strip()

    parts: list[str] = []
    if tag == "collapsible_panel":
        hdr = prop.get("header") if isinstance(prop.get("header"), dict) else node.get("header")
        if isinstance(hdr, dict):
            ht = _extract_text_obj(hdr.get("title"))
            if ht:
                parts.append(ht)

    prop_text = _extract_text_obj(prop.get("text")) or _extract_text_obj(prop.get("content"))
    if prop_text:
        parts.append(prop_text)

    if isinstance(sub_elements, list):
        for sub in sub_elements:
            sub_text = _extract_raw_card_ast_node(sub, depth + 1).strip()
            if sub_text:
                parts.append(sub_text)

    return "\n".join(parts).strip()


def _extract_raw_card_content(payload: dict[str, Any]) -> str:
    raw_jc = payload.get("json_card")
    jc = _parse_json_dict(raw_jc) if isinstance(raw_jc, (str, dict)) else {}
    if not jc:
        return INTERACTIVE_CARD_GENERIC_TEXT

    lines: list[str] = []
    header = jc.get("header")
    if isinstance(header, dict):
        hdr_prop = header.get("property") if isinstance(header.get("property"), dict) else header
        ht = _extract_text_obj(hdr_prop.get("title"))
        if ht:
            lines.append(ht)
        hs = _extract_text_obj(hdr_prop.get("subtitle"))
        if hs:
            lines.append(hs)

    body = jc.get("body")
    if isinstance(body, dict):
        body_text = _extract_raw_card_ast_node(body, 0)
        if body_text:
            lines.append(body_text)

    if not lines:
        cfg = jc.get("config")
        if isinstance(cfg, dict):
            summary_text = _extract_text_obj(cfg.get("summary"))
            if summary_text:
                lines.append(summary_text)

    result = "\n".join(ln for ln in lines if ln).strip()
    return result or INTERACTIVE_CARD_GENERIC_TEXT


def _as_list(val: Any) -> list[Any]:
    """Return ``val`` when it is a list, else ``[]`` (guards scalar/dict fields in untrusted payloads)."""
    return val if isinstance(val, list) else []


def _collect_card_element_lines(elem: Any, lines: list[str], depth: int = 0) -> None:
    if depth > _CARD_MAX_DEPTH:
        return
    if isinstance(elem, list):
        row_text = _extract_inline_row_text(elem)
        if row_text:
            lines.append(row_text)
        return
    if not isinstance(elem, dict):
        return

    tag = str(elem.get("tag") or "").lower()
    if tag in {"markdown", "lark_md", "plain_text"}:
        text = str(elem.get("content") or elem.get("text") or "").strip()
        if text:
            lines.append(text)
    elif tag == "div":
        text = _extract_text_obj(elem.get("text"))
        if text:
            lines.append(text)
        fields = elem.get("fields")
        if isinstance(fields, list):
            for field_item in fields:
                if isinstance(field_item, dict):
                    field_text = _extract_text_obj(field_item.get("text"))
                    if field_text:
                        lines.append(field_text)
    elif tag == "note":
        note_parts: list[str] = []
        for sub in _as_list(elem.get("elements")):
            if isinstance(sub, dict):
                sub_tag = str(sub.get("tag") or "").lower()
                if sub_tag == "img":
                    note_parts.append("[image]")
                else:
                    sub_text = _extract_text_obj(sub)
                    if sub_text:
                        note_parts.append(sub_text)
        if note_parts:
            lines.append(" ".join(note_parts))
    elif tag == "img":
        alt = _extract_text_obj(elem.get("alt"))
        lines.append(f"[image: {alt}]" if alt else "[image]")
    elif tag == "img_combination":
        imgs = elem.get("img_list")
        lines.append(f"[images x{len(imgs)}]" if isinstance(imgs, list) and imgs else "[images]")
    elif tag == "table":
        tbl = _format_card_table(elem.get("columns"), elem.get("rows"))
        if tbl:
            lines.append(tbl)
    elif tag == "action":
        labels = [
            lbl
            for act in _as_list(elem.get("actions"))
            if isinstance(act, dict)
            for lbl in (_extract_text_obj(act.get("text")),)
            if lbl
        ]
        if labels:
            lines.append(" | ".join(labels))
    elif tag == "button":
        btn_text = _extract_text_obj(elem.get("text"))
        if btn_text:
            lines.append(btn_text)
    elif tag == "chart":
        spec = elem.get("chart_spec")
        title = ""
        if isinstance(spec, dict):
            raw_title = spec.get("title")
            title = _extract_text_obj(raw_title.get("text") if isinstance(raw_title, dict) else raw_title)
        lines.append(f"[chart: {title}]" if title else "[chart]")
    elif tag == "person":
        label = str(elem.get("name") or elem.get("user_name") or elem.get("user_id") or "").strip()
        lines.append(f"[person: {label}]" if label else "[person]")
    elif tag == "person_list":
        persons = elem.get("persons")
        if isinstance(persons, list) and persons:
            labels = [
                str(p.get("name") or p.get("user_name") or p.get("user_id") or "").strip()
                if isinstance(p, dict)
                else str(p or "").strip()
                for p in persons
            ]
            labels = [x for x in labels if x]
            lines.append(f"[persons: {', '.join(labels)}]" if labels else f"[persons x{len(persons)}]")
        else:
            lines.append("[persons]")
    elif tag == "hr":
        lines.append("---")
    elif tag == "collapsible_panel":
        hdr = elem.get("header")
        if isinstance(hdr, dict):
            hdr_title = _extract_text_obj(hdr.get("title"))
            if hdr_title:
                lines.append(hdr_title)
        for sub in _as_list(elem.get("elements")):
            _collect_card_element_lines(sub, lines, depth + 1)
    elif tag == "column_set":
        for col in _as_list(elem.get("columns")):
            _collect_card_element_lines(col, lines, depth + 1)
    elif tag in {"column", "form", "interactive_container"}:
        for sub in _as_list(elem.get("elements")):
            _collect_card_element_lines(sub, lines, depth + 1)


def extract_interactive_card_text(raw_content: str) -> str:
    """Extract readable plain text from Feishu Schema 1.0/2.0 or raw_card_content payloads."""
    payload = _parse_json_dict(raw_content)
    if not payload:
        return INTERACTIVE_CARD_GENERIC_TEXT

    if "json_card" in payload:
        return _extract_raw_card_content(payload)

    lines: list[str] = []
    top_title = payload.get("title")
    if isinstance(top_title, str) and top_title.strip():
        lines.append(top_title.strip())

    header = payload.get("header")
    if isinstance(header, dict):
        hdr_title = _extract_text_obj(header.get("title"))
        if hdr_title:
            lines.append(hdr_title)
        hdr_subtitle = _extract_text_obj(header.get("subtitle"))
        if hdr_subtitle:
            lines.append(hdr_subtitle)

    body = payload.get("body")
    if isinstance(body, dict) and isinstance(body.get("elements"), list):
        elements = body["elements"]
    else:
        elements = payload.get("elements")

    if isinstance(elements, list):
        if not lines and elements and all(isinstance(el, list) for el in elements):
            non_img_text = "\n".join(
                t for t in (_extract_inline_row_text(row, include_images=False) for row in elements) if t
            )
            if _is_legacy_upgrade_stub(non_img_text):
                return INTERACTIVE_CARD_UNAVAILABLE_TEXT
        for el in elements:
            _collect_card_element_lines(el, lines, 0)

    result = "\n".join(ln for ln in lines if ln).strip()
    return result or INTERACTIVE_CARD_GENERIC_TEXT


_extract_interactive_card_text = extract_interactive_card_text


def _call_post_parser(
    post_parser: Callable[..., tuple[str, list[str]]],
    raw_content: str,
    lang: Optional[str] = None,
) -> tuple[str, list[str]]:
    if lang is not None:
        try:
            return post_parser(raw_content, lang=lang)
        except TypeError as exc:
            if "lang" not in str(exc):
                raise
    return post_parser(raw_content)


def _extract_child_text(
    item: Any,
    *,
    post_parser: Callable[[str], tuple[str, list[str]]],
    lang: Optional[str] = None,
) -> str:
    if bool(_field(item, "deleted")):
        return "[deleted message]"

    msg_type = str(_field(item, "msg_type") or _field(item, "message_type") or "").strip().lower()
    body = _field(item, "body")
    raw_content = _field(body, "content") if body is not None else None
    if raw_content is None:
        raw_content = _field(item, "content", "")
    if raw_content is None:
        raw_content = ""
    if not isinstance(raw_content, str):
        if isinstance(raw_content, (dict, list)):
            raw_content = json.dumps(raw_content, ensure_ascii=False)
        else:
            raw_content = str(raw_content)

    mention_map = _build_mention_replacements(_field(item, "mentions"))

    if msg_type == "text":
        try:
            loaded = json.loads(raw_content) if (raw_content and len(raw_content) <= _MAX_JSON_PARSE_CHARS) else {}
        except (TypeError, ValueError, RecursionError):
            loaded = None
        if isinstance(loaded, dict):
            raw_text = str(loaded.get("text") or "")
        elif loaded is None:
            raw_text = raw_content
        else:
            raw_text = str(loaded)
        return _replace_mentions(raw_text, mention_map).strip()

    if msg_type == "post":
        text, img_keys = _call_post_parser(post_parser, raw_content, lang=lang)
        text = _replace_mentions(text, mention_map) if text else ""
        resources = _walk_post_resources(raw_content, lang=lang)
        unique_imgs: list[str] = []
        seen_imgs: set[str] = set()
        for k in [str(x).strip() for x in img_keys] + [k for t, k, _n in resources if t == "image"]:
            if k and k not in seen_imgs:
                seen_imgs.add(k)
                unique_imgs.append(k)
        markers: list[str] = []
        if unique_imgs:
            markers.append("[image]" if len(unique_imgs) == 1 else f"[image x{len(unique_imgs)}]")
        n_video = sum(1 for t, _k, _n in resources if t == "media")
        if n_video:
            markers.append("[video]" if n_video == 1 else f"[video x{n_video}]")
        for t, _k, fname in resources:
            if t == "file":
                markers.append(f"[file: {fname}]" if fname else "[file]")
        for folder_name in _extract_post_folders(raw_content, lang=lang):
            markers.append(f"[folder: {folder_name}]" if folder_name else "[folder]")
        if markers:
            marker = " ".join(markers)
            return f"{text} {marker}" if text else marker
        return text

    if msg_type == "image":
        return "[image]"
    if msg_type == "file":
        parsed = _parse_json_dict(raw_content)
        file_name = str(parsed.get("file_name") or "").strip()
        return f"[file: {file_name}]" if file_name else "[file]"
    if msg_type == "audio":
        return "[audio]"
    if msg_type == "media":
        parsed = _parse_json_dict(raw_content)
        file_name = str(parsed.get("file_name") or "").strip()
        return f"[video: {file_name}]" if file_name else "[video]"
    if msg_type in {"interactive", "card"}:
        return extract_interactive_card_text(raw_content)
    if msg_type == "merge_forward":
        return "[nested forwarded chat]"
    if msg_type:
        return describe_other_message(msg_type, raw_content)
    return ""


def _flatten_text(val: Any, depth: int = 0) -> str:
    """Best-effort plain text from nested str/dict/list payloads (todo summaries etc.)."""
    if depth > 6 or val is None:
        return ""
    if isinstance(val, str):
        return val.strip()
    if isinstance(val, list):
        return " ".join(t for t in (_flatten_text(v, depth + 1) for v in val) if t)
    if isinstance(val, dict):
        for k in ("text", "content", "title"):
            if k in val:
                t = _flatten_text(val[k], depth + 1)
                if t:
                    return t
    return ""


def _fmt_ms(val: Any) -> str:
    if val is None or isinstance(val, bool):
        return ""
    try:
        ts = int(val) if isinstance(val, (int, float)) else int(str(val).strip())
    except (TypeError, ValueError, OverflowError):
        return ""
    if ts <= 0:
        return ""
    seconds = ts / 1000.0 if ts >= 10_000_000_000 else float(ts)
    try:
        from datetime import datetime, timezone

        return datetime.fromtimestamp(seconds, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    except (TypeError, ValueError, OverflowError, OSError):
        return ""


def describe_other_message(msg_type: str, raw_content: str) -> str:
    """Readable one-line description for message types without a dedicated renderer.

    Covers share_chat, share_user, location, system, sticker, folder, hongbao,
    video_chat, todo, vote, calendar shares, and unknown future types,
    so they never degrade to raw JSON or an opaque ``[xxx message]``.
    """
    t = (msg_type or "").strip().lower()
    p = _parse_json_dict(raw_content)
    if t == "share_chat":
        chat_label = str(p.get("chat_name") or p.get("name") or p.get("chat_id") or "").strip()
        return f"[shared chat: {chat_label}]" if chat_label else "[shared chat]"
    if t == "share_user":
        user_label = str(p.get("user_name") or p.get("name") or p.get("user_id") or "").strip()
        return f"[shared contact: {user_label}]" if user_label else "[shared contact]"
    if t == "location":
        loc_name = str(p.get("name") or "").strip()
        address = str(p.get("address") or "").strip()
        if loc_name and address and address != loc_name:
            place = f"{loc_name}, {address}"
        else:
            place = loc_name or address
        raw_lat = p.get("latitude")
        raw_lng = p.get("longitude")
        lat = "" if raw_lat is None or isinstance(raw_lat, bool) else str(raw_lat).strip()
        lng = "" if raw_lng is None or isinstance(raw_lng, bool) else str(raw_lng).strip()
        coords = f"{lat}, {lng}" if lat and lng else ""
        if place and coords:
            return f"[location: {place} ({coords})]"
        if place:
            return f"[location: {place}]"
        if coords:
            return f"[location: {coords}]"
        return "[location]"
    if t == "system":
        template = str(p.get("template") or "").strip()
        if template:
            def _join_names(val: Any) -> str:
                if isinstance(val, list):
                    return ", ".join(str(x).strip() for x in val if x is not None and str(x).strip())
                return "" if val is None else str(val).strip()

            rendered = template
            rendered = rendered.replace("{from_user}", _join_names(p.get("from_user")))
            rendered = rendered.replace("{to_chatters}", _join_names(p.get("to_chatters")))
            rendered = rendered.replace("{divider_text}", _extract_text_obj(p.get("divider_text")))
            rendered = " ".join(rendered.split()).strip()
            if rendered:
                return f"[system: {rendered}]"
        return "[system message]"
    if t == "folder":
        name = str(p.get("file_name") or "").strip()
        return f"[folder: {name}]" if name else "[folder]"
    if t == "hongbao":
        return "[red packet]"
    if t == "video_chat":
        topic = str(p.get("topic") or "").strip()
        start = _fmt_ms(p.get("start_time"))
        label = " ".join(x for x in (topic, f"({start})" if start else "") if x)
        return f"[video call: {label}]" if label else "[video call]"
    if t == "todo":
        summary = p.get("summary")
        title_parts: list[str] = []
        if isinstance(summary, dict):
            s_title = str(summary.get("title") or "").strip()
            if s_title:
                title_parts.append(s_title)
            s_rows = summary.get("content")
            if not isinstance(s_rows, list) or not s_rows:
                s_rows = summary.get("content_v2")
            if isinstance(s_rows, list):
                row_texts = [
                    rt
                    for row in s_rows
                    if isinstance(row, list)
                    for rt in (_extract_inline_row_text(row),)
                    if rt
                ]
                if row_texts:
                    title_parts.append(" ".join(row_texts))
            elif not title_parts:
                flat = _flatten_text(summary)
                if flat:
                    title_parts.append(flat)
        else:
            flat = _flatten_text(summary)
            if flat:
                title_parts.append(flat)
        title = " — ".join(title_parts) if title_parts else str(p.get("title") or "").strip()
        due = _fmt_ms(p.get("due_time"))
        label = " ".join(x for x in (title, f"(due {due})" if due else "") if x)
        return f"[task: {label}]" if label else "[task]"
    if t == "vote":
        topic = str(p.get("topic") or "").strip()
        opts = p.get("options")
        opt_items: list[str] = []
        if isinstance(opts, list):
            for o in opts:
                txt = _flatten_text(o) if isinstance(o, (dict, list)) else str(o or "").strip()
                if txt:
                    opt_items.append(txt)
        opt_text = ", ".join(opt_items)
        if topic and opt_text:
            label = f"{topic} — options: {opt_text}"
        elif topic:
            label = topic
        elif opt_text:
            label = f"options: {opt_text}"
        else:
            label = ""
        return f"[vote: {label}]" if label else "[vote]"
    if t in {"share_calendar_event", "calendar", "general_calendar", "share_calendar"}:
        summary = str(p.get("summary") or "").strip()
        start, end = _fmt_ms(p.get("start_time")), _fmt_ms(p.get("end_time"))
        when = f"{start} - {end}" if start and end else (start or end)
        label = " ".join(x for x in (summary, f"({when})" if when else "") if x)
        return f"[calendar event: {label}]" if label else "[calendar event]"
    if t == "sticker":
        return "[sticker]"
    # Unknown/future type: surface any obvious human-readable field.
    for key in ("summary", "title", "topic", "text", "name", "file_name", "chat_name"):
        label = _flatten_text(p.get(key))
        if label:
            return f"[{t}: {label}]"
    return f"[{t} message]"


def _has_post_body_content(obj: dict[str, Any]) -> bool:
    if not obj:
        return False
    for key in ("title", "content", "content_v2", "files"):
        val = obj.get(key)
        if isinstance(val, str) and val.strip():
            return True
        if isinstance(val, (list, dict)) and len(val) > 0:
            return True
    return False


def resolve_post_body(payload: dict[str, Any], *, lang: Optional[str] = None) -> dict[str, Any]:
    """Select the primary locale body of a Feishu ``post`` payload."""
    if isinstance(payload.get("content"), list):
        return payload
    norm_lang = str(lang or "").strip().lower()
    if norm_lang.startswith("en"):
        locale_order = ("en_us", "zh_cn", "ja_jp")
    else:
        locale_order = ("zh_cn", "en_us", "ja_jp")
    first_empty_dict: Optional[dict[str, Any]] = None
    for locale_key in locale_order:
        candidate = payload.get(locale_key)
        if isinstance(candidate, dict):
            if _has_post_body_content(candidate):
                return candidate
            if first_empty_dict is None:
                first_empty_dict = candidate
    if isinstance(payload.get("content_v2"), list):
        return payload
    first_populated = next(
        (v for v in payload.values() if isinstance(v, dict) and _has_post_body_content(v)),
        None,
    )
    if first_populated is not None:
        return first_populated
    first_dict = next(
        (v for v in payload.values() if isinstance(v, dict) and any(k in v for k in ("content", "content_v2", "files"))),
        None,
    )
    if first_dict is not None:
        return first_dict
    return first_empty_dict if first_empty_dict is not None else payload


def _walk_post_scope(
    raw_content: str,
    on_node: Callable[[dict[str, Any]], None],
    *,
    lang: Optional[str] = None,
) -> None:
    """Walk the active locale body (plus top-level ``content_v2``/``files`` if wrapped)."""
    payload = _parse_json_dict(raw_content)
    if not payload:
        return
    body = resolve_post_body(payload, lang=lang)

    def walk(node: Any, depth: int = 0) -> None:
        if depth > 12:
            return
        if isinstance(node, dict):
            on_node(node)
            for v in node.values():
                if isinstance(v, (dict, list)):
                    walk(v, depth + 1)
        elif isinstance(node, list):
            for v in node:
                walk(v, depth + 1)

    walk(body)
    if body is not payload:
        if isinstance(payload.get("content_v2"), (dict, list)):
            walk(payload["content_v2"])
        if isinstance(payload.get("files"), list):
            on_node({"files": payload["files"]})


def _walk_post_resources(raw_content: str, *, lang: Optional[str] = None) -> list[tuple[str, str, Optional[str]]]:
    """Every downloadable resource in a ``post`` payload as ``(msg_type, key, name)``.

    Scans the active locale body (plus top-level ``content_v2``/``files``) for
    ``img``/``media``/``file`` tags and ``files`` arrays (skipping folders).
    """
    out: list[tuple[str, str, Optional[str]]] = []
    seen: set[tuple[str, str]] = set()

    def add(kind: str, key: Any, name: Any = None) -> None:
        k = str(key or "").strip()
        if k and (kind, k) not in seen:
            seen.add((kind, k))
            out.append((kind, k, str(name or "").strip() or None))

    def visit(node: dict[str, Any]) -> None:
        tag = str(node.get("tag") or "").lower()
        if tag == "img":
            add("image", node.get("image_key"))
        elif tag == "media":
            add("media", node.get("file_key"))
        elif tag == "file":
            add("file", node.get("file_key"), node.get("file_name"))
        files = node.get("files")
        if isinstance(files, list):
            for f in files:
                if isinstance(f, dict) and not f.get("is_folder"):
                    add("file", f.get("file_key"), f.get("file_name"))

    _walk_post_scope(raw_content, visit, lang=lang)
    return out


def _extract_post_folders(raw_content: str, *, lang: Optional[str] = None) -> list[str]:
    """Folder names attached via ``files`` arrays with ``is_folder=True``."""
    folders: list[str] = []
    seen: set[tuple[str, str]] = set()

    def visit(node: dict[str, Any]) -> None:
        files = node.get("files")
        if isinstance(files, list):
            for f in files:
                if isinstance(f, dict) and f.get("is_folder"):
                    fk = str(f.get("file_key") or "").strip()
                    name = str(f.get("file_name") or "").strip()
                    sig = (fk, name)
                    if sig not in seen:
                        seen.add(sig)
                        folders.append(name)

    _walk_post_scope(raw_content, visit, lang=lang)
    return folders


def _extract_post_media_keys(raw_content: str) -> list[str]:
    return [k for t, k, _n in _walk_post_resources(raw_content) if t == "media"]


def _extract_post_files(raw_content: str) -> list[tuple[str, Optional[str]]]:
    """File attachments of a ``post`` (folders skipped)."""
    return [(k, n) for t, k, n in _walk_post_resources(raw_content) if t == "file"]


def _extract_child_media(
    item: Any,
    *,
    post_parser: Callable[[str], tuple[str, list[str]]],
    lang: Optional[str] = None,
) -> list[MergeForwardMediaItem]:
    """Downloadable resources (image/file/audio/video) of a child; deleted/other types yield none."""
    if bool(_field(item, "deleted")):
        return []
    msg_type = str(_field(item, "msg_type") or _field(item, "message_type") or "").strip().lower()
    body = _field(item, "body")
    raw = _field(body, "content") if body is not None else None
    if raw is None:
        raw = _field(item, "content", "")
    if isinstance(raw, (dict, list)):
        raw = json.dumps(raw, ensure_ascii=False)
    raw = "" if raw is None else str(raw)
    cid = str(_field(item, "message_id") or "").strip()
    out: list[MergeForwardMediaItem] = []
    if msg_type == "post":
        _t, img_keys = _call_post_parser(post_parser, raw, lang=lang)
        seen: set[tuple[str, str]] = set()
        resources = [("image", str(k).strip(), None) for k in img_keys] + _walk_post_resources(raw, lang=lang)
        for kind, k, name in resources:
            if k and (kind, k) not in seen:
                seen.add((kind, k))
                out.append(MergeForwardMediaItem(k, kind, name, cid))
    elif msg_type == "image":
        k = str(_parse_json_dict(raw).get("image_key") or "").strip()
        if k:
            out.append(MergeForwardMediaItem(k, "image", None, cid))
    elif msg_type in {"file", "audio", "media"}:
        parsed = _parse_json_dict(raw)
        k = str(parsed.get("file_key") or "").strip()
        name = str(parsed.get("file_name") or "").strip() or None
        if k:
            out.append(MergeForwardMediaItem(k, msg_type, name, cid))
    return out


def _parse_numeric_create_time(item: Any) -> Optional[int]:
    raw = _field(item, "create_time")
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw
    if isinstance(raw, str):
        s = raw.strip()
        if s and (s.isdigit() or (len(s) > 1 and s[0] in "+-" and s[1:].isdigit())):
            return int(s)
    return None


def format_merge_forward_items(
    items: list[Any],
    root_message_id: str,
    *,
    post_parser: Callable[[str], tuple[str, list[str]]],
    max_chars: int = MERGE_FORWARD_MAX_CHARS,
    max_depth: int = MERGE_FORWARD_MAX_DEPTH,
    lang: Optional[str] = None,
) -> Optional[str]:
    """Build an indented plain-text transcript from ``im.v1.message.get`` items."""
    return expand_merge_forward_items(
        items, root_message_id, post_parser=post_parser,
        max_chars=max_chars, max_depth=max_depth, max_media=0, lang=lang,
    ).transcript


def expand_merge_forward_items(
    items: list[Any],
    root_message_id: str,
    *,
    post_parser: Callable[[str], tuple[str, list[str]]],
    max_chars: int = MERGE_FORWARD_MAX_CHARS,
    max_depth: int = MERGE_FORWARD_MAX_DEPTH,
    max_media: int = MERGE_FORWARD_MAX_MEDIA,
    lang: Optional[str] = None,
) -> MergeForwardExpansion:
    """Transcript plus downloadable media (capped by ``max_media``; 0 = don't collect)."""
    empty = MergeForwardExpansion(None, [])
    if not items or not root_message_id or max_chars <= 0:
        return empty

    children_by_parent: dict[str, list[Any]] = {}
    seen_edges: set[tuple[str, str]] = set()
    for item in list(items)[:_MAX_MERGE_FORWARD_ITEMS]:
        parent_id = str(_field(item, "upper_message_id") or "").strip()
        item_id = str(_field(item, "message_id") or "").strip()
        if parent_id and parent_id != item_id:
            if item_id:
                edge = (parent_id, item_id)
                if edge in seen_edges:
                    continue
                seen_edges.add(edge)
            children_by_parent.setdefault(parent_id, []).append(item)

    if root_message_id not in children_by_parent:
        return empty

    for children in children_by_parent.values():
        if len(children) > 1:
            indexed = [(idx, _parse_numeric_create_time(child), child) for idx, child in enumerate(children)]
            if any(ts is not None for _idx, ts, _c in indexed):
                indexed.sort(key=lambda t: (0 if t[1] is not None else 1, t[1] if t[1] is not None else 0, t[0]))
                children[:] = [c for _idx, _ts, c in indexed]

    visited: set[str] = {root_message_id}
    media: list[MergeForwardMediaItem] = []
    seen_media: set[tuple[str, str]] = set()
    omitted = 0
    parts: list[str] = []
    transcript_len = 0
    overflow: Optional[str] = None  # set once an entry no longer fits; later ones are only counted

    def _append_entry(raw_entry: str, depth: int) -> None:
        nonlocal transcript_len, overflow
        if overflow is not None:
            return
        indent = "  " * depth
        formatted = indent + raw_entry.replace("\n", f"\n{indent}") if indent else raw_entry
        if not parts:
            projected = len(MERGE_FORWARD_HEADER) + 1 + len(formatted)
        else:
            projected = transcript_len + 1 + len(formatted)
        if projected > max_chars:
            overflow = f"{MERGE_FORWARD_HEADER}\n{formatted}" if not parts else ("\n".join(parts) + "\n" + formatted)
            return
        if not parts:
            parts.append(MERGE_FORWARD_HEADER)
            transcript_len = len(MERGE_FORWARD_HEADER)
        parts.append(formatted)
        transcript_len += 1 + len(formatted)

    def _walk(parent_id: str, depth: int) -> None:
        nonlocal omitted
        for item in children_by_parent.get(parent_id, ()):
            if overflow is not None and max_media <= 0:
                return
            sender = _resolve_sender_label(item)
            msg_type = str(_field(item, "msg_type") or _field(item, "message_type") or "").strip().lower()
            child_id = str(_field(item, "message_id") or "").strip()
            is_deleted = bool(_field(item, "deleted"))

            if (
                not is_deleted
                and msg_type == "merge_forward"
                and child_id
                and child_id not in visited
                and child_id in children_by_parent
                and depth < max_depth
            ):
                visited.add(child_id)
                header_entry = (
                    _transcript_entry(sender, "[Nested forwarded chat]") if sender else "[Nested forwarded chat]"
                )
                _append_entry(header_entry, depth)
                _walk(child_id, depth + 1)
                continue

            body_text = _extract_child_text(item, post_parser=post_parser, lang=lang)
            if not body_text:
                continue
            entry = _transcript_entry(sender, body_text)
            _append_entry(entry, depth)
            if max_media > 0:
                for m in _extract_child_media(item, post_parser=post_parser, lang=lang):
                    mk = (m.msg_type, m.file_key)
                    if mk in seen_media:
                        continue
                    seen_media.add(mk)
                    if overflow is not None or len(media) >= max_media:
                        omitted += 1
                        continue
                    media.append(m)

    _walk(root_message_id, 0)
    transcript = "\n".join(parts) if parts else ""
    if overflow is not None:
        note = f"\n[Note: {omitted} attachment(s) omitted]" if omitted else ""
        tail = note + MERGE_FORWARD_TRUNCATION_MARKER
        if len(tail) > max_chars:
            tail = MERGE_FORWARD_TRUNCATION_MARKER
        if len(tail) <= max_chars:
            transcript = overflow[: max_chars - len(tail)].rstrip() + tail
        else:
            transcript = overflow[:max_chars]
    if omitted:
        logger.info(
            "[feishu_card2] Capped merge_forward media for %s at %d (omitted %d)",
            root_message_id, max_media, omitted,
        )
        if transcript and overflow is None:
            note = f"\n[Note: {omitted} additional attachment(s) omitted (limit: {max_media})]"
            if len(transcript) + len(note) <= max_chars:
                transcript += note
            elif max_chars >= len(note):
                cutoff = max_chars - len(note)
                transcript = transcript[:cutoff].rstrip() + note
    return MergeForwardExpansion(transcript or None, media if transcript else [], omitted if transcript else 0)


async def _fetch_message_items(transport: Any, message_id: str, *, label: str) -> Optional[list[Any]]:
    """Call ``im.v1.message.get`` with ``card_msg_content_type=user_card_content`` and return items."""
    if transport is None or not message_id:
        return None
    try:
        if hasattr(transport, "get_message"):
            res = await transport.get_message(message_id)
        else:
            res = await transport.request_json(
                "GET",
                "/open-apis/im/v1/messages/:message_id",
                paths={"message_id": message_id},
                queries=[("card_msg_content_type", "user_card_content")],
            )
    except Exception as exc:
        logger.warning("[feishu_card2] Failed to fetch %s message %s: %s", label, message_id, exc)
        return None

    if not getattr(res, "ok", False):
        logger.warning(
            "[feishu_card2] Failed to fetch %s message %s: code=%s msg=%s",
            label,
            message_id,
            getattr(res, "code", None),
            getattr(res, "msg", None),
        )
        return None

    items = _field(getattr(res, "data", None), "items")
    return items if isinstance(items, list) and items else None


async def fetch_interactive_card_text(transport: Any, message_id: str) -> Optional[str]:
    """Backfill a standalone Card 2.0 message via ``im.v1.message.get`` (``user_card_content``)."""
    items = await _fetch_message_items(transport, message_id, label="interactive")
    if not items:
        return None
    target = next((it for it in items if str(_field(it, "message_id") or "").strip() == message_id), items[0])
    body = _field(target, "body")
    raw_content = _field(body, "content") if body is not None else None
    if raw_content is None:
        raw_content = _field(target, "content", "")
    if isinstance(raw_content, (dict, list)):
        raw_content = json.dumps(raw_content, ensure_ascii=False)
    elif raw_content is None:
        raw_content = ""
    else:
        raw_content = str(raw_content)
    parsed = extract_interactive_card_text(raw_content)
    if not parsed or parsed in {INTERACTIVE_CARD_UNAVAILABLE_TEXT, INTERACTIVE_CARD_GENERIC_TEXT}:
        return None
    return parsed


async def fetch_merge_forward_expansion(
    transport: Any,
    message_id: str,
    *,
    post_parser: Callable[[str], tuple[str, list[str]]],
    max_chars: int = MERGE_FORWARD_MAX_CHARS,
    max_media: int = MERGE_FORWARD_MAX_MEDIA,
    lang: Optional[str] = None,
) -> MergeForwardExpansion:
    """Fetch a ``merge_forward`` via REST; returns transcript and downloadable media."""
    empty = MergeForwardExpansion(None, [])
    items = await _fetch_message_items(transport, message_id, label="merge_forward")
    if not items:
        return empty
    return expand_merge_forward_items(
        items, message_id, post_parser=post_parser, max_chars=max_chars, max_media=max_media, lang=lang,
    )


async def fetch_merge_forward_text(
    transport: Any,
    message_id: str,
    *,
    post_parser: Callable[[str], tuple[str, list[str]]],
    max_chars: int = MERGE_FORWARD_MAX_CHARS,
    lang: Optional[str] = None,
) -> Optional[str]:
    """Fetch and transcribe a ``merge_forward`` message via Feishu REST ``im.v1.message.get``."""
    return (
        await fetch_merge_forward_expansion(
            transport, message_id, post_parser=post_parser, max_chars=max_chars, max_media=0, lang=lang,
        )
    ).transcript
