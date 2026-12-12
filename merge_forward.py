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

_MENTION_PLACEHOLDER_RE = re.compile(r"@_user_\d+\s*")
_CARD_MAX_DEPTH = 6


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


def _field(obj: Any, key: str, default: Any = None) -> Any:
    if obj is None:
        return default
    if isinstance(obj, dict):
        return obj.get(key, default)
    return getattr(obj, key, default)


def _parse_json_dict(raw_content: str) -> dict[str, Any]:
    if isinstance(raw_content, dict):
        return raw_content
    if not raw_content:
        return {}
    try:
        loaded = json.loads(raw_content)
    except (TypeError, ValueError):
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


def _build_mention_replacements(mentions: Any) -> dict[str, str]:
    mapping: dict[str, str] = {}
    for m in mentions or ():
        key = str(_field(m, "key") or "").strip()
        if not key:
            continue
        name = str(_field(m, "name") or "").strip()
        mapping[key] = f"@{name}" if name else ""
    return mapping


def _replace_mentions(text: str, mention_map: dict[str, str]) -> str:
    out = text
    for key in sorted(mention_map, key=len, reverse=True):
        out = out.replace(key, mention_map[key])
    return _MENTION_PLACEHOLDER_RE.sub("", out).strip()


def _extract_text_obj(val: Any) -> str:
    if isinstance(val, str):
        return val.strip()
    if isinstance(val, dict):
        return str(val.get("content") or val.get("text") or "").strip()
    return ""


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
        elif tag == "img" and include_images:
            parts.append("[image]")
    return "".join(parts).strip()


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
    if tag == "code_span":
        content = str(prop.get("content") or prop.get("text") or "")
        return f"`{content}`" if content else ""
    if tag in {"plain_text", "lark_md", "text"}:
        return str(prop.get("content") or prop.get("text") or node.get("content") or "")
    if tag in {"a", "link"}:
        label = str(prop.get("content") or prop.get("text") or "").strip()
        href = str(prop.get("href") or prop.get("url") or "").strip()
        return f"[{label}]({href})" if href and label else (href or label)

    sub_elements = prop.get("elements")
    if not isinstance(sub_elements, list):
        sub_elements = node.get("elements")
    if not isinstance(sub_elements, list):
        sub_elements = prop.get("columns")
    if not isinstance(sub_elements, list):
        sub_elements = node.get("columns")

    if tag == "markdown" and isinstance(sub_elements, list):
        return "".join(_extract_raw_card_ast_node(sub, depth + 1) for sub in sub_elements).strip()

    parts: list[str] = []
    if tag == "collapsible_panel":
        hdr = prop.get("header") if isinstance(prop.get("header"), dict) else node.get("header")
        if isinstance(hdr, dict):
            ht = _extract_text_obj(hdr.get("title"))
            if ht:
                parts.append(ht)

    prop_text = _extract_text_obj(prop.get("text")) or str(prop.get("content") or "").strip()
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
        return "[interactive card]"

    lines: list[str] = []
    header = jc.get("header")
    if isinstance(header, dict):
        hdr_prop = header.get("property") if isinstance(header.get("property"), dict) else header
        ht = _extract_text_obj(hdr_prop.get("title"))
        if ht:
            lines.append(ht)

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
    return result or "[interactive card]"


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
        for sub in elem.get("elements") or ():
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
    elif tag == "collapsible_panel":
        hdr = elem.get("header")
        if isinstance(hdr, dict):
            hdr_title = _extract_text_obj(hdr.get("title"))
            if hdr_title:
                lines.append(hdr_title)
        for sub in elem.get("elements") or ():
            _collect_card_element_lines(sub, lines, depth + 1)
    elif tag == "column_set":
        for col in elem.get("columns") or ():
            _collect_card_element_lines(col, lines, depth + 1)
    elif tag in {"column", "form"}:
        for sub in elem.get("elements") or ():
            _collect_card_element_lines(sub, lines, depth + 1)


def _extract_interactive_card_text(raw_content: str) -> str:
    payload = _parse_json_dict(raw_content)
    if not payload:
        return "[interactive card]"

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
                return "[interactive card (content unavailable)]"
        for el in elements:
            _collect_card_element_lines(el, lines, 0)

    result = "\n".join(ln for ln in lines if ln).strip()
    return result or "[interactive card]"


def _extract_child_text(
    item: Any,
    *,
    post_parser: Callable[[str], tuple[str, list[str]]],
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
            loaded = json.loads(raw_content) if raw_content else {}
        except (TypeError, ValueError):
            loaded = None
        if isinstance(loaded, dict):
            raw_text = str(loaded.get("text") or "")
        elif loaded is None:
            raw_text = raw_content
        else:
            raw_text = str(loaded)
        return _replace_mentions(raw_text, mention_map).strip()

    if msg_type == "post":
        text, img_keys = post_parser(raw_content)
        text = _replace_mentions(text, mention_map) if text else ""
        markers: list[str] = []
        if img_keys:
            markers.append("[image]" if len(img_keys) == 1 else f"[image x{len(img_keys)}]")
        n_video = len(_extract_post_media_keys(raw_content))
        if n_video:
            markers.append("[video]" if n_video == 1 else f"[video x{n_video}]")
        for _k, fname in _extract_post_files(raw_content):
            markers.append(f"[file: {fname}]" if fname else "[file]")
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
    if msg_type == "sticker":
        return "[sticker]"
    if msg_type in {"interactive", "card"}:
        return _extract_interactive_card_text(raw_content)
    if msg_type == "share_chat":
        parsed = _parse_json_dict(raw_content)
        chat_label = str(parsed.get("chat_name") or parsed.get("name") or parsed.get("chat_id") or "").strip()
        return f"[shared chat: {chat_label}]" if chat_label else "[shared chat]"
    if msg_type == "share_user":
        return "[shared contact]"
    if msg_type == "location":
        parsed = _parse_json_dict(raw_content)
        loc_name = str(parsed.get("name") or "").strip()
        return f"[location: {loc_name}]" if loc_name else "[location]"
    if msg_type == "system":
        return "[system message]"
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
    try:
        from datetime import datetime, timezone

        return datetime.fromtimestamp(int(str(val)) / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    except (TypeError, ValueError, OverflowError, OSError):
        return ""


def describe_other_message(msg_type: str, raw_content: str) -> str:
    """Readable one-line description for message types without a dedicated renderer.

    Covers folder, hongbao, video_chat, todo, vote, calendar shares, and unknown future types,
    so they never degrade to raw JSON or an opaque ``[xxx message]``.
    """
    t = (msg_type or "").strip().lower()
    p = _parse_json_dict(raw_content)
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
        title = _flatten_text(p.get("summary")) or str(p.get("title") or "").strip()
        due = _fmt_ms(p.get("due_time"))
        label = " ".join(x for x in (title, f"(due {due})" if due else "") if x)
        return f"[task: {label}]" if label else "[task]"
    if t == "vote":
        topic = str(p.get("topic") or "").strip()
        opts = p.get("options")
        opt_text = ", ".join(str(o).strip() for o in opts if str(o).strip()) if isinstance(opts, list) else ""
        label = topic + (f" — options: {opt_text}" if opt_text else "")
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


def _walk_post_resources(raw_content: str) -> list[tuple[str, str, Optional[str]]]:
    """Every downloadable resource in a ``post`` payload as ``(msg_type, key, name)``.

    Scans the whole structure (any locale, ``content``/``content_v2``, ``img``/``media``/``file``
    tags and the top-level ``files`` array) so new layouts don't silently drop attachments.
    """
    payload = _parse_json_dict(raw_content)
    out: list[tuple[str, str, Optional[str]]] = []
    seen: set[tuple[str, str]] = set()

    def add(kind: str, key: Any, name: Any = None) -> None:
        k = str(key or "").strip()
        if k and (kind, k) not in seen:
            seen.add((kind, k))
            out.append((kind, k, str(name or "").strip() or None))

    def walk(node: Any, depth: int = 0) -> None:
        if depth > 12:
            return
        if isinstance(node, dict):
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
            for v in node.values():
                if isinstance(v, (dict, list)):
                    walk(v, depth + 1)
        elif isinstance(node, list):
            for v in node:
                walk(v, depth + 1)

    walk(payload)
    return out


def _extract_post_media_keys(raw_content: str) -> list[str]:
    return [k for t, k, _n in _walk_post_resources(raw_content) if t == "media"]


def _extract_post_files(raw_content: str) -> list[tuple[str, Optional[str]]]:
    """File attachments of a ``post`` (folders skipped)."""
    return [(k, n) for t, k, n in _walk_post_resources(raw_content) if t == "file"]


def _extract_child_media(
    item: Any,
    *,
    post_parser: Callable[[str], tuple[str, list[str]]],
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
        _t, img_keys = post_parser(raw)
        seen: set[tuple[str, str]] = set()
        resources = [("image", str(k).strip(), None) for k in img_keys] + _walk_post_resources(raw)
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
) -> Optional[str]:
    """Build an indented plain-text transcript from ``im.v1.message.get`` items."""
    return expand_merge_forward_items(
        items, root_message_id, post_parser=post_parser,
        max_chars=max_chars, max_depth=max_depth, max_media=0,
    ).transcript


def expand_merge_forward_items(
    items: list[Any],
    root_message_id: str,
    *,
    post_parser: Callable[[str], tuple[str, list[str]]],
    max_chars: int = MERGE_FORWARD_MAX_CHARS,
    max_depth: int = MERGE_FORWARD_MAX_DEPTH,
    max_media: int = MERGE_FORWARD_MAX_MEDIA,
) -> MergeForwardExpansion:
    """Transcript plus downloadable media (capped by ``max_media``; 0 = don't collect)."""
    empty = MergeForwardExpansion(None, [])
    if not items or not root_message_id or max_chars <= 0:
        return empty

    children_by_parent: dict[str, list[Any]] = {}
    for item in items:
        parent_id = str(_field(item, "upper_message_id") or "").strip()
        if parent_id:
            children_by_parent.setdefault(parent_id, []).append(item)

    if root_message_id not in children_by_parent:
        return empty

    for children in children_by_parent.values():
        if len(children) > 1:
            times = [_parse_numeric_create_time(child) for child in children]
            if all(ts is not None for ts in times):
                children.sort(key=lambda c: _parse_numeric_create_time(c) or 0)

    visited: set[str] = {root_message_id}
    media: list[MergeForwardMediaItem] = []
    seen_media: set[tuple[str, str]] = set()
    omitted = 0
    transcript = ""
    truncated = False

    def _append_entry(raw_entry: str, depth: int) -> bool:
        nonlocal transcript, truncated
        indent = "  " * depth
        formatted = indent + raw_entry.replace("\n", f"\n{indent}") if indent else raw_entry
        candidate = f"{transcript}\n{formatted}" if transcript else f"{MERGE_FORWARD_HEADER}\n{formatted}"
        if len(candidate) > max_chars:
            if max_chars >= len(MERGE_FORWARD_TRUNCATION_MARKER):
                cutoff = max_chars - len(MERGE_FORWARD_TRUNCATION_MARKER)
                transcript = candidate[:cutoff].rstrip() + MERGE_FORWARD_TRUNCATION_MARKER
            else:
                transcript = candidate[:max_chars]
            truncated = True
            return False
        transcript = candidate
        return True

    def _walk(parent_id: str, depth: int) -> None:
        nonlocal omitted
        if truncated:
            return
        for item in children_by_parent.get(parent_id, ()):
            if truncated:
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
                header_entry = f"[{sender}] [Nested forwarded chat]" if sender else "[Nested forwarded chat]"
                if not _append_entry(header_entry, depth):
                    return
                _walk(child_id, depth + 1)
                continue

            body_text = _extract_child_text(item, post_parser=post_parser)
            if not body_text:
                continue
            entry = f"[{sender}] {body_text}" if sender else body_text
            if max_media > 0:
                for m in _extract_child_media(item, post_parser=post_parser):
                    mk = (m.msg_type, m.file_key)
                    if mk in seen_media:
                        continue
                    if len(media) >= max_media:
                        omitted += 1
                        continue
                    seen_media.add(mk)
                    media.append(m)
            if not _append_entry(entry, depth):
                return

    _walk(root_message_id, 0)
    if omitted:
        logger.info(
            "[feishu_card2] Capped merge_forward media for %s at %d (omitted %d)",
            root_message_id, max_media, omitted,
        )
    return MergeForwardExpansion(transcript or None, media if transcript else [])


async def fetch_merge_forward_expansion(
    transport: Any,
    message_id: str,
    *,
    post_parser: Callable[[str], tuple[str, list[str]]],
    max_chars: int = MERGE_FORWARD_MAX_CHARS,
    max_media: int = MERGE_FORWARD_MAX_MEDIA,
) -> MergeForwardExpansion:
    """Fetch a ``merge_forward`` via REST; returns transcript and downloadable media."""
    empty = MergeForwardExpansion(None, [])
    if transport is None or not message_id:
        return empty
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
        logger.warning("[feishu_card2] Failed to fetch merge_forward message %s: %s", message_id, exc)
        return empty

    if not getattr(res, "ok", False):
        logger.warning(
            "[feishu_card2] Failed to fetch merge_forward message %s: code=%s msg=%s",
            message_id,
            getattr(res, "code", None),
            getattr(res, "msg", None),
        )
        return empty

    items = _field(getattr(res, "data", None), "items")
    if not isinstance(items, list):
        return empty
    return expand_merge_forward_items(
        items, message_id, post_parser=post_parser, max_chars=max_chars, max_media=max_media,
    )


async def fetch_merge_forward_text(
    transport: Any,
    message_id: str,
    *,
    post_parser: Callable[[str], tuple[str, list[str]]],
    max_chars: int = MERGE_FORWARD_MAX_CHARS,
) -> Optional[str]:
    """Fetch and transcribe a ``merge_forward`` message via Feishu REST ``im.v1.message.get``."""
    return (
        await fetch_merge_forward_expansion(
            transport, message_id, post_parser=post_parser, max_chars=max_chars, max_media=0
        )
    ).transcript
