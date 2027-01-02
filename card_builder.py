"""Schema 2.0 & CardKit v1 JSON template builders."""

from __future__ import annotations

import json
import re
from datetime import datetime
from typing import Any, Callable, Optional

from .card_budget import (
    escape_lark_tag_openers,
    measure_card_envelope_bytes,
    neutralize_invalid_user_tags,
    open_fence_state_at,
    prepare_card_markdown,
    sanitize_card_schema2,
    validate_element_id,
)
from .config import MAX_CARD_BYTES
from .i18n import get_approval_choice_label, t

EL_STATUS_PLACEHOLDER = validate_element_id("status_placeholder")
EL_THINKING_PANEL = validate_element_id("thinking_panel")
EL_THINKING_MD = validate_element_id("thinking_md")
EL_THINKING_DIV = validate_element_id("think_div")
EL_PANEL_DIVIDER = validate_element_id("panel_divider")
EL_TOOLS_MD = validate_element_id("tools_md")
EL_PANEL_NOTICE = validate_element_id("panel_notice")
EL_MD_BODY = validate_element_id("md_body")
EL_FOOTER_NOTE = validate_element_id("footer_note")
EL_STOP_BAR = validate_element_id("stop_bar")
EL_STOP_BTN = validate_element_id("stop_btn")


def tool_slot_id(index: int) -> str:
    """Return validated element ID ``tool_0``, ``tool_1``, ... for fixed-window tool slots."""
    return validate_element_id(f"tool_{index}")


def build_panel_header(title: str) -> dict[str, Any]:
    """Build ``collapsible_panel`` header dict preserving collapse chevron styling."""
    return {
        "title": {"tag": "plain_text", "content": (title or " ")[:60]},
        "vertical_align": "center",
        "icon": {
            "tag": "standard_icon",
            "token": "down-small-ccm_outlined",
            "size": "16px 16px",
        },
        "icon_position": "right",
        "icon_expanded_angle": -180,
    }


def build_compact_status_div(
    content: str,
    *,
    element_id: str = EL_STATUS_PLACEHOLDER,
) -> dict[str, Any]:
    """Build a single-line height-locked live status bar element (Scheme B / initial placeholder)."""
    return {
        "tag": "div",
        "element_id": validate_element_id(element_id),
        "text": {
            "tag": "lark_md",
            "content": prepare_card_markdown(
                content.strip() or " ", max_tables=0, allow_mentions=False, escape_tags=True
            )
            or " ",
            "text_size": "notation",
            "text_color": "grey",
            "lines": 1,
        },
    }


def build_live_thinking_div(content: str, *, lines: int = 2) -> dict[str, Any]:
    """Build a height-locked ``plain_text`` preview block for live reasoning in fixed-window mode."""
    clamped_lines = max(1, min(6, int(lines)))
    return {
        "tag": "div",
        "element_id": EL_THINKING_DIV,
        "text": {
            "tag": "plain_text",
            "content": content.strip() or " ",
            "text_size": "notation",
            "text_color": "grey",
            "lines": clamped_lines,
        },
    }


def build_live_tool_div(index: int, content: str) -> dict[str, Any]:
    """Build a single-line height-locked live tool slot row for fixed-window mode."""
    return {
        "tag": "div",
        "element_id": tool_slot_id(index),
        "text": {
            "tag": "lark_md",
            "content": prepare_card_markdown(
                content.strip() or " ", max_tables=0, allow_mentions=False, escape_tags=True
            )
            or " ",
            "text_size": "notation",
            "lines": 1,
        },
    }


def build_live_notice_div(content: str) -> dict[str, Any]:
    """Build a single-line height-locked notice row inside the fixed-window panel."""
    return {
        "tag": "div",
        "element_id": EL_PANEL_NOTICE,
        "text": {
            "tag": "lark_md",
            "content": prepare_card_markdown(
                content.strip() or " ", max_tables=0, allow_mentions=False, escape_tags=True
            )
            or " ",
            "text_size": "notation",
            "text_color": "grey",
            "lines": 1,
        },
    }


def build_stop_button_bar(
    *,
    chat_id: str,
    thread_id: Optional[str] = None,
    lang: Optional[str] = None,
) -> dict[str, Any]:
    """Build a subtle right-aligned tiny button row embedded on active streaming cards."""
    return {
        "tag": "column_set",
        "element_id": EL_STOP_BAR,
        "horizontal_spacing": "8px",
        "columns": [
            {
                "tag": "column",
                "width": "weighted",
                "weight": 1,
                "horizontal_align": "right",
                "vertical_align": "center",
                "elements": [
                    {
                        "tag": "button",
                        "element_id": EL_STOP_BTN,
                        "text": {"tag": "plain_text", "content": t("stream_stop_button", lang)[:24]},
                        "type": "default",
                        "size": "tiny",
                        "value": {
                            "hermes_route": "stream_stop",
                            "chat_id": str(chat_id or ""),
                            "thread_id": str(thread_id or ""),
                        },
                    }
                ],
            }
        ],
    }


def build_streaming_card(
    *,
    title: Optional[str] = None,
    subtitle: Optional[str] = None,
    template: str = "blue",
    status_text: Optional[str] = None,
    body_text: str = "",
    summary_text: Optional[str] = None,
    print_frequency_ms: int = 50,
    print_step: int = 2,
    show_stop_button: bool = False,
    chat_id: str = "",
    thread_id: Optional[str] = None,
    lang: Optional[str] = None,
    width_mode: str = "fill",
) -> dict[str, Any]:
    """Build the initial CardKit v1 Schema 2.0 streaming card.

    Does NOT pre-insert an empty ``thinking_panel``; thinking/tool panels are
    inserted on demand via ``POST .../elements`` only if reasoning or tool events arrive.
    """
    resolved_status = status_text if status_text else t("stream_status_thinking", lang)
    clean_summary = _clean_summary_text(summary_text or "")
    resolved_summary = (clean_summary or t("stream_summary_generating", lang))[:60]
    elements: list[dict[str, Any]] = [
        build_compact_status_div(resolved_status, element_id=EL_STATUS_PLACEHOLDER),
        {
            "tag": "markdown",
            "element_id": EL_MD_BODY,
            "content": prepare_card_markdown(body_text) if body_text else " ",
        },
    ]
    if show_stop_button and chat_id:
        elements.append(build_stop_button_bar(chat_id=chat_id, thread_id=thread_id, lang=lang))
    card: dict[str, Any] = {
        "schema": "2.0",
        "config": {
            "width_mode": width_mode or "fill",
            "update_multi": True,
            "streaming_mode": True,
            "streaming_config": {
                "print_frequency_ms": {"default": max(20, int(print_frequency_ms))},
                "print_step": {"default": max(1, int(print_step))},
                "print_strategy": "fast",
            },
            "summary": {
                "content": resolved_summary,
            },
        },
        "body": {
            "elements": elements,
        },
    }
    if title:
        header: dict[str, Any] = {
            "title": {"tag": "plain_text", "content": title[:100]},
            "template": template,
        }
        if subtitle and subtitle.strip():
            header["subtitle"] = {"tag": "plain_text", "content": subtitle.strip()[:100]}
        card["header"] = header
    return sanitize_card_schema2(card)


def build_thinking_panel_element(
    *,
    thinking_text: str = "",
    tools_text: str = "",
    expanded: bool = False,
    title: Optional[str] = None,
    include_thinking: bool = True,
    include_tools: bool = True,
    lang: Optional[str] = None,
) -> dict[str, Any]:
    """Build the on-demand collapsible panel inserted before ``md_body``.

    Only renders sections that actually have non-empty content so a model without
    reasoning output never displays a stale ``Thinking...`` placeholder.
    """
    clean_thinking = thinking_text.strip()
    clean_tools = tools_text.strip()

    inner_elements: list[dict[str, Any]] = []
    show_thinking_block = bool(include_thinking and clean_thinking)
    show_tools_block = bool(include_tools and clean_tools)
    if show_thinking_block:
        prepared_thinking = (
            prepare_card_markdown(clean_thinking, max_tables=0, allow_mentions=False, escape_tags=True) or " "
        )
        inner_elements.append(
            {
                "tag": "markdown",
                "element_id": EL_THINKING_MD,
                "content": prepared_thinking,
            }
        )
    if show_thinking_block and show_tools_block:
        inner_elements.append(
            {
                "tag": "hr",
                "element_id": EL_PANEL_DIVIDER,
            }
        )
    if show_tools_block:
        prepared_tools = (
            prepare_card_markdown(clean_tools, max_tables=0, allow_mentions=False, escape_tags=True) or " "
        )
        inner_elements.append(
            {
                "tag": "markdown",
                "element_id": EL_TOOLS_MD,
                "content": prepared_tools,
            }
        )
    if not inner_elements:
        inner_elements.append(
            {
                "tag": "markdown",
                "element_id": EL_TOOLS_MD,
                "content": " ",
            }
        )

    if title:
        resolved_title = title
    elif include_thinking and clean_thinking and include_tools and clean_tools:
        resolved_title = t("panel_title_thinking_and_tools", lang)
    elif include_tools and clean_tools:
        resolved_title = t("panel_title_tools", lang)
    elif include_thinking and clean_thinking:
        resolved_title = t("panel_title_thinking", lang)
    else:
        resolved_title = t("panel_title_thinking_and_tools", lang)

    return {
        "tag": "collapsible_panel",
        "element_id": EL_THINKING_PANEL,
        "expanded": expanded,
        "vertical_spacing": "8px",
        "header": build_panel_header(resolved_title),
        "border": {"color": "grey", "corner_radius": "5px"},
        "padding": "8px",
        "elements": inner_elements,
    }


def build_fixed_window_panel_element(
    *,
    thinking_preview: str = "",
    tool_lines: Optional[list[str]] = None,
    notice_text: str = "",
    thinking_lines: int = 2,
    expanded: bool = True,
    title: Optional[str] = None,
    lang: Optional[str] = None,
) -> dict[str, Any]:
    """Build a height-locked ``collapsible_panel`` for live streaming (Scheme A)."""
    clean_thinking = thinking_preview.strip()
    clean_tools = [line.strip() for line in (tool_lines or []) if line and line.strip()]
    clean_notice = notice_text.strip()

    inner_elements: list[dict[str, Any]] = []
    if clean_thinking:
        inner_elements.append(build_live_thinking_div(clean_thinking, lines=thinking_lines))
    if clean_thinking and (clean_tools or clean_notice):
        inner_elements.append({"tag": "hr", "element_id": EL_PANEL_DIVIDER})
    for idx, line in enumerate(clean_tools):
        inner_elements.append(build_live_tool_div(idx, line))
    if clean_notice:
        inner_elements.append(build_live_notice_div(clean_notice))

    if not inner_elements:
        inner_elements.append(build_compact_status_div(" ", element_id=tool_slot_id(0)))

    if title:
        resolved_title = title
    elif clean_thinking and clean_tools:
        resolved_title = t("panel_title_thinking_and_tools", lang)
    elif clean_tools:
        resolved_title = t("panel_title_tools", lang)
    elif clean_thinking:
        resolved_title = t("panel_title_thinking", lang)
    else:
        resolved_title = t("panel_header_status_only", lang)

    return {
        "tag": "collapsible_panel",
        "element_id": EL_THINKING_PANEL,
        "expanded": expanded,
        "vertical_spacing": "4px",
        "header": build_panel_header(resolved_title),
        "border": {"color": "grey", "corner_radius": "5px"},
        "padding": "8px",
        "elements": inner_elements,
    }


def _clean_summary_text(summary: str) -> str:
    """Strip Markdown noise so Feishu chat-list previews read cleanly as plain text."""
    # Bound input first so pathological unclosed tags cannot cause O(N^2) backtracking.
    text = str(summary or "")[:400]
    text = re.sub(r"<at\b[^>]{0,128}>([\s\S]{0,256}?)</at>", r"\1", text, flags=re.IGNORECASE)
    text = re.sub(r"<text_tag\b[^>]{0,64}>([\s\S]{0,256}?)</text_tag>", r"\1", text, flags=re.IGNORECASE)
    # Drop any unclosed / self-closing tag fragments so previews never leak raw markup.
    text = re.sub(r"</?(?:at|person|text_tag)\b[^>]{0,128}>?", "", text, flags=re.IGNORECASE)
    text = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", text)
    text = re.sub(r"(?m)^\s*#{1,6}\s+", "", text)
    text = re.sub(r"```[a-zA-Z0-9_-]*", "", text)
    text = text.replace("`", "").replace("**", "").replace("__", "").replace("~~", "")
    return " ".join(text.split()).strip()


def _sanitize_inline_code(value: str, *, max_len: int = 120) -> str:
    """Sanitize untrusted text for safe interpolation inside single-backtick inline code."""
    cleaned = " ".join(str(value or "").replace("`", "'").split())
    cleaned = neutralize_invalid_user_tags(cleaned, allow_mentions=False)
    cleaned = escape_lark_tag_openers(cleaned)
    return cleaned[:max_len]


def _clean_header_title(title: str, *, max_len: Optional[int] = None) -> str:
    """Return the first Markdown-stripped non-empty line of ``title`` for a ``plain_text`` header.

    Falls back to the first non-empty raw line when every line cleans to empty (e.g. ``"**"`` or a
    lone code-fence line), so multi-line input never leaks verbatim into a header.
    """
    raw_lines = [" ".join(ln.split()) for ln in str(title or "").splitlines() if ln.strip()]
    pick = ""
    for ln in raw_lines:
        cleaned = _clean_summary_text(ln)
        if cleaned:
            pick = cleaned
            break
    else:
        if raw_lines:
            pick = raw_lines[0]
    return pick[:max_len] if max_len is not None else pick


_UNTRUSTED_MD_ESCAPE_RE = re.compile(r"([\\`\[\]()*_~#|])")
# Escape ``[`` / ``]`` preceded by an even number of backslashes (incl. none) so ``\\[`` cannot
# flip parity into an escaped backslash + live bracket, while already-escaped ``\[`` stays intact.
_SQUARE_BRACKET_ESCAPE_RE = re.compile(r"(?<!\\)((?:\\\\)*)([\[\]])")


def _escape_untrusted_markdown(text: str, *, max_len: Optional[int] = 300, preserve_newlines: bool = False) -> str:
    """Escape untrusted text so it cannot inject Markdown links, tags (``<at id=all>``), or fences into a card.

    ``preserve_newlines`` keeps line breaks (multi-line questions/messages); ``max_len=None`` leaves
    length control to the card byte-budget fitter.
    """
    raw = str(text or "")
    if preserve_newlines:
        collapsed = "\n".join(line.rstrip() for line in raw.replace("\r\n", "\n").replace("\r", "\n").split("\n"))
        collapsed = collapsed.strip("\n")
    else:
        collapsed = " ".join(raw.split())
    if max_len is not None:
        collapsed = collapsed[:max_len]
    escaped = escape_lark_tag_openers(
        neutralize_invalid_user_tags(collapsed, allow_mentions=False),
        allow_mentions=False,
    )
    return _UNTRUSTED_MD_ESCAPE_RE.sub(r"\\\1", escaped)


def _escape_untrusted_block(text: str) -> str:
    """Multi-line variant of :func:`_escape_untrusted_markdown` without a length cap."""
    return _escape_untrusted_markdown(text, max_len=None, preserve_newlines=True)


def _escape_feishu_tags(text: str) -> str:
    """Neutralize Feishu/HTML tag openers while keeping core-authored Markdown formatting intact.

    Uses the same zero-width opener breaking as the main pipeline (idempotent; keeps ordinary
    comparisons/ampersands like ``1 < 2`` or ``a & b`` untouched instead of HTML entities, which
    Feishu Card 2.0 markdown displays literally). Mentions are neutralized even inside code spans,
    which ``escape_lark_tag_openers`` leaves untouched."""
    return escape_lark_tag_openers(
        neutralize_invalid_user_tags(str(text or ""), allow_mentions=False),
        allow_mentions=False,
    )


def _escape_feishu_tags_and_links(text: str) -> str:
    """Neutralize Feishu/HTML tags AND Markdown links while keeping inline code/emphasis.

    Iterates link degradation to a fixed point so nested forms like
    ``[![img](u1)](u2)`` or ``[a [b]](u)`` cannot reconstitute a clickable link/image,
    then backslash-escapes any leftover square brackets. Inline code and emphasis render.
    """
    out = str(text or "")
    for _ in range(8):
        nxt = re.sub(r"!?\[([^\]\n]*)\]\(([^)\n]*)\)", r"\1 (\2)", out)
        if nxt == out:
            break
        out = nxt
    out = _SQUARE_BRACKET_ESCAPE_RE.sub(r"\1\\\2", out)
    return _escape_feishu_tags(out)


def _close_open_fence(markdown_text: str) -> str:
    """Append a matching closing fence if truncation sliced through a fenced code block."""
    state = open_fence_state_at(markdown_text)
    if state is None:
        return markdown_text
    marker, _lang = state
    return f"{markdown_text.rstrip()}\n{marker}"


def _fit_card_to_budget(
    card: dict[str, Any],
    *,
    element_idx: int,
    max_source_len: int,
    render_for_len: Callable[[int], str],
    max_bytes: int = MAX_CARD_BYTES,
) -> dict[str, Any]:
    """Binary-search ``render_for_len(limit)`` so ``card`` stays within ``max_bytes``."""
    if measure_card_envelope_bytes(card) <= max_bytes:
        return card
    elements = card.get("body", {}).get("elements")
    if not isinstance(elements, list) or element_idx >= len(elements):
        return card
    target = elements[element_idx]
    low = 0
    high = max(0, max_source_len)
    best = 0
    while low <= high:
        mid = (low + high) // 2
        target["content"] = render_for_len(mid)
        if measure_card_envelope_bytes(card) <= max_bytes:
            best = mid
            low = mid + 1
        else:
            high = mid - 1
    target["content"] = render_for_len(best)
    return card


_fit_markdown_element_to_budget = _fit_card_to_budget  # backward-compatible alias


def build_settings_payload(
    *,
    streaming_mode: bool,
    summary: str,
    print_frequency_ms: Optional[int] = None,
    lang: Optional[str] = None,
    width_mode: str = "fill",
) -> str:
    """Build serialized JSON ``settings`` string for ``PATCH /cardkit/v1/cards/:id/settings``.

    Places ``summary`` inside ``config`` per CardKit v1 spec so closing
    ``streaming_mode`` refreshes the chat-list preview and avoids ErrCode 99992402.
    """
    clean_summary = _clean_summary_text(summary)
    if not clean_summary:
        clean_summary = t("stream_summary_generating", lang) if streaming_mode else t("stream_summary_completed", lang)
    cfg: dict[str, Any] = {
        "width_mode": width_mode or "fill",
        "streaming_mode": bool(streaming_mode),
        "summary": {
            "content": clean_summary[:60],
        },
    }
    if print_frequency_ms is not None and streaming_mode:
        cfg["streaming_config"] = {
            "print_frequency_ms": {"default": max(20, int(print_frequency_ms))},
            "print_step": {"default": 2},
            "print_strategy": "fast",
        }
    return json.dumps({"config": cfg}, ensure_ascii=False)


EL_PANEL_WRAP = validate_element_id("thinking_panel_wrap")


def wrap_auto_width_panel(panel: dict[str, Any]) -> dict[str, Any]:
    """Wrap a collapsible panel in an auto-width column so the collapsed bar hugs its title.

    Mirrors Kitty's ``thinking_bar_width=auto``: a full-width ``collapsible_panel`` always spans
    the card, whereas an ``auto`` column shrinks the frame to the header text. The wrapper carries
    ``EL_PANEL_WRAP`` so body-level siblings (footer) target the wrapper rather than landing
    inside the narrow column, and deleting the panel removes the whole shell.
    """
    return {
        "tag": "column_set",
        "element_id": EL_PANEL_WRAP,
        "horizontal_spacing": "0px",
        "columns": [{"tag": "column", "width": "auto", "elements": [panel]}],
    }


def build_static_card(
    markdown_text: str,
    *,
    title: Optional[str] = None,
    subtitle: Optional[str] = None,
    template: str = "blue",
    footer_note: Optional[str] = None,
    summary: Optional[str] = None,
    prepare_markdown: bool = True,
    width_mode: str = "fill",
    action_url: Optional[str] = None,
    action_label: Optional[str] = None,
) -> dict[str, Any]:
    """Build a standalone static Schema 2.0 card dict."""
    content = prepare_card_markdown(markdown_text, escape_tags=True) if prepare_markdown else (markdown_text or " ")
    elements: list[dict[str, Any]] = [
        {
            "tag": "markdown",
            "element_id": EL_MD_BODY,
            "content": content or " ",
        }
    ]
    if action_url and str(action_url).strip().startswith(("https://", "http://")):
        btn_url = str(action_url).strip()
        btn_label = str(action_label or "Open Link").strip()[:40] or "Open Link"
        elements.append(
            {
                "tag": "column_set",
                "element_id": validate_element_id("doc_link_bar"),
                "flex_mode": "stretch",
                "horizontal_spacing": "8px",
                "columns": [
                    {
                        "tag": "column",
                        "width": "weighted",
                        "weight": 1,
                        "elements": [
                            {
                                "tag": "button",
                                "element_id": validate_element_id("doc_link_btn"),
                                "width": "fill",
                                "type": "primary",
                                "text": {"tag": "plain_text", "content": btn_label},
                                "behaviors": [
                                    {
                                        "type": "open_url",
                                        "default_url": btn_url,
                                    }
                                ],
                            }
                        ],
                    }
                ],
            }
        )
    if footer_note:
        safe_footer = prepare_card_markdown(
            re.sub(r"<(?=\d)", "≤", footer_note), max_tables=0, allow_mentions=False, escape_tags=True
        )
        elements.append(
            {
                "tag": "markdown",
                "element_id": EL_FOOTER_NOTE,
                "content": f"<font color='grey'>{safe_footer}</font>",
            }
        )
    cfg: dict[str, Any] = {
        "width_mode": width_mode or "fill",
        "update_multi": True,
    }
    if summary:
        clean_summary = _clean_summary_text(summary)[:60]
        if clean_summary:
            cfg["summary"] = {"content": clean_summary}
    card: dict[str, Any] = {
        "schema": "2.0",
        "config": cfg,
        "body": {
            "elements": elements,
        },
    }
    if title:
        header: dict[str, Any] = {
            "title": {"tag": "plain_text", "content": title[:100]},
            "template": template,
        }
        if subtitle and subtitle.strip():
            header["subtitle"] = {"tag": "plain_text", "content": subtitle.strip()[:100]}
        card["header"] = header
    return sanitize_card_schema2(card)


def build_cron_card(
    title: str,
    body_markdown: str,
    *,
    status: str = "info",
    timestamp: Optional[str] = None,
    lang: Optional[str] = None,
    doc_url: Optional[str] = None,
    doc_button_label: Optional[str] = None,
) -> dict[str, Any]:
    """Build a Cron / standalone delivery Schema 2.0 card."""
    normalized = str(status or "info").lower()
    template = {
        "success": "green",
        "ok": "green",
        "error": "red",
        "failed": "red",
        "warning": "orange",
    }.get(normalized, "blue")
    ts = timestamp or datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S %Z").strip()
    resolved_title = (title or "").strip() or t("cron_default_title", lang)
    return build_static_card(
        body_markdown,
        title=resolved_title,
        template=template,
        footer_note=t("cron_delivered_at", lang, ts=ts),
        summary=_clean_summary_text(body_markdown) if body_markdown else resolved_title,
        action_url=doc_url,
        action_label=doc_button_label or (t("standalone_docx_open_button", lang) if doc_url else None),
    )


def render_command_block(
    command: str,
    *,
    lang: Optional[str] = None,
    empty_placeholder: Optional[str] = None,
) -> str:
    """Render an untrusted command inside a breakout-proof fenced code block.

    Why dynamic-length backtick fences inside Card JSON 2.0 ``markdown`` rather than
    a separate ``plain_text`` element:
    1. Feishu Card JSON 2.0 ``tag: "markdown"`` supports CommonMark variable-length
       backtick fences (4+ backticks), matching ``card_budget.py``'s ``_FENCE_LINE_RE``
       (`` `{3,} ``). Computing ``max(3, longest_backtick_run + 1)`` guarantees no
       backtick sequence inside ``command`` can prematurely close the fence.
    2. In Card JSON 2.0, ``plain_text`` is not a standalone top-level ``body.elements``
       tag (it only lives inside ``div.text`` / ``header.title`` / ``button.text``), and
       adding an extra ``div`` would increase element count toward the 180-element budget
       and alter the 2-element ``[apr_body, apr_actions]`` approval card layout.
    3. Prepending a visible multi-line notice whenever the normalized command contains
       newlines prevents hidden trailing commands from blending into single-line previews.
    """
    placeholder = empty_placeholder if empty_placeholder is not None else t("approval_command_unknown", lang)
    raw = command if command else placeholder
    body = raw.replace("\r\n", "\n").replace("\r", "\n")
    max_backticks = max((len(m.group(0)) for m in re.finditer(r"`+", body)), default=0)
    fence = "`" * max(3, max_backticks + 1)
    block = f"{fence}bash\n{body}\n{fence}"
    if "\n" in body:
        line_count = body.count("\n") + 1
        notice = t("approval_multiline_notice", lang, count=line_count)
        return f"{notice}\n{block}"
    return block


def build_approval_card(
    command: str,
    description: str = "",
    *,
    session_key: str,
    request_id: Optional[str] = None,
    actions: Optional[list[tuple[str, str, str]]] = None,
    notes: Optional[list[str]] = None,
    lang: Optional[str] = None,
) -> dict[str, Any]:
    """Build an interactive static Card JSON 2.0 approval prompt.

    ``notes`` are core-supplied notice lines (deadline, smart-deny, deny-only) appended verbatim.
    """
    default_buttons = [
        ("once", get_approval_choice_label("once", lang), "primary"),
        ("session", get_approval_choice_label("session", lang), "default"),
        ("always", get_approval_choice_label("always", lang), "default"),
        ("deny", get_approval_choice_label("deny", lang), "danger"),
    ]
    btn_specs = default_buttons
    if actions:
        parsed: list[tuple[str, str, str]] = []
        for idx, item in enumerate(actions):
            if len(item) >= 3:
                label, choice_or_style, cb = item[0], item[1], item[2]
                choice = choice_or_style if choice_or_style in {"once", "session", "always", "deny"} else cb.split(":")[-1]
                btn_type = "danger" if choice == "deny" else ("primary" if idx == 0 else "default")
                parsed.append((choice, label, btn_type))
        if parsed:
            btn_specs = parsed

    trunc_notice = t("card_content_truncated_notice", lang)
    raw_command = command or ""
    raw_desc = str(description).replace("```", "'''").strip() if description else ""
    # Core-authored notice lines: keep their wording, only neutralize tags (``<at>``) in case a locale carries them.
    notes_md = "\n\n".join(
        escape_lark_tag_openers(neutralize_invalid_user_tags(str(n).strip()), allow_mentions=False)
        for n in (notes or ())
        if str(n or "").strip()
    )

    def _render_approval_md(cmd_text: str, desc_text: str, *, desc_truncated: bool = False) -> str:
        cmd_block = render_command_block(
            cmd_text,
            lang=lang,
            empty_placeholder=t("approval_command_unknown", lang),
        )
        lines = [f"{t('approval_command_label', lang)}\n{cmd_block}"]
        if desc_text:
            safe_desc = prepare_card_markdown(desc_text, escape_tags=True, allow_mentions=False)
            desc_line = _close_open_fence(f"{t('approval_description_label', lang)} {safe_desc}")
            if desc_truncated:
                desc_line = f"{desc_line}\n{trunc_notice}"
            lines.append(desc_line)
        if notes_md:
            lines.append(notes_md)
        # CardKit validates user resources even inside the command's code fence (ErrCode 100290).
        return neutralize_invalid_user_tags("\n\n".join(lines), allow_mentions=False)

    columns: list[dict[str, Any]] = []
    for idx, (choice, label, btn_type) in enumerate(btn_specs):
        columns.append(
            {
                "tag": "column",
                "width": "weighted",
                "weight": 1,
                "elements": [
                    {
                        "tag": "button",
                        "element_id": validate_element_id(f"apr_btn_{idx}"),
                        "width": "fill",
                        "text": {"tag": "plain_text", "content": label[:24]},
                        "type": btn_type,
                        "value": {
                            "hermes_route": "approval",
                            "request_id": request_id,
                            "session_key": session_key,
                            "choice": choice,
                            "command": raw_command[:120],
                        },
                    }
                ],
            }
        )

    card: dict[str, Any] = {
        "schema": "2.0",
        "config": {"width_mode": "fill", "update_multi": True},
        "header": {
            "title": {"tag": "plain_text", "content": t("approval_card_title", lang)},
            "template": "orange",
        },
        "body": {
            "elements": [
                {
                    "tag": "markdown",
                    "element_id": validate_element_id("apr_body"),
                    "content": _render_approval_md(raw_command, raw_desc),
                },
                {
                    "tag": "column_set",
                    "element_id": validate_element_id("apr_actions"),
                    "flex_mode": "bisect",
                    "horizontal_spacing": "8px",
                    "columns": columns,
                },
            ]
        },
    }
    card = sanitize_card_schema2(card)
    if measure_card_envelope_bytes(card) > MAX_CARD_BYTES:
        desc_was_truncated = len(raw_desc) > 1000
        capped_desc = raw_desc[:1000].rstrip() if desc_was_truncated else raw_desc
        card["body"]["elements"][0]["content"] = _render_approval_md(
            raw_command, capped_desc, desc_truncated=desc_was_truncated
        )
        if measure_card_envelope_bytes(card) > MAX_CARD_BYTES:
            _fit_markdown_element_to_budget(
                card,
                element_idx=0,
                max_source_len=len(raw_command),
                render_for_len=lambda n: _render_approval_md(
                    f"{raw_command[:n].rstrip()}\n{trunc_notice}" if n < len(raw_command) else raw_command,
                    capped_desc,
                    desc_truncated=desc_was_truncated,
                ),
            )
    return card


def build_approval_resolved_card(
    command: str,
    decision_label: str,
    actor_id: str,
    *,
    approved: bool = True,
    timestamp: Optional[str] = None,
    lang: Optional[str] = None,
) -> dict[str, Any]:
    """Build buttonless terminal Card 2.0 returned synchronously inside callback response."""
    ts = timestamp or datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S %Z").strip()
    icon = "✅" if approved else "🚫"
    template = "green" if approved else "red"
    actor_display = _sanitize_inline_code(actor_id) if actor_id else t("actor_default_user", lang)
    raw_command = command or ""
    trunc_notice = t("card_content_truncated_notice", lang)

    def _render_resolved_md(cmd_text: str) -> str:
        cmd_block = render_command_block(
            cmd_text,
            lang=lang,
            empty_placeholder=t("approval_command_placeholder", lang),
        )
        return neutralize_invalid_user_tags(
            f"{t('approval_decision_label', lang)} {icon} {decision_label}\n"
            f"{t('approval_approver_label', lang)} `{actor_display}`\n"
            f"{t('approval_time_label', lang)} {ts}\n\n"
            f"{cmd_block}",
            allow_mentions=False,
        )

    card = build_static_card(
        _render_resolved_md(raw_command),
        title=t("approval_resolved_title", lang, icon=icon, decision=decision_label),
        template=template,
        summary=f"{decision_label}: {raw_command[:40]}",
        prepare_markdown=False,
    )
    return _fit_card_to_budget(
        card,
        element_idx=0,
        max_source_len=len(raw_command),
        render_for_len=lambda n: _render_resolved_md(
            f"{raw_command[:n].rstrip()}\n{trunc_notice}" if n < len(raw_command) else raw_command
        ),
    )


CLARIFY_MULTI_CHECKER_LIMIT = 12


def normalize_clarify_choices(choices: Optional[Any]) -> list[tuple[str, str]]:
    """Shared canonicalization for clarify choices: ``(label, value)`` pairs, deduped, order-preserving.

    Accepts plain strings, ``{"label", "value"}`` dicts, or pre-normalized ``(label, value)`` pairs.
    Shared by card rendering, router caching, and pending-entry fallback so ``clr_chk_<i>`` indices
    stay aligned across all three (PR #32 review item 2). Uncapped so truncation notices can report
    the real total.
    """
    normalized: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for item in choices or ():
        if isinstance(item, dict):
            label = str(item.get("label") or item.get("value") or "").strip()
            val = str(item.get("value") or label).strip()
        elif isinstance(item, (tuple, list)) and len(item) >= 2:
            label = str(item[0] or "").strip()
            val = str(item[1] or label).strip()
        else:
            label = str(item).strip()
            val = label
        if label and val:
            pair = (label, val)
            if pair not in seen:
                seen.add(pair)
                normalized.append(pair)
    return normalized


def clarify_checker_entries(
    choices: Optional[Any],
    *,
    limit: int = CLARIFY_MULTI_CHECKER_LIMIT,
) -> tuple[list[tuple[str, str]], int]:
    """Return ``(shown (label, value) entries, total deduped count)`` for native checker rows."""
    normalized = normalize_clarify_choices(choices)
    shown = normalized[: max(limit, 0)]
    return shown, len(normalized)


def normalize_clarify_multi_options(
    choices: Optional[list[Any]],
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """Build Feishu ``multi_select_static`` options and an ``opt_val -> original_val`` reverse map."""
    options: list[dict[str, Any]] = []
    option_value_map: dict[str, str] = {}
    seen_opt_vals: set[str] = set()
    normalized_choices = normalize_clarify_choices(choices)
    for idx, (label, val) in enumerate(normalized_choices[:20]):
        opt_val = val[:120]
        if opt_val in seen_opt_vals:
            suffix = f"#{idx}"
            opt_val = f"{val[: 120 - len(suffix)]}{suffix}"
            counter = 1
            while opt_val in seen_opt_vals:
                suffix = f"#{idx}_{counter}"
                opt_val = f"{val[: 120 - len(suffix)]}{suffix}"
                counter += 1
        seen_opt_vals.add(opt_val)
        option_value_map[opt_val] = val
        options.append(
            {
                "text": {"tag": "plain_text", "content": label[:60]},
                "value": opt_val,
            }
        )
    return options, option_value_map


def build_clarify_card(
    clarify_id: str,
    question: str,
    choices: Optional[list[Any]] = None,
    *,
    multi_select: bool = False,
    lang: Optional[str] = None,
    selected_indices: Optional[set[int]] = None,
) -> dict[str, Any]:
    """Build multi-choice form card OR single-choice buttons + inline custom-reply form card."""
    # Single-choice buttons resolve choice_index against the un-deduped server-side pending.choices,
    # so this path parses (label, value) WITHOUT deduplication; multi-select uses the shared deduped
    # helper (normalize_clarify_choices / clarify_checker_entries) everywhere.
    normalized_choices: list[tuple[str, str]] = []
    for item in choices or ():
        if isinstance(item, dict):
            label = str(item.get("label") or item.get("value") or "").strip()
            val = str(item.get("value") or label).strip()
        else:
            label = str(item).strip()
            val = label
        if label:
            normalized_choices.append((label, val))
    multi_entries, total_choices = (
        clarify_checker_entries(choices) if multi_select else ([], 0)
    )

    raw_question = question or t("clarify_default_question", lang)
    trunc_notice = t("card_content_truncated_notice", lang)
    elements: list[dict[str, Any]] = [
        {
            "tag": "markdown",
            "element_id": validate_element_id("clr_question"),
            "content": _escape_untrusted_block(raw_question) or " ",
        }
    ]

    if multi_select and multi_entries:
        # Friendly multi-select: native Card 2.0 checkers inside the form (single column, full width).
        # Checkers carry NO `behaviors`, so ticking them is pure client-side state (zero callback,
        # zero card reload); everything is submitted once via form_value on submit.
        # Indices follow the shared normalize_clarify_choices order (also used by router cache/fallback).
        toggle_labels = [label for label, _val in multi_entries]
        hint = t("clarify_multi_toggle_hint", lang)
        if total_choices > len(toggle_labels):
            hint = f"{hint}\n{t('clarify_multi_truncated_note', lang, shown=len(toggle_labels), total=total_choices)}"
        elements.append(
            {
                "tag": "markdown",
                "element_id": validate_element_id("clr_multi_hint"),
                "content": hint,
            }
        )
        sel_set = selected_indices or set()
        # Single-column full-width checkers with tight spacing: compact vertically yet easy to
        # tap anywhere on the row (2-column checkers had too small a hit target).
        checker_rows: list[dict[str, Any]] = [
            {
                "tag": "checker",
                "element_id": validate_element_id(f"clr_chk_{idx}"),
                "name": f"clr_chk_{idx}",
                "checked": idx in sel_set,
                "overall_checkable": True,
                "text": {"tag": "plain_text", "content": label[:80]},
            }
            for idx, label in enumerate(toggle_labels)
        ]
        submit_val = {
            "hermes_route": "clarify",
            "clarify_id": clarify_id,
            "mode": "multi_submit",
        }
        # Card 2.0 requirement: `form` MUST live at body top-level (never inside collapsible_panel).
        elements.append(
            {
                "tag": "form",
                "element_id": validate_element_id("clarify_form"),
                "name": "clarify_form",
                "vertical_spacing": "4px",
                "elements": [
                    *checker_rows,
                    {
                        "tag": "input",
                        "element_id": validate_element_id("clr_custom_in"),
                        "name": "clarify_custom_text",
                        "width": "fill",
                        "placeholder": {"tag": "plain_text", "content": t("clarify_custom_input_placeholder", lang)},
                    },
                    {
                        "tag": "button",
                        "element_id": validate_element_id("clr_submit"),
                        "name": "clarify_submit",
                        "width": "fill",
                        "form_action_type": "submit",
                        "text": {"tag": "plain_text", "content": t("clarify_submit_button", lang)},
                        "type": "primary",
                        "value": submit_val,
                        # Card 2.0 form submit buttons only echo action.value via behaviors.
                        "behaviors": [{"type": "callback", "value": submit_val}],
                    },
                ],
            }
        )
    else:
        opt_buttons: list[dict[str, Any]] = []
        for idx, (label, val) in enumerate(normalized_choices[:12]):
            opt_buttons.append(
                {
                    "tag": "button",
                    "element_id": validate_element_id(f"clr_opt_{idx}"),
                    "width": "fill",
                    "text": {"tag": "plain_text", "content": label[:40]},
                    "type": "primary" if idx == 0 else "default",
                    "value": {
                        "hermes_route": "clarify",
                        "clarify_id": clarify_id,
                        "mode": "single",
                        "choice_index": idx,
                        "choice_label": label[:120],
                        "choice_value": val[:240],
                    },
                }
            )
        if opt_buttons:
            elements.extend(_build_two_col_button_grid(opt_buttons, row_prefix="clr_row"))
        if len(normalized_choices) > len(opt_buttons):
            elements.append(
                {
                    "tag": "markdown",
                    "element_id": validate_element_id("clr_single_hint"),
                    "content": t(
                        "clarify_single_truncated_note",
                        lang,
                        shown=len(opt_buttons),
                        total=len(normalized_choices),
                    ),
                }
            )
        # Card 2.0 requires `form` at body top-level. Render a dedicated inline custom-reply
        # input form alongside (or instead of, for open-ended questions) option buttons so
        # users can type and submit custom answers directly on the card.
        elements.append(
            {
                "tag": "form",
                "element_id": validate_element_id("clarify_custom_form"),
                "name": "clarify_custom_form",
                "elements": [
                    {
                        "tag": "input",
                        "element_id": validate_element_id("clr_custom_in_single"),
                        "name": "clarify_custom_text",
                        "width": "fill",
                        "placeholder": {
                            "tag": "plain_text",
                            "content": t("clarify_single_custom_placeholder", lang),
                        },
                    },
                    {
                        "tag": "button",
                        "element_id": validate_element_id("clr_custom_submit"),
                        "name": "clarify_custom_submit",
                        "width": "fill",
                        "form_action_type": "submit",
                        "text": {
                            "tag": "plain_text",
                            "content": t("clarify_send_custom_button", lang),
                        },
                        "type": "default",
                        "value": {
                            "hermes_route": "clarify",
                            "clarify_id": clarify_id,
                            "mode": "single_custom_form",
                        },
                        # Card 2.0 form submit buttons only echo action.value via behaviors;
                        # without this the callback arrives with empty action.value and falls
                        # through to the generic inbound-message path (redirecting the turn).
                        "behaviors": [
                            {
                                "type": "callback",
                                "value": {
                                    "hermes_route": "clarify",
                                    "clarify_id": clarify_id,
                                    "mode": "single_custom_form",
                                },
                            }
                        ],
                    },
                ],
            }
        )

    card: dict[str, Any] = {
        "schema": "2.0",
        "config": {"width_mode": "fill", "update_multi": True},
        "header": {
            "title": {"tag": "plain_text", "content": t("clarify_card_title", lang)},
            "template": "blue",
        },
        "body": {"elements": elements},
    }
    card = sanitize_card_schema2(card)
    return _fit_card_to_budget(
        card,
        element_idx=0,
        max_source_len=len(raw_question),
        render_for_len=lambda n: (
            f"{_escape_untrusted_block(raw_question[:n])}\n\n{trunc_notice}"
            if n < len(raw_question)
            else _escape_untrusted_block(raw_question)
        )
        or " ",
    )


def build_clarify_resolved_card(
    question: str,
    answer_text: str,
    actor_id: str,
    *,
    lang: Optional[str] = None,
) -> dict[str, Any]:
    actor_display = _sanitize_inline_code(actor_id) if actor_id else t("actor_default_user", lang)
    trunc_notice = t("card_content_truncated_notice", lang)
    raw_q = str(question or "")
    raw_a = str(answer_text or "")

    def _render_clarify_resolved(
        q_txt: str, a_txt: str, *, q_truncated: bool = False, a_truncated: bool = False
    ) -> str:
        safe_q = _escape_untrusted_block(q_txt) + (f"\n{trunc_notice}" if q_truncated else "")
        safe_a = _escape_untrusted_block(a_txt) + (f"\n{trunc_notice}" if a_truncated else "")
        return (
            f"{t('clarify_question_label', lang)} {safe_q}\n\n"
            f"{t('clarify_answer_label', lang)} {safe_a}\n"
            f"{t('actor_label', lang)} `{actor_display}`"
        )

    card = build_static_card(
        _render_clarify_resolved(raw_q, raw_a),
        title=t("clarify_resolved_title", lang),
        template="green",
        summary=t("clarify_resolved_summary", lang, answer=raw_a[:40]),
        prepare_markdown=False,
    )
    if measure_card_envelope_bytes(card) > MAX_CARD_BYTES:
        q_truncated = len(raw_q) > 1500
        capped_q = raw_q[:1500].rstrip() if q_truncated else raw_q
        card["body"]["elements"][0]["content"] = _render_clarify_resolved(
            capped_q, raw_a, q_truncated=q_truncated
        )
        if measure_card_envelope_bytes(card) > MAX_CARD_BYTES:
            _fit_markdown_element_to_budget(
                card,
                element_idx=0,
                max_source_len=len(raw_a),
                render_for_len=lambda n: _render_clarify_resolved(
                    capped_q,
                    raw_a[:n].rstrip(),
                    q_truncated=q_truncated,
                    a_truncated=n < len(raw_a),
                ),
            )
    return card


def build_clarify_retired_card(notice: str, *, lang: Optional[str] = None) -> dict[str, Any]:
    return build_static_card(
        notice or t("clarify_retired_default_notice", lang),
        title=t("clarify_retired_title", lang),
        template="grey",
        summary=(notice or t("clarify_retired_summary", lang))[:60],
        prepare_markdown=False,
        width_mode="default",
    )


def _build_two_col_button_grid(
    buttons: list[dict[str, Any]],
    *,
    row_prefix: str,
) -> list[dict[str, Any]]:
    """Arrange buttons in responsive 2-column rows (desktop: 2 cols; mobile: stacked full-width)."""
    rows: list[dict[str, Any]] = []
    for row_idx in range(0, len(buttons), 2):
        pair = buttons[row_idx : row_idx + 2]
        cols = [
            {
                "tag": "column",
                "width": "weighted",
                "weight": 1,
                "elements": [btn],
            }
            for btn in pair
        ]
        rows.append(
            {
                "tag": "column_set",
                "element_id": validate_element_id(f"{row_prefix}_{row_idx // 2}"),
                "flex_mode": "stretch",
                "horizontal_spacing": "8px",
                "columns": cols,
            }
        )
    return rows


def _build_pagination_nav(
    *,
    prefix: str,
    picker_id: str,
    clamped_page: int,
    total_pages: int,
    provider: Optional[str] = None,
    lang: Optional[str] = None,
) -> Optional[dict[str, Any]]:
    """Build responsive Prev/Next pagination ``column_set`` for picker cards."""
    if total_pages <= 1:
        return None
    nav_cols: list[dict[str, Any]] = []
    if clamped_page > 0:
        prev_val: dict[str, Any] = {
            "hermes_route": "picker",
            "picker_id": picker_id,
            "action_kind": "page",
            "page": clamped_page - 1,
        }
        if provider is not None:
            prev_val["provider"] = provider
        nav_cols.append(
            {
                "tag": "column",
                "width": "weighted",
                "weight": 1,
                "elements": [
                    {
                        "tag": "button",
                        "element_id": validate_element_id(f"{prefix}_prev"),
                        "width": "fill",
                        "text": {"tag": "plain_text", "content": t("picker_prev_page", lang)},
                        "type": "default",
                        "value": prev_val,
                    }
                ],
            }
        )
    if clamped_page + 1 < total_pages:
        next_val: dict[str, Any] = {
            "hermes_route": "picker",
            "picker_id": picker_id,
            "action_kind": "page",
            "page": clamped_page + 1,
        }
        if provider is not None:
            next_val["provider"] = provider
        nav_cols.append(
            {
                "tag": "column",
                "width": "weighted",
                "weight": 1,
                "elements": [
                    {
                        "tag": "button",
                        "element_id": validate_element_id(f"{prefix}_next"),
                        "width": "fill",
                        "text": {"tag": "plain_text", "content": t("picker_next_page", lang)},
                        "type": "default",
                        "value": next_val,
                    }
                ],
            }
        )
    if not nav_cols:
        return None
    return {
        "tag": "column_set",
        "element_id": validate_element_id(f"{prefix}_nav"),
        "flex_mode": "bisect",
        "horizontal_spacing": "8px",
        "columns": nav_cols,
    }


def _provider_attr(provider: Any, name: str, default: Any = "") -> Any:
    if isinstance(provider, dict):
        return provider.get(name, default)
    return getattr(provider, name, default)


def build_model_picker_card(
    *,
    picker_id: str,
    providers: list[Any],
    current_model: str,
    current_provider: str,
    selected_provider: Optional[str] = None,
    page: int = 0,
    page_size: int = 8,
    lang: Optional[str] = None,
) -> dict[str, Any]:
    """Build paginated Card 2.0 model picker card."""
    active_provider = str(selected_provider or current_provider or "").strip()
    provider_objs = list(providers or ())
    selected_obj = None
    for p in provider_objs:
        slug = str(_provider_attr(p, "slug", "") or _provider_attr(p, "id", "") or _provider_attr(p, "name", "")).strip()
        if slug == active_provider:
            selected_obj = p
            break
    if selected_obj is None and provider_objs:
        selected_obj = provider_objs[0]
        active_provider = str(
            _provider_attr(selected_obj, "slug", "")
            or _provider_attr(selected_obj, "id", "")
            or _provider_attr(selected_obj, "name", "")
        ).strip()

    safe_page_size = max(1, int(page_size or 8))
    models_raw = list(_provider_attr(selected_obj, "models", []) or ()) if selected_obj else []
    total_pages = max(1, (len(models_raw) + safe_page_size - 1) // safe_page_size)
    clamped_page = max(0, min(int(page), total_pages - 1))
    page_models = models_raw[clamped_page * safe_page_size : (clamped_page + 1) * safe_page_size]

    elements: list[dict[str, Any]] = [
        {
            "tag": "markdown",
            "element_id": validate_element_id("mp_header_info"),
            "content": t(
                "model_picker_info",
                lang,
                current_provider=_sanitize_inline_code(current_provider, max_len=80),
                current_model=_sanitize_inline_code(current_model, max_len=120),
                active_provider=_sanitize_inline_code(active_provider, max_len=80),
                page=clamped_page + 1,
                total_pages=total_pages,
            ),
        }
    ]

    if len(provider_objs) > 1:
        options: list[dict[str, Any]] = []
        seen_opt_vals: set[str] = set()
        for p in provider_objs[:50]:
            slug = str(_provider_attr(p, "slug", "") or _provider_attr(p, "id", "") or _provider_attr(p, "name", "")).strip()
            opt_val = slug[:120]
            if not opt_val or opt_val in seen_opt_vals:
                continue
            seen_opt_vals.add(opt_val)
            label = str(_provider_attr(p, "label", "") or _provider_attr(p, "name", "") or slug).strip()
            options.append(
                {
                    "text": {"tag": "plain_text", "content": label[:60] or opt_val[:60]},
                    "value": opt_val,
                }
            )
        if options:
            active_opt_val = active_provider[:120]
            initial_opt = active_opt_val if active_opt_val in seen_opt_vals else options[0]["value"]
            elements.append(
                {
                    "tag": "select_static",
                    "element_id": validate_element_id("mp_prov_sel"),
                    "width": "fill",
                    "initial_option": initial_opt,
                    "placeholder": {
                        "tag": "plain_text",
                        "content": t("model_picker_provider_placeholder", lang),
                    },
                    "options": options,
                    "value": {
                        "hermes_route": "picker",
                        "picker_id": picker_id,
                        "action_kind": "provider",
                    },
                }
            )
            elements.append({"tag": "hr", "element_id": validate_element_id("mp_div")})

    model_buttons: list[dict[str, Any]] = []
    for idx, m in enumerate(page_models):
        m_id = str(
            _provider_attr(m, "id", "")
            or _provider_attr(m, "model", "")
            or ("" if isinstance(m, dict) else m)
        ).strip()
        m_label = str(_provider_attr(m, "label", "") or m_id).strip() or f"#{idx + 1}"
        is_current = m_id == current_model and active_provider == current_provider
        model_buttons.append(
            {
                "tag": "button",
                "element_id": validate_element_id(f"mp_mod_{idx}"),
                "width": "fill",
                "text": {"tag": "plain_text", "content": f"{'✓ ' if is_current else ''}{m_label}"[:48]},
                "type": "primary" if is_current else "default",
                "value": {
                    "hermes_route": "picker",
                    "picker_id": picker_id,
                    "action_kind": "select",
                    "provider": active_provider,
                    "model": m_id,
                    "value": m_id,
                    "label": f"{active_provider}/{m_id}",
                },
            }
        )
    elements.extend(_build_two_col_button_grid(model_buttons, row_prefix="mp_row"))

    nav = _build_pagination_nav(
        prefix="mp",
        picker_id=picker_id,
        clamped_page=clamped_page,
        total_pages=total_pages,
        provider=active_provider,
        lang=lang,
    )
    if nav is not None:
        elements.append(nav)

    card: dict[str, Any] = {
        "schema": "2.0",
        "config": {"width_mode": "fill", "update_multi": True},
        "header": {
            "title": {"tag": "plain_text", "content": t("model_picker_card_title", lang)},
            "template": "indigo",
        },
        "body": {"elements": elements},
    }
    return sanitize_card_schema2(card)


def build_choice_picker_card(
    *,
    picker_id: str,
    title: str,
    choices: list[dict[str, Any]],
    page: int = 0,
    page_size: int = 8,
    lang: Optional[str] = None,
) -> dict[str, Any]:
    resolved_title = (title or "").strip() or t("picker_default_title", lang)
    safe_page_size = max(1, int(page_size or 8))
    items = list(choices or ())
    total_pages = max(1, (len(items) + safe_page_size - 1) // safe_page_size)
    clamped_page = max(0, min(int(page), total_pages - 1))
    page_items = items[clamped_page * safe_page_size : (clamped_page + 1) * safe_page_size]

    trunc_notice = t("card_content_truncated_notice", lang)

    def _render_cp_info(title_txt: str, *, truncated: bool = False) -> str:
        # Core choice-picker titles carry Markdown (e.g. "**Effort:** `high`"); keep it rendered
        # while neutralizing Feishu/HTML tags and Markdown links.
        safe_title = _close_open_fence(_escape_feishu_tags_and_links(title_txt))
        if truncated:
            safe_title = f"{safe_title}\n{trunc_notice}"
        return (
            t("picker_page_info", lang, title=safe_title, page=clamped_page + 1, total_pages=total_pages)
            if total_pages > 1
            else safe_title
        )

    elements: list[dict[str, Any]] = [
        {
            "tag": "markdown",
            "element_id": validate_element_id("cp_info"),
            "content": _render_cp_info(resolved_title),
        }
    ]
    choice_buttons: list[dict[str, Any]] = []
    for idx, item in enumerate(page_items):
        val = str(item.get("value") or "")
        label = str(item.get("label") or val).strip() or f"#{idx + 1}"
        is_current = bool(item.get("is_current"))
        choice_buttons.append(
            {
                "tag": "button",
                "element_id": validate_element_id(f"cp_opt_{idx}"),
                "width": "fill",
                "text": {"tag": "plain_text", "content": f"{'✓ ' if is_current else ''}{label}"[:48]},
                "type": "primary" if is_current else "default",
                "value": {
                    "hermes_route": "picker",
                    "picker_id": picker_id,
                    "action_kind": "select",
                    "value": val,
                    "label": label,
                },
            }
        )
    elements.extend(_build_two_col_button_grid(choice_buttons, row_prefix="cp_row"))

    nav = _build_pagination_nav(
        prefix="cp",
        picker_id=picker_id,
        clamped_page=clamped_page,
        total_pages=total_pages,
        lang=lang,
    )
    if nav is not None:
        elements.append(nav)

    card: dict[str, Any] = {
        "schema": "2.0",
        "config": {"width_mode": "fill", "update_multi": True},
        "header": {
            "title": {"tag": "plain_text", "content": _clean_header_title(resolved_title, max_len=60)},
            "template": "indigo",
        },
        "body": {"elements": elements},
    }
    card = sanitize_card_schema2(card)
    return _fit_card_to_budget(
        card,
        element_idx=0,
        max_source_len=len(resolved_title),
        render_for_len=lambda n: _render_cp_info(
            resolved_title[:n].rstrip(),
            truncated=n < len(resolved_title),
        ),
    )


def build_picker_resolved_card(
    title: str,
    chosen_label: str,
    actor_id: str,
    *,
    lang: Optional[str] = None,
    markdown_body: bool = False,
) -> dict[str, Any]:
    actor_display = _sanitize_inline_code(actor_id) if actor_id else t("actor_default_user", lang)
    # Core picker titles may be multi-line Markdown (e.g. "🧠 **Reasoning Settings**\n\n**Effort:** `high`").
    # The Card 2.0 header is plain_text, so keep only a Markdown-stripped first line there and move
    # any remaining lines into the Markdown body instead of leaking raw ** / ` or truncating them.
    raw_title = str(title or "").strip()
    raw_lines = raw_title.splitlines()
    first_idx = next((i for i, ln in enumerate(raw_lines) if ln.strip()), None)
    header_title = _clean_header_title(raw_title)
    extra_title_md = "\n".join(raw_lines[first_idx + 1:]).strip() if first_idx is not None else ""
    # "model" pickers pass a plain server label -> keep full Markdown escaping (anti-phishing).
    # "choice" pickers (e.g. /reasoning) return core-authored Markdown -> keep inline code and
    # emphasis rendering while still neutralizing Feishu/HTML tags and Markdown links.
    if markdown_body:
        safe_label = _escape_feishu_tags_and_links(str(chosen_label or ""))
    else:
        safe_label = _escape_untrusted_block(str(chosen_label or ""))
        extra_title_md = _escape_untrusted_block(extra_title_md) if extra_title_md else ""
    # Close open fences per piece before appending fields so an unclosed block in title/label
    # cannot swallow the chosen option or actor lines below it.
    body_parts = []
    if extra_title_md:
        extra_safe = _escape_feishu_tags_and_links(extra_title_md) if markdown_body else extra_title_md
        body_parts.append(_close_open_fence(extra_safe))
    body_parts.append(f"{t('picker_option_label', lang)} {_close_open_fence(safe_label)}")
    body_parts.append(f"{t('actor_label', lang)} `{actor_display}`")
    return build_static_card(
        "\n".join(body_parts),
        title=f"✅ {header_title or t('picker_resolved_default_title', lang)}",
        template="green",
        summary=t("picker_selected_summary", lang, label=_clean_summary_text(str(chosen_label or ""))[:40]),
        prepare_markdown=False,
        width_mode="default",
    )


def build_slash_confirm_card(
    *,
    confirm_id: str,
    session_key: str,
    chat_id: str = "",
    title: str,
    message: str,
    lang: Optional[str] = None,
) -> dict[str, Any]:
    """Build a three-button Card JSON 2.0 slash-command confirmation card."""
    resolved_title = (title or "").strip() or t("slash_confirm_default_title", lang)
    btn_specs = (
        ("once", t("slash_confirm_once", lang), "primary"),
        ("always", t("slash_confirm_always", lang), "default"),
        ("cancel", t("slash_confirm_cancel", lang), "danger"),
    )
    columns: list[dict[str, Any]] = []
    for idx, (choice, label, btn_type) in enumerate(btn_specs):
        btn_val: dict[str, Any] = {
            "hermes_route": "slash_confirm",
            "confirm_id": confirm_id,
            "session_key": session_key,
            "choice": choice,
            "title": resolved_title[:60],
        }
        columns.append(
            {
                "tag": "column",
                "width": "weighted",
                "weight": 1,
                "elements": [
                    {
                        "tag": "button",
                        "element_id": validate_element_id(f"sc_btn_{idx}"),
                        "width": "fill",
                        "text": {"tag": "plain_text", "content": label[:24]},
                        "type": btn_type,
                        "value": btn_val,
                    }
                ],
            }
        )
    raw_message = message or resolved_title
    trunc_notice = t("card_content_truncated_notice", lang)
    card: dict[str, Any] = {
        "schema": "2.0",
        "config": {"width_mode": "fill", "update_multi": True},
        "header": {
            "title": {"tag": "plain_text", "content": _clean_header_title(resolved_title, max_len=100)},
            "template": "orange",
        },
        "body": {
            "elements": [
                {
                    "tag": "markdown",
                    "element_id": validate_element_id("sc_body"),
                    "content": _close_open_fence(_escape_feishu_tags(raw_message)) or " ",
                },
                {
                    "tag": "column_set",
                    "element_id": validate_element_id("sc_actions"),
                    "flex_mode": "bisect",
                    "horizontal_spacing": "8px",
                    "columns": columns,
                },
            ]
        },
    }
    card = sanitize_card_schema2(card)
    def _render_sc_body(n: int) -> str:
        safe_part = _close_open_fence(_escape_feishu_tags(raw_message[:n].rstrip()))
        return (f"{safe_part}\n\n{trunc_notice}" if n < len(raw_message) else safe_part) or " "

    return _fit_card_to_budget(
        card,
        element_idx=0,
        max_source_len=len(raw_message),
        render_for_len=_render_sc_body,
    )


def build_slash_confirm_resolved_card(
    *,
    title: str,
    decision_label: str,
    actor_id: str,
    cancelled: bool = False,
    result_text: str = "",
    lang: Optional[str] = None,
) -> dict[str, Any]:
    """Build buttonless terminal Card 2.0 for a settled slash confirmation."""
    icon = "🚫" if cancelled else "✅"
    template = "grey" if cancelled else "green"
    actor_display = _sanitize_inline_code(actor_id) if actor_id else t("actor_default_user", lang)
    trunc_notice = t("card_content_truncated_notice", lang)
    clean_result = result_text.strip() if result_text else ""

    def _render_sc_resolved(res_txt: str) -> str:
        lines = [
            f"{t('approval_decision_label', lang)} {icon} {decision_label}",
            f"{t('actor_label', lang)} `{actor_display}`",
        ]
        if res_txt:
            lines.append("")
            lines.append(prepare_card_markdown(res_txt, escape_tags=True, allow_mentions=False))
        return "\n".join(lines)

    resolved_title = t("slash_confirm_resolved_title", lang, icon=icon, decision=decision_label)
    if title:
        summary = f"{title[:30]}: {decision_label}"
    else:
        summary = decision_label
    card = build_static_card(
        _render_sc_resolved(clean_result),
        title=_clean_header_title(resolved_title) or resolved_title,
        template=template,
        summary=summary[:60],
        prepare_markdown=False,
    )
    if clean_result:
        _fit_card_to_budget(
            card,
            element_idx=0,
            max_source_len=len(clean_result),
            render_for_len=lambda n: _render_sc_resolved(
                f"{_close_open_fence(clean_result[:n].rstrip())}\n\n{trunc_notice}"
                if n < len(clean_result)
                else clean_result
            ),
        )
    return card


def build_vault_code_card(
    *,
    prompt_id: str,
    site: str,
    hint: str = "",
    lang: Optional[str] = None,
) -> dict[str, Any]:
    """Build a top-level Card 2.0 form prompt for one-time 2FA/OTP entry."""
    safe_site = _sanitize_inline_code(site, max_len=120) or t("vault_code_site_unknown", lang)
    body_lines = [t("vault_code_site_label", lang, site=safe_site)]
    if hint and hint.strip():
        safe_hint = _escape_untrusted_markdown(hint.strip(), max_len=300)
        body_lines.append(t("vault_code_hint_label", lang, hint=safe_hint))
    body_lines.append(f"<font color='grey'>{t('vault_code_security_note', lang)}</font>")

    card: dict[str, Any] = {
        "schema": "2.0",
        "config": {"width_mode": "fill", "update_multi": True},
        "header": {
            "title": {"tag": "plain_text", "content": t("vault_code_card_title", lang)},
            "template": "indigo",
        },
        "body": {
            "elements": [
                {
                    "tag": "markdown",
                    "element_id": validate_element_id("vc_info"),
                    "content": "\n\n".join(body_lines),
                },
                {
                    "tag": "form",
                    "element_id": validate_element_id("vault_code_form"),
                    "name": "vault_code_form",
                    "elements": [
                        {
                            "tag": "input",
                            "element_id": validate_element_id("vc_input"),
                            "name": "vault_code_value",
                            "width": "fill",
                            "input_type": "password",
                            "required": True,
                            "max_length": 64,
                            "placeholder": {
                                "tag": "plain_text",
                                "content": t("vault_code_input_placeholder", lang),
                            },
                        },
                        {
                            "tag": "button",
                            "element_id": validate_element_id("vc_submit"),
                            "name": "vault_code_submit",
                            "width": "fill",
                            "form_action_type": "submit",
                            "text": {"tag": "plain_text", "content": t("vault_code_submit_button", lang)},
                            "type": "primary",
                            "value": {
                                "hermes_route": "vault_code",
                                "prompt_id": prompt_id,
                            },
                            "behaviors": [
                                {
                                    "type": "callback",
                                    "value": {
                                        "hermes_route": "vault_code",
                                        "prompt_id": prompt_id,
                                    },
                                }
                            ],
                        },
                    ],
                },
            ]
        },
    }
    return sanitize_card_schema2(card)


def build_vault_code_resolved_card(
    *,
    site: str,
    accepted: bool,
    lang: Optional[str] = None,
) -> dict[str, Any]:
    """Build buttonless terminal Card 2.0 for a completed/expired vault code prompt (never echoes code)."""
    if accepted:
        safe_site = _sanitize_inline_code(site, max_len=120) or t("vault_code_site_unknown", lang)
        return build_static_card(
            t("vault_code_submitted_body", lang, site=safe_site),
            title=t("vault_code_submitted_title", lang),
            template="green",
            summary=t("vault_code_submitted_title", lang)[:60],
            prepare_markdown=False,
            width_mode="default",
        )
    return build_clarify_retired_card(t("vault_code_expired_body", lang), lang=lang)


def build_update_prompt_card(
    *,
    prompt_id: str,
    prompt_text: str,
    default: str = "",
    lang: Optional[str] = None,
) -> dict[str, Any]:
    """Build a Yes/No Card 2.0 prompt for ``hermes update --gateway``."""
    safe_default = _sanitize_inline_code(default, max_len=60) if (default and default.strip()) else ""
    hint = t("update_prompt_default_hint", lang, default=safe_default) if safe_default else ""
    raw_prompt = prompt_text or ""
    trunc_notice = t("card_content_truncated_notice", lang)
    body_md = f"{prepare_card_markdown(raw_prompt, escape_tags=True, allow_mentions=False)}{hint}".strip() or " "
    columns = [
        {
            "tag": "column",
            "width": "weighted",
            "weight": 1,
            "elements": [
                {
                    "tag": "button",
                    "element_id": validate_element_id("upd_btn_y"),
                    "width": "fill",
                    "text": {"tag": "plain_text", "content": t("update_prompt_yes", lang)[:24]},
                    "type": "primary",
                    "value": {
                        "hermes_route": "update_prompt",
                        "prompt_id": prompt_id,
                        "answer": "y",
                    },
                }
            ],
        },
        {
            "tag": "column",
            "width": "weighted",
            "weight": 1,
            "elements": [
                {
                    "tag": "button",
                    "element_id": validate_element_id("upd_btn_n"),
                    "width": "fill",
                    "text": {"tag": "plain_text", "content": t("update_prompt_no", lang)[:24]},
                    "type": "default",
                    "value": {
                        "hermes_route": "update_prompt",
                        "prompt_id": prompt_id,
                        "answer": "n",
                    },
                }
            ],
        },
    ]
    card: dict[str, Any] = {
        "schema": "2.0",
        "config": {"width_mode": "fill", "update_multi": True},
        "header": {
            "title": {"tag": "plain_text", "content": t("update_prompt_card_title", lang)},
            "template": "blue",
        },
        "body": {
            "elements": [
                {
                    "tag": "markdown",
                    "element_id": validate_element_id("upd_body"),
                    "content": body_md,
                },
                {
                    "tag": "column_set",
                    "element_id": validate_element_id("upd_actions"),
                    "flex_mode": "bisect",
                    "horizontal_spacing": "8px",
                    "columns": columns,
                },
            ]
        },
    }
    card = sanitize_card_schema2(card)
    def _render_update_md(n: int) -> str:
        seg = (
            f"{_close_open_fence(raw_prompt[:n].rstrip())}\n\n{trunc_notice}"
            if n < len(raw_prompt)
            else raw_prompt
        )
        return f"{prepare_card_markdown(seg, escape_tags=True, allow_mentions=False)}{hint}".strip() or " "

    return _fit_card_to_budget(
        card,
        element_idx=0,
        max_source_len=len(raw_prompt),
        render_for_len=_render_update_md,
    )


def build_update_prompt_resolved_card(
    *,
    answer: str,
    actor_id: str,
    lang: Optional[str] = None,
) -> dict[str, Any]:
    """Build buttonless terminal Card 2.0 for an answered gateway update prompt."""
    label = t("update_prompt_yes", lang) if answer == "y" else t("update_prompt_no", lang)
    actor_display = _sanitize_inline_code(actor_id) if actor_id else t("actor_default_user", lang)
    return build_static_card(
        t("update_prompt_answered_body", lang, answer=label, actor=actor_display),
        title=t("update_prompt_answered_title", lang, answer=label),
        template="green" if answer == "y" else "grey",
        summary=t("update_prompt_answered_title", lang, answer=label)[:60],
        prepare_markdown=False,
        width_mode="default",
    )
