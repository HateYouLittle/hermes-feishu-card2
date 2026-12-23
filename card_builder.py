"""Schema 2.0 & CardKit v1 JSON template builders."""

from __future__ import annotations

import json
import re
from datetime import datetime
from typing import Any, Callable, Optional

from .card_budget import (
    _open_fence_state_at,
    measure_card_envelope_bytes,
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
            "content": content.strip() or " ",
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
            "content": content.strip() or " ",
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
            "content": content.strip() or " ",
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
            "width_mode": "fill",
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
        card["header"] = {
            "title": {"tag": "plain_text", "content": title[:100]},
            "template": template,
        }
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
        prepared_thinking = prepare_card_markdown(clean_thinking, max_tables=0) or " "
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
        prepared_tools = prepare_card_markdown(clean_tools, max_tables=0) or " "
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
    text = summary or ""
    text = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", text)
    text = re.sub(r"(?m)^\s*#{1,6}\s+", "", text)
    text = re.sub(r"```[a-zA-Z0-9_-]*", "", text)
    text = text.replace("`", "").replace("**", "").replace("__", "").replace("~~", "")
    return " ".join(text.split()).strip()


def _sanitize_inline_code(value: str, *, max_len: int = 120) -> str:
    """Sanitize untrusted text for safe interpolation inside single-backtick inline code."""
    cleaned = " ".join(str(value or "").replace("`", "'").split())
    return cleaned[:max_len]


_UNTRUSTED_MD_ESCAPE_RE = re.compile(r"([\\`\[\]()*_~#|])")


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
    escaped = collapsed.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    return _UNTRUSTED_MD_ESCAPE_RE.sub(r"\\\1", escaped)


def _escape_untrusted_block(text: str) -> str:
    """Multi-line variant of :func:`_escape_untrusted_markdown` without a length cap."""
    return _escape_untrusted_markdown(text, max_len=None, preserve_newlines=True)


def _escape_feishu_tags(text: str) -> str:
    """Neutralize Feishu/HTML tags while keeping core-authored Markdown formatting intact."""
    return str(text or "").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _close_open_fence(markdown_text: str) -> str:
    """Append a matching closing fence if truncation sliced through a fenced code block."""
    state = _open_fence_state_at(markdown_text)
    if state is None:
        return markdown_text
    marker, _lang = state
    return f"{markdown_text.rstrip()}\n{marker}"


def _fit_markdown_element_to_budget(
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


def build_settings_payload(
    *,
    streaming_mode: bool,
    summary: str,
    print_frequency_ms: Optional[int] = None,
    lang: Optional[str] = None,
) -> str:
    """Build serialized JSON ``settings`` string for ``PATCH /cardkit/v1/cards/:id/settings``.

    Places ``summary`` inside ``config`` per CardKit v1 spec so closing
    ``streaming_mode`` refreshes the chat-list preview and avoids ErrCode 99992402.
    """
    clean_summary = _clean_summary_text(summary)
    if not clean_summary:
        clean_summary = t("stream_summary_generating", lang) if streaming_mode else t("stream_summary_completed", lang)
    cfg: dict[str, Any] = {
        "width_mode": "fill",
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


def build_static_card(
    markdown_text: str,
    *,
    title: Optional[str] = None,
    template: str = "blue",
    footer_note: Optional[str] = None,
    summary: Optional[str] = None,
    prepare_markdown: bool = True,
) -> dict[str, Any]:
    """Build a standalone static Schema 2.0 card dict."""
    content = prepare_card_markdown(markdown_text) if prepare_markdown else (markdown_text or " ")
    elements: list[dict[str, Any]] = [
        {
            "tag": "markdown",
            "element_id": EL_MD_BODY,
            "content": content or " ",
        }
    ]
    if footer_note:
        safe_footer = re.sub(r"<(?=\d)", "≤", footer_note)
        elements.append(
            {
                "tag": "markdown",
                "element_id": EL_FOOTER_NOTE,
                "content": f"<font color='grey'>{safe_footer}</font>",
            }
        )
    cfg: dict[str, Any] = {
        "width_mode": "fill",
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
        card["header"] = {
            "title": {"tag": "plain_text", "content": title[:100]},
            "template": template,
        }
    return sanitize_card_schema2(card)


def build_cron_card(
    title: str,
    body_markdown: str,
    *,
    status: str = "info",
    timestamp: Optional[str] = None,
    lang: Optional[str] = None,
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
        str(n).strip().replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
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
            safe_desc = prepare_card_markdown(desc_text)
            desc_line = _close_open_fence(f"{t('approval_description_label', lang)} {safe_desc}")
            if desc_truncated:
                desc_line = f"{desc_line}\n{trunc_notice}"
            lines.append(desc_line)
        if notes_md:
            lines.append(notes_md)
        return "\n\n".join(lines)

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
        return (
            f"{t('approval_decision_label', lang)} {icon} {decision_label}\n"
            f"{t('approval_approver_label', lang)} `{actor_display}`\n"
            f"{t('approval_time_label', lang)} {ts}\n\n"
            f"{cmd_block}"
        )

    card = build_static_card(
        _render_resolved_md(raw_command),
        title=t("approval_resolved_title", lang, icon=icon, decision=decision_label),
        template=template,
        summary=f"{decision_label}: {raw_command[:40]}",
        prepare_markdown=False,
    )
    if measure_card_envelope_bytes(card) > MAX_CARD_BYTES:
        _fit_markdown_element_to_budget(
            card,
            element_idx=0,
            max_source_len=len(raw_command),
            render_for_len=lambda n: _render_resolved_md(
                f"{raw_command[:n].rstrip()}\n{trunc_notice}" if n < len(raw_command) else raw_command
            ),
        )
    return card


def normalize_clarify_multi_options(
    choices: Optional[list[Any]],
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """Build Feishu ``multi_select_static`` options and an ``opt_val -> original_val`` reverse map."""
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

    options: list[dict[str, Any]] = []
    option_value_map: dict[str, str] = {}
    seen_pairs: set[tuple[str, str]] = set()
    seen_opt_vals: set[str] = set()
    for idx, (label, val) in enumerate(normalized_choices[:20]):
        pair = (label, val)
        if pair in seen_pairs:
            continue
        seen_pairs.add(pair)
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
) -> dict[str, Any]:
    """Build single-choice button card OR multi-choice top-level Card 2.0 form card."""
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

    raw_question = question or t("clarify_default_question", lang)
    trunc_notice = t("card_content_truncated_notice", lang)
    elements: list[dict[str, Any]] = [
        {
            "tag": "markdown",
            "element_id": validate_element_id("clr_question"),
            "content": _escape_untrusted_block(raw_question) or " ",
        }
    ]

    if multi_select and normalized_choices:
        options, _option_value_map = normalize_clarify_multi_options(choices)
        # Card 2.0 requirement: `form` MUST live at body top-level (never inside collapsible_panel).
        elements.append(
            {
                "tag": "form",
                "element_id": validate_element_id("clarify_form"),
                "name": "clarify_form",
                "elements": [
                    {
                        "tag": "multi_select_static",
                        "element_id": validate_element_id("clr_multi"),
                        "name": "clarify_choices",
                        "width": "fill",
                        "placeholder": {"tag": "plain_text", "content": t("clarify_multi_placeholder", lang)},
                        "options": options,
                    },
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
                        "value": {
                            "hermes_route": "clarify",
                            "clarify_id": clarify_id,
                            "mode": "multi_form",
                        },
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
        elements.extend(_build_two_col_button_grid(opt_buttons, row_prefix="clr_row"))
        elements.append(
            {
                "tag": "button",
                "element_id": validate_element_id("clr_custom_btn"),
                "width": "fill",
                "text": {"tag": "plain_text", "content": t("clarify_custom_button", lang)},
                "type": "default",
                "value": {
                    "hermes_route": "clarify",
                    "clarify_id": clarify_id,
                    "mode": "custom_text",
                },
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
    if measure_card_envelope_bytes(card) > MAX_CARD_BYTES:
        _fit_markdown_element_to_budget(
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
    return card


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
                current_provider=current_provider,
                current_model=current_model,
                active_provider=active_provider,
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
        safe_title = _escape_untrusted_block(title_txt)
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
            "title": {"tag": "plain_text", "content": resolved_title[:60]},
            "template": "indigo",
        },
        "body": {"elements": elements},
    }
    card = sanitize_card_schema2(card)
    if measure_card_envelope_bytes(card) > MAX_CARD_BYTES:
        _fit_markdown_element_to_budget(
            card,
            element_idx=0,
            max_source_len=len(resolved_title),
            render_for_len=lambda n: _render_cp_info(
                resolved_title[:n].rstrip(),
                truncated=n < len(resolved_title),
            ),
        )
    return card


def build_picker_resolved_card(
    title: str,
    chosen_label: str,
    actor_id: str,
    *,
    lang: Optional[str] = None,
) -> dict[str, Any]:
    actor_display = _sanitize_inline_code(actor_id) if actor_id else t("actor_default_user", lang)
    safe_label = _escape_untrusted_block(str(chosen_label or ""))
    return build_static_card(
        f"{t('picker_option_label', lang)} {safe_label}\n{t('actor_label', lang)} `{actor_display}`",
        title=f"✅ {(title or '').strip() or t('picker_resolved_default_title', lang)}",
        template="green",
        summary=t("picker_selected_summary", lang, label=str(chosen_label or "")[:40]),
        prepare_markdown=False,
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
            "title": {"tag": "plain_text", "content": resolved_title[:100]},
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
    if measure_card_envelope_bytes(card) > MAX_CARD_BYTES:
        def _render_sc_body(n: int) -> str:
            safe_part = _close_open_fence(_escape_feishu_tags(raw_message[:n].rstrip()))
            return (f"{safe_part}\n\n{trunc_notice}" if n < len(raw_message) else safe_part) or " "

        _fit_markdown_element_to_budget(
            card,
            element_idx=0,
            max_source_len=len(raw_message),
            render_for_len=_render_sc_body,
        )
    return card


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
            lines.append(prepare_card_markdown(res_txt))
        return "\n".join(lines)

    resolved_title = t("slash_confirm_resolved_title", lang, icon=icon, decision=decision_label)
    if title:
        summary = f"{title[:30]}: {decision_label}"
    else:
        summary = decision_label
    card = build_static_card(
        _render_sc_resolved(clean_result),
        title=resolved_title,
        template=template,
        summary=summary[:60],
        prepare_markdown=False,
    )
    if clean_result and measure_card_envelope_bytes(card) > MAX_CARD_BYTES:
        _fit_markdown_element_to_budget(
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
    body_md = f"{prepare_card_markdown(raw_prompt)}{hint}".strip() or " "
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
    if measure_card_envelope_bytes(card) > MAX_CARD_BYTES:
        def _render_update_md(n: int) -> str:
            seg = (
                f"{_close_open_fence(raw_prompt[:n].rstrip())}\n\n{trunc_notice}"
                if n < len(raw_prompt)
                else raw_prompt
            )
            return f"{prepare_card_markdown(seg)}{hint}".strip() or " "

        _fit_markdown_element_to_budget(
            card,
            element_idx=0,
            max_source_len=len(raw_prompt),
            render_for_len=_render_update_md,
        )
    return card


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
    )
