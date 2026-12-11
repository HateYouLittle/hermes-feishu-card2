"""Schema 2.0 & CardKit v1 JSON template builders."""

from __future__ import annotations

import json
import re
from datetime import datetime
from typing import Any, Optional

from .card_budget import (
    prepare_card_markdown,
    sanitize_card_schema2,
    validate_element_id,
)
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


def build_streaming_card(
    *,
    title: Optional[str] = None,
    template: str = "blue",
    status_text: Optional[str] = None,
    body_text: str = "",
    summary_text: Optional[str] = None,
    print_frequency_ms: int = 50,
    print_step: int = 2,
    lang: Optional[str] = None,
) -> dict[str, Any]:
    """Build the initial CardKit v1 Schema 2.0 streaming card.

    Does NOT pre-insert an empty ``thinking_panel``; thinking/tool panels are
    inserted on demand via ``POST .../elements`` only if reasoning or tool events arrive.
    """
    resolved_status = status_text if status_text else t("stream_status_thinking", lang)
    resolved_summary = (summary_text or t("stream_summary_generating", lang)).strip()[:60]
    elements: list[dict[str, Any]] = [
        build_compact_status_div(resolved_status, element_id=EL_STATUS_PLACEHOLDER),
        {
            "tag": "markdown",
            "element_id": EL_MD_BODY,
            "content": prepare_card_markdown(body_text) if body_text else " ",
        },
    ]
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
        inner_elements.append(
            {
                "tag": "markdown",
                "element_id": EL_THINKING_MD,
                "content": clean_thinking,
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
        inner_elements.append(
            {
                "tag": "markdown",
                "element_id": EL_TOOLS_MD,
                "content": clean_tools,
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
        elements.append(
            {
                "tag": "markdown",
                "element_id": EL_FOOTER_NOTE,
                "content": f"<font color='grey'>{footer_note}</font>",
            }
        )
    cfg: dict[str, Any] = {
        "width_mode": "fill",
        "update_multi": True,
    }
    if summary:
        cfg["summary"] = {"content": " ".join(summary.split())[:60]}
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
    ts = timestamp or datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    return build_static_card(
        body_markdown,
        title=title or t("cron_default_title", lang),
        template=template,
        footer_note=t("cron_delivered_at", lang, ts=ts),
        summary=body_markdown[:60] if body_markdown else title,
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
    lang: Optional[str] = None,
) -> dict[str, Any]:
    """Build an interactive static Card JSON 2.0 approval prompt."""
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

    cmd_block = render_command_block(
        command,
        lang=lang,
        empty_placeholder=t("approval_command_unknown", lang),
    )
    md_lines = [f"{t('approval_command_label', lang)}\n{cmd_block}"]
    if description:
        md_lines.append(f"{t('approval_description_label', lang)} {description}")

    columns: list[dict[str, Any]] = []
    for idx, (choice, label, btn_type) in enumerate(btn_specs):
        columns.append(
            {
                "tag": "column",
                "width": "auto",
                "elements": [
                    {
                        "tag": "button",
                        "element_id": validate_element_id(f"apr_btn_{idx}"),
                        "text": {"tag": "plain_text", "content": label[:24]},
                        "type": btn_type,
                        "value": {
                            "hermes_route": "approval",
                            "request_id": request_id,
                            "session_key": session_key,
                            "choice": choice,
                            "command": (command or "")[:120],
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
                    "content": "\n\n".join(md_lines),
                },
                {
                    "tag": "column_set",
                    "element_id": validate_element_id("apr_actions"),
                    "horizontal_spacing": "8px",
                    "columns": columns,
                },
            ]
        },
    }
    return sanitize_card_schema2(card)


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
    ts = timestamp or datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    icon = "✅" if approved else "🚫"
    template = "green" if approved else "red"
    cmd_block = render_command_block(
        command,
        lang=lang,
        empty_placeholder=t("approval_command_placeholder", lang),
    )
    content = (
        f"{t('approval_decision_label', lang)} {icon} {decision_label}\n"
        f"{t('approval_approver_label', lang)} `{actor_id or 'unknown'}`\n"
        f"{t('approval_time_label', lang)} {ts}\n\n"
        f"{cmd_block}"
    )
    return build_static_card(
        content,
        title=t("approval_resolved_title", lang, icon=icon, decision=decision_label),
        template=template,
        summary=f"{decision_label}: {command[:40]}",
        prepare_markdown=False,
    )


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

    elements: list[dict[str, Any]] = [
        {
            "tag": "markdown",
            "element_id": validate_element_id("clr_question"),
            "content": prepare_card_markdown(question or t("clarify_default_question", lang)),
        }
    ]

    if multi_select and normalized_choices:
        options = [
            {"text": {"tag": "plain_text", "content": label[:60]}, "value": val[:120]}
            for label, val in normalized_choices[:20]
        ]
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
                        "placeholder": {"tag": "plain_text", "content": t("clarify_multi_placeholder", lang)},
                        "options": options,
                    },
                    {
                        "tag": "input",
                        "element_id": validate_element_id("clr_custom_in"),
                        "name": "clarify_custom_text",
                        "placeholder": {"tag": "plain_text", "content": t("clarify_custom_input_placeholder", lang)},
                    },
                    {
                        "tag": "button",
                        "element_id": validate_element_id("clr_submit"),
                        "name": "clarify_submit",
                        "form_action_type": "submit",
                        "action_type": "form_submit",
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
        for idx, (label, val) in enumerate(normalized_choices[:12]):
            elements.append(
                {
                    "tag": "button",
                    "element_id": validate_element_id(f"clr_opt_{idx}"),
                    "text": {"tag": "plain_text", "content": label[:40]},
                    "type": "primary" if idx == 0 else "default",
                    "value": {
                        "hermes_route": "clarify",
                        "clarify_id": clarify_id,
                        "mode": "single",
                        "choice_index": idx,
                        "choice_label": label,
                        "choice_value": val,
                    },
                }
            )
        elements.append(
            {
                "tag": "button",
                "element_id": validate_element_id("clr_custom_btn"),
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
    return sanitize_card_schema2(card)


def build_clarify_resolved_card(
    question: str,
    answer_text: str,
    actor_id: str,
    *,
    lang: Optional[str] = None,
) -> dict[str, Any]:
    content = (
        f"{t('clarify_question_label', lang)} {question}\n\n"
        f"{t('clarify_answer_label', lang)} {answer_text}\n"
        f"{t('actor_label', lang)} `{actor_id or 'unknown'}`"
    )
    return build_static_card(
        content,
        title=t("clarify_resolved_title", lang),
        template="green",
        summary=t("clarify_resolved_summary", lang, answer=answer_text[:40]),
        prepare_markdown=False,
    )


def build_clarify_retired_card(notice: str, *, lang: Optional[str] = None) -> dict[str, Any]:
    return build_static_card(
        notice or t("clarify_retired_default_notice", lang),
        title=t("clarify_retired_title", lang),
        template="grey",
        summary=(notice or t("clarify_retired_summary", lang))[:60],
        prepare_markdown=False,
    )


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
    active_provider = selected_provider or current_provider
    provider_objs = list(providers or ())
    selected_obj = None
    for p in provider_objs:
        slug = str(_provider_attr(p, "slug", "") or _provider_attr(p, "id", "") or _provider_attr(p, "name", ""))
        if slug == active_provider:
            selected_obj = p
            break
    if selected_obj is None and provider_objs:
        selected_obj = provider_objs[0]
        active_provider = str(
            _provider_attr(selected_obj, "slug", "")
            or _provider_attr(selected_obj, "id", "")
            or _provider_attr(selected_obj, "name", "")
        )

    models_raw = list(_provider_attr(selected_obj, "models", []) or ()) if selected_obj else []
    total_pages = max(1, (len(models_raw) + page_size - 1) // page_size)
    clamped_page = max(0, min(int(page), total_pages - 1))
    page_models = models_raw[clamped_page * page_size : (clamped_page + 1) * page_size]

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
        p_cols: list[dict[str, Any]] = []
        for idx, p in enumerate(provider_objs[:6]):
            slug = str(_provider_attr(p, "slug", "") or _provider_attr(p, "id", "") or _provider_attr(p, "name", ""))
            label = str(_provider_attr(p, "label", "") or _provider_attr(p, "name", "") or slug)
            p_cols.append(
                {
                    "tag": "column",
                    "width": "auto",
                    "elements": [
                        {
                            "tag": "button",
                            "element_id": validate_element_id(f"mp_prov_{idx}"),
                            "text": {"tag": "plain_text", "content": label[:24]},
                            "type": "primary" if slug == active_provider else "default",
                            "value": {
                                "hermes_route": "picker",
                                "picker_id": picker_id,
                                "action_kind": "provider",
                                "provider": slug,
                                "page": 0,
                            },
                        }
                    ],
                }
            )
        elements.append(
            {
                "tag": "column_set",
                "element_id": validate_element_id("mp_prov_row"),
                "horizontal_spacing": "6px",
                "columns": p_cols,
            }
        )

    for idx, m in enumerate(page_models):
        m_id = str(_provider_attr(m, "id", "") or _provider_attr(m, "model", "") or m)
        m_label = str(_provider_attr(m, "label", "") or m_id)
        is_current = m_id == current_model and active_provider == current_provider
        elements.append(
            {
                "tag": "button",
                "element_id": validate_element_id(f"mp_mod_{idx}"),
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

    if total_pages > 1:
        nav_cols: list[dict[str, Any]] = []
        if clamped_page > 0:
            nav_cols.append(
                {
                    "tag": "column",
                    "width": "auto",
                    "elements": [
                        {
                            "tag": "button",
                            "element_id": validate_element_id("mp_prev"),
                            "text": {"tag": "plain_text", "content": t("picker_prev_page", lang)},
                            "type": "default",
                            "value": {
                                "hermes_route": "picker",
                                "picker_id": picker_id,
                                "action_kind": "page",
                                "provider": active_provider,
                                "page": clamped_page - 1,
                            },
                        }
                    ],
                }
            )
        if clamped_page + 1 < total_pages:
            nav_cols.append(
                {
                    "tag": "column",
                    "width": "auto",
                    "elements": [
                        {
                            "tag": "button",
                            "element_id": validate_element_id("mp_next"),
                            "text": {"tag": "plain_text", "content": t("picker_next_page", lang)},
                            "type": "default",
                            "value": {
                                "hermes_route": "picker",
                                "picker_id": picker_id,
                                "action_kind": "page",
                                "provider": active_provider,
                                "page": clamped_page + 1,
                            },
                        }
                    ],
                }
            )
        if nav_cols:
            elements.append(
                {
                    "tag": "column_set",
                    "element_id": validate_element_id("mp_nav"),
                    "columns": nav_cols,
                }
            )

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
    items = list(choices or ())
    total_pages = max(1, (len(items) + page_size - 1) // page_size)
    clamped_page = max(0, min(int(page), total_pages - 1))
    page_items = items[clamped_page * page_size : (clamped_page + 1) * page_size]

    elements: list[dict[str, Any]] = [
        {
            "tag": "markdown",
            "element_id": validate_element_id("cp_info"),
            "content": t("picker_page_info", lang, title=title, page=clamped_page + 1, total_pages=total_pages)
            if total_pages > 1
            else title,
        }
    ]
    for idx, item in enumerate(page_items):
        val = str(item.get("value") or "")
        label = str(item.get("label") or val)
        is_current = bool(item.get("is_current"))
        elements.append(
            {
                "tag": "button",
                "element_id": validate_element_id(f"cp_opt_{idx}"),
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

    if total_pages > 1:
        nav_cols: list[dict[str, Any]] = []
        if clamped_page > 0:
            nav_cols.append(
                {
                    "tag": "column",
                    "width": "auto",
                    "elements": [
                        {
                            "tag": "button",
                            "element_id": validate_element_id("cp_prev"),
                            "text": {"tag": "plain_text", "content": t("picker_prev_page", lang)},
                            "type": "default",
                            "value": {
                                "hermes_route": "picker",
                                "picker_id": picker_id,
                                "action_kind": "page",
                                "page": clamped_page - 1,
                            },
                        }
                    ],
                }
            )
        if clamped_page + 1 < total_pages:
            nav_cols.append(
                {
                    "tag": "column",
                    "width": "auto",
                    "elements": [
                        {
                            "tag": "button",
                            "element_id": validate_element_id("cp_next"),
                            "text": {"tag": "plain_text", "content": t("picker_next_page", lang)},
                            "type": "default",
                            "value": {
                                "hermes_route": "picker",
                                "picker_id": picker_id,
                                "action_kind": "page",
                                "page": clamped_page + 1,
                            },
                        }
                    ],
                }
            )
        if nav_cols:
            elements.append(
                {
                    "tag": "column_set",
                    "element_id": validate_element_id("cp_nav"),
                    "columns": nav_cols,
                }
            )

    card: dict[str, Any] = {
        "schema": "2.0",
        "config": {"width_mode": "fill", "update_multi": True},
        "header": {
            "title": {"tag": "plain_text", "content": title[:60] or t("picker_default_title", lang)},
            "template": "indigo",
        },
        "body": {"elements": elements},
    }
    return sanitize_card_schema2(card)


def build_picker_resolved_card(
    title: str,
    chosen_label: str,
    actor_id: str,
    *,
    lang: Optional[str] = None,
) -> dict[str, Any]:
    return build_static_card(
        f"{t('picker_option_label', lang)} {chosen_label}\n{t('actor_label', lang)} `{actor_id or 'unknown'}`",
        title=f"✅ {title or t('picker_resolved_default_title', lang)}",
        template="green",
        summary=t("picker_selected_summary", lang, label=chosen_label[:40]),
        prepare_markdown=False,
    )
