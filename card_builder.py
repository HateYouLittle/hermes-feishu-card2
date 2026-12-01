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

EL_STATUS_PLACEHOLDER = validate_element_id("status_placeholder")
EL_THINKING_PANEL = validate_element_id("thinking_panel")
EL_THINKING_MD = validate_element_id("thinking_md")
EL_TOOLS_MD = validate_element_id("tools_md")
EL_MD_BODY = validate_element_id("md_body")
EL_FOOTER_NOTE = validate_element_id("footer_note")


def build_streaming_card(
    *,
    title: Optional[str] = None,
    template: str = "blue",
    status_text: str = "正在思考与组织回复…",
    body_text: str = "",
    summary_text: str = "正在生成回复…",
    print_frequency_ms: int = 50,
    print_step: int = 2,
) -> dict[str, Any]:
    """Build the initial CardKit v1 Schema 2.0 streaming card.

    Does NOT pre-insert an empty ``thinking_panel``; thinking/tool panels are
    inserted on demand via ``POST .../elements`` only if reasoning or tool events arrive.
    """
    elements: list[dict[str, Any]] = [
        {
            "tag": "markdown",
            "element_id": EL_STATUS_PLACEHOLDER,
            "content": f"<font color='grey'>{status_text}</font>",
        },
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
            "streaming_mode": True,
            "streaming_config": {
                "print_frequency_ms": {"default": max(20, int(print_frequency_ms))},
                "print_step": {"default": max(1, int(print_step))},
                "print_strategy": "fast",
            },
            "summary": {
                "content": (summary_text or "正在生成回复…").strip()[:60],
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
) -> dict[str, Any]:
    """Build the on-demand collapsible panel inserted before ``md_body``.

    Only renders sections that actually have non-empty content so a model without
    reasoning output never displays a stale ``思考中…`` placeholder.
    """
    clean_thinking = thinking_text.strip()
    clean_tools = tools_text.strip()

    inner_elements: list[dict[str, Any]] = []
    if include_thinking and clean_thinking:
        inner_elements.append(
            {
                "tag": "markdown",
                "element_id": EL_THINKING_MD,
                "content": clean_thinking,
            }
        )
    if include_tools and clean_tools:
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
        resolved_title = "思考与工具执行过程"
    elif include_tools and clean_tools:
        resolved_title = "工具执行过程"
    elif include_thinking and clean_thinking:
        resolved_title = "思考过程"
    else:
        resolved_title = "思考与工具执行过程"

    return {
        "tag": "collapsible_panel",
        "element_id": EL_THINKING_PANEL,
        "expanded": expanded,
        "header": {
            "title": {"tag": "plain_text", "content": resolved_title[:60]},
        },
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
) -> str:
    """Build serialized JSON ``settings`` string for ``PATCH /cardkit/v1/cards/:id/settings``.

    Places ``summary`` inside ``config`` per CardKit v1 spec so closing
    ``streaming_mode`` refreshes the chat-list preview and avoids ErrCode 99992402.
    """
    clean_summary = _clean_summary_text(summary)
    if not clean_summary:
        clean_summary = "正在生成回复…" if streaming_mode else "已完成回复"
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
        title=title or "Hermes 定时任务报告",
        template=template,
        footer_note=f"投递时间：{ts}",
        summary=body_markdown[:60] if body_markdown else title,
    )


def build_approval_card(
    command: str,
    description: str = "",
    *,
    session_key: str,
    request_id: Optional[str] = None,
    actions: Optional[list[tuple[str, str, str]]] = None,
) -> dict[str, Any]:
    """Build an interactive static Card JSON 2.0 approval prompt."""
    default_buttons = [
        ("once", "允许一次", "primary"),
        ("session", "本会话允许", "default"),
        ("always", "始终允许", "default"),
        ("deny", "拒绝", "danger"),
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

    md_lines = [f"**待执行命令：**\n```bash\n{command or '(unknown)'}\n```"]
    if description:
        md_lines.append(f"**说明：** {description}")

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
            "title": {"tag": "plain_text", "content": "⚠️ 高危命令执行审批"},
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
) -> dict[str, Any]:
    """Build buttonless terminal Card 2.0 returned synchronously inside callback response."""
    ts = timestamp or datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    icon = "✅" if approved else "🚫"
    template = "green" if approved else "red"
    content = (
        f"**决定：** {icon} {decision_label}\n"
        f"**审批人：** `{actor_id or 'unknown'}`\n"
        f"**时间：** {ts}\n\n"
        f"```bash\n{command or '(command)'}\n```"
    )
    return build_static_card(
        content,
        title=f"{icon} 审批已结算：{decision_label}",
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
            "content": prepare_card_markdown(question or "请确认："),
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
                        "placeholder": {"tag": "plain_text", "content": "请选择一项或多项"},
                        "options": options,
                    },
                    {
                        "tag": "input",
                        "element_id": validate_element_id("clr_custom_in"),
                        "name": "clarify_custom_text",
                        "placeholder": {"tag": "plain_text", "content": "其他补充说明（可选）"},
                    },
                    {
                        "tag": "button",
                        "element_id": validate_element_id("clr_submit"),
                        "name": "clarify_submit",
                        "form_action_type": "submit",
                        "action_type": "form_submit",
                        "text": {"tag": "plain_text", "content": "提交选择"},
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
                "text": {"tag": "plain_text", "content": "其他（自定义回复）"},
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
            "title": {"tag": "plain_text", "content": "❓ 请确认 / 补充信息"},
            "template": "blue",
        },
        "body": {"elements": elements},
    }
    return sanitize_card_schema2(card)


def build_clarify_resolved_card(question: str, answer_text: str, actor_id: str) -> dict[str, Any]:
    content = (
        f"**问题：** {question}\n\n"
        f"**已选回答：** {answer_text}\n"
        f"**操作人：** `{actor_id or 'unknown'}`"
    )
    return build_static_card(
        content,
        title="✅ 已收到确认结果",
        template="green",
        summary=f"已回复: {answer_text[:40]}",
        prepare_markdown=False,
    )


def build_clarify_retired_card(notice: str) -> dict[str, Any]:
    return build_static_card(
        notice or "该交互卡片已失效或已被处理。",
        title="ℹ️ 提示已结束",
        template="grey",
        summary=(notice or "已结束")[:60],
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
            "content": f"当前模型：`{current_provider}/{current_model}`\n浏览 Provider：`{active_provider}`（第 {clamped_page + 1}/{total_pages} 页）",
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
                            "text": {"tag": "plain_text", "content": "上一页"},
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
                            "text": {"tag": "plain_text", "content": "下一页"},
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
            "title": {"tag": "plain_text", "content": "🎛️ 选择模型"},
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
) -> dict[str, Any]:
    items = list(choices or ())
    total_pages = max(1, (len(items) + page_size - 1) // page_size)
    clamped_page = max(0, min(int(page), total_pages - 1))
    page_items = items[clamped_page * page_size : (clamped_page + 1) * page_size]

    elements: list[dict[str, Any]] = [
        {
            "tag": "markdown",
            "element_id": validate_element_id("cp_info"),
            "content": f"{title}\n第 {clamped_page + 1}/{total_pages} 页" if total_pages > 1 else title,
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
                            "text": {"tag": "plain_text", "content": "上一页"},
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
                            "text": {"tag": "plain_text", "content": "下一页"},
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
            "title": {"tag": "plain_text", "content": title[:60] or "请选择"},
            "template": "indigo",
        },
        "body": {"elements": elements},
    }
    return sanitize_card_schema2(card)


def build_picker_resolved_card(title: str, chosen_label: str, actor_id: str) -> dict[str, Any]:
    return build_static_card(
        f"**选项：** {chosen_label}\n**操作人：** `{actor_id or 'unknown'}`",
        title=f"✅ {title or '选择完成'}",
        template="green",
        summary=f"已选择: {chosen_label[:40]}",
        prepare_markdown=False,
    )
