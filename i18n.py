"""English-first i18n message catalog and helpers for ``feishu-card2``."""

from __future__ import annotations

from typing import Any, Optional

from .config import DEFAULT_LANGUAGE, normalize_language

MESSAGES: dict[str, dict[str, str]] = {
    # Streaming & panels
    "stream_status_thinking": {
        "en": "Thinking and preparing response...",
        "zh": "正在思考与组织回复…",
    },
    "stream_summary_generating": {
        "en": "Generating response...",
        "zh": "正在生成回复…",
    },
    "stream_summary_completed": {
        "en": "Response completed",
        "zh": "已完成回复",
    },
    "stream_summary_continuing": {
        "en": "Continuing response...",
        "zh": "继续生成…",
    },
    "stream_completed_body": {
        "en": "Done.",
        "zh": "已完成处理。",
    },
    "stream_interrupted": {
        "en": "Generation interrupted",
        "zh": "已中断生成",
    },
    "stream_reply_cont_title": {
        "en": "Reply (Part {part})",
        "zh": "回复（续 {part}）",
    },
    "stream_cont_title": {
        "en": "Continued ({part})",
        "zh": "续答（{part}）",
    },
    "stream_part_summary": {
        "en": "Reply part {part}",
        "zh": "第 {part} 段回复",
    },
    "static_cont_title": {
        "en": "Continued ({idx}/{total})",
        "zh": "续（{idx}/{total}）",
    },
    "panel_title_thinking_and_tools": {
        "en": "Thinking & Tool Execution",
        "zh": "思考与工具执行过程",
    },
    "panel_title_tools": {
        "en": "Tool Execution",
        "zh": "工具执行过程",
    },
    "panel_title_thinking": {
        "en": "Thinking Process",
        "zh": "思考过程",
    },
    "panel_tools_hidden_one": {
        "en": "… 1 earlier call hidden",
        "zh": "… 已折叠前 1 条工具调用",
    },
    "panel_tools_hidden": {
        "en": "… {count} earlier calls hidden",
        "zh": "… 已折叠前 {count} 条工具调用",
    },
    "panel_header_thinking": {
        "en": "Thinking ({chars} chars)",
        "zh": "思考中（已生成 {chars} 字）",
    },
    "panel_header_tools_one": {
        "en": "Tools (1 step)",
        "zh": "工具执行（共 1 步）",
    },
    "panel_header_tools": {
        "en": "Tools ({count} steps)",
        "zh": "工具执行（共 {count} 步）",
    },
    "panel_header_tools_latest": {
        "en": "Tools ({count} steps · latest {shown})",
        "zh": "工具执行（共 {count} 步 · 最近 {shown} 条）",
    },
    "panel_header_thinking_and_tools_one": {
        "en": "Thinking & Tools (1 step)",
        "zh": "思考与工具执行（共 1 步）",
    },
    "panel_header_thinking_and_tools": {
        "en": "Thinking & Tools ({count} steps)",
        "zh": "思考与工具执行（共 {count} 步）",
    },
    "panel_header_thinking_and_tools_latest": {
        "en": "Thinking & Tools ({count} steps · latest {shown})",
        "zh": "思考与工具执行（共 {count} 步 · 最近 {shown} 条）",
    },
    "panel_header_status_only": {
        "en": "Progress",
        "zh": "执行进度",
    },
    "compact_bar_thinking": {
        "en": "⏳ Thinking… ({chars} chars)",
        "zh": "⏳ 思考中…（已生成 {chars} 字）",
    },
    "compact_bar_tool_running": {
        "en": "⏳ [{step}/{total}] {target}",
        "zh": "⏳ 工具 [{step}/{total}]：{target}",
    },
    "compact_bar_tools_done_one": {
        "en": "✅ 1 tool completed",
        "zh": "✅ 已完成 1 个工具调用",
    },
    "compact_bar_tools_done": {
        "en": "✅ {total} tools completed",
        "zh": "✅ 已完成 {total} 个工具调用",
    },
    "compact_bar_tools_error_one": {
        "en": "⚠️ {done}/{total} tools (1 failed)",
        "zh": "⚠️ 工具 {done}/{total}（1 项失败）",
    },
    "compact_bar_tools_error": {
        "en": "⚠️ {done}/{total} tools ({errors} failed)",
        "zh": "⚠️ 工具 {done}/{total}（{errors} 项失败）",
    },
    "compact_bar_with_thinking": {
        "en": "{base} · Thinking ({chars} chars)",
        "zh": "{base} · 思考中（{chars} 字）",
    },
    "heartbeat_min_markers": {
        "en": " min",
        "zh": "分钟|分鐘",
    },
    # Cron / standalone
    "cron_default_title": {
        "en": "Hermes Scheduled Report",
        "zh": "Hermes 定时任务报告",
    },
    "cron_delivered_at": {
        "en": "Delivered at: {ts}",
        "zh": "投递时间：{ts}",
    },
    "standalone_default_title": {
        "en": "Hermes Notification Report",
        "zh": "Hermes 通知报告",
    },
    "standalone_cont_title": {
        "en": "{title} (Part {idx}/{total})",
        "zh": "{title}（续 {idx}/{total}）",
    },
    "standalone_empty_message": {
        "en": "(empty message)",
        "zh": "(空消息)",
    },
    # Approval cards & callbacks
    "approval_card_title": {
        "en": "⚠️ Command Execution Approval",
        "zh": "⚠️ 高危命令执行审批",
    },
    "approval_choice_once": {
        "en": "Allow Once",
        "zh": "允许一次",
    },
    "approval_choice_session": {
        "en": "Allow Session",
        "zh": "本会话允许",
    },
    "approval_choice_always": {
        "en": "Always Allow",
        "zh": "始终允许",
    },
    "approval_choice_deny": {
        "en": "Deny",
        "zh": "拒绝",
    },
    "approval_command_label": {
        "en": "**Command to execute:**",
        "zh": "**待执行命令：**",
    },
    "approval_command_unknown": {
        "en": "(unknown)",
        "zh": "(unknown)",
    },
    "approval_command_placeholder": {
        "en": "(command)",
        "zh": "(command)",
    },
    "approval_multiline_notice": {
        "en": "⚠️ Multi-line command ({count} lines)",
        "zh": "⚠️ 多行命令（共 {count} 行）",
    },
    "approval_description_label": {
        "en": "**Description:**",
        "zh": "**说明：**",
    },
    "approval_decision_label": {
        "en": "**Decision:**",
        "zh": "**决定：**",
    },
    "approval_approver_label": {
        "en": "**Approver:**",
        "zh": "**审批人：**",
    },
    "approval_time_label": {
        "en": "**Time:**",
        "zh": "**时间：**",
    },
    "approval_resolved_title": {
        "en": "{icon} Approval Resolved: {decision}",
        "zh": "{icon} 审批已结算：{decision}",
    },
    "approval_expired_label": {
        "en": "Expired / Already Handled",
        "zh": "已失效/已处理",
    },
    "approval_expired_toast": {
        "en": "This approval request has expired or was already handled.",
        "zh": "该审批请求已过期或已被处理",
    },
    "approval_result_toast": {
        "en": "Approval result: {decision}",
        "zh": "审批结果：{decision}",
    },
    # Clarify cards & callbacks
    "clarify_card_title": {
        "en": "❓ Clarification Needed",
        "zh": "❓ 请确认 / 补充信息",
    },
    "clarify_default_question": {
        "en": "Please confirm:",
        "zh": "请确认：",
    },
    "clarify_multi_placeholder": {
        "en": "Select one or more options",
        "zh": "请选择一项或多项",
    },
    "clarify_custom_input_placeholder": {
        "en": "Additional details (optional)",
        "zh": "其他补充说明（可选）",
    },
    "clarify_submit_button": {
        "en": "Submit Selection",
        "zh": "提交选择",
    },
    "clarify_custom_button": {
        "en": "Other (Custom Reply)",
        "zh": "其他（自定义回复）",
    },
    "clarify_question_label": {
        "en": "**Question:**",
        "zh": "**问题：**",
    },
    "clarify_answer_label": {
        "en": "**Selected Answer:**",
        "zh": "**已选回答：**",
    },
    "clarify_resolved_title": {
        "en": "✅ Clarification Received",
        "zh": "✅ 已收到确认结果",
    },
    "clarify_resolved_summary": {
        "en": "Replied: {answer}",
        "zh": "已回复: {answer}",
    },
    "clarify_retired_default_notice": {
        "en": "This interactive card has expired or was already handled.",
        "zh": "该交互卡片已失效或已被处理。",
    },
    "clarify_retired_title": {
        "en": "ℹ️ Prompt Closed",
        "zh": "ℹ️ 提示已结束",
    },
    "clarify_retired_summary": {
        "en": "Closed",
        "zh": "已结束",
    },
    "clarify_expired_notice": {
        "en": "This prompt has expired or was already answered.",
        "zh": "该提问已过期或已完成作答",
    },
    "clarify_awaiting_text": {
        "en": "Waiting for user text reply...",
        "zh": "等待用户直接回复文本…",
    },
    "clarify_awaiting_text_toast": {
        "en": "Please reply directly with a text message.",
        "zh": "请直接发送文本消息回复此问题",
    },
    "clarify_empty_selection_toast": {
        "en": "Please select at least one option or enter custom text.",
        "zh": "请至少选择一项或输入自定义内容",
    },
    "clarify_cancelled_notice": {
        "en": "This prompt has already been handled or cancelled.",
        "zh": "该提问已被处理或取消",
    },
    "clarify_invalid_toast": {
        "en": "This prompt is no longer active.",
        "zh": "该提问已失效",
    },
    "clarify_submitted_toast": {
        "en": "Response submitted.",
        "zh": "已提交回答",
    },
    # Pickers & callbacks
    "model_picker_title": {
        "en": "Select Model",
        "zh": "选择模型",
    },
    "model_picker_card_title": {
        "en": "🎛️ Select Model",
        "zh": "🎛️ 选择模型",
    },
    "model_picker_info": {
        "en": "Current model: `{current_provider}/{current_model}`\nBrowsing provider: `{active_provider}` (Page {page}/{total_pages})",
        "zh": "当前模型：`{current_provider}/{current_model}`\n浏览 Provider：`{active_provider}`（第 {page}/{total_pages} 页）",
    },
    "picker_default_title": {
        "en": "Please Select",
        "zh": "请选择",
    },
    "picker_page_info": {
        "en": "{title}\nPage {page}/{total_pages}",
        "zh": "{title}\n第 {page}/{total_pages} 页",
    },
    "picker_prev_page": {
        "en": "Previous",
        "zh": "上一页",
    },
    "picker_next_page": {
        "en": "Next",
        "zh": "下一页",
    },
    "picker_option_label": {
        "en": "**Selection:**",
        "zh": "**选项：**",
    },
    "picker_resolved_default_title": {
        "en": "Selection Confirmed",
        "zh": "选择完成",
    },
    "picker_selected_summary": {
        "en": "Selected: {label}",
        "zh": "已选择: {label}",
    },
    "picker_expired_notice": {
        "en": "This picker has expired. Please run the command again.",
        "zh": "选择器已过期，请重新触发命令",
    },
    "picker_expired_toast": {
        "en": "Picker expired.",
        "zh": "选择器已过期",
    },
    "picker_selected_toast": {
        "en": "Selected: {label}",
        "zh": "已选择：{label}",
    },
    # Custom card actions & general labels/toasts
    "actor_label": {
        "en": "**Operator:**",
        "zh": "**操作人：**",
    },
    "actor_default_user": {
        "en": "user",
        "zh": "用户",
    },
    "actor_system_confirmed": {
        "en": "System Confirmed",
        "zh": "系统确认",
    },
    "card_action_data": {
        "en": "Action data: {val}",
        "zh": "操作数据: {val}",
    },
    "card_action_option": {
        "en": "Option: {val}",
        "zh": "选项: {val}",
    },
    "card_action_form": {
        "en": "Form data: {val}",
        "zh": "表单内容: {val}",
    },
    "card_action_name": {
        "en": "Action: {val}",
        "zh": "操作: {val}",
    },
    "card_action_sep": {
        "en": "; ",
        "zh": "；",
    },
    "card_action_default_body": {
        "en": "User clicked an interactive card component",
        "zh": "用户点击了卡片交互组件",
    },
    "card_action_prefix": {
        "en": "[Card Action] {body}",
        "zh": "[卡片交互] {body}",
    },
    "card_action_missing_context_toast": {
        "en": "Missing chat context; unable to process action.",
        "zh": "缺少会话上下文，无法处理操作",
    },
    "card_action_submitted_toast": {
        "en": "Submitted.",
        "zh": "已提交",
    },
    "callback_timeout_error": {
        "en": "Action timed out or failed. Please try again later.",
        "zh": "操作处理超时或异常，请稍后重试",
    },
    # Setup wizard
    "setup_header": {
        "en": "Feishu / Lark Card 2.0 Setup",
        "zh": "Feishu / Lark Card 2.0 配置向导",
    },
    "setup_step_1": {
        "en": "1. Create a custom app in the Feishu / Lark Open Platform and enable the Bot capability.",
        "zh": "1. 在飞书开放平台创建企业自建应用，并开启机器人能力",
    },
    "setup_step_2": {
        "en": "2. Enable WebSocket long-connection subscriptions: im.message.receive_v1 and card.action.trigger.",
        "zh": "2. 开启 WebSocket 长连接订阅：im.message.receive_v1 与 card.action.trigger",
    },
    "setup_step_3": {
        "en": "3. Recommended scopes: im:message, im:message:send_as_bot, cardkit:card:write, im:resource.",
        "zh": "3. 权限建议：im:message、im:message:send_as_bot、cardkit:card:write、im:resource",
    },
    "setup_prompt_app_id": {
        "en": "Feishu App ID (cli_...)",
        "zh": "Feishu App ID (cli_...)",
    },
    "setup_skipped_app_id": {
        "en": "Skipped: App ID was not provided.",
        "zh": "已跳过：未填写 App ID。",
    },
    "setup_prompt_app_secret": {
        "en": "Feishu App Secret",
        "zh": "Feishu App Secret",
    },
    "setup_skipped_app_secret": {
        "en": "Skipped: App Secret was not provided.",
        "zh": "已跳过：未填写 App Secret。",
    },
    "setup_prompt_domain": {
        "en": "Select Open Platform region:",
        "zh": "请选择开放平台区域：",
    },
    "setup_domain_feishu": {
        "en": "Feishu China (open.feishu.cn)",
        "zh": "Feishu 国内 (open.feishu.cn)",
    },
    "setup_domain_lark": {
        "en": "Lark International (open.larksuite.com)",
        "zh": "Lark 国际 (open.larksuite.com)",
    },
    "setup_prompt_allowed_users": {
        "en": "Allowed user open_ids (comma-separated, leave blank for default security policy)",
        "zh": "允许对话的用户 open_id（逗号分隔，留空保持默认安全策略）",
    },
    "setup_allowlist_saved": {
        "en": "User allowlist recorded.",
        "zh": "已记录用户白名单。",
    },
    "setup_prompt_dm_policy": {
        "en": "How should DM requests be handled when no user allowlist is set?",
        "zh": "未配置用户白名单时如何处理私聊请求？",
    },
    "setup_dm_pairing": {
        "en": "Pairing approval only (recommended)",
        "zh": "仅配对审批（推荐）",
    },
    "setup_dm_deny": {
        "en": "Deny non-allowlisted users",
        "zh": "拒绝非白名单用户",
    },
    "setup_dm_allow_all": {
        "en": "Allow all DM users (development only)",
        "zh": "允许所有私聊用户（仅开发环境推荐）",
    },
    "setup_prompt_group_chats": {
        "en": "Allowed group chat_ids (comma-separated, optional)",
        "zh": "允许响应的群聊 chat_id（逗号分隔，可留空）",
    },
    "setup_home_channel_label": {
        "en": "Feishu Card 2.0 Cron / Notifications",
        "zh": "Feishu Card 2.0 Cron / 通知投递",
    },
    "setup_complete": {
        "en": "🪶 Feishu Card 2.0 setup complete! Configure card options with `hermes config set plugins.entries.feishu-card2.settings.streaming_enabled true` (or set `language` to `zh` for Chinese).",
        "zh": "🪶 Feishu Card 2.0 配置已完成！可通过 `hermes config set plugins.entries.feishu-card2.settings.streaming_enabled true` 调整卡片开关。",
    },
}

_APPROVAL_CHOICE_KEYS = {
    "once": "approval_choice_once",
    "session": "approval_choice_session",
    "always": "approval_choice_always",
    "deny": "approval_choice_deny",
}

HEARTBEAT_EXTRA_MARKERS: tuple[str, ...] = tuple(
    part for part in MESSAGES["heartbeat_min_markers"]["zh"].split("|") if part
)


def t(key: str, lang: Optional[str] = None, **kwargs: Any) -> str:
    """Return a localized user-facing string, defaulting to English."""
    resolved = normalize_language(lang)
    entry = MESSAGES.get(key)
    if not entry:
        return key
    template = entry.get(resolved) or entry.get(DEFAULT_LANGUAGE) or key
    if kwargs:
        return template.format(**kwargs)
    return template


def get_approval_choice_label(choice: str, lang: Optional[str] = None) -> str:
    """Return localized label for an approval action choice."""
    msg_key = _APPROVAL_CHOICE_KEYS.get(choice)
    if msg_key is None:
        return choice
    return t(msg_key, lang)
