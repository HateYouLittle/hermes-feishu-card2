"""English-first i18n message catalog and helpers for ``feishu-card2``."""

from __future__ import annotations

import logging
from typing import Any, Optional

from .config import DEFAULT_LANGUAGE, normalize_language

logger = logging.getLogger(__name__)
_WARNED_MISSING_KEYS: set[str] = set()

MESSAGES: dict[str, dict[str, str]] = {
    # Post-card completion push notification (opt-in)
    "completion_notify_done": {
        "en": "✅ Reply completed",
        "zh": "✅ 本轮回复结束",
    },
    "completion_notify_duration_suffix": {
        "en": " (took {duration})",
        "zh": "（用时 {duration}）",
    },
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
    "stream_cont_nav_hint": {
        "en": "↑ Continued from Part {prev_part}",
        "zh": "↑ 接第 {prev_part} 部分",
    },
    "stream_degraded_static": {
        "en": "Notice: switched to static card delivery due to Feishu streaming limits",
        "zh": "提示：因飞书流式更新受限，已自动降级为静态卡片发送",
    },
    "stream_degraded_simplified": {
        "en": "Notice: simplified formatting applied to stay within Feishu card limits",
        "zh": "提示：为满足飞书卡片限制，已自动简化排版格式",
    },
    "stream_degraded_panel_trimmed": {
        "en": "Panel condensed (size limit)",
        "zh": "过程面板已精简（体积上限）",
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
    "compact_bar_tools_settled": {
        "en": "⚪ {confirmed} confirmed, {settled} unconfirmed ({total} recorded)",
        "zh": "⚪ {confirmed} 个已确认，{settled} 个未确认回调（共记录 {total} 条）",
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
    "footer_stats_tools": {
        "en": "Tools #{count}",
        "zh": "工具 #{count}",
    },
    "subagent_badge_running": {
        "en": "🔄 {count} background",
        "zh": "🔄 {count} 个后台任务运行中",
    },
    "subagent_badge_done": {
        "en": "✓ background done",
        "zh": "✓ 后台任务已完成",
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
    "standalone_docx_exported_note": {
        "en": "Full report exceeded single-card size limit and was exported to a Feishu Docx.",
        "zh": "完整报告超出单张卡片体积限制，已自动导出为飞书云文档。",
    },
    "standalone_docx_open_button": {
        "en": "📄 Open Full Report",
        "zh": "📄 查看完整云文档",
    },
    # Doctor diagnostics
    "doctor_report_header": {
        "en": "Feishu Card 2.0 Doctor (domain={domain}, app_id={app_id})",
        "zh": "Feishu Card 2.0 自检报告（domain={domain}，app_id={app_id}）",
    },
    "doctor_hint_prefix": {
        "en": "Hint:",
        "zh": "建议：",
    },
    "doctor_verdict_ok": {
        "en": "Result: PASS",
        "zh": "结论：通过",
    },
    "doctor_verdict_fail": {
        "en": "Result: FAIL (see errors above)",
        "zh": "结论：存在错误，请按上方提示修复",
    },
    "doctor_deps_ok": {
        "en": "Runtime dependencies (lark-oapi, httpx) available",
        "zh": "运行依赖（lark-oapi、httpx）已就绪",
    },
    "doctor_deps_missing": {
        "en": "Missing required Python packages (lark-oapi or httpx)",
        "zh": "缺少必需的 Python 依赖（lark-oapi 或 httpx）",
    },
    "doctor_creds_ok": {
        "en": "Credentials configured ({app_id}, domain={domain})",
        "zh": "凭证已配置（{app_id}，区域={domain}）",
    },
    "doctor_creds_warn_prefix": {
        "en": "Credentials set ({app_id}, domain={domain}), but App ID does not start with 'cli_'",
        "zh": "凭证已配置（{app_id}，区域={domain}），但 App ID 未以 'cli_' 开头",
    },
    "doctor_creds_injected": {
        "en": "Using injected transport (domain={domain})",
        "zh": "使用注入的 Transport（区域={domain}）",
    },
    "doctor_creds_missing": {
        "en": "FEISHU_CARD2_APP_ID / FEISHU_CARD2_APP_SECRET not configured",
        "zh": "未配置 FEISHU_CARD2_APP_ID / FEISHU_CARD2_APP_SECRET",
    },
    "doctor_creds_missing_hint": {
        "en": "Run `hermes gateway setup` or set FEISHU_CARD2_APP_ID and FEISHU_CARD2_APP_SECRET.",
        "zh": "请运行 `hermes gateway setup` 或配置 FEISHU_CARD2_APP_ID 与 FEISHU_CARD2_APP_SECRET。",
    },
    "doctor_config_ok": {
        "en": "Access control and display settings look consistent",
        "zh": "访问控制与卡片显示配置正常",
    },
    "doctor_config_pairing_only": {
        "en": "No static allowlist or allow_all_users configured (pairing-only mode)",
        "zh": "未配置静态白名单或 allow_all_users（当前仅限配对模式）",
    },
    "doctor_config_pairing_hint": {
        "en": "Set FEISHU_CARD2_ALLOWED_USERS or FEISHU_CARD2_GROUP_ALLOWED_CHATS if you want static allowlisting.",
        "zh": "如需静态白名单，请设置 FEISHU_CARD2_ALLOWED_USERS 或 FEISHU_CARD2_GROUP_ALLOWED_CHATS。",
    },
    "doctor_budget_ok": {
        "en": "Card 2.0 limits active (max_bytes={max_bytes}, max_elements={max_elements}, max_tables={max_tables})",
        "zh": "Card 2.0 预算限制生效中（单卡上限 {max_bytes}B，元素上限 {max_elements}，表格上限 {max_tables}）",
    },
    "doctor_live_skipped": {
        "en": "Live API probes skipped (--offline)",
        "zh": "已跳过在线接口探测（--offline）",
    },
    "doctor_live_no_creds": {
        "en": "Live API probes skipped (credentials missing)",
        "zh": "凭证缺失，跳过在线接口探测",
    },
    "doctor_token_ok": {
        "en": "tenant_access_token acquired ({ttl})",
        "zh": "tenant_access_token 获取成功（{ttl}）",
    },
    "doctor_token_empty": {
        "en": "tenant_access_token endpoint returned an empty token",
        "zh": "tenant_access_token 接口返回空令牌",
    },
    "doctor_token_error": {
        "en": "Failed to obtain tenant_access_token: {error}",
        "zh": "获取 tenant_access_token 失败：{error}",
    },
    "doctor_token_error_hint": {
        "en": "Verify App ID, App Secret, domain region (feishu vs lark), and outbound HTTPS access.",
        "zh": "请核对 App ID、App Secret、区域（feishu / lark）及外网 HTTPS 连通性。",
    },
    "doctor_bot_ok": {
        "en": "Bot reachable: {app_name} ({open_id})",
        "zh": "机器人连通正常：{app_name}（{open_id}）",
    },
    "doctor_api_failed": {
        "en": "{endpoint} returned error {code}: {msg}",
        "zh": "{endpoint} 返回错误 {code}：{msg}",
    },
    "doctor_api_exception": {
        "en": "{endpoint} raised exception: {error}",
        "zh": "{endpoint} 调用异常：{error}",
    },
    "doctor_home_chat_ok": {
        "en": "Home channel readable: {name} ({chat_id}, mode={mode})",
        "zh": "默认通知群可读取：{name}（{chat_id}，模式={mode}）",
    },
    "doctor_hint_99991672": {
        "en": "Missing Feishu Open Platform scope (99991672). Enable the required scope and publish a new app version.",
        "zh": "缺少飞书开放平台权限（99991672），请在应用权限管理中开通后发布新版本。",
    },
    "doctor_hint_99991672_scopes": {
        "en": "Missing required scope(s): {scopes}. Enable them in Feishu Open Platform and publish a new app version.",
        "zh": "缺少必要权限：{scopes}。请在飞书开放平台开通对应权限并发布新版本。",
    },
    "doctor_hint_invalid_token": {
        "en": "App token rejected; double-check App ID / App Secret and ensure the app is enabled.",
        "zh": "应用令牌无效，请核对 App ID / App Secret 并确认应用已启用。",
    },
    "doctor_hint_not_in_chat": {
        "en": "Bot is not a member of the target chat or lacks access to it; add the bot to the group.",
        "zh": "机器人不在目标群内或无访问权限，请将机器人加入该群聊。",
    },
    "doctor_hint_200860": {
        "en": "Card JSON payload exceeded Feishu's 30 KB limit (200860).",
        "zh": "卡片 JSON 体积超过飞书 30 KB 上限（200860）。",
    },
    "doctor_hint_300309": {
        "en": "Card streaming_mode was closed server-side (300309).",
        "zh": "卡片流式模式已被飞书服务端关闭（300309）。",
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
        "zh": "(未知命令)",
    },
    "approval_command_placeholder": {
        "en": "(command)",
        "zh": "(命令)",
    },
    "approval_invalid_choice_toast": {
        "en": "Invalid approval action.",
        "zh": "无效的审批操作。",
    },
    "approval_multiline_notice": {
        "en": "⚠️ Multi-line command ({count} lines)",
        "zh": "⚠️ 多行命令（共 {count} 行）",
    },
    "approval_description_label": {
        "en": "**Description:**",
        "zh": "**说明：**",
    },
    # Notice wordings mirror core's gateway.exec_approval.* catalog; used to recognise and lift
    # core-authored notice lines out of ExecApprovalPrompt.text without private core imports.
    "approval_deadline_notice": {
        "en": "If you don't answer within {window} it will NOT run.",
        "zh": "如果你在 {window} 内未回应，它将不会运行。",
    },
    "approval_smart_deny_notice": {
        "en": "Smart DENY: owner override applies to this one operation only.",
        "zh": "智能拒绝：所有者覆盖仅对本次操作生效。",
    },
    "approval_truncated_deny_only_notice": {
        "en": (
            "Preview shortened ({total} characters) and the full command could not be shown here, "
            "so only Deny is offered. Review it in the CLI or Desktop app."
        ),
        "zh": (
            "预览已截断（{total} 个字符），且无法在此显示完整命令，"
            "因此只提供拒绝。请在 CLI 或桌面应用中查看。"
        ),
    },
    "approval_truncated_full_above_notice": {
        "en": "Preview shortened: the full command ({total} characters) is in the message above.",
        "zh": "预览已截断：完整命令（{total} 个字符）在上面的消息中。",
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
    "clarify_multi_toggle_hint": {
        "en": "*Tick one or more options below, optionally add a note, then submit.*",
        "zh": "*直接勾选下方选项（可多选），可填补充说明后提交。*",
    },
    "clarify_multi_truncated_note": {
        "en": "*Showing first {shown} of {total} options — add anything else in the note box.*",
        "zh": "*共 {total} 项，当前展示前 {shown} 项，其余可在补充说明中填写。*",
    },
    "clarify_single_truncated_note": {
        "en": "*Showing first {shown} of {total} options — type any other one below.*",
        "zh": "*共 {total} 项，当前展示前 {shown} 项，其余可在下方输入。*",
    },
    "clarify_custom_button": {
        "en": "Other (Custom Reply)",
        "zh": "其他（自定义回复）",
    },
    "clarify_single_custom_placeholder": {
        "en": "Type your custom reply…",
        "zh": "输入自定义回复…",
    },
    "clarify_send_custom_button": {
        "en": "Send Custom Reply",
        "zh": "发送自定义回复",
    },
    "clarify_custom_empty_toast": {
        "en": "Please enter a custom reply first.",
        "zh": "请先输入自定义回复内容",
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
    "clarify_empty_choice_toast": {
        "en": "Invalid choice payload.",
        "zh": "选项内容无效。",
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
    "model_picker_provider_placeholder": {
        "en": "Select provider",
        "zh": "切换模型提供商",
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
    "picker_invalid_selection_toast": {
        "en": "Invalid selection. Please pick an option from the card.",
        "zh": "无效选项，请从卡片中选择有效项。",
    },
    "picker_callback_failed_notice": {
        "en": "Failed to apply selection. Please try again.",
        "zh": "应用选择失败，请稍后重试。",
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
    "card_action_processing_toast": {
        "en": "Processing...",
        "zh": "正在处理…",
    },
    "card_action_unauthorized_toast": {
        "en": "You are not authorized to perform this action.",
        "zh": "您无权执行此操作。",
    },
    "card_action_stale_toast": {
        "en": "This card has expired. Send the bot a message, then try again.",
        "zh": "该卡片已过期，请先给机器人发一条消息，再重新操作。",
    },
    "card_action_unavailable_toast": {
        "en": "Gateway is not ready to process this action.",
        "zh": "网关尚未就绪，暂无法处理此操作。",
    },
    "card_content_truncated_notice": {
        "en": "... (truncated due to Feishu card size limit)",
        "zh": "…（因飞书卡片体积限制已截断）",
    },
    # Slash-command confirmation cards
    "slash_confirm_default_title": {
        "en": "⚠️ Confirm Command",
        "zh": "⚠️ 命令执行确认",
    },
    "slash_confirm_once": {
        "en": "Approve Once",
        "zh": "允许一次",
    },
    "slash_confirm_always": {
        "en": "Always Approve",
        "zh": "始终允许",
    },
    "slash_confirm_cancel": {
        "en": "Cancel",
        "zh": "取消",
    },
    "slash_confirm_resolved_title": {
        "en": "{icon} Confirmation: {decision}",
        "zh": "{icon} 确认结果：{decision}",
    },
    "slash_confirm_expired_notice": {
        "en": "This confirmation has expired or was already handled.",
        "zh": "该确认请求已过期或已被处理。",
    },
    "slash_confirm_expired_toast": {
        "en": "Confirmation already resolved or expired.",
        "zh": "该确认已处理或已过期",
    },
    "slash_confirm_result_toast": {
        "en": "Confirmed: {decision}",
        "zh": "已处理：{decision}",
    },
    "slash_confirm_unavailable_toast": {
        "en": "Slash confirmation handler is unavailable in this Hermes version.",
        "zh": "当前 Hermes 版本不支持交互式斜杠命令确认，请在聊天中直接回复。",
    },
    "slash_confirm_failed_notice": {
        "en": "Failed to execute confirmation. Please try again.",
        "zh": "执行确认失败，请稍后重试。",
    },
    # Browser vault 2FA/OTP code prompt cards
    "vault_code_card_title": {
        "en": "🔐 Verification Code Required",
        "zh": "🔐 需要输入验证码",
    },
    "vault_code_site_label": {
        "en": "**Site:** `{site}`",
        "zh": "**站点：** `{site}`",
    },
    "vault_code_site_unknown": {
        "en": "unknown",
        "zh": "未知站点",
    },
    "vault_code_hint_label": {
        "en": "**Prompt:** {hint}",
        "zh": "**提示：** {hint}",
    },
    "vault_code_security_note": {
        "en": "Only the requesting user may submit this code. The value is never echoed back to chat or logged.",
        "zh": "仅发起会话的本人可提交；验证码不会回显到聊天记录或写入日志。",
    },
    "vault_code_input_placeholder": {
        "en": "Enter verification code",
        "zh": "请输入验证码",
    },
    "vault_code_submit_button": {
        "en": "Submit Code",
        "zh": "提交验证码",
    },
    "vault_code_empty_toast": {
        "en": "Please enter a verification code first.",
        "zh": "请先输入验证码",
    },
    "vault_code_not_author_toast": {
        "en": "Only the user who triggered this sign-in can enter the code.",
        "zh": "仅发起本次登录的本人可以输入验证码",
    },
    "vault_code_submitted_title": {
        "en": "✅ Verification Code Submitted",
        "zh": "✅ 验证码已提交",
    },
    "vault_code_submitted_body": {
        "en": "Verification code for `{site}` was securely delivered (value hidden).",
        "zh": "`{site}` 的验证码已安全提交（内容已隐藏）。",
    },
    "vault_code_submitted_toast": {
        "en": "Code submitted securely.",
        "zh": "验证码已安全提交",
    },
    "vault_code_expired_body": {
        "en": "This verification code prompt has expired or was already completed.",
        "zh": "该验证码请求已过期或已完成。",
    },
    "vault_code_expired_toast": {
        "en": "Verification prompt already ended.",
        "zh": "验证码请求已结束",
    },
    # Gateway /update interactive prompt cards
    "update_prompt_card_title": {
        "en": "☤ Hermes Update Prompt",
        "zh": "☤ Hermes 更新确认",
    },
    "update_prompt_text_hint": {
        "en": "Reply `/approve` (yes) or `/deny` (no), or type your answer.",
        "zh": "回复 `/approve`（是）或 `/deny`（否），也可以直接输入答案。",
    },
    "update_prompt_default_hint": {
        "en": "\n\n*Default:* `{default}`",
        "zh": "\n\n*默认选项：* `{default}`",
    },
    "update_prompt_yes": {
        "en": "Yes",
        "zh": "是 (Yes)",
    },
    "update_prompt_no": {
        "en": "No",
        "zh": "否 (No)",
    },
    "update_prompt_answered_title": {
        "en": "☤ Update Prompt Answered: {answer}",
        "zh": "☤ 更新确认已回复：{answer}",
    },
    "update_prompt_answered_body": {
        "en": "**Response:** {answer}\n**Operator:** `{actor}`",
        "zh": "**回复：** {answer}\n**操作人：** `{actor}`",
    },
    "update_prompt_sent_toast": {
        "en": "Sent '{answer}' to updater.",
        "zh": "已向更新程序发送「{answer}」",
    },
    "update_prompt_stale_toast": {
        "en": "This update prompt is no longer active.",
        "zh": "该更新提示已失效或已被处理",
    },
    "update_prompt_write_error_toast": {
        "en": "Failed to deliver response to updater.",
        "zh": "写入更新响应失败，请稍后重试",
    },
    # Streaming stop button & live lifecycle hook notices
    "stream_stop_button": {
        "en": "■ Stop",
        "zh": "■ 停止",
    },
    "subagent_tools_one": {
        "en": "1 tool",
        "zh": "1 次工具",
    },
    "subagent_tools_many": {
        "en": "{count} tools",
        "zh": "{count} 次工具",
    },
    "stream_stop_triggered_toast": {
        "en": "Stopping generation...",
        "zh": "正在停止生成…",
    },
    "stream_stop_unavailable_toast": {
        "en": "Could not tell which task this card belongs to. Nothing was stopped.",
        "zh": "无法确定这张卡片对应的任务，未停止任何任务。",
    },
    "stream_stop_already_done_toast": {
        "en": "This reply has already finished.",
        "zh": "该回复已生成完毕",
    },
    "hook_compaction_notice": {
        "en": "🗜️ Context compacted",
        "zh": "🗜️ 上下文已自动压缩",
    },
    "hook_approval_waiting": {
        "en": "⏸️ Waiting for command approval...",
        "zh": "⏸️ 正在等待命令执行审批…",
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
        "en": "3. Recommended scopes: im:message, im:message:send_as_bot, im:message:readonly, im:message.p2p_msg:readonly, im:message.group_at_msg:readonly, im:message.reactions:write_only, im:chat:readonly, im:chat.members:read (optional, group sender names), cardkit:card:write, cardkit:card:read, im:resource.",
        "zh": "3. 权限建议：im:message、im:message:send_as_bot、im:message:readonly、im:message.p2p_msg:readonly、im:message.group_at_msg:readonly、im:message.reactions:write_only、im:chat:readonly、im:chat.members:read（可选，群发言人姓名）、cardkit:card:write、cardkit:card:read、im:resource",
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
    "setup_dm_allow_all": {
        "en": "Allow all DM users (development only)",
        "zh": "允许所有私聊用户（仅开发环境推荐）",
    },
    "setup_prompt_group_chats": {
        "en": "Allowed group chat_ids (comma-separated, optional; leave blank to keep existing)",
        "zh": "允许响应的群聊 chat_id（逗号分隔，可留空；留空保留原值）",
    },
    "setup_home_channel_label": {
        "en": "Feishu Card 2.0 Cron / Notifications",
        "zh": "Feishu Card 2.0 Cron / 通知投递",
    },
    "setup_invalid_app_id_warning": {
        "en": "Warning: Feishu/Lark App IDs normally start with 'cli_'. Double-check that you did not paste the App Secret.",
        "zh": "提示：飞书/Lark App ID 通常以 'cli_' 开头，请确认未误填 App Secret。",
    },
    "setup_home_channel_manual_hint": {
        "en": "Skipped automatic home channel setup (requires exactly one group chat_id). Set FEISHU_CARD2_HOME_CHANNEL manually if you need Cron deliveries.",
        "zh": "已跳过默认通知群自动配置（需仅填写一个群 chat_id）；如需 Cron 定时投递，请手动设置 FEISHU_CARD2_HOME_CHANNEL。",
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
        if len(_WARNED_MISSING_KEYS) < 256 and key not in _WARNED_MISSING_KEYS:
            _WARNED_MISSING_KEYS.add(key)
            logger.warning("[feishu_card2] Missing i18n key: %r", key)
        return key
    template = entry.get(resolved) or entry.get(DEFAULT_LANGUAGE) or key
    if kwargs:
        try:
            return template.format(**kwargs)
        except (KeyError, ValueError, IndexError):
            fallback = entry.get(DEFAULT_LANGUAGE) or template
            try:
                return fallback.format(**kwargs)
            except (KeyError, ValueError, IndexError):
                return template
    return template


def get_approval_choice_label(choice: str, lang: Optional[str] = None) -> str:
    """Return localized label for an approval action choice."""
    normalized = str(choice or "").strip().lower()
    msg_key = _APPROVAL_CHOICE_KEYS.get(normalized)
    if msg_key is None:
        return str(choice or "")
    return t(msg_key, lang)
