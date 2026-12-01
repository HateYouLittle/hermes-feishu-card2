"""Interactive ``hermes gateway setup`` wizard for Feishu Card 2.0."""

from __future__ import annotations

from hermes_cli.cli_output import print_info, print_success, print_warning
from hermes_cli.gateway_setup_wizard import (
    offer_home_channel,
    print_setup_header,
    prompt_csv,
    save_env_values,
)
from hermes_cli.setup import prompt, prompt_choice

from .config import (
    ENV_ALLOW_ALL_USERS,
    ENV_ALLOWED_USERS,
    ENV_APP_ID,
    ENV_APP_SECRET,
    ENV_DOMAIN,
    ENV_GROUP_ALLOWED_CHATS,
    ENV_HOME_CHANNEL,
    normalize_domain,
)


def interactive_setup() -> None:
    """Configure Feishu / Lark Card 2.0 credentials and allowlists via Hermes CLI setup."""
    print_setup_header("Feishu / Lark Card 2.0 Setup")
    print_info("1. 在飞书开放平台创建企业自建应用，并开启机器人能力")
    print_info("2. 开启 WebSocket 长连接订阅：im.message.receive_v1 与 card.action.trigger")
    print_info("3. 权限建议：im:message、im:message:send_as_bot、cardkit:card:write、im:resource")

    app_id = prompt("Feishu App ID (cli_...)", password=False).strip()
    if not app_id:
        print_warning("已跳过：未填写 App ID。")
        return
    app_secret = prompt("Feishu App Secret", password=True).strip()
    if not app_secret:
        print_warning("已跳过：未填写 App Secret。")
        return

    domain_idx = prompt_choice(
        "请选择开放平台区域：",
        ["Feishu 国内 (open.feishu.cn)", "Lark 国际 (open.larksuite.com)"],
        0,
    )
    domain = normalize_domain("lark" if domain_idx == 1 else "feishu")

    env_updates: dict[str, str] = {
        ENV_APP_ID: app_id,
        ENV_APP_SECRET: app_secret,
        ENV_DOMAIN: domain,
    }

    allowed_users = prompt_csv("允许对话的用户 open_id（逗号分隔，留空保持默认安全策略）", "")
    if allowed_users:
        env_updates[ENV_ALLOWED_USERS] = allowed_users
        env_updates[ENV_ALLOW_ALL_USERS] = "false"
        print_success("已记录用户白名单。")
    else:
        allow_all_idx = prompt_choice(
            "未配置用户白名单时如何处理私聊请求？",
            ["仅配对审批（推荐）", "拒绝非白名单用户", "允许所有私聊用户（仅开发环境推荐）"],
            0,
        )
        env_updates[ENV_ALLOW_ALL_USERS] = "true" if allow_all_idx == 2 else "false"

    group_chats = prompt_csv("允许响应的群聊 chat_id（逗号分隔，可留空）", "")
    if group_chats:
        env_updates[ENV_GROUP_ALLOWED_CHATS] = group_chats

    save_env_values(**env_updates)
    offer_home_channel(ENV_HOME_CHANNEL, "", "Feishu Card 2.0 Cron / 通知投递")
    print_success(
        "🪶 Feishu Card 2.0 配置已完成！可通过 "
        "`hermes config set plugins.entries.feishu-card2.settings.streaming_enabled true` 调整卡片开关。"
    )
