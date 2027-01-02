# hermes-feishu-card2

![Feishu Card 2.0 Banner](docs/media/banner.png)

> [!TIP]
> **Installed via `hermes plugins install feishu-card2`?** If this plugin makes your Feishu/Lark experience smoother, please take a second to drop a ⭐ **Star** on [**github.com/HateYouLittle/hermes-feishu-card2**](https://github.com/HateYouLittle/hermes-feishu-card2) — it helps more Hermes users discover it and keeps maintenance going! Questions, ideas, and bug reports are always welcome in [Issues](https://github.com/HateYouLittle/hermes-feishu-card2/issues).

Independent third-party **Feishu / Lark Card JSON 2.0 & CardKit v1 streaming gateway platform plugin** for [Hermes Agent](https://github.com/NousResearch/hermes-agent) (Manifest v2, plugin ID `feishu-card2`, registered platform `feishu_card2`).

This plugin uses only the public Hermes plugin APIs (`register_platform`, public `register_hook` events, `gateway.platforms._shared`, and `gateway.session_context`) with zero runtime overrides or patches to Hermes core.

## Demo & Screenshots

### CardKit v1 Typewriter Streaming & Collapsible Tool Timeline

![CardKit v1 Streaming Demo](docs/media/demo-streaming.gif)

| Collapsed Tool Panel & Paginated Markdown Table (`v0.2.4`) | Command Execution Approval (Card JSON 2.0) |
| --- | --- |
| ![Tool Timeline & Table](docs/media/01-tool-timeline.png) | ![Approval Card](docs/media/02-approval-card.png) |

| Approval Resolved -> Next Approval Flow | Interactive `/model` Picker & Confirmation (`zh`) |
| --- | --- |
| ![Approval Flow](docs/media/03-approval-flow.png) | ![Model Picker](docs/media/04-model-picker.png) ![Model Switched](docs/media/05-model-switched.png) |

| Native Multi-Select Clarify Checkers (`v0.2.4`) | Multi-Select Resolved In-Place (`v0.2.4`) |
| --- | --- |
| ![Multi-Select Clarify](docs/media/06-clarify-multi-select.png) | ![Clarify Resolved](docs/media/07-clarify-resolved.png) |

## Why `feishu-card2` vs. the bundled `feishu-platform`

- **CardKit v1 native typewriter streaming + 1-click Stop**: Uses `POST /open-apis/cardkit/v1/cards`, `PUT .../content`, and `PATCH .../settings` over a persistent keep-alive `httpx.AsyncClient` to stream Markdown segments smoothly, embeds a compact `■ Stop` button during generation (automatically removed on finish, opt-out via `show_stop_button: false`), and writes a non-empty `config.summary.content` on close.
- **On-demand collapsible thinking, tool & subagent timeline**: Creates the collapsible panel dynamically when reasoning deltas (`on_stream_delta`), tool calls (`on_tool_start` / `post_tool_call`), subagent tasks (`subagent_start` / `subagent_stop`), compaction (`post_compaction`), or approval wait hooks fire, isolated per turn via `gateway.session_context.get_session_env` and `surface`. Separates thinking & tools with `<hr>`, uses height-locked `fixed-window` / `compact` live updates to eliminate jitter, merges thinking-only turns into one card, preserves single-card continuity across command approvals, and auto-collapses once streaming finishes.
- **Card JSON 2.0 budget guard & Markdown-aware rollover**:
  - Enforces `config.width_mode: "fill"` (prevents `230099` caused by legacy `wide_screen_mode`).
  - Converts table #6+ to CJK-aligned code blocks to respect Feishu's 5-table card limit (`11310`).
  - Splits cards cleanly at Markdown boundaries (closing/reopening code fences) before exceeding 28 KB or 180 elements, with fallback to static Card 2.0 or plain text.
- **Full interactive Card 2.0 callbacks (`card.action.trigger`)**: Synchronous (<3 s) card updates for command approvals, sensitive slash-command confirmations (`/reload mcp`), author-only 2FA/OTP vault code forms (value hidden & never logged), gateway `/update` Yes/No prompts, Clarify single/multi-select and free-text forms, paginated interactive model pickers with `select_static` provider dropdowns, and custom button/form forwarding with `gateway.approval_actor` authorization checks.
- **Rich inbound & native outbound media**: Supports quote-reply context extraction, `merge_forward` expansion with attachments, standalone Card 2.0 backfill, native Opus voice bubbles (auto-transcoded via `ffmpeg` when available), native MP4 video bubbles with cover frames, and pre-upload Feishu size guards (10 MB image / 30 MB file).

## Quick Install & Setup

```bash
# Install from the official Hermes Plugin Catalog
hermes plugins install feishu-card2

# Or install directly from GitHub
hermes plugins install HateYouLittle/hermes-feishu-card2

# Configure FEISHU_CARD2_* credentials interactively
hermes gateway setup

# Enable Hermes's global streaming switch (defaults to false; required for typewriter streaming)
hermes config set streaming.enabled true
```

> Note: Disable the built-in `feishu` platform if you run `feishu_card2` with the same Feishu/Lark bot credentials to avoid duplicate WebSocket listeners.

### Feishu / Lark Open Platform Prerequisites

1. Create a custom app in the [Feishu Open Platform](https://open.feishu.cn/) (or [Lark](https://open.larksuite.com/)) and enable the **Bot** capability.
2. Enable the recommended app scopes (see [Security & Behavior Disclosure](#security--behavior-disclosure) for exact read/write API usage):
   - `im:message`, `im:message:send_as_bot`, `im:message:readonly`, `im:message.group_at_msg:readonly`, `im:message.p2p_msg:readonly`
   - `im:message.reactions:write_only` (optional; enables `Typing` / `CrossMark` processing-status reactions)
   - `im:resource` (inbound/outbound images, files, audio, and video)
   - `im:chat:readonly` (chat metadata & `chat_mode` resolution)
   - `im:chat.members:read` (optional): for **authorized senders in group chats only** (never DMs, never before mention/allowlist gating), call `GET /open-apis/im/v1/chats/:chat_id/members` at most once per chat per `user_names_ttl_seconds` (single-flight, with per-chat failure cooldown) to resolve human display names for shared-session `[sender]` labels. Names (and known group membership) also feed a strictly **chat-scoped** `@name` → `open_id` resolver (DMs and unknown chats resolve to empty; never falls back across chats). Missing scope fails open with `unknown:<id>` labels. Never calls the contact API. Display names are presentation-only; authorization always keys on `open_id`.
   - `cardkit:card:write`, `cardkit:card:read` (required for CardKit v1 streaming cards)
   - `docx:document` (optional; only used when `docx_overflow_enabled: true` is explicitly enabled to export overflowing standalone/Cron reports to a Feishu Docx; missing scope falls back cleanly to multi-card splitting)
3. Under **Events & Callbacks**, choose **Receive events via persistent WebSocket connection**:
   - Event subscription: `im.message.receive_v1`
   - Callback subscription: `card.action.trigger`
4. Publish an app version so the scopes and subscriptions take effect.

### Core Plugin Settings

| Setting | Default | Description |
| --- | --- | --- |
| `streaming_enabled` | `true` | Enable CardKit v1 typewriter streaming (when `false`, sends static Card 2.0 cards) |
| `show_stop_button` | `true` | Embed a compact `■ Stop` button on active streaming cards (automatically removed on finish) |
| `show_thinking` | `true` | Show collapsible reasoning panel when reasoning deltas arrive |
| `show_tool_timeline` | `true` | Show tool execution progress inside the collapsible panel (tool events are still recorded for footer tool counts when this is `false` and `footer_stats` is enabled) |
| `throttle_ms` | `200` | Minimum interval in ms between streaming body flushes (`50`–`2000`) |
| `require_mention_in_group` | `true` | Require `@bot` mention to trigger replies in group chats |
| `mention_free_chat_ids` | `""` | Comma-separated group chat IDs exempt from `require_mention_in_group` (they reply without @mention even when it is true) |
| `language` | `en` | User-facing UI language (`en` or `zh`) |
| `tool_preview_chars` | `80` | Max characters per tool preview line (`0` = no per-line limit) |
| `tool_preview_max_params` | `2` | Fallback args shown when no primary key matches (`0` = show all) |
| `tool_timeline_max_entries` | `0` | Max recent tool calls kept in finalized panel (`0` = all within budget; `fixed-window` live preview uses `3` or `min(value, 5)`) |
| `thinking_max_chars` | `0` | Max characters of reasoning kept in finalized panel (`0` = no char cap) |
| `panel_streaming_mode` | `fixed-window` | Live panel anti-jitter mode (`fixed-window` or `compact`) |
| `panel_throttle_ms` | `500` | Minimum interval in ms between live panel / compact status bar updates (`100`–`5000`) |
| `thinking_preview_lines` | `2` | Maximum lines clamped for live reasoning preview in `fixed-window` mode (`1`–`6`) |
| `processing_reactions` | `true` | React `Typing` while processing and `CrossMark` on failure |
| `footer_stats` | `true` | Append grey one-line elapsed time & tool count footer to finished reply cards (also shows a live 🔄 background-subagent badge that updates in place and turns into ✓ when they finish) |
| `footer_capture_unflagged` | `true` | Capture unflagged Hermes runtime footer sends into the just-finalized card footer |
| `completion_notify` | `false` | After card finalization, send a separate completion text reply (mentions requester and may include elapsed time; triggers Feishu push notification; non-blocking) |
| `completion_notify_min_seconds` | `0` | Only send `completion_notify` when turn duration reaches this many seconds (`0` = all turns) |
| `panels_position` | `"top"` | Position of the reasoning/tool execution panel relative to reply body: `"top"` (above body), `"bottom"` (below body, above footer stats) or `"off"` (hide panel; tool events are still recorded for footer stats and status notices fall back to normal messages) |
| `panel_width` | `"full"` | Collapsible panel width: `"full"` spans the card; `"auto"` wraps the panel in an auto-width column so the collapsed bar hugs its title |
| `card_width_mode` | `"fill"` | Card 2.0 `width_mode` for reply cards (streaming and static): `"fill"` (chat width), `"default"` (600px), `"compact"` (400px) |
| `inline_tool_chips` | `false` | Render compact tool-call chips inline in the reply body while tools run (independent of panels; also opens the reply card on the first tool event instead of waiting for prose) |
| `resolve_user_names` | `true` | Attach the authorized sender's display name to inbound group sessions so shared sessions label each message with who spoke (static map → mentions → cached group roster; unknown/bot senders get `unknown:<id>` labels) |
| `user_names` | `{}` | Optional explicit `open_id` → display-name map (dict, JSON object string, or `"ou_a=Alice,ou_b=Bob"`); overrides lookups with zero API calls. Display names are cosmetic only — identity & authorization always use `open_id` |
| `user_names_ttl_seconds` | `3600` | Cache TTL for resolved sender names and per-chat member rosters (`60`–`86400`) |

## Configuration: `language` Setting (English-First)

User-facing cards, approval buttons, picker navigation, callback toasts, and `hermes gateway setup` prompts default to **English (`en`)**.

To switch all user-facing copy to Simplified Chinese (`zh`), set:

```bash
hermes config set plugins.entries.feishu-card2.settings.language zh
```

Supported values:
- `en` (default; locales such as `en-US` normalize to `en`)
- `zh` (locales such as `zh-CN` / `zh_CN` normalize to `zh`; unrecognized values fall back to `en`)

## Configuration: Thinking & Tool Panel

Customize how much thinking text and tool execution detail are displayed inside the collapsible panel (values apply immediately on new turns without restarting):

| Setting | Default | Description |
| --- | --- | --- |
| `tool_preview_chars` | `80` | Max characters per tool preview line (`0` = no per-line limit) |
| `tool_preview_max_params` | `2` | Fallback args shown when no primary key matches (`0` = show all) |
| `tool_timeline_max_entries` | `0` | Max recent tool calls kept in the **finalized** panel; older calls fold into one top summary line (`0` = all within budget; `fixed-window` live preview shows `3` or `min(value, 5)` slots) |
| `thinking_max_chars` | `0` | Max characters of reasoning kept in the **finalized** panel (`0` = no char cap; also caps live preview when smaller) |
| `panel_streaming_mode` | `fixed-window` | Live panel anti-jitter mode: `fixed-window` (height-locked preview inside collapsible panel) or `compact` (1-line live status bar expanded on finish) |
| `panel_throttle_ms` | `500` | Minimum interval in ms between live updates to the thinking/tool panel or compact bar (`100`–`5000`) |
| `thinking_preview_lines` | `2` | Maximum lines clamped for live reasoning preview inside the `fixed-window` panel (`1`–`6`) |

```bash
hermes config set plugins.entries.feishu-card2.settings.tool_preview_chars 80
hermes config set plugins.entries.feishu-card2.settings.tool_preview_max_params 2
hermes config set plugins.entries.feishu-card2.settings.tool_timeline_max_entries 0
hermes config set plugins.entries.feishu-card2.settings.thinking_max_chars 0
hermes config set plugins.entries.feishu-card2.settings.panel_streaming_mode fixed-window   # or "compact"
hermes config set plugins.entries.feishu-card2.settings.panel_throttle_ms 500
hermes config set plugins.entries.feishu-card2.settings.thinking_preview_lines 2
```

> Notes:
> - **Anti-jitter live modes**: `fixed-window` (default) locks height via single-line tool `div`s and a `plain_text` reasoning `div` (`lines=N`) updated atomically with `batch_update`, then swaps in the full Markdown collapsed panel after `streaming_mode=false`; `compact` streams via a 1-line status bar and expands atomically into the collapsed full panel once finished.
> - A combined **12 KB UTF-8 panel budget** always guards against Feishu's 30 KB card limit: when exceeded, oldest tool entries fold into a single top summary line (`… N earlier calls hidden`), and a single oversized entry is clipped last.
> - To stream model reasoning deltas into the thinking panel, also enable:
>   `hermes config set plugins.stream_reasoning_deltas true`

## Configuration: Processing Status Reactions

The bot reacts to your inbound message while it is being processed — on by default, the same acknowledgement the built-in `feishu` adapter gives; set `false` to opt out:

| Setting | Default | Description |
| --- | --- | --- |
| `processing_reactions` | `true` | React `Typing` to the inbound message while Hermes works on it, remove it on completion, and react `CrossMark` on failure (`SUCCESS`/`CANCELLED` leave the message unreacted) |

```bash
hermes config set plugins.entries.feishu-card2.settings.processing_reactions false
```

## Runtime footer (`/footer`)

When the Hermes gateway runtime footer is enabled (`display.runtime_footer` / `/footer on`), this plugin renders it in the card's grey `footer_note` slot instead of appending it as body text:

- **Non-streamed replies**: the footer travels inside the reply (`FooteredReply`) and is rendered as the grey footer note of the last card — never as trailing body text.
- **Streamed replies**: the gateway sends the footer as a separate trailing message. Once Hermes passes the `_runtime_footer` metadata flag on that send, it is attached to the streaming card's footer note (no extra message). Hermes cores without the flag send the footer as a plain message; card2 then recognizes the footer line by its shape (`glm-5.4 · 23% · 1m11s` — a model name plus 1–5 known segments joined by ` · `, single line, ≤ 120 chars) and captures it into the footer note of the card that just finalized — within 15 s, at most once per card. Any other text is untouched, and a failed capture falls back to a normal send.

No plugin setting is required — with the gateway footer off, behaviour is byte-for-byte unchanged. To disable only the unflagged-footer capture:

```bash
hermes config set plugins.entries.feishu-card2.settings.footer_capture_unflagged false
```

### Footer stats (default on)

Independent of the gateway footer, every finished reply card gets a grey one-line stats note in the same `footer_note` slot: elapsed time (`2m43s`) and tool count (`Tools #2`), HFC-style. When the gateway runtime footer is also present the two merge into a single line (`{gateway line} · Tools #N`) — the gateway `latency` field already covers elapsed time, so no second duration is added. Sub-second replies with no tool calls render no stats line at all. Set `footer_stats: false` to opt out:

```bash
hermes config set plugins.entries.feishu-card2.settings.footer_stats false
```

## Security & Behavior Disclosure

- **External network connections**: Establishes a per-instance isolated background WebSocket long connection (`lark-oapi`, without process-wide SDK module rebinding) and persistent HTTPS REST connections (`httpx.AsyncClient`) to `open.feishu.cn` (or `open.larksuite.com`, or a user-configured HTTPS domain) for bot probing, CardKit v1 streaming, IM messaging, interactive callbacks, and inbound/outbound media transfers.
- **Read & write scope usage**:
  - `im:message:readonly`, `im:message.p2p_msg:readonly`, `im:message.group_at_msg:readonly`: receive inbound DM and `@mention` group messages over WebSocket; for **allowlisted/authorized senders only**, call `GET /open-apis/im/v1/messages/:message_id` to resolve quoted parent message context (`reply_to_text`), expand `merge_forward` transcripts, and backfill standalone Card 2.0 degradation stubs. Unauthorized senders never trigger outbound REST reads.
  - `im:resource`: for authorized senders only, download inbound images, files, audio, and video attachments (`GET /open-apis/im/v1/messages/:message_id/resources/:file_key`) into Hermes's media cache; upload outbound images/files/audio/video.
  - `im:chat:readonly`: call `GET /open-apis/im/v1/chats/:chat_id` solely to read chat display name and `chat_mode` (`p2p` vs `group` vs `topic`) for access-control and thread routing; never lists or scans unrelated chat histories.
  - `cardkit:card:read`, `cardkit:card:write`: create and stream updates to CardKit v1 cards created by this bot.
  - `im:message`, `im:message:send_as_bot`, `im:message.reactions:write_only` (optional): send/reply/patch/recall bot replies and optionally toggle `Typing` / `CrossMark` processing reactions on inbound messages.
  - `docx:document` (optional, opt-in): only invoked when `docx_overflow_enabled: true` and a standalone/Cron report exceeds one card, calling `POST /open-apis/docx/v1/documents` and appending Markdown blocks so a single summary card with a document link can be sent; any permission error falls back to standard multi-card splitting.
- **Credentials & access control**: Reads `FEISHU_CARD2_APP_ID`, `FEISHU_CARD2_APP_SECRET`, and optional `FEISHU_CARD2_*` settings exclusively via Hermes's profile-scoped config/secret helpers (`extra_or_secret`), never directly from `.env` files or other tools' credential stores.
- **File, local media tools & interactive state**: Downloads inbound media into Hermes's temp/media cache directory; uploads explicit `MEDIA:/absolute/path/to/file` attachments referenced in agent replies (with 10 MB image / 30 MB file pre-upload checks); fetches outbound image URLs through Hermes's SSRF-checked HTTP client (`platform_http_client`) with streaming byte limits; invokes local `ffmpeg` / `ffprobe` via `subprocess.run` (when installed on `PATH`, without shell interpolation) solely to transcode non-Opus voice clips, probe audio/video duration, and extract MP4 cover frames; handles author-only 2FA/OTP `vault_code` forms strictly in memory (password-masked input, never logged or echoed); and writes `"y"`/`"n"` atomically to `HERMES_HOME/.update_response` (validated against `HERMES_HOME/.update_pending.json` and `update_prompt_refusal`) when an authorized user answers a gateway `/update` prompt card.
- **Telemetry & updates**: Zero telemetry or usage reporting; no self-updating code; no runtime monkey-patching of Hermes core or `lark-oapi` module globals.

## Development, Testing & Smoke Validation

```bash
# Static plugin validation and runtime registration check
hermes plugins validate .
hermes plugins doctor . --ci

# Offline unit tests
hermes --run-module unittest discover -s tests -p "test_*.py" -v

# Offline Card 2.0 schema / budget / rollover self-check (works in any Python >=3.11 without Hermes or credentials)
python3 scripts/feishu_smoke.py --dry-run

# Live Feishu test-group end-to-end smoke test (run inside the Hermes Python environment)
FEISHU_E2E_APP_ID=cli_xxx \
FEISHU_E2E_APP_SECRET=xxx \
FEISHU_E2E_CHAT_ID=oc_xxx \
  python3 scripts/feishu_smoke.py --scenario all
```

## Common Feishu Error Codes & Troubleshooting

| Error Code | Cause | Built-in Handling / Guidance |
| --- | --- | --- |
| `230099` | Legacy Card 1.0 `wide_screen_mode` present in a Schema 2.0 card | `card_budget.sanitize_card_schema2` strips it and enforces `width_mode: "fill"` |
| `11310` | More than 5 Markdown tables in a single card | Keeps the first 5 tables and converts table #6+ into CJK-aligned code blocks |
| `200860` | Card payload exceeds Feishu's 30 KB hard limit | Triggers Markdown-aware rollover splitting at the 28 KB soft limit (`ROLLOVER`) |
| `200850` | CardKit streaming mode auto-closed after timeout | Attempts `PATCH /settings` reopen once, then falls back to in-place `PATCH` or seals & rolls over to a continuation card |
| `200810` | Card temporarily busy handling an interactive callback | Backs off and retries once (0.3s), then degrades to static Card 2.0 or plain text |
| `300309` | Streaming mode closed server-side (or never enabled) | Attempts reopen or switches to in-place `PATCH` updates, falling back to static Card 2.0 on unrecoverable errors |
| `300317` | Out-of-order or duplicate CardKit `sequence` | Per-card `asyncio.Lock` serializes writes and auto-advances `sequence` on retry |
| `99992402` | Empty `summary.content` or invalid field when closing streaming | `build_settings_payload` always injects a non-empty `config.summary.content` |
| `9499` | Missing `sequence` in `DELETE .../elements/:id` JSON body | `card_stream._delete_element_safe` always sends `sequence` in the JSON body |
| `99992354` | Invalid `reply_to` message ID anchor | Skips reply anchor when `open_message_id` is empty and falls back to `send_message` |

---

## 中文文档

> [!TIP]
> **通过 `hermes plugins install feishu-card2` 安装的朋友**：如果这个插件让你的飞书 / Lark 体验更顺手，欢迎顺手去 [**GitHub 仓库（HateYouLittle/hermes-feishu-card2）**](https://github.com/HateYouLittle/hermes-feishu-card2) 点一颗 ⭐ **Star** 支持一下！遇到问题或有新想法也欢迎直接提 [Issue](https://github.com/HateYouLittle/hermes-feishu-card2/issues)。

[Hermes Agent](https://github.com/NousResearch/hermes-agent) 的独立第三方 **飞书 / Lark Card JSON 2.0 & CardKit v1 流式渠道插件**（Manifest v2，插件 ID `feishu-card2`，注册平台名 `feishu_card2`）。

本插件完全遵循 Hermes 公开插件 API（`plugin_api.json` 白名单），无需修改 Hermes 核心源码即可安装启用。

---

## 核心特性

- **CardKit v1 原生流式打字机卡片 + 一键停止**：基于 `POST /open-apis/cardkit/v1/cards` + `PUT .../content` + `PATCH .../settings`，流式期间在底部内嵌轻量 `■ 停止` 按钮（定稿自动移除，可配 `show_stop_button: false` 关闭），关闭流式时保证写入 `summary.content`（防 `99992402`）。
- **按需思考、工具与子 Agent 折叠面板**：仅当实际收到 `on_stream_delta(kind="reasoning")`、`on_tool_start` / `post_tool_call`、`subagent_start` / `subagent_stop`、`post_compaction` 或审批等待 Hook 时动态展示进度，并通过 `gateway.session_context.get_session_env` + `surface` 严格隔离跨平台串台。支持定高 `fixed-window` / 单行 `compact` 双模式防抖、纯思考合并单卡、命令审批不断卡与定稿自动折叠。
- **Card JSON 2.0 预算保护与自动拆卡**：
  - 统一使用 `config.width_mode: "fill"`（杜绝 `wide_screen_mode` 引发 `230099`）。
  - 表格数超过 5 张自动降级第 6 张及以后为支持中文显示宽度对齐的代码块（防 `11310`）。
  - 单卡超 **28 KB** 或 **180 元素** 时按 Markdown 边界拆卡（自动闭合/重开代码块 fence 并更新 `segment_start_offset`），不可恢复时三级降级到静态 Card 2.0 或纯文本。
- **全套交互卡片（3 秒内同步替换）**：
  - 高危命令审批（`允许一次` / `本会话允许` / `始终允许` / `拒绝`）。
  - 敏感斜杠命令确认（如 `/reload mcp`：`允许一次` / `始终允许` / `取消`）。
  - 浏览器 2FA/OTP 验证码安全输入表单（仅发起本人可填，密码掩码提交，绝不回显或写日志）。
  - 网关 `/update` 是/否交互确认卡片。
  - Clarify 单选、自定义文本追问与多选表单（顶层 `form`），以及支持 `select_static` Provider 下拉切换的分页模型/选项选择器。
  - 自定义 Card 2.0 按钮与 `form_value` 表单转发（去前导 `/` 防命令注入，保留话题锚点）。
- **多模态与 Cron 独立投递**：支持引用回复上下文自动提取、`merge_forward` 展开与独立 Card 2.0 回填、自动 Opus 转码原生语音气泡与带封面 MP4 原生视频消息、发件前大小防呆（图片 10 MB / 文件 30 MB）、以及 `standalone_send` Cron Card 2.0 卡片投递。

---

## 模块结构

- [`plugin.yaml`](plugin.yaml) / [`pyproject.toml`](pyproject.toml)：Manifest v2 声明与依赖上限声明（`lark-oapi>=1.6.8,<2`、`httpx>=0.27,<1`、`requests>=2.28,<3`、`websockets>=11,<17`）
- [`__init__.py`](__init__.py)：轻量 `register(ctx)` 入口（无顶层 SDK 重导入）
- [`config.py`](config.py)：接入凭据（`extra_or_secret`）与 `config_schema` 展示开关分离解析
- [`transport.py`](transport.py)：`lark-oapi` 异步 REST 封装、`/open-apis/bot/v3/info` 探针与后台线程 WebSocket 长连接
- [`adapter.py`](adapter.py)：`FeishuCard2Adapter`（收发、群 `@mention` 过滤、话题锚定、原生流式、交互卡片与媒体方法）
- [`card_budget.py`](card_budget.py)：Schema 2.0 校验、代码块清洗、5 表格上限降级、28 KB / 180 元素预算与 Markdown-aware 拆卡
- [`card_builder.py`](card_builder.py)：流式卡、思考工具折叠块、静态/Cron 卡、审批/Clarify/模型选择器模板
- [`card_stream.py`](card_stream.py)：单卡 `asyncio.Lock`、单调 `sequence`、10 QPS 令牌桶、分段游标拆卡与错误码自愈
- [`turn_registry.py`](turn_registry.py)：基于 `get_session_env` 与 `surface` 的 Hook ↔ 流式会话隔离关联表
- [`card_actions.py`](card_actions.py)：`card.action.trigger` 3 秒同步响应与 `gateway.approval_actor` 越权拦截
- [`i18n.py`](i18n.py)：英文优先（`en` / `zh`）双语文案目录与本地化辅助
- [`merge_forward.py`](merge_forward.py)：`merge_forward` 递归展开、独立 Card 2.0 占位回填与富文本资源提取
- [`media.py`](media.py)：入站/出站媒体上传下载
- [`standalone.py`](standalone.py)：Cron / `hermes send` 独立 Card 2.0 投递器
- [`setup_wizard.py`](setup_wizard.py)：`hermes gateway setup` 交互式配置向导
- [`scripts/feishu_smoke.py`](scripts/feishu_smoke.py)：离线 Schema 检验（`--dry-run`）与真实群聊冒烟脚本

---

## 飞书开放平台准备

1. 在[飞书开放平台](https://open.feishu.cn/)（或 [Lark](https://open.larksuite.com/)）创建企业自建应用，启用**机器人**能力。
2. 建议开通应用权限及读写范围说明：
   - **只读权限（Read Scopes）**：
     - `im:message:readonly`、`im:message.p2p_msg:readonly`、`im:message.group_at_msg:readonly`：接收单聊与群 `@机器人` 消息；**仅对通过白名单鉴权的发送者**调用 `GET /open-apis/im/v1/messages/:message_id` 拉取引用回复原文、展开 `merge_forward` 合并转发记录与回填独立 Card 2.0 存根（未鉴权用户不触发任何外发 REST 读取）。
     - `im:chat:readonly`：仅调用 `GET /open-apis/im/v1/chats/:chat_id` 获取群名称与 `chat_mode`（区分单聊/群聊/话题群），绝不拉取无关群历史。
     - `im:chat.members:read`（可选）：**仅对通过门禁与白名单鉴权的群聊发送者**（单聊不调用、门禁前不调用），按 `user_names_ttl_seconds` 缓存拉取 `GET /open-apis/im/v1/chats/:chat_id/members`（单飞防惊群；失败按冷却重试；>300 人群按 ≤300s TTL 刷新；首条消息若拉取超时将以 `unknown:<id>` 诚实标注，后续消息命中缓存），用于共享会话 `[发送者]` 标签；姓名与已知群成员归属同时仅按**群作用域**用于 `@名字` → `open_id` 解析（单聊与未知群返回空，不跨群回退）。未开通时降级为 `unknown:<id>`（记 WARNING 日志）。不调用通讯录接口。显示名仅用于展示，身份与鉴权一律以 `open_id` 为准。
     - `cardkit:card:read`：配合 CardKit v1 流式卡片状态读取与校验。
   - **写入与媒体权限（Write / Media Scopes）**：
     - `im:message`、`im:message:send_as_bot`：发送、回复、更新与撤回机器人消息。
     - `im:message.reactions:write_only`（可选）：处理中 `Typing` / 失败 `CrossMark` 状态表情回复。
     - `im:resource`：对已鉴权发送者下载入站图片/文件/音频/视频到本地缓存，以及上传出站媒体。
     - `cardkit:card:write`：创建并流式刷新本机器人发出的 CardKit v1 卡片。
     - `docx:document`（可选，默认关闭）：仅在显式开启 `docx_overflow_enabled: true` 且定时/独立长报告超出单卡预算时调用 `POST /open-apis/docx/v1/documents` 导出为飞书云文档并发送摘要卡片与直达按钮；未开通权限时自动回退为多卡拆分。
3. 在「事件与回调」中选择 **使用长连接接收事件（WebSocket）**：
   - 订阅事件：`im.message.receive_v1`
   - 订阅回调：`card.action.trigger`
4. 发布应用版本使权限与事件订阅生效。

---

## 安装与配置

### 1. 运行交互配置向导

```bash
hermes gateway setup
```

选择 **Feishu Card 2.0 (`feishu_card2`)** 后依次输入：
- `FEISHU_CARD2_APP_ID` / `FEISHU_CARD2_APP_SECRET`
- `FEISHU_CARD2_DOMAIN`（`feishu` 或 `lark`）
- `FEISHU_CARD2_ALLOWED_USERS` / `FEISHU_CARD2_ALLOW_ALL_USERS` / `FEISHU_CARD2_GROUP_ALLOWED_CHATS`
  - `FEISHU_CARD2_ALLOW_ALL_USERS` 只放开私聊（仅认 `true`/`1`/`yes`）；群聊/话题群仍须通过 `FEISHU_CARD2_GROUP_ALLOWED_CHATS`、`FEISHU_CARD2_ALLOWED_USERS`、配对或网关权限校验，否则丢弃
- `FEISHU_CARD2_HOME_CHANNEL`（用于 `hermes cron run` 与 `hermes send --deliver feishu_card2`）

### 2. 开启全局流式开关并调整插件卡片开关（`config_schema`）

```bash
# Hermes 全局流式总开关默认为 false，必须开启才能看到 CardKit 流式打字机效果
hermes config set streaming.enabled true
```

```bash
hermes config set plugins.entries.feishu-card2.settings.streaming_enabled true
hermes config set plugins.entries.feishu-card2.settings.show_stop_button true       # 流式生成卡片底部显示「■ 停止」按钮（默认开启，定稿自动移除，false 关闭）
hermes config set plugins.entries.feishu-card2.settings.show_thinking true
hermes config set plugins.entries.feishu-card2.settings.show_tool_timeline true
hermes config set plugins.entries.feishu-card2.settings.throttle_ms 200
hermes config set plugins.entries.feishu-card2.settings.require_mention_in_group true
hermes config set plugins.entries.feishu-card2.settings.mention_free_chat_ids ""   # 群聊免 @ 豁免列表（逗号分隔 chat_id 或 YAML 列表；在 require_mention_in_group 为 true 时，命中的群无需 @ 即可自动回复）
hermes config set plugins.entries.feishu-card2.settings.processing_reactions false  # 处理状态表情回复（默认开启，与内置 feishu 通道一致；设 false 关闭。处理中回复 Typing，失败时换为 CrossMark）
hermes config set plugins.entries.feishu-card2.settings.language zh   # 可选："en"（默认）或 "zh"（简体中文）
hermes config set plugins.entries.feishu-card2.settings.tool_preview_chars 80       # 每条工具预览最大字符数（0 = 不限）
hermes config set plugins.entries.feishu-card2.settings.tool_preview_max_params 2   # 无主参数时最多展示几个参数（0 = 全部）
hermes config set plugins.entries.feishu-card2.settings.tool_timeline_max_entries 0 # 定稿折叠面板最多保留最新几次工具调用（0 = 全量归档受 12 KB 预算兜底；fixed-window 流式期默认 3 槽或 min(值, 5)）
hermes config set plugins.entries.feishu-card2.settings.thinking_max_chars 0        # 定稿折叠面板思考保留最大字符数（0 = 全量归档受 12 KB 预算兜底；小于实时预览预算时同步收窄）
hermes config set plugins.entries.feishu-card2.settings.panel_streaming_mode fixed-window # 流式面板防跳动模式："fixed-window"（默认，定高预览窗）或 "compact"（单行状态条，完成后展开面板）
hermes config set plugins.entries.feishu-card2.settings.panel_throttle_ms 500       # 流式思考/工具面板或状态条更新最小节流间隔（毫秒，100–5000）
hermes config set plugins.entries.feishu-card2.settings.thinking_preview_lines 2    # fixed-window 模式下思考预览最大锁死行数（1–6）
hermes config set plugins.entries.feishu-card2.settings.footer_stats true           # 回复卡片底部灰色一行统计（耗时 · 工具数，默认开启；与 Hermes runtime footer 同行合并展示，false 关闭）
hermes config set plugins.entries.feishu-card2.settings.footer_capture_unflagged true # 捕获未打标的 runtime footer（旧版 Hermes 核心会把 footer 作为单独消息发送，card2 将其并入刚定稿卡片的灰色页脚，默认开启；false 关闭）
hermes config set plugins.entries.feishu-card2.settings.completion_notify false       # 卡片完成后额外异步发送一条带 @ 的完成提醒消息（触发飞书推送，默认关闭；不影响卡片收尾）
hermes config set plugins.entries.feishu-card2.settings.completion_notify_min_seconds 0 # 完成提醒最短用时门槛（秒，0 = 每轮都发；例如设 30 则仅耗时 >= 30 秒的轮次提醒）
hermes config set plugins.entries.feishu-card2.settings.panels_position top                  # 思考/工具面板位置（top = 正文上方，bottom = 正文下方、底部统计上方，off = 隐藏面板但保留底部统计；仅对新轮次生效，热读取无需重启）
hermes config set plugins.entries.feishu-card2.settings.panel_width full                     # 思考/工具面板宽度（full = 通栏，auto = 贴合标题宽度）
hermes config set plugins.entries.feishu-card2.settings.card_width_mode fill                 # 回复卡片宽度（fill = 撑满，default = 600px，compact = 400px）
hermes config set plugins.entries.feishu-card2.settings.inline_tool_chips false              # 正文内联工具调用胶囊（首工具事件即开卡）
hermes config set plugins.entries.feishu-card2.settings.resolve_user_names true  # 群聊共享会话标注发送者显示名（映射/提及/群成员缓存，不调通讯录）
hermes config set plugins.entries.feishu-card2.settings.user_names_ttl_seconds 3600
```

> 说明：
> - **防跳动双模式**：`fixed-window`（默认）在流式期使用定高 `div` 预览与单行工具槽位并通过 `batch_update` 原子刷新，`compact` 则以单行状态条播报；两者均在关流（`streaming_mode=false`）后再切换为折叠态完整 Markdown 面板，兼顾流式零抖动与定稿完整复盘。
> - 若要在思考折叠区中实时接收模型推理增量，请确认宿主配置开启：
> ```bash
> hermes config set plugins.stream_reasoning_deltas true
> ```

---

## 开发测试与冒烟验证

```bash
# 插件目录静态规范与公开 API 白名单检查
hermes plugins validate .
hermes plugins doctor . --ci

# 离线单元测试
hermes --run-module unittest discover -s tests -p "test_*.py" -v

# 离线 Schema / 预算 / 拆卡自检（无需 Hermes 环境与凭据）
python3 scripts/feishu_smoke.py --dry-run

# 真实飞书测试群端到端冒烟（需在已安装 Hermes 与依赖的 Python 环境中运行）
FEISHU_E2E_APP_ID=cli_xxx \
FEISHU_E2E_APP_SECRET=xxx \
FEISHU_E2E_CHAT_ID=oc_xxx \
  python3 scripts/feishu_smoke.py --scenario all
```

---

## 常见飞书错误码排查

| 错误码 | 原因说明 | 插件内建处理 / 排查建议 |
| --- | --- | --- |
| `230099` | Card 2.0 中出现了旧版 1.0 `wide_screen_mode` | `card_budget.sanitize_card_schema2` 自动清理并强制 `width_mode: "fill"` |
| `11310` | 单张卡片内 Markdown 表格超过 5 个 | 自动保留前 5 个表格，第 6 个起转为对齐代码块 |
| `200860` | 单卡请求体超过 30 KB 平台硬上限 | 按 28 KB 软上限在 Markdown 边界触发分段拆卡（`ROLLOVER`） |
| `200850` | CardKit 流式模式超时自动关闭 | 自动尝试 `PATCH /settings` 重开流式，失败则原地 `PATCH` 内容或封存旧卡并新开续答卡 |
| `200810` | 卡片正在处理交互回调，暂时无法更新 | 自动短暂退避重试 1 次（0.3s），仍失败则降级为静态 Card 2.0 或纯文本发送 |
| `300309` | 卡片流式模式已被服务端关闭（或未开启 `streaming_mode`） | 自动尝试重开流式或切换为原地 `PATCH` 更新正文，失败则降级为静态卡片 |
| `300317` | 并发更新导致 `sequence` 乱序/重复 | 单卡 `asyncio.Lock` 串行写 + 全写接口自动顺延 `sequence` 重试 |
| `99992402` | 关流时 `summary.content` 为空或字段校验失败 | `build_settings_payload` 保证始终写入非空摘要 |
| `9499` | `DELETE .../elements/:id` 缺少请求体 `sequence` | `card_stream._delete_element_safe` 强制将 `sequence` 置于 JSON 请求体 |
| `99992354` | 回复锚点传入了非法 `reply_to` message_id | `open_message_id` 为空时不设回复锚点，直接走 `send_message` |
