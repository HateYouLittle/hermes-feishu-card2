# Hermes 第三方飞书 Card 2.0 渠道插件 — 详细开发实施方案

> **状态**：设计定稿（v1.2 协议与宿主契约核验修订版，待研发实施）  
> **目标宿主**：Hermes Agent `>= 0.23.3`（Python `>= 3.11`）  
> **插件形态**：独立第三方 `kind: platform` 目录插件（Manifest v2，in-process 优先）  
> **标识约定**：插件包 ID 为 `feishu-card2`（用于 `plugin.yaml`、`plugins.entries.feishu-card2`、`plugin_data_dir("feishu-card2")`）；注册平台名为 `feishu_card2`（用于 `ctx.register_platform`、`gateway.platforms.feishu_card2`、`deliver=feishu_card2`）

---

## 1. 背景与设计目标

Hermes Agent 官方已将基础飞书集成拆分为 `feishu` 插件，但在以下核心体验上仍存在明显缺口：

1. **流式输出受限**：官方路径依赖 `im.v1.message.update`，受飞书单消息最多编辑 20 次限制（超限报 `230072`），且每次刷新都会出现灰色“已编辑”标记与整块重绘闪烁。
2. **过程可见性不足**：思考过程（Reasoning）与工具调用状态容易散落为多条原生文本或缺失。
3. **自定义交互卡片与表单缺陷**：在 Hermes v0.23.4 中，官方内置适配器处理非内置卡片点击时存在将动作转为未注册 `/card` 命令被丢弃、忽略 Card 2.0 `action.form_value`、错用回调 `token` 作为 `message_id` 导致 `99992354` 报错等问题。

本插件旨在从零构建一个**完全符合 Hermes 公开插件 API 契约**的独立飞书 Card 2.0 渠道适配器，将 Hermes 的流式回复、思考与工具进度、审批、Clarify、模型选择、多模态收发与 Cron 投递全部统一到飞书 **Card JSON 2.0 + CardKit v1** 体验上。

### 非目标（Out of Scope）

- 不修改 Hermes 核心代码，不使用 AST 注入、monkey-patch 或独立 Sidecar 进程。
- 首期（Phase 1–5）不强制耦合飞书云文档/知识库编辑类 Agent 工具（预留 `tools.py` + `provides_tools` 扩展点，后续按需追加）。
- 不支持低于飞书客户端 7.20 的旧版卡片 1.0 兼容渲染（CardKit 不可用时统一降级到静态 Card 2.0 或纯文本）。

---

## 2. 总体架构与模块职责

```mermaid
flowchart LR
    Feishu["飞书客户端 (单聊 / 群聊 / 话题)"] <-->|"WebSocket 长连接 / OpenAPI"| Transport["transport.py (lark-oapi 封装)"]
    Transport -->|"im.message.receive_v1"| Inbound["adapter.py 入站解析 + MessageDeduplicator"]
    Transport -->|"card.action.trigger (<=3s ACK)"| Actions["card_actions.py 鉴权与路由"]
    Inbound -->|"MessageEvent"| Gateway["Hermes GatewayRunner & AIAgent"]
    Actions -->|"approval / clarify / picker / form"| Gateway
    Gateway -->|"send_stream_frame + TurnContextRegistry"| Stream["card_stream.py CardKit 流式状态机"]
    Gateway -->|"审批 / Clarify / 选择器 / 普通发送"| Builder["card_builder.py JSON 2.0 构建器"]
    Stream --> Budget["card_budget.py 体积/元素/表格裁剪与拆卡"]
    Builder --> Budget
    Budget -->|"CardKit v1 -> 静态 Card 2.0 -> 纯文本"| Transport
```

### 2.1 目标仓库目录结构

```text
hermes-feishu-card2/
├── plugin.yaml                 # Manifest v2：插件元数据、requires_env、optional_env、config_schema
├── pyproject.toml              # Python 依赖声明（所有依赖必须带上下界）
├── __init__.py                 # 轻量入口：仅导出 register(ctx)，内部延迟导入 adapter
├── adapter.py                  # FeishuCard2Adapter(BasePlatformAdapter) 主适配器
├── config.py                   # 单一真相源配置读取器（凭据/接入 vs 展示开关严格分离）
├── transport.py                # lark.ws.Client 长连接线程管理 + OpenAPI 异步调用封装
├── turn_registry.py            # TurnContextRegistry：关联 session_id/turn_id 与活跃流式卡
├── card_stream.py              # CardKit v1 流式状态机、分段游标、节流队列、序列号锁与降级
├── card_builder.py             # 6 类 Card JSON 2.0 模板生成器
├── card_budget.py              # 30 KB / 200 元素 / 5 Table 预算检查与 Markdown-aware 拆卡器
├── card_actions.py             # card.action.trigger 回调分发、群聊鉴权与表单提取
├── media.py                    # 图片/文件/语音上传下载与 SSRF 安全封装
├── standalone.py               # 脱离 Gateway 的 standalone_sender_fn（供 Cron / hermes send）
├── scripts/
│   └── feishu_smoke.py         # 真实飞书测试群端到端冒烟验收脚本
└── tests/
    ├── test_manifest_and_register.py
    ├── test_card_budget.py
    ├── test_card_stream.py
    ├── test_card_actions.py
    └── test_adapter_e2e_mock.py
```

### 2.2 延迟加载与进程隔离约束

- **延迟加载**：Hermes 对 `kind: platform` 插件采用延迟加载。`__init__.py` 顶层**严禁** `import lark_oapi` 或 `import httpx` 等重型依赖，全部放在 `register(ctx)` 或适配器运行时按需导入。
- **运行模式边界**：本插件的“思考与工具折叠面板”依赖 in-process 内存共享（`TurnContextRegistry`）。若宿主启用了 `plugins.isolation: host`，Hook 运行在独立进程中无法直接访问适配器内存对象——此时插件必须**静默降级为纯正文流式模式**（仅依赖 `send_stream_frame`），绝不报错或阻塞主链路，并在启动日志中打印清晰提示。

---

## 3. Hermes 插件 API 分层契约清单

为确保 `hermes plugins validate` 零 private-import 警告并跨版本稳定运行，接口严格划分为**稳定公开层**与**运行时特性探测层**：

### 3.1 Layer A：稳定公开插件 API（`plugin_api.json` 白名单，零警告）

| 能力领域 | 允许导入的公开接口 | 用途说明 |
| --- | --- | --- |
| 适配器基类与事件 | `gateway.platforms.base` (`BasePlatformAdapter`, `SendResult`), `gateway.platforms.event` (`MessageEvent`, `MessageType`), `gateway.config` (`Platform`, `PlatformConfig`) | 继承基类、构建标准化入站事件与出站结果；防冲突锁使用基类受保护方法 `self._acquire_platform_lock` / `self._release_platform_lock` |
| 多 Profile 凭据与配置 | `gateway.platforms._shared` (`get_scoped_secret`, `extra_or_secret`, `seed_extra_from_env`, `apply_yaml_bridge`) | 兼容 `gateway.multiplex_profiles: true`，严禁裸用 `os.getenv` |
| 平台注册元数据 | `gateway.platform_registry` (`PlatformEntry`) | 通过 `dataclasses.fields(PlatformEntry)` 做向后兼容特性探测 |
| 去重与 SSRF 客户端 | `gateway.platforms.helpers` (`MessageDeduplicator`, `platform_http_client`) | 防重连重复消费、SSRF 安全媒体下载 |
| 会话上下文读取 | `gateway.session_context` (`get_session_env`) | 在生命周期 Hook 中读取 `HERMES_SESSION_PLATFORM` / `HERMES_SESSION_CHAT_ID` / `HERMES_SESSION_THREAD_ID` / `HERMES_SESSION_KEY` / `HERMES_SESSION_MESSAGE_ID` |
| 高危命令审批 | `tools.approval` (`resolve_gateway_approval_card`), `gateway.approval_actor` (`approval_refusal`, `refusal_text`) | 审批按钮点击鉴权与结算 |
| Clarify 澄清提问 | `tools.clarify_gateway` (`get_pending`, `resolve_gateway_clarify`, `mark_awaiting_text`, `SKIPPED`), `gateway.approval_actor` (`clarify_refusal`) | 单选/多选/自定义输入按钮交互与鉴权 |
| 模型与选项选择器 | `BasePlatformAdapter.send_model_picker` / `send_choice_picker`, `gateway.approval_actor` (`picker_refusal`, `update_prompt_refusal`, `slash_confirm_refusal`) | 原生模型/选项切换卡片与选择器鉴权 |
| 持久化与单例工具 | `plugins.plugin_storage` (`plugin_data_dir`, `plugin_db`), `plugins.plugin_utils` (`lazy_singleton`, `SingletonSlot`) | 状态与并发原语写入独立插件数据目录（`[SILENT]`/`NO_REPLY` 已由 `GatewayStreamConsumer` 统一过滤） |
| 配置向导 | `hermes_cli.gateway_setup_wizard`, `hermes_cli.setup`, `hermes_cli.cli_output` | 接入 `hermes gateway setup` 交互式配置向导 |

> **访问控制职责边界**：本插件**不引入** `OwnAccessPolicyMixin`，所有用户白名单、群聊白名单与 DM 配对统一交由 Hermes Gateway 内置多层鉴权处理（通过 `ctx.register_platform` 声明 `allowed_users_env`、`allow_all_env`、`group_allowed_chats_env` 与 `allowlist_suppresses_pairing=True`），适配器自身仅负责飞书特有的群 `@mention` 触发过滤，避免双重拦截和口径分裂。

### 3.2 Layer B：运行时特性探测能力（`hasattr` / `getattr` 探测 + 优雅降级）

以下能力属于网关或宿主扩展契约，未全部列入静态 `plugin_api.json` 白名单，实现时**禁止硬假设存在或硬导入内部模块**，必须做运行时探测并在缺失时降级：

| 能力 | 探测方式与降级策略 |
| --- | --- |
| 原生流式传输（`SUPPORTS_NATIVE_STREAMING` / `send_stream_frame`） | 适配器声明 `SUPPORTS_NATIVE_STREAMING = True`、实现 `supports_native_streaming(chat_type, metadata)` 与 `async def send_stream_frame(text, *, finalize=False, chat_id=None, reply_to=None, **kwargs) -> bool`（必须返回 `bool`；首帧可能是空文本 `("", finalize=False)`；因宿主不传 `thread_id`/`metadata`，需基于 `reply_to` 本地缓存反查话题锚点；覆写 `format_tool_event(...) -> None` 避免向正文注入重复工具文本）。审批断点期间宿主会退回 `adapter.send()`；旧版宿主不调用 `send_stream_frame` 时亦由 `send()` 静态 Card 2.0 兜底 |
| 模型切换与 Slash 确认卡片（`send_model_picker` / `send_slash_confirm`） | `BasePlatformAdapter.send_model_picker` 由 `GatewayRunner` 直接下发 `providers` 与 `on_model_selected` 回调，无需导入内部模块；`send_slash_confirm`（用于 `/reload-mcp` 的 `once\|always\|cancel` 确认）所涉 `tools.slash_confirm` 不在 `plugin_api.json` 白名单中，v0.1 **禁止静态顶层导入**，直接沿用 Hermes 原生文本确认路径，绝不触发 `hermes plugins validate` 私有导入警告 |

### 3.3 配置单一真相源与 `plugin.yaml` 规范

为杜绝 `.env`、`config.yaml` 与 `config_schema` 三套配置互相覆盖，严格划分两类配置归属，**同一配置项绝不在两处重复声明**：

- **接入与安全层（`.env` / `gateway.platforms.feishu_card2.extra`）**：`FEISHU_CARD2_APP_ID`、`FEISHU_CARD2_APP_SECRET`、`FEISHU_CARD2_DOMAIN`、`FEISHU_CARD2_HOME_CHANNEL`、`FEISHU_CARD2_ALLOWED_USERS`、`FEISHU_CARD2_ALLOW_ALL_USERS`、`FEISHU_CARD2_GROUP_ALLOWED_CHATS`。读取优先级固定为：`scoped env > gateway.platforms.feishu_card2.extra (YAML) > 默认值`（由 `extra_or_secret` 与 `apply_yaml_config_fn` 保证）。
- **展示与行为开关层（`config_schema` → `plugins.entries.feishu-card2.settings.*`）**：仅通过 `ctx.get_config(...)` 读取，可在桌面端设置页或通过 `hermes config set plugins.entries.feishu-card2.settings.<key> <value>`（及 `config.yaml`）修改；流式思考增量 `on_stream_delta(delta_type="reasoning")` 依赖宿主设置 `plugins.stream_reasoning_deltas: true`。

```yaml
name: feishu-card2
label: Feishu Card 2.0
kind: platform
manifest_version: 2
api_version: 1
version: 0.1.0
license: MIT
description: Full Feishu/Lark Card JSON 2.0 & CardKit v1 streaming adapter for Hermes Agent
tags: [gateway, feishu, lark, card2]

provides_hooks:
  - pre_llm_call
  - pre_tool_call
  - post_tool_call
  - on_stream_start
  - on_stream_delta
  - on_stream_end

requires_env:
  - name: FEISHU_CARD2_APP_ID
    description: "飞书/Lark 自建应用 App ID"
    prompt: "Feishu App ID"
    password: false
  - name: FEISHU_CARD2_APP_SECRET
    description: "飞书/Lark 自建应用 App Secret"
    prompt: "Feishu App Secret"
    password: true

optional_env:
  - name: FEISHU_CARD2_DOMAIN
    description: "开放平台区域：feishu（国内 open.feishu.cn）或 lark（国际 open.larksuite.com），默认 feishu"
    prompt: "Domain (feishu/lark)"
    password: false
  - name: FEISHU_CARD2_HOME_CHANNEL
    description: "Cron 定时任务默认投递的 chat_id"
    prompt: "Home chat_id (optional)"
    password: false
  - name: FEISHU_CARD2_ALLOWED_USERS
    description: "允许对话的用户 open_id 列表（逗号分隔）"
    prompt: "Allowed user open_ids"
    password: false
  - name: FEISHU_CARD2_ALLOW_ALL_USERS
    description: "是否允许所有私聊用户访问（true/false，默认 false）"
    prompt: "Allow all DM users (true/false)"
    password: false
  - name: FEISHU_CARD2_GROUP_ALLOWED_CHATS
    description: "允许响应的群聊 chat_id 列表（逗号分隔）"
    prompt: "Allowed group chat_ids"
    password: false

config_schema:
  streaming_enabled:
    type: bool
    default: true
    label: "启用 CardKit 流式卡片"
    description: "关闭后直接发送静态 Card 2.0 卡片"
  show_thinking:
    type: bool
    default: true
    label: "显示思考过程折叠区"
  show_tool_timeline:
    type: bool
    default: true
    label: "显示工具调用进度"
  throttle_ms:
    type: int
    default: 200
    label: "流式正文刷新节流（毫秒）"
  require_mention_in_group:
    type: bool
    default: true
    label: "群聊需 @机器人触发"
```

### 3.4 `pyproject.toml` 依赖卫生

所有第三方包必须显式声明版本上限（符合 Hermes 依赖安全策略），开发依赖使用 PEP 735 `[dependency-groups]` 避免干扰宿主的 `uv` 工作区解析：

```toml
[project]
name = "hermes-feishu-card2"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = [
  "lark-oapi>=1.6.8,<2",
]

[dependency-groups]
dev = [
  "pytest>=8.0,<10",
  "pytest-asyncio>=0.23,<2",
  "ruff>=0.6,<1",
  "mypy>=1.11,<2",
]
```

> 注：下限提高至 `lark-oapi>=1.6.8,<2`，规避早期 `1.6.4` 及之前版本在 WebSocket `CARD` 帧分发与 ACK 编码上的已知历史问题；Phase 1 仍须通过真实 `card.action.trigger` 冒烟确认回调送达。

### 3.5 `ctx.register_platform(...)` 注册要点

- `name="feishu_card2"`，`label="Feishu Card 2.0"`，`emoji="🪶"`。
- 必传：`adapter_factory`、`check_fn`（只读探针，绝不触发安装或网络请求）、`validate_config`、`env_enablement_fn`、`apply_yaml_config_fn`、`cron_deliver_env_var="FEISHU_CARD2_HOME_CHANNEL"`、`standalone_sender_fn`。
- 鉴权字段：`allowed_users_env="FEISHU_CARD2_ALLOWED_USERS"`、`allow_all_env="FEISHU_CARD2_ALLOW_ALL_USERS"`；通过 `dataclasses.fields(PlatformEntry)` 特性探测后传入 `group_allowed_chats_env="FEISHU_CARD2_GROUP_ALLOWED_CHATS"`、`allowlist_suppresses_pairing=True`、`display_tier="high"`。
- `platform_hint`：向 LLM 说明当前处于飞书 Card 2.0 环境（支持 Markdown、折叠块与表格，建议单回复表格不超过 5 个，避免无意义超长嵌套）。

---

## 4. 核心子系统详细设计

### 4.1 传输层与长连接管理（`transport.py`）

- 使用 `lark_oapi.ws.Client` 在独立后台线程运行 WebSocket 长连接，避免阻塞 Gateway 主 `asyncio` 事件循环；收到事件后通过 `loop.call_soon_threadsafe(...)` 投递到主循环处理。
- 事件注册使用 `lark.EventDispatcherHandler.builder("", "")`：
  - `.register_p2_im_message_receive_v1(...)`：文本、富文本（post）、图片、文件、音频、群 `@mention`、话题（`root_id` / `parent_id`）。
  - `.register_p2_card_action_trigger(...)`：所有 Card 2.0 按钮、下拉选择、表单提交回调。
- 域名动态映射：`feishu` → `lark.FEISHU_DOMAIN`，`lark` → `lark.LARK_DOMAIN`。
- 断线重连与优雅退出：`disconnect()` 时停止 WS 线程、关闭异步 HTTP 客户端并释放 `self._release_platform_lock()`。

### 4.2 入站消息与话题会话路由（`adapter.py`）

1. **去重**：第一时间用 `self._dedup.is_duplicate(message.message_id)` 拦截飞书重推与重连回放。
2. **群聊 `@mention` 过滤**：当 `chat_type == "group"` 且 `require_mention_in_group=True` 时，校验 `mentions` 中是否包含机器人自身（启动时通过 `/open-apis/bot/v3/info` 缓存机器人 `open_id`），并清洗正文中的 `@_user_1` 占位符。
3. **话题线程保留**：若入站消息存在 `root_id` 或 `parent_id`，将其映射到 `SessionSource.thread_id`，同时在本地缓存 `message_id -> thread_id` 供 `send_stream_frame(reply_to=...)` 反查，保证同一飞书话题内的多轮对话、流式卡片和系统提示都锚定在话题内，不外溢到主群流。
4. **附件预处理**：图片/文件/语音通过 `im.v1.message_resource.get` 下载到 profile 作用域的缓存目录，并按大小上限校验后挂载到 `MessageEvent.media_urls` / `media_types`。

### 4.3 活跃轮次关联表（`turn_registry.py`）

解决 `send_stream_frame` 与全局生命周期 Hook 的精准映射和隔离问题：

- 维护线程安全映射（以 `chat_id`、`thread_id`、`session_key`、`session_id` 多键索引）：
  - `by_route_key[(chat_id, thread_id)] -> StreamSession`（及 `(chat_id, reply_to)` 锚点索引）
  - `by_session_id[session_id] -> StreamSession`（在 `pre_llm_call` / `on_stream_start` 时读取 `gateway.session_context.get_session_env` 中的 `HERMES_SESSION_PLATFORM` / `HERMES_SESSION_CHAT_ID` / `HERMES_SESSION_THREAD_ID` / `HERMES_SESSION_KEY` / `HERMES_SESSION_MESSAGE_ID`；对于 `on_stream_start` / `on_stream_delta` / `on_stream_end` 还需校验 `surface == "feishu_card2"` 或 `HERMES_SESSION_PLATFORM == "feishu_card2"` 后再绑定，不依赖未对外统一的 `turn_id` 字符串）
- **严格过滤规则**：
  - `pre_tool_call` / `post_tool_call` / `on_stream_delta` 收到事件时，先查 `session_id` 或 `task_id` 是否存在于 `by_session_id`（必要时辅以 `get_session_env("HERMES_SESSION_PLATFORM") == "feishu_card2"` 与 `(chat_id, thread_id)` 精确匹配）；未命中（说明来自 CLI、其他平台或未绑定的子 Agent）直接 `return None` 忽略，彻底防止跨渠道串台。
  - 若处于 `plugins.isolation: host` 模式（或未开启 `plugins.stream_reasoning_deltas`），导致思考/工具 Hook 未到达或 `by_session_id` 为空，主正文仍由 `send_stream_frame` 正常流式输出。
- **确定性回收**：在 `finalize=True`、`on_stream_end`、`interrupt_session_activity` 或超时保护（默认 30 分钟）触发时清理映射，防止内存泄漏。

### 4.4 CardKit v1 流式引擎（`card_stream.py`）

详细 API 报文、全量覆盖机制与错误码见 [`docs/card-protocol-spec.md`](card-protocol-spec.md)。状态机设计如下：

```mermaid
stateDiagram-v2
    [*] --> IDLE
    IDLE --> CREATING: 收到首帧或 on_stream_start
    CREATING --> STREAMING: card.create + im.message.create 成功
    CREATING --> FALLBACK_STATIC: CardKit 建卡失败
    STREAMING --> STREAMING: 节流全量刷新本段正文 / 按需更新思考与工具区
    STREAMING --> ROLLOVER: 触及 28KB / 180元素 预算上限或 200850 超时不可恢复
    ROLLOVER --> STREAMING: 封存旧卡 + 推进 segment_start_offset + 新建续答卡
    STREAMING --> FINALIZING: finalize=True 或 /stop 打断
    FINALIZING --> CLOSED: 删除空占位/空面板 + PATCH settings(streaming_mode=false + summary)
    FALLBACK_STATIC --> CLOSED: 结束时发送静态 Card 2.0 或纯文本
    CLOSED --> [*]
```

关键工程要求：
- **单卡串行写锁 + 单调 `sequence`**：每个 `card_id` 持有一把 `asyncio.Lock` 和严格递增的 `sequence: int`（从 `1` 开始），防止并发更新触发 `300317`。
- **全量文本 + 分段游标（`segment_start_offset`）**：由于 CardKit `PUT .../elements/:element_id/content` 要求传**全量累计文本**，流式会话必须记录 `full_text` 与当前活跃卡的起始偏移 `segment_start_offset`。每次只向当前活跃卡推送 `full_text[segment_start_offset:]`；触发 `ROLLOVER` 拆卡时，按 Markdown 边界计算切分点 `split_pos`，封存旧卡后将 `segment_start_offset = split_pos` 再建新卡，保证新卡不会再次超限。
- **按需展示思考与工具折叠区**：建卡时**不常驻空的 `thinking_panel`**（仅带 `status_placeholder` 与 `md_body`），避免简单问答出现空白折叠框；仅当首次收到思考增量或工具调用事件时，通过 `POST /open-apis/cardkit/v1/cards/:card_id/elements` 动态插入 `thinking_panel`（若建卡阶段已确认有思考流，也可直接带入并在定稿时对空面板执行 `DELETE`）。
- **双通道节流与 10 QPS 令牌桶**：正文按 `throttle_ms`（默认 200ms）合并；思考/工具区按约 1000ms 合并；所有写操作共享单卡 10 QPS 令牌桶。
- **三级降级链路**：
  1. Level 1：CardKit v1 流式更新（首选）。
  2. Level 2：若 CardKit 建卡失败或遇不可恢复错误，转入 `FALLBACK_STATIC`，在 `finalize=True` 时发送静态 Card JSON 2.0（经 `card_budget.py` 拆卡）。
  3. Level 3：若静态卡片仍超限或被拒，切分为纯文本 `msg_type="text"` 发送，确保回复永不丢失。
- **打断与超时恢复**：
  - 收到 `200850`（流式超时自动关闭）时，优先尝试一次 `PATCH /settings` 重新开启 `streaming_mode: true`；若失败则立即触发 `ROLLOVER` 封存旧卡并新开续答卡。
  - 覆写 `interrupt_session_activity`，在用户执行 `/stop` 或新消息打断时停止节流定时器、写入“已中断”状态并调用 `PATCH /settings` 关闭 `streaming_mode`。

### 4.5 卡片预算控制与 Markdown-Aware 拆卡（`card_budget.py`）

所有出站卡片（流式、静态、Cron）在序列化发送前统一经过预算检查器：

1. **表格降级（优先执行）**：扫描 Markdown 中的表格块，单卡保留前 5 个，第 6 个起自动降级为对齐文本代码块（防 `ErrCode 11310`）。
2. **代码块空白清洗**：按飞书官方文档要求，去除代码块标记（```` ``` ````）前后的多余空格，避免客户端代码块渲染失败。
3. **元素计数控制**：单卡元素总数软上限设为 **180**（为 200 硬上限留余量），且所有自定义 `element_id` 经统一校验器保证符合 `^[a-zA-Z][a-zA-Z0-9_]{0,19}$`。
4. **30 KB Envelope 预算**：按目标接口的实际 JSON 请求体 UTF-8 字节数测算，保守阈值设为 **28 KB**。
5. **Markdown-Aware 切分**：超限时按段落/标题边界切分为多张续卡；若切分点落在代码块内部，自动闭合前卡 code fence 并在新卡补齐语言头；若落在表格内部，自动在新卡重复表头。

### 4.6 交互卡片回调与安全鉴权（`card_actions.py`）

- **静态交互卡 + 3 秒内同步替换**：审批、Clarify、模型选择、Slash 确认一律通过 `im.v1.message.create` 发送**独立静态 Card JSON 2.0 卡片**（不与流式卡混用）。收到 `card.action.trigger` 后，3 秒内返回 `P2CardActionTriggerResponse`——优先在回调响应中直接返回终态卡片 JSON（同步替换原卡，零额外 API 消耗），耗时动作异步提交到主循环执行。
- **四类核心路由与鉴权**：
  1. `hermes_approval`：先调 `approval_refusal(...)`；若被拒，通过私有 Toast（`refusal_text(name)`，仅在允许提示时展示）拦截且绝不改变审批状态；通过则调 `resolve_gateway_approval_card(...)` 并返回“已允许/已拒绝”终态卡（移除按钮、标注审批人及决策）。
  2. `hermes_clarify`：先调 `clarify_refusal(...)` 与 `get_pending(clarify_id)` 核对；点击选项直接 `resolve_gateway_clarify`，点击“其他（自定义回复）”则调 `mark_awaiting_text(clarify_id)` 并提示用户直接回复文本；支持 `retire_clarify_card(clarify_id, notice)` 在超时或取消时退役卡片。
  3. `hermes_picker`：经 `picker_refusal` 校验后结算；切换分页直接在回调响应中返回刷新后的卡片 JSON，选择确认后异步触发 `on_model_selected` / `on_choice_selected`。
  4. **自定义卡片与 Card 2.0 表单（`form_value`）**：非内置前缀的卡片点击或表单提交，提取 `action.value` 与 `action.form_value`，拼装为中性可读文本（**禁止**以 `/` 开头），以 `MessageType.TEXT` 入站，回复锚点严格取 `context.open_message_id`（为空则不设锚点，杜绝 `99992354`）。

### 4.7 多模态与独立 Cron 投递（`media.py` & `standalone.py`）

- **出站媒体**：响应中的图片上传至 `/open-apis/im/v1/images` 获取 `image_key` 后可内嵌 Card 2.0 `img` 元素；PDF/Office/音频/压缩包等按 Hermes Deliverable 模式走 `/open-apis/im/v1/files` + `send_document` 发送。
- **远端 URL 下载**：必须经 `gateway.platforms.helpers.platform_http_client` 下载，自动享受 SSRF IP 与重定向校验。
- **独立发送器（`standalone.py`）**：实现 `async def standalone_send(pconfig, chat_id, message, *, thread_id=None, media_files=None, force_document=False, **kwargs) -> dict`，直接用 `lark_oapi.Client` 将 Cron 报告渲染为标准静态 Card JSON 2.0 卡片投递（带标题、时间戳、预算拆卡与纯文本降级），保证无 Gateway 守护进程时 `hermes cron run` 与 `hermes send` 均正常工作。

---

## 5. 分阶段开发任务与验收标准

请研发 Agent（Antigravity）严格按以下 5 个 Phase 推进，每阶段完成后再进入下一阶段：

### Phase 1：插件骨架与最小收发闭环
- **交付物**：`plugin.yaml`、`pyproject.toml`、`__init__.py`、`config.py`、`transport.py`、`adapter.py`（基础收发）、`tests/test_manifest_and_register.py`。
- **核心任务**：
  1. 完成 Manifest v2、`config.py`（严格分离接入凭据与展示开关）与 `register(ctx)`，确保 `__init__.py` 零重依赖导入。
  2. 实现 `FeishuCard2Adapter` 的 `connect` / `disconnect` / `send` / `get_chat_info`、`MessageDeduplicator`、`_acquire_platform_lock`。
  3. 跑通单聊、群聊 `@mention` 过滤与话题 `thread_id` 映射；在真实测试群验证 `lark-oapi>=1.6.8` 的 `card.action.trigger` WS 回调帧可达。
- **验收标准**：
  - `hermes plugins doctor . --ci` 通过（退出码 0）。
  - `hermes plugins validate .` 无错误且无 private-import 警告。
  - Mock 单测覆盖配置唯一真相源优先级、多 Profile 凭据隔离、去重与群聊 `@mention` 过滤。

### Phase 2：CardKit v1 流式引擎与预算保护
- **交付物**：`turn_registry.py`、`card_budget.py`、`card_stream.py`、`card_builder.py`（流式卡与静态卡模板）、`tests/test_card_budget.py`、`tests/test_card_stream.py`。
- **核心任务**：
  1. 实现 `TurnContextRegistry`（通过 `get_session_env` 与 `surface == "feishu_card2"` 隔离，兼容 host 隔离模式优雅降级）。
  2. 实现全量累计文本推送 + `segment_start_offset` 分段拆卡、按需插入/删除空折叠面板、单卡 `sequence` 串行锁、关流 `summary` 必填与 `200850` 超时恢复。
  3. 实现 28 KB / 180 元素 / 5 Table 预算检查、代码块空白清洗、Markdown-aware 拆卡、`/stop` 打断收尾与三级降级；工具事件通过 `format_tool_event -> None` 收口到 `thinking_panel`，并在审批断点期间允许退回 `send()` 兜底。
- **验收标准**：
  - 单测覆盖：`230099`（无 `wide_screen_mode`）、`300309`、`200850`、`200810`、`200860`、`300317`、`99992402`、`9499`、`11310` 回归；全量文本分段游标拆卡不断裂 code fence；简单问答无残留空折叠框；非本渠道 Hook 事件被完全忽略。

### Phase 3：全量 Hermes 交互卡片与安全鉴权
- **交付物**：`card_actions.py`、完善 `card_builder.py`（审批/Clarify/模型选择器模板）、`tests/test_card_actions.py`。
- **核心任务**：
  1. 覆写 `_send_exec_approval_prompt`、`send_clarify`、`retire_clarify_card`、`send_model_picker`、`send_choice_picker`（静态 Card JSON 2.0 发送）。
  2. 在 `card_actions.py` 实现 3 秒内回调同步替换卡片与全量 `gateway.approval_actor` 越权校验。
  3. 支持自定义 Card 2.0 按钮与 `form_value` 表单回传（正确使用 `context.open_message_id`）。
- **验收标准**：
  - 单测覆盖：群聊非授权用户点击审批/Clarify/选择器均被拦截且不改变状态；拦截提示仅返私有 Toast（含 `refusal_text`）；按钮结算后同步返回无按钮终态卡；`form_value` 完整送达 `MessageEvent.text`。

### Phase 4：多模态、Cron 独立投递与配置向导
- **交付物**：`media.py`、`standalone.py`、补齐 `adapter.py` 媒体方法与 `setup_fn`。
- **核心任务**：
  1. 实现入站媒体下载与出站图片/文件上传，远端链接走 `platform_http_client`。
  2. 注册 `standalone_sender_fn` 与 `cron_deliver_env_var`，实现 Cron Card 2.0 投递。
  3. 接入 `hermes_cli.gateway_setup_wizard` 交互式配置引导与 `apply_yaml_config_fn`。
- **验收标准**：
  - 离线模拟 `standalone_send` 成功发送带标题与预算拆卡的 Cron 卡片。
  - `hermes plugins validate .` 全绿，无新增私有导入。

### Phase 5：端到端验收与真机冒烟
- **交付物**：`scripts/feishu_smoke.py`、`tests/test_adapter_e2e_mock.py`、更新 `README.md` 使用与排障指南。
- **核心任务**：
  1. 编写 Mock 全链路集成测试（入站 → 流式思考/工具/正文 → 审批点击 → 续答定稿）。
  2. 编写 `scripts/feishu_smoke.py`，支持传入 `FEISHU_E2E_APP_ID` / `FEISHU_E2E_APP_SECRET` 与测试群 `chat_id`，一键验证：建卡流式打字机效果、按需思考/工具折叠、6 表格降级、长文分段拆卡、审批与表单回调、Cron 卡片发送。
- **验收标准**：
  - `ruff check .`、`mypy .`、`pytest -q` 全部通过。
  - `hermes plugins doctor . --ci` 与 `hermes plugins validate .` 全部通过。
  - 真实飞书测试群跑通 `feishu_smoke.py --scenario all`。

---

## 6. 给 Antigravity 的编码红线（务必遵守）

1. **严禁修改 Hermes 核心源码**，严禁静态导入未列入第 3.1 节的 `gateway.*` / `tools.*` / `hermes_cli.*` 内部模块。
2. **严禁裸用 `os.getenv` / `os.environ`** 读取飞书凭据或平台开关，统一走 `get_scoped_secret` / `extra_or_secret`。
3. **严禁在 Schema 2.0 卡片中使用 `wide_screen_mode`**，必须使用 `width_mode: "fill"`。
4. **严禁向 `PUT .../elements/:element_id/content` 传增量 delta**，必须传当前分段的全量累计文本。
5. **严禁在回调处理器里执行阻塞 I/O**：`card.action.trigger` 必须 3 秒内返回，交互卡一律独立发送，不与活跃流式卡混用。
6. **严禁把运行时状态写进插件源码目录**：需要持久化时必须使用 `plugins.plugin_storage.plugin_data_dir("feishu-card2")`。
7. **严禁提交任何 `.env` 或真实凭据**：测试脚本仅从环境变量读取，并确保 `.gitignore` 生效。
