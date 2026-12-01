# Hermes 第三方飞书 Card 2.0 渠道插件 — 详细开发实施方案

> **状态**：设计定稿（待研发实施）  
> **目标宿主**：Hermes Agent `>= 0.23.3`（Python `>= 3.11`）  
> **插件形态**：独立第三方 `kind: platform` 目录插件（Manifest v2）  
> **默认渠道名**：`feishu_card2`（与官方内置 `feishu` 插件隔离，可并行运行与对比测试；如需同名接管，仅需修改注册名与环境变量前缀）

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
- 不支持低于飞书客户端 7.20 的旧版卡片 1.0 兼容渲染（CardKit 不可用时统一降级到普通消息或纯文本）。

---

## 2. 总体架构与模块职责

```mermaid
flowchart LR
    Feishu["飞书客户端 (单聊 / 群聊 / 话题)"] <-->|"WebSocket 长连接 / OpenAPI"| Transport["transport.py (lark-oapi 封装)"]
    Transport -->|"im.message.receive_v1"| Inbound["adapter.py 入站解析 + MessageDeduplicator"]
    Transport -->|"card.action.trigger (<=3s ACK)"| Actions["card_actions.py 鉴权与路由"]
    Inbound -->|"MessageEvent"| Gateway["Hermes GatewayRunner & AIAgent"]
    Actions -->|"approval / clarify / picker / form"| Gateway
    Gateway -->|"send_stream_frame + 生命周期 Hook"| Stream["card_stream.py CardKit 流式状态机"]
    Gateway -->|"审批 / Clarify / 选择器 / 普通发送"| Builder["card_builder.py JSON 2.0 构建器"]
    Stream --> Budget["card_budget.py 体积/元素/表格裁剪与拆卡"]
    Builder --> Budget
    Budget -->|"CardKit v1 -> Card 2.0 -> 纯文本"| Transport
```

### 2.1 目标仓库目录结构

```text
hermes-feishu-card2/
├── plugin.yaml                 # Manifest v2：插件元数据、requires_env、optional_env、config_schema
├── pyproject.toml              # Python 依赖声明（所有依赖必须带上下界）
├── __init__.py                 # 轻量入口：仅导出 register(ctx)，内部延迟导入 adapter
├── adapter.py                  # FeishuCard2Adapter(BasePlatformAdapter) 主适配器
├── config.py                   # 凭据/YAML/环境变量解析（仅用 Hermes 公开 scoped API）
├── transport.py                # lark.ws.Client 长连接线程管理 + OpenAPI 异步调用封装
├── card_stream.py              # CardKit v1 流式会话状态机、节流队列、序列号管理与降级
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

### 2.2 延迟加载约束

- Hermes 对 `kind: platform` 插件采用延迟加载（仅在 Gateway、Cron、`send_message` 或配置检查请求该平台时加载）。
- `__init__.py` 顶层**严禁** `import lark_oapi` 或 `import httpx` 等重型依赖，全部放在 `register(ctx)` 或适配器运行时按需导入。

---

## 3. Hermes 公开插件 API 契约清单

为确保 `hermes plugins validate` 零 private-import 警告并跨版本稳定运行，本插件**仅允许**导入 Hermes 公开契约中的模块：

| 能力领域 | 允许导入的公开接口 | 用途说明 |
| --- | --- | --- |
| 适配器基类与事件 | `gateway.platforms.base` (`BasePlatformAdapter`, `SendResult`), `gateway.platforms.event` (`MessageEvent`, `MessageType`), `gateway.config` (`Platform`, `PlatformConfig`) | 继承基类、构建标准化入站事件与出站结果 |
| 多 Profile 凭据与配置 | `gateway.platforms._shared` (`get_scoped_secret`, `extra_or_secret`, `seed_extra_from_env`, `apply_yaml_bridge`) | 兼容 `gateway.multiplex_profiles: true`，严禁裸用 `os.getenv` |
| 平台注册元数据 | `gateway.platform_registry` (`PlatformEntry`) | 通过 `dataclasses.fields(PlatformEntry)` 做向后兼容特性探测 |
| 去重与防冲突锁 | `gateway.platforms.helpers` (`MessageDeduplicator`, `platform_http_client`), `gateway.status` (`acquire_scoped_lock`, `release_scoped_lock`) | 防重连重复消费、SSRF 安全下载、防止多 Profile 争抢同一 App |
| 权限与访问策略 | `gateway.platforms.access_policy_mixin` (`OwnAccessPolicyMixin`) | 复用标准 DM/群聊访问策略（`dm_policy` / `group_policy` / 白名单） |
| 高危命令审批 | `tools.approval` (`resolve_gateway_approval_card`), `gateway.approval_actor` (`approval_refusal`, `approval_is_list_only`, `refusal_text`) | 审批按钮点击鉴权与结算 |
| Clarify 澄清提问 | `tools.clarify_gateway` (`get_pending`, `resolve_gateway_clarify`, `mark_awaiting_text`, `SKIPPED`), `gateway.approval_actor` (`clarify_refusal`) | 单选/多选/自定义输入按钮交互与鉴权 |
| 模型与选项选择器 | `BasePlatformAdapter.get_session_model_settings`, `BasePlatformAdapter.list_session_model_picker_providers`, `gateway.approval_actor` (`picker_refusal`, `update_prompt_refusal`, `slash_confirm_refusal`) | 原生模型切换卡片与 Slash 确认卡片 |
| 静默标记与持久化 | `gateway.response_filters` (`is_intentional_silence_response`, `strip_trailing_silence_marker`, `is_autonomous_silence_response`), `plugins.plugin_storage` (`plugin_data_dir`, `plugin_db`) | 规范处理 `[SILENT]` / `NO_REPLY`，状态不写进插件安装目录 |
| 工具与配置向导 | `hermes_cli.gateway_setup_wizard`, `hermes_cli.setup`, `hermes_cli.cli_output` | 接入 `hermes gateway setup` 交互式配置向导 |

### 3.1 `plugin.yaml` 规范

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
    description: "开放平台域名：feishu（国内）或 lark（国际）"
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
  - name: FEISHU_CARD2_GROUP_ALLOWED_CHATS
    description: "允许响应的群聊 chat_id 列表（逗号分隔）"
    prompt: "Allowed group chat_ids"
    password: false

config_schema:
  domain:
    type: str
    choices: [feishu, lark]
    default: feishu
    label: "开放平台区域"
    description: "feishu 对应 open.feishu.cn，lark 对应 open.larksuite.com"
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

### 3.2 `pyproject.toml` 依赖卫生

所有第三方包必须显式声明版本上限（符合 Hermes 依赖安全策略）：

```toml
[project]
name = "hermes-feishu-card2"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = [
  "lark-oapi>=1.6.4,<2",
]

[project.optional-dependencies]
dev = [
  "pytest>=8.0,<9",
  "pytest-asyncio>=0.23,<1",
  "ruff>=0.6,<1",
  "mypy>=1.11,<2",
]
```

### 3.3 `ctx.register_platform(...)` 注册要点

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
- 断线重连与优雅退出：`disconnect()` 时停止 WS 线程、关闭异步 HTTP 客户端并释放 `acquire_scoped_lock`。

### 4.2 入站消息与话题会话路由（`adapter.py`）

1. **去重**：第一时间用 `self._dedup.is_duplicate(message.message_id)` 拦截飞书重推与重连回放。
2. **群聊 `@mention` 过滤**：当 `chat_type == "group"` 且 `require_mention_in_group=True` 时，校验 `mentions` 中是否包含机器人自身（启动时通过 `/open-apis/bot/v3/info` 缓存机器人 `open_id`），并清洗正文中的 `@_user_1` 占位符。
3. **话题线程保留**：若入站消息存在 `root_id` 或 `parent_id`，将其映射到 `SessionSource.thread_id`，保证同一飞书话题内的多轮对话、流式卡片和系统提示都锚定在话题内，不外溢到主群流。
4. **附件预处理**：图片/文件/语音通过 `im.v1.message_resource.get` 下载到 profile 作用域的缓存目录，并按大小上限校验后挂载到 `MessageEvent.media_urls` / `media_types`。

### 4.3 CardKit v1 流式引擎（`card_stream.py`）

详细 API 报文与错误码见 [`docs/card-protocol-spec.md`](docs/card-protocol-spec.md)。状态机设计如下：

```mermaid
stateDiagram-v2
    [*] --> IDLE
    IDLE --> CREATING: 收到首帧或 on_stream_start
    CREATING --> STREAMING: card.create + im.message.create 成功
    CREATING --> FALLBACK_STATIC: CardKit 建卡失败
    STREAMING --> STREAMING: 节流刷新正文 / 合并更新思考与工具区
    STREAMING --> ROLLOVER: 触及 30KB / 200元素 预算上限
    ROLLOVER --> STREAMING: 封存旧卡(streaming_mode=false) + 新建续答卡
    STREAMING --> FINALIZING: finalize=True 或 /stop 打断
    FINALIZING --> CLOSED: PATCH settings(streaming_mode=false + summary)
    FALLBACK_STATIC --> CLOSED: 结束时发送静态 Card 2.0 或纯文本
    CLOSED --> [*]
```

关键工程要求：
- **单卡串行写锁 + 单调 `sequence`**：每个 `card_id` 持有一把 `asyncio.Lock` 和严格递增的 `sequence: int`（从 `1` 开始），防止并发更新触发乱序或版本冲突。
- **空卡占位优化**：建卡时自带两个核心元素——`status_placeholder`（如“正在思考…”）与正文 `md_body`。首段有效正文到达时立即通过 `DELETE`（`sequence` 放在请求体）移除占位或更新状态文本，避免用户看到空白卡。
- **双通道节流预算**：
  - 正文 `PUT .../elements/md_body/content`：按 `throttle_ms`（默认 200ms）合并累计增量。
  - 思考过程与工具 Timeline：按约 1000ms 窗口合并更新 `thinking_md` / `tools_md` 元素；工具完成或切换阶段时立即 flush。
  - 所有操作共享单卡 **10 QPS** 令牌桶，避免触发飞书单卡限流。
- **三级降级链路**：
  1. Level 1：CardKit v1 流式更新（首选）。
  2. Level 2：若 CardKit 权限不足或报错不可恢复，静默标记该轮次进入 `FALLBACK_STATIC`，在 `finalize=True` 时发送完整 Card JSON 2.0 静态消息（经 `card_budget.py` 拆卡）。
  3. Level 3：若静态卡片仍超限或被拒，自动切分为纯文本 `msg_type="text"` 发送，确保回复永不丢失。
- **打断处理**：覆写 `interrupt_session_activity`，在用户执行 `/stop` 或新消息打断时立刻停止节流定时器、写入“已中断”状态并调用 `PATCH /settings` 关闭 `streaming_mode`。

### 4.4 卡片预算控制与 Markdown-Aware 拆卡（`card_budget.py`）

所有出站卡片（流式、静态、Cron）在序列化发送前统一经过预算检查器：

1. **表格降级（优先执行）**：扫描 Markdown 中的表格块，单卡保留前 5 个，第 6 个起自动降级为对齐文本代码块（防 `ErrCode 11310`）。
2. **元素计数控制**：单卡元素总数硬阈值设为 **180**（为 200 上限留 20 个安全余量）；工具 Timeline 超过一定条数时自动将早期已完成条目标记为摘要行合并。
3. **30 KB Envelope 预算**：按目标接口的实际 JSON 请求体 UTF-8 字节数测算，保守阈值设为 **28 KB**。
4. **Markdown-Aware 切分**：超限时按段落/标题边界切分为多张续卡；若切分点落在代码块（```` ``` ````）内部，自动闭合前卡 code fence 并在新卡补齐语言头；若落在表格内部，自动在新卡重复表头。

### 4.5 交互卡片回调与安全鉴权（`card_actions.py`）

- **3 秒硬时限**：`register_p2_card_action_trigger` 回调必须同步快速返回 `P2CardActionTriggerResponse`（带轻量 `toast` 提示或即时卡片替换），耗时结算逻辑一律通过 `loop.call_soon_threadsafe(asyncio.create_task, ...)` 异步执行。
- **流式与交互严格隔离**：审批、Clarify、模型选择、Slash 确认均发送**独立交互卡片**，绝不向正在 `streaming_mode: true` 的流式卡片塞入按钮，规避飞书“交互期间禁止流式更新”的冲突。
- **四类核心路由与鉴权**：
  1. `hermes_approval`：先调 `approval_refusal(...)`；若被拒且 `not approval_is_list_only(...)`，返回私有 Toast `refusal_text(name)`；通过则调 `resolve_gateway_approval_card(...)` 并把卡片更新为终态（移除按钮、标注审批人及决策）。
  2. `hermes_clarify`：先调 `clarify_refusal(...)` 与 `get_pending(clarify_id)` 核对；点击选项直接 `resolve_gateway_clarify`，点击“其他（自定义回复）”则调 `mark_awaiting_text(clarify_id)` 并提示用户直接回复文本。
  3. `hermes_picker` / `hermes_slash_confirm`：分别经 `picker_refusal` / `slash_confirm_refusal` 校验后结算，支持模型列表分页切换。
  4. **自定义卡片与 Card 2.0 表单（`form_value`）**：非内置前缀的卡片点击或表单提交，提取 `action.value` 与 `action.form_value`，拼装为中性可读文本（**禁止**以 `/` 开头，避免被 Gateway 当作未知 Slash 命令丢弃），以 `MessageType.TEXT` 入站，回复锚点严格取 `context.open_message_id`（为空则不设锚点，杜绝 `99992354`）。

### 4.6 多模态与独立 Cron 投递（`media.py` & `standalone.py`）

- **出站媒体**：响应中的图片上传至 `/open-apis/im/v1/images` 获取 `image_key` 后可内嵌 Card 2.0 `img` 元素；PDF/Office/音频/压缩包等按 Hermes Deliverable 模式走 `/open-apis/im/v1/files` + `send_document` 发送。
- **远端 URL 下载**：必须经 `gateway.platforms.helpers.platform_http_client` 下载，自动享受 SSRF IP 与重定向校验。
- **独立发送器（`standalone.py`）**：实现 `async def standalone_send(pconfig, chat_id, message, *, thread_id=None, media_files=None, force_document=False, **kwargs) -> dict`，直接用 `lark_oapi.Client` 将 Cron 报告渲染为标准 Card 2.0 卡片投递（带标题、时间戳、预算拆卡与纯文本降级），保证无 Gateway 守护进程时 `hermes cron run` 与 `hermes send` 均正常工作。

---

## 5. 分阶段开发任务与验收标准

请研发 Agent（Antigravity）严格按以下 5 个 Phase 推进，每阶段完成后再进入下一阶段：

### Phase 1：插件骨架与最小收发闭环
- **交付物**：`plugin.yaml`、`pyproject.toml`、`__init__.py`、`config.py`、`transport.py`、`adapter.py`（基础收发）、`tests/test_manifest_and_register.py`。
- **核心任务**：
  1. 完成 Manifest v2 与 `register(ctx)`，确保 `__init__.py` 零重依赖导入。
  2. 实现 `FeishuCard2Adapter` 的 `connect` / `disconnect` / `send` / `get_chat_info`、`MessageDeduplicator`、`acquire_scoped_lock`。
  3. 跑通单聊、群聊 `@mention` 过滤与话题 `thread_id` 映射。
- **验收标准**：
  - `hermes plugins doctor . --ci` 通过（退出码 0）。
  - `hermes plugins validate .` 无错误且无 private-import 警告。
  - Mock 单测覆盖配置解析、多 Profile 凭据隔离、去重与群聊 `@mention` 过滤。

### Phase 2：CardKit v1 流式引擎与预算保护
- **交付物**：`card_budget.py`、`card_stream.py`、`card_builder.py`（流式卡与静态卡模板）、`tests/test_card_budget.py`、`tests/test_card_stream.py`。
- **核心任务**：
  1. 在 `adapter.py` 声明 `SUPPORTS_NATIVE_STREAMING = True` 并接入 `send_stream_frame` + 思考/工具 Hook。
  2. 实现建卡占位、节流正文流式更新、思考与工具折叠区、单卡 `sequence` 串行锁、关流 `summary` 必填处理。
  3. 实现 30 KB / 200 元素 / 5 Table 预算检查、Markdown-aware 拆卡、`/stop` 打断收尾与三级降级。
- **验收标准**：
  - 单测覆盖：`300309` / `99992402` / `9499` / `11310` 边界回归、超过 5 个表格自动转代码块、超 28 KB 拆卡不断裂 code fence、并发更新 `sequence` 严格递增、CardKit 异常自动降级到静态卡/文本。

### Phase 3：全量 Hermes 交互卡片与安全鉴权
- **交付物**：`card_actions.py`、完善 `card_builder.py`（审批/Clarify/模型选择器/Slash 确认模板）、`tests/test_card_actions.py`。
- **核心任务**：
  1. 覆写 `_send_exec_approval_prompt`、`send_clarify`、`send_model_picker`、`send_choice_picker`、`send_slash_confirm`。
  2. 在 `card_actions.py` 实现 3 秒内即时响应与全量 `gateway.approval_actor` 越权校验。
  3. 支持自定义 Card 2.0 按钮与 `form_value` 表单回传（正确使用 `context.open_message_id`）。
- **验收标准**：
  - 单测覆盖：群聊非授权用户点击审批/Clarify/选择器均被拦截且不改变状态；`approval_is_list_only` 为真时保持静默；按钮结算后卡片更新为不可重复点击终态；`form_value` 完整送达 `MessageEvent.text`。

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
  2. 编写 `scripts/feishu_smoke.py`，支持传入 `FEISHU_E2E_APP_ID` / `FEISHU_E2E_APP_SECRET` 与测试群 `chat_id`，一键验证：建卡流式打字机效果、思考/工具折叠、6 表格降级、长文拆卡、审批与表单回调、Cron 卡片发送。
- **验收标准**：
  - `ruff check .`、`mypy .`、`pytest -q` 全部通过。
  - `hermes plugins doctor . --ci` 与 `hermes plugins validate .` 全部通过。
  - 真实飞书测试群跑通 `feishu_smoke.py --scenario all`。

---

## 6. 给 Antigravity 的编码红线（务必遵守）

1. **严禁修改 Hermes 核心源码**，严禁导入未列入第 3 节的 `gateway.*` / `tools.*` / `hermes_cli.*` 内部模块。
2. **严禁裸用 `os.getenv` / `os.environ`** 读取飞书凭据或平台开关，统一走 `get_scoped_secret` / `extra_or_secret`。
3. **严禁在回调处理器里执行阻塞 I/O**：`card.action.trigger` 必须 3 秒内返回。
4. **严禁向活跃流式卡插入交互按钮**：审批、Clarify、选择器一律发独立卡片。
5. **严禁把运行时状态写进插件源码目录**：需要持久化时必须使用 `plugins.plugin_storage.plugin_data_dir("feishu-card2")`。
6. **严禁提交任何 `.env` 或真实凭据**：测试脚本仅从环境变量读取，并确保 `.gitignore` 生效。
