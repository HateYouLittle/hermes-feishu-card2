# 飞书 CardKit v1 与 Card JSON 2.0 协议及模板规范

> **状态**：v1.2 协议核验修订版（已对齐飞书官方文档与 Hermes 宿主契约）

本规范是 `card_stream.py`、`card_builder.py`、`card_budget.py` 与 `card_actions.py` 的唯一协议参考，固化了经官方文档与实测验证的飞书 OpenAPI 报文结构、频控硬约束与错误处理策略。

---

## 1. 飞书应用前置权限与订阅清单

在飞书开放平台（`open.feishu.cn` 或 `open.larksuite.com`）创建企业自建应用并开启**机器人能力**后，需配置：

### 1.1 必备权限（Scopes）
- `im:message` / `im:message:send_as_bot`（发送与回复消息）
- `im:message.p2p_msg:readonly`（接收单聊消息）
- `im:message.group_at_msg:readonly`（接收群聊 `@机器人` 消息）
- `im:resource`（上传/下载图片与文件资源）
- `cardkit:card:write`（**核心**：创建、流式更新、修改配置与更新 CardKit 卡片实体）
- `cardkit:card:read`（可选，读取卡片实体状态）

### 1.2 事件与回调订阅（选择 WebSocket 长连接模式）
- **事件订阅**：`im.message.receive_v1`
- **回调订阅**（注意在「回调配置」标签页而非「事件订阅」标签页）：`card.action.trigger`

---

## 2. CardKit v1 流式更新 4 步标准调用链

> 所有 CardKit 写接口均要求 `sequence` 为单卡严格递增的正整数（1, 2, 3...，int32 范围），并建议附带 `uuid`（`uuid4()`，1–64 字符）实现幂等重试。

### Step 1：创建流式卡片实体
- **Endpoint**：`POST /open-apis/cardkit/v1/cards`
- **Request Body**：
  ```json
  {
    "type": "card_json",
    "data": "<下方 Card JSON 2.0 字符串>"
  }
  ```
- **关键必填项**：卡片 JSON 内必须同时包含：
  - `"schema": "2.0"`
  - `"config": { "width_mode": "fill", "update_multi": true, "streaming_mode": true, "streaming_config": { "print_frequency_ms": { "default": 50 }, "print_step": { "default": 2 }, "print_strategy": "fast" } }`
  - **严禁**包含已废弃的 `"wide_screen_mode": true`（在 Schema 2.0 中会触发 `230099`）。
- **返回值**：`data.card_id`（1–20 字符；单个 `card_id` 仅支持发送一次，有效期 14 天）。

### Step 2：发送卡片消息（绑定实体）
- **Endpoint**：
  - 普通发送：`POST /open-apis/im/v1/messages?receive_id_type=chat_id`
  - 话题/引用回复：`POST /open-apis/im/v1/messages/:message_id/reply`
- **Request Body**：
  ```json
  {
    "receive_id": "oc_xxxxxxxx",
    "msg_type": "interactive",
    "content": "{\"type\":\"card\",\"data\":{\"card_id\":\"7355xxxxxxxx\"}}"
  }
  ```
- **实测提示**：对 CardKit 实体消息调用 `GET /im/v1/messages/:id` 时，接口返回降级占位文案（如“请升级客户端查看”）属飞书正常行为，不能据此判定发送失败。

### Step 3：流式更新文本与动态元素
- **正文流式更新（全量累计文本）**：`PUT /open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content`
  ```json
  {
    "content": "<当前分段的全量累计文本，严禁只传增量 delta>",
    "sequence": 2,
    "uuid": "a0d69e20-1dd1-458b-9525-dfeca4015204"
  }
  ```
  - **官方打字机机制**：客户端检查“旧文本是否为新文本的前缀子串”——若是，则在末尾以打字机动画追加新增部分；若前缀不同，则直接全量替换（无打字机动画）。**若误传增量 delta，前文会被直接覆盖丢失！**
  - **分段拆卡游标**：触发 28 KB 拆卡（`ROLLOVER`）后，新卡必须只传 `full_text[segment_start_offset:]`，避免新卡第一帧再次超限。
  - **代码块渲染约束**：官方明确要求，如果 `content` 包含代码块，**必须去除代码块前后的多余空格**，否则可能导致代码块渲染失败。
- **动态插入元素**（按需插入 `thinking_panel` / `footer_note`）：`POST /open-apis/cardkit/v1/cards/:card_id/elements`
  - 请求体需包含：`type`（`insert_before` / `insert_after` / `append`）、`target_element_id`、`elements`（组件数组序列化后的 **JSON 字符串**）、`sequence`、`uuid`。
- **更新组件属性/局部替换**（如更新折叠面板标题/展开态）：`PATCH /open-apis/cardkit/v1/cards/:card_id/elements/:element_id`（`partial_element`）；**整组件替换**：`PUT /open-apis/cardkit/v1/cards/:card_id/elements/:element_id`（`element`）。注意：`thinking_md`、`tools_md` 等 `markdown`/`plain_text` 子组件的文本更新，优先直接使用 `PUT .../elements/:element_id/content`。
- **删除占位/空元素**（首段正文到达后移除 `status_placeholder`）：`DELETE /open-apis/cardkit/v1/cards/:card_id/elements/:element_id`
  - **关键坑点**：`sequence` 必须放在 **Request Body** 中，不能放 URL Query String（否则报 `9499 Missing required parameter: Sequence`）。

### Step 4：关闭流式模式并定稿
- **Endpoint**：`PATCH /open-apis/cardkit/v1/cards/:card_id/settings`
- **Request Body**：
  ```json
  {
    "settings": "{\"config\":{\"streaming_mode\":false,\"summary\":{\"content\":\"<消息列表摘要，建议截取前 60 字>\"}}}",
    "sequence": 99,
    "uuid": "b1e79e20-1dd1-458b-9525-dfeca4015205"
  }
  ```
- **关键坑点**：`settings` 是 **JSON 字符串**，且 `summary.content` **必须嵌套在 `config` 内**（关闭流式时不能为空，否则飞书必报 `99992402 field validation failed`，或导致会话列表长期停留在“正在生成回复…”）。

---

## 3. 平台硬约束与高频错误码对照表

| 约束 / 错误码 | 触发原因 | 必须落实的工程处理 |
| --- | --- | --- |
| `230099` (`parse card json err`) | Schema 2.0 卡片中混用了 1.0 的 `wide_screen_mode` 或非法结构 | Schema 2.0 统一用 `width_mode: "fill"`，严禁出现 `wide_screen_mode` |
| `200860` / 请求体上限 **30 KB** | 卡片 JSON 请求体过大（含标签与转义） | `card_budget.py` 以 **28 KB** 为软上限，超限按 Markdown 边界自动拆卡 |
| 单卡最多 **200 元素** / 嵌套 5 层 | 过多工具块、按钮或嵌套容器；`collapsible_panel` 内嵌 `form` | 软上限 **180 元素**；历史工具合并为摘要行；禁止在折叠面板内嵌 `form` |
| `element_id` 格式约束 | 含非法字符、非字母开头或超过 **20 字符** | 统一正则校验 `^[a-zA-Z][a-zA-Z0-9_]{0,19}$` |
| `11310` (`card table number over limit`) | 单卡 Markdown 表格超过 **5 个** | 渲染前扫描表格数，第 6 个起自动降级为代码块 |
| 单卡 **10 QPS** / 群聊 **5 QPS** | 高频透传 LLM Token Delta | 按 `card_id` 加串行锁 + 200ms 正文节流 + 1000ms 思考/工具合并窗口 |
| `200850` (`Card streaming timeout`) | 长工具/慢推理轮次导致飞书自动关闭流式模式 | 优先尝试一次 `PATCH /settings` 重开 `streaming_mode: true`；失败则 `ROLLOVER` 封存旧卡并新开续答卡 |
| `200810`（卡片正在交互中） | 卡片交互回调进行中尝试流式更新 | 审批/Clarify/选择器一律独立发卡，不与流式卡混用；若遇 `200810` 则退避重试或转新卡 |
| `300302` (`update_multi is false`) | 流式模式下未设 `update_multi: true` | 建卡与更新强制设置 `"update_multi": true` |
| `300309` (`Card streaming closed`) | 建卡未开 `streaming_mode: true` 或关流后滞后帧继续写入 | 建卡强制开启 `streaming_mode: true`；关流或打断后状态机置 `CLOSED` 丢弃滞后帧 |
| `300317`（`sequence` 未连续递增） | 并发写同一张卡导致 `sequence` 乱序或重复 | 单卡强串行 `asyncio.Lock` + 单调递增整数计数器 |
| `99992402` (`field validation failed`) | `PATCH /settings` 缺少 `summary` 或 JSON 字段不合法 | 关流函数强制注入非空 `summary.content` 与 `uuid4` |
| `9499` (`Missing required parameter: Sequence`) | `DELETE /elements/:id` 把 `sequence` 放到了 URL query | 统一通过 JSON Body 传递 `sequence` |
| `230072`（消息编辑超 20 次） | 误用 `im.v1.message.update` 做流式输出 | 主路径完全走 CardKit v1；非流式降级只发静态卡，不循环 edit |
| `99992354`（非法 `open_message_id`） | 回调中误把 `action.token` 当成回复目标 `message_id` | 回复锚点严格取 `event.context.open_message_id`，为空则直接发新消息 |
| 回调 **3 秒超时** | 回调处理器同步阻塞或未及时回写响应帧 | 3 秒内同步返回 `P2CardActionTriggerResponse`（Toast 或终态卡片替换），耗时逻辑异步执行 |

---

## 4. 六类标准 Card JSON 2.0 模板规范

所有卡片均使用 `"schema": "2.0"`，全局配置 `"width_mode": "fill"` 与 `"update_multi": true`；所有 `element_id` 严格控制在 20 字符以内。

### 4.1 流式对话卡（Streaming Reply Card，走 CardKit v1）

元素 ID 约定（全部 `<= 20` 字符，且与下方结构严格一致）：
- `status_placeholder`（18 字符）：建卡初始占位 `markdown`，首段正文到达后通过 `DELETE` 移除
- `md_body`（7 字符）：主正文流式输出 `markdown`（**唯一必选主区**）
- `thinking_panel`（14 字符，**按需动态插入**）：仅在收到思考或工具事件时通过 `POST /elements` 插入到 `md_body` 之前，内部包含 `thinking_md`（11 字符）与 `tools_md`（8 字符）
- `footer_note`（11 字符，**定稿按需插入**）：流结束后可选插入模型名、耗时与 Token 摘要（灰色小字）

最小建卡骨架（无多余空折叠框，避免污染简单问答）：

```json
{
  "schema": "2.0",
  "config": {
    "width_mode": "fill",
    "update_multi": true,
    "streaming_mode": true,
    "streaming_config": {
      "print_frequency_ms": { "default": 50 },
      "print_step": { "default": 2 },
      "print_strategy": "fast"
    }
  },
  "body": {
    "elements": [
      {
        "tag": "markdown",
        "element_id": "status_placeholder",
        "content": "⏳ 正在理解你的请求…"
      },
      {
        "tag": "markdown",
        "element_id": "md_body",
        "content": ""
      }
    ]
  }
}
```

按需动态插入的 `thinking_panel` 组件结构（注意：`collapsible_panel` 内部禁止嵌套 `form` 组件）：

```json
{
  "tag": "collapsible_panel",
  "element_id": "thinking_panel",
  "expanded": false,
  "header": {
    "title": { "tag": "plain_text", "content": "思考与工具过程" },
    "vertical_align": "center",
    "icon": {
      "tag": "standard_icon",
      "token": "down-small-ccm_outlined",
      "size": "16px 16px"
    },
    "icon_position": "right",
    "icon_expanded_angle": -180
  },
  "border": {
    "color": "grey",
    "corner_radius": "5px"
  },
  "vertical_spacing": "8px",
  "padding": "8px 8px 8px 8px",
  "elements": [
    {
      "tag": "markdown",
      "element_id": "thinking_md",
      "content": ""
    },
    {
      "tag": "markdown",
      "element_id": "tools_md",
      "content": ""
    }
  ]
}
```

### 4.2 高危命令审批卡（Exec Approval Card，走静态 Card 2.0）
- **发送通道**：通过 `im.v1.message.create` 发送**独立静态 Card JSON 2.0**（不走 CardKit 流式实体，避免交互与流式冲突），顶部 `header` 使用 `orange` / `red` 警示模板。
- 完整展示待执行命令（代码块）与触发原因，满足 Hermes `send_exec_approval` 解除 Deny-only 标记的要求。
- 按钮 `value` 统一协议：
  ```json
  {
    "hermes_route": "approval",
    "request_id": "<approval_request_id>",
    "session_key": "<session_key>",
    "choice": "once"
  }
  ```
- 提供 4 个标准按钮：`允许一次`（`once`，`primary`）、`本会话允许`（`session`，`default`）、`始终允许`（`always`，`default`）、`拒绝`（`deny`，`danger`）。
- **终态更新**：在 `card.action.trigger` 回调响应（`P2CardActionTriggerResponse`）中**直接同步返回无按钮的终态 Card JSON 2.0**（标注审批人、决策与时间）；仅在异步后续需要补充结果时才回退到 `im.v1.message.patch`。

### 4.3 Clarify 澄清提问卡（Clarify Card，走静态 Card 2.0）
- **独立静态卡片**，展示问题正文与选项按钮列表。
- 单选模式：每个选项一个按钮，`value` 携带 `{"hermes_route": "clarify", "clarify_id": "...", "choice_index": 0}`；额外附带“其他（自定义回复）”按钮（`action: "custom_text"`，触发 `mark_awaiting_text`）。
- 多选模式：使用 Card 2.0 `form` 容器（位于卡片顶层 `body.elements`，不可放进 `collapsible_panel`）+ 复选/多选组件 + 提交按钮，从 `action.form_value` 读取选中集合并汇总结算，回调响应同步替换为已作答终态卡。

### 4.4 模型 / 选项选择器卡（Model & Choice Picker Card，走静态 Card 2.0）
- **独立静态卡片**，由 `GatewayRunner` 调用 `send_model_picker(chat_id, providers, current_model, current_provider, session_key, on_model_selected, ...)` 或 `send_choice_picker(...)` 触发，渲染当前 Provider 与模型分页按钮（或 `select_static` 下拉选择）。
- `value` 携带 `{"hermes_route": "picker", "picker_id": "...", "provider": "...", "model": "...", "page": 1}`。
- 切换分页或确认选择时，均在回调响应中直接同步返回更新后的 Card JSON 2.0；实际切换调用宿主传入的异步 `on_model_selected` / `on_choice_selected` 回调完成。

### 4.5 Slash 命令确认卡（Slash Confirm Card，走静态 Card 2.0）
- 主要用于 `/reload-mcp` 等需二次确认的高影响操作（`once` / `always` / `cancel`），涉及非公开白名单的 `tools.slash_confirm`。
- v0.1 保留向后兼容与特性探测设计，未获取宿主公开确认回调时自动沿用 Hermes 原生文本确认路径，绝不触发私有导入告警。

### 4.6 Cron 与独立投递卡（Cron / Standalone Delivery Card，走静态 Card 2.0）
- 顶部 `header` 标注任务名称与执行时间（`blue` / `green` / `red` 按成功或失败区分）。
- 正文经过 `card_budget.py` 检查与拆卡；若附带媒体文件，先上传文件再补充附件消息。

---

## 5. `card.action.trigger` 回调报文解析规范

回调处理器在 `card_actions.py` 中统一提取以下字段：
- `clicker_id`: `event.operator.open_id`
- `chat_id`: `event.context.open_chat_id`
- `open_message_id`: `event.context.open_message_id`（**唯一合法的回复锚点**）
- `action_tag`: `event.action.tag`
- `action_value`: `event.action.value`（`dict`）
- `form_value`: `event.action.form_value`（`dict | None`，Card 2.0 表单输入）

路由优先级：
1. 若 `action_value.get("hermes_route")` 命中 `approval` / `clarify` / `picker` / `slash_confirm`，走对应内置状态机与 `gateway.approval_actor` 鉴权，并优先在 `P2CardActionTriggerResponse` 中同步返回更新后的卡片 JSON。
2. 否则视为**自定义交互卡片 / 表单提交**：
   - 将 `action_tag`、`action_value`、`form_value` 序列化为普通文本消息（如 `[Feishu Card Action] tag=button value={...} form_value={...}`，**禁止以 `/` 开头**）。
   - 构造 `MessageEvent(text=..., message_type=MessageType.TEXT, message_id=open_message_id or "")` 投递给 `self.handle_message(event)`。
   - 同步返回轻量 Toast（如“已提交给 Hermes 处理”），确保 3 秒内完成 ACK。
