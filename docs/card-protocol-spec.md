# 飞书 CardKit v1 与 Card JSON 2.0 协议及模板规范

本规范是 `card_stream.py`、`card_builder.py`、`card_budget.py` 与 `card_actions.py` 的唯一协议参考，固化了经实测验证的飞书 OpenAPI 报文结构、频控硬约束与错误处理策略。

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

> 所有 CardKit 写接口均要求 `sequence` 为单卡严格递增的正整数（1, 2, 3...），且建议附带 `uuid`（`uuid4()`）实现幂等重试。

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
  - `"config": { "streaming_mode": true, "update_multi": true, "streaming_config": { "print_frequency_ms": { "default": 50 }, "print_step": { "default": 2 }, "print_strategy": "fast" } }`
- **返回值**：`data.card_id`（单个 `card_id` 仅支持发送一次，有效期 14 天）。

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

### Step 3：流式更新文本与状态元素
- **正文增量流式更新**：`PUT /open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content`
  ```json
  {
    "content": "<当前累计或增量文本，按接口契约保持一致>",
    "sequence": 2,
    "uuid": "a0d69e20-1dd1-458b-9525-dfeca4015204"
  }
  ```
- **整元素替换**（适用于思考区、工具进度区更新，流式开启期间可用）：`PUT /open-apis/cardkit/v1/cards/:card_id/elements/:element_id`
- **删除占位元素**（首段正文到达后移除“思考中”提示）：`DELETE /open-apis/cardkit/v1/cards/:card_id/elements/:element_id`
  - **关键坑点**：`sequence` 必须放在 **Request Body** 中，不能放 Query String（否则报 `9499 Missing required parameter: Sequence`）。

### Step 4：关闭流式模式并定稿
- **Endpoint**：`PATCH /open-apis/cardkit/v1/cards/:card_id/settings`
- **Request Body**：
  ```json
  {
    "settings": "{\"config\":{\"streaming_mode\":false},\"summary\":{\"content\":\"<消息列表摘要，建议截取前 60 字>\"}}",
    "sequence": 99,
    "uuid": "b1e79e20-1dd1-458b-9525-dfeca4015205"
  }
  ```
- **关键坑点**：`settings` 是 **JSON 字符串**，且关闭流式时**必须包含 `summary.content`**，否则飞书必报 `99992402 field validation failed`。

---

## 3. 平台硬约束与高频错误码对照表

| 约束 / 错误码 | 触发原因 | 必须落实的工程处理 |
| --- | --- | --- |
| 请求体上限 **30 KB** | 卡片 JSON 请求体过大（含标签与转义） | `card_budget.py` 以 **28 KB** 为软上限，超限按 Markdown 段落/代码块边界自动拆卡 |
| 单卡最多 **200 元素** | 过多工具块、按钮或嵌套容器（容器最多嵌套 5 层） | 软上限设为 **180 元素**；历史工具调用合并为紧凑摘要行，超限封存旧卡并新开续答卡 |
| `11310` (`card table number over limit`) | 单卡 Markdown 表格超过 **5 个** | 渲染前扫描表格数，第 6 个起自动降级为代码块 |
| 单卡 **10 QPS** / 群聊 **5 QPS** | 高频透传 LLM Token Delta | 按 `card_id` 加串行锁 + 200ms 正文节流 + 1000ms 思考/工具合并窗口 |
| `300309` (`streaming mode is closed`) | 建卡时未设 `streaming_mode: true` 或已关流后继续追加 | 建卡强制开启 `streaming_mode: true`；关流或打断后状态机置 `CLOSED`，丢弃滞后帧 |
| `99992402` (`field validation failed`) | `PATCH /settings` 缺少 `summary` 或 JSON 字段不合法 | 关流工具函数强制注入非空 `summary.content` 与 `uuid4` |
| `9499` (`Missing required parameter: Sequence`) | `DELETE /elements/:id` 把 `sequence` 放到了 URL query | 统一通过 JSON Body 传递 `sequence` |
| `230072`（消息编辑超 20 次） | 误用 `im.v1.message.update` 做流式输出 | 主路径完全走 CardKit v1；仅在非流式降级时发静态卡，不循环 edit |
| `99992354`（非法 `open_message_id`） | 回调中误把 `action.token` 当成回复目标 `message_id` | 回复锚点严格取 `event.context.open_message_id`，为空则直接发新消息 |
| 回调 **3 秒超时** / 流式交互冲突 | 回调同步阻塞，或在 `streaming_mode=true` 时触发交互 | 回调立即返回 Toast ACK；审批/Clarify/选择器一律独立发卡，不与流式卡混用 |

---

## 4. 六类标准 Card JSON 2.0 模板规范

所有卡片均使用 `"schema": "2.0"`，且全局设置 `"update_multi": true`。

### 4.1 流式对话卡（Streaming Reply Card）
元素 ID 约定（固定命名便于 CardKit 精准定位）：
- `status_placeholder`：`markdown`（建卡初始占位，如 `⏳ 正在思考…`，首字到达后删除或替换）
- `thinking_panel`：`collapsible_panel`（默认折叠，内含 `thinking_md` 展示推理过程）
- `tools_panel`：`collapsible_panel`（默认折叠，内含 `tools_md` 展示工具名称、耗时、状态图标）
- `md_body`：`markdown`（主正文流式输出区）
- `footer_note`：`markdown`（定稿后可选展示模型名、耗时与 Token 摘要，灰色小字）

最小建卡骨架：

```json
{
  "schema": "2.0",
  "config": {
    "wide_screen_mode": true,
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
        "tag": "collapsible_panel",
        "element_id": "thinking_panel",
        "expanded": false,
        "header": {
          "title": { "tag": "plain_text", "content": "思考与工具过程" }
        },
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

### 4.2 高危命令审批卡（Exec Approval Card）
- **独立卡片**（`streaming_mode: false`），顶部 `header` 使用 `orange` / `red` 警示模板。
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
- 结算后通过回调响应或 `im.v1.message.patch` 将卡片替换为终态（移除按钮，显示审批人、决策与时间）。

### 4.3 Clarify 澄清提问卡（Clarify Card）
- **独立卡片**，展示问题正文与选项按钮列表。
- 单选模式：每个选项一个按钮，`value` 携带 `{"hermes_route": "clarify", "clarify_id": "...", "choice_index": 0}`；额外附带“其他（自定义回复）”按钮（`action: "custom_text"`，触发 `mark_awaiting_text`）。
- 多选模式：使用 Card 2.0 `form` 容器 + 复选/多选组件 + 提交按钮，从 `action.form_value` 读取选中集合并汇总结算。

### 4.4 模型 / 选项选择器卡（Model & Choice Picker Card）
- **独立卡片**，结合 `list_session_model_picker_providers` 渲染当前 Provider 与模型分页按钮（或 `select_static` 下拉选择）。
- `value` 携带 `{"hermes_route": "picker", "picker_id": "...", "provider": "...", "model": "...", "page": 1}`。
- 切换分页时直接在回调内返回刷新后的卡片 JSON；选中确认后结算并更新为终态摘要。

### 4.5 Slash 命令确认卡（Slash Confirm Card）
- 适用于 `/new`、`/reset`、`/undo` 等破坏性或状态切换命令。
- 按钮携带 `{"hermes_route": "slash_confirm", "confirm_id": "...", "decision": "confirm|cancel"}`，经 `slash_confirm_refusal` 校验后结算。

### 4.6 Cron 与独立投递卡（Cron / Standalone Delivery Card）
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
1. 若 `action_value.get("hermes_route")` 命中 `approval` / `clarify` / `picker` / `slash_confirm`，走对应内置状态机与 `gateway.approval_actor` 鉴权。
2. 否则视为**自定义交互卡片 / 表单提交**：
   - 将 `action_tag`、`action_value`、`form_value` 序列化为普通文本消息（如 `[Feishu Card Action] tag=button value={...} form_value={...}`，**禁止以 `/` 开头**）。
   - 构造 `MessageEvent(text=..., message_type=MessageType.TEXT, message_id=open_message_id or "")` 投递给 `self.handle_message(event)`。
   - 同步返回轻量 Toast（如“已提交给 Hermes 处理”），确保 3 秒内完成 ACK。
