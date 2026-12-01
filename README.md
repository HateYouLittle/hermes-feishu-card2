# hermes-feishu-card2

面向 **Hermes Agent（v0.23+）** 的独立第三方飞书（Feishu / Lark）**Card JSON 2.0 + CardKit v1** 渠道插件项目。

本项目当前处于**设计定稿阶段（Design-Only）**，仅包含完整的开发实施方案与协议规范，供 Antigravity 等研发 Agent 直接按阶段落地编码与验证。

## 核心目标

1. **零侵入独立插件**：遵循 Hermes `kind: platform` 平台插件规范（`manifest_version: 2`），不修改任何 Hermes 核心源码，不导入私有内部模块，可通过 `hermes plugins validate` 与 `hermes plugins doctor`。
2. **全量适配飞书 Card 2.0**：
   - 使用 CardKit v1 流式接口替代 `im.v1.message.update`，彻底消除 20 次编辑上限（`230072`）与灰色“已编辑”标签。
   - 在单张流式卡片内聚合思考过程（`collapsible_panel`）、工具调用 Timeline 与正文输出，并内置 30 KB / 200 元素 / 5 Table 预算保护与三级降级。
   - 原生卡片化承载 Hermes 的高危命令审批、Clarify 澄清提问、模型/选项选择器、Slash 确认命令与自定义表单（`form_value`）回传。
   - 支持单聊、群聊（`@mention` 策略）、话题回复、多模态附件以及脱离 Gateway 进程的 Cron / `hermes send` 独立投递。

## 文档导航

| 文档 | 内容说明 |
| --- | --- |
| [`docs/development-plan.md`](docs/development-plan.md) | 完整开发实施方案：系统架构、目录规划、Hermes 公开 API 契约、状态机、分阶段任务拆解（Phase 1–5）与验收清单 |
| [`docs/card-protocol-spec.md`](docs/card-protocol-spec.md) | 飞书 CardKit v1 与 Card JSON 2.0 协议规范：API 调用序列、硬约束预算表、已验证错误码处理与 6 类标准卡片模板 |

## 交给 Antigravity 开工前的说明

- 请严格按 [`docs/development-plan.md`](docs/development-plan.md) 中的 Phase 顺序推进，每完成一个 Phase 先跑通对应单测与 `hermes plugins doctor` / `hermes plugins validate`，再进入下一阶段。
- 严禁在代码中硬编码任何凭据或使用 `os.getenv` 读取平台密钥；所有凭据必须走 Hermes 的 `get_scoped_secret` / `extra_or_secret` 以兼容多 Profile 复用网关。
- 严禁修改 Hermes 安装目录源码；若在接入过程中发现 Hermes 公开接口缺失，请先记录并提报，不要私自 monkey-patch。
