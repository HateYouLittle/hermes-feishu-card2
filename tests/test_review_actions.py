"""Review fixes for card callbacks, card builders, setup and test isolation (stdlib unittest).

These cases drive the real Hermes core clarify registry (``approval.clarify_gateway``) and
decoder (``tools.clarify_tool``) instead of patching ``resolve_gateway_clarify``, so the wire
format the plugin submits is checked against the contract core actually parses.
"""
from __future__ import annotations

import importlib.util
import json
import os
import sys
import types
import unittest
import uuid
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]
TESTS = Path(__file__).resolve().parent
if str(TESTS) not in sys.path:
    sys.path.insert(0, str(TESTS))
if "hermes_feishu_card2" not in sys.modules:
    spec = importlib.util.spec_from_file_location(
        "hermes_feishu_card2", ROOT / "__init__.py", submodule_search_locations=[str(ROOT)]
    )
    mod = importlib.util.module_from_spec(spec)
    sys.modules["hermes_feishu_card2"] = mod
    spec.loader.exec_module(mod)

from _env_isolation import clear_hermes_session_env
from approval import clarify_gateway as cg
from gateway.config import PlatformConfig
from gateway.platforms.base import ExecApprovalPrompt
from gateway.platforms.base_exec_approval import (
    approval_timeout_seconds,
    ea_smart_deny_line_text,
    format_approval_deadline_line,
)
from hermes_feishu_card2 import card_builder as cb
from hermes_feishu_card2.adapter import FeishuCard2Adapter
from hermes_feishu_card2.transport import FeishuApiResult
from tools.clarify_tool import _clean_answer, _result

CHAT = "oc_group_1"
OWNER = "ou_owner_1"


def _trigger(value, *, form=None, clicker=OWNER, chat=CHAT, message_id="om_sent"):
    return types.SimpleNamespace(
        event=types.SimpleNamespace(
            operator=types.SimpleNamespace(open_id=clicker),
            context=types.SimpleNamespace(open_chat_id=chat, open_message_id=message_id),
            action=types.SimpleNamespace(tag="button", value=value, form_value=form, name=""),
        )
    )


def _adapter():
    tr = MagicMock()
    tr.ensure_client = MagicMock()
    for name in ("send_message", "reply_message", "patch_message"):
        setattr(tr, name, AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={"message_id": "om_sent"})))
    cfg = PlatformConfig(
        enabled=True,
        extra={
            "app_id": "cli_x",
            "app_secret": "sec_x",
            "allowed_users": [OWNER, "ou_member_2"],
            "group_allowed_chats": [CHAT],
        },
    )
    adapter = FeishuCard2Adapter(cfg, get_plugin_config=lambda _k, d=None: d, transport=tr)
    adapter.handle_message = AsyncMock()
    return adapter, tr


def _sent_card(tr) -> dict:
    call = tr.send_message.await_args or tr.reply_message.await_args
    return json.loads(next(a for a in call.args if isinstance(a, str) and a.startswith("{")))


def _markdown_contents(node) -> list[str]:
    found: list[str] = []
    if isinstance(node, list):
        for item in node:
            found.extend(_markdown_contents(item))
    elif isinstance(node, dict):
        if node.get("tag") == "markdown":
            found.append(str(node.get("content") or ""))
        for val in node.values():
            if isinstance(val, (list, dict)):
                found.extend(_markdown_contents(val))
    return found


class _CoreClarifyCase(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        clear_hermes_session_env(self)

    def _register(self, question, choices, *, multi=False):
        cid = f"rv_{uuid.uuid4().hex[:8]}"
        entry = cg.register(cid, f"sk_{cid}", question, choices, multi_select=multi, authority={})
        self.addCleanup(cg._entries.pop, cid, None)
        self.addCleanup(cg._session_index.pop, f"sk_{cid}", None)
        return cid, entry


class TestMultiSelectClarifyContract(_CoreClarifyCase):
    async def test_multi_select_from_pending_entry_renders_form_and_submits_json_array(self) -> None:
        adapter, tr = _adapter()
        choices = ["dev (Recommended)", "prod, eu"]
        cid, entry = self._register("Pick envs", choices, multi=True)
        # Core passes only thread metadata; the multi-select flag lives on the pending entry.
        await adapter.send_clarify(CHAT, "Pick envs", choices, cid, entry.session_key, metadata={"thread_id": None})
        card = _sent_card(tr)
        self.assertIn("form", [el["tag"] for el in card["body"]["elements"]])
        opts = card["body"]["elements"][1]["elements"][0]["options"]
        picked = [o["value"] for o in opts]

        resp = adapter._on_card_action(
            _trigger(
                {"hermes_route": "clarify", "clarify_id": cid, "mode": "multi_form"},
                form={"clarify_choices": picked, "clarify_custom_text": "canary"},
            )
        )
        self.assertEqual(resp.toast.type, "success")
        self.assertEqual(json.loads(entry.response), ["dev (Recommended)", "prod, eu", "canary"])
        self.assertEqual(_clean_answer(entry.response, True), ["dev", "prod, eu", "canary"])


class TestDuplicateClickKeepsResultCard(_CoreClarifyCase):
    async def test_duplicate_clarify_click_returns_same_resolved_card(self) -> None:
        adapter, _tr = _adapter()
        cid, entry = self._register("Deploy?", ["yes", "no"])
        await adapter.send_clarify(CHAT, "Deploy?", ["yes", "no"], cid, entry.session_key)
        value = {"hermes_route": "clarify", "clarify_id": cid, "mode": "single", "choice_index": 0,
                 "choice_label": "yes", "choice_value": "yes"}
        first = adapter._on_card_action(_trigger(value))
        second = adapter._on_card_action(_trigger(value, clicker="ou_member_2"))
        self.assertEqual(first.card.data["header"]["template"], "green")
        self.assertIsNotNone(second.card)
        self.assertEqual(second.card.data, first.card.data)
        self.assertEqual(entry.response, "yes")

    async def test_duplicate_approval_click_returns_same_resolved_card(self) -> None:
        adapter, _tr = _adapter()
        prompt = ExecApprovalPrompt(
            chat_id=CHAT, session_key="sk_dup", text="t",
            actions=[("Allow once", "once", "primary"), ("Deny", "deny", "danger")],
            command="rm -rf /tmp/x", description="d", smart_denied=False, request_id="req_dup",
        )
        await adapter._send_exec_approval_prompt(prompt)
        value = {"hermes_route": "approval", "request_id": "req_dup", "session_key": "sk_dup", "choice": "once"}
        with (
            patch("hermes_feishu_card2.card_actions.approval_refusal", return_value=None),
            patch("hermes_feishu_card2.card_actions.resolve_gateway_approval_card", side_effect=[1, 0]),
        ):
            first = adapter._on_card_action(_trigger(value))
            second = adapter._on_card_action(_trigger(value))
        self.assertEqual(first.card.data["header"]["template"], "green")
        self.assertIsNotNone(second.card)
        self.assertEqual(second.card.data, first.card.data)

    async def test_duplicate_picker_click_returns_same_resolved_card(self) -> None:
        adapter, tr = _adapter()
        await adapter.send_choice_picker(
            CHAT, "Reasoning", [{"value": "low", "label": "Low"}, {"value": "high", "label": "High"}], "sk_p", None
        )
        card = _sent_card(tr)
        picker_id = card["body"]["elements"][1]["columns"][0]["elements"][0]["value"]["picker_id"]
        value = {"hermes_route": "picker", "picker_id": picker_id, "action_kind": "select", "value": "high"}
        first = adapter._on_card_action(_trigger(value))
        second = adapter._on_card_action(_trigger(value))
        self.assertEqual(first.card.data["header"]["template"], "green")
        self.assertIsNotNone(second.card)
        self.assertEqual(second.card.data, first.card.data)

    async def test_cached_result_is_not_served_to_another_chat(self) -> None:
        adapter, _tr = _adapter()
        cid, entry = self._register("Deploy?", ["yes", "no"])
        await adapter.send_clarify(CHAT, "Deploy?", ["yes", "no"], cid, entry.session_key)
        value = {"hermes_route": "clarify", "clarify_id": cid, "mode": "single", "choice_index": 0}
        adapter._on_card_action(_trigger(value))
        other = adapter._on_card_action(_trigger(value, chat="oc_other"))
        self.assertIsNone(other.card)


class TestSingleChoiceUsesServerSideChoice(_CoreClarifyCase):
    async def test_long_choice_answer_is_full_pending_choice(self) -> None:
        adapter, tr = _adapter()
        long_choice = "option " + "x" * 300
        choices = [mark for mark in (long_choice + " (Recommended)", "short")]
        cid, entry = self._register("Q", choices)
        await adapter.send_clarify(CHAT, "Q", choices, cid, entry.session_key)
        btn = _sent_card(tr)["body"]["elements"][1]["columns"][0]["elements"][0]
        resp = adapter._on_card_action(_trigger(btn["value"]))
        self.assertEqual(resp.toast.type, "success")
        self.assertEqual(entry.response, choices[0])
        norm = [{"qid": "q0", "question": "Q", "choices": choices, "choices_offered": [long_choice, "short"],
                 "multi_select": False}]
        result = json.loads(_result(norm, {"answers": {"q0": entry.response}, "outcome": "submitted"}))
        self.assertEqual(result["responses"][0]["user_response"], long_choice)

    async def test_out_of_range_choice_index_is_rejected(self) -> None:
        adapter, _tr = _adapter()
        cid, entry = self._register("Q", ["a", "b"])
        await adapter.send_clarify(CHAT, "Q", ["a", "b"], cid, entry.session_key)
        resp = adapter._on_card_action(
            _trigger({"hermes_route": "clarify", "clarify_id": cid, "mode": "single", "choice_index": 7,
                      "choice_label": "forged"})
        )
        self.assertEqual(resp.toast.type, "warning")
        self.assertIsNone(entry.response)


class TestSetupWizardKeepsHomeChannel(unittest.TestCase):
    def _run(self, csvs):
        saved: dict[str, str] = {}
        offered: list[tuple] = []
        prompts = iter(["cli_x", "sec_x"])
        csv_iter = iter(csvs)
        with (
            patch("hermes_feishu_card2.setup_wizard.print_setup_header"),
            patch("hermes_feishu_card2.setup_wizard.print_info"),
            patch("hermes_feishu_card2.setup_wizard.print_success"),
            patch("hermes_feishu_card2.setup_wizard.print_warning"),
            patch("hermes_feishu_card2.setup_wizard.prompt", side_effect=lambda *_a, **_k: next(prompts)),
            patch("hermes_feishu_card2.setup_wizard.prompt_choice", return_value=0),
            patch("hermes_feishu_card2.setup_wizard.prompt_csv", side_effect=lambda *_a, **_k: next(csv_iter)),
            patch("hermes_feishu_card2.setup_wizard.save_env_values", side_effect=lambda **kw: saved.update(kw)),
            patch("hermes_feishu_card2.setup_wizard.offer_home_channel", side_effect=lambda *a: offered.append(a)),
        ):
            from hermes_feishu_card2.setup_wizard import interactive_setup

            interactive_setup(language="en")
        return saved, offered

    def test_rerun_without_chat_id_never_offers_blank_home_channel(self) -> None:
        saved, offered = self._run(["ou_1", ""])
        self.assertNotIn("FEISHU_CARD2_HOME_CHANNEL", saved)
        self.assertEqual([a for a in offered if not a[1]], [])

    def test_single_group_chat_is_offered_as_home_channel(self) -> None:
        _saved, offered = self._run(["ou_1", "oc_home"])
        self.assertEqual([a[1] for a in offered], ["oc_home"])


class TestUntrustedTextIsEscaped(unittest.TestCase):
    EVIL = "hi <at id=all></at> [x](https://evil.example)"

    def _assert_safe(self, card: dict) -> None:
        # Header titles are plain_text (never parsed); every markdown element must be neutralized.
        text = "\n".join(_markdown_contents(card))
        self.assertTrue(text)
        self.assertNotIn("<at", text)
        self.assertNotIn("](https://evil.example)", text)

    def test_clarify_question_and_answer(self) -> None:
        self._assert_safe(cb.build_clarify_card("c1", self.EVIL, ["a"]))
        self._assert_safe(cb.build_clarify_card("c2", self.EVIL, ["a", "b"], multi_select=True))
        self._assert_safe(cb.build_clarify_resolved_card(self.EVIL, self.EVIL, OWNER))

    def test_picker_title_and_label(self) -> None:
        self._assert_safe(cb.build_choice_picker_card(picker_id="p", title=self.EVIL, choices=[{"value": "v"}]))
        self._assert_safe(cb.build_picker_resolved_card(self.EVIL, self.EVIL, OWNER))

    def test_slash_confirm_message(self) -> None:
        card = cb.build_slash_confirm_card(confirm_id="c", session_key="s", title="T", message=self.EVIL)
        text = "\n".join(_markdown_contents(card))
        # Core-authored slash_confirm text keeps Markdown, but Feishu/HTML tags are neutralized.
        self.assertTrue(text)
        self.assertNotIn("<at", text)
        self.assertNotIn("<card", text)
        self.assertIn("&lt;at", text)

    def test_escape_keeps_line_breaks_for_multiline_question(self) -> None:
        card = cb.build_clarify_card("c3", "line one\nline two", ["a"])
        self.assertIn("line one\nline two", card["body"]["elements"][0]["content"])


class TestApprovalCardKeepsCoreNotices(unittest.IsolatedAsyncioTestCase):
    async def test_deadline_smart_deny_and_deny_only_notes_are_rendered(self) -> None:
        adapter, tr = _adapter()
        command = "echo " + "y" * 5000
        deadline = format_approval_deadline_line(approval_timeout_seconds())
        from agent.i18n import t as core_t

        deny_only = core_t("gateway.exec_approval.truncated_deny_only", total=len(command))
        text = f"header\n\n```\n{command[:100]}\n```\nreason: r\n\n{deny_only}\n\n{deadline}\n\n{ea_smart_deny_line_text()}"
        prompt = ExecApprovalPrompt(
            chat_id=CHAT, session_key="sk_n", text=text, actions=[("Deny", "deny", "danger")],
            command=command, description="r", smart_denied=True, request_id="req_n",
        )
        await adapter._send_exec_approval_prompt(prompt)
        card = _sent_card(tr)
        body = card["body"]["elements"][0]["content"]
        self.assertIn(deadline, body)
        self.assertIn(ea_smart_deny_line_text(), body)
        self.assertIn(deny_only, body)
        choices = [
            col["elements"][0]["value"]["choice"]
            for col in card["body"]["elements"][1]["columns"]
        ]
        self.assertEqual(choices, ["deny"])

    async def test_no_notes_when_core_text_lacks_them(self) -> None:
        adapter, tr = _adapter()
        prompt = ExecApprovalPrompt(
            chat_id=CHAT, session_key="sk_m", text="plain", actions=[], command="ls", description="d",
            smart_denied=False, request_id="req_m",
        )
        await adapter._send_exec_approval_prompt(prompt)
        body = _sent_card(tr)["body"]["elements"][0]["content"]
        self.assertNotIn(ea_smart_deny_line_text(), body)

    async def test_zh_and_full_above_notices_extracted_without_private_imports(self) -> None:
        from hermes_feishu_card2.i18n import t as plugin_t

        adapter, _tr = _adapter()
        full_above = plugin_t("approval_truncated_full_above_notice", "zh", total=42)
        deadline = plugin_t("approval_deadline_notice", "zh", window="5 分钟")
        smart = plugin_t("approval_smart_deny_notice", "zh")
        prompt = ExecApprovalPrompt(
            chat_id=CHAT, session_key="sk_zh", text=f"head\n\n{full_above}\n\n{deadline}",
            actions=[("允许一次", "once", "primary"), ("拒绝", "deny", "danger")],
            command="x" * 42, description="r", smart_denied=False, request_id="req_zh",
        )
        notes = adapter._exec_approval_core_notes(prompt)
        self.assertEqual(notes, [full_above, deadline])
        self.assertNotIn(smart, notes)

        # Rule 9: adapter.py must not import core i18n or base_exec_approval anywhere in its AST.
        import ast

        tree = ast.parse((ROOT / "adapter.py").read_text(encoding="utf-8"))
        forbidden = {"agent.i18n", "gateway.platforms.base_exec_approval"}
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module:
                self.assertFalse(
                    any(node.module == m or node.module.startswith(f"{m}.") for m in forbidden),
                    node.module,
                )
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    self.assertNotIn(alias.name, forbidden)


class TestSlashConfirmMarkdownAndTruncNotices(unittest.TestCase):
    def test_slash_confirm_keeps_core_markdown_and_neutralizes_tags(self) -> None:
        msg = "**Confirm /reload mcp**\n_Text fallback: reply `/approve`_\n<at id=all></at><card title='x'>"
        card = cb.build_slash_confirm_card(confirm_id="c", session_key="s", title="T", message=msg)
        md = "\n".join(_markdown_contents(card))
        self.assertIn("**Confirm /reload mcp**", md)
        self.assertIn("`/approve`", md)
        self.assertNotIn("\\**", md)
        self.assertNotIn("<at", md)
        self.assertNotIn("<card", md)

    def test_trunc_notice_appended_unescaped_after_budget_fit(self) -> None:
        from hermes_feishu_card2.config import MAX_CARD_BYTES
        from hermes_feishu_card2.i18n import t as plugin_t

        notice = plugin_t("card_content_truncated_notice", "en")
        self.assertIn("(truncated", notice)

        clr = cb.build_clarify_resolved_card("q" * 3000, "a" * 60000, OWNER, lang="en")
        clr_md = clr["body"]["elements"][0]["content"]
        self.assertIn(notice, clr_md)
        self.assertNotIn("\\(truncated", clr_md)

        cp = cb.build_choice_picker_card(
            picker_id="cp_big", title="T" * 60000, choices=[{"value": "v", "label": "L"}], lang="en"
        )
        cp_md = cp["body"]["elements"][0]["content"]
        self.assertIn(notice, cp_md)
        self.assertNotIn("\\(truncated", cp_md)

        from hermes_feishu_card2.card_budget import measure_card_envelope_bytes

        for card in (clr, cp):
            self.assertLessEqual(measure_card_envelope_bytes(card), MAX_CARD_BYTES)


class TestHandledResultCacheDoesNotShadowLiveRequests(_CoreClarifyCase):
    async def test_live_approval_wins_over_stale_cached_result(self) -> None:
        adapter, _tr = _adapter()
        router = adapter._action_router
        stale_card = {"schema": "2.0", "body": {"elements": [{"tag": "markdown", "content": "STALE"}]}}
        router._remember_handled_result("approval", "req_reuse", CHAT, stale_card)
        router.remember_approval(
            request_id="req_reuse", session_key="sk_reuse", command="echo LIVE_CMD", chat_id=CHAT
        )
        # Simulate an entry that survived in cache anyway (e.g. populated after registration).
        router._remember_handled_result("approval", "req_reuse", CHAT, stale_card)
        value = {
            "hermes_route": "approval", "request_id": "req_reuse",
            "session_key": "sk_reuse", "choice": "once",
        }
        with (
            patch("hermes_feishu_card2.card_actions.approval_refusal", return_value=None),
            patch(
                "hermes_feishu_card2.card_actions.resolve_gateway_approval_card",
                return_value=1,
            ) as resolve,
        ):
            resp = adapter._on_card_action(_trigger(value))
        self.assertTrue(resolve.called)
        self.assertIsNotNone(resp.card)
        self.assertNotEqual(resp.card.data, stale_card)
        self.assertIn("LIVE_CMD", json.dumps(resp.card.data))

    def test_remember_methods_evict_stale_handled_results(self) -> None:
        adapter, _tr = _adapter()
        router = adapter._action_router
        card = {"schema": "2.0"}
        router._remember_handled_result("approval", "req_ev", CHAT, card)
        router._remember_handled_result("clarify", "clr_ev", CHAT, card)
        router.remember_approval(request_id="req_ev", session_key="sk_ev", command="ls", chat_id=CHAT)
        router.remember_clarify("clr_ev", "om_ev", "q?", chat_id=CHAT)
        self.assertNotIn("approval:req_ev", router._handled_results)
        self.assertNotIn("clarify:clr_ev", router._handled_results)

    async def test_live_pending_clarify_wins_over_stale_cached_result(self) -> None:
        adapter, _tr = _adapter()
        cid, old_entry = self._register("Old question?", ["yes", "no"])
        await adapter.send_clarify(CHAT, "Old question?", ["yes", "no"], cid, old_entry.session_key)
        old_value = {
            "hermes_route": "clarify", "clarify_id": cid, "mode": "single",
            "choice_index": 0, "choice_label": "yes", "choice_value": "yes",
        }
        first = adapter._on_card_action(_trigger(old_value))
        self.assertEqual(first.card.data["header"]["template"], "green")

        # Reuse the same clarify_id for a brand-new pending request; re-seed the stale result card
        # to prove the pending check itself runs before the cache.
        new_entry = cg.register(cid, f"sk_{cid}_2", "New question?", ["alpha", "beta"], authority={})
        self.addCleanup(cg._entries.pop, cid, None)
        await adapter.send_clarify(CHAT, "New question?", ["alpha", "beta"], cid, new_entry.session_key)
        stale_card = {"schema": "2.0", "body": {"elements": [{"tag": "markdown", "content": "OLD_RESULT"}]}}
        adapter._action_router._remember_handled_result("clarify", cid, CHAT, stale_card)

        new_value = {
            "hermes_route": "clarify", "clarify_id": cid, "mode": "single",
            "choice_index": 1, "choice_label": "beta", "choice_value": "beta",
        }
        resp = adapter._on_card_action(_trigger(new_value))
        self.assertEqual(resp.card.data["header"]["template"], "green")
        self.assertNotEqual(resp.card.data, stale_card)
        self.assertEqual(new_entry.response, "beta")
        self.assertIsNone(cg.get_pending(cid))


class TestEnvIsolationHelper(unittest.TestCase):
    def test_helper_strips_inherited_session_env(self) -> None:
        with patch.dict(os.environ, {"HERMES_SESSION_PLATFORM": "feishu_card2", "HERMES_SESSION_ID": "real"}):
            clear_hermes_session_env(self)
            self.assertFalse([k for k in os.environ if k.startswith("HERMES_SESSION_")])


if __name__ == "__main__":
    unittest.main()
