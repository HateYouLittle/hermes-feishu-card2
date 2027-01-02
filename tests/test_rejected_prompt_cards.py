"""A rejected interactive card must not degrade into a prompt nobody can answer."""
from __future__ import annotations

import importlib.util
import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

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

from approval import clarify_gateway  # noqa: E402
from gateway.config import PlatformConfig  # noqa: E402
from hermes_feishu_card2.adapter import FeishuCard2Adapter  # noqa: E402
from hermes_feishu_card2.transport import FeishuApiResult  # noqa: E402

CHOICES = ["staging-env", "production-env"]


class _RejectsControls:
    """Refuses any card with buttons or a form, as Feishu does for an invalid card."""

    def __init__(self):
        self.delivered: list[tuple[str, str]] = []

    async def reply_message(self, anchor, msg_type, content, **kwargs):
        if msg_type == "interactive" and ('"tag": "button"' in content or '"tag": "form"' in content):
            return FeishuApiResult(ok=False, code=230099, msg="card content invalid")
        self.delivered.append((msg_type, content))
        return FeishuApiResult(ok=True, data={"message_id": f"om_{len(self.delivered)}"})

    async def send_message(self, receive_id, msg_type, content, **kwargs):
        return await self.reply_message(None, msg_type, content)

    def text(self) -> str:
        return "".join(content for _, content in self.delivered)


class RejectedPromptCardTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.transport = _RejectsControls()
        self.adapter = FeishuCard2Adapter(
            PlatformConfig(enabled=True, extra={"app_id": "cli_c", "app_secret": "sec_c", "allowed_users": ["*"]}),
            get_plugin_config=lambda k, d=None: False if k == "resolve_user_names" else d,
            transport=self.transport,
        )

    def _register(self, cid, choices, multi=False):
        session_key = f"sk_{cid}"
        clarify_gateway.register(cid, session_key, "Which env?", choices, multi, authority={"requester_id": "ou_u1"})
        self.addCleanup(clarify_gateway.clear_session, session_key)
        return session_key

    async def test_clarify_fallback_lists_the_options_and_captures_a_typed_reply(self):
        session_key = self._register("clr_rej", CHOICES)
        res = await self.adapter.send_clarify("oc_g", "Which env?", CHOICES, "clr_rej", session_key)
        self.assertTrue(res.success, res.error)
        for choice in CHOICES:
            self.assertIn(choice, self.transport.text())
        self.assertTrue(clarify_gateway.get_pending("clr_rej").awaiting_text)
        self.assertEqual(
            clarify_gateway.attempt_text_response("clr_rej", "use the test one"), clarify_gateway.TEXT_RESOLVED
        )

    async def test_requester_can_answer_the_fallback_without_a_mention(self):
        session_key = self._register("clr_grp", CHOICES)
        await self.adapter.send_clarify("oc_g", "Which env?", CHOICES, "clr_grp", session_key)
        self.adapter.handle_message = AsyncMock()
        self.adapter._bot_open_id = "ou_bot"
        message = SimpleNamespace(
            message_id="om_answer", chat_id="oc_g", chat_type="group", message_type="text",
            content=json.dumps({"text": "2"}), mentions=[], root_id=None, parent_id=None, thread_id=None,
        )
        sender = SimpleNamespace(sender_type="user", sender_id=SimpleNamespace(open_id="ou_u1"))
        await self.adapter._on_ws_message(SimpleNamespace(event=SimpleNamespace(message=message, sender=sender)))
        self.adapter.handle_message.assert_awaited_once()

    async def test_open_ended_clarify_still_degrades_to_the_question(self):
        session_key = self._register("clr_open", None)
        res = await self.adapter.send_clarify("oc_g", "Which env?", None, "clr_open", session_key)
        self.assertTrue(res.success, res.error)
        self.assertIn("Which env?", self.transport.text())

    async def test_exec_approval_reports_failure_so_core_sends_its_text_prompt(self):
        res = await self.adapter.send_exec_approval("oc_g", "rm -rf build", "sk_appr", request_id="req_1")
        self.assertFalse(res.success)
        self.assertEqual(self.transport.delivered, [])

    async def test_slash_confirm_reports_failure(self):
        res = await self.adapter.send_slash_confirm("oc_g", "Reload?", "Reply /approve", "sk_s", "cf_1")
        self.assertFalse(res.success)
        self.assertEqual(self.transport.delivered, [])

    async def test_pickers_report_failure_so_core_lists_the_options(self):
        choice = await self.adapter.send_choice_picker(
            "oc_g", "Pick effort", [{"value": "high", "label": "High"}], "sk_p", AsyncMock()
        )
        model = await self.adapter.send_model_picker(
            "oc_g", [{"slug": "p", "name": "P", "models": ["m1"]}], "m1", "p", "sk_p", AsyncMock()
        )
        self.assertFalse(choice.success)
        self.assertFalse(model.success)
        self.assertEqual(self.transport.delivered, [])

    async def test_vault_code_prompt_reports_failure(self):
        res = await self.adapter.send_vault_code_prompt("oc_g", "example.com", "", user_id="ou_u1", submit=bool)
        self.assertFalse(res.success)
        self.assertEqual(self.transport.delivered, [])

    async def test_update_prompt_fallback_says_how_to_answer(self):
        # Core ignores this result, so the degraded message itself has to carry the instructions.
        res = await self.adapter.send_update_prompt("oc_g", "Restart now?")
        self.assertTrue(res.success, res.error)
        self.assertIn("Restart now?", self.transport.text())
        self.assertIn("/approve", self.transport.text())
        self.assertIn("/deny", self.transport.text())


if __name__ == "__main__":
    unittest.main()
