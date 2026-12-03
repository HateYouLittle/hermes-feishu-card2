"""Phase 3 unit tests for interactive cards, authorization, pagination, and form_value."""

from __future__ import annotations

import importlib.util
import json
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
from gateway.platforms.base import ExecApprovalPrompt  # noqa: E402
from gateway.platforms.event import MessageType  # noqa: E402
from hermes_feishu_card2.adapter import FeishuCard2Adapter  # noqa: E402
from hermes_feishu_card2.card_builder import build_clarify_card  # noqa: E402
from hermes_feishu_card2.transport import FeishuApiResult  # noqa: E402


def _make_card_trigger(
    *,
    clicker_id: str = "ou_owner_1",
    chat_id: str = "oc_group_1",
    open_message_id: str = "om_card_msg_1",
    action_value: dict | None = None,
    form_value: dict | None = None,
    action_tag: str = "button",
):
    operator = types.SimpleNamespace(open_id=clicker_id)
    context = types.SimpleNamespace(open_chat_id=chat_id, open_message_id=open_message_id)
    action = types.SimpleNamespace(tag=action_tag, value=action_value or {}, form_value=form_value, name="")
    return types.SimpleNamespace(event=types.SimpleNamespace(operator=operator, context=context, action=action))


class TestInteractiveCardsPhase3(unittest.IsolatedAsyncioTestCase):
    def _build_adapter(self) -> tuple[FeishuCard2Adapter, MagicMock]:
        tr = MagicMock()
        tr.ensure_client = MagicMock()
        tr.send_message = AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={"message_id": "om_sent_card_1"}))
        tr.reply_message = AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={"message_id": "om_reply_card_1"}))
        tr.patch_message = AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={}))

        cfg = PlatformConfig(
            enabled=True,
            extra={
                "app_id": "cli_123",
                "app_secret": "sec_123",
                "allowed_users": ["ou_owner_1"],
                "group_allowed_chats": ["oc_group_1"],
            },
        )
        adapter = FeishuCard2Adapter(cfg, get_plugin_config=lambda _k, d=None: d, transport=tr)
        adapter.handle_message = AsyncMock()
        return adapter, tr

    async def test_approval_unauthorized_blocked_and_authorized_resolves_synchronously(self) -> None:
        adapter, tr = self._build_adapter()
        prompt = ExecApprovalPrompt(
            chat_id="oc_group_1",
            session_key="sess_apr_1",
            text="Approve command?",
            actions=[],
            command="rm -rf /tmp/demo",
            description="cleanup",
            smart_denied=False,
            request_id="req_123",
        )
        res = await adapter._send_exec_approval_prompt(prompt)
        self.assertTrue(res.success)
        sent_card = json.loads(tr.send_message.await_args.args[2])
        self.assertEqual(sent_card["schema"], "2.0")
        self.assertEqual(sent_card["config"]["width_mode"], "fill")

        # Unauthorized clicker in group -> refused with private toast, NEVER resolves approval
        with (
            patch("hermes_feishu_card2.card_actions.approval_refusal", return_value="not authorized"),
            patch("hermes_feishu_card2.card_actions.resolve_gateway_approval_card") as mock_resolve,
        ):
            bad_ev = _make_card_trigger(
                clicker_id="ou_intruder_9",
                action_value={
                    "hermes_route": "approval",
                    "request_id": "req_123",
                    "session_key": "sess_apr_1",
                    "choice": "once",
                },
            )
            resp = adapter._on_card_action(bad_ev)
            self.assertIsNotNone(resp.toast)
            self.assertIsNone(resp.card)
            mock_resolve.assert_not_called()

        # Authorized clicker -> resolves approval and returns buttonless terminal card
        with (
            patch("hermes_feishu_card2.card_actions.approval_refusal", return_value=None),
            patch("hermes_feishu_card2.card_actions.resolve_gateway_approval_card", return_value=1) as mock_resolve,
        ):
            good_ev = _make_card_trigger(
                clicker_id="ou_owner_1",
                action_value={
                    "hermes_route": "approval",
                    "request_id": "req_123",
                    "session_key": "sess_apr_1",
                    "choice": "once",
                },
            )
            resp = adapter._on_card_action(good_ev)
            mock_resolve.assert_called_once()
            self.assertIsNotNone(resp.card)
            self.assertEqual(resp.card.type, "raw")
            self.assertIn("Allow Once", resp.card.data["header"]["title"]["content"])
            # Terminal card must have no interactive buttons
            raw_str = json.dumps(resp.card.data, ensure_ascii=False)
            self.assertNotIn('"tag": "button"', raw_str)

    async def test_clarify_single_multi_form_custom_text_and_retire(self) -> None:
        adapter, tr = self._build_adapter()
        # Multi-select form card MUST keep form at body top level (never inside collapsible_panel)
        multi_card = build_clarify_card("clr_1", "Pick envs", ["dev", "prod"], multi_select=True)
        top_tags = [e["tag"] for e in multi_card["body"]["elements"]]
        self.assertIn("form", top_tags)

        res = await adapter.send_clarify("oc_group_1", "Which region?", ["cn", "us"], "clr_1", "sess_1")
        self.assertTrue(res.success)

        pending_entry = types.SimpleNamespace(question="Which region?")
        with (
            patch("hermes_feishu_card2.card_actions.clarify_refusal", return_value=None),
            patch("hermes_feishu_card2.card_actions.get_pending", return_value=pending_entry),
            patch("hermes_feishu_card2.card_actions.mark_awaiting_text", return_value=True) as mock_await,
        ):
            ev_custom = _make_card_trigger(
                action_value={"hermes_route": "clarify", "clarify_id": "clr_1", "mode": "custom_text"}
            )
            resp = adapter._on_card_action(ev_custom)
            mock_await.assert_called_once_with("clr_1")
            self.assertIsNotNone(resp.card)

        with (
            patch("hermes_feishu_card2.card_actions.clarify_refusal", return_value=None),
            patch("hermes_feishu_card2.card_actions.get_pending", return_value=pending_entry),
            patch("hermes_feishu_card2.card_actions.resolve_gateway_clarify", return_value=True) as mock_res,
        ):
            ev_form = _make_card_trigger(
                action_value={"hermes_route": "clarify", "clarify_id": "clr_1", "mode": "multi_form"},
                form_value={"clarify_choices": ["dev", "prod"], "clarify_custom_text": "canary"},
            )
            resp = adapter._on_card_action(ev_form)
            mock_res.assert_called_once_with("clr_1", "dev, prod, canary")
            self.assertIsNotNone(resp.card)

        # Retire card patches an unanswered/timed-out clarify card
        await adapter.send_clarify("oc_group_1", "Still waiting?", ["yes", "no"], "clr_2", "sess_2")
        await adapter.retire_clarify_card("clr_2", "Timed out")
        tr.patch_message.assert_awaited_once()

    async def test_model_picker_pagination_and_selection(self) -> None:
        adapter, tr = self._build_adapter()
        providers = [
            types.SimpleNamespace(
                slug="openai",
                label="OpenAI",
                models=[{"id": f"gpt-{i}", "label": f"GPT {i}"} for i in range(12)],
            )
        ]
        selected_calls = []

        async def on_selected(chat_id, model_id, provider_slug):
            selected_calls.append((chat_id, model_id, provider_slug))
            return f"Switched to {provider_slug}/{model_id}"

        res = await adapter.send_model_picker(
            "oc_group_1",
            providers,
            "gpt-0",
            "openai",
            "sess_m1",
            on_selected,
        )
        self.assertTrue(res.success)
        sent_card = json.loads(tr.send_message.await_args.args[2])
        # Extract picker_id from first model button
        picker_id = None
        for el in sent_card["body"]["elements"]:
            if el.get("tag") == "button":
                picker_id = el["value"]["picker_id"]
                break
        self.assertIsNotNone(picker_id)

        with patch("hermes_feishu_card2.card_actions.picker_refusal", return_value="not owner"):
            bad = adapter._on_card_action(
                _make_card_trigger(
                    clicker_id="ou_other",
                    action_value={"hermes_route": "picker", "picker_id": picker_id, "action_kind": "select", "model": "gpt-9"},
                )
            )
            self.assertIsNotNone(bad.toast)
            self.assertIsNone(bad.card)

        with patch("hermes_feishu_card2.card_actions.picker_refusal", return_value=None):
            page_resp = adapter._on_card_action(
                _make_card_trigger(
                    action_value={"hermes_route": "picker", "picker_id": picker_id, "action_kind": "page", "page": 1, "provider": "openai"}
                )
            )
            self.assertIsNotNone(page_resp.card)
            self.assertIn("Page 2/2", page_resp.card.data["body"]["elements"][0]["content"])

    async def test_custom_card_form_value_dispatched_non_slash_with_open_message_id(self) -> None:
        adapter, _tr = self._build_adapter()
        ev = _make_card_trigger(
            clicker_id="ou_owner_1",
            chat_id="oc_group_1",
            open_message_id="om_anchor_88",
            action_value={"cmd": "/dangerous_slash_attempt", "item": "ok"},
            form_value={"field_a": "value_1"},
        )
        resp = adapter._on_card_action(ev)
        self.assertIsNotNone(resp.toast)
        synthetic = getattr(adapter, "_last_custom_event", None)
        self.assertIsNotNone(synthetic)
        self.assertEqual(synthetic.message_type, MessageType.TEXT)
        self.assertFalse(synthetic.text.startswith("/"))
        self.assertFalse(synthetic.allow_gateway_control)
        self.assertEqual(synthetic.reply_to_message_id, "om_anchor_88")
        self.assertIn("value_1", synthetic.text)


if __name__ == "__main__":
    unittest.main()
