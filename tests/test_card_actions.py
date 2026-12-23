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


def _iter_card_buttons(node):
    if isinstance(node, list):
        for item in node:
            yield from _iter_card_buttons(item)
    elif isinstance(node, dict):
        if node.get("tag") == "button":
            yield node
        for key in ("elements", "columns"):
            val = node.get(key)
            if isinstance(val, list):
                yield from _iter_card_buttons(val)
        body = node.get("body")
        if isinstance(body, dict):
            yield from _iter_card_buttons(body)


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
            # Core decodes multi-select answers from a JSON array string (tools.clarify_tool._clean_answer).
            mock_res.assert_called_once_with("clr_1", json.dumps(["dev", "prod", "canary"]))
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
        # Extract picker_id from first model button (may live inside 2-column grid rows)
        picker_id = next(
            (btn["value"]["picker_id"] for btn in _iter_card_buttons(sent_card) if "picker_id" in btn.get("value", {})),
            None,
        )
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

    async def test_cr01_approval_passes_extra_no_admin_ids_refusal_text_and_list_only(self) -> None:
        adapter, _tr = self._build_adapter()
        adapter.config.extra["allowed_users"] = ["ou_alice", "ou_bob"]
        adapter.config.extra["group_allow_admin_from"] = ["ou_admin"]
        adapter._creds = None  # ensure resolve_credentials reads updated extra

        prompt = ExecApprovalPrompt(
            chat_id="oc_group_1",
            session_key="sess_cr01",
            text="Approve?",
            actions=[],
            command="ls -la",
            description="check",
            smart_denied=False,
            request_id="req_cr01",
        )
        await adapter._send_exec_approval_prompt(prompt)

        # 1. Refusal passes extra, NEVER admin_ids, and passes requester ("Alice") to refusal_text
        with (
            patch("hermes_feishu_card2.card_actions.approval_refusal", return_value="Alice") as mock_ref,
            patch("hermes_feishu_card2.card_actions.approval_is_list_only", return_value=False),
            patch("hermes_feishu_card2.card_actions.refusal_text", side_effect=lambda r: f"Only {r} may answer") as mock_fmt,
            patch("hermes_feishu_card2.card_actions.resolve_gateway_approval_card") as mock_res,
        ):
            ev = _make_card_trigger(
                clicker_id="ou_bob",
                chat_id="oc_group_1",
                action_value={
                    "hermes_route": "approval",
                    "request_id": "req_cr01",
                    "session_key": "sess_cr01",
                    "choice": "once",
                },
            )
            resp = adapter._on_card_action(ev)
            self.assertNotIn("admin_ids", mock_ref.call_args.kwargs)
            self.assertIs(mock_ref.call_args.kwargs["extra"], adapter.config.extra)
            mock_fmt.assert_called_once_with("Alice")
            self.assertEqual(resp.toast.content, "Only Alice may answer")
            self.assertIsNone(resp.card)
            mock_res.assert_not_called()

        # 2. approval_is_list_only=True -> silent refusal (no toast, no card)
        with (
            patch("hermes_feishu_card2.card_actions.approval_refusal", return_value="Alice"),
            patch("hermes_feishu_card2.card_actions.approval_is_list_only", return_value=True),
            patch("hermes_feishu_card2.card_actions.resolve_gateway_approval_card") as mock_res,
        ):
            ev = _make_card_trigger(
                clicker_id="ou_bob",
                chat_id="oc_group_1",
                action_value={
                    "hermes_route": "approval",
                    "request_id": "req_cr01",
                    "session_key": "sess_cr01",
                    "choice": "once",
                },
            )
            resp = adapter._on_card_action(ev)
            self.assertIsNone(resp.toast)
            self.assertIsNone(resp.card)
            mock_res.assert_not_called()

        # 3. Authorized clicker resolves passing extra and NO admin_ids
        with (
            patch("hermes_feishu_card2.card_actions.approval_refusal", return_value=None) as mock_ref,
            patch("hermes_feishu_card2.card_actions.resolve_gateway_approval_card", return_value=1) as mock_res,
        ):
            ev = _make_card_trigger(
                clicker_id="ou_alice",
                chat_id="oc_group_1",
                action_value={
                    "hermes_route": "approval",
                    "request_id": "req_cr01",
                    "session_key": "sess_cr01",
                    "choice": "once",
                },
            )
            resp = adapter._on_card_action(ev)
            self.assertNotIn("admin_ids", mock_ref.call_args.kwargs)
            self.assertIs(mock_ref.call_args.kwargs["extra"], adapter.config.extra)
            self.assertNotIn("admin_ids", mock_res.call_args.kwargs)
            self.assertIs(mock_res.call_args.kwargs["extra"], adapter.config.extra)
            self.assertIsNotNone(resp.card)

    async def test_cr01_picker_and_cross_chat_admission_and_refusal_text(self) -> None:
        adapter, tr = self._build_adapter()
        adapter.config.extra["allowed_users"] = ["ou_owner_1", "ou_bob"]
        adapter.config.extra["group_allowed_chats"] = ["oc_group_1", "oc_group_other"]

        selected_calls = []

        async def on_selected(chat_id, val):
            selected_calls.append((chat_id, val))
            return f"Picked {val}"

        await adapter.send_choice_picker(
            "oc_group_1",
            "Choose option",
            [{"value": "a", "label": "A"}],
            "sess_p1",
            on_selected,
        )
        sent_card = json.loads(tr.send_message.await_args.args[2])
        picker_id = next(btn["value"]["picker_id"] for btn in _iter_card_buttons(sent_card) if "picker_id" in btn.get("value", {}))

        # 1. Unauthorized clicker blocked EVEN when picker_refusal returns None
        with patch("hermes_feishu_card2.card_actions.picker_refusal", return_value=None) as mock_pref:
            resp = adapter._on_card_action(
                _make_card_trigger(
                    clicker_id="ou_stranger",
                    chat_id="oc_group_1",
                    action_value={"hermes_route": "picker", "picker_id": picker_id, "action_kind": "select", "value": "a"},
                )
            )
            self.assertIsNotNone(resp.toast)
            self.assertIsNone(resp.card)
            mock_pref.assert_not_called()
            self.assertEqual(selected_calls, [])

        # 2. Cross-chat click blocked even for admitted user
        with patch("hermes_feishu_card2.card_actions.picker_refusal", return_value=None) as mock_pref:
            resp = adapter._on_card_action(
                _make_card_trigger(
                    clicker_id="ou_owner_1",
                    chat_id="oc_group_other",
                    action_value={"hermes_route": "picker", "picker_id": picker_id, "action_kind": "select", "value": "a"},
                )
            )
            self.assertIsNotNone(resp.toast)
            self.assertIsNone(resp.card)
            mock_pref.assert_not_called()
            self.assertEqual(selected_calls, [])

        # 3. Admitted non-opener hits picker_refusal with extra and formats with refusal_text
        with (
            patch("hermes_feishu_card2.card_actions.picker_refusal", return_value="Alice") as mock_pref,
            patch("hermes_feishu_card2.card_actions.refusal_text", side_effect=lambda r: f"Only {r} can pick") as mock_fmt,
        ):
            resp = adapter._on_card_action(
                _make_card_trigger(
                    clicker_id="ou_bob",
                    chat_id="oc_group_1",
                    action_value={"hermes_route": "picker", "picker_id": picker_id, "action_kind": "select", "value": "a"},
                )
            )
            self.assertIs(mock_pref.call_args.kwargs["extra"], adapter.config.extra)
            mock_fmt.assert_called_once_with("Alice")
            self.assertEqual(resp.toast.content, "Only Alice can pick")
            self.assertIsNone(resp.card)

        # 4. Cross-chat clarify click blocked
        await adapter.send_clarify("oc_group_1", "Pick?", ["yes", "no"], "clr_cross", "sess_c1")
        with patch("hermes_feishu_card2.card_actions.resolve_gateway_clarify") as mock_clr_res:
            resp = adapter._on_card_action(
                _make_card_trigger(
                    clicker_id="ou_owner_1",
                    chat_id="oc_group_other",
                    action_value={"hermes_route": "clarify", "clarify_id": "clr_cross", "choice_label": "yes"},
                )
            )
            self.assertIsNotNone(resp.toast)
            self.assertIsNone(resp.card)
            mock_clr_res.assert_not_called()

    async def test_cr02_dm_oc_chat_id_not_blocked_by_group_allowlist_and_pairing_fail_closed(self) -> None:
        from hermes_feishu_card2.transport import normalize_base_response

        adapter, tr = self._build_adapter()
        adapter.config.extra["allowed_users"] = ["ou_owner"]
        adapter.config.extra["group_allowed_chats"] = ["oc_group_only"]
        adapter._bot_open_id = "ou_bot_1"

        # 1. Simulate inbound DM message with oc_dm_1 -> caches chat_type="dm"
        dm_inbound = types.SimpleNamespace(
            event=types.SimpleNamespace(
                sender=types.SimpleNamespace(sender_type="user", sender_id=types.SimpleNamespace(open_id="ou_owner")),
                message=types.SimpleNamespace(
                    message_id="om_dm_in_1",
                    chat_id="oc_dm_1",
                    chat_type="p2p",
                    message_type="text",
                    content='{"text":"hello"}',
                    mentions=[],
                    root_id=None,
                    parent_id=None,
                ),
            )
        )
        await adapter._on_ws_message(dm_inbound)
        self.assertEqual(adapter.lookup_chat_type("oc_dm_1"), "dm")

        # DM approval callback must be admitted and NOT rejected by group_allowed_chats
        with (
            patch("hermes_feishu_card2.card_actions.approval_refusal", return_value=None),
            patch("hermes_feishu_card2.card_actions.resolve_gateway_approval_card", return_value=1) as mock_res,
        ):
            resp = adapter._on_card_action(
                _make_card_trigger(
                    clicker_id="ou_owner",
                    chat_id="oc_dm_1",
                    action_value={"hermes_route": "approval", "request_id": "req_dm_1", "session_key": "sk_dm", "choice": "once"},
                )
            )
            mock_res.assert_called_once()
            self.assertIsNotNone(resp.card)

        # DM custom card/form must construct SessionSource(chat_type="dm")
        adapter._on_card_action(
            _make_card_trigger(
                clicker_id="ou_owner",
                chat_id="oc_dm_1",
                action_value={"k": "v"},
                form_value={"f": "1"},
            )
        )
        self.assertEqual(adapter._last_custom_event.source.chat_type, "dm")

        # 2. Pairing mode (allowed_users=[], allow_all_users=False): fail-closed without auth callback
        cfg_pair = PlatformConfig(
            enabled=True,
            extra={"app_id": "cli_p", "app_secret": "sec_p", "allowed_users": [], "allow_all_users": False},
        )
        pair_adapter = FeishuCard2Adapter(cfg_pair, get_plugin_config=lambda _k, d=None: d, transport=tr)
        pair_adapter.remember_chat_type("oc_dm_pair", "dm")
        self.assertFalse(pair_adapter._action_router._is_actor_admitted("ou_stranger", "oc_dm_pair"))

        # With _is_sender_authorized callback wired: stranger -> False, paired -> True
        pair_adapter.set_authorization_check(lambda uid, _ct, _cid: uid == "ou_paired")
        self.assertFalse(pair_adapter._action_router._is_actor_admitted("ou_stranger", "oc_dm_pair"))
        self.assertTrue(pair_adapter._action_router._is_actor_admitted("ou_paired", "oc_dm_pair"))

        # 3. get_chat_info uses chat_mode (not chat_type="private")
        tr.get_chat_info = AsyncMock(
            return_value=FeishuApiResult(
                ok=True,
                code=0,
                data={"name": "Private Team", "chat_type": "private", "chat_mode": "group"},
            )
        )
        info_grp = await adapter.get_chat_info("oc_priv_grp")
        self.assertEqual(info_grp, {"name": "Private Team", "type": "group"})
        self.assertEqual(adapter.lookup_chat_type("oc_priv_grp"), "group")

        tr.get_chat_info = AsyncMock(
            return_value=FeishuApiResult(
                ok=True,
                code=0,
                data={"name": "Alice DM", "chat_type": "p2p", "chat_mode": "p2p"},
            )
        )
        info_dm = await adapter.get_chat_info("oc_dm_info")
        self.assertEqual(info_dm, {"name": "Alice DM", "type": "dm"})
        self.assertEqual(adapter.lookup_chat_type("oc_dm_info"), "dm")

        # normalize_base_response preserves chat_mode attribute fallback
        fake_resp = types.SimpleNamespace(
            success=lambda: True,
            code=0,
            msg="ok",
            raw=None,
            data=types.SimpleNamespace(name="Topic Room", chat_type="private", chat_mode="topic"),
        )
        normalized = normalize_base_response(fake_resp)
        self.assertEqual(normalized.data.get("chat_mode"), "topic")


if __name__ == "__main__":
    unittest.main()
