"""Phase 4 & 5 end-to-end mocked integration tests (inbound -> streaming hooks -> approval -> media -> cron)."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
import tempfile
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
from hermes_feishu_card2.adapter import FeishuCard2Adapter  # noqa: E402
from hermes_feishu_card2.setup_wizard import interactive_setup  # noqa: E402
from hermes_feishu_card2.standalone import standalone_send  # noqa: E402
from hermes_feishu_card2.transport import FeishuApiResult  # noqa: E402
from hermes_feishu_card2.turn_registry import dispatch_lifecycle_hook  # noqa: E402


class MockE2ETransport:
    def __init__(self) -> None:
        self.calls: list[dict] = []
        self.msg_seq = 0
        self.card_seq = 0

    def ensure_client(self):
        return MagicMock()

    async def probe_bot_info_raw(self):
        return {"open_id": "ou_bot_e2e", "app_name": "HermesE2E"}

    def start_ws(self, *_args, **_kwargs):
        pass

    def stop_ws(self):
        pass

    async def request_json(self, method: str, uri: str, *, body=None, paths=None, queries=None) -> FeishuApiResult:
        self.calls.append({"method": method, "uri": uri, "body": body, "paths": paths})
        if uri == "/open-apis/cardkit/v1/cards" and method == "POST":
            self.card_seq += 1
            return FeishuApiResult(ok=True, code=0, data={"card_id": f"7400_{self.card_seq}"})
        return FeishuApiResult(ok=True, code=0, data={})

    async def send_message(self, receive_id: str, msg_type: str, content: str, *, receive_id_type: str = "chat_id", req_uuid=None) -> FeishuApiResult:
        self.msg_seq += 1
        self.calls.append({"method": "IM_SEND", "receive_id": receive_id, "msg_type": msg_type, "content": content})
        return FeishuApiResult(ok=True, code=0, data={"message_id": f"om_send_{self.msg_seq}"})

    async def reply_message(self, message_id: str, msg_type: str, content: str, *, reply_in_thread: bool = False, req_uuid=None) -> FeishuApiResult:
        self.msg_seq += 1
        self.calls.append({"method": "IM_REPLY", "reply_to": message_id, "reply_in_thread": reply_in_thread, "msg_type": msg_type, "content": content})
        return FeishuApiResult(ok=True, code=0, data={"message_id": f"om_reply_{self.msg_seq}"})

    async def patch_message(self, message_id: str, content: str) -> FeishuApiResult:
        self.calls.append({"method": "IM_PATCH", "message_id": message_id, "content": content})
        return FeishuApiResult(ok=True, code=0, data={})

    async def delete_message(self, message_id: str) -> FeishuApiResult:
        self.calls.append({"method": "IM_DELETE", "message_id": message_id})
        return FeishuApiResult(ok=True, code=0, data={})


class TestAdapterE2EMock(unittest.IsolatedAsyncioTestCase):
    async def test_full_e2e_stream_hooks_approval_and_finalize(self) -> None:
        tr = MockE2ETransport()
        cfg = PlatformConfig(
            enabled=True,
            extra={
                "app_id": "cli_e2e",
                "app_secret": "sec_e2e",
                "allowed_users": ["ou_owner"],
                "group_allowed_chats": ["oc_e2e"],
            },
        )
        adapter = FeishuCard2Adapter(
            cfg,
            get_plugin_config=lambda _k, d=None: {"throttle_ms": 0}.get(_k, d),
            transport=tr,
        )
        adapter._acquire_platform_lock = MagicMock(return_value=True)
        adapter._release_platform_lock = MagicMock()
        adapter.handle_message = AsyncMock()

        await adapter.connect()
        self.assertEqual(adapter.bot_open_id, "ou_bot_e2e")

        # 1. Inbound group @mention inside thread
        inbound = types.SimpleNamespace(
            event=types.SimpleNamespace(
                sender=types.SimpleNamespace(sender_type="user", sender_id=types.SimpleNamespace(open_id="ou_owner")),
                message=types.SimpleNamespace(
                    message_id="om_in_e2e",
                    chat_id="oc_e2e",
                    chat_type="group",
                    message_type="text",
                    content='{"text":"@_user_1 deploy service"}',
                    mentions=[types.SimpleNamespace(key="@_user_1", name="HermesE2E", id=types.SimpleNamespace(open_id="ou_bot_e2e"))],
                    root_id="om_root_e2e",
                    parent_id=None,
                ),
            )
        )
        await adapter._on_ws_message(inbound)
        adapter.handle_message.assert_awaited_once()
        evt = adapter.handle_message.await_args.args[0]
        self.assertEqual(evt.text, "deploy service")
        self.assertEqual(evt.source.thread_id, "om_root_e2e")

        # 2. Native stream seed + lifecycle hooks + chunk delivery
        self.assertTrue(await adapter.send_stream_frame("", finalize=False, chat_id="oc_e2e", reply_to="om_in_e2e"))
        env_map = {
            "HERMES_SESSION_PLATFORM": "feishu_card2",
            "HERMES_SESSION_CHAT_ID": "oc_e2e",
            "HERMES_SESSION_THREAD_ID": "om_root_e2e",
            "HERMES_SESSION_ID": "sess_e2e_1",
        }
        with patch("hermes_feishu_card2.turn_registry.get_session_env", side_effect=lambda k, d="": env_map.get(k, d)):
            dispatch_lifecycle_hook("on_stream_start", {"surface": "feishu_card2", "session_id": "sess_e2e_1"})
            dispatch_lifecycle_hook("on_stream_delta", {"surface": "feishu_card2", "session_id": "sess_e2e_1", "delta_type": "reasoning", "delta": "Checking permissions"})
            dispatch_lifecycle_hook("pre_tool_call", {"tool_name": "terminal", "args": {"command": "ls"}, "session_id": "sess_e2e_1"})
            dispatch_lifecycle_hook("post_tool_call", {"tool_name": "terminal", "result": "ok", "session_id": "sess_e2e_1"})
            await asyncio.sleep(0)

        # 3. Exec approval standalone card & button click while stream is alive
        prompt = ExecApprovalPrompt(
            chat_id="oc_e2e",
            session_key="sk_e2e",
            text="Run terminal command?",
            actions=[],
            command="systemctl restart api",
            description="restart",
            smart_denied=False,
            request_id="req_e2e",
        )
        apr_res = await adapter._send_exec_approval_prompt(prompt)
        self.assertTrue(apr_res.success)

        with (
            patch("hermes_feishu_card2.card_actions.approval_refusal", return_value=None),
            patch("hermes_feishu_card2.card_actions.resolve_gateway_approval_card", return_value=1),
        ):
            cb_ev = types.SimpleNamespace(
                event=types.SimpleNamespace(
                    operator=types.SimpleNamespace(open_id="ou_owner"),
                    context=types.SimpleNamespace(open_chat_id="oc_e2e", open_message_id=apr_res.message_id),
                    action=types.SimpleNamespace(
                        tag="button",
                        value={"hermes_route": "approval", "request_id": "req_e2e", "session_key": "sk_e2e", "choice": "once"},
                        form_value=None,
                        name="",
                    ),
                )
            )
            cb_resp = adapter._on_card_action(cb_ev)
            self.assertIsNotNone(cb_resp.card)

        # 4. Stream final answer & finalize
        self.assertTrue(await adapter.send_stream_frame("Deployment completed.", finalize=True, chat_id="oc_e2e", reply_to="om_in_e2e"))
        await adapter.disconnect()

        # Verify thinking panel inserted + streaming closed cleanly
        uris = [c.get("uri") for c in tr.calls]
        self.assertIn("/open-apis/cardkit/v1/cards/:card_id/elements", uris)
        self.assertIn("/open-apis/cardkit/v1/cards/:card_id/settings", uris)

    async def test_outbound_media_and_standalone_cron_delivery(self) -> None:
        tr = MockE2ETransport()
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_e2e", "app_secret": "sec_e2e"})
        adapter = FeishuCard2Adapter(cfg, get_plugin_config=lambda _k, d=None: d, transport=tr)

        with (
            patch("hermes_feishu_card2.adapter.download_remote_bytes", AsyncMock(return_value=(b"PNGDATA", "image/png"))),
            patch("hermes_feishu_card2.adapter.upload_image_bytes", AsyncMock(return_value="img_v2_123")),
        ):
            img_res = await adapter.send_image("oc_e2e", "https://example.com/chart.png", caption="Metrics")
            self.assertTrue(img_res.success)

        with tempfile.TemporaryDirectory() as td:
            doc_path = Path(td) / "report.pdf"
            doc_path.write_bytes(b"%PDF-1.4 demo")
            with patch("hermes_feishu_card2.adapter.upload_file_bytes", AsyncMock(return_value="file_v2_999")):
                doc_res = await adapter.send_document("oc_e2e", str(doc_path))
                self.assertTrue(doc_res.success)

        # Standalone Cron send missing creds -> retryable error
        err = await standalone_send(PlatformConfig(enabled=True, extra={}), "oc_e2e", "hello")
        self.assertIn("error", err)
        self.assertTrue(err.get("retryable"))

        # Standalone Cron send with transport succeeds with Cron card
        ok = await standalone_send(
            cfg,
            "oc_e2e",
            "## Nightly Build\n\nAll tests passed.",
            transport=tr,
            title="Nightly Report",
            status="success",
        )
        self.assertTrue(ok.get("message_id"))
        last_card = json.loads(tr.calls[-1]["content"])
        self.assertEqual(last_card["schema"], "2.0")
        self.assertEqual(last_card["header"]["template"], "green")

    def test_setup_wizard_saves_env_values_cleanly(self) -> None:
        prompts = iter(["cli_wiz_1", "sec_wiz_1"])
        csvs = iter(["ou_admin_1", "oc_grp_1"])
        with (
            patch("hermes_feishu_card2.setup_wizard.print_setup_header"),
            patch("hermes_feishu_card2.setup_wizard.print_info"),
            patch("hermes_feishu_card2.setup_wizard.print_success"),
            patch("hermes_feishu_card2.setup_wizard.print_warning"),
            patch("hermes_feishu_card2.setup_wizard.prompt", side_effect=lambda *_a, **_kw: next(prompts)),
            patch("hermes_feishu_card2.setup_wizard.prompt_choice", return_value=1),
            patch("hermes_feishu_card2.setup_wizard.prompt_csv", side_effect=lambda *_a, **_kw: next(csvs)),
            patch("hermes_feishu_card2.setup_wizard.save_env_values") as mock_save,
            patch("hermes_feishu_card2.setup_wizard.offer_home_channel") as mock_home,
        ):
            interactive_setup()
            mock_save.assert_called_once()
            mock_home.assert_called_once()

    async def test_interim_working_heartbeat_folds_into_stream_card_and_clears_on_finalize(self) -> None:
        from hermes_feishu_card2.card_stream import VIRTUAL_STATUS_MSG_PREFIX

        tr = MockE2ETransport()
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_e2e", "app_secret": "sec_e2e"})
        adapter = FeishuCard2Adapter(cfg, get_plugin_config=lambda _k, d=None: d, transport=tr)
        adapter._acquire_platform_lock = MagicMock(return_value=True)
        adapter._release_platform_lock = MagicMock()
        adapter._bot_open_id = "ou_bot_e2e"
        adapter.handle_message = AsyncMock()
        await adapter.connect()
        try:
            # 1. Start stream session with tool call + first heartbeat
            await adapter.send_stream_frame("", finalize=False, chat_id="oc_e2e", reply_to="om_in_hb1")
            await adapter._stream_manager.update_status_notice("oc_e2e", "placeholder")  # sanity: session idle
            session = adapter._stream_manager._find_active_session("oc_e2e")
            assert session is not None
            await session.clear_status_notice()

            # Reset calls after idle sanity check and test real send() -> edit_message() -> finalize
            tr.calls.clear()
            await session.record_tool_start("terminal", {"command": "pytest -q"})

            im_sends_before = [c for c in tr.calls if c["method"] in {"IM_SEND", "IM_REPLY"}]
            hb1 = await adapter.send(
                "oc_e2e",
                "⏳ Working — 3 min — iteration 22/500, terminal",
                metadata={"_interim_send": True, "non_conversational": True},
            )
            self.assertTrue(hb1.success)
            self.assertTrue((hb1.message_id or "").startswith(VIRTUAL_STATUS_MSG_PREFIX))
            # No extra standalone IM_SEND/IM_REPLY beyond the streaming card itself
            im_sends_after = [c for c in tr.calls if c["method"] in {"IM_SEND", "IM_REPLY"}]
            self.assertEqual(len(im_sends_after), len(im_sends_before))
            tools_updates = [
                c["body"]["content"]
                for c in tr.calls
                if c["method"] == "PUT"
                and c["uri"].endswith("/elements/:element_id/content")
                and c["paths"]["element_id"] == "tools_md"
            ]
            self.assertTrue(any("3 min — iteration 22/500, terminal" in txt for txt in tools_updates))

            # 2. Subsequent edit_message updates the same card in place
            hb2 = await adapter.edit_message(
                "oc_e2e",
                hb1.message_id or "",
                "⏳ Working — 6 min — iteration 39/500, terminal",
            )
            self.assertTrue(hb2.success)
            self.assertEqual(hb2.message_id, hb1.message_id)
            tools_updates_2 = [
                c["body"]["content"]
                for c in tr.calls
                if c["method"] == "PUT"
                and c["uri"].endswith("/elements/:element_id/content")
                and c["paths"]["element_id"] == "tools_md"
            ]
            self.assertIn("- ⏳ `terminal` — `pytest -q`\n⏳ Working — 6 min — iteration 39/500, terminal", tools_updates_2[-1])

            # 3. Finalize clears the stale ⏳ Working line while keeping tool entry
            await session.record_tool_end("terminal", result="ok")
            await adapter.send_stream_frame("All checks passed.", finalize=True, chat_id="oc_e2e", reply_to="om_in_hb1")
            tools_updates_final = [
                c["body"]["content"]
                for c in tr.calls
                if c["method"] == "PUT"
                and c["uri"].endswith("/elements/:element_id/content")
                and c["paths"]["element_id"] == "tools_md"
            ]
            self.assertEqual(tools_updates_final[-1], "- ✅ `terminal` — `pytest -q`")

            # 4. delete_message on virtual id succeeds without IM_DELETE
            deleted = await adapter.delete_message("oc_e2e", hb1.message_id or "")
            self.assertTrue(deleted)
            self.assertFalse(any(c["method"] == "IM_DELETE" for c in tr.calls))

            # 5. Heartbeat-only session (no thinking / no tools) deletes thinking_panel on finalize
            tr.calls.clear()
            await adapter.send_stream_frame("", finalize=False, chat_id="oc_e2e", reply_to="om_in_hb2")
            hb_only = await adapter.send(
                "oc_e2e",
                "⏳ Working — 3 min — iteration 5/500, receiving stream response",
                metadata={"_interim_send": True},
            )
            self.assertTrue(hb_only.success)
            self.assertTrue((hb_only.message_id or "").startswith(VIRTUAL_STATUS_MSG_PREFIX))
            await adapter.send_stream_frame("Done.", finalize=True, chat_id="oc_e2e", reply_to="om_in_hb2")
            deleted_panels = [
                c["paths"]["element_id"]
                for c in tr.calls
                if c["method"] == "DELETE" and c["uri"].endswith("/elements/:element_id")
            ]
            self.assertIn("thinking_panel", deleted_panels)
        finally:
            await adapter.disconnect()

    async def test_edit_and_delete_message_for_standalone_cards_and_non_heartbeat_pass_through(self) -> None:
        from hermes_feishu_card2.card_stream import VIRTUAL_STATUS_MSG_PREFIX

        tr = MockE2ETransport()
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_e2e", "app_secret": "sec_e2e"})
        adapter = FeishuCard2Adapter(cfg, get_plugin_config=lambda _k, d=None: d, transport=tr)
        adapter._acquire_platform_lock = MagicMock(return_value=True)
        adapter._release_platform_lock = MagicMock()
        adapter._bot_open_id = "ou_bot_e2e"
        adapter.handle_message = AsyncMock()
        await adapter.connect()
        try:
            # 1. No active stream -> standalone card sent, edited via IM_PATCH, deleted via IM_DELETE
            sent = await adapter.send(
                "oc_e2e",
                "⏳ Working — 3 min — iteration 10/500, terminal",
                metadata={"_interim_send": True},
            )
            self.assertTrue(sent.success)
            self.assertEqual(sent.message_id, "om_send_1")

            edited = await adapter.edit_message(
                "oc_e2e",
                "om_send_1",
                "⏳ Working — 6 min — iteration 20/500, terminal",
            )
            self.assertTrue(edited.success)
            self.assertEqual(edited.message_id, "om_send_1")
            self.assertTrue(any(c["method"] == "IM_PATCH" and c["message_id"] == "om_send_1" for c in tr.calls))

            deleted = await adapter.delete_message("oc_e2e", "om_send_1")
            self.assertTrue(deleted)
            self.assertTrue(any(c["method"] == "IM_DELETE" and c["message_id"] == "om_send_1" for c in tr.calls))

            # 2. Active stream exists, but non-heartbeat notices must NOT be swallowed
            await adapter.send_stream_frame("", finalize=False, chat_id="oc_e2e", reply_to="om_in_bg")
            bg_fail = await adapter.send(
                "oc_e2e",
                "❌ Background task failed — `cd /tmp && ./run.sh` (10s, exit 1).",
                metadata={"_interim_send": True},
            )
            self.assertTrue(bg_fail.success)
            self.assertFalse((bg_fail.message_id or "").startswith(VIRTUAL_STATUS_MSG_PREFIX))

            advisory = await adapter.send(
                "oc_e2e",
                "⏳ Your message is saved and will be answered when the work running in this conversation finishes.",
                metadata={"_interim_send": True},
            )
            self.assertTrue(advisory.success)
            self.assertFalse((advisory.message_id or "").startswith(VIRTUAL_STATUS_MSG_PREFIX))

            await adapter.send_stream_frame("Finished.", finalize=True, chat_id="oc_e2e", reply_to="om_in_bg")
        finally:
            await adapter.disconnect()


if __name__ == "__main__":
    unittest.main()
