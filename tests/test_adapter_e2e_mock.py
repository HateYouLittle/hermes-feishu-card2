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

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _env_isolation import clear_hermes_session_env  # noqa: E402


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


def _extract_element_updates(calls: list[dict], element_id: str) -> list[str]:
    out: list[str] = []
    for c in calls:
        uri = c.get("uri") or ""
        paths = c.get("paths") or {}
        if c.get("method") == "POST" and uri == "/open-apis/cardkit/v1/cards/:card_id/elements":
            for el in json.loads(c["body"]["elements"]):
                for sub in el.get("elements", []):
                    if sub.get("element_id") == element_id:
                        text_obj = sub.get("text")
                        out.append(text_obj.get("content", "") if isinstance(text_obj, dict) else sub.get("content", ""))
        elif c.get("method") == "POST" and uri == "/open-apis/cardkit/v1/cards/:card_id/batch_update":
            for act in json.loads(c["body"]["actions"]):
                kind = act.get("action")
                params = act.get("params") or {}
                if kind == "add_elements":
                    for sub in params.get("elements", []):
                        if sub.get("element_id") == element_id:
                            text_obj = sub.get("text")
                            out.append(text_obj.get("content", "") if isinstance(text_obj, dict) else sub.get("content", ""))
                elif kind == "partial_update_element" and params.get("element_id") == element_id:
                    partial = params.get("partial_element") or {}
                    text_obj = partial.get("text")
                    if isinstance(text_obj, dict) and "content" in text_obj:
                        out.append(text_obj["content"])
                    elif "content" in partial:
                        out.append(partial["content"])
        elif paths.get("element_id") == "thinking_panel" and c.get("method") == "PUT":
            for sub in json.loads(c["body"]["element"]).get("elements", []):
                if sub.get("element_id") == element_id:
                    out.append(sub.get("content", ""))
        elif paths.get("element_id") == element_id:
            if c.get("method") == "PUT" and uri.endswith("/elements/:element_id/content"):
                out.append(c["body"]["content"])
            elif c.get("method") == "PATCH" and uri.endswith("/elements/:element_id"):
                partial = json.loads(c["body"]["partial_element"])
                if "content" in partial:
                    out.append(partial["content"])
    return out


class TestAdapterE2EMock(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        # Do not inherit the live Hermes session's HERMES_SESSION_* binding when run inside a turn.
        clear_hermes_session_env(self)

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
            def _extract_panel_updates(calls: list[dict], element_id: str) -> list[str]:
                out: list[str] = []
                for c in calls:
                    uri = c.get("uri") or ""
                    paths = c.get("paths") or {}
                    if c.get("method") == "POST" and uri == "/open-apis/cardkit/v1/cards/:card_id/elements":
                        for el in json.loads(c["body"]["elements"]):
                            for sub in el.get("elements", []):
                                if sub.get("element_id") == element_id:
                                    text_obj = sub.get("text")
                                    out.append(text_obj.get("content", "") if isinstance(text_obj, dict) else sub.get("content", ""))
                    elif c.get("method") == "POST" and uri == "/open-apis/cardkit/v1/cards/:card_id/batch_update":
                        for act in json.loads(c["body"]["actions"]):
                            kind = act.get("action")
                            params = act.get("params") or {}
                            if kind == "add_elements":
                                for sub in params.get("elements", []):
                                    if sub.get("element_id") == element_id:
                                        text_obj = sub.get("text")
                                        out.append(text_obj.get("content", "") if isinstance(text_obj, dict) else sub.get("content", ""))
                            elif kind == "partial_update_element" and params.get("element_id") == element_id:
                                partial = params.get("partial_element") or {}
                                text_obj = partial.get("text")
                                if isinstance(text_obj, dict) and "content" in text_obj:
                                    out.append(text_obj["content"])
                                elif "content" in partial:
                                    out.append(partial["content"])
                    elif paths.get("element_id") == "thinking_panel" and c.get("method") == "PUT":
                        for sub in json.loads(c["body"]["element"]).get("elements", []):
                            if sub.get("element_id") == element_id:
                                out.append(sub.get("content", ""))
                    elif paths.get("element_id") == element_id:
                        if c.get("method") == "PUT" and uri.endswith("/elements/:element_id/content"):
                            out.append(c["body"]["content"])
                        elif c.get("method") == "PATCH" and uri.endswith("/elements/:element_id"):
                            partial = json.loads(c["body"]["partial_element"])
                            if "content" in partial:
                                out.append(partial["content"])
                return out

            notice_updates = _extract_panel_updates(tr.calls, "panel_notice")
            self.assertTrue(any("3 min — iteration 22/500, terminal" in txt for txt in notice_updates))

            # 2. Subsequent edit_message updates the same card in place
            hb2 = await adapter.edit_message(
                "oc_e2e",
                hb1.message_id or "",
                "⏳ Working — 6 min — iteration 39/500, terminal",
            )
            self.assertTrue(hb2.success)
            self.assertEqual(hb2.message_id, hb1.message_id)
            notice_updates_2 = _extract_panel_updates(tr.calls, "panel_notice")
            tool_slot_updates = _extract_panel_updates(tr.calls, "tool_0")
            self.assertEqual(notice_updates_2[-1], "⏳ Working — 6 min — iteration 39/500, terminal")
            self.assertTrue(any("`terminal`" in txt and "`pytest -q`" in txt for txt in tool_slot_updates))

            # 3. Finalize clears the stale ⏳ Working line while keeping tool entry
            await session.record_tool_end("terminal", result="ok")
            await adapter.send_stream_frame("All checks passed.", finalize=True, chat_id="oc_e2e", reply_to="om_in_hb1")
            tools_updates_final = _extract_panel_updates(tr.calls, "tools_md")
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

    async def test_status_notice_strict_thread_and_concurrent_thread_isolation(self) -> None:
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
            # 1a. Only thread ("oc_group", "omt_thread") active -> main-chat notice (thread_id=None) must NOT match
            adapter.remember_message_thread("om_t1", "omt_thread")
            await adapter.send_stream_frame("Thread reply", finalize=False, chat_id="oc_group", reply_to="om_t1")
            s_thread = adapter._stream_manager._find_active_session("oc_group", "omt_thread")
            assert s_thread is not None

            res_main_none = await adapter._stream_manager.update_status_notice(
                "oc_group",
                "⏳ Working — 3 min — main-chat status",
                thread_id=None,
            )
            self.assertIsNone(res_main_none)
            self.assertEqual(s_thread._status_notice, "")

            main_hb = await adapter.send(
                "oc_group",
                "⏳ Working — 3 min — iteration 5/500, terminal",
                metadata={"_interim_send": True},
            )
            self.assertTrue(main_hb.success)
            self.assertFalse((main_hb.message_id or "").startswith(VIRTUAL_STATUS_MSG_PREFIX))
            self.assertEqual(s_thread._status_notice, "")
            await adapter.send_stream_frame("Thread done.", finalize=True, chat_id="oc_group", reply_to="om_t1")

            # 1b. Only main chat ("oc_group", "") active -> thread-scoped notice must NOT match
            await adapter.send_stream_frame("Main reply", finalize=False, chat_id="oc_group", reply_to="om_main_1")
            s_main = adapter._stream_manager._find_active_session("oc_group", None)
            assert s_main is not None

            res_thread_none = await adapter._stream_manager.update_status_notice(
                "oc_group",
                "⏳ Working — 3 min — unrelated thread",
                thread_id="omt_other",
            )
            self.assertIsNone(res_thread_none)
            self.assertEqual(s_main._status_notice, "")
            await adapter.send_stream_frame("Main done.", finalize=True, chat_id="oc_group", reply_to="om_main_1")

            # 2. Concurrent threads ("oc_group", "omt_1") and ("oc_group", "omt_2") stay strictly isolated
            tr.calls.clear()
            adapter.remember_message_thread("om_c1", "omt_1")
            adapter.remember_message_thread("om_c2", "omt_2")
            await adapter.send_stream_frame("T1 start", finalize=False, chat_id="oc_group", reply_to="om_c1")
            await adapter.send_stream_frame("T2 start", finalize=False, chat_id="oc_group", reply_to="om_c2")
            s1 = adapter._stream_manager._find_active_session("oc_group", "omt_1")
            s2 = adapter._stream_manager._find_active_session("oc_group", "omt_2")
            assert s1 is not None and s2 is not None
            self.assertNotEqual(s1.card_id, s2.card_id)

            hb1 = await adapter.send(
                "oc_group",
                "⏳ Working — 3 min — iteration 11/500, terminal",
                reply_to="om_c1",
                metadata={"_interim_send": True},
            )
            self.assertTrue(hb1.success)
            self.assertEqual(hb1.message_id, f"{VIRTUAL_STATUS_MSG_PREFIX}oc_group|omt_1")
            self.assertEqual(s1._status_notice, "⏳ Working — 3 min — iteration 11/500, terminal")
            self.assertEqual(s2._status_notice, "")

            hb2 = await adapter.send(
                "oc_group",
                "⏳ Working — 3 min — iteration 22/500, search",
                reply_to="om_c2",
                metadata={"_interim_send": True},
            )
            self.assertTrue(hb2.success)
            self.assertEqual(hb2.message_id, f"{VIRTUAL_STATUS_MSG_PREFIX}oc_group|omt_2")
            self.assertEqual(s2._status_notice, "⏳ Working — 3 min — iteration 22/500, search")

            # Absent thread omt_3 must return None rather than falling back to omt_1 or omt_2
            res_missing = await adapter._stream_manager.update_status_notice(
                "oc_group",
                "⏳ Working — 3 min — thread 3",
                thread_id="omt_3",
            )
            self.assertIsNone(res_missing)

            # edit_message on hb1 updates only s1.card_id
            tr.calls.clear()
            ed1 = await adapter.edit_message(
                "oc_group",
                hb1.message_id or "",
                "⏳ Working — 6 min — iteration 15/500, terminal",
            )
            self.assertTrue(ed1.success)
            self.assertEqual(s1._status_notice, "⏳ Working — 6 min — iteration 15/500, terminal")
            self.assertEqual(s2._status_notice, "⏳ Working — 3 min — iteration 22/500, search")
            def _touched_panel_notice_or_tools(c: dict) -> bool:
                uri = c.get("uri") or ""
                if c.get("method") == "POST" and uri == "/open-apis/cardkit/v1/cards/:card_id/batch_update":
                    for act in json.loads(c["body"]["actions"]):
                        kind = act.get("action")
                        params = act.get("params") or {}
                        if kind == "partial_update_element" and params.get("element_id") == "panel_notice":
                            return True
                        if kind == "add_elements" and any(
                            el.get("element_id") == "panel_notice" for el in params.get("elements", [])
                        ):
                            return True
                    return False
                return (
                    (c["method"] == "PUT" and uri.endswith("/elements/:element_id/content"))
                    or (c["method"] == "PATCH" and uri.endswith("/elements/:element_id"))
                ) and (c.get("paths") or {}).get("element_id") in {"tools_md", "panel_notice"}

            updated_cards = [
                c["paths"]["card_id"]
                for c in tr.calls
                if _touched_panel_notice_or_tools(c)
            ]
            self.assertEqual(updated_cards, [s1.card_id])

            # Finalize thread 1 while thread 2 remains active: stale hb1 edit must fail, NOT bleed into thread 2
            await adapter.send_stream_frame("T1 final.", finalize=True, chat_id="oc_group", reply_to="om_c1")
            stale_ed1 = await adapter.edit_message(
                "oc_group",
                hb1.message_id or "",
                "⏳ Working — 9 min — iteration 19/500, terminal",
            )
            self.assertFalse(stale_ed1.success)
            self.assertEqual(s2._status_notice, "⏳ Working — 3 min — iteration 22/500, search")

            await adapter.send_stream_frame("T2 final.", finalize=True, chat_id="oc_group", reply_to="om_c2")
        finally:
            await adapter.disconnect()

    async def test_busy_ack_folds_into_active_stream_card_and_clears_on_finalize(self) -> None:
        from hermes_feishu_card2.card_stream import VIRTUAL_STATUS_MSG_PREFIX

        tr = MockE2ETransport()
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_e2e", "app_secret": "sec_e2e"})
        adapter = FeishuCard2Adapter(
            cfg,
            get_plugin_config=lambda _k, d=None: {"throttle_ms": 0}.get(_k, d),
            transport=tr,
        )
        adapter._acquire_platform_lock = MagicMock(return_value=True)
        adapter._release_platform_lock = MagicMock()
        adapter._bot_open_id = "ou_bot_e2e"
        adapter.handle_message = AsyncMock()
        await adapter.connect()
        try:
            await adapter.send_stream_frame("", finalize=False, chat_id="oc_e2e", reply_to="om_in_busy")
            session = adapter._stream_manager._find_active_session("oc_e2e")
            assert session is not None
            # Flush the initial streaming card so the busy-ack has a live card to edit.
            await adapter._stream_manager.update_status_notice("oc_e2e", "placeholder")
            await session.clear_status_notice()
            original_card_id = session.card_id
            tr.calls.clear()

            ack_text = "↪ Redirected current run (iteration 4/500). I'll adjust using your correction."
            im_sends_before = [c for c in tr.calls if c["method"] in {"IM_SEND", "IM_REPLY"}]
            ack_res = await adapter.send(
                "oc_e2e",
                ack_text,
                reply_to="om_user_followup",
                metadata=None,
            )
            self.assertTrue(ack_res.success)
            self.assertTrue((ack_res.message_id or "").startswith(VIRTUAL_STATUS_MSG_PREFIX))
            self.assertEqual(ack_res.message_id, f"{VIRTUAL_STATUS_MSG_PREFIX}oc_e2e|")

            # Folded into the existing card: NO standalone IM_SEND/IM_REPLY card.
            im_sends_after = [c for c in tr.calls if c["method"] in {"IM_SEND", "IM_REPLY"}]
            self.assertEqual(len(im_sends_after), len(im_sends_before))
            self.assertEqual(session._status_notice, ack_text)
            notice_updates = _extract_element_updates(tr.calls, "panel_notice")
            self.assertTrue(any(ack_text in txt for txt in notice_updates))
            panel_card_ids = {
                (c.get("paths") or {}).get("card_id")
                for c in tr.calls
                if (c.get("paths") or {}).get("card_id")
            }
            self.assertEqual(panel_card_ids, {original_card_id})

            # Finalizing clears the temporary notice while keeping the final answer on the original card.
            tr.calls.clear()
            await adapter.send_stream_frame(
                "Final answer stays on the original card.",
                finalize=True,
                chat_id="oc_e2e",
                reply_to="om_in_busy",
            )
            self.assertEqual(session._status_notice, "")
            self.assertFalse(any(c["method"] in {"IM_SEND", "IM_REPLY"} for c in tr.calls))
            body_updates = _extract_element_updates(tr.calls, "md_body")
            self.assertTrue(any("Final answer stays on the original card." in txt for txt in body_updates))
            final_notice_updates = _extract_element_updates(tr.calls, "panel_notice")
            self.assertFalse(any(ack_text in txt for txt in final_notice_updates))
            final_card_ids = {
                (c.get("paths") or {}).get("card_id")
                for c in tr.calls
                if (c.get("paths") or {}).get("card_id")
            }
            self.assertEqual(final_card_ids, {original_card_id})
        finally:
            await adapter.disconnect()

    async def test_busy_ack_thread_scoped_and_fallback_without_matching_session(self) -> None:
        from hermes_feishu_card2.card_stream import VIRTUAL_STATUS_MSG_PREFIX

        tr = MockE2ETransport()
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_e2e", "app_secret": "sec_e2e"})
        adapter = FeishuCard2Adapter(
            cfg,
            get_plugin_config=lambda _k, d=None: {"throttle_ms": 0}.get(_k, d),
            transport=tr,
        )
        adapter._acquire_platform_lock = MagicMock(return_value=True)
        adapter._release_platform_lock = MagicMock()
        adapter._bot_open_id = "ou_bot_e2e"
        adapter.handle_message = AsyncMock()
        await adapter.connect()
        try:
            adapter.remember_message_thread("om_thread_in", "omt_thread")
            adapter.remember_message_thread("om_other_thread_in", "omt_other")
            await adapter.send_stream_frame(
                "Thread stream",
                finalize=False,
                chat_id="oc_group",
                reply_to="om_thread_in",
            )
            s_thread = adapter._stream_manager._find_active_session("oc_group", "omt_thread")
            assert s_thread is not None

            # Matching thread scope folds into that thread's active card.
            ack_thread = "⏩ Steered into current run (iteration 3/500). Your message arrives after the next tool call."
            tr.calls.clear()
            res_thread = await adapter.send(
                "oc_group",
                ack_thread,
                reply_to="om_thread_in",
                metadata=None,
            )
            self.assertTrue(res_thread.success)
            self.assertEqual(res_thread.message_id, f"{VIRTUAL_STATUS_MSG_PREFIX}oc_group|omt_thread")
            self.assertEqual(s_thread._status_notice, ack_thread)
            self.assertFalse(any(c["method"] in {"IM_SEND", "IM_REPLY"} for c in tr.calls))

            # A busy-ack meant for a different thread must NOT be stolen by thread A's active card.
            tr.calls.clear()
            res_other = await adapter.send(
                "oc_group",
                "⏳ Queued for the next turn. I'll respond once the current task finishes.",
                metadata={"thread_id": "omt_other"},
            )
            self.assertTrue(res_other.success)
            self.assertFalse((res_other.message_id or "").startswith(VIRTUAL_STATUS_MSG_PREFIX))
            self.assertTrue(any(c["method"] in {"IM_SEND", "IM_REPLY"} for c in tr.calls))
            self.assertEqual(s_thread._status_notice, ack_thread)

            # Unscoped/main-chat busy-ack must also fall back rather than stealing thread A's card.
            tr.calls.clear()
            res_main = await adapter.send(
                "oc_group",
                "⚡ Interrupting current task. I'll respond to your message shortly.",
            )
            self.assertTrue(res_main.success)
            self.assertFalse((res_main.message_id or "").startswith(VIRTUAL_STATUS_MSG_PREFIX))
            self.assertEqual(s_thread._status_notice, ack_thread)

            await adapter.send_stream_frame("Thread final.", finalize=True, chat_id="oc_group", reply_to="om_thread_in")
            self.assertEqual(s_thread._status_notice, "")

            # Idle chat with no active session: busy-ack goes out as a standalone card.
            tr.calls.clear()
            res_idle = await adapter.send(
                "oc_idle",
                "↪ Redirected current run (iteration 4/500). I'll adjust using your correction.",
            )
            self.assertTrue(res_idle.success)
            self.assertFalse((res_idle.message_id or "").startswith(VIRTUAL_STATUS_MSG_PREFIX))
            self.assertTrue(any(c["method"] in {"IM_SEND", "IM_REPLY"} for c in tr.calls))
        finally:
            await adapter.disconnect()


if __name__ == "__main__":
    unittest.main()
