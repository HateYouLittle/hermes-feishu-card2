"""Phase 2 unit tests for CardKit v1 streaming engine, error recovery, and turn isolation."""

from __future__ import annotations

import importlib.util
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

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
from hermes_feishu_card2.card_stream import (  # noqa: E402
    ERR_BODY_TOO_LARGE,
    ERR_CARD_PERMISSION_OR_LIMIT,
    ERR_SEQUENCE_CONFLICT,
    ERR_STREAM_TIMEOUT_CLOSED,
    CardStreamSession,
    StreamState,
    _strip_tool_progress_overlay,
)
from hermes_feishu_card2.transport import FeishuApiResult  # noqa: E402
from hermes_feishu_card2.turn_registry import TurnContextRegistry, dispatch_lifecycle_hook, get_turn_registry  # noqa: E402


class FakeCardKitTransport:
    """In-memory mock transport recording every CardKit/IM API call and payload."""

    def __init__(self, *, fail_create_code: int = 0) -> None:
        self.calls: list[dict] = []
        self.fail_create_code = fail_create_code
        self.next_put_codes: list[int] = []
        self.fail_patch_settings: bool = False
        self.card_counter = 0
        self.msg_counter = 0

    def ensure_client(self):
        return MagicMock()

    async def probe_bot_info_raw(self):
        return {"open_id": "ou_bot_1", "app_name": "Hermes"}

    def start_ws(self, *_args, **_kwargs):
        pass

    def stop_ws(self):
        pass

    async def request_json(self, method: str, uri: str, *, body=None, paths=None, queries=None) -> FeishuApiResult:
        self.calls.append({"method": method, "uri": uri, "body": body, "paths": paths, "queries": queries})
        if uri == "/open-apis/cardkit/v1/cards" and method == "POST":
            if self.fail_create_code:
                return FeishuApiResult(ok=False, code=self.fail_create_code, msg="card create rejected")
            self.card_counter += 1
            return FeishuApiResult(ok=True, code=0, data={"card_id": f"7300_{self.card_counter}"})

        if uri == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content" and method == "PUT":
            if self.next_put_codes:
                code = self.next_put_codes.pop(0)
                if code != 0:
                    return FeishuApiResult(ok=False, code=code, msg=f"simulated error {code}")
            return FeishuApiResult(ok=True, code=0)

        if uri == "/open-apis/cardkit/v1/cards/:card_id/elements" and method == "POST":
            return FeishuApiResult(ok=True, code=0)

        if uri == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id" and method == "DELETE":
            # Verify sequence is in Request Body (otherwise real API throws ErrCode 9499)
            if not isinstance(body, dict) or "sequence" not in body or queries:
                return FeishuApiResult(ok=False, code=9499, msg="Missing required parameter: Sequence")
            return FeishuApiResult(ok=True, code=0)

        if uri == "/open-apis/cardkit/v1/cards/:card_id/settings" and method == "PATCH":
            if self.fail_patch_settings:
                return FeishuApiResult(ok=False, code=400, msg="settings patch rejected")
            parsed = json.loads((body or {}).get("settings", "{}"))
            cfg = parsed.get("config") or {}
            summary = ((cfg.get("summary") or {}).get("content") or "").strip()
            if not summary:
                return FeishuApiResult(ok=False, code=99992402, msg="field validation failed: summary.content")
            return FeishuApiResult(ok=True, code=0)

        return FeishuApiResult(ok=True, code=0)

    async def send_message(self, receive_id: str, msg_type: str, content: str, *, receive_id_type: str = "chat_id", req_uuid=None) -> FeishuApiResult:
        self.msg_counter += 1
        self.calls.append({"method": "IM_SEND", "receive_id": receive_id, "msg_type": msg_type, "content": content})
        return FeishuApiResult(ok=True, code=0, data={"message_id": f"om_sent_{self.msg_counter}"})

    async def reply_message(self, message_id: str, msg_type: str, content: str, *, reply_in_thread: bool = False, req_uuid=None) -> FeishuApiResult:
        self.msg_counter += 1
        self.calls.append({"method": "IM_REPLY", "reply_to": message_id, "reply_in_thread": reply_in_thread, "msg_type": msg_type, "content": content})
        return FeishuApiResult(ok=True, code=0, data={"message_id": f"om_reply_{self.msg_counter}"})


class TestCardStreamEngine(unittest.IsolatedAsyncioTestCase):
    async def test_simple_qa_lifecycle_cumulative_and_no_empty_thinking_panel(self) -> None:
        tr = FakeCardKitTransport()
        session = CardStreamSession(
            transport=tr,
            chat_id="oc_chat_1",
            reply_to="om_user_1",
            thread_id="om_root_1",
            throttle_ms=0,
            qps_limit=1000.0,
        )
        # Seed frame
        self.assertTrue(await session.handle_frame("", finalize=False))
        # Incremental cumulative frames
        self.assertTrue(await session.handle_frame("Hello ", finalize=False))
        self.assertTrue(await session.handle_frame("Hello World!", finalize=True))
        self.assertEqual(session.state, StreamState.CLOSED)

        # Must NOT have inserted thinking_panel on simple Q&A
        post_elements = [c for c in tr.calls if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements"]
        self.assertEqual(post_elements, [])

        # PUT content calls must receive cumulative text and monotonic sequences
        puts = [c for c in tr.calls if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"]
        self.assertEqual([p["body"]["content"] for p in puts], ["Hello ", "Hello World!"])
        seqs = [p["body"]["sequence"] for p in puts]
        self.assertEqual(seqs, sorted(seqs))

        # DELETE status_placeholder sent sequence in body (no 9499)
        deletes = [c for c in tr.calls if c.get("method") == "DELETE"]
        self.assertEqual(len(deletes), 1)
        self.assertIn("sequence", deletes[0]["body"])
        self.assertEqual(deletes[0]["paths"]["element_id"], "status_placeholder")

        # Final PATCH settings closed streaming_mode=false with non-empty config.summary
        patches = [c for c in tr.calls if c.get("method") == "PATCH"]
        self.assertEqual(len(patches), 1)
        settings = json.loads(patches[0]["body"]["settings"])
        self.assertFalse(settings["config"]["streaming_mode"])
        self.assertTrue(settings["config"]["summary"]["content"])

        # Reply anchored in thread
        replies = [c for c in tr.calls if c.get("method") == "IM_REPLY"]
        self.assertEqual(len(replies), 1)
        self.assertTrue(replies[0]["reply_in_thread"])

    async def test_sequence_conflict_300317_and_timeout_200850_recovery(self) -> None:
        tr = FakeCardKitTransport()
        # First PUT hits 300317 -> retries cleanly; second PUT hits 200850 -> PATCH reopen -> retries cleanly
        tr.next_put_codes = [ERR_SEQUENCE_CONFLICT, 0, ERR_STREAM_TIMEOUT_CLOSED, 0]
        session = CardStreamSession(transport=tr, chat_id="oc_1", throttle_ms=0, qps_limit=1000.0)
        await session.handle_frame("Step 1", finalize=False)
        await session.handle_frame("Step 1 Step 2", finalize=True)
        self.assertEqual(session.state, StreamState.CLOSED)

        # Two PATCH calls: reopen streaming_mode=True then final streaming_mode=False
        patches = [c for c in tr.calls if c.get("method") == "PATCH"]
        self.assertEqual(len(patches), 2)
        self.assertTrue(json.loads(patches[0]["body"]["settings"])["config"]["streaming_mode"])
        self.assertFalse(json.loads(patches[1]["body"]["settings"])["config"]["streaming_mode"])

    async def test_200850_unrecoverable_and_200860_trigger_rollover(self) -> None:
        tr = FakeCardKitTransport()
        tr.fail_patch_settings = True
        tr.next_put_codes = [0, ERR_BODY_TOO_LARGE]
        session = CardStreamSession(
            transport=tr,
            chat_id="oc_roll",
            throttle_ms=0,
            qps_limit=1000.0,
            max_card_bytes=6000,
        )
        text = "\n\n".join(f"Paragraph {i}: " + ("x" * 120) for i in range(40))
        await session.handle_frame("Short lead", finalize=False)
        await session.handle_frame(text, finalize=True)
        self.assertEqual(session.state, StreamState.CLOSED)
        # Should have created more than 1 CardKit card
        creates = [c for c in tr.calls if c.get("uri") == "/open-apis/cardkit/v1/cards"]
        self.assertGreater(len(creates), 1)

    async def test_200810_cardkit_rejected_degrades_to_static_card(self) -> None:
        tr = FakeCardKitTransport(fail_create_code=ERR_CARD_PERMISSION_OR_LIMIT)
        session = CardStreamSession(transport=tr, chat_id="oc_fallback", throttle_ms=0, qps_limit=1000.0)
        self.assertTrue(await session.handle_frame("Chunk 1", finalize=False))
        self.assertEqual(session.state, StreamState.FALLBACK_STATIC)
        self.assertTrue(await session.handle_frame("Chunk 1 Final", finalize=True))
        self.assertEqual(session.state, StreamState.CLOSED)
        im_sends = [c for c in tr.calls if c.get("method") == "IM_SEND"]
        self.assertEqual(len(im_sends), 1)
        self.assertEqual(im_sends[0]["msg_type"], "interactive")

    async def test_on_demand_thinking_panel_and_interrupt(self) -> None:
        tr = FakeCardKitTransport()
        session = CardStreamSession(
            transport=tr,
            chat_id="oc_think",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
        )
        await session.handle_frame("", finalize=False)
        await session.append_thinking_delta("Analyzing constraints...")
        await session.record_tool_start("read_file", {"path": "README.md"})
        await session.record_tool_end("read_file")
        await session.handle_frame("Partial answer", finalize=False)
        await session.interrupt("用户手动停止")
        self.assertEqual(session.state, StreamState.CLOSED)

        post_elements = [c for c in tr.calls if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements"]
        self.assertEqual(len(post_elements), 1)
        self.assertEqual(post_elements[0]["body"]["target_element_id"], "md_body")
        puts = [c for c in tr.calls if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"]
        self.assertIn("用户手动停止", puts[-1]["body"]["content"])

    async def test_300309_schema_error_degrades_to_static_or_plain_text(self) -> None:
        tr = FakeCardKitTransport()
        tr.next_put_codes = [300309]
        session = CardStreamSession(transport=tr, chat_id="oc_300309", throttle_ms=0, qps_limit=1000.0)
        await session.handle_frame("hello", finalize=False)
        self.assertEqual(session.state, StreamState.FALLBACK_STATIC)
        self.assertTrue(await session.handle_frame("hello fallback", finalize=True))
        self.assertEqual(session.state, StreamState.CLOSED)
        im_sends = [c for c in tr.calls if c.get("method") == "IM_SEND"]
        self.assertEqual(len(im_sends), 2)
        self.assertEqual(im_sends[-1]["msg_type"], "interactive")

    async def test_empty_seed_followed_by_checkmark_finalize_emits_zero_messages(self) -> None:
        tr = FakeCardKitTransport()
        session = CardStreamSession(transport=tr, chat_id="oc_short", throttle_ms=0, qps_limit=1000.0)
        self.assertTrue(await session.handle_frame("", finalize=False))
        self.assertEqual(session.state, StreamState.IDLE)
        self.assertTrue(await session.handle_frame("✅", finalize=True))
        self.assertEqual(session.state, StreamState.CLOSED)
        self.assertEqual(tr.calls, [])

    async def test_fast_single_shot_finalize_from_idle_sends_one_static_card(self) -> None:
        tr = FakeCardKitTransport()
        session = CardStreamSession(transport=tr, chat_id="oc_fast", throttle_ms=0, qps_limit=1000.0)
        self.assertTrue(await session.handle_frame("", finalize=False))
        self.assertTrue(await session.handle_frame("好，那保持不变。", finalize=True))
        self.assertEqual(session.state, StreamState.CLOSED)
        creates = [c for c in tr.calls if c.get("uri") == "/open-apis/cardkit/v1/cards"]
        im_sends = [c for c in tr.calls if c.get("method") == "IM_SEND"]
        self.assertEqual(creates, [])
        self.assertEqual(len(im_sends), 1)
        self.assertIn("好，那保持不变。", im_sends[0]["content"])

    async def test_tool_end_preserves_command_and_no_stale_thinking_placeholder(self) -> None:
        tr = FakeCardKitTransport()
        session = CardStreamSession(
            transport=tr,
            chat_id="oc_tools",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
        )
        await session.handle_frame("", finalize=False)
        await session.record_tool_start("terminal", {"command": "hermes update --check"})
        await session.record_tool_end("terminal")

        post_elements = [c for c in tr.calls if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements"]
        self.assertEqual(len(post_elements), 1)
        inserted = json.loads(post_elements[0]["body"]["elements"])[0]
        raw_inserted = json.dumps(inserted, ensure_ascii=False)
        self.assertNotIn("思考中", raw_inserted)
        self.assertEqual(inserted["header"]["title"]["content"], "Tool Execution")
        self.assertIn("hermes update --check", raw_inserted)

        puts = [c for c in tr.calls if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"]
        self.assertTrue(any(p["paths"]["element_id"] == "tools_md" and "✅" in p["body"]["content"] and "hermes update --check" in p["body"]["content"] for p in puts))

        # Reasoning arriving after tools upgrades the panel via PUT .../elements/thinking_panel
        await session.append_thinking_delta("Need to verify installed version.")
        put_elems = [c for c in tr.calls if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id"]
        self.assertEqual(len(put_elems), 1)
        upgraded = json.loads(put_elems[0]["body"]["element"])
        self.assertEqual(upgraded["header"]["title"]["content"], "Thinking & Tool Execution")

    async def test_interim_progress_overlay_and_cursor_suppressed_until_prose(self) -> None:
        tr = FakeCardKitTransport()
        session = CardStreamSession(
            transport=tr,
            chat_id="oc_overlay",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
        )
        await session.handle_frame("", finalize=False)
        await session.record_tool_start("terminal", {"command": "which hermes"})
        # Gateway interim progress overlay + block cursor should NOT pollute md_body
        await session.handle_frame("💻 Running which hermes + 1 command\n```sh\nwhich hermes\n``` ■", finalize=False)
        body_puts = [
            c for c in tr.calls
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
            and c["paths"]["element_id"] == "md_body"
        ]
        self.assertEqual(body_puts, [])

        # Interim prose with trailing overlay & cursor strips overlay & cursor cleanly
        await session.handle_frame("正在检查结果\n\n---\n💻 Running which hermes ■", finalize=False)
        body_puts = [
            c for c in tr.calls
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
            and c["paths"]["element_id"] == "md_body"
        ]
        self.assertEqual(body_puts[-1]["body"]["content"], "正在检查结果")

        await session.handle_frame("已经是最新版本。", finalize=True)
        body_puts = [
            c for c in tr.calls
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
            and c["paths"]["element_id"] == "md_body"
        ]
        self.assertEqual(body_puts[-1]["body"]["content"], "已经是最新版本。")

    async def test_early_progress_overlay_suppressed_before_tool_hook(self) -> None:
        tr = FakeCardKitTransport()
        session = CardStreamSession(
            transport=tr,
            chat_id="oc_early_overlay",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
        )
        # Early on_tool_progress before pre_tool_call populates _tool_entries
        await session.handle_frame("💻 Running date ■", finalize=False)
        self.assertEqual(session.state, StreamState.IDLE)
        self.assertEqual(tr.calls, [])

    async def test_cron_and_misc_technical_emoji_progress_overlay_suppressed(self) -> None:
        tr = FakeCardKitTransport()
        session = CardStreamSession(
            transport=tr,
            chat_id="oc_cron_overlay",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
        )
        await session.record_tool_start("cronjob_manage", {"action": "list"})
        await session.record_tool_start("terminal", {"command": "rm -f ~/.hermes/scripts/oci.sh"})
        mixed_overlay = (
            "⏰ Scheduling list\n"
            "⏰ Scheduling remove\n"
            "💻 Running rm -f ~/.hermes/scripts/oci.sh\n"
            "⌨️ Typing input\n"
            "⏱️ Waiting 20s ■"
        )
        await session.handle_frame(mixed_overlay, finalize=False)
        body_puts = [
            c for c in tr.calls
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
            and c["paths"]["element_id"] == "md_body"
        ]
        self.assertEqual(body_puts, [])

        # Trailing mixed overlay behind interim prose must be stripped without touching prose
        await session.handle_frame(f"正在清理旧定时任务\n\n---\n{mixed_overlay}", finalize=False)
        body_puts = [
            c for c in tr.calls
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
            and c["paths"]["element_id"] == "md_body"
        ]
        self.assertEqual(body_puts[-1]["body"]["content"], "正在清理旧定时任务")

        # Ordinary prose and Markdown bullets must NOT be stripped
        for prose in ("- item", "• item", "1. item", "正常正文"):
            self.assertEqual(_strip_tool_progress_overlay(prose), prose)

        await session.handle_frame("扩容脚本和旧 cron 已清理完成。", finalize=True)
        body_puts = [
            c for c in tr.calls
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
            and c["paths"]["element_id"] == "md_body"
        ]
        self.assertEqual(body_puts[-1]["body"]["content"], "扩容脚本和旧 cron 已清理完成。")

    async def test_finalize_orders_body_before_settings_and_skips_unchanged_tools(self) -> None:
        tr = FakeCardKitTransport()
        session = CardStreamSession(
            transport=tr,
            chat_id="oc_order",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
        )
        await session.record_tool_start("terminal", {"command": "date"})
        await session.record_tool_end("terminal")
        calls_before_finalize = len(tr.calls)

        await session.handle_frame("19:43 JST", finalize=True)
        finalize_calls = tr.calls[calls_before_finalize:]
        # Unchanged tools_md must NOT be re-PUT during finalize
        tools_puts = [
            c for c in finalize_calls
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
            and c["paths"]["element_id"] == "tools_md"
        ]
        self.assertEqual(tools_puts, [])

        # md_body PUT must precede PATCH settings
        uris = [c.get("uri") for c in finalize_calls]
        md_idx = uris.index("/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content")
        patch_idx = uris.index("/open-apis/cardkit/v1/cards/:card_id/settings")
        self.assertLess(md_idx, patch_idx)

    async def test_shielded_finalize_completes_even_when_outer_waiter_cancelled(self) -> None:
        import asyncio as _asyncio

        class SlowFinalizeTransport(FakeCardKitTransport):
            async def request_json(self, method: str, uri: str, *, body=None, paths=None, queries=None):
                if uri == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content":
                    await _asyncio.sleep(0.08)
                return await super().request_json(method, uri, body=body, paths=paths, queries=queries)

        tr = SlowFinalizeTransport()
        session = CardStreamSession(transport=tr, chat_id="oc_shield", throttle_ms=0, qps_limit=1000.0)
        await session.handle_frame("First chunk", finalize=False)

        waiter = _asyncio.create_task(session.handle_frame("Final shielded reply", finalize=True))
        await _asyncio.sleep(0.02)
        waiter.cancel()
        with self.assertRaises(_asyncio.CancelledError):
            await waiter

        await _asyncio.sleep(0.15)
        self.assertEqual(session.state, StreamState.CLOSED)
        patches = [c for c in tr.calls if c.get("method") == "PATCH"]
        self.assertEqual(len(patches), 1)

    async def test_pooled_transport_caches_token_and_refreshes_on_99991663(self) -> None:
        from hermes_feishu_card2.transport import FeishuTransport

        token_calls = 0
        api_calls: list[tuple[str, str]] = []

        class FakeResp:
            def __init__(self, status_code: int, data_dict: dict) -> None:
                self.status_code = status_code
                self._data = data_dict
                self.content = json.dumps(data_dict).encode("utf-8")
                self.headers = {"x-tt-logid": "log_test"}

            def json(self):
                return self._data

        class FakeHttpClient:
            is_closed = False

            async def post(self, url: str, json=None):
                nonlocal token_calls
                token_calls += 1
                return FakeResp(200, {"code": 0, "tenant_access_token": f"tok_{token_calls}", "expire": 7200})

            async def request(self, method: str, url: str, headers=None, params=None, json=None):
                auth = (headers or {}).get("Authorization", "")
                api_calls.append((url, auth))
                if len(api_calls) == 2:
                    return FakeResp(200, {"code": 99991663, "msg": "token invalid"})
                return FakeResp(200, {"code": 0, "msg": "ok", "data": {"card_id": "c_pool"}})

        tr = FeishuTransport("cli_x", "sec_x", "feishu", http_client=FakeHttpClient())
        r1 = await tr.request_json("POST", "/open-apis/cardkit/v1/cards", body={"type": "card_json", "data": "{}"})
        self.assertTrue(r1.ok)
        self.assertEqual(token_calls, 1)

        # Second call hits simulated 99991663 -> refreshes token once and retries cleanly
        r2 = await tr.request_json("POST", "/open-apis/cardkit/v1/cards", body={"type": "card_json", "data": "{}"})
        self.assertTrue(r2.ok)
        self.assertEqual(token_calls, 2)
        self.assertEqual(api_calls[-1][1], "Bearer tok_2")


class TestTurnIsolationAndAdapterStreaming(unittest.IsolatedAsyncioTestCase):
    async def test_turn_registry_ignores_other_platforms_and_cli(self) -> None:
        reg = TurnContextRegistry()
        tr = FakeCardKitTransport()
        sess = CardStreamSession(transport=tr, chat_id="oc_g1", thread_id="th_1", throttle_ms=0, qps_limit=1000.0)
        await sess.handle_frame("", finalize=False)
        reg.register_stream(sess, chat_id="oc_g1", thread_id="th_1", reply_to="om_in_1")

        # Event from Telegram or CLI must be ignored completely
        with patch("hermes_feishu_card2.turn_registry.get_session_env") as mock_env:
            mock_env.side_effect = lambda k, d="": {
                "HERMES_SESSION_PLATFORM": "telegram",
                "HERMES_SESSION_CHAT_ID": "oc_g1",
                "HERMES_SESSION_ID": "sess_other",
            }.get(k, d)
            self.assertIsNone(reg.lookup_for_hook({"session_id": "sess_other"}, is_stream_hook=False))
            self.assertIsNone(reg.lookup_for_hook({"surface": "cli", "session_id": "sess_other"}, is_stream_hook=True))

        # Matching feishu_card2 hook binds session_id accurately
        with patch("hermes_feishu_card2.turn_registry.get_session_env") as mock_env:
            mock_env.side_effect = lambda k, d="": {
                "HERMES_SESSION_PLATFORM": "feishu_card2",
                "HERMES_SESSION_CHAT_ID": "oc_g1",
                "HERMES_SESSION_THREAD_ID": "th_1",
                "HERMES_SESSION_ID": "sess_feishu_9",
            }.get(k, d)
            matched = reg.lookup_for_hook({"surface": "feishu_card2", "session_id": "sess_feishu_9"}, is_stream_hook=True)
            self.assertIs(matched, sess)

    async def test_adapter_send_stream_frame_and_format_tool_event(self) -> None:
        tr = FakeCardKitTransport()
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_x", "app_secret": "sec_x"})
        adapter = FeishuCard2Adapter(cfg, get_plugin_config=lambda _k, d=None: d, transport=tr)
        adapter.remember_message_thread("om_in_99", "om_root_99")

        self.assertTrue(adapter.SUPPORTS_NATIVE_STREAMING)
        self.assertTrue(adapter.supports_native_streaming())
        self.assertIsNone(adapter.format_tool_event(type("E", (), {"tool_name": "read_file"})()))

        ok1 = await adapter.send_stream_frame("", finalize=False, chat_id="oc_g99", reply_to="om_in_99")
        ok2 = await adapter.send_stream_frame("Answer body", finalize=True, chat_id="oc_g99", reply_to="om_in_99")
        self.assertTrue(ok1)
        self.assertTrue(ok2)

        # Thread anchor preserved automatically via reply_to cache
        replies = [c for c in tr.calls if c.get("method") == "IM_REPLY"]
        self.assertEqual(len(replies), 1)
        self.assertTrue(replies[0]["reply_in_thread"])
        self.assertIsNone(get_turn_registry().get_by_route("oc_g99", "om_root_99"))
        # Also verify global dispatcher ignores foreign surface cleanly
        self.assertIsNone(dispatch_lifecycle_hook("on_stream_delta", {"surface": "discord", "delta": "x", "delta_type": "reasoning"}))


if __name__ == "__main__":
    unittest.main()
