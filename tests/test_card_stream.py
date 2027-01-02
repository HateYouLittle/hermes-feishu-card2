"""Phase 2 unit tests for CardKit v1 streaming engine, error recovery, and turn isolation."""

from __future__ import annotations

import importlib.util
import json
import sys
import unittest
from pathlib import Path
from typing import Any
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
from hermes_feishu_card2.adapter import FeishuCard2Adapter, _is_busy_ack_notice  # noqa: E402
from hermes_feishu_card2.card_stream import (  # noqa: E402
    ERR_BODY_TOO_LARGE,
    ERR_CARD_PERMISSION_OR_LIMIT,
    ERR_SEQUENCE_CONFLICT,
    ERR_STREAM_TIMEOUT_CLOSED,
    VIRTUAL_PROGRESS_MSG_PREFIX,
    CardStreamSession,
    StreamState,
    _apply_thinking_cap,
    _format_tool_preview,
    _is_progress_overlay_block,
    _strip_tool_progress_overlay,
)
from hermes_feishu_card2.transport import FeishuApiResult  # noqa: E402
from hermes_feishu_card2.turn_registry import TurnContextRegistry, dispatch_lifecycle_hook, get_turn_registry  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _env_isolation import clear_hermes_session_env  # noqa: E402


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

        if uri == "/open-apis/cardkit/v1/cards/:card_id/batch_update" and method == "POST":
            if not isinstance(body, dict) or "sequence" not in body or "actions" not in body:
                return FeishuApiResult(ok=False, code=9499, msg="Missing required parameter: Sequence/Actions")
            try:
                actions = json.loads(body["actions"])
            except Exception:
                return FeishuApiResult(ok=False, code=9499, msg="Invalid JSON actions")
            if not isinstance(actions, list):
                return FeishuApiResult(ok=False, code=9499, msg="Actions must be a JSON list")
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
        self.assertEqual(inserted["header"]["title"]["content"], "Tools (1 step)")
        self.assertEqual(inserted["elements"][0]["element_id"], "tool_0")
        self.assertIn("hermes update --check", raw_inserted)

        batch_calls = [c for c in tr.calls if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/batch_update"]
        self.assertGreaterEqual(len(batch_calls), 1)
        all_actions = [act for bc in batch_calls for act in json.loads(bc["body"]["actions"])]
        self.assertTrue(
            any(
                act.get("action") == "partial_update_element"
                and act["params"].get("element_id") == "tool_0"
                and "✅" in act["params"]["partial_element"]["text"]["content"]
                and "hermes update --check" in act["params"]["partial_element"]["text"]["content"]
                for act in all_actions
            )
        )

        # Reasoning arriving after tools updates live fixed-window panel atomically via batch_update
        await session.append_thinking_delta("Need to verify installed version.")
        latest_actions = json.loads(
            [c for c in tr.calls if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/batch_update"][-1]["body"]["actions"]
        )
        self.assertTrue(
            any(
                act.get("action") == "add_elements"
                and act["params"].get("type") == "insert_before"
                and act["params"].get("target_element_id") == "tool_0"
                and [el.get("element_id") for el in act["params"].get("elements", [])] == ["think_div", "panel_divider"]
                for act in latest_actions
            )
        )
        self.assertTrue(
            any(
                act.get("action") == "partial_update_element"
                and act["params"].get("element_id") == "thinking_panel"
                and act["params"]["partial_element"]["header"]["title"]["content"] == "Thinking & Tools (1 step)"
                and act["params"]["partial_element"]["header"]["icon"]["token"] == "down-small-ccm_outlined"
                for act in latest_actions
            )
        )

        # Finalize replaces live preview with full Markdown panel AFTER closing streaming_mode
        await session.handle_frame("Done.", finalize=True)
        put_elems = [
            c for c in tr.calls
            if c.get("method") == "PUT"
            and c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id"
        ]
        self.assertEqual(len(put_elems), 1)
        upgraded = json.loads(put_elems[0]["body"]["element"])
        self.assertEqual(upgraded["header"]["title"]["content"], "Thinking & Tool Execution")
        self.assertFalse(upgraded["expanded"])
        self.assertEqual([sub.get("element_id") for sub in upgraded["elements"]], ["thinking_md", "panel_divider", "tools_md"])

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
    def setUp(self) -> None:
        # Do not inherit the live Hermes session's HERMES_SESSION_* binding when run inside a turn.
        clear_hermes_session_env(self)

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

    async def test_on_stream_delta_accepts_core_kind_reasoning_and_ignores_text(self) -> None:
        import asyncio as _asyncio

        reg = TurnContextRegistry()
        tr = FakeCardKitTransport()
        loop = _asyncio.get_running_loop()
        sess = CardStreamSession(
            transport=tr,
            chat_id="oc_kind",
            thread_id="th_kind",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
            loop=loop,
        )
        reg.register_stream(sess, chat_id="oc_kind", thread_id="th_kind", reply_to="om_kind_1")

        env_map = {
            "HERMES_SESSION_PLATFORM": "feishu_card2",
            "HERMES_SESSION_CHAT_ID": "oc_kind",
            "HERMES_SESSION_THREAD_ID": "th_kind",
            "HERMES_SESSION_ID": "sess_kind_1",
        }
        with patch("hermes_feishu_card2.turn_registry.get_session_env", side_effect=lambda k, d="": env_map.get(k, d)):
            reg.dispatch_hook("on_stream_start", {"surface": "feishu_card2", "session_id": "sess_kind_1"})
            # Actual Hermes core payload uses `kind="reasoning"` and `kind="text"`
            reg.dispatch_hook("on_stream_delta", {"surface": "feishu_card2", "session_id": "sess_kind_1", "kind": "reasoning", "delta": "Step 1: check logs. "})
            reg.dispatch_hook("on_stream_delta", {"surface": "feishu_card2", "session_id": "sess_kind_1", "kind": "text", "delta": "SHOULD NOT ENTER THINKING"})
            reg.dispatch_hook("on_stream_delta", {"surface": "feishu_card2", "session_id": "sess_kind_1", "delta_type": "reasoning", "delta": "Step 2: verify."})
            await _asyncio.sleep(0)
            await _asyncio.sleep(0)

        self.assertEqual(sess.thinking_text, "Step 1: check logs. Step 2: verify.")
        post_elems = [c for c in tr.calls if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements"]
        self.assertEqual(len(post_elems), 1)
        panel = json.loads(post_elems[0]["body"]["elements"])[0]
        self.assertEqual(panel["element_id"], "thinking_panel")
        self.assertTrue(panel["expanded"])
        self.assertEqual(panel["header"]["title"]["content"], "Thinking (19 chars)")
        self.assertEqual(panel["header"]["icon"]["token"], "down-small-ccm_outlined")

        await sess.handle_frame("Final answer.", finalize=True)

        # Finalize must close streaming settings FIRST, then PUT full Markdown panel + PATCH expanded=false
        put_elems = [
            (idx, c) for idx, c in enumerate(tr.calls)
            if c.get("method") == "PUT"
            and c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id"
        ]
        elem_patches = [
            (idx, c) for idx, c in enumerate(tr.calls)
            if c.get("method") == "PATCH"
            and c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id"
        ]
        settings_patches = [
            (idx, c) for idx, c in enumerate(tr.calls)
            if c.get("method") == "PATCH"
            and c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/settings"
        ]
        self.assertEqual(len(put_elems), 1)
        put_idx, put_call = put_elems[0]
        final_panel = json.loads(put_call["body"]["element"])
        self.assertEqual(final_panel["header"]["title"]["content"], "Thinking Process")
        self.assertEqual(final_panel["elements"][0]["content"], "Step 1: check logs. Step 2: verify.")
        self.assertEqual(len(elem_patches), 1)
        patch_idx, patch_call = elem_patches[0]
        self.assertEqual(patch_call["paths"]["element_id"], "thinking_panel")
        self.assertEqual(json.loads(patch_call["body"]["partial_element"]), {"expanded": False})
        self.assertGreater(put_idx, settings_patches[-1][0])
        self.assertGreater(patch_idx, settings_patches[-1][0])

    async def test_configurable_tool_preview_thinking_cap_and_panel_budget(self) -> None:
        # 1. _format_tool_preview defaults (80, 2) remain backward compatible, 0 = unlimited
        long_cmd = "grep -rn show_thinking ~/.hermes/plugins/feishu-card2/*.py && echo " + ("x" * 90)
        self.assertEqual(len(_format_tool_preview({"command": long_cmd})), 80)
        self.assertEqual(_format_tool_preview({"command": long_cmd}, max_len=0), long_cmd)

        many_args = {
            "alpha": "first-value-" + ("a" * 40),
            "beta": "second-value",
            "gamma": "third-value",
            "delta": "fourth-value",
        }
        default_params = _format_tool_preview(many_args)
        self.assertIn("alpha=", default_params)
        self.assertIn("beta=", default_params)
        self.assertNotIn("gamma=", default_params)
        all_params = _format_tool_preview(many_args, max_len=0, max_params=0)
        self.assertIn("gamma=third-value", all_params)
        self.assertIn("delta=fourth-value", all_params)
        self.assertNotIn("...", all_params)

        # 2. _apply_thinking_cap keeps newest tail when > 0 and preserves full text when 0
        raw_think = "line-1\n" + ("middle " * 30) + "\nnewest-tail"
        self.assertEqual(_apply_thinking_cap(raw_think, 0), raw_think)
        capped = _apply_thinking_cap(raw_think, 40)
        self.assertLessEqual(len(capped), 40)
        self.assertTrue(capped.endswith("newest-tail"))
        self.assertTrue(capped.startswith("…"))

        # 3. Multiple long tool calls with tool_preview_chars=0 fold oldest calls under panel_max_bytes
        tr = FakeCardKitTransport()
        sess = CardStreamSession(
            transport=tr,
            chat_id="oc_budget_tools",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
            tool_preview_chars=0,
            tool_preview_max_params=0,
            panel_max_bytes=512,
        )
        for i in range(6):
            await sess.record_tool_start("terminal", {"command": f"cmd_{i}_" + ("a" * 110)})
            await sess.record_tool_end("terminal")
        t_md, w_md = sess._prepare_panel_sections()
        self.assertEqual(t_md, "")
        self.assertLessEqual(len(w_md.encode("utf-8")), sess.panel_max_bytes)
        self.assertIn("earlier call", w_md)
        self.assertIn("cmd_5_", w_md)
        self.assertNotIn("cmd_0_", w_md)

        # 4. Localized hidden marker for zh
        sess_zh = CardStreamSession(
            transport=tr,
            chat_id="oc_budget_zh",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
            language="zh",
            tool_preview_chars=0,
            panel_max_bytes=512,
        )
        for i in range(6):
            await sess_zh.record_tool_start("terminal", {"command": f"命令_{i}_" + ("测试" * 40)})
        _, w_zh = sess_zh._prepare_panel_sections()
        self.assertLessEqual(len(w_zh.encode("utf-8")), sess_zh.panel_max_bytes)
        self.assertIn("已折叠前", w_zh)

        # 5. Single oversized entry (e.g. huge execute_code) clips gracefully with balanced backticks
        sess_huge = CardStreamSession(
            transport=tr,
            chat_id="oc_budget_huge",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
            tool_preview_chars=0,
            panel_max_bytes=512,
        )
        await sess_huge.record_tool_start("execute_code", {"code": "print(" + ("1+" * 600) + "0)"})
        _, w_huge = sess_huge._prepare_panel_sections()
        self.assertLessEqual(len(w_huge.encode("utf-8")), sess_huge.panel_max_bytes)
        self.assertEqual(w_huge.count("`") % 2, 0)
        self.assertTrue(w_huge.endswith("...`"))

        # 6. Combined thinking + tools share panel_max_bytes budget without exceeding it
        sess_both = CardStreamSession(
            transport=tr,
            chat_id="oc_budget_both",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
            tool_preview_chars=0,
            thinking_max_chars=0,
            panel_max_bytes=600,
        )
        await sess_both.append_thinking_delta("思考内容 " * 120)
        for i in range(4):
            await sess_both.record_tool_start("terminal", {"command": f"job_{i}_" + ("z" * 120)})
        t_both, w_both = sess_both._prepare_panel_sections()
        self.assertTrue(t_both)
        self.assertTrue(w_both)
        self.assertLessEqual(
            len(t_both.encode("utf-8")) + len(w_both.encode("utf-8")),
            sess_both.panel_max_bytes,
        )

    async def test_thinking_and_tools_panel_has_hr_divider_and_spacing(self) -> None:
        from hermes_feishu_card2.card_builder import build_thinking_panel_element

        both = build_thinking_panel_element(
            thinking_text="Step 1: analyze.",
            tools_text="- ✅ `terminal` — `echo ok`",
            expanded=True,
        )
        self.assertEqual(both.get("vertical_spacing"), "8px")
        tags = [el.get("tag") for el in both["elements"]]
        ids = [el.get("element_id") for el in both["elements"]]
        self.assertEqual(tags, ["markdown", "hr", "markdown"])
        self.assertEqual(ids, ["thinking_md", "panel_divider", "tools_md"])

        only_think = build_thinking_panel_element(thinking_text="Step 1", tools_text="", include_tools=False)
        self.assertEqual([el.get("element_id") for el in only_think["elements"]], ["thinking_md"])

        only_tools = build_thinking_panel_element(thinking_text="", tools_text="- ✅ `ls`", include_thinking=False)
        self.assertEqual([el.get("element_id") for el in only_tools["elements"]], ["tools_md"])

    async def test_fast_thinking_only_turn_parks_card_and_adopts_final_send(self) -> None:
        import asyncio as _asyncio

        tr = FakeCardKitTransport()
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_park", "app_secret": "sec_park"})
        adapter = FeishuCard2Adapter(
            cfg,
            get_plugin_config=lambda _k, d=None: {"throttle_ms": 0}.get(_k, d),
            transport=tr,
        )
        adapter.remember_message_thread("om_in_park", "om_root_park")

        await adapter.send_stream_frame("", finalize=False, chat_id="oc_park", reply_to="om_in_park")
        env_map = {
            "HERMES_SESSION_PLATFORM": "feishu_card2",
            "HERMES_SESSION_CHAT_ID": "oc_park",
            "HERMES_SESSION_THREAD_ID": "om_root_park",
            "HERMES_SESSION_ID": "sess_park_1",
        }
        with patch("hermes_feishu_card2.turn_registry.get_session_env", side_effect=lambda k, d="": env_map.get(k, d)):
            dispatch_lifecycle_hook("on_stream_start", {"surface": "feishu_card2", "session_id": "sess_park_1"})
            dispatch_lifecycle_hook("on_stream_delta", {"surface": "feishu_card2", "session_id": "sess_park_1", "kind": "reasoning", "delta": "Brief answer in Chinese."})
            await _asyncio.sleep(0)
            await _asyncio.sleep(0)

        # Gateway finishes fast short turn with "✅" placeholder while body is still empty -> Card 1 stays parked
        self.assertTrue(await adapter.send_stream_frame("✅", finalize=True, chat_id="oc_park", reply_to="om_in_park"))
        body_puts_before = [
            c for c in tr.calls
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
            and c["paths"]["element_id"] == "md_body"
        ]
        self.assertEqual(body_puts_before, [])

        # Gateway delivers authoritative final_response via adapter.send() -> adopted into Card 1!
        final_res = await adapter.send(
            "oc_park",
            "你正在用飞书跟我聊（feishu_card2 通道）。",
            reply_to="om_in_park",
        )
        self.assertTrue(final_res.success)

        # Only ONE message sent (the original CardKit card reply) — NO split second card!
        im_msgs = [c for c in tr.calls if c.get("method") in {"IM_SEND", "IM_REPLY"}]
        self.assertEqual(len(im_msgs), 1)
        body_puts_after = [
            c for c in tr.calls
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
            and c["paths"]["element_id"] == "md_body"
        ]
        self.assertEqual(body_puts_after[-1]["body"]["content"], "你正在用飞书跟我聊（feishu_card2 通道）。")

        # Streaming closed BEFORE panel collapse PATCH
        settings_idx = [
            idx for idx, c in enumerate(tr.calls)
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/settings"
        ][-1]
        collapse_idx = [
            idx for idx, c in enumerate(tr.calls)
            if c.get("method") == "PATCH"
            and c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id"
            and c["paths"]["element_id"] == "thinking_panel"
        ][-1]
        self.assertGreater(collapse_idx, settings_idx)

    async def test_approval_boundary_keeps_card_alive_and_suppresses_post_approval_progress_card(self) -> None:
        import asyncio as _asyncio
        import types as _types
        from gateway.platforms.base import ExecApprovalPrompt

        tr = FakeCardKitTransport()
        cfg = PlatformConfig(
            enabled=True,
            extra={"app_id": "cli_apr", "app_secret": "sec_apr", "allowed_users": ["ou_owner"]},
        )
        adapter = FeishuCard2Adapter(
            cfg,
            get_plugin_config=lambda _k, d=None: {"throttle_ms": 0}.get(_k, d),
            transport=tr,
        )
        adapter._main_loop = _asyncio.get_running_loop()

        await adapter.send_stream_frame("", finalize=False, chat_id="oc_apr_flow", reply_to="om_in_apr")
        env_map = {
            "HERMES_SESSION_PLATFORM": "feishu_card2",
            "HERMES_SESSION_CHAT_ID": "oc_apr_flow",
            "HERMES_SESSION_ID": "sess_apr_1",
        }
        with patch("hermes_feishu_card2.turn_registry.get_session_env", side_effect=lambda k, d="": env_map.get(k, d)):
            dispatch_lifecycle_hook("on_stream_start", {"surface": "feishu_card2", "session_id": "sess_apr_1"})
            dispatch_lifecycle_hook("on_stream_delta", {"surface": "feishu_card2", "session_id": "sess_apr_1", "kind": "reasoning", "delta": "Closing app first."})
            dispatch_lifecycle_hook("pre_tool_call", {"tool_name": "terminal", "args": {"command": "osascript -e quit"}, "session_id": "sess_apr_1"})
            await _asyncio.sleep(0)
            await _asyncio.sleep(0)

            # Gateway triggers _APPROVAL_BOUNDARY and sends "⏸ 等待审批中..." with finalize=True
            self.assertTrue(await adapter.send_stream_frame("⏸ 等待审批中...", finalize=True, chat_id="oc_apr_flow", reply_to="om_in_apr"))

            # Card 1 must NOT be closed or have "⏸ 等待审批中..." written into md_body
            body_puts = [
                c for c in tr.calls
                if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
                and c["paths"]["element_id"] == "md_body"
            ]
            self.assertEqual(body_puts, [])

            def _latest_tools_text() -> str:
                tracked: dict[str, str] = {}

                def _record_el(sub: dict[str, Any]) -> None:
                    eid = sub.get("element_id") or ""
                    if eid == "tools_md":
                        tracked[eid] = sub.get("content", "")
                    elif eid == "panel_notice" or eid.startswith("tool_"):
                        text_obj = sub.get("text")
                        if isinstance(text_obj, dict):
                            tracked[eid] = text_obj.get("content", "")
                        elif "content" in sub:
                            tracked[eid] = sub.get("content", "")

                for call in tr.calls:
                    uri = call.get("uri")
                    if uri == "/open-apis/cardkit/v1/cards/:card_id/elements":
                        elems = json.loads(call["body"]["elements"])
                        for el in elems:
                            for sub in el.get("elements", []):
                                _record_el(sub)
                    elif uri == "/open-apis/cardkit/v1/cards/:card_id/batch_update":
                        for act in json.loads(call["body"]["actions"]):
                            kind = act.get("action")
                            params = act.get("params") or {}
                            if kind == "add_elements":
                                for sub in params.get("elements", []):
                                    _record_el(sub)
                            elif kind == "partial_update_element":
                                eid = params.get("element_id") or ""
                                partial = params.get("partial_element") or {}
                                if eid == "panel_notice" or eid.startswith("tool_"):
                                    text_obj = partial.get("text")
                                    if isinstance(text_obj, dict):
                                        tracked[eid] = text_obj.get("content", "")
                            elif kind == "delete_elements":
                                for eid in params.get("element_ids", []):
                                    if eid == "thinking_panel":
                                        tracked.clear()
                                    else:
                                        tracked.pop(eid, None)
                    elif uri == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id" and call.get("method") == "PUT":
                        tracked.clear()
                        el = json.loads(call["body"]["element"])
                        for sub in el.get("elements", []):
                            _record_el(sub)
                    elif uri == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content" and call["paths"]["element_id"] == "tools_md":
                        tracked["tools_md"] = call["body"]["content"]
                    elif (
                        uri == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id"
                        and call.get("method") == "PATCH"
                        and call["paths"]["element_id"] == "tools_md"
                    ):
                        partial = json.loads(call["body"]["partial_element"])
                        if "content" in partial:
                            tracked["tools_md"] = partial["content"]
                return "\n".join(v for v in tracked.values() if v)

            self.assertIn("等待审批中", _latest_tools_text())

            # Send standalone approval card & click Allow Once
            apr_res = await adapter._send_exec_approval_prompt(
                ExecApprovalPrompt(
                    chat_id="oc_apr_flow",
                    session_key="sk_apr",
                    text="Run osascript?",
                    actions=[],
                    command="osascript -e quit",
                    description="quit app",
                    smart_denied=False,
                    request_id="req_apr_1",
                )
            )
            self.assertTrue(apr_res.success)
            with (
                patch("hermes_feishu_card2.card_actions.approval_refusal", return_value=None),
                patch("hermes_feishu_card2.card_actions.resolve_gateway_approval_card", return_value=1),
            ):
                cb_ev = _types.SimpleNamespace(
                    event=_types.SimpleNamespace(
                        operator=_types.SimpleNamespace(open_id="ou_owner"),
                        context=_types.SimpleNamespace(open_chat_id="oc_apr_flow", open_message_id=apr_res.message_id),
                        action=_types.SimpleNamespace(
                            tag="button",
                            value={"hermes_route": "approval", "request_id": "req_apr_1", "session_key": "sk_apr", "choice": "once"},
                            form_value=None,
                            name="",
                        ),
                    )
                )
                adapter._on_card_action(cb_ev)
            await _asyncio.sleep(0)
            await _asyncio.sleep(0)

            # Approval notice cleared immediately when clicking Allow Once
            self.assertNotIn("等待审批中", _latest_tools_text())

            # post_tool_call & subsequent tools continue updating Card 1
            dispatch_lifecycle_hook("post_tool_call", {"tool_name": "terminal", "result": "ok", "session_id": "sess_apr_1"})
            dispatch_lifecycle_hook("pre_tool_call", {"tool_name": "terminal", "args": {"command": "sleep 90"}, "session_id": "sess_apr_1"})
            dispatch_lifecycle_hook("post_tool_call", {"tool_name": "terminal", "result": "load ok", "session_id": "sess_apr_1"})
            await _asyncio.sleep(0)
            await _asyncio.sleep(0)

            # Post-approval degraded Gateway progress bubble is suppressed cleanly (zero extra IM_SEND!)
            calls_before_prog = len(tr.calls)
            prog_res = await adapter.send("oc_apr_flow", "💻 Running for i in 0 1 2 3 4 + 2 commands\n💻 Running sleep 90 + 11 commands")
            self.assertTrue(prog_res.success)
            self.assertTrue((prog_res.message_id or "").startswith("__feishu_card2_stream_progress__:"))
            edit_prog_res = await adapter.edit_message("oc_apr_flow", prog_res.message_id or "", "💻 Running date")
            self.assertTrue(edit_prog_res.success)
            self.assertEqual(len(tr.calls), calls_before_prog)

            # Final answer adopts Card 1 -> still only 2 IM messages total (Card 1 + Approval card)
            final_res = await adapter.send("oc_apr_flow", "Gemini app 已关闭，负载已恢复正常。")
            self.assertTrue(final_res.success)
            latest_tools = _latest_tools_text()
            self.assertNotIn("等待审批中", latest_tools)
            self.assertIn("- ✅ `terminal` — `osascript -e quit`", latest_tools)
            self.assertIn("- ✅ `terminal` — `sleep 90`", latest_tools)
            im_msgs = [c for c in tr.calls if c.get("method") in {"IM_SEND", "IM_REPLY"}]
            self.assertEqual(len(im_msgs), 2)
            final_body_puts = [
                c for c in tr.calls
                if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
                and c["paths"]["element_id"] == "md_body"
            ]
            self.assertEqual(final_body_puts[-1]["body"]["content"], "Gemini app 已关闭，负载已恢复正常。")

    async def test_thinking_only_finalize_during_card_creating_parks_and_adopts_single_card(self) -> None:
        import asyncio as _asyncio

        tr = FakeCardKitTransport()
        create_started = _asyncio.Event()
        allow_create = _asyncio.Event()
        orig_request_json = tr.request_json

        async def _gated_request_json(method: str, uri: str, *, body=None, paths=None, queries=None):
            if uri == "/open-apis/cardkit/v1/cards" and method == "POST":
                create_started.set()
                await allow_create.wait()
            return await orig_request_json(method, uri, body=body, paths=paths, queries=queries)

        tr.request_json = _gated_request_json  # type: ignore[method-assign]
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_race", "app_secret": "sec_race"})
        adapter = FeishuCard2Adapter(
            cfg,
            get_plugin_config=lambda _k, d=None: {"throttle_ms": 0}.get(_k, d),
            transport=tr,
        )
        adapter.remember_message_thread("om_race", "om_root_race")

        await adapter.send_stream_frame("", finalize=False, chat_id="oc_race", reply_to="om_race")
        session = adapter._stream_manager._sessions[("oc_race", "om_root_race")]
        env_map = {
            "HERMES_SESSION_PLATFORM": "feishu_card2",
            "HERMES_SESSION_CHAT_ID": "oc_race",
            "HERMES_SESSION_THREAD_ID": "om_root_race",
            "HERMES_SESSION_ID": "sess_race_1",
        }
        with patch("hermes_feishu_card2.turn_registry.get_session_env", side_effect=lambda k, d="": env_map.get(k, d)):
            dispatch_lifecycle_hook("on_stream_start", {"surface": "feishu_card2", "session_id": "sess_race_1"})
            dispatch_lifecycle_hook(
                "on_stream_delta",
                {"surface": "feishu_card2", "session_id": "sess_race_1", "kind": "reasoning", "delta": "First thought. "},
            )
            await _asyncio.wait_for(create_started.wait(), timeout=2.0)
            self.assertEqual(session.state, StreamState.CREATING)

            dispatch_lifecycle_hook(
                "on_stream_delta",
                {"surface": "feishu_card2", "session_id": "sess_race_1", "kind": "reasoning", "delta": "Second thought."},
            )
            finalize_task = _asyncio.create_task(
                adapter.send_stream_frame("✅", finalize=True, chat_id="oc_race", reply_to="om_race")
            )
            await _asyncio.sleep(0)
            allow_create.set()
            self.assertTrue(await _asyncio.wait_for(finalize_task, timeout=2.0))

        # Card 1 must be parked: no streaming_mode=False settings patch and no md_body PUT yet
        settings_before = [
            c for c in tr.calls if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/settings"
        ]
        self.assertEqual(settings_before, [])
        body_puts_before = [
            c for c in tr.calls
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
            and c["paths"]["element_id"] == "md_body"
        ]
        self.assertEqual(body_puts_before, [])

        final_res = await adapter.send("oc_race", "Single merged answer", reply_to="om_race")
        self.assertTrue(final_res.success)

        im_msgs = [c for c in tr.calls if c.get("method") in {"IM_SEND", "IM_REPLY"}]
        self.assertEqual(len(im_msgs), 1)
        body_puts_after = [
            c for c in tr.calls
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
            and c["paths"]["element_id"] == "md_body"
        ]
        self.assertEqual(body_puts_after[-1]["body"]["content"], "Single merged answer")

        thinking_contents: list[str] = []
        for call in tr.calls:
            uri = call.get("uri")
            if uri == "/open-apis/cardkit/v1/cards/:card_id/elements":
                for el in json.loads(call["body"]["elements"]):
                    for sub in el.get("elements", []):
                        if sub.get("element_id") == "thinking_md":
                            thinking_contents.append(sub.get("content", ""))
                        elif sub.get("element_id") == "think_div":
                            thinking_contents.append((sub.get("text") or {}).get("content", ""))
            elif uri == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id" and call.get("method") == "PUT":
                el = json.loads(call["body"]["element"])
                for sub in el.get("elements", []):
                    if sub.get("element_id") == "thinking_md":
                        thinking_contents.append(sub.get("content", ""))
            elif uri == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content" and call["paths"]["element_id"] == "thinking_md":
                thinking_contents.append(call["body"]["content"])
        self.assertIn("First thought. Second thought.", thinking_contents)

        settings_idx = [
            idx for idx, c in enumerate(tr.calls)
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/settings"
        ][-1]
        collapse_idx = [
            idx for idx, c in enumerate(tr.calls)
            if c.get("method") == "PATCH"
            and c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id"
            and c["paths"]["element_id"] == "thinking_panel"
        ][-1]
        self.assertGreater(collapse_idx, settings_idx)

    async def test_approval_boundary_during_card_creating_keeps_card_alive(self) -> None:
        import asyncio as _asyncio

        tr = FakeCardKitTransport()
        create_started = _asyncio.Event()
        allow_create = _asyncio.Event()
        orig_request_json = tr.request_json

        async def _gated_request_json(method: str, uri: str, *, body=None, paths=None, queries=None):
            if uri == "/open-apis/cardkit/v1/cards" and method == "POST":
                create_started.set()
                await allow_create.wait()
            return await orig_request_json(method, uri, body=body, paths=paths, queries=queries)

        tr.request_json = _gated_request_json  # type: ignore[method-assign]
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_apr_race", "app_secret": "sec_apr_race"})
        adapter = FeishuCard2Adapter(
            cfg,
            get_plugin_config=lambda _k, d=None: {"throttle_ms": 0}.get(_k, d),
            transport=tr,
        )

        await adapter.send_stream_frame("", finalize=False, chat_id="oc_apr_race", reply_to="om_apr_race")
        session = adapter._stream_manager._sessions[("oc_apr_race", "")]
        env_map = {
            "HERMES_SESSION_PLATFORM": "feishu_card2",
            "HERMES_SESSION_CHAT_ID": "oc_apr_race",
            "HERMES_SESSION_ID": "sess_apr_race",
        }
        with patch("hermes_feishu_card2.turn_registry.get_session_env", side_effect=lambda k, d="": env_map.get(k, d)):
            dispatch_lifecycle_hook("on_stream_start", {"surface": "feishu_card2", "session_id": "sess_apr_race"})
            dispatch_lifecycle_hook(
                "pre_tool_call",
                {"tool_name": "terminal", "args": {"command": "echo hi"}, "session_id": "sess_apr_race"},
            )
            await _asyncio.wait_for(create_started.wait(), timeout=2.0)
            self.assertEqual(session.state, StreamState.CREATING)

            boundary_task = _asyncio.create_task(
                adapter.send_stream_frame("⏸ 等待审批中...", finalize=True, chat_id="oc_apr_race", reply_to="om_apr_race")
            )
            await _asyncio.sleep(0)
            allow_create.set()
            self.assertTrue(await _asyncio.wait_for(boundary_task, timeout=2.0))

        self.assertEqual(session.state, StreamState.STREAMING)
        self.assertTrue(session.awaiting_approval_resume)
        self.assertIn("等待审批中", session._status_notice)

        body_puts_before = [
            c for c in tr.calls
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
            and c["paths"]["element_id"] == "md_body"
        ]
        self.assertEqual(body_puts_before, [])

        final_res = await adapter.send("oc_apr_race", "Done after approval.", reply_to="om_apr_race")
        self.assertTrue(final_res.success)
        im_msgs = [c for c in tr.calls if c.get("method") in {"IM_SEND", "IM_REPLY"}]
        self.assertEqual(len(im_msgs), 1)
        body_puts_after = [
            c for c in tr.calls
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
            and c["paths"]["element_id"] == "md_body"
        ]
        self.assertEqual(body_puts_after[-1]["body"]["content"], "Done after approval.")

    async def test_panel_non_prefix_updates_use_patch_and_prefix_appends_use_put(self) -> None:
        # Verify _apply_thinking_cap keeps a steady window even when a newline sits in the first quarter
        text_with_early_nl = "A" * 20 + "\n" + "B" * 200
        capped_a = _apply_thinking_cap(text_with_early_nl, 120)
        self.assertEqual(len(capped_a), 120)
        capped_b = _apply_thinking_cap(text_with_early_nl + "C", 120)
        self.assertEqual(len(capped_b), 120)

        # Verify _update_panel_markdown_element uses PUT on pure append and PATCH on non-prefix rewrite
        tr_helper = FakeCardKitTransport()
        helper_sess = CardStreamSession(
            transport=tr_helper,
            chat_id="oc_think_helper",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
        )
        helper_sess.card_id = "7300_helper"
        await helper_sess._update_panel_markdown_element("thinking_md", "Step 1 ", "Step 1 analyze.")
        await helper_sess._update_panel_markdown_element("thinking_md", "Step 1 analyze.", "… rewrite tail")
        helper_puts = [
            c for c in tr_helper.calls
            if c.get("method") == "PUT"
            and c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
            and c["paths"]["element_id"] == "thinking_md"
        ]
        helper_patches = [
            c for c in tr_helper.calls
            if c.get("method") == "PATCH"
            and c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id"
            and c["paths"]["element_id"] == "thinking_md"
        ]
        self.assertEqual(len(helper_puts), 1)
        self.assertEqual(helper_puts[0]["body"]["content"], "Step 1 analyze.")
        self.assertEqual(len(helper_patches), 1)
        self.assertEqual(json.loads(helper_patches[0]["body"]["partial_element"])["content"], "… rewrite tail")

        # Verify live fixed-window updates cap think_div via batch_update and finalize puts capped thinking_md
        tr = FakeCardKitTransport()
        session = CardStreamSession(
            transport=tr,
            chat_id="oc_think_patch",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
            thinking_max_chars=30,
        )
        await session.handle_frame("", finalize=False)
        await session.append_thinking_delta("Step 1 ")
        await session.append_thinking_delta("analyze.")
        await session.append_thinking_delta(" Checking logs and verification details now.")

        think_div_updates = [
            act["params"]["partial_element"]["text"]["content"]
            for c in tr.calls
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/batch_update"
            for act in json.loads(c["body"]["actions"])
            if act.get("action") == "partial_update_element" and act["params"].get("element_id") == "think_div"
        ]
        self.assertGreaterEqual(len(think_div_updates), 2)
        self.assertEqual(think_div_updates[0], "Step 1 analyze.")
        self.assertLessEqual(len(think_div_updates[-1]), 30)
        self.assertTrue(think_div_updates[-1].startswith("…"))

        await session.handle_frame("Done.", finalize=True)
        final_put = [
            c for c in tr.calls
            if c.get("method") == "PUT" and c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id"
        ][-1]
        final_panel = json.loads(final_put["body"]["element"])
        final_thinking = final_panel["elements"][0]["content"]
        self.assertLessEqual(len(final_thinking), 30)
        self.assertTrue(final_thinking.startswith("…"))

    async def test_tool_timeline_max_entries_rolls_one_line_at_a_time_via_patch(self) -> None:
        tr = FakeCardKitTransport()
        session = CardStreamSession(
            transport=tr,
            chat_id="oc_tool_roll",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
            tool_timeline_max_entries=3,
        )
        await session.handle_frame("", finalize=False)
        for i in range(1, 6):
            await session.record_tool_start("terminal", {"command": f"cmd_{i}"})
            await session.record_tool_end("terminal")

        # Live fixed-window mode must never create a 4th slot (tool_3) and rolls via batch_update
        live_slots: dict[str, str] = {}
        latest_header = ""
        for c in tr.calls:
            uri = c.get("uri") or ""
            if c.get("method") == "POST" and uri == "/open-apis/cardkit/v1/cards/:card_id/elements":
                for el in json.loads(c["body"]["elements"]):
                    latest_header = el["header"]["title"]["content"]
                    for sub in el.get("elements", []):
                        if str(sub.get("element_id", "")).startswith("tool_"):
                            live_slots[sub["element_id"]] = sub["text"]["content"]
            elif uri == "/open-apis/cardkit/v1/cards/:card_id/batch_update":
                for act in json.loads(c["body"]["actions"]):
                    kind = act.get("action")
                    params = act.get("params") or {}
                    if kind == "add_elements":
                        for sub in params.get("elements", []):
                            if str(sub.get("element_id", "")).startswith("tool_"):
                                live_slots[sub["element_id"]] = sub["text"]["content"]
                    elif kind == "partial_update_element":
                        eid = params.get("element_id")
                        if eid == "thinking_panel" and "header" in params.get("partial_element", {}):
                            latest_header = params["partial_element"]["header"]["title"]["content"]
                        elif str(eid).startswith("tool_"):
                            live_slots[eid] = params["partial_element"]["text"]["content"]

        self.assertEqual(sorted(live_slots.keys()), ["tool_0", "tool_1", "tool_2"])
        self.assertEqual(latest_header, "Tools (5 steps · latest 3)")
        self.assertIn("cmd_3", live_slots["tool_0"])
        self.assertIn("cmd_4", live_slots["tool_1"])
        self.assertIn("cmd_5", live_slots["tool_2"])

        # Finalize replaces live slots with full Markdown panel containing hidden marker + latest 3 commands
        await session.handle_frame("Done.", finalize=True)
        final_put = [
            c for c in tr.calls
            if c.get("method") == "PUT" and c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id"
        ][-1]
        final_tools = [
            sub["content"]
            for sub in json.loads(final_put["body"]["element"])["elements"]
            if sub.get("element_id") == "tools_md"
        ][0]
        lines = final_tools.splitlines()
        self.assertEqual(len(lines), 4)
        self.assertIn("2 earlier calls hidden", lines[0])
        self.assertNotIn("cmd_1", final_tools)
        self.assertNotIn("cmd_2", final_tools)
        self.assertIn("cmd_3", lines[1])
        self.assertIn("cmd_4", lines[2])
        self.assertIn("cmd_5", lines[3])

    async def test_fixed_window_mode_atomic_batch_updates_and_finalize_full_panel(self) -> None:
        tr = FakeCardKitTransport()
        session = CardStreamSession(
            transport=tr,
            chat_id="oc_fixed_win",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
            panel_streaming_mode="fixed-window",
            thinking_preview_lines=2,
        )
        await session.handle_frame("", finalize=False)
        await session.append_thinking_delta("Line one\n```python\nprint('hi')\n```\nLine two checking details.")
        for i in range(1, 6):
            await session.record_tool_start("terminal", {"command": f"echo step_{i}"})
            await session.record_tool_end("terminal")

        # Initial POST inserts collapsible_panel with think_div (plain_text, lines=2)
        post_calls = [c for c in tr.calls if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements"]
        self.assertEqual(len(post_calls), 1)
        init_panel = json.loads(post_calls[0]["body"]["elements"])[0]
        think_el = init_panel["elements"][0]
        self.assertEqual(think_el["tag"], "div")
        self.assertEqual(think_el["element_id"], "think_div")
        self.assertEqual(think_el["text"]["tag"], "plain_text")
        self.assertEqual(think_el["text"]["lines"], 2)
        self.assertNotIn("\n", think_el["text"]["content"])

        # Subsequent live updates are single atomic batch_update calls with chevron preserved
        batch_calls = [c for c in tr.calls if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/batch_update"]
        self.assertGreaterEqual(len(batch_calls), 5)
        for bc in batch_calls:
            for act in json.loads(bc["body"]["actions"]):
                if act.get("action") == "partial_update_element" and act["params"].get("element_id") == "thinking_panel":
                    hdr = act["params"]["partial_element"]["header"]
                    self.assertEqual(hdr["icon"]["token"], "down-small-ccm_outlined")

        # Body arrives and finalize executes settings -> PUT full markdown panel -> PATCH expanded=false
        await session.handle_frame("Final answer.", finalize=False)
        await session.handle_frame("Final answer.", finalize=True)
        settings_idx = [
            i for i, c in enumerate(tr.calls)
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/settings"
        ][-1]
        put_elems = [
            (i, c) for i, c in enumerate(tr.calls)
            if c.get("method") == "PUT" and c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id"
        ]
        self.assertEqual(len(put_elems), 1)
        put_idx, put_call = put_elems[0]
        self.assertGreater(put_idx, settings_idx)
        final_panel = json.loads(put_call["body"]["element"])
        self.assertFalse(final_panel["expanded"])
        self.assertIn("print('hi')", final_panel["elements"][0]["content"])
        tools_final = final_panel["elements"][2]["content"]
        for i in range(1, 6):
            self.assertIn(f"echo step_{i}", tools_final)

        collapse_idx = [
            i for i, c in enumerate(tr.calls)
            if c.get("method") == "PATCH"
            and c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id"
            and c["paths"]["element_id"] == "thinking_panel"
        ][-1]
        self.assertGreater(collapse_idx, put_idx)

    async def test_compact_mode_single_line_bar_and_post_close_atomic_swap(self) -> None:
        # 1. Complex turn with thinking, tools, and streaming body
        tr = FakeCardKitTransport()
        session = CardStreamSession(
            transport=tr,
            chat_id="oc_compact",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
            panel_streaming_mode="compact",
        )
        await session.handle_frame("", finalize=False)
        await session.append_thinking_delta("Analyze cluster metrics cleanly.")
        await session.record_tool_start("terminal", {"command": "kubectl get pods"})
        await session.handle_frame("Streaming answer part 1. ", finalize=False)
        await session.record_tool_end("terminal")

        # Never insert collapsible_panel or delete status_placeholder while streaming
        self.assertEqual(
            [c for c in tr.calls if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements"],
            [],
        )
        self.assertEqual(
            [
                c for c in tr.calls
                if c.get("method") == "DELETE" and (c.get("paths") or {}).get("element_id") == "status_placeholder"
            ],
            [],
        )
        status_patches = [
            json.loads(c["body"]["partial_element"])["text"]
            for c in tr.calls
            if c.get("method") == "PATCH"
            and c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id"
            and c["paths"]["element_id"] == "status_placeholder"
        ]
        self.assertGreaterEqual(len(status_patches), 3)
        self.assertTrue(all(p["lines"] == 1 for p in status_patches))
        self.assertTrue(any("kubectl get pods" in p["content"] for p in status_patches))

        # Finalize closes streaming_mode first, then performs ONE atomic batch_update swapping bar for panel
        await session.handle_frame("Streaming answer part 1. Done.", finalize=True)
        settings_idx = [
            i for i, c in enumerate(tr.calls)
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/settings"
        ][-1]
        batch_swaps = [
            (i, json.loads(c["body"]["actions"]))
            for i, c in enumerate(tr.calls)
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/batch_update"
        ]
        self.assertEqual(len(batch_swaps), 1)
        swap_idx, actions = batch_swaps[0]
        self.assertGreater(swap_idx, settings_idx)
        self.assertEqual(actions[0]["action"], "delete_elements")
        self.assertEqual(actions[0]["params"]["element_ids"], ["status_placeholder"])
        self.assertEqual(actions[1]["action"], "add_elements")
        self.assertEqual(actions[1]["params"]["target_element_id"], "md_body")
        self.assertEqual(actions[1]["params"]["type"], "insert_before")
        swapped_panel = actions[1]["params"]["elements"][0]
        self.assertEqual(swapped_panel["element_id"], "thinking_panel")
        self.assertFalse(swapped_panel["expanded"])
        self.assertEqual(swapped_panel["elements"][0]["content"], "Analyze cluster metrics cleanly.")
        self.assertIn("kubectl get pods", swapped_panel["elements"][2]["content"])

        # 2. Simple Q&A in compact mode deletes status_placeholder immediately on first body chunk
        tr_simple = FakeCardKitTransport()
        simple = CardStreamSession(
            transport=tr_simple,
            chat_id="oc_compact_qa",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
            panel_streaming_mode="compact",
        )
        await simple.handle_frame("Direct answer.", finalize=False)
        await simple.handle_frame("Direct answer.", finalize=True)
        self.assertEqual(
            [c for c in tr_simple.calls if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements"],
            [],
        )
        self.assertEqual(
            [c for c in tr_simple.calls if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/batch_update"],
            [],
        )
        self.assertEqual(
            [
                c["paths"]["element_id"]
                for c in tr_simple.calls
                if c.get("method") == "DELETE" and c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id"
            ],
            ["status_placeholder"],
        )

    async def test_compact_mode_re_inserts_status_bar_if_tool_arrives_after_body_preamble(self) -> None:
        tr = FakeCardKitTransport()
        session = CardStreamSession(
            transport=tr,
            chat_id="oc_compact_reinsert",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
            panel_streaming_mode="compact",
        )
        # Body preamble arrives BEFORE any thinking/tool activity -> status_placeholder deleted
        await session.handle_frame("Let me check that for you.", finalize=False)
        deletes_before = [
            c for c in tr.calls
            if c.get("method") == "DELETE" and (c.get("paths") or {}).get("element_id") == "status_placeholder"
        ]
        self.assertEqual(len(deletes_before), 1)
        self.assertTrue(session._status_deleted)

        # Tool starts after body deleted placeholder -> must re-insert compact status bar before md_body
        await session.record_tool_start("read_file", {"path": "README.md"})
        re_inserts = [
            c for c in tr.calls
            if c.get("method") == "POST" and c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements"
        ]
        self.assertEqual(len(re_inserts), 1)
        self.assertEqual(re_inserts[0]["body"]["target_element_id"], "md_body")
        self.assertEqual(re_inserts[0]["body"]["type"], "insert_before")
        bar = json.loads(re_inserts[0]["body"]["elements"])[0]
        self.assertEqual(bar["element_id"], "status_placeholder")
        self.assertEqual(bar["text"]["lines"], 1)
        self.assertIn("README.md", bar["text"]["content"])
        self.assertFalse(session._status_deleted)

        await session.record_tool_end("read_file")
        await session.handle_frame("Let me check that for you. Checked!", finalize=True)
        batch_swaps = [
            json.loads(c["body"]["actions"])
            for c in tr.calls
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/batch_update"
        ]
        self.assertEqual(len(batch_swaps), 1)
        self.assertEqual(batch_swaps[0][0]["action"], "delete_elements")
        self.assertEqual(batch_swaps[0][1]["action"], "add_elements")
        self.assertFalse(batch_swaps[0][1]["params"]["elements"][0]["expanded"])

    async def test_progress_overlay_strips_repeat_counter_lines_and_bare_terminal_continuations(self) -> None:
        # Repeat counter lines emitted by Hermes _append_progress_repeat_count after fenced terminal blocks
        repeat_overlay = (
            "💻 terminal\n"
            "```\n"
            "cd /home/ubuntu/.hermes/hermes-agent ...\n"
            "```\n"
            "```\n"
            "cd /home/ubuntu/.hermes/hermes-agent ...\n"
            "```\n"
            "(×2)\n"
            "```\n"
            "cd /home/ubuntu/.hermes/hermes-agent ...\n"
            "```\n"
            "(×3)"
        )
        self.assertTrue(_is_progress_overlay_block(repeat_overlay))
        self.assertEqual(_strip_tool_progress_overlay(repeat_overlay), "")
        self.assertEqual(
            _strip_tool_progress_overlay(f"正在排查更新状态\n\n---\n{repeat_overlay}"),
            "正在排查更新状态",
        )

        # Standalone repeat counter without a preceding closed code block must NOT be mistaken for overlay
        self.assertFalse(_is_progress_overlay_block("(×2)"))

        # Headerless consecutive terminal blocks (emitted when Hermes last_was_terminal_block=True)
        bare_terminal_blocks = (
            "```\n"
            "cd /home/ubuntu/.hermes/hermes-agent ...\n"
            "```\n"
            "(×4)\n"
            "```\n"
            "systemctl --user list-units 'hermes*'...\n"
            "```"
        )
        # Without opt-in, ordinary bare code blocks are never stripped
        self.assertFalse(_is_progress_overlay_block(bare_terminal_blocks))
        # With opt-in (active terminal tool turn), bare headerless fences ARE stripped
        self.assertTrue(_is_progress_overlay_block(bare_terminal_blocks, allow_bare_code_blocks=True))
        self.assertEqual(_strip_tool_progress_overlay(bare_terminal_blocks, allow_bare_code_blocks=True), "")
        # Language-tagged fences (e.g. ```python) are NOT Hermes terminal overlays and must stay untouched
        tagged_code = "```python\nprint('hello')\n```"
        self.assertFalse(_is_progress_overlay_block(tagged_code, allow_bare_code_blocks=True))
        self.assertEqual(_strip_tool_progress_overlay(tagged_code, allow_bare_code_blocks=True), tagged_code)

        # End-to-end streaming session: repeat-counted & bare terminal overlays stay out of md_body,
        # while a real final answer (even a bare code block) is still delivered on finalize=True.
        tr = FakeCardKitTransport()
        session = CardStreamSession(
            transport=tr,
            chat_id="oc_repeat_overlay",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
        )
        await session.record_tool_start("terminal", {"command": "cd /home/ubuntu/.hermes/hermes-agent && git status"})
        await session.handle_frame(f"{repeat_overlay} ▉", finalize=False)
        await session.handle_frame(f"{bare_terminal_blocks} ▉", finalize=False)
        body_puts = [
            c for c in tr.calls
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
            and c["paths"]["element_id"] == "md_body"
        ]
        self.assertEqual(body_puts, [])

        final_code = "```\nv1.0.8\n```"
        await session.handle_frame(final_code, finalize=True)
        body_puts = [
            c for c in tr.calls
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
            and c["paths"]["element_id"] == "md_body"
        ]
        self.assertEqual(body_puts[-1]["body"]["content"], final_code)

        # Adapter.send() suppresses non-notify bare terminal progress while an active terminal stream runs,
        # but never suppresses a notify=True final send.
        tr_adapter = FakeCardKitTransport()
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_ov", "app_secret": "sec_ov"})
        adapter = FeishuCard2Adapter(cfg, get_plugin_config=lambda _k, d=None: d, transport=tr_adapter)
        await adapter.send_stream_frame("", finalize=False, chat_id="oc_ov")
        active_sess = adapter._stream_manager._sessions[("oc_ov", "")]
        await active_sess.record_tool_start("terminal", {"command": "ls"})

        suppressed = await adapter.send("oc_ov", bare_terminal_blocks)
        self.assertTrue(suppressed.success)
        self.assertTrue((suppressed.message_id or "").startswith(VIRTUAL_PROGRESS_MSG_PREFIX))

        final_res = await adapter.send("oc_ov", "```\nreal final output\n```", metadata={"notify": True})
        self.assertTrue(final_res.success)
        self.assertFalse((final_res.message_id or "").startswith(VIRTUAL_PROGRESS_MSG_PREFIX))
        await adapter._stream_manager.close_all()

    async def test_cardkit_request_retries_transient_5xx_and_429(self) -> None:
        async def _no_sleep(_delay: float) -> None:
            return None

        # Two transient 502 responses followed by 200 OK must recover in-place without falling back to static
        tr = FakeCardKitTransport()
        tr.next_put_codes = [502, 502]
        session = CardStreamSession(
            transport=tr,
            chat_id="oc_502_recover",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
        )
        with patch("hermes_feishu_card2.card_stream.asyncio.sleep", side_effect=_no_sleep):
            ok = await session.handle_frame("Recovered after 502", finalize=False)
            self.assertTrue(ok)
            self.assertEqual(session.state, StreamState.STREAMING)
            self.assertFalse(session._used_fallback_static)
            fin_ok = await session.handle_frame("Recovered after 502!", finalize=True)
            self.assertTrue(fin_ok)
            self.assertFalse(session._used_fallback_static)

        body_puts = [
            c for c in tr.calls
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
            and c["paths"]["element_id"] == "md_body"
        ]
        # 2 failed 502 attempts + 1 succeeded attempt for interim + 1 succeeded attempt for finalize
        self.assertEqual(len(body_puts), 4)

        # Persistent 502 (3 consecutive failures > max 2 retries) still degrades cleanly to static fallback
        tr_fail = FakeCardKitTransport()
        tr_fail.next_put_codes = [502, 502, 502]
        session_fail = CardStreamSession(
            transport=tr_fail,
            chat_id="oc_502_exhaust",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
        )
        with patch("hermes_feishu_card2.card_stream.asyncio.sleep", side_effect=_no_sleep):
            ok = await session_fail.handle_frame("Will fallback", finalize=False)
            # Mid-stream degrade defers delivery to finalize; False would make core re-send the answer.
            self.assertTrue(ok)
            self.assertEqual(session_fail.state, StreamState.FALLBACK_STATIC)
            await session_fail.handle_frame("Will fallback", finalize=True)
            self.assertTrue(session_fail._used_fallback_static)

        # Transient 503/429 on panel batch_update also recovers cleanly
        tr_503 = FakeCardKitTransport()
        tr_503.next_put_codes = [503, 429]
        session_503 = CardStreamSession(
            transport=tr_503,
            chat_id="oc_503_429_recover",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
        )
        with patch("hermes_feishu_card2.card_stream.asyncio.sleep", side_effect=_no_sleep):
            ok = await session_503.handle_frame("Recovered after 503 and 429", finalize=False)
            self.assertTrue(ok)
            self.assertEqual(session_503.state, StreamState.STREAMING)


class TestBusyAckNoticeMatcher(unittest.TestCase):
    def test_matches_busy_ack_heads_across_locales_with_and_without_detail(self) -> None:
        from hermes_feishu_card2.adapter import _BUSY_ACK_STATIC_HEADS

        samples = [
            "↪ Redirected current run",
            "↪ Redirected current run. I'll adjust using your correction.",
            "↪ Redirected current run (iteration 4/500). I'll adjust using your correction.",
            "↪️ Redirected current run (iteration 4/500). I'll adjust using your correction.",
            "⏩ Steered into current run. Your message arrives after the next tool call.",
            "⏩ Steered into current run (iteration 4/500). Your message arrives after the next tool call.",
            "⏩ Steered into current run and its active subagent(s) (iteration 4/500). Your message arrives after their next tool call.",
            "⏳ Queued for the next turn. I'll respond once the current task finishes.",
            "⏳ Queued for the next turn (iteration 4/500). I'll respond once the current task finishes.",
            "⏳ Subagent working (iteration 4/500) — your message is queued for when it finishes.",
            "⏳ Compressing context (iteration 4/500) — your message is queued for when it finishes.",
            "⚡ Interrupting current task. I'll respond to your message shortly.",
            "⚡ Interrupting current task (iteration 4/500). I'll respond to your message shortly.",
            "↪ 已重定向当前运行。我会根据你的更正进行调整。",
            "↪ 已重定向当前运行 (iteration 4/500)。我会根据你的更正进行调整。",
            "⏩ 已引导至当前运行及其活跃的子代理 (iteration 4/500)。",
            "⏳ 已排队至下一回合。当前任务完成后我会回复。",
            "⚡ 正在中断当前任务（iteration 4/500）。",
            "↪ 已重新導向目前的執行。",
            "⏳ 子代理工作中。",
        ]
        for sample in samples:
            with self.subTest(sample=sample):
                self.assertTrue(_is_busy_ack_notice(sample))

        # Every built-in locale head matches bare and with Hermes's detail/tail suffixes.
        self.assertEqual(len(_BUSY_ACK_STATIC_HEADS), 17 * 7)
        for head in _BUSY_ACK_STATIC_HEADS:
            for suffix in ("", " (iteration 4/500)", ". tail"):
                with self.subTest(head=head, suffix=suffix):
                    self.assertTrue(_is_busy_ack_notice(head + suffix))

    def test_rejects_non_busy_ack_messages(self) -> None:
        rejected = [
            "",
            "   ",
            "↪ Redirected current run.\n\nQueue messages while busy with /busy queue.",
            "↪ Redirected current run (iteration 4/500).\n\nQueue messages while busy.",
            "⏳ Agent is running — `/model` can't run mid-turn. Wait for the current response or `/stop` first.",
            "⏳ Gateway is restarting — queued for the next turn after it comes back.",
            "⏳ This agent is draining for a maintenance action and isn't accepting new turns right now.",
            "⏳ Working — 3 min — iteration 22/500, terminal",
            "⏳ Working — 3 min — receiving stream response",
            "⏳ Saved and will be answered when the current run finishes.",
            "⏳ Here is an ordinary assistant reply that happens to start with an emoji.",
            "⚡ Here's a fun fact for you.",
            "↪ Redirected current run (iteration 4/500). " + ("x" * 260),
            "not a busy ack",
        ]
        for sample in rejected:
            with self.subTest(sample=sample[:80]):
                self.assertFalse(_is_busy_ack_notice(sample))


if __name__ == "__main__":
    unittest.main()
