"""Regression tests for Batch 3 (CR-08..CR-12): interrupt panels, 300317 retry, mentions, LRU caps, error codes, scopes."""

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
from gateway.platforms.event import MessageType  # noqa: E402
from hermes_feishu_card2.adapter import FeishuCard2Adapter  # noqa: E402
from hermes_feishu_card2.card_actions import CardActionRouter  # noqa: E402
from hermes_feishu_card2.card_stream import (  # noqa: E402
    CardStreamSession,
    ERR_CARD_INTERACTING,
    ERR_CARD_PERMISSION_OR_LIMIT,
    ERR_CARD_SCHEMA_OR_CONTENT,
    ERR_CARD_STREAMING_CLOSED,
    ERR_SEQUENCE_CONFLICT,
    StreamState,
)
from hermes_feishu_card2.i18n import t  # noqa: E402
from hermes_feishu_card2.transport import FeishuApiResult  # noqa: E402


class _Batch3Transport:
    def __init__(self) -> None:
        self.calls: list[dict] = []
        self.card_seq = 0
        self.msg_seq = 0
        self.fail_once_codes: dict[tuple[str, str], list[int]] = {}

    async def request_json(self, method: str, uri: str, *, body=None, paths=None, queries=None) -> FeishuApiResult:
        self.calls.append({"method": method, "uri": uri, "body": body, "paths": paths})
        if uri == "/open-apis/cardkit/v1/cards" and method == "POST":
            self.card_seq += 1
            return FeishuApiResult(ok=True, code=0, data={"card_id": f"b3_{self.card_seq}"})
        queue = self.fail_once_codes.get((method, uri))
        if queue:
            code = queue.pop(0)
            if code != 0:
                return FeishuApiResult(ok=False, code=code, msg=f"simulated error {code}")
        return FeishuApiResult(ok=True, code=0, data={})

    async def send_message(self, receive_id: str, msg_type: str, content: str, *, receive_id_type: str = "chat_id", req_uuid=None) -> FeishuApiResult:
        self.msg_seq += 1
        self.calls.append({"method": "IM_SEND", "receive_id": receive_id, "msg_type": msg_type, "content": content})
        return FeishuApiResult(ok=True, code=0, data={"message_id": f"om_b3_{self.msg_seq}"})

    async def reply_message(self, message_id: str, msg_type: str, content: str, *, reply_in_thread: bool = False, req_uuid=None) -> FeishuApiResult:
        self.msg_seq += 1
        self.calls.append({"method": "IM_REPLY", "reply_to": message_id, "reply_in_thread": reply_in_thread, "msg_type": msg_type, "content": content})
        return FeishuApiResult(ok=True, code=0, data={"message_id": f"om_b3r_{self.msg_seq}"})


class TestCR08InterruptAndSequenceRetry(unittest.IsolatedAsyncioTestCase):
    async def test_interrupt_finalizes_collapsed_panel_in_fixed_window_mode(self) -> None:
        tr = _Batch3Transport()
        sess = CardStreamSession(
            transport=tr,
            chat_id="oc_int_fw",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
            panel_streaming_mode="fixed-window",
        )
        await sess.handle_frame("", finalize=False)
        await sess.append_thinking_delta("Inspecting cluster state")
        await sess.record_tool_start("terminal", {"command": "kubectl get pods"})
        await sess.set_status_notice("⏳ Working — 2 min")
        await sess.handle_frame("Partial reply", finalize=False)
        await sess.interrupt("Stopped by user")

        self.assertEqual(sess.state, StreamState.CLOSED)
        settings_idx = max(
            i for i, c in enumerate(tr.calls) if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/settings"
        )
        panel_puts = [
            (i, json.loads(c["body"]["element"]))
            for i, c in enumerate(tr.calls)
            if c.get("method") == "PUT"
            and c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id"
            and (c.get("paths") or {}).get("element_id") == "thinking_panel"
        ]
        self.assertTrue(panel_puts, "fixed-window interrupt must replace live preview with final collapsed panel")
        put_idx, panel = panel_puts[-1]
        self.assertGreater(put_idx, settings_idx, "Final panel swap must happen after streaming_mode=False")
        self.assertFalse(panel["expanded"])
        serialized = json.dumps(panel, ensure_ascii=False)
        self.assertIn("Inspecting cluster state", serialized)
        self.assertIn("kubectl get pods", serialized)
        self.assertNotIn("⏳ `terminal`", serialized)
        self.assertNotIn("Working — 2 min", serialized)

    async def test_interrupt_finalizes_collapsed_panel_in_compact_mode(self) -> None:
        tr = _Batch3Transport()
        sess = CardStreamSession(
            transport=tr,
            chat_id="oc_int_cmp",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
            panel_streaming_mode="compact",
        )
        await sess.handle_frame("", finalize=False)
        await sess.append_thinking_delta("Deep reasoning trace")
        await sess.record_tool_start("read_file", {"path": "adapter.py"})
        await sess.record_tool_end("read_file")
        await sess.handle_frame("Partial compact reply", finalize=False)
        await sess.interrupt("Stopped by user")

        self.assertEqual(sess.state, StreamState.CLOSED)
        batch_calls = [
            json.loads(c["body"]["actions"])
            for c in tr.calls
            if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/batch_update"
        ]
        self.assertTrue(batch_calls, "compact interrupt must swap status bar for collapsed full Markdown panel")
        add_actions = [a for a in batch_calls[-1] if a.get("action") == "add_elements"]
        self.assertEqual(len(add_actions), 1)
        panel = add_actions[0]["params"]["elements"][0]
        self.assertEqual(panel["element_id"], "thinking_panel")
        self.assertFalse(panel["expanded"])
        serialized = json.dumps(panel, ensure_ascii=False)
        self.assertIn("Deep reasoning trace", serialized)
        self.assertIn("adapter.py", serialized)

    async def test_300317_retries_on_batch_update_and_patch_settings(self) -> None:
        tr = _Batch3Transport()
        tr.fail_once_codes[("POST", "/open-apis/cardkit/v1/cards/:card_id/batch_update")] = [ERR_SEQUENCE_CONFLICT]
        tr.fail_once_codes[("PATCH", "/open-apis/cardkit/v1/cards/:card_id/settings")] = [ERR_SEQUENCE_CONFLICT]

        sess = CardStreamSession(
            transport=tr,
            chat_id="oc_seq",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
        )
        await sess.handle_frame("", finalize=False)
        await sess.append_thinking_delta("Step 1")
        await sess.append_thinking_delta(" Step 2")  # triggers batch_update -> hits 300317 -> retries cleanly
        await sess.handle_frame("Final answer", finalize=True)  # triggers PATCH /settings -> hits 300317 -> retries cleanly

        batch_calls = [c for c in tr.calls if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/batch_update"]
        self.assertEqual(len(batch_calls), 2)
        self.assertGreaterEqual(batch_calls[1]["body"]["sequence"], batch_calls[0]["body"]["sequence"] + 10)
        # One logical write keeps one uuid across replays so CardKit can dedupe it.
        self.assertEqual(batch_calls[1]["body"]["uuid"], batch_calls[0]["body"]["uuid"])

        settings_calls = [c for c in tr.calls if c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/settings"]
        self.assertEqual(len(settings_calls), 2)
        self.assertGreaterEqual(settings_calls[1]["body"]["sequence"], settings_calls[0]["body"]["sequence"] + 10)
        self.assertEqual(settings_calls[1]["body"]["uuid"], settings_calls[0]["body"]["uuid"])


class TestCR09MentionsAndBotMentioned(unittest.TestCase):
    def test_extract_inbound_text_preserves_other_user_mentions(self) -> None:
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_m", "app_secret": "sec_m"})
        adapter = FeishuCard2Adapter(cfg, get_plugin_config=lambda _k, d=None: d, transport=MagicMock())
        adapter._bot_open_id = "ou_bot_1"
        adapter._bot_name = "Hermes"

        mentions = [
            types.SimpleNamespace(key="@_user_1", name="Hermes", id=types.SimpleNamespace(open_id="ou_bot_1")),
            types.SimpleNamespace(key="@_user_2", name="Alice", id=types.SimpleNamespace(open_id="ou_alice")),
            types.SimpleNamespace(key="@_user_10", name="Bob", id=types.SimpleNamespace(open_id="ou_bob")),
        ]
        text, kind, _ = adapter._extract_inbound_text(
            "text",
            json.dumps({"text": "@_user_1 请通知 @_user_2 和 @_user_10 开会"}, ensure_ascii=False),
            mentions,
        )
        self.assertEqual(kind, MessageType.TEXT)
        self.assertEqual(text, "请通知 @Alice 和 @Bob 开会")

    def test_bot_mentioned_does_not_fail_open_when_bot_identity_unknown(self) -> None:
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_m", "app_secret": "sec_m"})
        adapter = FeishuCard2Adapter(cfg, get_plugin_config=lambda _k, d=None: d, transport=MagicMock())
        adapter._bot_open_id = ""
        adapter._bot_name = ""

        other_mention = [
            types.SimpleNamespace(key="@_user_1", name="Alice", id=types.SimpleNamespace(open_id="ou_alice"))
        ]
        self.assertFalse(adapter._bot_mentioned(other_mention))


class TestCR10CR11CR12LruErrorCodesAndScopes(unittest.IsolatedAsyncioTestCase):
    def test_cr10_approvals_and_clarify_caches_are_bounded_lru(self) -> None:
        adapter = MagicMock()
        router = CardActionRouter(adapter)

        for i in range(600):
            router.remember_approval(request_id=f"req_{i}", session_key=f"s_{i}", command=f"cmd_{i}", chat_id="oc_1")
            router.remember_clarify(f"clr_{i}", f"om_{i}", f"q_{i}", chat_id="oc_1")

        self.assertEqual(len(router._approvals), router._MAX_APPROVAL_ENTRIES)
        self.assertEqual(len(router._clarify_messages), router._MAX_CLARIFY_ENTRIES)
        self.assertNotIn("req_0", router._approvals)
        self.assertIn("req_599", router._approvals)
        self.assertNotIn("clr_0", router._clarify_messages)
        self.assertIn("clr_599", router._clarify_messages)

    async def test_cr11_error_code_aliases_and_200810_backoff_retry(self) -> None:
        self.assertEqual(ERR_CARD_INTERACTING, 200810)
        self.assertEqual(ERR_CARD_PERMISSION_OR_LIMIT, 200810)
        self.assertEqual(ERR_CARD_STREAMING_CLOSED, 300309)
        self.assertEqual(ERR_CARD_SCHEMA_OR_CONTENT, 300309)

        # Transient 200810 -> brief sleep + retry succeeds
        tr_ok = _Batch3Transport()
        tr_ok.fail_once_codes[("PUT", "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content")] = [
            ERR_CARD_INTERACTING
        ]
        sess_ok = CardStreamSession(transport=tr_ok, chat_id="oc_200810_ok", throttle_ms=0, qps_limit=1000.0)
        with patch("hermes_feishu_card2.card_stream.asyncio.sleep", AsyncMock()) as mock_sleep:
            await sess_ok.handle_frame("hello", finalize=False)
            self.assertEqual(sess_ok.state, StreamState.STREAMING)
            mock_sleep.assert_awaited_once_with(0.3)

        # Persistent 200810 -> degrades to FALLBACK_STATIC after retry
        tr_fail = _Batch3Transport()
        tr_fail.fail_once_codes[("PUT", "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content")] = [
            ERR_CARD_INTERACTING,
            ERR_CARD_INTERACTING,
        ]
        sess_fail = CardStreamSession(transport=tr_fail, chat_id="oc_200810_fail", throttle_ms=0, qps_limit=1000.0)
        with patch("hermes_feishu_card2.card_stream.asyncio.sleep", AsyncMock()):
            await sess_fail.handle_frame("hello", finalize=False)
            self.assertEqual(sess_fail.state, StreamState.FALLBACK_STATIC)

    def test_cr12_setup_wizard_scopes_include_readonly_permissions(self) -> None:
        for lang in ("en", "zh"):
            step3 = t("setup_step_3", lang)
            self.assertIn("im:message:readonly", step3)
            self.assertIn("im:chat:readonly", step3)


if __name__ == "__main__":
    unittest.main()
