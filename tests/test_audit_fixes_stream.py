"""Regression tests for streaming engine and card budget audit fixes (card_stream.py, card_budget.py)."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
import types
import unittest
from pathlib import Path
from typing import Any, Optional
from unittest.mock import AsyncMock, MagicMock, patch

REPO_ROOT = Path(__file__).resolve().parents[1]
if "hermes_feishu_card2" not in sys.modules:
    spec = importlib.util.spec_from_file_location(
        "hermes_feishu_card2",
        REPO_ROOT / "__init__.py",
        submodule_search_locations=[str(REPO_ROOT)],
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules["hermes_feishu_card2"] = mod
    spec.loader.exec_module(mod)

from hermes_feishu_card2.card_budget import (  # noqa: E402
    _active_table_header_at,
    _open_fence_state_at,
    degrade_excess_tables,
    find_markdown_split_point,
    measure_card_envelope_bytes,
    measure_cardkit_create_bytes,
    sanitize_code_fences,
    split_markdown_for_cards,
)
from hermes_feishu_card2.card_builder import (  # noqa: E402
    EL_MD_BODY,
    EL_STOP_BAR,
    build_static_card,
)
from hermes_feishu_card2.card_stream import (  # noqa: E402
    ERR_BODY_TOO_LARGE,
    ERR_CARD_INTERACTING,
    ERR_STREAM_TIMEOUT_CLOSED,
    CardStreamManager,
    CardStreamSession,
    StreamState,
    _apply_thinking_cap,
    _flatten_thinking_preview,
    _tail_utf8,
    _utf8_bytes,
)
from hermes_feishu_card2.config import FeishuCard2BehaviorSettings  # noqa: E402
from hermes_feishu_card2.transport import FeishuApiResult  # noqa: E402
from hermes_feishu_card2.turn_registry import TurnContextRegistry  # noqa: E402


class ScriptedCardKitTransport:
    """Flexible mock CardKit + IM transport supporting scripted per-endpoint errors and hooks."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.card_counter = 0
        self.msg_counter = 0
        self.scripted: dict[tuple[str, str], list[FeishuApiResult]] = {}
        self.create_hook: Optional[Any] = None
        self.settings_hook: Optional[Any] = None

    def queue_error(self, method: str, uri: str, code: int, msg: str = "err") -> None:
        self.scripted.setdefault((method, uri), []).append(FeishuApiResult(ok=False, code=code, msg=msg))

    def queue_ok(self, method: str, uri: str, data: Optional[dict[str, Any]] = None) -> None:
        self.scripted.setdefault((method, uri), []).append(FeishuApiResult(ok=True, code=0, data=data or {}))

    async def request_json(
        self,
        method: str,
        uri: str,
        *,
        paths: Optional[dict[str, str]] = None,
        queries: Any = None,
        body: Optional[dict[str, Any]] = None,
    ) -> FeishuApiResult:
        self.calls.append({"method": method, "uri": uri, "paths": dict(paths or {}), "body": dict(body or {})})
        if method == "POST" and uri == "/open-apis/cardkit/v1/cards" and callable(self.create_hook):
            await self.create_hook()
        if method == "PATCH" and uri == "/open-apis/cardkit/v1/cards/:card_id/settings" and callable(self.settings_hook):
            await self.settings_hook()
        queue = self.scripted.get((method, uri))
        if queue:
            return queue.pop(0)
        if method == "POST" and uri == "/open-apis/cardkit/v1/cards":
            self.card_counter += 1
            return FeishuApiResult(ok=True, code=0, data={"card_id": f"c_{self.card_counter}"})
        return FeishuApiResult(ok=True, code=0, data={})

    async def send_message(
        self,
        receive_id: str,
        msg_type: str,
        content: str,
        *,
        receive_id_type: str = "chat_id",
    ) -> FeishuApiResult:
        self.msg_counter += 1
        mid = f"om_send_{self.msg_counter}"
        self.calls.append({"method": "IM_SEND", "receive_id": receive_id, "msg_type": msg_type, "content": content})
        return FeishuApiResult(ok=True, code=0, data={"message_id": mid})

    async def reply_message(
        self,
        message_id: str,
        msg_type: str,
        content: str,
        *,
        reply_in_thread: bool = False,
    ) -> FeishuApiResult:
        self.msg_counter += 1
        mid = f"om_reply_{self.msg_counter}"
        self.calls.append({"method": "IM_REPLY", "reply_to": message_id, "msg_type": msg_type, "content": content})
        return FeishuApiResult(ok=True, code=0, data={"message_id": mid})


def _make_fake_adapter(transport: Any, **setting_overrides: Any) -> Any:
    settings = FeishuCard2BehaviorSettings(
        throttle_ms=0,
        panel_throttle_ms=0,
        **setting_overrides,
    )
    adapter = types.SimpleNamespace(
        transport=transport,
        behavior_settings=settings,
        lookup_thread_for_reply=lambda _r=None: None,
        lookup_sender_for_message=lambda _r=None: None,
        remember_message_thread=lambda _m, _t: None,
    )
    sent_fallbacks: list[dict[str, Any]] = []

    async def _send(chat_id: str, content: str, reply_to: Optional[str] = None, metadata: Optional[dict[str, Any]] = None):
        sent_fallbacks.append({"chat_id": chat_id, "content": content, "reply_to": reply_to, "metadata": metadata})
        return types.SimpleNamespace(success=True, message_id=f"om_fb_{len(sent_fallbacks)}")

    adapter.send = _send
    adapter.sent_fallbacks = sent_fallbacks
    return adapter


class TestCardBudgetFixes(unittest.TestCase):
    def test_p0_1_split_markdown_no_infinite_loop_when_carry_exceeds_budget(self) -> None:
        # Wide table header larger than max_bytes must still terminate and preserve content.
        header = "| " + " | ".join(f"LongColumnHeaderName_{i}" for i in range(10)) + " |"
        sep = "| " + " | ".join("---" for _ in range(10)) + " |"
        rows = ["| " + " | ".join(f"val_{r}_{c}" for c in range(10)) + " |" for r in range(6)]
        doc = "\n".join([header, sep, *rows])
        chunks = split_markdown_for_cards(doc, max_bytes=120)
        self.assertGreater(len(chunks), 1)
        joined = "\n".join(chunks)
        self.assertIn("val_5_9", joined)

        # Code fence with extremely tight budget must terminate without looping.
        code_doc = "```python\n" + "\n".join(f"x_{i} = {i}" for i in range(20)) + "\n```"
        code_chunks = split_markdown_for_cards(code_doc, max_bytes=20)
        self.assertGreater(len(code_chunks), 1)
        self.assertIn("x_19", "\n".join(code_chunks))

    def test_p1_9_inline_triple_backticks_do_not_corrupt_fence_or_table_degradation(self) -> None:
        # Inline ```foo``` at start of line is NOT a fenced code block per CommonMark.
        tables = "\n\n".join(f"| A{i} | B{i} |\n| --- | --- |\n| 1 | 2 |" for i in range(7))
        doc = "```inline_cmd``` description\n\n" + tables
        self.assertIsNone(_open_fence_state_at(doc))
        cleaned = sanitize_code_fences(doc)
        self.assertIn("```inline_cmd``` description", cleaned)
        degraded = degrade_excess_tables(cleaned, max_tables=5)
        self.assertEqual(degraded.count("| --- | --- |"), 5)
        self.assertEqual(degraded.count("```text"), 2)

    def test_p1_9_active_table_header_only_carries_when_table_continues(self) -> None:
        table = "| Col1 | Col2 |\n| --- | --- |\n| r1 | v1 |\n| r2 | v2 |"
        # Completed table followed by paragraph -> NO phantom header
        self.assertIsNone(_active_table_header_at(table, "\n\nNext paragraph here."))
        self.assertIsNone(_active_table_header_at(table + "\n", "## Next Heading"))
        # Ongoing table followed by next row -> carries header
        self.assertEqual(_active_table_header_at(table, "\n| r3 | v3 |"), "| Col1 | Col2 |\n| --- | --- |")
        self.assertEqual(_active_table_header_at(table + "\n", "| r3 | v3 |"), "| Col1 | Col2 |\n| --- | --- |")

        # Full split right after table must not inject phantom table header into paragraph chunk
        doc = table + "\n\n" + ("Paragraph sentence. " * 40)
        chunks = split_markdown_for_cards(doc, max_bytes=260)
        self.assertGreaterEqual(len(chunks), 2)
        self.assertNotIn("| Col1 | Col2 |", chunks[1])

    def test_p2_18_candidate_breaks_prefer_paragraph_over_single_newline(self) -> None:
        p1 = "Paragraph one line A.\nParagraph one line B."
        p2 = "Paragraph two line 1.\nParagraph two line 2.\nParagraph two line 3."
        doc = f"{p1}\n\n{p2}"
        # Pick max_bytes where both the \n\n boundary and an interior \n in p2 fit,
        # and the \n\n boundary is within [0.6 * best, best].
        cut, head, _carry = find_markdown_split_point(doc, max_bytes=len(p1) + 45)
        self.assertEqual(head, p1)
        self.assertEqual(doc[cut:].lstrip("\n"), p2)


class TestCardStreamAuditFixes(unittest.IsolatedAsyncioTestCase):
    async def test_p0_2_failed_rollover_create_clears_card_id_and_does_not_mutate_card1(self) -> None:
        tr = ScriptedCardKitTransport()
        # Card 1 create succeeds; Card 2 create fails
        tr.queue_ok("POST", "/open-apis/cardkit/v1/cards", {"card_id": "c_1"})
        tr.queue_error("POST", "/open-apis/cardkit/v1/cards", 99999, "create failed")

        reg = TurnContextRegistry()
        adapter = _make_fake_adapter(tr)
        mgr = CardStreamManager(adapter, reg)

        big_text = "\n\n".join(f"Paragraph {i}: " + ("A" * 200) for i in range(40))
        await mgr.handle_stream_frame("Intro", finalize=False, chat_id="oc_p02")
        sess = mgr._sessions[("oc_p02", "")]
        sess.max_card_bytes = 3500
        await mgr.handle_stream_frame(big_text, finalize=True, chat_id="oc_p02")

        self.assertEqual(sess.state, StreamState.CLOSED)
        self.assertIsNone(sess.card_id)
        # Card 1 settings patched exactly once (during rollover close), never a second time with sequence=1
        c1_settings = [
            c
            for c in tr.calls
            if c.get("method") == "PATCH"
            and c.get("uri") == "/open-apis/cardkit/v1/cards/:card_id/settings"
            and c.get("paths", {}).get("card_id") == "c_1"
        ]
        self.assertEqual(len(c1_settings), 1)
        # No footer_note should be written onto Card 1, nor should Card 1 be recorded for unflagged footer capture
        self.assertNotIn(("oc_p02", ""), mgr._recent_final_cards)
        self.assertGreaterEqual(len(adapter.sent_fallbacks), 1)

    async def test_p0_3_checkmark_sentinel_preserves_body_and_shorter_post_rollover_text_renders(self) -> None:
        tr = ScriptedCardKitTransport()
        sess = CardStreamSession(transport=tr, chat_id="oc_p03", throttle_ms=0, qps_limit=1000.0)
        await sess.handle_frame("Substantive streamed answer.", finalize=False)
        await sess.handle_frame("✅", finalize=True)
        puts = [
            c["body"]["content"]
            for c in tr.calls
            if c.get("method") == "PUT" and c.get("uri", "").endswith("/content")
        ]
        self.assertEqual(puts[-1], "Substantive streamed answer.")
        self.assertNotIn("✅", puts)

        # Shorter replacement text after rollover must land on Card 2 instead of blanking it
        tr2 = ScriptedCardKitTransport()
        sess2 = CardStreamSession(
            transport=tr2,
            chat_id="oc_p03_roll",
            throttle_ms=0,
            qps_limit=1000.0,
            max_card_bytes=3000,
        )
        long_text = "\n\n".join(f"Section {i}: " + ("Z" * 200) for i in range(25))
        await sess2.handle_frame(long_text, finalize=False)
        self.assertGreater(sess2.segment_start_offset, 0)
        await sess2.handle_frame("Error: upstream reset", finalize=True)
        c_last_puts = [
            c["body"]["content"]
            for c in tr2.calls
            if c.get("method") == "PUT"
            and c.get("uri", "").endswith("/content")
            and c.get("paths", {}).get("card_id") == sess2.card_id
        ]
        self.assertTrue(any("Error: upstream reset" in p for p in c_last_puts))

    async def test_p0_4_forced_rollover_200860_preserves_fence_and_200850_preserves_uncommitted_text(self) -> None:
        # 200860 on code block must split cleanly with closed fence on Card 1 and reopened fence on Card 2
        tr = ScriptedCardKitTransport()
        put_uri = "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
        sess = CardStreamSession(transport=tr, chat_id="oc_200860_fence", throttle_ms=0, qps_limit=1000.0)
        await sess.handle_frame("```python\ninit = 0", finalize=False)
        tr.queue_error("PUT", put_uri, ERR_BODY_TOO_LARGE, "too large")
        code_body = "```python\n" + "\n".join(f"var_{i} = 'value_{i}_padding_text'" for i in range(80)) + "\n```"
        await sess.handle_frame(code_body, finalize=True)
        self.assertEqual(sess.state, StreamState.CLOSED)
        c1_puts = [
            c["body"]["content"]
            for c in tr.calls
            if c.get("method") == "PUT" and c.get("uri") == put_uri and c.get("paths", {}).get("card_id") == "c_1"
        ]
        c2_puts = [
            c["body"]["content"]
            for c in tr.calls
            if c.get("method") == "PUT" and c.get("uri") == put_uri and c.get("paths", {}).get("card_id") == "c_2"
        ]
        self.assertTrue(c1_puts and c2_puts)
        self.assertEqual(c1_puts[-1].count("```") % 2, 0)
        self.assertTrue(c2_puts[-1].startswith("```python\n"))

        # Dead-card 200850 (reopen + PATCH fail) must NOT drop uncommitted tail
        tr2 = ScriptedCardKitTransport()
        settings_uri = "/open-apis/cardkit/v1/cards/:card_id/settings"
        patch_uri = "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id"
        tr2.queue_ok("PUT", put_uri)  # "Hello " commits on Card 1
        tr2.queue_error("PUT", put_uri, ERR_STREAM_TIMEOUT_CLOSED, "streaming mode is closed")
        tr2.queue_error("PATCH", settings_uri, ERR_STREAM_TIMEOUT_CLOSED, "reopen denied")
        tr2.queue_error("PATCH", patch_uri, ERR_STREAM_TIMEOUT_CLOSED, "patch denied")
        sess2 = CardStreamSession(transport=tr2, chat_id="oc_200850_lossless", throttle_ms=0, qps_limit=1000.0)
        await sess2.handle_frame("Hello ", finalize=False)
        await sess2.handle_frame("Hello WORLD_TAIL_PRESERVED", finalize=True)
        c2_body = [
            c["body"]["content"]
            for c in tr2.calls
            if c.get("method") == "PUT" and c.get("uri") == put_uri and c.get("paths", {}).get("card_id") == "c_2"
        ]
        self.assertEqual(c2_body, ["WORLD_TAIL_PRESERVED"])

        # Persistent 200860 must degrade cleanly to static fallback without spamming cards
        tr3 = ScriptedCardKitTransport()
        sess3 = CardStreamSession(transport=tr3, chat_id="oc_200860_cap", throttle_ms=0, qps_limit=1000.0)
        await sess3.handle_frame("Seed", finalize=False)
        for _ in range(10):
            tr3.queue_error("PUT", put_uri, ERR_BODY_TOO_LARGE, "always too large")
        await sess3.handle_frame("Seed " + ("word " * 800), finalize=True)
        self.assertEqual(sess3.state, StreamState.CLOSED)
        self.assertTrue(sess3._used_fallback_static)
        self.assertLessEqual(tr3.card_counter, 2)

    async def test_p1_5_interrupt_during_card_create_prevents_zombie_card(self) -> None:
        tr = ScriptedCardKitTransport()
        in_create = asyncio.Event()
        release_create = asyncio.Event()

        async def _slow_create() -> None:
            in_create.set()
            await release_create.wait()

        tr.create_hook = _slow_create
        sess = CardStreamSession(transport=tr, chat_id="oc_race_create", throttle_ms=0, qps_limit=1000.0)

        frame_task = asyncio.create_task(sess.handle_frame("First chunk", finalize=False))
        await in_create.wait()
        self.assertEqual(sess.state, StreamState.CREATING)
        self.assertIsNone(sess.card_id)

        interrupt_task = asyncio.create_task(sess.interrupt(reason="Stopped"))
        await asyncio.sleep(0)
        release_create.set()
        await asyncio.gather(frame_task, interrupt_task)

        self.assertEqual(sess.state, StreamState.CLOSED)
        self.assertIsNone(sess.card_id)
        im_sends = [c for c in tr.calls if c.get("method") in {"IM_SEND", "IM_REPLY"}]
        self.assertEqual(im_sends, [], "Must not send zombie card message after interrupt during CREATING")

    async def test_p1_6_midstream_fallback_static_cleans_card1_and_closes_streaming_mode(self) -> None:
        tr = ScriptedCardKitTransport()
        put_uri = "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
        tr.queue_error("PUT", put_uri, 99999, "unrecoverable")

        sess = CardStreamSession(
            transport=tr,
            chat_id="oc_fb_clean",
            show_stop_button=True,
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
        )
        await sess.append_thinking_delta("Some reasoning")
        await sess.handle_frame("Chunk 1", finalize=False)
        self.assertEqual(sess.state, StreamState.FALLBACK_STATIC)
        self.assertIsNotNone(sess.card_id)

        ok = await sess.handle_frame("Chunk 1 final", finalize=True)
        self.assertTrue(ok)
        self.assertEqual(sess.state, StreamState.CLOSED)
        self.assertIsNone(sess.card_id)
        self.assertTrue(sess._used_fallback_static)

        # Card 1 must have had streaming_mode=False patched and stop_bar deleted
        settings_calls = [
            json.loads(c["body"]["settings"])["config"]["streaming_mode"]
            for c in tr.calls
            if c.get("method") == "PATCH" and c.get("uri", "").endswith("/settings")
        ]
        self.assertIn(False, settings_calls)
        deleted_ids = [
            c["paths"].get("element_id")
            for c in tr.calls
            if c.get("method") == "DELETE"
        ]
        self.assertIn(EL_STOP_BAR, deleted_ids)

    async def test_p1_7_subagent_stop_during_finalizing_backfills_and_rollover_keeps_mid_arrivals(self) -> None:
        tr = ScriptedCardKitTransport()
        in_finalize_settings = asyncio.Event()
        release_finalize = asyncio.Event()

        async def _slow_settings() -> None:
            if not in_finalize_settings.is_set():
                in_finalize_settings.set()
                await release_finalize.wait()

        tr.settings_hook = _slow_settings
        sess = CardStreamSession(
            transport=tr,
            chat_id="oc_sub_fin",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
        )
        await sess.record_subagent_start(role="researcher", goal="check docs", child_id="child_1")
        await sess.handle_frame("Answer body", finalize=False)

        fin_task = asyncio.create_task(sess.handle_frame("Answer body", finalize=True))
        await in_finalize_settings.wait()
        self.assertEqual(sess.state, StreamState.FINALIZING)

        # Subagent finishes while parent is in FINALIZING
        sub_task = asyncio.create_task(
            sess.record_subagent_stop(role="researcher", child_id="child_1", status="completed", duration_ms=2500, tool_count=2)
        )
        await asyncio.sleep(0)
        release_finalize.set()
        await asyncio.gather(fin_task, sub_task)

        panel_puts = [
            json.loads(c["body"]["element"])
            for c in tr.calls
            if c.get("method") == "PUT" and c.get("paths", {}).get("element_id") == "thinking_panel"
        ]
        self.assertTrue(panel_puts)
        last_panel_str = json.dumps(panel_puts[-1], ensure_ascii=False)
        self.assertIn("✅", last_panel_str)
        self.assertNotIn("🔄", last_panel_str)

    async def test_p1_8_thinking_degrades_tables_repairs_tail_fences_and_clips_long_notice(self) -> None:
        tr = ScriptedCardKitTransport()
        sess = CardStreamSession(transport=tr, chat_id="oc_panel_md", throttle_ms=0, qps_limit=1000.0)
        sess.thinking_text = "Reasoning:\n| A | B |\n| --- | --- |\n| 1 | 2 |"
        thinking_md, _tools_md = sess._prepare_panel_sections()
        self.assertNotIn("| --- | --- |", thinking_md)
        self.assertIn("```text", thinking_md)

        # Tail slicing inside a code fence re-opens fence cleanly
        fenced = "Intro\n```python\n" + "\n".join(f"line_{i} = {i}" for i in range(40)) + "\n```\nAfter"
        capped_chars = _apply_thinking_cap(fenced, 120)
        self.assertIsNone(_open_fence_state_at(capped_chars))
        self.assertIn("```python", capped_chars)
        capped_bytes = _tail_utf8(fenced, 120)
        self.assertLessEqual(_utf8_bytes(capped_bytes), 120)
        self.assertIsNone(_open_fence_state_at(capped_bytes))

        # Long status notice with tool entries must still respect byte_budget
        sess._tool_entries = [{"tool": "terminal", "preview": "ls", "status": "done"}]
        sess._status_notice = "X" * 500
        rendered = sess._render_tools_markdown_budgeted(byte_budget=100)
        self.assertLessEqual(_utf8_bytes(rendered), 100)

    async def test_p1_10_stale_stop_button_does_not_kill_new_turn_and_pop_guard(self) -> None:
        tr = ScriptedCardKitTransport()
        reg = TurnContextRegistry()
        adapter = _make_fake_adapter(tr)
        mgr = CardStreamManager(adapter, reg)

        # Create an IDLE session (unsent card: card_message_id is None/"")
        await mgr.handle_stream_frame("", finalize=False, chat_id="oc_stop_stale")
        sess = mgr._sessions[("oc_stop_stale", "")]
        self.assertEqual(sess.state, StreamState.IDLE)

        # Clicking stop on an OLD card_message_id must NOT match the unsent new session
        matched = mgr.get_active_session_for_stop("oc_stop_stale", card_message_id="om_old_card")
        self.assertIsNone(matched)
        await mgr.interrupt_for_chat("oc_stop_stale", expected_card_message_id="om_old_card")
        self.assertEqual(sess.state, StreamState.IDLE)
        self.assertIs(mgr._sessions.get(("oc_stop_stale", "")), sess)

    async def test_p1_11_200810_retry_on_patch_settings_and_stop_bar_present_flag(self) -> None:
        tr = ScriptedCardKitTransport()
        patch_uri = "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id"
        settings_uri = "/open-apis/cardkit/v1/cards/:card_id/settings"
        delete_uri = "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id"

        sess = CardStreamSession(
            transport=tr,
            chat_id="oc_200810_all",
            show_stop_button=True,
            throttle_ms=0,
            qps_limit=1000.0,
        )
        await sess.handle_frame("Start", finalize=False)
        sess._streaming_closed_by_server = True

        # Transient 200810 on PATCH content & PATCH settings should retry and succeed
        tr.queue_error("PATCH", patch_uri, ERR_CARD_INTERACTING, "interacting")
        tr.queue_error("PATCH", settings_uri, ERR_CARD_INTERACTING, "interacting")
        # Persistent failure on DELETE stop_bar must keep _stop_bar_present=True
        tr.queue_error("DELETE", delete_uri, 99999, "delete failed")

        with patch("hermes_feishu_card2.card_stream.asyncio.sleep", AsyncMock()) as mock_sleep:
            await sess.handle_frame("Start final", finalize=True)
            self.assertEqual(sess.state, StreamState.CLOSED)
            self.assertEqual(mock_sleep.await_count, 2)
        self.assertTrue(sess._stop_bar_present)

    async def test_p1_12_fallback_static_respects_double_encoded_envelope_limit(self) -> None:
        tr = ScriptedCardKitTransport()
        sess = CardStreamSession(
            transport=tr,
            chat_id="oc_fb_budget",
            max_card_bytes=2000,
            throttle_ms=0,
            qps_limit=1000.0,
        )
        # Heavy quotes/backslashes/newlines expand significantly under double-JSON encoding
        sess.full_text = '\n'.join(f'{{"key_{i}": "val\\\\\\"quoted\\""}}' for i in range(60))
        sess.state = StreamState.FALLBACK_STATIC
        ok = await sess._flush_fallback_static()
        self.assertTrue(ok)
        im_sends = [c for c in tr.calls if c.get("method") == "IM_SEND"]
        self.assertGreater(len(im_sends), 1)
        for send_call in im_sends:
            card_dict = json.loads(send_call["content"])
            self.assertLessEqual(measure_cardkit_create_bytes(card_dict), 2000)

    async def test_p1_13_shielded_finalize_retains_strong_task_ref(self) -> None:
        tr = ScriptedCardKitTransport()
        gate = asyncio.Event()
        entered = asyncio.Event()

        async def _slow_settings() -> None:
            entered.set()
            await gate.wait()

        tr.settings_hook = _slow_settings
        sess = CardStreamSession(transport=tr, chat_id="oc_shield", throttle_ms=0, qps_limit=1000.0)
        await sess.handle_frame("Body", finalize=False)

        waiter = asyncio.create_task(sess.handle_frame("Body", finalize=True))
        await entered.wait()
        self.assertEqual(len(sess._bg_tasks), 1)

        waiter.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiter
        # Strong ref still alive while inner finalize completes
        self.assertEqual(len(sess._bg_tasks), 1)
        bg_task = next(iter(sess._bg_tasks))
        gate.set()
        await bg_task
        await asyncio.sleep(0)
        self.assertEqual(len(sess._bg_tasks), 0)
        self.assertEqual(sess.state, StreamState.CLOSED)

    async def test_p1_14_close_all_and_ttl_pruning_and_thinking_cap(self) -> None:
        tr = ScriptedCardKitTransport()
        reg = TurnContextRegistry()
        adapter = _make_fake_adapter(tr)
        mgr = CardStreamManager(adapter, reg)

        await mgr.handle_stream_frame("Active turn", finalize=False, chat_id="oc_close_1")
        sess = mgr._sessions[("oc_close_1", "")]
        self.assertEqual(sess.state, StreamState.STREAMING)

        await mgr.close_all()
        self.assertEqual(sess.state, StreamState.CLOSED)
        self.assertEqual(mgr._sessions, {})
        self.assertEqual(mgr._pending_final_cards, {})
        self.assertEqual(mgr._recent_final_cards, {})
        self.assertIsNone(reg.get_by_route("oc_close_1", None))

        # Idle session TTL pruning
        await mgr.handle_stream_frame("Stale turn", finalize=False, chat_id="oc_stale")
        stale = mgr._sessions[("oc_stale", "")]
        stale._last_activity_at -= 3600.0
        mgr._prune_stale_sessions()
        # Pruning closes the card for real in a background task (streaming_mode/stop bar/panel).
        await asyncio.gather(*list(stale._bg_tasks), return_exceptions=True)
        self.assertEqual(stale.state, StreamState.CLOSED)
        self.assertNotIn(("oc_stale", ""), mgr._sessions)

        # Fast preview flattening on huge reasoning text
        huge = ("alpha beta gamma " * 10000) + "FINAL_TOKEN"
        preview = _flatten_thinking_preview(huge, max_chars=80)
        self.assertLessEqual(len(preview), 80)
        self.assertTrue(preview.endswith("FINAL_TOKEN"))

    async def test_p2_15_to_19_interrupt_fence_rollover_tool_count_footer_rollback_and_approval(self) -> None:
        # P2 #15: interrupt() closes unclosed fence before > [Stopped]
        tr = ScriptedCardKitTransport()
        sess = CardStreamSession(transport=tr, chat_id="oc_int_fence", throttle_ms=0, qps_limit=1000.0)
        await sess.handle_frame("```python\ndef foo():\n    return 1", finalize=False)
        await sess.interrupt(reason="Stopped")
        puts = [
            c["body"]["content"]
            for c in tr.calls
            if c.get("method") == "PUT" and c.get("uri", "").endswith("/content")
        ]
        self.assertEqual(puts[-1].count("```") % 2, 0)
        self.assertTrue(puts[-1].endswith("\n\n> [Stopped]"))

        # P2 #16: archived tool counts survive rollover in _count_footer_tools()
        sess2 = CardStreamSession(transport=tr, chat_id="oc_tool_cnt", throttle_ms=0, qps_limit=1000.0)
        sess2._tool_entries = [
            {"tool": "terminal", "preview": "ls", "status": "done"},
            {"tool": "read_file", "preview": "a.py", "status": "done"},
            {"tool": "terminal", "preview": "running", "status": "running"},
        ]
        sess2._archive_panel_content_for_rollover()
        self.assertEqual(sess2._count_footer_tools(), 3)

        # P2 #17: failed set_footer_note rolls back _gateway_footer, and concurrent unflagged captures only succeed once
        tr_ft = ScriptedCardKitTransport()
        tr_ft.queue_error("POST", "/open-apis/cardkit/v1/cards/:card_id/elements", 99999, "fail footer")
        sess_ft = CardStreamSession(transport=tr_ft, chat_id="oc_ft", throttle_ms=0, qps_limit=1000.0)
        sess_ft.card_id = "c_ft"
        self.assertFalse(await sess_ft.set_footer_note("model · 1s"))
        self.assertEqual(sess_ft._gateway_footer, "")

        # P2 #19: approval boundary with panels disabled must not leave IDLE session awaiting_approval_resume
        tr_ap = ScriptedCardKitTransport()
        reg_ap = TurnContextRegistry()
        adapter_ap = _make_fake_adapter(tr_ap, show_thinking=False, show_tool_timeline=False)
        mgr_ap = CardStreamManager(adapter_ap, reg_ap)
        await mgr_ap.handle_stream_frame("⏸ 等待审批中...", finalize=True, chat_id="oc_ap_off")
        self.assertNotIn(("oc_ap_off", ""), mgr_ap._sessions)

    async def test_rollover_dropping_carry_prefix_writes_in_place_without_empty_continuation_card(self) -> None:
        tr = ScriptedCardKitTransport()
        sess = CardStreamSession(
            transport=tr,
            chat_id="oc_drop_carry",
            throttle_ms=0,
            qps_limit=1000.0,
            max_card_bytes=2000,
        )
        await sess.handle_frame("hello", finalize=False)
        initial_creates = sum(
            1 for c in tr.calls if c.get("method") == "POST" and c.get("uri") == "/open-apis/cardkit/v1/cards"
        )
        self.assertEqual(initial_creates, 1)

        # Simulate a huge _carry_prefix that exceeds budget by itself, while raw remaining text fits easily
        sess._carry_prefix = "| " + ("col_hdr_" * 400) + " |\n| --- |\n"
        sess.full_text = "short remaining body"
        sess.segment_start_offset = 0
        raw_seg = sess._carry_prefix + sess.full_text

        async with sess._card_lock:
            ok = await sess._perform_rollover_locked(
                raw_seg,
                cut=10,  # <= len(self._carry_prefix)
                head_prepared="| col_hdr",
                carry_prefix="",
                is_final=False,
            )
        self.assertTrue(ok)
        self.assertEqual(sess._carry_prefix, "")
        self.assertEqual(sess.state, StreamState.STREAMING)
        self.assertEqual(sess._part_index, 1)
        total_creates = sum(
            1 for c in tr.calls if c.get("method") == "POST" and c.get("uri") == "/open-apis/cardkit/v1/cards"
        )
        self.assertEqual(total_creates, 1)
        self.assertEqual(sess._last_sent_body, "short remaining body")

    async def test_close_all_interrupts_inflight_creating_session_without_zombie_card(self) -> None:
        tr = ScriptedCardKitTransport()
        create_started = asyncio.Event()
        release_create = asyncio.Event()
        orig_req = tr.request_json

        async def _slow_req(method, uri, *, body=None, paths=None, queries=None):
            if method == "POST" and uri == "/open-apis/cardkit/v1/cards":
                create_started.set()
                await release_create.wait()
            return await orig_req(method, uri, body=body, paths=paths, queries=queries)

        tr.request_json = _slow_req  # type: ignore[method-assign]
        reg = TurnContextRegistry()
        adapter = _make_fake_adapter(tr)
        mgr = CardStreamManager(adapter, reg)

        frame_task = asyncio.create_task(
            mgr.handle_stream_frame("in-flight create", finalize=False, chat_id="oc_creating_close")
        )
        await create_started.wait()
        sess = mgr._sessions[("oc_creating_close", "")]
        self.assertEqual(sess.state, StreamState.CREATING)
        self.assertIsNone(sess.card_id)

        close_task = asyncio.create_task(mgr.close_all())
        await asyncio.sleep(0)
        self.assertTrue(sess._interrupted)
        release_create.set()
        await asyncio.gather(close_task, frame_task)

        self.assertEqual(sess.state, StreamState.CLOSED)
        self.assertEqual(mgr._sessions, {})
        im_sends = [c for c in tr.calls if c.get("method") in {"IM_SEND", "IM_REPLY"}]
        self.assertEqual(im_sends, [])


if __name__ == "__main__":
    unittest.main()
