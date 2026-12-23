"""Review fixes for card_stream: idle prune, approval boundary, fallback dup, CardKit retries (stdlib unittest)."""
from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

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

from hermes_feishu_card2.card_stream import CardStreamManager, CardStreamSession, StreamState
from hermes_feishu_card2.transport import FeishuApiResult
from test_card_stream import FakeCardKitTransport

CHAT = "oc_review"
CONTENT_URI = "/open-apis/cardkit/v1/cards/:card_id/elements/:element_id/content"
ELEMENTS_URI = "/open-apis/cardkit/v1/cards/:card_id/elements"
SETTINGS_URI = "/open-apis/cardkit/v1/cards/:card_id/settings"


async def _no_sleep(_delay: float) -> None:
    return None


def _settings():
    return SimpleNamespace(
        show_thinking=True, show_tool_timeline=True, footer_stats=False, show_stop_button=True,
        throttle_ms=0, panel_throttle_ms=0, language="en", tool_preview_chars=80,
        tool_preview_max_params=2, tool_timeline_max_entries=0, thinking_max_chars=0,
        panel_streaming_mode="fixed-window", thinking_preview_lines=2,
        completion_notify=False, completion_notify_min_seconds=0,
    )


def _manager(tr):
    adapter = SimpleNamespace(
        transport=tr,
        behavior_settings=_settings(),
        lookup_thread_for_reply=lambda reply_to, explicit_thread_id=None: explicit_thread_id,
        remember_message_thread=lambda *a, **k: None,
        lookup_sender_for_message=lambda m: None,
        send=AsyncMock(return_value=SimpleNamespace(success=True)),
    )
    registry = SimpleNamespace(
        register_stream=lambda *a, **k: None,
        unregister_stream=lambda *a, **k: None,
        touch_stream=lambda *a, **k: None,
        pop_subagent_reply_anchor=lambda *a, **k: None,
    )
    return CardStreamManager(adapter, registry), adapter


def _calls_for(tr, method, uri, card_id=None):
    return [
        c for c in tr.calls
        if c["method"] == method and c["uri"] == uri
        and (card_id is None or (c.get("paths") or {}).get("card_id") == card_id)
    ]


def _session(tr, **kw):
    kw.setdefault("throttle_ms", 0)
    kw.setdefault("thinking_throttle_ms", 0)
    kw.setdefault("qps_limit", 1000.0)
    return CardStreamSession(transport=tr, chat_id=CHAT, **kw)


class _ScriptedTransport(FakeCardKitTransport):
    """FakeCardKitTransport with per-(method, uri) scripted error codes."""

    def __init__(self) -> None:
        super().__init__()
        self.scripted: dict[tuple[str, str], list[int]] = {}

    async def request_json(self, method, uri, *, body=None, paths=None, queries=None):
        queue = self.scripted.get((method, uri))
        if queue:
            code = queue.pop(0)
            if code:
                self.calls.append({"method": method, "uri": uri, "body": body, "paths": paths, "queries": queries})
                return FeishuApiResult(ok=False, code=code, msg=f"scripted {code}")
        return await super().request_json(method, uri, body=body, paths=paths, queries=queries)


class IdlePruneTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tr = FakeCardKitTransport()
        self.mgr, _ = _manager(self.tr)

    async def _long_tool_session(self):
        await self.mgr.handle_stream_frame("starting a long build", chat_id=CHAT, reply_to="om_a", turn_id="turnA")
        a = self.mgr._turn_sessions["turnA"]
        await a.record_tool_start("terminal", {"command": "make build"})
        return a

    async def test_heartbeat_status_notice_refreshes_activity(self):
        a = await self._long_tool_session()
        a._last_activity_at = time.monotonic() - 31 * 60
        await self.mgr.update_status_notice(CHAT, "⏳ Working... 31m")
        self.assertGreater(a._last_activity_at, time.monotonic() - 5)

    async def test_running_tool_or_approval_session_is_not_pruned(self):
        a = await self._long_tool_session()
        a._last_activity_at = time.monotonic() - 31 * 60
        self.mgr._prune_stale_sessions()
        self.assertEqual(a.state, StreamState.STREAMING)
        self.assertIs(self.mgr._turn_sessions.get("turnA"), a)

        await a.record_tool_end("terminal", result="ok")
        a.awaiting_approval_resume = True
        a._last_activity_at = time.monotonic() - 31 * 60
        self.mgr._prune_stale_sessions()
        self.assertEqual(a.state, StreamState.STREAMING)
        self.assertIs(self.mgr._turn_sessions.get("turnA"), a)

        await self.mgr.handle_stream_frame("build done", chat_id=CHAT, reply_to="om_a", turn_id="turnA")
        self.assertEqual(self.tr.card_counter, 1)

    async def test_stale_prune_really_closes_the_card(self):
        a = await self._long_tool_session()
        await a.record_tool_end("terminal", result="ok")
        self.assertTrue(a._stop_bar_present)
        a._last_activity_at = time.monotonic() - 31 * 60
        self.mgr._prune_stale_sessions()
        self.assertNotIn("turnA", self.mgr._turn_sessions)
        for _ in range(3):
            if a._bg_tasks:
                await asyncio.gather(*list(a._bg_tasks), return_exceptions=True)
        self.assertEqual(a.state, StreamState.CLOSED)
        closes = [
            c for c in _calls_for(self.tr, "PATCH", SETTINGS_URI, a.card_id)
            if json.loads(c["body"]["settings"])["config"]["streaming_mode"] is False
        ]
        self.assertEqual(len(closes), 1)
        self.assertFalse(a._stop_bar_present)


class ApprovalBoundaryTextTest(unittest.IsolatedAsyncioTestCase):
    async def test_answer_mentioning_approval_is_delivered_not_parked(self):
        tr = FakeCardKitTransport()
        mgr, adapter = _manager(tr)
        text = "目前没有等待审批的命令，一切正常。"
        self.assertTrue(await mgr.handle_stream_frame(text, finalize=True, chat_id=CHAT, reply_to="om_a", turn_id="t1"))
        sess = mgr._turn_sessions.get("t1") or mgr._sessions.get((CHAT, ""))
        self.assertIsNone(sess)
        delivered = [c.args[1] for c in adapter.send.await_args_list]
        self.assertTrue(any(text in d for d in delivered), delivered)

    async def test_exact_core_placeholder_still_keeps_card_open(self):
        tr = FakeCardKitTransport()
        mgr, _ = _manager(tr)
        await mgr.handle_stream_frame("", chat_id=CHAT, reply_to="om_a", turn_id="t1")
        sess = mgr._turn_sessions["t1"]
        await sess.record_tool_start("terminal", {"command": "rm -rf build"})
        self.assertTrue(await mgr.handle_stream_frame("⏸ 等待审批中...", finalize=True, chat_id=CHAT, reply_to="om_a", turn_id="t1"))
        self.assertEqual(sess.state, StreamState.STREAMING)
        self.assertTrue(sess.awaiting_approval_resume)


class FallbackNoDuplicateTest(unittest.IsolatedAsyncioTestCase):
    async def test_midstream_fallback_returns_true_and_sends_only_uncommitted_tail(self):
        tr = FakeCardKitTransport()
        sent: list[str] = []

        async def _fallback(cid, chunk, rep, card_json):
            sent.append(chunk)
            return True

        s = _session(tr, fallback_send_fn=_fallback)
        with patch("hermes_feishu_card2.card_stream.asyncio.sleep", side_effect=_no_sleep):
            self.assertTrue(await s.handle_frame("第一段已经流式显示的内容。", finalize=False))
            tr.next_put_codes = [200810, 200810]
            self.assertTrue(await s.handle_frame("第一段已经流式显示的内容。第二段", finalize=False))
            self.assertEqual(s.state, StreamState.FALLBACK_STATIC)
            self.assertTrue(await s.handle_frame("第一段已经流式显示的内容。第二段。完。", finalize=True))
        self.assertEqual(sent, ["第二段。完。"])

    async def test_fallback_resends_everything_when_final_text_diverges(self):
        tr = FakeCardKitTransport()
        sent: list[str] = []

        async def _fallback(cid, chunk, rep, card_json):
            sent.append(chunk)
            return True

        s = _session(tr, fallback_send_fn=_fallback)
        with patch("hermes_feishu_card2.card_stream.asyncio.sleep", side_effect=_no_sleep):
            await s.handle_frame("Draft answer that", finalize=False)
            tr.next_put_codes = [200810, 200810]
            await s.handle_frame("Draft answer that grows", finalize=False)
            await s.handle_frame("Rewritten final.", finalize=True)
        self.assertEqual(sent, ["Rewritten final."])


class CardKitRetryTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tr = _ScriptedTransport()
        self.s = _session(self.tr)
        self.sleep_patch = patch("hermes_feishu_card2.card_stream.asyncio.sleep", side_effect=_no_sleep)
        self.sleep_patch.start()
        self.addCleanup(self.sleep_patch.stop)
        await self.s.handle_frame("body", finalize=False)
        self.tr.calls.clear()

    async def test_post_is_not_retried_on_5xx(self):
        self.tr.scripted[("POST", ELEMENTS_URI)] = [502]
        res = await self.s._post_elements_safe(target_element_id="md_body", elements=[{"tag": "markdown", "content": "x"}])
        self.assertFalse(res.ok)
        self.assertEqual(len(_calls_for(self.tr, "POST", ELEMENTS_URI)), 1)

    async def test_put_5xx_retry_reuses_uuid_with_increasing_sequence(self):
        self.tr.scripted[("PUT", CONTENT_URI)] = [503, 504]
        res = await self.s._put_content_simple("md_body", "body more")
        self.assertTrue(res.ok)
        bodies = [c["body"] for c in _calls_for(self.tr, "PUT", CONTENT_URI)]
        self.assertEqual(len(bodies), 3)
        self.assertEqual(len({b["uuid"] for b in bodies}), 1)
        seqs = [b["sequence"] for b in bodies]
        self.assertEqual(seqs, sorted(set(seqs)))

    async def test_rate_limited_post_is_retried_with_same_uuid(self):
        for code in (429, 99991400):
            self.tr.calls.clear()
            self.tr.scripted[("POST", ELEMENTS_URI)] = [code]
            res = await self.s._post_elements_safe(target_element_id="md_body", elements=[{"tag": "markdown", "content": "x"}])
            self.assertTrue(res.ok, code)
            bodies = [c["body"] for c in _calls_for(self.tr, "POST", ELEMENTS_URI)]
            self.assertEqual(len(bodies), 2, code)
            self.assertEqual(bodies[0]["uuid"], bodies[1]["uuid"])

    async def test_sequence_conflict_replay_keeps_uuid(self):
        self.tr.scripted[("PUT", CONTENT_URI)] = [300317]
        res = await self.s._put_content_simple("md_body", "body more")
        self.assertTrue(res.ok)
        bodies = [c["body"] for c in _calls_for(self.tr, "PUT", CONTENT_URI)]
        self.assertEqual(len(bodies), 2)
        self.assertEqual(bodies[0]["uuid"], bodies[1]["uuid"])
        self.assertGreater(bodies[1]["sequence"], bodies[0]["sequence"] + 1)


class RateLimitStreamTest(unittest.IsolatedAsyncioTestCase):
    async def test_rate_limited_midstream_put_skips_tick_instead_of_fallback(self):
        tr = FakeCardKitTransport()
        s = _session(tr)
        with patch("hermes_feishu_card2.card_stream.asyncio.sleep", side_effect=_no_sleep):
            self.assertTrue(await s.handle_frame("part one", finalize=False))
            tr.next_put_codes = [99991400, 99991400, 99991400]
            self.assertTrue(await s.handle_frame("part one two", finalize=False))
            self.assertEqual(s.state, StreamState.STREAMING)
            self.assertFalse(s._used_fallback_static)
            self.assertTrue(await s.handle_frame("part one two three", finalize=True))
        self.assertEqual(s.state, StreamState.CLOSED)
        self.assertFalse(s._used_fallback_static)
        puts = [c["body"]["content"] for c in tr.calls if c["method"] == "PUT" and c["uri"] == CONTENT_URI]
        self.assertEqual(puts[-1], "part one two three")
        self.assertEqual(len(puts), 5)  # 1 ok + 3 rate-limited attempts + final

    async def test_rate_limited_finalize_still_degrades(self):
        tr = FakeCardKitTransport()
        sent: list[str] = []

        async def _fallback(cid, chunk, rep, card_json):
            sent.append(chunk)
            return True

        s = _session(tr, fallback_send_fn=_fallback)
        with patch("hermes_feishu_card2.card_stream.asyncio.sleep", side_effect=_no_sleep):
            await s.handle_frame("part one", finalize=False)
            tr.next_put_codes = [99991400, 99991400, 99991400]
            await s.handle_frame("part one two", finalize=True)
        self.assertTrue(s._used_fallback_static)
        self.assertEqual(sent, [" two"])


class RateLimitCooldownTest(unittest.IsolatedAsyncioTestCase):
    @staticmethod
    def _put_bodies(tr):
        return [c["body"]["content"] for c in tr.calls if c["method"] == "PUT" and c["uri"] == CONTENT_URI]

    async def test_delayed_retry_and_cooldown_prevent_stall_and_burst(self):
        tr = FakeCardKitTransport()
        clock = [time.monotonic()]
        real_sleep = asyncio.sleep

        async def _advancing_sleep(d):
            clock[0] += max(0.0, float(d))
            await real_sleep(0)

        with (
            patch("hermes_feishu_card2.card_stream.time", SimpleNamespace(monotonic=lambda: clock[0])),
            patch("asyncio.sleep", side_effect=_advancing_sleep),
        ):
            s = _session(tr, throttle_ms=0)
            self.assertTrue(await s.handle_frame("part one", finalize=False))
            self.assertEqual(self._put_bodies(tr), ["part one"])

            # Initial frame gets rate limited: cooldown recorded and a delayed retry scheduled.
            tr.next_put_codes = [99991400, 99991400, 99991400]
            self.assertTrue(await s.handle_frame("part one two", finalize=False))
            self.assertEqual(len(self._put_bodies(tr)), 4)
            timer1 = s._pending_flush_task
            self.assertIsNotNone(timer1)
            self.assertGreater(s._rate_limit_until, clock[0])

            # Delta 10ms later: must NOT cancel timer1 or issue another PUT burst during cooldown.
            clock[0] += 0.01
            self.assertTrue(await s.handle_frame("part one two three", finalize=False))
            self.assertEqual(len(self._put_bodies(tr)), 4)
            self.assertIs(s._pending_flush_task, timer1)
            self.assertFalse(timer1.cancelled())

            # Let timer1 run; its own PUT retry is ALSO rate limited. Because _delayed clears
            # _pending_flush_task first, it must schedule a fresh timer2 instead of stalling.
            tr.next_put_codes = [99991400, 99991400, 99991400]
            timer2 = None
            for _ in range(30):
                await real_sleep(0)
                cand = s._pending_flush_task
                if cand is not None and cand is not timer1:
                    timer2 = cand
                    break
            self.assertIsNotNone(timer2, "rate-limited _delayed() did not reschedule a retry task")
            self.assertFalse(timer2.done())
            self.assertEqual(len(self._put_bodies(tr)), 7)

            # Once cooldown expires the next scheduled retry commits the full text.
            for _ in range(30):
                await real_sleep(0)
                if s._last_sent_body == "part one two three":
                    break
            self.assertEqual(s._last_sent_body, "part one two three")
            self.assertEqual(len(self._put_bodies(tr)), 8)  # 1 ok + 3 rl + 3 rl + 1 ok
            self.assertIsNone(s._pending_flush_task)
            self.assertEqual(s.state, StreamState.STREAMING)

    async def test_direct_nonfinal_flush_during_cooldown_issues_no_put(self):
        tr = FakeCardKitTransport()
        with patch("hermes_feishu_card2.card_stream.asyncio.sleep", side_effect=_no_sleep):
            s = _session(tr, throttle_ms=0)
            await s.handle_frame("hello", finalize=False)
            tr.calls.clear()
            s._rate_limit_until = time.monotonic() + 30.0
            self.assertTrue(await s._flush_body_once())
            self.assertTrue(await s.handle_frame("hello world", finalize=False))
            self.assertEqual(_calls_for(tr, "PUT", CONTENT_URI), [])
            self.assertIsNotNone(s._pending_flush_task)
            s._cancel_timers()


class PruneLifecycleRegressionTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tr = FakeCardKitTransport()
        self.mgr, _ = _manager(self.tr)

    async def test_hard_ttl_force_closes_stuck_tool_and_approval_sessions(self):
        now = time.monotonic()
        s_tool = _session(self.tr)
        s_tool._active_tools = {"terminal": [0]}
        s_tool._created_at = now - 3 * 3600.0
        s_tool._last_activity_at = now - 2 * 3600.0 - 30.0  # beyond hard ceiling despite tool flag
        s_tool.state = StreamState.STREAMING
        s_tool.card_id = "c_tool"

        s_ap = _session(self.tr)
        s_ap.awaiting_approval_resume = True
        s_ap._created_at = now - 3 * 3600.0
        s_ap._last_activity_at = now - 2 * 3600.0 - 30.0
        s_ap.state = StreamState.STREAMING
        s_ap.card_id = "c_ap"

        # Active long task with recent heartbeat (< hard_ttl_s since last activity) is NOT killed.
        s_live = _session(self.tr)
        s_live._active_tools = {"terminal": [0]}
        s_live._created_at = now - 10 * 3600.0
        s_live._last_activity_at = now - 60.0
        s_live.state = StreamState.STREAMING
        s_live.card_id = "c_live"

        # Age 40min is > 30min idle ttl but < 2h hard ceiling: running-tool exemption still applies.
        s_mid = _session(self.tr)
        s_mid._active_tools = {"terminal": [0]}
        s_mid._last_activity_at = now - 40 * 60.0
        s_mid.state = StreamState.STREAMING
        s_mid.card_id = "c_mid"

        self.mgr._sessions = {("oc_a", ""): s_tool, ("oc_b", ""): s_ap, ("oc_c", ""): s_live}
        self.mgr._turn_sessions = {"t_tool": s_tool, "t_ap": s_ap, "t_live": s_live, "t_mid": s_mid}

        self.mgr._prune_stale_sessions()
        for _ in range(3):
            if s_tool._bg_tasks:
                await asyncio.gather(*list(s_tool._bg_tasks), return_exceptions=True)
            if s_ap._bg_tasks:
                await asyncio.gather(*list(s_ap._bg_tasks), return_exceptions=True)

        self.assertEqual(s_tool.state, StreamState.CLOSED)
        self.assertEqual(s_ap.state, StreamState.CLOSED)
        self.assertNotIn(("oc_a", ""), self.mgr._sessions)
        self.assertNotIn("t_tool", self.mgr._turn_sessions)
        self.assertNotIn("t_ap", self.mgr._turn_sessions)

        self.assertEqual(s_live.state, StreamState.STREAMING)
        self.assertIs(self.mgr._turn_sessions.get("t_live"), s_live)
        self.assertEqual(s_mid.state, StreamState.STREAMING)
        self.assertIn("t_mid", self.mgr._turn_sessions)

    async def test_prune_dedupes_dual_map_session_and_unregisters_once(self):
        unreg: list = []
        self.mgr._registry.unregister_stream = lambda s: unreg.append(s)
        s = _session(self.tr)
        await s.handle_frame("stuck body", finalize=False)
        self.mgr._sessions[(CHAT, "")] = s
        self.mgr._turn_sessions["turn-dup"] = s
        s._last_activity_at = time.monotonic() - 31 * 60.0

        orig_interrupt = s.interrupt
        interrupt_calls = 0

        async def _counting_interrupt(*a, **kw):
            nonlocal interrupt_calls
            interrupt_calls += 1
            return await orig_interrupt(*a, **kw)

        s.interrupt = _counting_interrupt  # type: ignore[method-assign]
        self.mgr._prune_stale_sessions()
        for _ in range(3):
            if s._bg_tasks:
                await asyncio.gather(*list(s._bg_tasks), return_exceptions=True)
        self.assertEqual(interrupt_calls, 1)
        self.assertEqual(unreg, [s])
        self.assertEqual(s.state, StreamState.CLOSED)
        self.assertEqual(self.mgr._sessions, {})
        self.assertEqual(self.mgr._turn_sessions, {})

    async def test_close_pruned_interrupt_exception_consumed_without_loop_error(self):
        s = SimpleNamespace(
            state=StreamState.STREAMING,
            card_id="c_err",
            _bg_tasks=set(),
            _cancel_timers=lambda: None,
            _interrupted=False,
        )

        async def _boom(*_a, **_kw):
            raise RuntimeError("interrupt exploded")

        s.interrupt = _boom
        loop = asyncio.get_running_loop()
        unhandled: list[dict] = []
        prev_handler = loop.get_exception_handler()
        loop.set_exception_handler(lambda lp, ctx: unhandled.append(ctx))
        try:
            self.mgr._close_pruned_session(s)
            await asyncio.sleep(0.05)
        finally:
            loop.set_exception_handler(prev_handler)
        self.assertTrue(s._interrupted)
        self.assertEqual(list(s._bg_tasks), [])
        self.assertEqual(unhandled, [])

    async def test_close_pruned_creating_session_prevents_orphan_revive(self):
        tr = FakeCardKitTransport()
        create_started = asyncio.Event()
        release_create = asyncio.Event()
        orig_req = tr.request_json

        async def _slow_req(method, uri, *, body=None, paths=None, queries=None):
            if method == "POST" and uri == "/open-apis/cardkit/v1/cards":
                create_started.set()
                await release_create.wait()
            return await orig_req(method, uri, body=body, paths=paths, queries=queries)

        tr.request_json = _slow_req  # type: ignore[method-assign]
        mgr, _ = _manager(tr)
        frame_task = asyncio.create_task(
            mgr.handle_stream_frame("in-flight create", finalize=False, chat_id="oc_prune_c")
        )
        await create_started.wait()
        sess = mgr._sessions[("oc_prune_c", "")]
        self.assertEqual(sess.state, StreamState.CREATING)
        self.assertIsNone(sess.card_id)
        sess._last_activity_at = time.monotonic() - 3 * 3600.0
        sess._active_tools = {"terminal": [0]}

        mgr._prune_stale_sessions()
        self.assertTrue(sess._interrupted)
        self.assertEqual(sess.state, StreamState.CLOSED)
        self.assertNotIn(("oc_prune_c", ""), mgr._sessions)
        release_create.set()
        await asyncio.wait_for(frame_task, timeout=2.0)
        await asyncio.sleep(0.02)
        self.assertEqual(sess.state, StreamState.CLOSED)
        self.assertEqual(tr.msg_counter, 0)
        self.assertEqual(_calls_for(tr, "PUT", CONTENT_URI), [])


if __name__ == "__main__":
    unittest.main()
