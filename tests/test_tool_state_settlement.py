"""Tool-chip/panel state settlement: ID pairing, late-post upgrade, reconciliation & finalize."""
import asyncio
import logging
import sys
import unittest
from pathlib import Path
from unittest.mock import AsyncMock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_card_stream as _cs  # noqa: E402,F401

from hermes_feishu_card2.card_stream import (  # noqa: E402
    CardStreamSession,
    StreamState,
    _format_tool_chips,
    _tool_status_icon,
)
from hermes_feishu_card2.turn_registry import TurnContextRegistry  # noqa: E402


def _session(**kw):
    params = dict(
        transport=_cs.FakeCardKitTransport(),
        chat_id="oc_settle",
        show_thinking=False,
        show_tool_timeline=False,
        inline_tool_chips=True,
        footer_stats=True,
        throttle_ms=0,
        thinking_throttle_ms=0,
        qps_limit=1000.0,
        tool_settle_grace_s=0.0,  # deterministic: await the session's reconcile task explicitly
    )
    params.update(kw)
    return CardStreamSession(**params)


async def _drain_reconcile(sess) -> None:
    for _ in range(4):
        tasks = [t for t in sess._reconcile_tasks]
        if not tasks:
            return
        for t in tasks:
            try:
                await asyncio.wait_for(asyncio.shield(t), timeout=2.0)
            except asyncio.CancelledError:
                pass


def _statuses(sess):
    return [e["status"] for e in sess._tool_entries]


async def _flush_scheduled() -> None:
    for _ in range(6):
        await asyncio.sleep(0.005)


class _OpenMixin:
    async def _open(self, **kw):
        s = _session(**kw)
        await s.handle_frame("开始：", finalize=False)
        return s

    def _wire(self, reg: TurnContextRegistry, sess, sid: str = "sess_x"):
        sess.loop = asyncio.get_running_loop()
        reg.register_stream(sess, chat_id=sess.chat_id, turn_id="t1")
        reg.bind_session_id(sid, sess)
        return sid


class TestToolStateSettlement(unittest.IsolatedAsyncioTestCase, _OpenMixin):
    def setUp(self) -> None:
        if hasattr(_cs, "clear_hermes_session_env"):
            _cs.clear_hermes_session_env(self)

    async def test_parallel_batch_out_of_order_ends_settle_by_call_id(self):
        s = await self._open()
        await s.record_tool_start("terminal", {"cmd": "A"}, tool_call_id="c1")
        await s.record_tool_start("terminal", {"cmd": "B"}, tool_call_id="c2")
        await s.record_tool_end("terminal", result="B", tool_call_id="c2")
        await s.record_tool_end("terminal", result="A", tool_call_id="c1")
        self.assertEqual(_statuses(s), ["done", "done"])
        self.assertEqual(len(s._tool_entries), 2)

    async def test_unknown_id_does_not_steal_fifo_slot_and_replays_are_idempotent(self):
        s = await self._open()
        await s.record_tool_start("terminal", {"cmd": "A"}, tool_call_id="c1")
        for _ in range(3):  # provider/plugin replay of the same unknown ID
            await s.record_tool_end("terminal", result="?", tool_call_id="c_unseen")
        self.assertEqual(s._tool_entries[0]["status"], "running")
        self.assertLessEqual(len(s._tool_entries), 2, "replays of one unseen ID must not inflate linearly")
        await s.record_tool_end("terminal", result="A", tool_call_id="c1")
        self.assertEqual(s._tool_entries[0]["status"], "done")

    async def test_shared_constant_id_only_settles_matching_tool(self):
        # Reviewer R1#7: some providers reuse constant call IDs across DIFFERENT tools.
        s = await self._open()
        await s.record_tool_start("terminal", {"cmd": "x"}, tool_call_id="same")
        await s.record_tool_start("read_file", {"p": "y"}, tool_call_id="same")
        await s.record_tool_end("terminal", result="ok", tool_call_id="same")
        self.assertEqual(
            [(e["tool"], e["status"]) for e in s._tool_entries[:2]],
            [("terminal", "done"), ("read_file", "running")],
        )

    async def test_duplicate_entries_sharing_call_id_all_settled_for_same_tool(self):
        s = await self._open()
        await s.record_tool_start("read_file", {"p": "a"}, tool_call_id="d1")
        await s.record_tool_start("read_file", {"p": "a"}, tool_call_id="d1")
        await s.record_tool_end("read_file", result="ok", tool_call_id="d1")
        self.assertEqual(_statuses(s), ["done", "done"])

    async def test_late_post_after_reconcile_upgrades_original_entry_in_place(self):
        # Reviewer R1 MUST-1: (a) ID late post upgrades original entry (no ghost chip, no stealing);
        # (b) ID-less late post upgrades the unconfirmed settled entry before running siblings;
        # (c) ID-settled A + ID-less running sibling B: A's ID post upgrades A, B stays running.
        s = await self._open()
        await s.record_tool_start("tool", {"q": "slow"}, tool_call_id="a1")
        await s.append_interim_body("阶段结论一。")
        await _drain_reconcile(s)
        self.assertEqual(s._tool_entries[0]["status"], "settled")
        await s.record_tool_start("tool", {"q": "sib"})
        await s.record_tool_end("tool", error="late-fail", tool_call_id="a1")
        self.assertEqual(s._tool_entries[0]["status"], "error")
        self.assertEqual(s._tool_entries[1]["status"], "running")
        self.assertEqual(len(s._tool_entries), 2, "late ID post must upgrade in place, not append")

        s2 = await self._open()
        await s2.record_tool_start("terminal", {"cmd": "A"})
        await s2.append_interim_body("阶段结论。")
        await _drain_reconcile(s2)
        await s2.record_tool_start("terminal", {"cmd": "B"})
        await s2.record_tool_end("terminal", error="late-A-fail")
        self.assertEqual([e["status"] for e in s2._tool_entries[:2]], ["error", "running"])

        s3 = await self._open()
        await s3.record_tool_start("tool", {"q": "ok-late"}, tool_call_id="a2")
        await s3.append_interim_body("阶段结论。")
        await _drain_reconcile(s3)
        await s3.record_tool_end("tool", result="done-late", tool_call_id="a2")
        self.assertEqual(s3._tool_entries[0]["status"], "done")
        self.assertEqual(len(s3._tool_entries), 1)

    async def test_asymmetric_hooks_never_dropped_and_reconcile_cleans_unconfirmed_duplicates(self):
        # Integration decision (R1 MUST-3/#8): ID-bearing events dedup ONLY by ID (no guessing that
        # swallows real calls). Asymmetric pairs may record twice; reconcile/finalize settles the
        # unconfirmed duplicate (and a late post can still confirm it).
        reg = TurnContextRegistry()
        s = await self._open()
        sid = self._wire(reg, s, "sess_asym")
        args = {"path": "x.py"}
        reg.dispatch_hook("pre_tool_call", {"session_id": sid, "tool_name": "read_file", "args": args, "tool_call_id": "cid1"})
        reg.dispatch_hook("on_tool_start", {"session_id": sid, "tool_name": "read_file", "args": args})
        await _flush_scheduled()
        reg.dispatch_hook("post_tool_call", {"session_id": sid, "tool_name": "read_file", "result": "ok", "tool_call_id": "cid1"})
        await _flush_scheduled()
        self.assertEqual(s._tool_entries[0]["status"], "done")
        await s.append_interim_body("下一阶段。")
        await _drain_reconcile(s)
        self.assertEqual(_statuses(s), ["done", "settled"])
        self.assertNotIn("⚡", _format_tool_chips(s._tool_entries))

    async def test_distinct_calls_with_same_args_are_never_swallowed(self):
        # Reviewer R1 MUST-3: blocked c1 leaves a pre entry; parallel/out-of-order same-args calls
        # must all record and settle (both sides ID-bearing).
        reg = TurnContextRegistry()
        s = await self._open()
        sid = self._wire(reg, s, "sess_same")
        a = {"command": "ls"}
        for hook, cid in [("pre_tool_call", "c1"), ("pre_tool_call", "c2"), ("on_tool_start", "c2"), ("on_tool_start", "c1")]:
            reg.dispatch_hook(hook, {"session_id": sid, "tool_name": "terminal", "args": a, "tool_call_id": cid})
        reg.dispatch_hook("post_tool_call", {"session_id": sid, "tool_name": "terminal", "args": a, "result": "2", "tool_call_id": "c2"})
        reg.dispatch_hook("on_tool_start", {"session_id": sid, "tool_name": "terminal", "args": a, "tool_call_id": "c3"})
        reg.dispatch_hook("pre_tool_call", {"session_id": sid, "tool_name": "terminal", "args": a, "tool_call_id": "c4"})
        reg.dispatch_hook("post_tool_call", {"session_id": sid, "tool_name": "terminal", "args": a, "result": "4", "tool_call_id": "c4"})
        await _flush_scheduled()
        by_id = {e.get("call_id"): e["status"] for e in s._tool_entries if e.get("call_id")}
        self.assertEqual(set(by_id), {"c1", "c2", "c3", "c4"})
        self.assertEqual(by_id["c2"], "done")
        self.assertEqual(by_id["c4"], "done")
        self.assertEqual(by_id["c1"], "running")

    async def test_registry_forwards_call_id_to_session_end(self):
        reg = TurnContextRegistry()
        s = await self._open()
        sid = self._wire(reg, s, "sess_y")
        for cid, cmd in (("k1", "a"), ("k2", "b")):
            reg.dispatch_hook("pre_tool_call", {"session_id": sid, "tool_name": "terminal", "args": {"command": cmd}, "tool_call_id": cid})
        reg.dispatch_hook("post_tool_call", {"session_id": sid, "tool_name": "terminal", "args": {"command": "b"}, "result": "b", "tool_call_id": "k2"})
        await _flush_scheduled()
        self.assertEqual({e.get("call_id"): e["status"] for e in s._tool_entries}, {"k1": "running", "k2": "done"})

    async def test_blocked_timeout_cancelled_statuses_are_not_shown_as_done(self):
        # Reviewer R1 #9: non-success statuses (without error_message) must not render ✅ done.
        reg = TurnContextRegistry()
        s = await self._open()
        sid = self._wire(reg, s, "sess_st")
        for st in ("blocked", "timeout", "cancelled", "canceled", "interrupted", "ok"):
            cid = f"st_{st}"
            reg.dispatch_hook("on_tool_start", {"session_id": sid, "tool_name": "terminal", "args": {"c": st}, "tool_call_id": cid})
            reg.dispatch_hook("post_tool_call", {"session_id": sid, "tool_name": "terminal", "args": {"c": st}, "status": st, "tool_call_id": cid})
        await _flush_scheduled()
        by_id = {e.get("call_id"): e["status"] for e in s._tool_entries}
        for st in ("blocked", "timeout", "cancelled", "canceled", "interrupted"):
            self.assertEqual(by_id.get(f"st_{st}"), "error", st)
        self.assertEqual(by_id.get("st_ok"), "done")

    async def test_prior_stranded_tool_settles_after_narration_advance_but_new_starts_stay_running(self):
        s = await self._open()
        await s.record_tool_start("terminal", {"cmd": "lost-post"}, tool_call_id="s1")
        self.assertIn("⚡", _format_tool_chips(s._tool_entries))
        self.assertTrue(await s.append_interim_body("[实测] 阶段结论：继续下一步。"))
        await _drain_reconcile(s)
        self.assertEqual(s._tool_entries[0]["status"], "settled")
        self.assertNotIn("⚡", _format_tool_chips(s._tool_entries[:1]))
        await s.record_tool_start("read_file", {"p": "next"}, tool_call_id="s2")
        await _drain_reconcile(s)
        self.assertEqual(s._tool_entries[1]["status"], "running")
        await s.record_tool_end("read_file", error="boom", tool_call_id="s2")
        self.assertEqual(s._tool_entries[1]["status"], "error")

    async def test_grace_window_lets_real_post_win_over_reconciliation(self):
        s = await self._open(tool_settle_grace_s=0.2)
        await s.record_tool_start("terminal", {"cmd": "quick"}, tool_call_id="q1")
        await s.append_interim_body("说明：等待返回。")
        self.assertEqual(s._tool_entries[0]["status"], "running")  # before grace expires
        await s.record_tool_end("terminal", error="failed", tool_call_id="q1")
        await _drain_reconcile(s)
        self.assertEqual(s._tool_entries[0]["status"], "error")

    async def test_reconcile_survives_rollover_compaction_and_coalesces_per_session(self):
        # Reviewer R1 #4/#5: entry refs survive index remapping on archive/compaction; many
        # narrations coalesce into one pending reconcile task; new-batch tools stay running.
        s = await self._open(show_tool_timeline=True, tool_settle_grace_s=0.2)
        for i in range(4):
            await s.record_tool_start("tool", {"i": i}, tool_call_id=f"old_{i}")
            await s.record_tool_end("tool", tool_call_id=f"old_{i}")
        await s.record_tool_start("tool", {"i": "stranded"}, tool_call_id="old_stranded")
        await s.append_interim_body("阶段结论。")
        for i in range(6):
            await s.append_interim_body(f"阶段结论补充 {i}。")
        self.assertEqual(len(s._reconcile_tasks), 1)
        # Archive completed prefix (simulating rollover compaction that remaps indices).
        s._archive_panel_content_for_rollover(thinking_prefix_len=None, tool_prefix_len=4)
        await s.record_tool_start("tool", {"i": "new"}, tool_call_id="new_1")
        await _drain_reconcile(s)
        by_id = {e.get("call_id"): e["status"] for e in s._tool_entries}
        self.assertEqual(by_id.get("old_stranded"), "settled")
        self.assertEqual(by_id.get("new_1"), "running")

    async def test_reconcile_logs_exception_instead_of_silent_task_error(self):
        s = await self._open(show_tool_timeline=True)
        await s.record_tool_start("terminal", {"cmd": "x"}, tool_call_id="e1")

        async def _boom():
            raise RuntimeError("panel-boom")

        s._maybe_flush_panel = _boom  # type: ignore[method-assign]
        await s.append_interim_body("阶段结论。")
        with self.assertLogs("hermes_feishu_card2.card_stream", level=logging.WARNING) as cm:
            await _drain_reconcile(s)
        self.assertTrue(any("panel-boom" in m for m in cm.output))

    async def test_compact_bar_and_panel_render_settled_neutrally_in_panel_only_mode(self):
        # Reviewer R1 #6: panel-only config (chips off): settled renders neutral, not '✅ completed'.
        s = await self._open(inline_tool_chips=False, show_tool_timeline=True)
        await s.record_tool_start("terminal", {"cmd": "long"}, tool_call_id="p1")
        await s.append_interim_body("阶段结论。")
        await _drain_reconcile(s)
        self.assertEqual(s._tool_entries[0]["status"], "settled")
        panel_md = s._render_tools_markdown_budgeted(None)
        self.assertIn("⚪", panel_md)
        self.assertNotIn("⏳", panel_md)
        bar = s._format_compact_status_text()
        self.assertNotIn("✅", bar, bar)
        self.assertIn("⚪", bar, bar)

    async def test_finalize_settles_for_text_empty_check_and_fallback_static(self):
        # Reviewer R1 MUST-2: finalize for '', '✅' (not only non-empty text) settles leftovers so
        # the closed card's panel/compact status never sticks at ⏳.
        for fin in ("最终答复。", "", "✅"):
            with self.subTest(fin=fin):
                s = await self._open(show_tool_timeline=True)
                await s.record_tool_start("terminal", {"cmd": "orphan"}, tool_call_id="f1")
                await s.handle_frame(fin, finalize=True)
                await asyncio.sleep(0.02)
                self.assertEqual(s.state, StreamState.CLOSED)
                self.assertEqual(s._tool_entries[0]["status"], "settled")
                panel_md = s._render_tools_markdown_budgeted(None)
                self.assertNotIn("⏳", panel_md)
                self.assertNotIn("⏳", s._format_compact_status_text())

    async def test_interrupt_preserves_error_semantics_and_cancels_reconcile_tasks(self):
        s = await self._open(tool_settle_grace_s=5.0)
        await s.record_tool_start("terminal", {"cmd": "x"}, tool_call_id="i1")
        await s.append_interim_body("过渡说明。")
        pending = list(s._reconcile_tasks)
        self.assertTrue(pending)
        await s.interrupt(reason="stopped")
        for t in pending:
            try:
                await t
            except asyncio.CancelledError:
                pass
        self.assertTrue(all(t.cancelled() for t in pending))
        self.assertEqual(s._tool_entries[0]["status"], "error")

    async def test_unknown_id_post_never_consumes_other_calls_id_slot(self):
        # Closure review R2#1 (A1): an unknown-ID post must not upgrade an ID-tagged unconfirmed
        # entry, so A's own late post still upgrades in place (no ghost chip / no inflation).
        s = await self._open()
        await s.record_tool_start("tool", {"q": "A"}, tool_call_id="a1")
        await s.append_interim_body("阶段结论。")
        await _drain_reconcile(s)
        await s.record_tool_end("tool", result="?", tool_call_id="ghost")
        self.assertEqual(s._tool_entries[0]["status"], "settled", "ID-tagged A must not be consumed by an unknown ID")
        self.assertEqual(len(s._tool_entries), 2)  # one bounded record for 'ghost' (idempotent)
        await s.record_tool_end("tool", error="real-A-failed", tool_call_id="a1")
        self.assertEqual(s._tool_entries[0]["status"], "error")
        self.assertEqual(len(s._tool_entries), 2, "A's late post upgraded in place (no extra ghost)")

    async def test_late_post_after_archive_adds_no_ghost_and_leaves_no_stale_index(self):
        # Closure review R2#3 (A3): after rollover archival, unconfirmed indexes are detached and
        # a late post for the archived ID adds no empty-preview ghost chip.
        s = await self._open(show_tool_timeline=True)
        await s.record_tool_start("tool", {"q": "R"}, tool_call_id="r1")
        await s.append_interim_body("阶段结论。")
        await _drain_reconcile(s)
        self.assertEqual(s._tool_entries[0]["status"], "settled")
        s._archive_panel_content_for_rollover(thinking_prefix_len=None, tool_prefix_len=1)
        self.assertNotIn("r1", s._unconfirmed_by_id)
        before = len(s._tool_entries)
        await s.record_tool_end("tool", error="late", tool_call_id="r1")
        self.assertEqual(len(s._tool_entries), before, "archived late post must not append a ghost chip")

        # R3 review: archived-ID late post arriving while an ID-less same-name sibling runs must
        # be absorbed before FIFO (sibling stays running; no ghost chip).
        s2 = await self._open(show_tool_timeline=True)
        await s2.record_tool_start("tool", {"q": "R"}, tool_call_id="r1")
        await s2.append_interim_body("阶段结论。")
        await _drain_reconcile(s2)
        s2._archive_panel_content_for_rollover(thinking_prefix_len=None, tool_prefix_len=1)
        await s2.record_tool_start("tool", {"q": "B"})  # ID-less running sibling
        await s2.record_tool_end("tool", error="late-archived-fail", tool_call_id="r1")
        self.assertEqual(s2._tool_entries[0]["status"], "running")
        self.assertEqual(len(s2._tool_entries), 1)

    async def test_hook_task_failure_logs_truncated_rate_limited_warning(self):
        reg = TurnContextRegistry()
        failing = AsyncMock(side_effect=RuntimeError("boom-hook " + ("Z" * 500)))

        class _S:
            loop = asyncio.get_running_loop()
            record_tool_start = failing

        target = _S()
        reg.register_stream(target, chat_id="oc_w", turn_id="t1")
        reg.bind_session_id("sess_w", target)
        with self.assertLogs("hermes_feishu_card2.turn_registry", level=logging.WARNING) as cm:
            for _ in range(5):
                reg.dispatch_hook("pre_tool_call", {"session_id": "sess_w", "tool_name": "t", "args": {"secret_looking": "should-not-appear"}})
            await _flush_scheduled()
        joined = "\n".join(cm.output)
        self.assertIn("boom-hook", joined)
        self.assertNotIn("should-not-appear", joined)
        self.assertLess(max(len(m) for m in cm.output), 400)
        self.assertLessEqual(len(cm.output), 2, "repeated same-type failures must be rate-limited")
