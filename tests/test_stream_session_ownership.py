"""Stream cards stay with the Hermes session that opened them (stdlib unittest).

Non-topic groups share one ``(chat_id, "")`` route across every user's session, so the route
key alone cannot tell two concurrent turns apart. These cases pin the owner-session checks for
approval-resume rebinding, final-send adoption, ``/stop`` and heartbeat routing.
"""
from __future__ import annotations

import importlib.util
import sys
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

from hermes_feishu_card2 import card_stream as cs_mod
from hermes_feishu_card2.card_stream import CardStreamManager, StreamState
from test_card_stream import FakeCardKitTransport

CHAT = "oc_group"


def _settings():
    return SimpleNamespace(
        show_thinking=True, show_tool_timeline=True, footer_stats=False, show_stop_button=False,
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
    return CardStreamManager(adapter, registry)


def _body_puts(tr, card_id):
    return [
        c["body"]["content"]
        for c in tr.calls
        if c["method"] == "PUT" and c["uri"].endswith("/content") and (c.get("paths") or {}).get("card_id") == card_id
    ]


class StreamSessionOwnershipTest(unittest.IsolatedAsyncioTestCase):
    """Each turn frame runs with the turn's ``HERMES_SESSION_KEY`` bound (contextvar)."""

    async def asyncSetUp(self):
        self.current_key = ""
        patcher = patch.object(cs_mod, "_current_session_key", lambda: self.current_key)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.tr = FakeCardKitTransport()
        self.mgr = _manager(self.tr)

    async def _frame(self, session_key, turn_id, text, *, finalize=False, reply_to=None):
        self.current_key = session_key
        try:
            return await self.mgr.handle_stream_frame(
                text, finalize=finalize, chat_id=CHAT, reply_to=reply_to or f"om_{turn_id}", turn_id=turn_id,
            )
        finally:
            self.current_key = ""

    async def _a_waiting_for_approval(self):
        await self._frame("sk:alice", "turnA", "A: about to run a command")
        a = self.mgr._turn_sessions["turnA"]
        await a.mark_approval_waiting()
        return a

    async def test_other_session_cannot_take_over_approval_parked_card(self):
        a = await self._a_waiting_for_approval()

        await self._frame("sk:bob", "turnB", "B: my own answer")

        b = self.mgr._turn_sessions["turnB"]
        self.assertIsNot(b, a)
        self.assertEqual(a._owner_turn_id, "turnA")
        self.assertTrue(a.awaiting_approval_resume)
        self.assertEqual(self.tr.card_counter, 2)
        self.assertFalse(any("B: my own answer" in body for body in _body_puts(self.tr, a.card_id)))
        self.assertIs(self.mgr._sessions.get((CHAT, "")), a)

    async def test_same_session_may_resume_approval_parked_card(self):
        a = await self._a_waiting_for_approval()

        await self._frame("sk:alice", "turnA2", "A: approved, continuing")

        self.assertIs(self.mgr._turn_sessions["turnA2"], a)
        self.assertEqual(self.tr.card_counter, 1)

    async def test_unrelated_send_is_not_adopted_into_another_sessions_card(self):
        a = await self._a_waiting_for_approval()

        for caller in ("sk:bob", ""):  # another user's final send; a cron/system send with no turn bound
            self.current_key = caller
            self.assertIsNone(await self.mgr.adopt_final_send(CHAT, "unrelated message"))
        self.assertEqual(a.state, StreamState.STREAMING)
        self.assertTrue(a.awaiting_approval_resume)

        self.current_key = "sk:alice"
        self.assertTrue(await self.mgr.adopt_final_send(CHAT, "A: final answer"))
        self.assertEqual(a.state, StreamState.CLOSED)
        self.assertIn("A: final answer", _body_puts(self.tr, a.card_id)[-1])

    async def test_core_final_send_adopts_by_reply_anchor_after_context_cleared(self):
        # The core sends the turn's final from the adapter after the turn cleared its session vars,
        # with the same reply anchor the stream consumer opened the card with.
        a = await self._a_waiting_for_approval()
        self.current_key = ""
        self.assertIsNone(await self.mgr.adopt_final_send(CHAT, "bob's final", reply_to="om_turnB"))
        self.assertEqual(a.state, StreamState.STREAMING)
        self.assertTrue(await self.mgr.adopt_final_send(CHAT, "A: final answer", reply_to="om_turnA"))
        self.assertEqual(a.state, StreamState.CLOSED)

    async def test_parked_final_card_is_adopted_only_by_its_session(self):
        await self._frame("sk:alice", "turnA", "")
        a = self.mgr._turn_sessions["turnA"]
        await a.record_tool_start("terminal", {"command": "ls"})
        await a.record_tool_end("terminal", result="ok")
        await self._frame("sk:alice", "turnA", "", finalize=True)  # thinking/tool-only turn parks the card
        self.assertIs(self.mgr._pending_final_cards.get((CHAT, "")), a)

        self.current_key = "sk:bob"
        self.assertIsNone(await self.mgr.adopt_final_send(CHAT, "bob's reply"))
        self.assertIs(self.mgr._pending_final_cards.get((CHAT, "")), a)
        self.assertIn((CHAT, ""), self.mgr._pending_final_timers)

        self.current_key = "sk:alice"
        self.assertTrue(await self.mgr.adopt_final_send(CHAT, "A: the answer"))
        self.assertEqual(a.state, StreamState.CLOSED)

    async def test_stop_closes_only_the_requesting_sessions_card(self):
        await self._frame("sk:alice", "turnA", "A body")
        await self._frame("sk:bob", "turnB", "B body")
        a, b = self.mgr._turn_sessions["turnA"], self.mgr._turn_sessions["turnB"]
        self.assertIs(self.mgr._sessions.get((CHAT, "")), a)

        await self.mgr.interrupt_for_chat(CHAT, None, reason="stopped", session_key="sk:bob")

        self.assertEqual(b.state, StreamState.CLOSED)
        self.assertEqual(a.state, StreamState.STREAMING)
        self.assertIs(self.mgr._sessions.get((CHAT, "")), a)

    async def test_adapter_interrupt_forwards_session_key(self):
        from gateway.config import PlatformConfig
        from hermes_feishu_card2.adapter import FeishuCard2Adapter

        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_x", "app_secret": "sec_x"})
        adapter = FeishuCard2Adapter(cfg, get_plugin_config=lambda _k, d=None: d, transport=FakeCardKitTransport())
        adapter._stream_manager.interrupt_for_chat = AsyncMock()

        await adapter.interrupt_session_activity("sk:bob", CHAT, metadata={"thread_id": None})

        self.assertEqual(adapter._stream_manager.interrupt_for_chat.await_args.kwargs.get("session_key"), "sk:bob")

    async def test_heartbeat_and_footer_target_the_callers_card(self):
        await self._frame("sk:alice", "turnA", "A body")
        await self._frame("sk:bob", "turnB", "B body")
        a, b = self.mgr._turn_sessions["turnA"], self.mgr._turn_sessions["turnB"]

        self.current_key = "sk:bob"
        virtual_id = await self.mgr.update_status_notice(CHAT, "⏳ Working... 2m")
        self.assertTrue(virtual_id)
        self.assertEqual(b._status_notice, "⏳ Working... 2m")
        self.assertEqual(a._status_notice, "")

        self.assertEqual(virtual_id, f"{cs_mod.VIRTUAL_STATUS_MSG_PREFIX}{CHAT}|")  # wire format unchanged
        self.assertTrue(await self.mgr.update_status_notice_by_virtual_id(virtual_id, "⏳ Working... 3m"))
        self.assertEqual(b._status_notice, "⏳ Working... 3m")
        self.assertEqual(a._status_notice, "")

    async def test_unowned_sessions_keep_route_key_behaviour(self):
        await self._frame("", "turnA", "A body")
        a = self.mgr._turn_sessions["turnA"]
        await a.mark_approval_waiting()

        self.current_key = ""
        self.assertTrue(await self.mgr.adopt_final_send(CHAT, "legacy final"))
        self.assertEqual(a.state, StreamState.CLOSED)

    async def _park_tool_card(self, session_key, turn_id, *, reply_to=None, thread_id=None):
        rid = reply_to or f"om_{turn_id}"
        self.current_key = session_key
        try:
            await self.mgr.handle_stream_frame(
                "", chat_id=CHAT, reply_to=rid, turn_id=turn_id, thread_id=thread_id,
            )
            sess = self.mgr._turn_sessions[turn_id]
            await sess.record_tool_start("terminal", {"command": "ls"})
            await sess.record_tool_end("terminal", result="ok")
            await self.mgr.handle_stream_frame(
                "", finalize=True, chat_id=CHAT, reply_to=rid, turn_id=turn_id, thread_id=thread_id,
            )
            return sess
        finally:
            self.current_key = ""

    async def test_clear_status_notice_virtual_id_never_falls_back_to_other_users_card(self):
        await self._frame("sk:alice", "turnA", "A body")
        a = self.mgr._turn_sessions["turnA"]
        self.assertIs(self.mgr._sessions.get((CHAT, "")), a)
        self.current_key = "sk:alice"
        self.assertTrue(await self.mgr.update_status_notice(CHAT, "Alice approval banner"))

        # Bob owns a concurrent turn-only card and sets his own status banner on the shared route.
        await self._frame("sk:bob", "turnB", "B body")
        b = self.mgr._turn_sessions["turnB"]
        self.current_key = "sk:bob"
        vid = await self.mgr.update_status_notice(CHAT, "Bob working...")
        self.assertTrue(vid)
        self.assertEqual(a._status_notice, "Alice approval banner")

        # While Bob's card is open, clearing by virtual id touches only Bob's card.
        self.assertTrue(await self.mgr.clear_status_notice_by_virtual_id(vid))
        self.assertEqual(b._status_notice, "")
        self.assertEqual(a._status_notice, "Alice approval banner")

        # Give Bob a fresh status banner, then close Bob's card before its clear hook fires.
        await self.mgr.update_status_notice(CHAT, "Bob finishing...")
        await b.handle_frame("B done", finalize=True)
        self.assertIsNone(self.mgr._session_for_virtual_id(vid))

        # Old code fell back (`or session`) to Alice's _sessions[key] and cleared her banner.
        self.current_key = "sk:bob"
        self.assertTrue(await self.mgr.clear_status_notice_by_virtual_id(vid))
        self.assertEqual(a._status_notice, "Alice approval banner")
        self.current_key = ""

    async def test_internal_wake_anchorless_final_adopts_after_context_cleared(self):
        # Internal/subagent wakes stream with reply_to=None (event.internal=True), then core clears
        # HERMES_SESSION_KEY in run_turn's finally before base.py calls adapter.send(reply_to=None).
        self.current_key = "sk:alice"
        await self.mgr.handle_stream_frame("", chat_id=CHAT, reply_to=None, turn_id="turnWake")
        w = self.mgr._turn_sessions["turnWake"]
        self.assertEqual(w.reply_to, None)
        self.assertEqual(w._owner_session_key, "sk:alice")
        await w.record_tool_start("terminal", {"command": "true"})
        await w.record_tool_end("terminal", result="ok")
        await self.mgr.handle_stream_frame("", finalize=True, chat_id=CHAT, reply_to=None, turn_id="turnWake")
        self.assertIs(self.mgr._pending_final_cards.get((CHAT, "")), w)

        # Context cleared by gateway; unbound final send must adopt the parked card, not split.
        self.current_key = ""
        adopted = await self.mgr.adopt_final_send(CHAT, "Internal wake final answer", reply_to=None)
        self.assertTrue(adopted)
        self.assertEqual(w.state, StreamState.CLOSED)
        self.assertIn("Internal wake final answer", _body_puts(self.tr, w.card_id)[-1])
        self.assertEqual(self.tr.card_counter, 1)

        # Anchorless approval-suspended internal wake cards also adopt after context clears.
        self.current_key = "sk:alice"
        await self.mgr.handle_stream_frame("wake body", chat_id=CHAT, reply_to=None, turn_id="turnWake2")
        w2 = self.mgr._turn_sessions["turnWake2"]
        await w2.mark_approval_waiting()
        self.current_key = ""
        self.assertTrue(await self.mgr.adopt_final_send(CHAT, "wake approved final", reply_to=None))
        self.assertEqual(w2.state, StreamState.CLOSED)
        self.assertEqual(self.tr.card_counter, 2)

    async def test_reply_none_sends_do_not_hijack_anchorless_or_anchored_cards(self):
        self.current_key = "sk:alice"
        await self.mgr.handle_stream_frame("", chat_id=CHAT, reply_to=None, turn_id="turnWakeBare")
        bare = self.mgr._turn_sessions["turnWakeBare"]
        await bare.record_tool_start("terminal", {"command": "ls"})
        await bare.record_tool_end("terminal", result="ok")
        await self.mgr.handle_stream_frame("", finalize=True, chat_id=CHAT, reply_to=None, turn_id="turnWakeBare")
        self.assertIs(self.mgr._pending_final_cards.get((CHAT, "")), bare)

        # Another user's mid-turn proactive send with reply_to=None (still bound) must not adopt.
        self.current_key = "sk:bob"
        self.assertIsNone(await self.mgr.adopt_final_send(CHAT, "bob proactive", reply_to=None))
        # A normal user final carrying a concrete reply anchor must not claim an anchorless card.
        self.current_key = ""
        self.assertIsNone(await self.mgr.adopt_final_send(CHAT, "bob final", reply_to="om_bob_msg"))
        self.assertEqual(bare.state, StreamState.STREAMING)
        self.assertIs(self.mgr._pending_final_cards.get((CHAT, "")), bare)
        self.mgr._cancel_pending_final_timer((CHAT, ""))

    def test_final_send_belongs_to_topic_root_anchor_ownership_order(self):
        sess = SimpleNamespace(reply_to="om_root", _owner_session_key="sk:alice")
        # Shared topic root anchor matches textually, but caller belongs to another session.
        self.assertFalse(cs_mod._final_send_belongs_to(sess, "om_root", "sk:bob"))
        self.assertTrue(cs_mod._final_send_belongs_to(sess, "om_root", "sk:alice"))
        self.assertTrue(cs_mod._final_send_belongs_to(sess, "om_root", ""))  # unbound, exact anchor fallback
        # Internal wake shape: both anchorless, unbound after gateway cleared context.
        internal = SimpleNamespace(reply_to=None, _owner_session_key="sk:alice")
        self.assertTrue(cs_mod._final_send_belongs_to(internal, None, ""))
        self.assertFalse(cs_mod._final_send_belongs_to(internal, None, "sk:bob"))

    async def test_topic_shared_root_anchor_adopt_checks_owner_first(self):
        root = "om_root"
        self.current_key = "sk:alice"
        await self.mgr.handle_stream_frame(
            "A body", chat_id=CHAT, reply_to=root, thread_id=root, turn_id="turnTA",
        )
        a = self.mgr._turn_sessions["turnTA"]
        await a.mark_approval_waiting()

        self.current_key = "sk:bob"
        self.assertIsNone(await self.mgr.adopt_final_send(CHAT, "bob answer", thread_id=root, reply_to=root))
        self.assertEqual(a.state, StreamState.STREAMING)
        self.assertTrue(a.awaiting_approval_resume)

        self.current_key = "sk:alice"
        self.assertTrue(await self.mgr.adopt_final_send(CHAT, "alice answer", thread_id=root, reply_to=root))
        self.assertEqual(a.state, StreamState.CLOSED)
        self.assertEqual(self.tr.card_counter, 1)

    async def test_bob_new_message_does_not_flush_alices_parked_pending_final(self):
        a = await self._park_tool_card("sk:alice", "turnA")
        key = (CHAT, "")
        self.assertIs(self.mgr._pending_final_cards.get(key), a)
        timer_a = self.mgr._pending_final_timers.get(key)
        self.assertIsNotNone(timer_a)

        # Bob starts a new turn on the shared (chat_id, "") route.
        await self._frame("sk:bob", "turnB", "Bob's new message")
        self.assertEqual(a.state, StreamState.STREAMING)
        self.assertIs(self.mgr._pending_final_cards.get(key), a)
        self.assertIs(self.mgr._pending_final_timers.get(key), timer_a)
        self.assertFalse(timer_a.done())

        # Bob's thinking-only finalize also must not evict Alice's parked slot or timer.
        self.current_key = "sk:bob"
        try:
            await self.mgr.handle_stream_frame("", chat_id=CHAT, reply_to="om_bob2", turn_id="turnB2")
            b2 = self.mgr._turn_sessions["turnB2"]
            await b2.record_tool_start("terminal", {"command": "pwd"})
            await b2.record_tool_end("terminal", result="ok")
            await self.mgr.handle_stream_frame(
                "", finalize=True, chat_id=CHAT, reply_to="om_bob2", turn_id="turnB2",
            )
        finally:
            self.current_key = ""
        self.assertIs(self.mgr._pending_final_cards.get(key), a)
        self.assertIs(self.mgr._pending_final_timers.get(key), timer_a)
        self.assertFalse(timer_a.done())

        # Alice's own final still adopts into her parked card.
        self.current_key = "sk:alice"
        self.assertTrue(await self.mgr.adopt_final_send(CHAT, "Alice real answer", reply_to="om_turnA"))
        self.assertEqual(a.state, StreamState.CLOSED)
        self.assertIn("Alice real answer", _body_puts(self.tr, a.card_id)[-1])

    async def test_approval_resume_reclaims_turn_only_card_via_route_sessions(self):
        await self._frame("sk:alice", "turnA", "A body")
        a = self.mgr._turn_sessions["turnA"]
        await self._frame("sk:bob", "turnB", "B body")
        b = self.mgr._turn_sessions["turnB"]
        self.assertIs(self.mgr._sessions.get((CHAT, "")), a)  # b is a concurrent turn-only card
        self.assertIsNot(self.mgr._sessions.get((CHAT, "")), b)
        await b.mark_approval_waiting()

        # Approval resume arrives under a new turn_id within the SAME Hermes session.
        await self._frame("sk:bob", "turnB2", "B approved, continuing")

        self.assertIs(self.mgr._turn_sessions.get("turnB2"), b)
        self.assertEqual(b._owner_turn_id, "turnB2")
        self.assertFalse(b.awaiting_approval_resume)
        self.assertEqual(self.tr.card_counter, 2, "resume must reuse Bob's turn-only card, not open a 3rd card")
        self.assertIn("B approved, continuing", _body_puts(self.tr, b.card_id)[-1])
        self.assertIs(self.mgr._sessions.get((CHAT, "")), a)
        self.assertEqual(a._owner_turn_id, "turnA")

    async def test_interrupt_for_chat_only_pops_matching_recent_final_card(self):
        await self._frame("sk:alice", "turnA", "A body")
        await self._frame("sk:alice", "turnA", "A final text", finalize=True)
        key = (CHAT, "")
        entry = self.mgr._recent_final_cards.get(key)
        self.assertIsNotNone(entry)
        a = entry[0]

        # Route slot is now empty; Bob's /stop must not evict Alice's recent-final entry.
        self.assertIsNone(self.mgr._sessions.get(key))
        await self.mgr.interrupt_for_chat(CHAT, None, reason="stopped", session_key="sk:bob")
        self.assertIn(key, self.mgr._recent_final_cards)
        self.assertEqual(self.mgr._recent_final_cards[key][1], entry[1])

        # Bob's active card being interrupted also leaves Alice's recent-final entry alone.
        await self._frame("sk:bob", "turnB", "B body")
        await self.mgr.interrupt_for_chat(CHAT, None, reason="stopped", session_key="sk:bob")
        self.assertIn(key, self.mgr._recent_final_cards)
        self.assertIs(self.mgr._recent_final_cards[key][0], a)

        # Alice's own /stop does pop her recent-final entry.
        await self.mgr.interrupt_for_chat(CHAT, None, reason="stopped", session_key="sk:alice")
        self.assertNotIn(key, self.mgr._recent_final_cards)


class CatalogRule9AndSessionEnvTest(unittest.TestCase):
    def test_plugin_validate_private_imports_has_zero_findings(self):
        from hermes_cli.plugin_validate_private_imports import private_import_findings

        self.assertEqual(private_import_findings(ROOT), [])

    def test_current_session_key_uses_public_api_and_ignores_env_mirror_after_clear(self):
        import os
        import subprocess
        import gateway

        hermes_root = str(Path(gateway.__file__).resolve().parents[1])
        code = (
            "import importlib.util, os, sys\n"
            f"root = {str(ROOT)!r}\n"
            "spec = importlib.util.spec_from_file_location("
            "'hermes_feishu_card2', root + '/__init__.py', submodule_search_locations=[root])\n"
            "mod = importlib.util.module_from_spec(spec)\n"
            "sys.modules['hermes_feishu_card2'] = mod\n"
            "spec.loader.exec_module(mod)\n"
            "from gateway.session_context import set_session_vars, clear_session_vars\n"
            "from hermes_feishu_card2 import card_stream as cs\n"
            "os.environ['HERMES_SESSION_KEY'] = 'sk:decoy-os-environ'\n"
            "tokens = set_session_vars(platform='feishu_card2', session_key='sk:bound-turn')\n"
            "assert cs._current_session_key() == 'sk:bound-turn', cs._current_session_key()\n"
            "clear_session_vars(tokens)\n"
            "assert cs._current_session_key() == '', cs._current_session_key()\n"
        )
        env = dict(os.environ)
        env["PYTHONPATH"] = os.pathsep.join(
            p for p in [hermes_root, env.get("PYTHONPATH", "")] if p
        )
        proc = subprocess.run(
            [sys.executable, "-c", code], capture_output=True, text=True, env=env, timeout=30, check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)


if __name__ == "__main__":
    unittest.main()
