"""Initiator/actor resolution for completion_notify @ and Stop-button ownership (bound turns)."""
import asyncio
import contextlib
import json
import os
import sys
import threading
import types
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_adapter_e2e_mock as _e2e  # noqa: E402

from hermes_feishu_card2.card_actions import CardCallbackContext  # noqa: E402
from hermes_feishu_card2.card_stream import (  # noqa: E402
    CardStreamManager,
    _bound_card2_turn_initiator,
)
from hermes_feishu_card2.config import resolve_behavior_settings  # noqa: E402
from hermes_feishu_card2.transport import FeishuApiResult  # noqa: E402
from hermes_feishu_card2.turn_registry import TurnContextRegistry  # noqa: E402


class _Transport:
    def __init__(self):
        self.sent: list[tuple[str, str, str]] = []  # (kind, target, text)
        self.seq = 0

    async def request_json(self, method, uri, *, paths=None, queries=None, body=None, **kw):
        if uri.endswith("/cards") and method == "POST":
            return FeishuApiResult(ok=True, code=0, data={"card_id": f"card_{id(self)}"})
        return FeishuApiResult(ok=True, code=0, data={})

    def _record(self, kind, target, msg_type, content):
        self.seq += 1
        try:
            text = json.loads(content).get("text", "")
        except Exception:
            text = content
        if msg_type == "text":
            self.sent.append((kind, target, text))
        return FeishuApiResult(ok=True, code=0, data={"message_id": f"om_card_{self.seq}"})

    async def reply_message(self, message_id, msg_type, content, **kw):
        return self._record("reply", message_id, msg_type, content)

    async def send_message(self, chat_id, msg_type, content, **kw):
        return self._record("send", chat_id, msg_type, content)


def _fake_event(user_id: str, user_name: str = ""):
    # Minimal public-attribute stand-in read by core _bound_session_value / scoped_turn_actor.
    return types.SimpleNamespace(
        user_id=user_id,
        user_name=user_name,
        source=types.SimpleNamespace(user_id=user_id, user_name=user_name),
    )


class _StubTurn:
    @contextlib.contextmanager
    def running_follow_up(self, event):
        yield


class TestNotifyActorSemantics(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        _e2e.clear_hermes_session_env(self)
        self._bound_tokens: list = []
        from gateway.session_context import reset_session_vars

        reset_session_vars()

    def tearDown(self) -> None:
        from gateway.session_context import clear_session_vars

        self._unbind()
        for name in ("HERMES_SESSION_PLATFORM", "HERMES_SESSION_USER_ID", "HERMES_SESSION_MESSAGE_ID",
                     "HERMES_SESSION_ACTOR_ID"):
            os.environ.pop(name, None)
        clear_session_vars([])

    def _bind(self, **vars_):
        from gateway.session_context import set_session_vars

        self._unbind()
        toks = set_session_vars(**{"platform": "feishu_card2", **vars_})
        self._bound_tokens = [toks]
        return toks

    def _unbind(self) -> None:
        from gateway.session_context import clear_session_vars

        for toks in reversed(self._bound_tokens):
            clear_session_vars(toks)
        self._bound_tokens = []

    def _manager(self, senders: dict[str, str], *, notify: bool = True):
        tr = _Transport()
        cfg = {"completion_notify": notify, "completion_notify_min_seconds": 0, "throttle_ms": 0,
               "show_thinking": False, "show_tool_timeline": False, "footer_stats": False, "inline_tool_chips": False}
        adapter = types.SimpleNamespace(
            transport=tr,
            behavior_settings=resolve_behavior_settings(lambda _k, d=None: cfg.get(_k, d)),
            get_plugin_config=lambda _k, d=None: cfg.get(_k, d),
            config_getter=lambda _k, d=None: cfg.get(_k, d),
            remember_message_thread=lambda *a, **k: None,
            lookup_thread_for_reply=lambda _r: None,
            lookup_sender_for_message=lambda mid: senders.get((mid or "").strip()),
            send=None,
        )
        return CardStreamManager(adapter, TurnContextRegistry()), tr, adapter

    async def _open_turn(self, mgr, *, chat_id="oc_t1", reply_to=None):
        await mgr.handle_stream_frame("处理中…", finalize=False, chat_id=chat_id, reply_to=reply_to)
        sessions = list(mgr._sessions.values()) + list(mgr._turn_sessions.values())
        self.assertTrue(sessions, "manager should create a session")
        return sessions[0]

    async def _finalize_and_sent(self, mgr, tr, *, chat_id="oc_t1", reply_to=None):
        await mgr.handle_stream_frame("最终答复", finalize=True, chat_id=chat_id, reply_to=reply_to)
        for _ in range(20):
            if tr.sent:
                break
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.01)
        return list(tr.sent)

    async def _run(self, senders, *, chat_id="oc_t1", reply_to=None):
        mgr, tr, adapter = self._manager(senders)
        sess = await self._open_turn(mgr, chat_id=chat_id, reply_to=reply_to)
        sent = await self._finalize_and_sent(mgr, tr, chat_id=chat_id, reply_to=reply_to)
        self.assertTrue(sent, "expected completion notify message")
        return sent[-1][2], sess.initiator_id

    # ---- positive cases ----
    async def test_dm_turn_without_reply_to_mentions_actor(self):
        self._bind(chat_id="oc_dm", chat_type="dm", user_id="ou_alice", message_id="om_in_1")
        text, initiator = await self._run({"om_in_1": "ou_alice"}, chat_id="oc_dm", reply_to=None)
        self.assertTrue(text.startswith('<at user_id="ou_alice"></at> '), text)
        self.assertEqual(initiator, "ou_alice")

    async def test_card_id_reply_anchor_misses_index_still_mentions_actor(self):
        # Reviewer S2: reply_to pointing at a bot card id (not indexed) must still attribute.
        self._bind(chat_id="oc_g1", chat_type="group", user_id="ou_asker", message_id="om_in_2")
        text, initiator = await self._run({"om_in_2": "ou_asker"}, chat_id="oc_g1", reply_to="om_card_old")
        self.assertIn('<at user_id="ou_asker"></at>', text)
        self.assertEqual(initiator, "ou_asker")

    async def test_unbound_context_keeps_explicit_reply_to_index(self):
        # Outside a bound turn (legacy/test callers): explicit reply_to lookup still resolves.
        text, initiator = await self._run({"om_q": "ou_explicit"}, chat_id="oc_g2", reply_to="om_q")
        self.assertIn('<at user_id="ou_explicit"></at>', text)
        self.assertEqual(initiator, "ou_explicit")

    # ---- MUST-1: core actor semantics ----
    async def test_actor_wins_over_stale_index_and_explicit_reply_lookup(self):
        # Core actor is authoritative (matches 'who asked' across scripts/approvals).
        self._bind(chat_id="oc_g3", chat_type="group", user_id="ou_A", actor_id="ou_B", message_id="om_a")
        text, initiator = await self._run(
            {"om_a": "ou_A", "om_q": "ou_A"}, chat_id="oc_g3", reply_to="om_q"
        )
        self.assertIn('<at user_id="ou_B"></at>', text)
        self.assertEqual(initiator, "ou_B")

    async def test_foreign_steer_redirect_clears_actor_so_no_mention_and_no_owner_lockout(self):
        # Reviewer M1①: core sets event.user_id == "" when another sender's input joined the turn
        # -> ACTOR reads "" (ambiguous) -> never @ anyone (nor lock Stop ownership), even though
        # explicit reply_to AND bound message_id indexes both resolve to A.
        for notify in (True, False):
            with self.subTest(notify=notify):
                mgr, tr, _ = self._manager({"om_a": "ou_A"}, notify=notify)
                self._bind(chat_id="oc_m1", chat_type="group", user_id="ou_A", message_id="om_a",
                           turn_event=_fake_event("", "merged"))
                sess = await self._open_turn(mgr, chat_id="oc_m1", reply_to="om_a")
                self.assertIsNone(sess.initiator_id)
                self._unbind()
                sent = await self._finalize_and_sent(mgr, tr, chat_id="oc_m1", reply_to="om_a")
                if notify:
                    self.assertTrue(sent)
                    self.assertNotIn("<at", sent[-1][2])
                else:
                    self.assertEqual(sent, [])
                mgr._sessions.clear()

    async def test_scoped_follow_up_actor_binds_ownership_and_stop_gate_allows_b(self):
        # Reviewer M1②: queued follow-up of B drained under A's bound context via public
        # scoped_turn_actor -> attribute/own B (even with A-indexed message_id/reply_to), and
        # under completion_notify=False (M1 impact on default config) B passes the Stop-button
        # ownership gate while non-admin A is rejected (admin admitted).
        from gateway.session_context import scoped_turn_actor

        senders = {"om_a": "ou_A"}
        self._bind(chat_id="oc_f1", chat_type="group", user_id="ou_A", message_id="om_a",
                   turn_event=_fake_event("ou_A", "A"))
        with scoped_turn_actor(_fake_event("ou_B", "B"), _StubTurn()):
            mgr, tr, adapter = self._manager(senders, notify=False)
            sess = await self._open_turn(mgr, chat_id="oc_f1", reply_to="om_a")
            self.assertEqual(sess.initiator_id, "ou_B")
        # Notify attribution follows the same actor when enabled (no stale A index).
        self._unbind()
        self._bind(chat_id="oc_f2", chat_type="group", user_id="ou_A", message_id="om_a",
                   turn_event=_fake_event("ou_A", "A"))
        with scoped_turn_actor(_fake_event("ou_B", "B"), _StubTurn()):
            text, initiator = await self._run(senders, chat_id="oc_f2", reply_to="om_a")
        self.assertIn('<at user_id="ou_B"></at>', text)
        self.assertEqual(initiator, "ou_B")

        # Stop-button gate through real CardActionRouter._handle_stream_stop (mock adapter side effects).
        from hermes_feishu_card2.card_actions import CardActionRouter

        class _Ad:
            _stream_manager = types.SimpleNamespace(get_active_session_for_stop=lambda *a, **k: sess)
            lookup_thread_for_reply = staticmethod(lambda _m: None)
            handle_message = AsyncMock()

        router = CardActionRouter(_Ad())
        with patch.object(router, "_is_actor_admitted", return_value=True), \
                patch.object(router, "_resolve_chat_type", return_value="group"), \
                patch.object(router, "_is_group_admin", side_effect=lambda uid: uid == "ou_admin"), \
                patch.object(router, "_build_event_source", return_value=types.SimpleNamespace(user_id="x")), \
                patch("hermes_feishu_card2.card_actions.MessageEvent", types.SimpleNamespace):
            def stop_by(uid):
                return router._handle_stream_stop(CardCallbackContext(
                    clicker_id=uid, chat_id="oc_f1", open_message_id="om_card_1", action_tag="button",
                    action_value={"chat_id": "oc_f1"}, form_value=None,
                ))

            # Stop ownership matched against the REAL session resolved above (initiator_id == ou_B).
            # B is the owner: must not be rejected with unauthorized warning at ownership gate
            resp_b = stop_by("ou_B")
            self.assertNotEqual(getattr(resp_b.toast, "type", None), "warning", resp_b.toast)
            # Non-admin A (old bound user) must not hijack ownership
            resp_a = stop_by("ou_A")
            self.assertEqual(getattr(resp_a.toast, "type", None), "warning")
            resp_adm = stop_by("ou_admin")
            self.assertNotEqual(getattr(resp_adm.toast, "type", None), "warning")
            # Ambiguous (cleared actor) session has initiator_id=None -> no single-owner lockout
            old_initiator = sess.initiator_id
            sess.initiator_id = None
            try:
                self.assertNotEqual(getattr(stop_by("ou_A").toast, "type", None), "warning")
            finally:
                sess.initiator_id = old_initiator

    # ---- SHOULD-1 (Catalog Rule 9 constraint): never fall back to env on unset/cleared turns ----
    async def test_env_mirror_ignored_when_unbound_or_cleared_and_actor_empty(self):
        # Published-API reality (Hermes core publishes ONLY get_session_env): core's documented
        # fallback reads os.environ ONLY when a var is never bound/reset here AND exported there.
        # Guaranteed here: (a) unbound context with no exported env never reads anything
        # (sentinel probe), (b) cleared context (vars set "") ignores exported env mirrors,
        # (c) merged steer/redirect forces ACTOR="" before env fallback (also ignores env),
        # (d) older core lacking ACTOR var (sentinel) with exported env mirror untouched in (a)
        # still works through bound MESSAGE_ID/USER_ID (tested below).
        adapter = types.SimpleNamespace(lookup_sender_for_message=lambda mid: "ou_procenvleak")
        # (a) fresh thread, no exported env (default test env is cleaned)
        out: list = []
        t = threading.Thread(target=lambda: out.append(_bound_card2_turn_initiator(adapter)))
        t.start(); t.join()
        self.assertEqual(out, [None])
        from gateway.session_context import clear_session_vars

        # (b) bind then clear with exported env mirrors -> no env attribution
        toks = self._bind(chat_id="oc_r2", chat_type="group", user_id="ou_x", message_id="om_x")
        for name, val in (("HERMES_SESSION_PLATFORM", "feishu_card2"),
                          ("HERMES_SESSION_USER_ID", "ou_procenvleak"),
                          ("HERMES_SESSION_MESSAGE_ID", "om_env"),
                          ("HERMES_SESSION_ACTOR_ID", "ou_procenvleak")):
            os.environ[name] = val
        clear_session_vars(toks); self._bound_tokens = []
        self.assertIsNone(_bound_card2_turn_initiator(adapter))
        text2, init2 = await self._run({}, chat_id="oc_r2", reply_to=None)
        self.assertNotIn("<at", text2)
        self.assertIsNone(init2)
        # (c) merged steer/redirect under bound card2 turn: ACTOR forced "" BEFORE env fallback
        self._bind(chat_id="oc_r3", chat_type="group", user_id="ou_A", message_id="om_a",
                   turn_event=_fake_event("", "merged"))
        self.assertIsNone(_bound_card2_turn_initiator(types.SimpleNamespace(
            lookup_sender_for_message=lambda mid: "ou_A")))
        # Documented residual (NOT asserted closed here): reset_session_vars() + exported env
        # still follows core's env fallback via published-only API; see PR description.

    async def test_legacy_core_without_actor_var_uses_bound_message_then_user(self):
        from hermes_feishu_card2 import card_stream as cs

        self._bind(chat_id="oc_l1", chat_type="group", user_id="ou_user", message_id="om_l")
        real_reader = cs._read_session_var
        adapter = types.SimpleNamespace(lookup_sender_for_message=lambda mid: "ou_indexed" if mid == "om_l" else None)
        with patch.object(cs, "_read_session_var", side_effect=lambda name: (False, "") if name == "HERMES_SESSION_ACTOR_ID" else real_reader(name)):
            self.assertEqual(_bound_card2_turn_initiator(adapter), "ou_indexed")
            adapter2 = types.SimpleNamespace(lookup_sender_for_message=lambda mid: None)
            self.assertEqual(_bound_card2_turn_initiator(adapter2), "ou_user")

    async def test_actor_read_error_fails_closed(self):
        # Closure review S1: a read EXCEPTION must NOT look like an absent (legacy-core) actor var;
        # on a merged steer/redirect turn (or any bound turn) it must yield no attribution/owner
        # instead of falling back to stale index/USER_ID.
        from hermes_feishu_card2 import card_stream as cs

        adapter = types.SimpleNamespace(lookup_sender_for_message=lambda mid: "ou_A")
        self._bind(chat_id="oc_err1", chat_type="group", user_id="ou_A", message_id="om_a",
                   turn_event=_fake_event("", "merged"))
        real = cs._read_session_var

        def _boom(name):
            if name == "HERMES_SESSION_ACTOR_ID":
                return None, ""  # read-error marker (distinct from absent (False, ""))
            return real(name)

        with patch.object(cs, "_read_session_var", side_effect=_boom):
            self.assertIsNone(cs._resolve_card2_session_initiator(adapter, "om_a"))
        # End-to-end through get_session_env raising only for ACTOR
        import gateway.session_context as sc

        orig = sc.get_session_env

        def _raise_actor(name, default=""):
            if name == "HERMES_SESSION_ACTOR_ID":
                raise RuntimeError("boom-read")
            return orig(name, default)

        with patch.object(sc, "get_session_env", side_effect=_raise_actor):
            text, initiator = await self._run({"om_a": "ou_A"}, chat_id="oc_err1", reply_to="om_a")
        self.assertNotIn("<at", text)
        self.assertIsNone(initiator)

    # ---- foreign platform / invalid IDs / platform-only binding ----
    async def test_foreign_platform_bound_never_mentions_even_with_matching_index(self):
        mgr, tr, _ = self._manager({"om_q": "ou_foreign", "om_in": "ou_foreign"})
        self._bind(platform="telegram", chat_id="oc_c2", user_id="ou_foreign", message_id="om_in")
        sess = await self._open_turn(mgr, chat_id="oc_c2", reply_to="om_q")
        self.assertIsNone(sess.initiator_id)
        sent = await self._finalize_and_sent(mgr, tr, chat_id="oc_c2", reply_to="om_q")
        self.assertTrue(sent, "reviewer S2: assert message actually sent")
        self.assertNotIn("<at", sent[-1][2])

    async def test_platform_only_binding_and_invalid_ids(self):
        # N1: binding only platform (no source) works for attribution.
        self._bind(chat_id="oc_p1", chat_type="group", user_id="ou_ok1")
        text, _ = await self._run({}, chat_id="oc_p1")
        self.assertIn('<at user_id="ou_ok1"></at>', text)
        # Malformed / injection-shaped actors are refused (never emitted).
        for i, bad in enumerate(("all", "12345", 'ou_x" onclick="evil', "ou_a b", "<at>")):
            with self.subTest(bad=bad):
                self._bind(chat_id=f"oc_bad{i}", chat_type="group", actor_id=bad, user_id="ou_valid")
                text_b, init_b = await self._run({}, chat_id=f"oc_bad{i}")
                self.assertNotIn("<at", text_b)
                self.assertIsNone(init_b)
                self._unbind()


if __name__ == "__main__":
    unittest.main()
