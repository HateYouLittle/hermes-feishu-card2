"""Review fixes for inbound admission, connect lifecycle and config parsing (stdlib unittest)."""
from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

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

from gateway.config import PlatformConfig
from hermes_feishu_card2 import config as cfg_mod
from hermes_feishu_card2.adapter import FeishuCard2Adapter
from hermes_feishu_card2.transport import FeishuApiResult
from test_card_stream import FakeCardKitTransport

BOT = "ou_bot_1"


def _ws(*, sender="ou_stranger", chat_id="oc_A", chat_type="group", mid="om_1", mentions=None, text="hi"):
    msg = types.SimpleNamespace(
        message_id=mid, chat_id=chat_id, chat_type=chat_type, message_type="text",
        content=json.dumps({"text": text}), root_id=None, parent_id=None, thread_id=None,
        mentions=mentions if mentions is not None else [],
    )
    snd = types.SimpleNamespace(sender_type="user", sender_id=types.SimpleNamespace(open_id=sender))
    return types.SimpleNamespace(event=types.SimpleNamespace(message=msg, sender=snd))


def _bot_mention(open_id=BOT):
    return [types.SimpleNamespace(key="@_user_1", name="Hermes", id=types.SimpleNamespace(open_id=open_id))]


def _adapter(extra=None, settings=None, transport=None):
    cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_review", "app_secret": "sec", **(extra or {})})
    s = dict(settings or {})
    a = FeishuCard2Adapter(cfg, get_plugin_config=lambda k, d=None: s.get(k, d),
                           transport=transport or FakeCardKitTransport())
    a._bot_open_id = BOT
    a.handle_message = AsyncMock()
    return a


class _EnvCase(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self._home = tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR"))
        clean = {k: v for k, v in os.environ.items()
                 if not k.startswith("FEISHU_CARD2_") and not k.startswith("GATEWAY_ALLOW")
                 and k != "GATEWAY_ALLOWED_USERS"}
        clean["HERMES_HOME"] = self._home.name
        self._env = patch.dict(os.environ, clean, clear=True)
        self._env.start()

    def tearDown(self):
        self._env.stop()
        self._home.cleanup()


class AllowAllOnlyCoversDmTest(_EnvCase):
    """P0: allow_all_users must not bypass group_allowed_chats / allowed_users."""

    def _make(self):
        os.environ["FEISHU_CARD2_ALLOW_ALL_USERS"] = "true"
        os.environ["FEISHU_CARD2_GROUP_ALLOWED_CHATS"] = "oc_A"
        a = _adapter()
        # Core _is_user_authorized returns True for everyone once allow_all_env is truthy.
        a.set_authorization_check(lambda *args, **kw: True)
        return a

    async def test_allow_all_does_not_admit_stranger_in_unlisted_group(self):
        a = self._make()
        await a._on_ws_message(_ws(chat_id="oc_B", mentions=_bot_mention()))
        a.handle_message.assert_not_awaited()
        self.assertFalse(a._is_inbound_fetch_authorized(
            sender_open_id="ou_stranger", chat_type="group", chat_id="oc_B"))

    async def test_allow_all_admits_listed_group_and_dm_stranger(self):
        a = self._make()
        await a._on_ws_message(_ws(chat_id="oc_A", mentions=_bot_mention(), mid="om_g"))
        self.assertEqual(a.handle_message.await_count, 1)
        await a._on_ws_message(_ws(chat_id="oc_dm", chat_type="p2p", mid="om_d"))
        self.assertEqual(a.handle_message.await_count, 2)

    async def test_allow_all_group_admits_allowlisted_user_only(self):
        os.environ["FEISHU_CARD2_ALLOW_ALL_USERS"] = "true"
        os.environ["FEISHU_CARD2_ALLOWED_USERS"] = "ou_alice"
        a = _adapter()
        a.set_authorization_check(lambda *args, **kw: True)
        await a._on_ws_message(_ws(chat_id="oc_B", mentions=_bot_mention(), mid="om_s"))
        a.handle_message.assert_not_awaited()
        await a._on_ws_message(_ws(sender="ou_alice", chat_id="oc_B", mentions=_bot_mention(), mid="om_a"))
        a.handle_message.assert_awaited_once()


class AdmissionBoolParsingTest(_EnvCase):
    """P5: admission booleans use the core truthy set (true/1/yes only)."""

    def test_on_is_not_truthy_for_allow_all(self):
        os.environ["FEISHU_CARD2_ALLOW_ALL_USERS"] = "on"
        self.assertFalse(cfg_mod.resolve_credentials(PlatformConfig(enabled=True, extra={})).allow_all_users)
        self.assertFalse(cfg_mod.env_enablement().get("allow_all_users", False))
        for token in ("true", "1", "YES"):
            os.environ["FEISHU_CARD2_ALLOW_ALL_USERS"] = token
            self.assertTrue(cfg_mod.resolve_credentials(PlatformConfig(enabled=True, extra={})).allow_all_users)

    def test_non_admission_bools_keep_on_semantics(self):
        self.assertTrue(cfg_mod.parse_bool("on"))


class ForumCacheLookupFailureTest(unittest.IsolatedAsyncioTestCase):
    """P1: a failed chat lookup must not cache the chat as a non-forum group."""

    async def test_failed_lookup_not_cached_then_topic_detected(self):
        tr = FakeCardKitTransport()
        tr.get_chat_info = AsyncMock(side_effect=[
            FeishuApiResult(ok=False, code=99991400, msg="rate limited"),
            FeishuApiResult(ok=True, code=0, data={"chat_mode": "topic", "name": "T"}),
        ])
        a = _adapter(transport=tr)
        first = await a._canonical_forum_thread_id("oc_T", None, "", "om_root1", True)
        self.assertIsNone(first)
        self.assertNotIn("oc_T", a._forum_chat_cache)
        second = await a._canonical_forum_thread_id("oc_T", None, "", "om_root2", True)
        self.assertEqual(second, "om_root2")
        self.assertTrue(a._forum_chat_cache.get("oc_T"))

    async def test_public_get_chat_info_still_falls_back(self):
        tr = FakeCardKitTransport()
        tr.get_chat_info = AsyncMock(return_value=FeishuApiResult(ok=False, code=1, msg="x"))
        a = _adapter(transport=tr)
        self.assertEqual((await a.get_chat_info("oc_X"))["type"], "group")


class _ProbeTransport(FakeCardKitTransport):
    def __init__(self, results):
        super().__init__()
        self._results = list(results)
        self.probe_calls = 0

    async def probe_bot_info_raw(self):
        self.probe_calls += 1
        return self._results.pop(0) if self._results else None


class BotIdentityLazyRetryTest(_EnvCase):
    """P2: a failed connect-time bot identity probe is retried lazily on inbound."""

    async def test_inbound_reprobe_recovers_mentions(self):
        os.environ["FEISHU_CARD2_GROUP_ALLOWED_CHATS"] = "oc_A"
        tr = _ProbeTransport([None, {"open_id": BOT, "app_name": "Hermes"}])
        a = _adapter(transport=tr)
        a._bot_open_id = ""
        a._acquire_platform_lock = lambda *x: True
        a._release_platform_lock = lambda: None
        self.assertTrue(await a.connect())
        self.assertEqual(a.bot_open_id, "")
        await a._on_ws_message(_ws(chat_id="oc_A", mentions=_bot_mention()))
        self.assertEqual(a.bot_open_id, BOT)
        a.handle_message.assert_awaited_once()
        await a.disconnect()

    async def test_reprobe_is_rate_limited(self):
        os.environ["FEISHU_CARD2_GROUP_ALLOWED_CHATS"] = "oc_A"
        tr = _ProbeTransport([None, None, None])
        a = _adapter(transport=tr)
        a._bot_open_id = ""
        a._acquire_platform_lock = lambda *x: True
        a._release_platform_lock = lambda: None
        await a.connect()
        await a._on_ws_message(_ws(chat_id="oc_A", mentions=_bot_mention(), mid="om_r1"))
        await a._on_ws_message(_ws(chat_id="oc_A", mentions=_bot_mention(), mid="om_r2"))
        self.assertEqual(tr.probe_calls, 2)  # connect + one inbound retry, then backoff
        a.handle_message.assert_not_awaited()
        await a.disconnect()


class InterruptCallsBaseTest(unittest.IsolatedAsyncioTestCase):
    """P2: interrupt_session_activity must set the base interrupt guard."""

    async def test_has_pending_interrupt_after_interrupt(self):
        a = _adapter()
        a._active_sessions["sk"] = asyncio.Event()
        a._stream_manager.interrupt_for_chat = AsyncMock()
        await a.interrupt_session_activity("sk", "oc_x", metadata={"thread_id": "om_t"})
        self.assertTrue(a.has_pending_interrupt("sk"))
        kw = a._stream_manager.interrupt_for_chat.await_args.kwargs
        self.assertEqual(kw["thread_id"], "om_t")
        # PR #19 needs session_key forwarded so stream interrupt narrows to this session's cards.
        self.assertEqual(kw["session_key"], "sk")

    async def test_interrupt_for_chat_without_session_key_kwarg_falls_back(self):
        a = _adapter()
        calls = []

        async def _interrupt(chat_id, thread_id=None, reason=None):
            calls.append((chat_id, thread_id, reason))

        # Simulate pre-PR #19 signature rejecting unexpected session_key kwarg.
        async def _strict(chat_id, thread_id=None, reason=None, **kw):
            if kw:
                raise TypeError(f"unexpected keyword argument: {sorted(kw)}")
            await _interrupt(chat_id, thread_id=thread_id, reason=reason)

        a._stream_manager.interrupt_for_chat = _strict
        await a.interrupt_session_activity("sk", "oc_x", metadata={"thread_id": "om_t"})
        self.assertEqual(calls, [("oc_x", "om_t", calls[0][2])])
        self.assertEqual(len(calls), 1)

    async def test_stream_interrupt_failure_still_sets_guard(self):
        a = _adapter()
        a._active_sessions["sk"] = asyncio.Event()
        a._stream_manager.interrupt_for_chat = AsyncMock(side_effect=RuntimeError("boom"))
        await a.interrupt_session_activity("sk", "oc_x")
        self.assertTrue(a.has_pending_interrupt("sk"))


class ConnectCancelCleanupTest(unittest.IsolatedAsyncioTestCase):
    """P2: a cancelled connect() releases the transport and the platform lock."""

    async def test_cancel_during_probe_cleans_up(self):
        tr = MagicMock()
        tr.ensure_client = MagicMock()

        async def hang():
            await asyncio.sleep(3600)

        tr.probe_bot_info_raw = AsyncMock(side_effect=hang)
        tr.aclose = AsyncMock()
        tr.stop_ws = MagicMock()
        a = _adapter(transport=tr)
        released = []
        a._acquire_platform_lock = lambda *x: True
        a._release_platform_lock = lambda: released.append(1)
        task = asyncio.ensure_future(a.connect())
        await asyncio.sleep(0.05)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        tr.aclose.assert_awaited()
        self.assertEqual(released, [1])
        self.assertFalse(a._lock_acquired)
        self.assertIsNone(a.transport)


class ClarifyReplyMentionExemptTest(_EnvCase):
    """P2: the clarify requester's plain-text reply bypasses the group @mention gate."""

    async def test_requester_exempt_others_not(self):
        from approval import clarify_gateway as cg

        os.environ["FEISHU_CARD2_GROUP_ALLOWED_CHATS"] = "oc_A"
        a = _adapter()
        src = a.build_source(chat_id="oc_A", chat_type="group", user_id="ou_alice")
        sk = a._source_session_key(src)
        cg.register("clr_review_1", sk, "Q?", ["x", "y"],
                    authority={"requester_id": "ou_alice", "requester_name": "", "chat_type": "group",
                               "approvers": ["*"]})
        self.addCleanup(cg.clear_session, sk)
        a._action_router.remember_clarify("clr_review_1", "om_card_c1", "Q?", chat_id="oc_A")
        cg.mark_awaiting_text("clr_review_1")

        await a._on_ws_message(_ws(sender="ou_bob", chat_id="oc_A", mid="om_b", text="my answer"))
        a.handle_message.assert_not_awaited()
        await a._on_ws_message(_ws(sender="ou_alice", chat_id="oc_A", mid="om_a", text="my answer"))
        a.handle_message.assert_awaited_once()

    async def test_no_pending_clarify_keeps_gate(self):
        os.environ["FEISHU_CARD2_GROUP_ALLOWED_CHATS"] = "oc_A"
        a = _adapter()
        await a._on_ws_message(_ws(sender="ou_alice", chat_id="oc_A", mid="om_n"))
        a.handle_message.assert_not_awaited()


class EventIdDedupTest(_EnvCase):
    """P2: a redelivered event (same header.event_id) is dropped even without a message_id match."""

    async def test_same_event_id_dropped(self):
        a = _adapter()
        first = _ws(chat_id="oc_dm", chat_type="p2p", mid="om_e1")
        first.header = types.SimpleNamespace(event_id="evt_1")
        again = _ws(chat_id="oc_dm", chat_type="p2p", mid="")
        again.header = types.SimpleNamespace(event_id="evt_1")
        a.set_authorization_check(lambda *args, **kw: True)
        await a._on_ws_message(first)
        await a._on_ws_message(again)
        a.handle_message.assert_awaited_once()

    async def test_magicmock_header_event_id_not_stringified_into_dedup_key(self):
        a = _adapter()
        shared_header = MagicMock()  # header.event_id is a MagicMock, not a str
        first = _ws(chat_id="oc_dm", chat_type="p2p", mid="om_m1")
        first.header = shared_header
        second = _ws(chat_id="oc_dm", chat_type="p2p", mid="om_m2")
        second.header = shared_header
        a.set_authorization_check(lambda *args, **kw: True)
        await a._on_ws_message(first)
        await a._on_ws_message(second)
        self.assertEqual(a.handle_message.await_count, 2)
        # No bogus evt: key was registered for non-string event_id values.
        self.assertFalse(a._dedup.is_duplicate("evt:" + str(shared_header.event_id).strip()))


class ClarifyUsesPublicApiOnlyTest(unittest.TestCase):
    """Rule 9: adapter must only import public clarify symbols from tools.clarify_gateway."""

    def test_no_private_clarify_import_and_rule9_clean(self):
        from hermes_cli.plugin_validate_private_imports import private_import_findings

        src = (ROOT / "adapter.py").read_text(encoding="utf-8")
        self.assertNotIn("get_pending_for_session", src)
        self.assertEqual(private_import_findings(ROOT), [])


class ForumClarifyMentionExemptTest(_EnvCase):
    """Items 1+2: match (chat_id, requester_id) via _clarify_messages + public get_pending."""

    def _register_clarify(self, a, cid, chat_id, thread_id, requester="ou_alice"):
        from approval import clarify_gateway as cg

        src = a.build_source(chat_id=chat_id, chat_type="group", user_id=requester, thread_id=thread_id)
        sk = a._source_session_key(src)
        cg.register(cid, sk, "Q?", ["x", "y"],
                    authority={"requester_id": requester, "requester_name": "", "chat_type": "group",
                               "approvers": ["*"]})
        self.addCleanup(cg.clear_session, sk)
        a._action_router.remember_clarify(cid, f"om_card_{cid}", "Q?", chat_id=chat_id)
        return sk

    async def test_forum_topic_reply_exempt_before_thread_canonicalization(self):
        from approval import clarify_gateway as cg

        os.environ["FEISHU_CARD2_GROUP_ALLOWED_CHATS"] = "oc_forum"
        tr = FakeCardKitTransport()
        tr.get_chat_info = AsyncMock(
            return_value=FeishuApiResult(ok=True, code=0, data={"chat_mode": "topic", "name": "Forum"})
        )
        a = _adapter(transport=tr)
        self._register_clarify(a, "clr_forum_1", "oc_forum", "om_root1")
        cg.mark_awaiting_text("clr_forum_1")

        # chat_type="group", thread_id=None, root_id="om_root1": pre-canonicalization session_key
        # would NOT match the clarify registered under thread_id="om_root1".
        msg = _ws(sender="ou_alice", chat_id="oc_forum", chat_type="group", mid="om_fr1", text="answer")
        msg.event.message.root_id = "om_root1"
        await a._on_ws_message(msg)
        a.handle_message.assert_awaited_once()
        self.assertEqual(a.handle_message.await_args.args[0].source.thread_id, "om_root1")

        # Non-requester in the same chat is still gated by @mention.
        stranger = _ws(sender="ou_bob", chat_id="oc_forum", chat_type="group", mid="om_fr2", text="hi")
        stranger.event.message.root_id = "om_root1"
        await a._on_ws_message(stranger)
        a.handle_message.assert_awaited_once()

    async def _chatter(self, a, mid, root_id=None, native=None):
        a.handle_message.reset_mock()
        msg = _ws(sender="ou_alice", chat_id="oc_T", mid=mid, text="lunch anyone?")
        msg.event.message.root_id = msg.event.message.parent_id = root_id
        msg.event.message.thread_id = native
        await a._on_ws_message(msg)
        return a.handle_message.await_count == 1

    async def test_clarify_in_one_topic_does_not_exempt_chatter_elsewhere(self):
        from approval import clarify_gateway as cg

        os.environ["FEISHU_CARD2_GROUP_ALLOWED_CHATS"] = "oc_T"
        a = _adapter()
        self._register_clarify(a, "clr_topic_a", "oc_T", "om_rootA")
        cg.mark_awaiting_text("clr_topic_a")
        self.assertFalse(await self._chatter(a, "om_t1", root_id="om_rootB", native="omt_B"), "other topic")
        self.assertFalse(await self._chatter(a, "om_t2", native="omt_C"), "new topic's first post")
        self.assertFalse(await self._chatter(a, "om_t3", root_id="om_rootB"), "reply without a native id")
        self.assertFalse(await self._chatter(a, "om_t4"), "main chat")
        self.assertTrue(await self._chatter(a, "om_t5", root_id="om_rootA", native="omt_A"), "same topic")

    async def test_main_chat_clarify_does_not_exempt_chatter_in_a_topic(self):
        from approval import clarify_gateway as cg

        os.environ["FEISHU_CARD2_GROUP_ALLOWED_CHATS"] = "oc_T"
        a = _adapter()
        self._register_clarify(a, "clr_main", "oc_T", None)
        cg.mark_awaiting_text("clr_main")
        self.assertFalse(await self._chatter(a, "om_m1", root_id="om_rootB", native="omt_B"))
        self.assertTrue(await self._chatter(a, "om_m2"))
        self.assertTrue(await self._chatter(a, "om_m3", root_id="om_card"), "plain quote-reply")

    async def test_clarify_in_other_chat_does_not_exempt_sender_here(self):
        from approval import clarify_gateway as cg

        os.environ["FEISHU_CARD2_GROUP_ALLOWED_CHATS"] = "oc_A"
        a = _adapter()
        self._register_clarify(a, "clr_other_chat", "oc_other", None)
        cg.mark_awaiting_text("clr_other_chat")
        await a._on_ws_message(_ws(sender="ou_alice", chat_id="oc_A", mid="om_x1"))
        a.handle_message.assert_not_awaited()

    async def test_resolved_clarify_pruned_and_gate_restored(self):
        from approval import clarify_gateway as cg

        os.environ["FEISHU_CARD2_GROUP_ALLOWED_CHATS"] = "oc_A"
        a = _adapter()
        self._register_clarify(a, "clr_done", "oc_A", None)
        a._action_router.remember_clarify(
            "clr_done", "om_card_clr_done", "Q?", chat_id="oc_A", choices=["x", "y"]
        )
        self.assertIn("clr_done", a._action_router._clarify_choices)
        cg.mark_awaiting_text("clr_done")
        self.assertTrue(cg.resolve_gateway_clarify("clr_done", "done"))
        await a._on_ws_message(_ws(sender="ou_alice", chat_id="oc_A", mid="om_x2"))
        a.handle_message.assert_not_awaited()
        self.assertNotIn("clr_done", a._action_router._clarify_messages)
        self.assertNotIn("clr_done", a._action_router._clarify_choices)


class AllowAllColdDmCardTest(_EnvCase):
    """Item 3a: allow_all_users=true must not reject cold-start DM card callbacks as groups."""

    def _make_allow_all(self, tr=None):
        os.environ["FEISHU_CARD2_ALLOW_ALL_USERS"] = "true"
        a = _adapter(transport=tr)
        a.set_authorization_check(lambda *args, **kw: True)
        return a

    def test_cold_oc_dm_resolves_chat_type_and_admits(self):
        tr = FakeCardKitTransport()
        tr.get_chat_info = AsyncMock(
            return_value=FeishuApiResult(ok=True, code=0, data={"chat_mode": "p2p", "name": "DM"})
        )
        a = self._make_allow_all(tr)
        self.assertFalse(a.has_cached_chat_type("oc_dm_cold"))
        router = a._action_router
        self.assertTrue(router._is_actor_admitted("ou_anyone", "oc_dm_cold"))
        self.assertEqual(a.lookup_chat_type("oc_dm_cold"), "dm")
        # Cached now: subsequent lookups do not hit REST again.
        self.assertTrue(router._is_actor_admitted("ou_anyone_else", "oc_dm_cold"))
        tr.get_chat_info.assert_awaited_once()

    def test_cold_oc_dm_approval_card_click_not_rejected(self):
        tr = FakeCardKitTransport()
        tr.get_chat_info = AsyncMock(
            return_value=FeishuApiResult(ok=True, code=0, data={"chat_mode": "p2p", "name": "DM"})
        )
        a = self._make_allow_all(tr)
        trigger = types.SimpleNamespace(
            event=types.SimpleNamespace(
                operator=types.SimpleNamespace(open_id="ou_clicker"),
                context=types.SimpleNamespace(open_chat_id="oc_dm_cold2", open_message_id="om_card_app"),
                action=types.SimpleNamespace(
                    tag="button",
                    value={"hermes_route": "approval", "request_id": "req_cold_1",
                           "session_key": "sk_cold", "choice": "once"},
                    form_value=None,
                    name="",
                ),
            )
        )
        with (
            patch("hermes_feishu_card2.card_actions.approval_refusal", return_value=None),
            patch("hermes_feishu_card2.card_actions.approval_is_list_only", return_value=False),
            patch("hermes_feishu_card2.card_actions.resolve_gateway_approval_card", return_value=1) as mock_res,
        ):
            resp = a._on_card_action(trigger)
            mock_res.assert_called_once()
            self.assertIsNotNone(getattr(resp, "card", None))

    def test_cold_oc_group_still_fail_closed_under_allow_all(self):
        tr = FakeCardKitTransport()
        tr.get_chat_info = AsyncMock(
            return_value=FeishuApiResult(ok=True, code=0, data={"chat_mode": "group", "name": "Team"})
        )
        a = self._make_allow_all(tr)
        self.assertFalse(a._action_router._is_actor_admitted("ou_stranger", "oc_grp_cold"))
        self.assertEqual(a.lookup_chat_type("oc_grp_cold"), "group")

    async def test_cold_oc_dm_from_worker_thread_with_main_loop_running(self):
        a = self._make_allow_all()
        a._main_loop = asyncio.get_running_loop()
        a.get_chat_info = AsyncMock(return_value={"name": "DM", "type": "dm"})
        self.assertFalse(a.has_cached_chat_type("oc_dm_loop"))
        ok = await asyncio.to_thread(a._action_router._is_actor_admitted, "ou_any", "oc_dm_loop")
        self.assertTrue(ok)
        self.assertEqual(a.lookup_chat_type("oc_dm_loop"), "dm")

    async def test_cold_lookup_failure_fails_closed(self):
        a = self._make_allow_all()
        a.get_chat_info = AsyncMock(return_value={"name": "x", "type": ""})
        ok = await asyncio.to_thread(a._action_router._is_actor_admitted, "ou_any", "oc_dm_unknown")
        self.assertFalse(ok)

    def test_cold_oc_dm_transient_failure_does_not_poison_cache(self):
        tr = FakeCardKitTransport()
        tr.get_chat_info = AsyncMock(
            side_effect=[
                FeishuApiResult(ok=False, code=99991400, msg="rate limited"),
                FeishuApiResult(ok=True, code=0, data={"chat_mode": "p2p", "name": "DM"}),
            ]
        )
        a = self._make_allow_all(tr)
        # First click hits transient REST failure: fails closed without caching "group".
        self.assertFalse(a._action_router._is_actor_admitted("ou_anyone", "oc_dm_flaky"))
        self.assertFalse(a.has_cached_chat_type("oc_dm_flaky"))
        # Next click retries REST, learns "dm", caches it, and admits the user.
        self.assertTrue(a._action_router._is_actor_admitted("ou_anyone", "oc_dm_flaky"))
        self.assertEqual(a.lookup_chat_type("oc_dm_flaky"), "dm")
        self.assertEqual(tr.get_chat_info.await_count, 2)

    def test_new_adapter_credentials_do_not_read_host_allow_all_env(self):
        from hermes_feishu_card2.config import FeishuCard2Credentials

        os.environ["FEISHU_CARD2_ALLOW_ALL_USERS"] = "true"
        # __new__ adapter with explicit _creds and no config: cached _creds wins over host env.
        bare = FeishuCard2Adapter.__new__(FeishuCard2Adapter)
        bare._creds = FeishuCard2Credentials(allow_all_users=False)
        self.assertFalse(bare._admission_credentials().allow_all_users)
        self.assertTrue(bare._allow_all_group_admitted("ou_stranger", "oc_any"))

        # __new__ adapter with neither config nor _creds: defaults fail-closed, never host env.
        # (With allow_all False, _allow_all_group_admitted does not apply group gating and returns True;
        # if host env allow_all=true had leaked in, it would return False for an unlisted chat/sender.)
        bare2 = FeishuCard2Adapter.__new__(FeishuCard2Adapter)
        self.assertFalse(bare2._admission_credentials().allow_all_users)
        self.assertTrue(bare2._allow_all_group_admitted("ou_stranger", "oc_any"))


class AllowAllCoreAuthzRespectedTest(_EnvCase):
    """Item 3b: group fail-closed under allow_all respects GATEWAY_* and pairing store."""

    def _make(self):
        os.environ["FEISHU_CARD2_ALLOW_ALL_USERS"] = "true"
        a = _adapter()
        # Core's own callback admits everyone when FEISHU_CARD2_ALLOW_ALL_USERS is truthy.
        a.set_authorization_check(lambda *args, **kw: True)
        return a

    async def test_gateway_allowed_users_admits_listed_sender_only(self):
        os.environ["GATEWAY_ALLOWED_USERS"] = "ou_global, ou_other_global"
        a = self._make()
        self.assertTrue(a._allow_all_group_admitted("ou_global", "oc_unlisted"))
        self.assertFalse(a._allow_all_group_admitted("ou_stranger", "oc_unlisted"))
        await a._on_ws_message(_ws(sender="ou_global", chat_id="oc_unlisted", mentions=_bot_mention()))
        a.handle_message.assert_awaited_once()
        await a._on_ws_message(_ws(sender="ou_stranger", chat_id="oc_unlisted", mentions=_bot_mention(), mid="om_s"))
        a.handle_message.assert_awaited_once()

    def test_gateway_allow_all_users_truthy_admits(self):
        os.environ["GATEWAY_ALLOW_ALL_USERS"] = "yes"
        a = self._make()
        self.assertTrue(a._allow_all_group_admitted("ou_anyone", "oc_unlisted"))
        os.environ["GATEWAY_ALLOW_ALL_USERS"] = "off"
        self.assertFalse(a._allow_all_group_admitted("ou_anyone", "oc_unlisted"))

    def test_pairing_store_approved_user_admitted_via_runner(self):
        a = self._make()
        store = SimpleNamespace(is_approved=MagicMock(side_effect=lambda p, u: p == "feishu_card2" and u == "ou_paired"))
        a.gateway_runner = SimpleNamespace(pairing_store=store, pairing_stores={})
        self.assertTrue(a._allow_all_group_admitted("ou_paired", "oc_unlisted"))
        self.assertFalse(a._allow_all_group_admitted("ou_unpaired", "oc_unlisted"))
        store.is_approved.assert_called_with("feishu_card2", "ou_unpaired")

    def test_pairing_store_direct_attribute_and_false_positive_guard(self):
        a = self._make()
        store = MagicMock()
        store.is_approved.return_value = True
        a.pairing_store = store
        self.assertTrue(a._is_sender_pairing_approved("ou_p1"))
        store.is_approved.return_value = False
        self.assertFalse(a._is_sender_pairing_approved("ou_p1"))

    def test_gateway_allow_all_users_does_not_override_explicit_allowlist(self):
        os.environ["GATEWAY_ALLOW_ALL_USERS"] = "true"
        os.environ["FEISHU_CARD2_ALLOWED_USERS"] = "ou_explicit"
        a = self._make()
        self.assertTrue(a._allow_all_group_admitted("ou_explicit", "oc_unlisted"))
        self.assertFalse(a._allow_all_group_admitted("ou_stranger", "oc_unlisted"))

    def test_profile_pairing_store_none_does_not_fallback_to_primary_store(self):
        a = self._make()
        primary_store = SimpleNamespace(is_approved=MagicMock(return_value=True))
        a.gateway_runner = SimpleNamespace(
            _pairing_store_for=MagicMock(return_value=None),
            pairing_store=primary_store,
        )
        self.assertFalse(a._is_sender_pairing_approved("ou_primary_user"))
        primary_store.is_approved.assert_not_called()


if __name__ == "__main__":
    unittest.main()
