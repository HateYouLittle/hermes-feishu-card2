"""Tests for canonical om_ thread_id unification in topic (forum) groups (stdlib unittest)."""
from __future__ import annotations

import importlib.util
import sys
import threading
import unittest
from collections import OrderedDict
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, PropertyMock, patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT.parent) not in sys.path:
    sys.path.insert(0, str(ROOT.parent))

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

import hermes_feishu_card2.adapter as adapter_mod  # noqa: E402


def _make_ws_data(message_id="om_root1", root_id=None, parent_id=None, native_thread=None, chat_type="group"):
    msg = SimpleNamespace(
        message_id=message_id,
        chat_id="oc_forum",
        chat_type=chat_type,
        message_type="text",
        content='{"text":"hi"}',
        root_id=root_id,
        parent_id=parent_id,
        thread_id=native_thread,
        mentions=[SimpleNamespace(key="@_user_1")],
    )
    sender = SimpleNamespace(sender_id=SimpleNamespace(open_id="ou_sender"))
    return SimpleNamespace(event=SimpleNamespace(message=msg, sender=sender))


class ForumThreadIdUnificationTest(unittest.IsolatedAsyncioTestCase):
    def _make_adapter(self, *, mentioned=True, auth_ok=True, forum=True):
        adp = adapter_mod.FeishuCard2Adapter.__new__(adapter_mod.FeishuCard2Adapter)
        adp._dedup = SimpleNamespace(is_duplicate=lambda _mid: False)
        adp._bot_open_id = 'ou_bot'
        adp._cache_lock = threading.Lock()
        adp._allowed_users = set()
        adp._allowed_chats = set()
        adp.transport = SimpleNamespace(get_message=AsyncMock(), get_chat_info=AsyncMock())
        adp._forum_chat_cache = {}
        adp._message_threads = OrderedDict()
        adp._max_thread_cache = 2048
        adp._chat_types = OrderedDict()
        adp._max_chat_type_cache = 2048
        adp._message_senders = OrderedDict()
        adp._max_sender_cache = 2048
        adp._bot_mentioned = MagicMock(return_value=mentioned)
        adp._is_inbound_fetch_authorized = MagicMock(return_value=auth_ok)
        adp.get_chat_info = AsyncMock(return_value={"type": "forum" if forum else "group"})
        # Canonicalization uses the strict lookup (None on failure); route it to the same mock.
        adp._fetch_chat_info_strict = lambda chat_id: adp.get_chat_info(chat_id)
        adp._extract_inbound_text = MagicMock(return_value=("hi", adapter_mod.MessageType.TEXT, []))
        adp._collect_inbound_media = AsyncMock(return_value=([], [], []))
        adp._fetch_quoted_message_context = AsyncMock(return_value=("", "", False))
        adp.build_source = MagicMock(side_effect=lambda **kw: SimpleNamespace(**kw))
        adp.handle_message = AsyncMock()
        return adp

    async def _send_and_get_source(self, adp, ws_data):
        adp.handle_message.reset_mock()
        with patch.object(adapter_mod.FeishuCard2Adapter, "behavior_settings", new_callable=PropertyMock,
                          return_value=SimpleNamespace(require_mention_in_group=True)):
            await adp._on_ws_message(ws_data)
        if adp.handle_message.await_args is None:
            return None
        return adp.handle_message.await_args.args[0].source

    async def test_root_post_and_reply_share_same_om_thread_id(self):
        adp = self._make_adapter()
        root_src = await self._send_and_get_source(
            adp, _make_ws_data("om_root1", root_id=None, native_thread="omt_abc")
        )
        reply_src = await self._send_and_get_source(
            adp, _make_ws_data("om_reply1", root_id="om_root1", parent_id="om_root1", native_thread="omt_abc")
        )

        self.assertIsNotNone(root_src)
        self.assertIsNotNone(reply_src)
        self.assertEqual(root_src.thread_id, "om_root1")
        self.assertEqual(reply_src.thread_id, "om_root1")
        self.assertTrue(root_src.thread_id.startswith("om_"))
        # Stream lookup by root message ID resolves to the canonical om_ thread_id
        self.assertEqual(adp.lookup_thread_for_reply("om_root1"), "om_root1")

    async def test_reply_anchored_stream_resolves_to_thread_id(self):
        adp = self._make_adapter()
        await self._send_and_get_source(
            adp, _make_ws_data("om_reply2", root_id="om_root2", parent_id="om_root2", native_thread="omt_def")
        )
        self.assertEqual(adp.lookup_thread_for_reply("om_root2"), "om_root2")
        self.assertEqual(adp.lookup_thread_for_reply("om_reply2"), "om_root2")

    async def test_no_rest_lookup_before_mention_gate(self):
        adp = self._make_adapter(mentioned=False)
        src = await self._send_and_get_source(adp, _make_ws_data("om_root1", native_thread="omt_abc"))
        self.assertIsNone(src)
        adp.get_chat_info.assert_not_called()
        adp.transport.get_message.assert_not_called()

    async def test_no_rest_lookup_when_unauthorized(self):
        adp = self._make_adapter(auth_ok=False)
        await self._send_and_get_source(adp, _make_ws_data("om_root1", native_thread="omt_abc"))
        adp.get_chat_info.assert_not_called()
        adp.transport.get_message.assert_not_called()

    async def test_regular_non_forum_group_keeps_existing_thread_id(self):
        adp = self._make_adapter(forum=False)
        src = await self._send_and_get_source(adp, _make_ws_data("om_msg1", root_id=None, native_thread=None))
        self.assertIsNotNone(src)
        self.assertIsNone(src.thread_id)

    async def test_plain_non_forum_group_quote_reply_does_not_become_thread(self):
        adp = self._make_adapter(forum=False)
        src = await self._send_and_get_source(
            adp,
            _make_ws_data("om_quote_reply", root_id="om_prev_msg", parent_id="om_prev_msg", native_thread=None),
        )
        self.assertIsNotNone(src)
        self.assertIsNone(src.thread_id)

    async def test_forum_chat_type_on_ws_event_unifies_without_rest_lookup(self):
        adp = self._make_adapter(forum=True)
        src = await self._send_and_get_source(
            adp,
            _make_ws_data("om_forum_root", root_id=None, native_thread=None, chat_type="forum"),
        )
        self.assertIsNotNone(src)
        self.assertEqual(src.thread_id, "om_forum_root")
        adp.get_chat_info.assert_not_called()

    async def test_transient_get_chat_info_error_is_not_cached_as_non_forum(self):
        adp = self._make_adapter(forum=True)
        adp.get_chat_info = AsyncMock(
            side_effect=[RuntimeError("transient timeout"), {"type": "forum"}]
        )
        src1 = await self._send_and_get_source(
            adp, _make_ws_data("om_root_try1", root_id=None, native_thread=None)
        )
        self.assertIsNone(src1.thread_id)
        self.assertNotIn("oc_forum", adp._forum_chat_cache)

        src2 = await self._send_and_get_source(
            adp, _make_ws_data("om_root_try2", root_id=None, native_thread=None)
        )
        self.assertEqual(src2.thread_id, "om_root_try2")
        self.assertEqual(adp.get_chat_info.await_count, 2)


class NativeTopicIdNeverReachesTheHostTest(unittest.IsolatedAsyncioTestCase):
    """A topic's first post carries only the native ``omt_`` id; no path may hand it on."""

    _make_adapter = ForumThreadIdUnificationTest._make_adapter
    _send_and_get_source = ForumThreadIdUnificationTest._send_and_get_source

    async def _assert_one_om_topic(self, adp, chat_type="group"):
        root = await self._send_and_get_source(
            adp, _make_ws_data("om_root9", native_thread="omt_zz", chat_type=chat_type)
        )
        reply = await self._send_and_get_source(
            adp,
            _make_ws_data(
                "om_reply9", root_id="om_root9", parent_id="om_root9", native_thread="omt_zz", chat_type=chat_type
            ),
        )
        self.assertEqual((root.thread_id, reply.thread_id), ("om_root9", "om_root9"))

    async def test_chat_info_lookup_fails(self):
        adp = self._make_adapter()
        adp.get_chat_info = AsyncMock(return_value=None)
        await self._assert_one_om_topic(adp)

    async def test_chat_info_reports_a_plain_group(self):
        await self._assert_one_om_topic(self._make_adapter(forum=False))

    async def test_direct_message_topic(self):
        await self._assert_one_om_topic(self._make_adapter(), chat_type="p2p")

    async def test_unauthorized_sender_gets_no_native_id_and_no_rest_call(self):
        adp = self._make_adapter(auth_ok=False)
        await self._assert_one_om_topic(adp)
        adp.get_chat_info.assert_not_called()

    async def test_transport_not_connected(self):
        adp = self._make_adapter()
        adp.transport = None
        await self._assert_one_om_topic(adp)


if __name__ == "__main__":
    unittest.main()
