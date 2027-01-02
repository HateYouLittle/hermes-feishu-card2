"""Messages of one conversation reach the host in arrival order, even when an earlier one is downloading."""
from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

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

from approval import clarify_gateway  # noqa: E402
from gateway.config import PlatformConfig  # noqa: E402
from gateway.platforms.event import MessageType  # noqa: E402
from hermes_feishu_card2.adapter import FeishuCard2Adapter  # noqa: E402
from hermes_feishu_card2.transport import FeishuApiResult  # noqa: E402


class _Transport:
    async def reply_message(self, *args, **kwargs):
        return FeishuApiResult(ok=True, data={"message_id": "om_out"})

    send_message = reply_message

    async def get_chat_info(self, chat_id):
        return FeishuApiResult(ok=True, data={"chat_mode": "group"})


def _ws(mid, text="", *, chat_id="oc_dm", chat_type="p2p", sender="ou_u1", thread=None, root=None,
        msg_type="text", mentioned=True):
    mentions = []
    if chat_type != "p2p" and mentioned:
        mentions = [SimpleNamespace(key="@_user_1", name="Bot", id=SimpleNamespace(open_id="ou_bot"))]
    content = {"file_key": "k", "file_name": "a.txt"} if msg_type == "file" else {"text": text}
    message = SimpleNamespace(
        message_id=mid, chat_id=chat_id, chat_type=chat_type, message_type=msg_type,
        content=json.dumps(content), mentions=mentions, root_id=root, parent_id=root, thread_id=thread,
    )
    who = SimpleNamespace(sender_type="user", sender_id=SimpleNamespace(open_id=sender))
    return SimpleNamespace(event=SimpleNamespace(message=message, sender=who))


class InboundOrderingTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.adapter = FeishuCard2Adapter(
            PlatformConfig(enabled=True, extra={
                "app_id": "cli_o", "app_secret": "sec_o", "allowed_users": ["*"], "resolve_user_names": False,
            }),
            get_plugin_config=lambda k, d=None: False if k == "resolve_user_names" else d,
            transport=_Transport(),
        )
        self.adapter._bot_open_id = "ou_bot"
        self.release = asyncio.Event()
        self.delivered: list[str] = []

        async def collect(**kwargs):
            if kwargs["msg_type"] != "file":
                return [], [], []
            await self.release.wait()
            return ["/tmp/a.txt"], ["text/plain"], ["a.txt"]

        async def handle(event):
            self.delivered.append(event.message_id)

        self.adapter._collect_inbound_media = collect
        self.adapter.handle_message = handle

    async def _start(self, *events):
        tasks = [asyncio.create_task(self.adapter._on_ws_message(e)) for e in events]
        await asyncio.sleep(0.05)
        return tasks

    async def _finish(self, tasks):
        self.release.set()
        await asyncio.wait_for(asyncio.gather(*tasks), 5)

    async def test_text_waits_for_the_file_sent_before_it(self):
        tasks = await self._start(_ws("om_file", msg_type="file"), _ws("om_text", "summarize it"))
        self.assertEqual(self.delivered, [])
        await self._finish(tasks)
        self.assertEqual(self.delivered, ["om_file", "om_text"])

    async def test_real_host_dispatch_sees_the_file_first(self):
        del self.adapter.handle_message  # BasePlatformAdapter.handle_message
        seen: list[str] = []

        async def on_message(event):
            seen.append(event.message_id)

        self.adapter.set_message_handler(on_message)
        tasks = await self._start(_ws("om_file", msg_type="file"), _ws("om_text", "summarize it"))
        await self._finish(tasks)
        for _ in range(100):
            if len(seen) == 2:
                break
            await asyncio.sleep(0.02)
        self.assertEqual(seen, ["om_file", "om_text"])

    async def test_slash_command_overtakes_a_stuck_download(self):
        tasks = await self._start(_ws("om_file", msg_type="file"), _ws("om_stop", "/stop"))
        self.assertEqual(self.delivered, ["om_stop"])
        await self._finish(tasks)

    async def test_clarify_answer_overtakes_a_stuck_download(self):
        clarify_gateway.register("clr_order", "sk_order", "which?", ["a", "b"], authority={"requester_id": "ou_u1"})
        self.addCleanup(clarify_gateway.clear_session, "sk_order")
        sent = await self.adapter.send_clarify("oc_dm", "which?", ["a", "b"], "clr_order", "sk_order")
        self.assertTrue(sent.success)

        tasks = await self._start(_ws("om_file", msg_type="file"), _ws("om_answer", "2"))
        self.assertEqual(self.delivered, ["om_answer"])
        await self._finish(tasks)

    async def test_approval_replies_overtake_a_stuck_download(self):
        tasks = await self._start(
            _ws("om_file", msg_type="file"), _ws("om_yes", "yes"), _ws("om_zh", "同意"), _ws("om_cmd", "/deny")
        )
        self.assertEqual(self.delivered, ["om_yes", "om_zh", "om_cmd"])
        await self._finish(tasks)

    async def test_stuck_download_only_delays_the_conversation(self):
        with patch("hermes_feishu_card2.adapter._INBOUND_ORDER_WAIT_S", 0.01, create=True):
            tasks = await self._start(_ws("om_file", msg_type="file"), _ws("om_text", "still there?"))
            self.assertEqual(self.delivered, ["om_text"])
            await self._finish(tasks)

    async def test_other_topics_and_other_group_members_are_not_blocked(self):
        group = {"chat_id": "oc_g", "chat_type": "group"}
        tasks = await self._start(
            _ws("om_file", msg_type="file", thread="omt_a", root="om_a", **group),
            _ws("om_other_topic", "hello", thread="omt_b", root="om_b", **group),
            _ws("om_main_u2", "hello", sender="ou_u2", **group),
        )
        self.assertCountEqual(self.delivered, ["om_other_topic", "om_main_u2"])
        await self._finish(tasks)

    async def test_a_dropped_message_does_not_let_a_later_one_overtake(self):
        group = {"chat_id": "oc_g", "chat_type": "group"}
        tasks = await self._start(
            _ws("om_file", msg_type="file", thread="omt_a", root="om_a", **group),
            _ws("om_chatter", "not for the bot", thread="omt_a", root="om_a", mentioned=False, **group),
            _ws("om_text", "summarize it", thread="omt_a", root="om_a", **group),
        )
        self.assertEqual(self.delivered, [])
        await self._finish(tasks)
        self.assertEqual(self.delivered, ["om_file", "om_text"])

    async def test_timed_out_download_is_evicted_so_later_messages_do_not_stall_again(self):
        with patch("hermes_feishu_card2.adapter._INBOUND_ORDER_WAIT_S", 0.01, create=True):
            tasks = await self._start(_ws("om_file", msg_type="file"), _ws("om_msg2", "second"))
            self.assertEqual(self.delivered, ["om_msg2"])
            # Now raise the timeout huge: msg3 must deliver immediately because om_file was evicted.
            with patch("hermes_feishu_card2.adapter._INBOUND_ORDER_WAIT_S", 5.0, create=True):
                t3 = asyncio.create_task(self.adapter._on_ws_message(_ws("om_msg3", "third")))
                await asyncio.wait_for(t3, timeout=0.5)
            self.assertEqual(self.delivered, ["om_msg2", "om_msg3"])
            await self._finish(tasks)

    async def test_lanes_are_dropped_when_idle(self):
        tasks = await self._start(_ws("om_file", msg_type="file"), _ws("om_text", "x"))
        await self._finish(tasks)
        self.assertEqual(self.adapter._inbound_lanes, {})


if __name__ == "__main__":
    unittest.main()
