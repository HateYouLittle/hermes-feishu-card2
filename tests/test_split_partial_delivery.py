"""Split replies that fail mid-way: neither re-send delivered chunks nor lose the tail.

Drives the real host ``_send_with_retry`` / delivery ledger over a fake Feishu transport.
"""
from __future__ import annotations

import importlib.util
import json
import os
import re
import sys
import tempfile
import time
import unittest
from pathlib import Path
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

import httpx  # noqa: E402
from gateway.config import PlatformConfig  # noqa: E402
from gateway.delivery_ledger import mark_delivered, mark_refused, sweep_failed_for_runtime  # noqa: E402
from gateway.platforms.base import MessageEvent  # noqa: E402
from gateway.platforms.base_delivery_ledger import send_ledgered_final  # noqa: E402
from gateway.session import SessionSource  # noqa: E402
from hermes_feishu_card2.adapter import FeishuCard2Adapter  # noqa: E402
from hermes_feishu_card2.transport import FeishuApiResult  # noqa: E402

PARAS = 90


def _body(paras):
    return "\n\n".join(f"PARA-{i:03d} " + "x" * 600 for i in range(paras))


BODY = _body(PARAS)  # two cards

FREQUENCY = (99991400, "request trigger frequency limit")
REFUSED = (230020, "msg rejected")


class _FakeFeishu:
    """``fails(n)`` decides the n-th request: None, (code, msg) or an exception instance."""

    def __init__(self, fails=lambda n, msg_type, content: None):
        self.fails = fails
        self.requests = 0
        self.delivered: list[str] = []

    async def _do(self, msg_type, content):
        self.requests += 1
        failure = self.fails(self.requests, msg_type, content)
        if isinstance(failure, BaseException):
            raise failure
        if failure:
            return FeishuApiResult(ok=False, code=failure[0], msg=failure[1])
        self.delivered.append(content)
        return FeishuApiResult(ok=True, data={"message_id": f"om_{self.requests}"})

    async def send_message(self, receive_id, msg_type, content, **kw):
        return await self._do(msg_type, content)

    async def reply_message(self, message_id, msg_type, content, **kw):
        return await self._do(msg_type, content)

    def copies(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for sent in self.delivered:
            for para in set(re.findall(r"PARA-\d{3}", sent)):
                counts[para] = counts.get(para, 0) + 1
        return counts


def _nth(*numbers, failure):
    return lambda n, msg_type, content: failure if n in numbers else None


class _PartialBase(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        home = tempfile.TemporaryDirectory()
        self.addCleanup(home.cleanup)
        env = patch.dict(os.environ, {"HERMES_HOME": home.name})
        env.start()
        self.addCleanup(env.stop)
        jitter = patch("gateway.platforms.base.random.uniform", return_value=0)
        jitter.start()
        self.addCleanup(jitter.stop)
        self.session_key = f"sk_{self.id()}"
        self._inline_retries(())  # exercise core's resume hook and the ledger, not send()'s own retry

    def _inline_retries(self, delays):
        patcher = patch("hermes_feishu_card2.adapter._PARTIAL_INLINE_RETRY_DELAYS", delays, create=True)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _adapter(self, transport) -> FeishuCard2Adapter:
        adapter = FeishuCard2Adapter(
            PlatformConfig(enabled=True, extra={"app_id": "cli_p", "app_secret": "sec_p"}),
            get_plugin_config=lambda k, d=None: d,
            transport=transport,
        )
        real = adapter._send_with_retry

        async def fast(**kwargs):
            return await real(**kwargs, base_delay=0.001)

        adapter._send_with_retry = fast
        return adapter

    async def _final(self, adapter, content=BODY):
        source = SessionSource(platform=adapter.platform, chat_id="oc_split", chat_type="group", user_id="ou_u")
        event = MessageEvent(text="q", message_id=f"om_q_{self.id()}", source=source)
        result, _ = await send_ledgered_final(
            adapter, event, self.session_key, content, {}, reply_to=None, is_ephemeral_response=False
        )
        return result

    async def _redeliver(self, adapter, *, later: float = 31.0):
        """What ``GatewayRunner._redeliver_claimed_obligations`` does once the backoff has passed."""
        results = []
        for row in sweep_failed_for_runtime(adapter.platform.value, now=time.time() + later):
            if row["session_key"] != self.session_key:
                continue
            content = row.get("marker", "") + row["content"] if row.get("needs_marker") else row["content"]
            metadata = {"thread_id": row["thread_id"]} if row.get("thread_id") else None
            result = await adapter.send(chat_id=row["chat_id"], content=content, metadata=metadata)
            if result.success:
                mark_delivered(row["obligation_id"])
            else:
                mark_refused(row["obligation_id"], result, result.error or "")
            results.append(result)
        return results

    def assertEveryParagraphExactlyOnce(self, transport, paras=PARAS):
        copies = transport.copies()
        self.assertEqual(len(copies), paras, "content was lost")
        self.assertEqual(max(copies.values()), 1, "content was delivered twice")


class SplitSendPartialDeliveryTest(_PartialBase):
    async def test_frequency_limit_on_second_card_resumes_the_remainder(self):
        transport = _FakeFeishu(_nth(2, failure=FREQUENCY))
        result = await self._final(self._adapter(transport))
        self.assertTrue(result.success, result.error)
        self.assertEveryParagraphExactlyOnce(transport)

    async def test_connect_error_on_second_card_resumes_the_remainder(self):
        transport = _FakeFeishu(_nth(2, failure=httpx.ConnectError("boom")))
        result = await self._final(self._adapter(transport))
        self.assertTrue(result.success, result.error)
        self.assertEveryParagraphExactlyOnce(transport)

    async def test_persistent_failure_is_finished_by_the_ledger_without_repeating_the_head(self):
        transport = _FakeFeishu(lambda n, t, c: httpx.ConnectError("down") if n > 1 else None)
        adapter = self._adapter(transport)
        result = await self._final(adapter)
        self.assertFalse(result.success)
        self.assertEqual(len(transport.delivered), 1)

        transport.fails = lambda n, t, c: None
        redelivered = await self._redeliver(adapter)
        self.assertEqual([r.success for r in redelivered], [True])
        self.assertEveryParagraphExactlyOnce(transport)

    async def test_persistent_frequency_limit_sends_no_truncated_fallback_or_notice(self):
        transport = _FakeFeishu(lambda n, t, c: FREQUENCY if n > 1 else None)
        adapter = self._adapter(transport)
        result = await self._final(adapter)
        self.assertFalse(result.success)
        # Head card, its refused successor, and two resume attempts: nothing else hits the limit.
        self.assertEqual(transport.requests, 4)

        transport.fails = lambda n, t, c: None
        await self._redeliver(adapter)
        self.assertEveryParagraphExactlyOnce(transport)

    async def test_second_redelivery_continues_where_the_first_one_stopped(self):
        transport = _FakeFeishu(lambda n, t, c: REFUSED if n > 1 else None)
        adapter = self._adapter(transport)
        await self._final(adapter, _body(180))  # four cards
        # One more card lands, then the next one and both of its fallbacks are refused.
        transport.fails = _nth(transport.requests + 2, transport.requests + 3, transport.requests + 4, failure=REFUSED)
        first = await self._redeliver(adapter)
        self.assertEqual([r.success for r in first], [False])
        transport.fails = lambda n, t, c: None
        second = await self._redeliver(adapter, later=400.0)
        self.assertEqual([r.success for r in second], [True])
        self.assertEveryParagraphExactlyOnce(transport, paras=180)

    async def test_read_timeout_is_not_resent_inline(self):
        transport = _FakeFeishu(_nth(2, failure=httpx.ReadTimeout("slow")))
        adapter = self._adapter(transport)
        result = await self._final(adapter)
        self.assertFalse(result.success)
        self.assertEqual(transport.requests, 2, "a request that may have landed must not be repeated inline")
        await self._redeliver(adapter)
        self.assertEveryParagraphExactlyOnce(transport)

    async def test_frequency_limit_on_first_card_never_truncates_to_plain_text(self):
        transport = _FakeFeishu(lambda n, t, c: FREQUENCY)
        result = await self._final(self._adapter(transport))
        self.assertFalse(result.success)
        self.assertEqual(transport.requests, 3)  # the send and its two retries, no 3500-char fallback

    async def test_identical_new_reply_is_sent_in_full(self):
        transport = _FakeFeishu(lambda n, t, c: REFUSED if n > 1 else None)
        adapter = self._adapter(transport)
        await adapter.send("oc_split", BODY)
        transport.fails = lambda n, t, c: None
        transport.delivered.clear()
        result = await adapter.send("oc_split", BODY)
        self.assertTrue(result.success)
        self.assertEveryParagraphExactlyOnce(transport)


class DirectSendTailRetryTest(_PartialBase):
    """Cron delivery and notices call ``send()`` directly: nothing above it resumes a split reply."""

    async def test_transient_failure_on_second_card_is_retried_inside_send(self):
        for failure in (FREQUENCY, httpx.ConnectError("boom")):
            with self.subTest(failure=failure):
                self._inline_retries((0.0, 0.0))
                transport = _FakeFeishu(_nth(2, failure=failure))
                result = await self._adapter(transport).send("oc_split", BODY)
                self.assertTrue(result.success, result.error)
                self.assertEveryParagraphExactlyOnce(transport)

    async def test_uncertain_failure_is_not_retried_inside_send(self):
        self._inline_retries((0.0, 0.0))
        transport = _FakeFeishu(_nth(2, failure=httpx.ReadTimeout("slow")))
        result = await self._adapter(transport).send("oc_split", BODY)
        self.assertFalse(result.success)
        self.assertEqual(transport.requests, 2)
        self.assertTrue(result.raw_response["partial_overflow"])


class SimplifiedCardPartialDeliveryTest(_PartialBase):
    """The second split path: a rejected card re-split into simplified sub-cards."""

    PARAS_MD = BODY[: BODY.index("PARA-070")].strip()

    def _adapter(self, transport):
        adapter = super()._adapter(transport)
        # One oversized card so the whole reply goes through the simplified re-split.
        real_split = sys.modules["hermes_feishu_card2.adapter"].split_markdown_for_cards
        calls = {"n": 0}

        def split(content, **kwargs):
            calls["n"] += 1
            return [content] if calls["n"] == 1 else real_split(content, **kwargs)

        patcher = patch("hermes_feishu_card2.adapter.split_markdown_for_cards", side_effect=split)
        patcher.start()
        self.addCleanup(patcher.stop)
        return adapter

    def assertEveryParagraphExactlyOnce(self, transport):
        copies = transport.copies()
        self.assertEqual(len(copies), 70, "content was lost")
        self.assertEqual(max(copies.values()), 1, "content was delivered twice")

    async def _run(self, failing):
        """Request 1 (the original card) is rejected; ``failing`` drives the rest."""
        transport = _FakeFeishu(
            lambda n, t, c: (230099, "card content invalid") if n == 1 else failing(n, t, c)
        )
        adapter = self._adapter(transport)
        return transport, adapter, await self._final(adapter, self.PARAS_MD)

    async def test_connect_error_on_second_sub_card_resumes(self):
        transport, _, result = await self._run(_nth(3, failure=httpx.ConnectError("boom")))
        self.assertTrue(result.success, result.error)
        self.assertEveryParagraphExactlyOnce(transport)

    async def test_frequency_limit_on_second_sub_card_resumes(self):
        transport, _, result = await self._run(_nth(3, failure=FREQUENCY))
        self.assertTrue(result.success, result.error)
        self.assertEveryParagraphExactlyOnce(transport)

    async def test_refused_sub_card_and_remainder_text_are_finished_by_the_ledger(self):
        transport, adapter, result = await self._run(lambda n, t, c: REFUSED if n > 2 else None)
        self.assertFalse(result.success)
        self.assertEqual(len(transport.delivered), 1)
        transport.fails = lambda n, t, c: None
        redelivered = await self._redeliver(adapter)
        self.assertEqual([r.success for r in redelivered], [True])
        self.assertEveryParagraphExactlyOnce(transport)


if __name__ == "__main__":
    unittest.main()
