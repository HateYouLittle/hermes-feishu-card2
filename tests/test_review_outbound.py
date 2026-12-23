"""Outbound send review fixes: standalone contract, card size, retry idempotency, anchors.

stdlib unittest; no network. Covers standalone media descriptors / success envelope, the real
``POST /im/v1/messages`` body size of split cards, ReadTimeout retry classification with a stable
request uuid, the linear table-separator check, and topic anchor fallback after a recalled reply.
"""
from __future__ import annotations

import importlib.util
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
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

import httpx
from gateway.config import PlatformConfig
from gateway.platforms.base import BasePlatformAdapter, SendResult
from hermes_feishu_card2 import card_budget
from hermes_feishu_card2.adapter import (
    FeishuCard2Adapter,
    _classify_feishu_send_error,
    _make_send_error_result,
)
from hermes_feishu_card2.standalone import standalone_send
from hermes_feishu_card2.transport import FeishuApiResult

FEISHU_BODY_LIMIT = 30 * 1024


def _real_body_bytes(receive_id: str, msg_type: str, content: str, req_uuid: str) -> int:
    """Bytes httpx puts on the wire for ``POST /im/v1/messages`` (compact separators, UTF-8)."""
    body = {"receive_id": receive_id, "msg_type": msg_type, "content": content, "uuid": req_uuid}
    return len(json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


class RecordingTransport:
    """IM send/reply fake recording msg_type, anchor, uuid; replies to ``fail_ids`` hit 230011."""

    def __init__(self, *, fail_ids: tuple[str, ...] = ()) -> None:
        self.calls: list[dict] = []
        self.fail_ids = set(fail_ids)
        self.counter = 0

    def ensure_client(self):
        return None

    async def request_json(self, method, uri, *, body=None, paths=None, queries=None):
        return FeishuApiResult(ok=True, code=0, data={})

    async def send_message(self, receive_id, msg_type, content, *, receive_id_type="chat_id", req_uuid=None):
        self.counter += 1
        self.calls.append({"op": "CREATE", "to": receive_id, "msg_type": msg_type, "content": content, "uuid": req_uuid})
        return FeishuApiResult(ok=True, code=0, data={"message_id": f"om_new{self.counter}"})

    async def reply_message(self, message_id, msg_type, content, *, reply_in_thread=False, req_uuid=None):
        self.counter += 1
        self.calls.append(
            {"op": "REPLY", "to": message_id, "msg_type": msg_type, "content": content,
             "in_thread": reply_in_thread, "uuid": req_uuid}
        )
        if message_id in self.fail_ids:
            return FeishuApiResult(ok=False, code=230011, msg="message withdrawn or not found", data={})
        return FeishuApiResult(ok=True, code=0, data={"message_id": f"om_rep{self.counter}"})

    async def aclose(self):
        return None


def _make_adapter(tr) -> FeishuCard2Adapter:
    cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_x", "app_secret": "sec_x"})
    adapter = FeishuCard2Adapter(cfg, get_plugin_config=lambda k, d=None: d, transport=tr)
    adapter.handle_message = AsyncMock()
    return adapter


def _pcfg() -> PlatformConfig:
    return PlatformConfig(enabled=True, extra={"app_id": "cli_x", "app_secret": "sec_x"})


def _escape_heavy_reply(lines: int = 2500) -> str:
    body = "\n".join(f'print("k{i}", "v\\\\{i}")  # "q" C:\\\\tmp\\\\f{i}' for i in range(lines))
    return f"Intro \"quoted\" text\n\n```python\n{body}\n```\n"


class StandaloneContractTests(unittest.IsolatedAsyncioTestCase):
    async def test_standalone_accepts_core_media_tuple_descriptors(self) -> None:
        tr = RecordingTransport()
        with tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR")) as d:
            p = Path(d) / "report.txt"
            p.write_text("x")
            with patch("hermes_feishu_card2.standalone.upload_file_bytes", new=AsyncMock(return_value="file_k")):
                out = await standalone_send(
                    _pcfg(), "oc_x", "", media_files=[(str(p), False)], transport=tr, language="en"
                )
        self.assertNotIn("error", out, out)
        self.assertTrue(out.get("success"))
        self.assertEqual([c["msg_type"] for c in tr.calls], ["file"])

    async def test_standalone_plain_string_media_path_still_supported(self) -> None:
        tr = RecordingTransport()
        with tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR")) as d:
            p = Path(d) / "report.txt"
            p.write_text("x")
            with patch("hermes_feishu_card2.standalone.upload_file_bytes", new=AsyncMock(return_value="file_k")):
                out = await standalone_send(_pcfg(), "oc_x", "", media_files=[str(p)], transport=tr, language="en")
        self.assertNotIn("error", out, out)
        self.assertEqual([c["msg_type"] for c in tr.calls], ["file"])

    async def test_standalone_success_envelope_has_success_flag(self) -> None:
        tr = RecordingTransport()
        out = await standalone_send(_pcfg(), "oc_x", "hello", thread_id="om_root", transport=tr, language="en")
        self.assertIs(out.get("success"), True)
        self.assertTrue(out.get("message_id"))

    async def test_standalone_escape_heavy_chunks_fit_real_request_body(self) -> None:
        tr = RecordingTransport()
        text = _escape_heavy_reply()
        out = await standalone_send(_pcfg(), "oc_" + "x" * 32, text, transport=tr, language="en")
        self.assertTrue(out.get("success"), out)
        self.assertTrue(tr.calls)
        for c in tr.calls:
            self.assertEqual(c["msg_type"], "interactive")
            self.assertLessEqual(
                _real_body_bytes(c["to"], c["msg_type"], c["content"], "u" * 36), FEISHU_BODY_LIMIT
            )
        joined = "".join(c["content"] for c in tr.calls)
        for i in (0, 1234, 2499):
            self.assertIn(f'k{i}', joined)


class AdapterCardSizeTests(unittest.IsolatedAsyncioTestCase):
    async def test_adapter_send_escape_heavy_chunks_fit_real_request_body(self) -> None:
        tr = RecordingTransport()
        adapter = _make_adapter(tr)
        text = _escape_heavy_reply()
        res = await adapter.send("oc_" + "x" * 32, text, metadata={"_skip_adopt": True})
        self.assertTrue(res.success, res.error)
        self.assertGreater(len(tr.calls), 1)
        for c in tr.calls:
            self.assertEqual(c["msg_type"], "interactive", "chunk degraded to plain text")
            self.assertLessEqual(
                _real_body_bytes(c["to"], c["msg_type"], c["content"], "u" * 36), FEISHU_BODY_LIMIT
            )
        bodies = "".join(
            json.loads(c["content"])["body"]["elements"][0]["content"] for c in tr.calls
        )
        for i in range(2500):
            self.assertIn(f'print("k{i}", ', bodies)


class RetryIdempotencyTests(unittest.IsolatedAsyncioTestCase):
    def test_read_and_write_timeouts_are_not_retryable(self) -> None:
        for exc in (httpx.ReadTimeout("The read operation timed out"), httpx.WriteTimeout("timed out")):
            kind, retryable = _classify_feishu_send_error(exc=exc)
            self.assertEqual(kind, "transient")
            self.assertFalse(retryable, type(exc).__name__)

    def test_connect_failures_stay_retryable(self) -> None:
        for exc in (httpx.ConnectTimeout("timed out"), httpx.ConnectError("refused")):
            self.assertEqual(_classify_feishu_send_error(exc=exc), ("transient", True), type(exc).__name__)

    async def test_read_timeout_send_result_not_retryable(self) -> None:
        tr = RecordingTransport()
        tr.send_message = AsyncMock(side_effect=httpx.ReadTimeout("The read operation timed out"))
        adapter = _make_adapter(tr)
        res = await adapter.send("oc_x", "hello", metadata={"_skip_adopt": True})
        self.assertFalse(res.success)
        self.assertFalse(res.retryable)

    async def test_resent_logical_message_reuses_request_uuid(self) -> None:
        # Ambiguous/retryable failure (5xx) -> retry reuses uuid; after success a repeat gets a fresh uuid.
        tr = RecordingTransport()
        adapter = _make_adapter(tr)
        ok_res = FeishuApiResult(ok=True, code=0, data={"message_id": "om_ok"})
        outcomes = [
            FeishuApiResult(ok=False, code=500, msg="server error"),
            ok_res,
            ok_res,
        ]

        async def _fake_reply(message_id, msg_type, content, *, reply_in_thread=False, req_uuid=None):
            tr.calls.append({"op": "REPLY", "to": message_id, "msg_type": msg_type, "content": content, "uuid": req_uuid})
            return outcomes.pop(0)

        tr.reply_message = _fake_reply
        r1 = await adapter.send("oc_x", "same body", reply_to="om_user_1", metadata={"_skip_adopt": True})
        r2 = await adapter.send("oc_x", "same body", reply_to="om_user_1", metadata={"_skip_adopt": True})
        r3 = await adapter.send("oc_x", "same body", reply_to="om_user_1", metadata={"_skip_adopt": True})
        self.assertFalse(r1.success)
        self.assertTrue(r2.success)
        self.assertTrue(r3.success)
        uuids = [c["uuid"] for c in tr.calls]
        self.assertTrue(all(uuids), uuids)
        self.assertEqual(uuids[0], uuids[1], "retry after ambiguous 500 must reuse req_uuid")
        self.assertNotEqual(uuids[1], uuids[2], "fresh UUID expected for a repeat after success")
        self.assertNotEqual(uuids[0], uuids[2])
        self.assertLessEqual(len(uuids[0]), 50)
        self.assertNotIn(uuids[2], uuids[:2])

    async def test_request_uuid_reused_after_exception_and_429_then_evicted(self) -> None:
        for outcome in (
            httpx.ConnectError("connection reset"),
            FeishuApiResult(ok=False, code=429, msg="rate limited"),
            FeishuApiResult(ok=False, code=99991400, msg="frequency limit"),
        ):
            with self.subTest(outcome=outcome):
                tr = RecordingTransport()
                adapter = _make_adapter(tr)
                ok_res = FeishuApiResult(ok=True, code=0, data={"message_id": "om_ok"})
                outcomes = [outcome, ok_res, ok_res]
                calls = []

                async def _fake_send(
                    receive_id, msg_type, content, *, receive_id_type="chat_id", req_uuid=None,
                    _calls=calls, _outcomes=outcomes,
                ):
                    _calls.append(req_uuid)
                    nxt = _outcomes.pop(0)
                    if isinstance(nxt, BaseException):
                        raise nxt
                    return nxt

                tr.send_message = _fake_send
                await adapter.send("oc_x", "OK", reply_to=None, metadata={"_skip_adopt": True})
                await adapter.send("oc_x", "OK", reply_to=None, metadata={"_skip_adopt": True})
                await adapter.send("oc_x", "OK", reply_to=None, metadata={"_skip_adopt": True})
                self.assertEqual(calls[0], calls[1], f"retry after {outcome!r} must reuse req_uuid")
                self.assertNotEqual(calls[1], calls[2], "repeat after success must use a fresh req_uuid")

    async def test_terminal_business_error_evicts_request_uuid(self) -> None:
        tr = RecordingTransport()
        adapter = _make_adapter(tr)
        uuids = []

        async def _fake_reply(message_id, msg_type, content, *, reply_in_thread=False, req_uuid=None):
            uuids.append(req_uuid)
            if len(uuids) == 1:
                return FeishuApiResult(ok=False, code=230002, msg="forbidden")
            return FeishuApiResult(ok=True, code=0, data={"message_id": "om_ok"})

        tr.reply_message = _fake_reply
        r1 = await adapter.send("oc_x", "OK", reply_to="om_user_1", metadata={"_skip_adopt": True})
        r2 = await adapter.send("oc_x", "OK", reply_to="om_user_1", metadata={"_skip_adopt": True})
        self.assertFalse(r1.success)
        self.assertTrue(r2.success)
        self.assertTrue(all(uuids))
        self.assertNotEqual(uuids[0], uuids[1])

    async def test_bare_timeout_exceptions_include_type_name_for_core_detection(self) -> None:
        for exc in (httpx.ReadTimeout(""), httpx.WriteTimeout("")):
            with self.subTest(exc=type(exc).__name__):
                res = _make_send_error_result(exc=exc)
                self.assertFalse(res.retryable)
                self.assertIn(type(exc).__name__, res.error or "")
                self.assertTrue(BasePlatformAdapter._is_timeout_error(res.error))

    async def test_bare_timeout_send_does_not_trigger_core_plain_fallback(self) -> None:
        for exc in (httpx.ReadTimeout(""), httpx.WriteTimeout("")):
            with self.subTest(exc=type(exc).__name__):
                tr = RecordingTransport()
                adapter = _make_adapter(tr)
                tr.send_message = AsyncMock(side_effect=exc)
                adapter._send_plain_fallback = AsyncMock(
                    return_value=SendResult(success=True, message_id="om_fallback")
                )
                res = await adapter._send_with_retry(
                    chat_id="oc_x", content="hello", metadata={"_skip_adopt": True}
                )
                self.assertFalse(res.success)
                adapter._send_plain_fallback.assert_not_awaited()

    async def test_split_chunks_get_distinct_request_uuids(self) -> None:
        tr = RecordingTransport()
        adapter = _make_adapter(tr)
        await adapter.send("oc_x", _escape_heavy_reply(), metadata={"_skip_adopt": True})
        uuids = [c["uuid"] for c in tr.calls]
        self.assertGreater(len(uuids), 1)
        self.assertEqual(len(set(uuids)), len(uuids))


class TableSeparatorLinearTests(unittest.TestCase):
    def test_split_with_long_whitespace_line_is_fast(self) -> None:
        text = "| a | b |\n" + " " * 20000 + "x|\n"
        t0 = time.perf_counter()
        chunks = card_budget.split_markdown_for_cards(text)
        self.assertLess(time.perf_counter() - t0, 1.0)
        self.assertTrue(chunks)

    def test_separator_detection_unchanged(self) -> None:
        pair = card_budget._is_table_header_pair
        for sep in ("|---|---|", "| :--- | ---: |", "--- | ---", "| --- |", "  |:-:|  ", "|-|"):
            self.assertTrue(pair(["| a | b |", sep], 0), sep)
        for sep in ("---", "| a | b |", "|  |", "| --- x |", " " * 50 + "x|", "| -- - |"):
            self.assertFalse(pair(["| a | b |", sep], 0), sep)


class TopicAnchorFallbackTests(unittest.IsolatedAsyncioTestCase):
    async def test_recalled_reply_anchor_retries_known_topic_root(self) -> None:
        tr = RecordingTransport(fail_ids=("om_user_recalled",))
        adapter = _make_adapter(tr)
        res = await adapter.send(
            "oc_topic", "final answer", reply_to="om_user_recalled",
            metadata={"thread_id": "om_root_topic", "_skip_adopt": True},
        )
        self.assertTrue(res.success, res.error)
        ops = [(c["op"], c["to"]) for c in tr.calls]
        self.assertEqual(ops, [("REPLY", "om_user_recalled"), ("REPLY", "om_root_topic")])
        self.assertTrue(tr.calls[-1]["in_thread"])
        self.assertEqual(adapter.lookup_thread_for_reply(res.message_id), "om_root_topic")

    async def test_recalled_anchor_retries_other_known_message_in_same_topic(self) -> None:
        tr = RecordingTransport(fail_ids=("om_a",))
        adapter = _make_adapter(tr)
        adapter.remember_message_thread("om_b", "omt_T")
        adapter.remember_message_thread("om_a", "omt_T")
        res = await adapter.send("oc_topic", "answer", reply_to="om_a", metadata={"_skip_adopt": True})
        self.assertTrue(res.success, res.error)
        self.assertEqual([(c["op"], c["to"]) for c in tr.calls], [("REPLY", "om_a"), ("REPLY", "om_b")])
        self.assertTrue(tr.calls[-1]["in_thread"])

    async def test_omt_thread_without_reply_uses_known_anchor(self) -> None:
        tr = RecordingTransport()
        adapter = _make_adapter(tr)
        adapter.remember_message_thread("om_in_1", "omt_X")
        res = await adapter.send("oc_topic", "cron report", metadata={"thread_id": "omt_X", "_skip_adopt": True})
        self.assertTrue(res.success, res.error)
        self.assertEqual([(c["op"], c["to"]) for c in tr.calls], [("REPLY", "om_in_1")])
        self.assertTrue(tr.calls[0]["in_thread"])

    async def test_no_known_anchor_still_degrades_to_create(self) -> None:
        tr = RecordingTransport(fail_ids=("om_gone",))
        adapter = _make_adapter(tr)
        with self.assertLogs("hermes_feishu_card2.adapter", level="WARNING"):
            res = await adapter.send("oc_topic", "answer", reply_to="om_gone", metadata={"_skip_adopt": True})
        self.assertTrue(res.success, res.error)
        self.assertEqual([c["op"] for c in tr.calls], ["REPLY", "CREATE"])


if __name__ == "__main__":
    unittest.main()
