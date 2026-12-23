"""Inbound media / merge_forward review fixes (stdlib unittest).

Covers byte-safe cached filenames, uploads that keep the event loop responsive, a single-copy
resource download buffer, and type-hardened merge_forward / interactive-card parsing.
"""
from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import sys
import tempfile
import time
import tracemalloc
import types
import unittest
from pathlib import Path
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

from hermes_feishu_card2 import media as media_mod
from hermes_feishu_card2.adapter import parse_inbound_post_content
from hermes_feishu_card2.merge_forward import (
    INTERACTIVE_CARD_GENERIC_TEXT,
    INTERACTIVE_CARD_UNAVAILABLE_TEXT,
    MERGE_FORWARD_FALLBACK_TEXT,
    expand_merge_forward_items,
    extract_interactive_card_text,
)
from hermes_feishu_card2.transport import FeishuTransport
from test_merge_forward import _make_adapter, _make_ws_event


class _TempHermesHome:
    """Point HERMES_HOME at a throwaway directory so cache writes never touch ~/.hermes."""

    def __enter__(self) -> Path:
        self._tmp = tempfile.TemporaryDirectory()
        self._old = os.environ.get("HERMES_HOME")
        os.environ["HERMES_HOME"] = self._tmp.name
        return Path(self._tmp.name)

    def __exit__(self, *exc: object) -> None:
        if self._old is None:
            os.environ.pop("HERMES_HOME", None)
        else:
            os.environ["HERMES_HOME"] = self._old
        self._tmp.cleanup()


class TestInboundFilenameBytes(unittest.IsolatedAsyncioTestCase):
    def test_safe_filename_caps_utf8_bytes_and_keeps_extension(self) -> None:
        name = ("汉" * 200) + ".pdf"
        out = media_mod._safe_filename(name, "fb.bin")
        self.assertLessEqual(len(out.encode("utf-8")), 200)
        self.assertTrue(out.endswith(".pdf"))
        self.assertTrue(out.startswith("汉"))
        out.encode("utf-8").decode("utf-8")  # no split multi-byte character
        self.assertEqual(media_mod._safe_filename("short.txt", "fb.bin"), "short.txt")

    async def test_two_hundred_cjk_char_filename_caches_successfully(self) -> None:
        with _TempHermesHome() as home:
            with patch.object(media_mod, "download_message_resource", AsyncMock(return_value=b"%PDF-1.4 data")):
                out = await media_mod.cache_inbound_resource(
                    MagicMock(), message_id="om_1", file_key="fk_1", msg_type="file", file_name=("汉" * 200) + ".pdf"
                )
            self.assertIsNotNone(out)
            path = Path(out[0])
            self.assertTrue(path.is_file())
            self.assertTrue(str(path).startswith(str(home)))
            self.assertLessEqual(len(path.name.encode("utf-8")), 255)
            self.assertTrue(path.name.endswith(".pdf"))
            self.assertEqual(out[1], "application/pdf")


class _BlockingSdkApi:
    """SDK resource whose create/acreate block synchronously, like lark_oapi's token verify()."""

    def __init__(self, key_field: str, key: str, delay: float) -> None:
        self._key_field, self._key, self._delay = key_field, key, delay
        self.requests: list[object] = []

    def _resp(self) -> object:
        return types.SimpleNamespace(success=lambda: True, data=types.SimpleNamespace(**{self._key_field: self._key}))

    def create(self, req: object) -> object:
        self.requests.append(req)
        time.sleep(self._delay)
        return self._resp()

    async def acreate(self, req: object) -> object:
        self.requests.append(req)
        time.sleep(self._delay)  # noqa: ASYNC251 - mimics the SDK blocking token refresh
        return self._resp()


class TestUploadsDoNotBlockLoop(unittest.IsolatedAsyncioTestCase):
    async def _assert_loop_responsive(self, upload_coro_factory) -> object:
        ticks: list[float] = []

        async def ticker() -> None:
            for _ in range(10):
                await asyncio.sleep(0.01)
                ticks.append(time.monotonic())

        start = time.monotonic()
        tick_task = asyncio.create_task(ticker())
        result = await upload_coro_factory()
        upload_done = time.monotonic()
        await tick_task
        self.assertGreaterEqual(upload_done - start, 0.25)
        # Ticker must finish while the 0.3s upload is still running (loop not blocked).
        self.assertLess(ticks[-1], upload_done)
        return result

    def _transport(self, image_api: object = None, file_api: object = None) -> MagicMock:
        client = MagicMock()
        client.im.v1.image = image_api
        client.im.v1.file = file_api
        tr = MagicMock()
        tr.ensure_client.return_value = client
        return tr

    async def test_image_upload_keeps_event_loop_responsive(self) -> None:
        api = _BlockingSdkApi("image_key", "img_ok", 0.3)
        tr = self._transport(image_api=api)
        key = await self._assert_loop_responsive(lambda: media_mod.upload_image_bytes(tr, b"\x89PNG\r\n\x1a\nxx"))
        self.assertEqual(key, "img_ok")
        self.assertEqual(len(api.requests), 1)

    async def test_file_upload_keeps_event_loop_responsive(self) -> None:
        api = _BlockingSdkApi("file_key", "fk_ok", 0.3)
        tr = self._transport(file_api=api)
        key = await self._assert_loop_responsive(
            lambda: media_mod.upload_file_bytes(tr, b"hello", file_name="a.pdf", file_type="pdf")
        )
        self.assertEqual(key, "fk_ok")
        self.assertEqual(api.requests[0].request_body.file_name, "a.pdf")


class _FakeStreamResp:
    def __init__(self, chunk: bytes, count: int) -> None:
        self.status_code = 200
        self.headers = {"content-type": "application/octet-stream"}
        self._chunk, self._count = chunk, count

    async def aiter_bytes(self):
        for _ in range(self._count):
            yield self._chunk

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


class TestStreamMessageResourceSingleCopy(unittest.IsolatedAsyncioTestCase):
    def _transport(self, chunk: bytes, count: int) -> FeishuTransport:
        http_client = MagicMock()
        http_client.is_closed = False
        http_client.stream = MagicMock(side_effect=lambda *a, **k: _FakeStreamResp(chunk, count))
        tr = FeishuTransport("cli_io", "sec_io", http_client=http_client)
        tr._tenant_token = "tok_1"
        tr._token_expires_at = time.monotonic() + 3600
        return tr

    async def test_download_peak_memory_has_no_extra_full_copy(self) -> None:
        chunk = b"x" * 65536
        count = 128  # 8 MiB payload
        size = len(chunk) * count
        tr = self._transport(chunk, count)
        tracemalloc.start()
        try:
            data = await tr.stream_message_resource("om_1", "fk_1", resource_type="file", max_bytes=size * 2)
            _cur, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.assertIsInstance(data, bytes)
        self.assertEqual(len(data), size)
        self.assertEqual(data[:4], b"xxxx")
        # bytearray + bytes(buf) peaks at ~2x payload; a single buffer stays well below that.
        self.assertLess(peak, size * 1.5, f"peak={peak} size={size}")

    async def test_download_still_enforces_small_cap(self) -> None:
        tr = self._transport(b"a" * 60, 2)
        seen: list[int] = []
        with self.assertRaises(ValueError):
            await tr.stream_message_resource("om_1", "fk_1", resource_type="file", max_bytes=100, on_size_check=seen.append)
        self.assertEqual(seen, [120])
        ok = self._transport(b"a" * 60, 1)
        self.assertEqual(await ok.stream_message_resource("om_1", "fk_2", resource_type="file", max_bytes=100), b"a" * 60)


class TestNonListFieldsDoNotCrash(unittest.IsolatedAsyncioTestCase):
    def test_card_elements_with_scalar_lists_return_generic_text(self) -> None:
        payload = {
            "elements": [
                {"tag": "note", "elements": 1},
                {"tag": "collapsible_panel", "elements": 2.5},
                {"tag": "column_set", "columns": True},
                {"tag": "column", "elements": 7},
                {"tag": "action", "actions": True},
            ]
        }
        self.assertEqual(extract_interactive_card_text(json.dumps(payload)), INTERACTIVE_CARD_GENERIC_TEXT)

    def test_merge_forward_child_with_scalar_mentions_still_transcribes(self) -> None:
        for bad in (True, 1, 1.5):
            items = [
                {"message_id": "om_root", "msg_type": "merge_forward"},
                {
                    "message_id": "om_c1",
                    "upper_message_id": "om_root",
                    "msg_type": "text",
                    "sender": {"name": "Alice"},
                    "mentions": bad,
                    "body": {"content": json.dumps({"text": "hello"})},
                },
            ]
            exp = expand_merge_forward_items(items, "om_root", post_parser=parse_inbound_post_content)
            self.assertIn("[Alice] hello", exp.transcript or "")

    async def test_merge_forward_expansion_error_degrades_to_fallback(self) -> None:
        adapter = _make_adapter(MagicMock())
        with (
            patch("hermes_feishu_card2.adapter.fetch_merge_forward_expansion", AsyncMock(side_effect=TypeError("bad"))),
            self.assertLogs("hermes_feishu_card2.adapter", level="WARNING"),
        ):
            await adapter._on_ws_message(_make_ws_event(message_id="om_mf_bad"))
        adapter.handle_message.assert_awaited_once()
        self.assertEqual(adapter.handle_message.await_args.args[0].text, MERGE_FORWARD_FALLBACK_TEXT)

    async def test_interactive_card_backfill_error_keeps_stub_text(self) -> None:
        stub_ws = json.dumps({"title": None, "elements": [[{"tag": "text", "text": "请升级至最新版本客户端，以查看内容"}]]})
        adapter = _make_adapter(MagicMock())
        with (
            patch("hermes_feishu_card2.adapter.fetch_interactive_card_text", AsyncMock(side_effect=TypeError("bad"))),
            self.assertLogs("hermes_feishu_card2.adapter", level="WARNING"),
        ):
            await adapter._on_ws_message(_make_ws_event(message_id="om_card_bad", msg_type="interactive", content=stub_ws))
        adapter.handle_message.assert_awaited_once()
        self.assertEqual(adapter.handle_message.await_args.args[0].text, INTERACTIVE_CARD_UNAVAILABLE_TEXT)

    def test_safe_filename_rechecks_dot_names_after_truncation_and_strips_surrogates(self) -> None:
        self.assertEqual(media_mod._safe_filename("汉" * 20, "fallback.bin", max_len=2), "fallback.bin")
        self.assertEqual(media_mod._safe_filename(".." + "汉" * 20, "fallback.bin", max_len=2), "fallback.bin")
        self.assertEqual(media_mod._safe_filename("." + "汉" * 20, "fallback.bin", max_len=1), "fallback.bin")
        cleaned = media_mod._safe_filename("bad\ud800name.pdf", "fallback.bin")
        self.assertEqual(cleaned, "badname.pdf")
        cleaned.encode("utf-8")

    async def test_concurrent_sync_sdk_uploads_are_serialized_by_lock(self) -> None:
        active = 0
        max_active = 0

        def _slow_create(_req: object) -> types.SimpleNamespace:
            nonlocal active, max_active
            active += 1
            max_active = max(max_active, active)
            time.sleep(0.03)
            active -= 1
            return types.SimpleNamespace(
                success=lambda: True,
                data=types.SimpleNamespace(image_key="img_ok", file_key="file_ok"),
            )

        client = types.SimpleNamespace(
            im=types.SimpleNamespace(
                v1=types.SimpleNamespace(
                    image=types.SimpleNamespace(create=_slow_create),
                    file=types.SimpleNamespace(create=_slow_create),
                )
            )
        )
        tr = types.SimpleNamespace(ensure_client=lambda: client)
        img_k, file_k = await asyncio.gather(
            media_mod.upload_image_bytes(tr, b"\x89PNG\r\n"),
            media_mod.upload_file_bytes(tr, b"hello", file_name="a.txt"),
        )
        self.assertEqual(img_k, "img_ok")
        self.assertEqual(file_k, "file_ok")
        self.assertEqual(max_active, 1)


if __name__ == "__main__":
    unittest.main()
