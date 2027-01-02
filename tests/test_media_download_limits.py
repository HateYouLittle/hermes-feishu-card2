"""Remote media download limits, against real httpx and a 127.0.0.1 server.

Only the host's private-address check is relaxed (the test server is on loopback); its
always-blocked metadata floor and redirect guard stay active.
"""
from __future__ import annotations

import asyncio
import gzip
import importlib.util
import io
import os
import sys
import threading
import time
import tracemalloc
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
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

from hermes_feishu_card2 import media  # noqa: E402

_MIB = 1024 * 1024
_CAP = 1 * _MIB
_PEAK_BUDGET = 12 * _MIB
_BOMB_MIB = 64
_PNG = b"\x89PNG\r\n\x1a\n" + b"0" * 100


def _double_gzip_bomb() -> bytes:
    inner = io.BytesIO()
    with gzip.GzipFile(fileobj=inner, mode="wb", compresslevel=9) as fh:
        for _ in range(_BOMB_MIB):
            fh.write(b"\0" * _MIB)
    return gzip.compress(inner.getvalue(), 9)


def _single_gzip_bomb() -> bytes:
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", compresslevel=9) as fh:
        for _ in range(_BOMB_MIB):
            fh.write(b"\0" * _MIB)
    return buf.getvalue()


class _Handler(BaseHTTPRequestHandler):
    bomb = b""
    single_bomb = b""
    seen: list[tuple[str, str]] = []

    def log_message(self, *_args):
        pass

    def _head(self, status: int, **headers: str) -> None:
        self.send_response(status)
        for key, value in headers.items():
            self.send_header(key.replace("_", "-"), value)
        self.end_headers()

    def do_GET(self):  # noqa: N802
        self.seen.append((self.path, self.headers.get("accept-encoding") or ""))
        try:
            self._route()
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _route(self) -> None:
        path = self.path
        if path == "/ok.png":
            self._head(200, Content_Type="image/png", Content_Length=str(len(_PNG)))
            self.wfile.write(_PNG)
        elif path in ("/bomb.png", "/redirect-bomb.png"):
            headers = {"Content_Encoding": "gzip, gzip", "Content_Length": str(len(self.bomb))}
            if path == "/redirect-bomb.png":
                self._head(302, Location="/ok.png", **headers)
            else:
                self._head(200, Content_Type="image/png", **headers)
            self.wfile.write(self.bomb)
        elif path == "/redirect-huge.png":
            self._head(302, Location="/ok.png", Content_Length=str(_BOMB_MIB * _MIB))
            chunk = b"\0" * 65536
            for _ in range(_BOMB_MIB * 16):
                self.wfile.write(chunk)
        elif path == "/gzipped.png":
            body = gzip.compress(_PNG)
            self._head(200, Content_Type="image/png", Content_Encoding="gzip", Content_Length=str(len(body)))
            self.wfile.write(body)
        elif path == "/single-bomb.png":
            self._head(
                200, Content_Type="image/png", Content_Encoding="gzip", Content_Length=str(len(self.single_bomb))
            )
            self.wfile.write(self.single_bomb)
        elif path == "/truncated-gzip.png":
            body = gzip.compress(_PNG)[:-4]
            self._head(200, Content_Type="image/png", Content_Encoding="gzip", Content_Length=str(len(body)))
            self.wfile.write(body)
        elif path == "/redirect-no-ct":
            self._head(302, Location="/final-pic.jpg", Content_Length="0")
        elif path == "/final-pic.jpg":
            self._head(200, Content_Length=str(len(_PNG)))
            self.wfile.write(_PNG)
        elif path == "/to-metadata.png":
            self._head(302, Location="/hop2.png", Content_Length="0")
        elif path == "/hop2.png":
            self._head(302, Location="http://169.254.169.254/latest/meta-data/", Content_Length="0")
        elif path == "/loop.png":
            self._head(302, Location="/loop.png", Content_Length="0")
        elif path == "/slow.png":
            self._head(200, Content_Type="image/png")
            for _ in range(40):
                self.wfile.write(b"x")
                self.wfile.flush()
                time.sleep(0.1)


class RemoteDownloadLimitTest(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        _Handler.bomb = _double_gzip_bomb()
        _Handler.single_bomb = _single_gzip_bomb()
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        cls.server.daemon_threads = True
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.base = f"http://127.0.0.1:{cls.server.server_address[1]}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        _Handler.seen = []
        env = patch.dict(os.environ)
        env.start()
        self.addCleanup(env.stop)
        for key in [k for k in os.environ if k.lower().endswith("_proxy")]:
            os.environ.pop(key)
        allow = patch("utils.url_safety._global_allow_private_urls", return_value=True)
        allow.start()
        self.addCleanup(allow.stop)

    async def _download_traced(self, path: str):
        tracemalloc.start()
        try:
            try:
                result = await media.download_remote_bytes(self.base + path, max_bytes=_CAP)
            except Exception as exc:
                result = exc
            return result, tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()

    async def test_double_gzip_body_is_refused_without_decompressing(self):
        result, peak = await self._download_traced("/bomb.png")
        self.assertIsInstance(result, ValueError)
        self.assertLess(peak, _PEAK_BUDGET)

    async def test_gzip_bomb_in_redirect_body_is_never_read(self):
        result, peak = await self._download_traced("/redirect-bomb.png")
        self.assertEqual(result, (_PNG, "image/png"))
        self.assertLess(peak, _PEAK_BUDGET)

    async def test_oversized_uncompressed_redirect_body_is_never_read(self):
        result, peak = await self._download_traced("/redirect-huge.png")
        self.assertEqual(result, (_PNG, "image/png"))
        self.assertLess(peak, _PEAK_BUDGET)

    async def test_identity_is_requested_and_valid_gzip_is_decompressed_within_cap(self):
        result = await media.download_remote_bytes(self.base + "/gzipped.png", max_bytes=_CAP)
        self.assertEqual(result, (_PNG, "image/png"))
        self.assertEqual(_Handler.seen, [("/gzipped.png", "identity")])

    async def test_single_gzip_bomb_is_stopped_within_memory_budget(self):
        result, peak = await self._download_traced("/single-bomb.png")
        self.assertIsInstance(result, ValueError)
        self.assertLess(peak, _PEAK_BUDGET)

    async def test_truncated_gzip_body_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "Truncated|Invalid"):
            await media.download_remote_bytes(self.base + "/truncated-gzip.png", max_bytes=_CAP)

    async def test_mime_guess_uses_final_redirect_url(self):
        data, content_type = await media.download_remote_bytes(self.base + "/redirect-no-ct", max_bytes=_CAP)
        self.assertEqual(data, _PNG)
        self.assertEqual(content_type, "image/jpeg")

    async def test_every_redirect_hop_passes_the_ssrf_guard(self):
        import utils.url_safety as url_safety

        checked: list[str] = []
        real = url_safety.is_safe_url

        def spy(url):
            checked.append(url)
            return real(url)

        with patch("utils.url_safety.is_safe_url", spy):
            with self.assertRaisesRegex(ValueError, "Blocked redirect"):
                await media.download_remote_bytes(self.base + "/to-metadata.png", max_bytes=_CAP)
        self.assertEqual(
            checked, [self.base + "/hop2.png", "http://169.254.169.254/latest/meta-data/"]
        )
        self.assertEqual([p for p, _ in _Handler.seen], ["/to-metadata.png", "/hop2.png"])

    async def test_redirect_loop_is_bounded(self):
        with self.assertRaisesRegex(ValueError, "redirected too many times"):
            await media.download_remote_bytes(self.base + "/loop.png", max_bytes=_CAP)
        self.assertEqual(len(_Handler.seen), 11)

    async def test_whole_download_has_one_deadline(self):
        with patch.object(media, "_REMOTE_DOWNLOAD_TIMEOUT_S", 0.5, create=True):
            started = time.monotonic()
            with self.assertRaises(TimeoutError):
                await media.download_remote_bytes(self.base + "/slow.png", max_bytes=_CAP)
        self.assertLess(time.monotonic() - started, 2.5)


if __name__ == "__main__":
    unittest.main()
