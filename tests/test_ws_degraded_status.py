"""A dropped long connection is published as degraded, not as ``connected``.

Real adapter, transport and lark-oapi WebSocket client against a loopback fake of the Feishu endpoints.
"""
from __future__ import annotations

import asyncio
import json
import os
import socket
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[1]
if "hermes_feishu_card2" not in sys.modules:
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "hermes_feishu_card2",
        REPO_ROOT / "__init__.py",
        submodule_search_locations=[str(REPO_ROOT)],
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules["hermes_feishu_card2"] = mod
    spec.loader.exec_module(mod)

import websockets
from gateway.config import PlatformConfig

from hermes_feishu_card2.adapter import FeishuCard2Adapter


class _FakeFeishu:
    """REST + long-connection endpoints on 127.0.0.1; ``up`` toggles the long-connection service."""

    def __init__(self) -> None:
        self.up = True
        self.ws_port = 0
        self.ws_server = None
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args) -> None:
                pass

            def _reply(self, code: int, payload: dict) -> None:
                body = json.dumps(payload).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self) -> None:
                self._reply(200, {"code": 0, "bot": {"open_id": "ou_bot", "app_name": "Bot"}})

            def do_POST(self) -> None:
                self.rfile.read(int(self.headers.get("content-length") or 0))
                if "ws/endpoint" not in self.path:
                    return self._reply(200, {"code": 0, "tenant_access_token": "t", "expire": 7200})
                if not fake.up:
                    return self._reply(500, {"msg": "system busy"})
                return self._reply(200, {"code": 0, "data": {
                    "URL": f"ws://127.0.0.1:{fake.ws_port}/?device_id=d&service_id=1",
                    "ClientConfig": {"ReconnectCount": -1, "ReconnectInterval": 1,
                                     "ReconnectNonce": 0, "PingInterval": 1}}})

        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.http.serve_forever, daemon=True).start()

    async def open_ws(self) -> None:
        async def drain(conn) -> None:
            try:
                async for _ in conn:
                    pass
            except websockets.ConnectionClosed:
                pass

        self.ws_server = await websockets.serve(drain, "127.0.0.1", self.ws_port)
        self.ws_port = self.ws_server.sockets[0].getsockname()[1]
        self.up = True

    async def drop_ws(self, *, endpoint_up: bool = False) -> None:
        self.up = endpoint_up
        self.ws_server.close()
        await self.ws_server.wait_closed()


class TestWsDegradedStatus(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        home = tempfile.TemporaryDirectory()
        self.addCleanup(home.cleanup)
        env = patch.dict(os.environ, {"HERMES_HOME": home.name, "HERMES_GATEWAY_LOCK_DIR": home.name,
                                      "NO_PROXY": "127.0.0.1"})
        env.start()
        self.addCleanup(env.stop)
        # Other tests leave FEISHU_CARD2_* behind (e.g. DOMAIN=lark), which overrides ``extra``.
        for name in [n for n in os.environ if n.startswith("FEISHU")]:
            del os.environ[name]
        real_getaddrinfo = socket.getaddrinfo

        def loopback_only(host, *args, **kwargs):
            if host not in (None, "127.0.0.1", b"127.0.0.1"):
                raise OSError(f"test must stay on loopback, asked for {host!r}")
            return real_getaddrinfo(host, *args, **kwargs)

        resolver = patch("socket.getaddrinfo", loopback_only)
        resolver.start()
        self.addCleanup(resolver.stop)
        self.states: list[str] = []
        status = patch("gateway.status.publish_runtime_status",
                       lambda **kw: self.states.append(kw.get("platform_state")))
        status.start()
        self.addCleanup(status.stop)

        self.fake = _FakeFeishu()
        self.addCleanup(self.fake.http.server_close)
        self.addCleanup(self.fake.http.shutdown)
        await self.fake.open_ws()
        port = self.fake.http.server_address[1]
        cfg = PlatformConfig(enabled=True, extra={
            "app_id": f"cli_degraded_{port}", "app_secret": "s", "domain": f"http://127.0.0.1:{port}"})
        self.adapter = FeishuCard2Adapter(cfg, get_plugin_config=lambda _k, d=None: d)

    async def asyncTearDown(self) -> None:
        await self.adapter.disconnect()
        self.fake.ws_server.close()
        await self.fake.ws_server.wait_closed()

    async def _until(self, predicate) -> None:
        for _ in range(500):
            if predicate():
                return
            await asyncio.sleep(0.02)
        self.fail(f"timed out; published states={self.states}")

    def _linked(self) -> bool:
        client = getattr(self.adapter.transport, "_ws_client", None)
        return getattr(client, "_conn", None) is not None

    async def test_drop_publishes_retrying_until_the_link_is_back(self) -> None:
        self.assertTrue(await self.adapter.connect())
        await self._until(self._linked)
        self.assertEqual(self.states[-1], "connected")

        await self.fake.drop_ws()
        await self._until(lambda: self.states[-1] == "retrying")
        # The host re-reads this when it stamps a (re)connected adapter.
        self.assertTrue(self.adapter.send_path_degraded)
        self.assertTrue(self.adapter.is_connected)

        await self.fake.open_ws()
        await self._until(lambda: self.states[-1] == "connected")
        self.assertFalse(self.adapter.send_path_degraded)

    async def test_first_connection_failure_publishes_retrying(self) -> None:
        # The endpoint still answers, so the client gets the short reconnect settings.
        await self.fake.drop_ws(endpoint_up=True)
        self.assertTrue(await self.adapter.connect())
        await self._until(lambda: self.states[-1] == "retrying")
        self.assertTrue(self.adapter.send_path_degraded)

        await self.fake.open_ws()
        await self._until(lambda: self.states[-1] == "connected")
        self.assertFalse(self.adapter.send_path_degraded)


    async def test_missing_mark_degraded_on_older_host_does_not_raise(self) -> None:
        self.adapter._running = True
        with patch.object(self.adapter, "_mark_degraded", None, create=True):
            self.adapter._on_ws_connection_change(False)
        self.assertTrue(self.adapter.send_path_degraded)

    async def test_stale_disconnect_callback_does_not_degrade_fresh_connection(self) -> None:
        self.assertTrue(await self.adapter.connect())
        await self._until(self._linked)
        old_stop = self.adapter.transport._ws_stop_event
        # Simulate a stale drop queued right as stop_ws sets old_stop before a fresh connect.
        old_stop.set()
        self.adapter.transport._ws_client._report_connection(False)
        await asyncio.sleep(0.05)
        self.assertFalse(self.adapter.send_path_degraded)


if __name__ == "__main__":
    unittest.main()
