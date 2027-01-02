"""The WebSocket thread runs in the profile scope ``connect()`` was called under (multiplexed gateways)."""
from __future__ import annotations

import asyncio
import json
import sys
import tempfile
import threading
import types
import unittest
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

from agent.secret_scope import current_secret_scope, reset_secret_scope, set_secret_scope
from hermes_constants import get_hermes_home, reset_hermes_home_override, set_hermes_home_override

from hermes_feishu_card2 import transport as transport_mod

_MESSAGE = {
    "schema": "2.0",
    "header": {"event_id": "ev_1", "event_type": "im.message.receive_v1", "token": "", "app_id": "cli_b"},
    "event": {
        "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_x"}},
        "message": {"message_id": "om_1", "chat_id": "oc_1", "chat_type": "group", "message_type": "text",
                    "content": json.dumps({"text": "hi"})},
    },
}


def _scope_seen() -> tuple[str, str | None]:
    secrets = current_secret_scope()
    return str(get_hermes_home()), None if secrets is None else secrets.get("PROFILE_MARK")


class TestWsThreadProfileContext(unittest.IsolatedAsyncioTestCase):
    async def test_ws_thread_and_dispatched_events_keep_the_connect_scope(self) -> None:
        """Covers the first connect and a later one from another scope (the gateway's reconnect path)."""
        seen: dict[str, tuple[str, str | None]] = {}
        delivered = threading.Event()

        class _FakeWs:
            def __init__(self, handler) -> None:
                self.handler = handler

            def bind_loop(self, _loop) -> None:
                pass

            def start(self) -> None:
                seen["ws_thread"] = _scope_seen()
                self.handler.do_without_validation(json.dumps(_MESSAGE).encode())  # real lark dispatcher
                delivered.wait(5)

        tr = transport_mod.FeishuTransport("cli_b", "secret", "feishu")
        main_loop = asyncio.get_running_loop()

        async def on_message(_data) -> None:
            seen["on_message"] = _scope_seen()
            delivered.set()

        with patch.object(transport_mod, "_build_isolated_ws_client",
                          lambda _lark, **kw: _FakeWs(kw["event_handler"])):
            for mark in ("b", "c"):
                with tempfile.TemporaryDirectory() as home:
                    seen.clear()
                    delivered.clear()
                    home_token = set_hermes_home_override(home)
                    secret_token = set_secret_scope({"PROFILE_MARK": mark})
                    try:
                        tr.start_ws(main_loop, on_message)
                    finally:
                        reset_secret_scope(secret_token)
                        reset_hermes_home_override(home_token)
                    thread = tr._ws_thread
                    self.assertTrue(await asyncio.to_thread(delivered.wait, 5), seen)
                    await asyncio.to_thread(thread.join, 5)
                    self.assertEqual(seen, {"ws_thread": (home, mark), "on_message": (home, mark)})


if __name__ == "__main__":
    unittest.main()
