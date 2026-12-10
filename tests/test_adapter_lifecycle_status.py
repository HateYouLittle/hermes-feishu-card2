"""Regression tests: connect()/disconnect() must publish runtime status.

Under profile multiplexing the shared gateway status file is keyed by
``<profile>:feishu_card2``. Hermes Desktop's Agent Settings reads that record,
so the adapter has to go through ``BasePlatformAdapter._mark_connected()`` /
``_mark_disconnected()`` instead of assigning ``_running`` directly.
"""

from __future__ import annotations

import importlib.util
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock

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

from gateway.config import PlatformConfig  # noqa: E402
from hermes_feishu_card2.adapter import FeishuCard2Adapter  # noqa: E402


class _LifecycleTransport:
    def __init__(self, *, probe_error: Exception | None = None) -> None:
        self._probe_error = probe_error

    def ensure_client(self):
        return MagicMock()

    async def probe_bot_info_raw(self):
        if self._probe_error is not None:
            raise self._probe_error
        return {"open_id": "ou_bot_lifecycle", "app_name": "Lifecycle"}

    def start_ws(self, *_args, **_kwargs):
        pass

    def stop_ws(self):
        pass


def _make_adapter(transport: _LifecycleTransport) -> tuple[FeishuCard2Adapter, MagicMock]:
    cfg = PlatformConfig(
        enabled=True,
        extra={"app_id": "cli_lifecycle", "app_secret": "sec_lifecycle"},
    )
    adapter = FeishuCard2Adapter(cfg, get_plugin_config=lambda _k, d=None: d, transport=transport)
    adapter._acquire_platform_lock = MagicMock(return_value=True)
    adapter._release_platform_lock = MagicMock()
    status_spy = MagicMock()
    adapter._write_runtime_status_safe = status_spy
    return adapter, status_spy


def _states(spy: MagicMock) -> list[str]:
    return [call.kwargs.get("platform_state") for call in spy.call_args_list]


class TestAdapterLifecycleStatus(unittest.IsolatedAsyncioTestCase):
    async def test_connect_then_disconnect_publishes_both_transitions(self) -> None:
        adapter, spy = _make_adapter(_LifecycleTransport())

        self.assertTrue(await adapter.connect())
        self.assertTrue(adapter._running)
        self.assertEqual(_states(spy), ["connected"])

        await adapter.disconnect()
        self.assertFalse(adapter._running)
        self.assertEqual(_states(spy), ["connected", "disconnected"])

    async def test_failed_connect_never_publishes_connected(self) -> None:
        adapter, spy = _make_adapter(_LifecycleTransport(probe_error=RuntimeError("boom")))

        self.assertFalse(await adapter.connect())
        self.assertFalse(adapter._running)
        self.assertNotIn("connected", _states(spy))

    async def test_missing_credentials_never_publishes_connected(self) -> None:
        adapter, spy = _make_adapter(_LifecycleTransport())
        adapter.config.extra.clear()
        adapter._creds = None

        self.assertFalse(await adapter.connect())
        self.assertNotIn("connected", _states(spy))


if __name__ == "__main__":
    unittest.main()
