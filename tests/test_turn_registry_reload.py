"""Regression tests: turn registry and plugin config getter must survive plugin hot reload."""

from __future__ import annotations

import asyncio
import importlib
import importlib.util
import sys
import types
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

from gateway.config import Platform, PlatformConfig  # noqa: E402
from hermes_cli.plugins_loader import _evict_modules  # noqa: E402
from hermes_feishu_card2 import turn_registry as canonical_turn_registry  # noqa: E402
from hermes_feishu_card2.turn_registry import TurnContextRegistry  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _env_isolation import clear_hermes_session_env  # noqa: E402

_STATES_SLOT = "_hermes_feishu_card2_turn_registry_states"
_CONFIG_SLOT = "_hermes_feishu_card2_config_getters"


class _RecordingSession:
    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        self.thinking: list[str] = []
        self.tool_starts: list[tuple[str, object]] = []
        self.tool_ends: list[tuple[str, object, object]] = []

    async def append_thinking_delta(self, delta: str) -> None:
        self.thinking.append(delta)

    async def record_tool_start(self, tool_name: str, args: object = None) -> None:
        self.tool_starts.append((tool_name, args))

    async def record_tool_end(self, tool_name: str, *, result: object = None, error: object = None) -> None:
        self.tool_ends.append((tool_name, result, error))


class _FakePluginContext:
    def __init__(self, config: dict[str, object]) -> None:
        self._config = config

    def get_config(self, key: str, default: object = None) -> object:
        return self._config.get(key, default)

    def register_platform(self, **kwargs: object) -> None:
        pass

    def register_hook(self, name: str, fn: object) -> None:
        pass


def _purge_modules(package_name: str) -> None:
    prefix = f"{package_name}."
    for name in list(sys.modules):
        if name == package_name or name.startswith(prefix):
            sys.modules.pop(name, None)


def _ensure_parent_packages(package_name: str) -> list[str]:
    created: list[str] = []
    parent = package_name.rpartition(".")[0]
    if not parent:
        return created
    parts = parent.split(".")
    for idx in range(1, len(parts) + 1):
        name = ".".join(parts[:idx])
        if name not in sys.modules:
            module = types.ModuleType(name)
            module.__path__ = []  # type: ignore[attr-defined]
            module.__package__ = name
            sys.modules[name] = module
            created.append(name)
            if idx > 1:
                setattr(sys.modules[".".join(parts[: idx - 1])], parts[idx - 1], module)
    return created


def _load_package(package_name: str) -> types.ModuleType:
    spec = importlib.util.spec_from_file_location(
        package_name,
        ROOT / "__init__.py",
        submodule_search_locations=[str(ROOT)],
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    module.__package__ = package_name
    module.__path__ = [str(ROOT)]  # type: ignore[attr-defined]
    sys.modules[package_name] = module
    spec.loader.exec_module(module)
    return module


class TestTurnRegistryHotReload(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        # Do not inherit the live Hermes session's HERMES_SESSION_* binding when run inside a turn.
        clear_hermes_session_env(self)

    async def test_registry_state_survives_module_eviction_and_reload(self) -> None:
        package_name = "hermes_feishu_card2"
        old_turn = importlib.import_module(f"{package_name}.turn_registry")
        old_registry = old_turn.get_turn_registry()
        loop = asyncio.get_running_loop()
        session = _RecordingSession(loop)
        old_registry.register_stream(
            session,
            chat_id="oc_reload_1",
            thread_id="th_reload_1",
            reply_to="om_reload_in_1",
        )

        snapshot = {
            name: mod
            for name, mod in list(sys.modules.items())
            if name == package_name or name.startswith(f"{package_name}.")
        }
        try:
            _evict_modules(package_name)
            self.assertNotIn(package_name, sys.modules)
            self.assertNotIn(f"{package_name}.turn_registry", sys.modules)

            new_pkg = _load_package(package_name)
            self.assertIsNot(new_pkg, old_turn)
            new_turn = importlib.import_module(f"{package_name}.turn_registry")
            self.assertIsNot(new_turn, old_turn)
            new_registry = new_turn.get_turn_registry()
            self.assertIsNot(new_registry, old_registry)
            self.assertIs(new_registry._lock, old_registry._lock)
            self.assertIs(new_registry._by_route, old_registry._by_route)
            self.assertIs(new_registry._by_reply_to, old_registry._by_reply_to)
            self.assertIs(new_registry._by_session_id, old_registry._by_session_id)
            self.assertIs(new_registry._by_session_key, old_registry._by_session_key)
            self.assertIs(new_registry._created_at, old_registry._created_at)
            self.assertIs(new_registry.get_by_route("oc_reload_1", "th_reload_1"), session)

            env_map = {
                "HERMES_SESSION_PLATFORM": "feishu_card2",
                "HERMES_SESSION_CHAT_ID": "oc_reload_1",
                "HERMES_SESSION_THREAD_ID": "th_reload_1",
                "HERMES_SESSION_MESSAGE_ID": "om_reload_in_1",
                "HERMES_SESSION_ID": "sess_reload_1",
            }
            with patch.object(
                new_turn,
                "get_session_env",
                side_effect=lambda key, default="": env_map.get(key, default),
            ):
                new_turn.dispatch_lifecycle_hook(
                    "on_stream_start",
                    {"surface": "feishu_card2", "session_id": "sess_reload_1"},
                )
                new_turn.dispatch_lifecycle_hook(
                    "on_stream_delta",
                    {
                        "surface": "feishu_card2",
                        "session_id": "sess_reload_1",
                        "kind": "reasoning",
                        "delta": "reloaded thought",
                    },
                )
                new_turn.dispatch_lifecycle_hook(
                    "pre_tool_call",
                    {
                        "session_id": "sess_reload_1",
                        "tool_name": "terminal",
                        "args": {"command": "ls"},
                    },
                )
                new_turn.dispatch_lifecycle_hook(
                    "post_tool_call",
                    {
                        "session_id": "sess_reload_1",
                        "tool_name": "terminal",
                        "result": "ok",
                    },
                )
                await asyncio.sleep(0)
                await asyncio.sleep(0)

            self.assertEqual(session.thinking, ["reloaded thought"])
            self.assertEqual(session.tool_starts, [("terminal", {"command": "ls"})])
            self.assertEqual(session.tool_ends, [("terminal", "ok", None)])

            old_registry.unregister_stream(session)
            self.assertIsNone(new_registry.get_by_route("oc_reload_1", "th_reload_1"))
            self.assertIsNone(new_registry._by_reply_to.get(("oc_reload_1", "om_reload_in_1")))
            self.assertNotIn("sess_reload_1", new_registry._by_session_id)
        finally:
            old_registry.unregister_stream(session)
            _purge_modules(package_name)
            sys.modules.update(snapshot)

    async def test_different_profile_package_names_use_isolated_state_slots(self) -> None:
        pkg_a = "hermes_plugins.feishu_card2"
        pkg_b = "hermes_plugins.feishu_card2__home_other"
        prior_modules = {
            name: mod
            for name, mod in list(sys.modules.items())
            if name in {pkg_a, pkg_b}
            or name.startswith(f"{pkg_a}.")
            or name.startswith(f"{pkg_b}.")
        }
        created_parents = _ensure_parent_packages(pkg_a)
        loop = asyncio.get_running_loop()
        key_a = (pkg_a, str((ROOT / "turn_registry.py").resolve()))
        key_b = (pkg_b, str((ROOT / "turn_registry.py").resolve()))
        try:
            _purge_modules(pkg_a)
            _purge_modules(pkg_b)
            _load_package(pkg_a)
            turn_a = importlib.import_module(f"{pkg_a}.turn_registry")
            _load_package(pkg_b)
            turn_b = importlib.import_module(f"{pkg_b}.turn_registry")

            states = sys.__dict__.get(_STATES_SLOT, {})
            self.assertIn(key_a, states)
            self.assertIn(key_b, states)
            self.assertIsNot(states[key_a], states[key_b])

            reg_a = turn_a.get_turn_registry()
            reg_b = turn_b.get_turn_registry()
            self.assertIsNot(reg_a._lock, reg_b._lock)
            self.assertIsNot(reg_a._by_route, reg_b._by_route)

            sess_a = _RecordingSession(loop)
            sess_b = _RecordingSession(loop)
            reg_a.register_stream(sess_a, chat_id="oc_profile_a", reply_to="om_profile_a")
            reg_b.register_stream(sess_b, chat_id="oc_profile_b", reply_to="om_profile_b")
            reg_a.bind_session_id("sid_shared", sess_a)
            reg_b.bind_session_id("sid_shared", sess_b)

            self.assertIs(reg_a.get_by_route("oc_profile_a"), sess_a)
            self.assertIsNone(reg_a.get_by_route("oc_profile_b"))
            self.assertIs(reg_b.get_by_route("oc_profile_b"), sess_b)
            self.assertIsNone(reg_b.get_by_route("oc_profile_a"))

            turn_a.dispatch_lifecycle_hook(
                "on_stream_delta",
                {
                    "surface": "feishu_card2",
                    "session_id": "sid_shared",
                    "kind": "reasoning",
                    "delta": "only profile A",
                },
            )
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            self.assertEqual(sess_a.thinking, ["only profile A"])
            self.assertEqual(sess_b.thinking, [])
        finally:
            _purge_modules(pkg_a)
            _purge_modules(pkg_b)
            sys.modules.update(prior_modules)
            for parent in reversed(created_parents):
                sys.modules.pop(parent, None)
            for key in (key_a, key_b):
                live_states = sys.__dict__.get(_STATES_SLOT)
                if isinstance(live_states, dict):
                    live_states.pop(key, None)

    async def test_old_config_getter_sees_new_register_and_adapter_rewires(self) -> None:
        package_name = "hermes_plugins.feishu_card2_config_reload"
        prior_modules = {
            name: mod
            for name, mod in list(sys.modules.items())
            if name == package_name or name.startswith(f"{package_name}.")
        }
        created_parents = _ensure_parent_packages(package_name)
        config_key = (package_name, str((ROOT / "__init__.py").resolve()))
        state_key = (package_name, str((ROOT / "turn_registry.py").resolve()))
        try:
            _purge_modules(package_name)
            old_pkg = _load_package(package_name)
            old_adapter_mod = importlib.import_module(f"{package_name}.adapter")
            old_getter = old_pkg.get_plugin_config
            old_adapter_cls = old_adapter_mod.FeishuCard2Adapter

            old_pkg.register(_FakePluginContext({"language": "zh"}))
            self.assertEqual(old_getter("language", "fallback"), "zh")

            cfg = PlatformConfig(
                enabled=True,
                extra={"app_id": "cli_reload_cfg", "app_secret": "sec_reload_cfg"},
            )
            adapter = old_adapter_cls(cfg, get_plugin_config=old_getter)
            self.assertIs(adapter._get_plugin_config, old_getter)

            _evict_modules(package_name)
            self.assertNotIn(package_name, sys.modules)
            new_pkg = _load_package(package_name)
            self.assertIsNot(new_pkg, old_pkg)
            new_ctx = _FakePluginContext({"language": "en", "throttle_ms": 321})
            new_pkg.register(new_ctx)

            self.assertEqual(old_getter("language", "fallback"), "en")
            self.assertEqual(old_getter("throttle_ms", 0), 321)
            self.assertEqual(new_pkg.get_plugin_config("language", "fallback"), "en")

            adapter.rewire_plugin_handlers()
            self.assertIs(adapter._get_plugin_config, new_pkg.get_plugin_config)
            self.assertEqual(adapter._get_plugin_config("language", "fallback"), "en")

            custom_getter = lambda key, default=None: "custom" if key == "language" else default
            custom_adapter = old_adapter_cls(cfg, get_plugin_config=custom_getter)
            custom_adapter.rewire_plugin_handlers()
            self.assertIs(custom_adapter._get_plugin_config, custom_getter)
            self.assertEqual(custom_adapter._get_plugin_config("language", "fallback"), "custom")
        finally:
            _purge_modules(package_name)
            sys.modules.update(prior_modules)
            for parent in reversed(created_parents):
                sys.modules.pop(parent, None)
            live_config_slot = sys.__dict__.get(_CONFIG_SLOT)
            if isinstance(live_config_slot, dict):
                live_config_slot.pop(config_key, None)
            live_states = sys.__dict__.get(_STATES_SLOT)
            if isinstance(live_states, dict):
                live_states.pop(state_key, None)

    def test_lookup_for_hook_unwraps_platform_enum_surface(self) -> None:
        loop = asyncio.new_event_loop()
        try:
            reg = TurnContextRegistry()
            other = TurnContextRegistry()
            self.assertIsNot(reg._lock, other._lock)
            self.assertIsNot(reg._by_route, other._by_route)

            session = _RecordingSession(loop)
            platform = object.__new__(Platform)
            platform._value_ = "feishu_card2"
            platform._name_ = "FEISHU_CARD2"
            self.assertIsInstance(platform, Platform)
            self.assertEqual(platform.value, "feishu_card2")

            env_map = {
                "HERMES_SESSION_PLATFORM": "feishu_card2",
                "HERMES_SESSION_CHAT_ID": "oc_enum",
                "HERMES_SESSION_THREAD_ID": "th_enum",
                "HERMES_SESSION_MESSAGE_ID": "om_enum",
                "HERMES_SESSION_ID": "sid_enum",
            }
            with patch.object(
                canonical_turn_registry,
                "get_session_env",
                side_effect=lambda key, default="": env_map.get(key, default),
            ):
                reg.register_stream(session, chat_id="oc_enum", thread_id="th_enum", reply_to="om_enum")
                self.assertIs(
                    reg.lookup_for_hook({"surface": platform}, is_stream_hook=True),
                    session,
                )
                self.assertIsNone(
                    reg.lookup_for_hook({"surface": Platform.DISCORD}, is_stream_hook=True)
                )
        finally:
            loop.close()


if __name__ == "__main__":
    unittest.main()
