"""Phase 1 tests: manifest, lazy registration, config priority, dedup, and inbound routing."""

from __future__ import annotations

import importlib
import json
import os
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT.parent) not in sys.path:
    sys.path.insert(0, str(ROOT.parent))

# Support importing the workspace directory under its canonical package name `hermes_feishu_card2`
# as well as how Hermes loads plugin directories dynamically.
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
from gateway.platforms.event import MessageType  # noqa: E402
from hermes_feishu_card2.adapter import FeishuCard2Adapter, parse_inbound_post_content  # noqa: E402
from hermes_feishu_card2.config import (  # noqa: E402
    ENV_APP_ID,
    ENV_APP_SECRET,
    ENV_DOMAIN,
    apply_yaml_config,
    resolve_behavior_settings,
    resolve_credentials,
    validate_config,
)


def _make_fake_ws_event(
    *,
    message_id: str = "om_msg_1",
    chat_id: str = "oc_chat_1",
    chat_type: str = "p2p",
    message_type: str = "text",
    content: str = '{"text":"hello"}',
    sender_open_id: str = "ou_user_1",
    sender_type: str = "user",
    mentions: list | None = None,
    root_id: str | None = None,
    parent_id: str | None = None,
):
    sender_id = types.SimpleNamespace(open_id=sender_open_id)
    sender = types.SimpleNamespace(sender_id=sender_id, sender_type=sender_type)
    msg = types.SimpleNamespace(
        message_id=message_id,
        chat_id=chat_id,
        chat_type=chat_type,
        message_type=message_type,
        content=content,
        mentions=mentions or [],
        root_id=root_id,
        parent_id=parent_id,
    )
    return types.SimpleNamespace(event=types.SimpleNamespace(message=msg, sender=sender))


class TestManifestAndRegister(unittest.TestCase):
    def test_plugin_yaml_fields(self) -> None:
        text = (ROOT / "plugin.yaml").read_text(encoding="utf-8")
        for needle in (
            "name: feishu-card2",
            "kind: platform",
            "manifest_version: 2",
            'requires_hermes: ">=0.23.0"',
            "provides_hooks:",
            "FEISHU_CARD2_APP_ID",
            "FEISHU_CARD2_ALLOW_ALL_USERS",
            "FEISHU_CARD2_GROUP_ALLOWED_CHATS",
        ):
            self.assertIn(needle, text)

    def test_register_is_lazy_and_wires_hooks(self) -> None:
        registered_platforms = []
        registered_hooks = []

        class FakeCtx:
            def get_config(self, key, default=None):
                return default

            def register_platform(self, **kwargs):
                registered_platforms.append(kwargs)

            def register_hook(self, name, fn):
                registered_hooks.append((name, fn))

        import hermes_feishu_card2 as pkg

        pkg.register(FakeCtx())
        self.assertEqual(len(registered_platforms), 1)
        entry = registered_platforms[0]
        self.assertEqual(entry["name"], "feishu_card2")
        self.assertEqual(entry["cron_deliver_env_var"], "FEISHU_CARD2_HOME_CHANNEL")
        self.assertEqual(entry["allowed_users_env"], "FEISHU_CARD2_ALLOWED_USERS")
        self.assertEqual(entry["allow_all_env"], "FEISHU_CARD2_ALLOW_ALL_USERS")
        self.assertEqual(entry["group_allowed_chats_env"], "FEISHU_CARD2_GROUP_ALLOWED_CHATS")
        self.assertEqual(len(registered_hooks), 6)
        self.assertEqual(
            [h[0] for h in registered_hooks],
            ["pre_llm_call", "pre_tool_call", "post_tool_call", "on_stream_start", "on_stream_delta", "on_stream_end"],
        )


class TestConfigPrecedenceAndIsolation(unittest.TestCase):
    def test_scoped_env_beats_yaml_extra(self) -> None:
        cfg = PlatformConfig(
            enabled=True,
            extra={"app_id": "yaml_app", "app_secret": "yaml_sec", "domain": "feishu"},
        )
        with patch.dict(os.environ, {ENV_APP_ID: "env_app", ENV_APP_SECRET: "env_sec", ENV_DOMAIN: "lark"}):
            creds = resolve_credentials(cfg)
            self.assertEqual(creds.app_id, "env_app")
            self.assertEqual(creds.app_secret, "env_sec")
            self.assertEqual(creds.domain, "lark")
            self.assertTrue(validate_config(cfg))

    def test_behavior_settings_do_not_read_env(self) -> None:
        with patch.dict(os.environ, {"STREAMING_ENABLED": "false", "THROTTLE_MS": "999"}):
            settings = resolve_behavior_settings(lambda _k, d=None: d)
            self.assertTrue(settings.streaming_enabled)
            self.assertEqual(settings.throttle_ms, 200)

    def test_apply_yaml_config_seeds_extra(self) -> None:
        seeded = apply_yaml_config({"app_id": "cli_x", "domain": "LARK"})
        self.assertIsNotNone(seeded)
        assert seeded is not None
        self.assertEqual(seeded["app_id"], "cli_x")
        self.assertEqual(seeded["domain"], "LARK")


class TestPhase1Adapter(unittest.IsolatedAsyncioTestCase):
    def _build_adapter(self, *, get_config=None) -> FeishuCard2Adapter:
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_123", "app_secret": "sec_123"})
        transport = MagicMock()
        transport.ensure_client = MagicMock()
        transport.probe_bot_info_raw = AsyncMock(return_value={"open_id": "ou_bot_999", "app_name": "Hermes"})
        transport.start_ws = MagicMock()
        transport.stop_ws = MagicMock()
        transport.send_message = AsyncMock()
        transport.reply_message = AsyncMock()
        adapter = FeishuCard2Adapter(cfg, get_plugin_config=get_config, transport=transport)
        adapter._acquire_platform_lock = MagicMock(return_value=True)
        adapter._release_platform_lock = MagicMock()
        adapter._bot_open_id = "ou_bot_999"
        adapter.handle_message = AsyncMock()
        return adapter

    async def test_dedup_and_self_message_filtered(self) -> None:
        adapter = self._build_adapter()
        ev1 = _make_fake_ws_event(message_id="om_dup_1", content='{"text":"hi"}')
        await adapter._on_ws_message(ev1)
        await adapter._on_ws_message(ev1)
        self.assertEqual(adapter.handle_message.await_count, 1)

        self_ev = _make_fake_ws_event(message_id="om_self_1", sender_open_id="ou_bot_999", content='{"text":"echo"}')
        await adapter._on_ws_message(self_ev)
        self.assertEqual(adapter.handle_message.await_count, 1)

    async def test_group_mention_gate_and_thread_mapping(self) -> None:
        adapter = self._build_adapter()
        no_mention = _make_fake_ws_event(
            message_id="om_g_1",
            chat_id="oc_group_1",
            chat_type="group",
            content='{"text":"hello everyone"}',
            mentions=[],
        )
        await adapter._on_ws_message(no_mention)
        self.assertEqual(adapter.handle_message.await_count, 0)

        bot_mention = types.SimpleNamespace(
            key="@_user_1",
            name="Hermes",
            id=types.SimpleNamespace(open_id="ou_bot_999"),
        )
        with_mention = _make_fake_ws_event(
            message_id="om_g_2",
            chat_id="oc_group_1",
            chat_type="group",
            content='{"text":"@_user_1 summarize this"}',
            mentions=[bot_mention],
            root_id="om_root_77",
        )
        await adapter._on_ws_message(with_mention)
        self.assertEqual(adapter.handle_message.await_count, 1)
        dispatched = adapter.handle_message.await_args.args[0]
        self.assertEqual(dispatched.text, "summarize this")
        self.assertEqual(dispatched.message_type, MessageType.TEXT)
        self.assertEqual(dispatched.source.thread_id, "om_root_77")
        self.assertEqual(adapter.lookup_thread_for_reply("om_g_2"), "om_root_77")

    async def test_post_rich_text_parsing(self) -> None:
        post_json = json.dumps(
            {
                "zh_cn": {
                    "title": "Daily Status",
                    "content": [
                        [{"tag": "text", "text": "Line 1 "}, {"tag": "a", "text": "Docs", "href": "https://example.com"}],
                        [{"tag": "code_block", "language": "py", "text": "print(1)"}],
                    ],
                }
            }
        )
        text, imgs = parse_inbound_post_content(post_json)
        self.assertEqual(imgs, [])
        self.assertIn("**Daily Status**", text)
        self.assertIn("[Docs](https://example.com)", text)
        self.assertIn("```py\nprint(1)\n```", text)


if __name__ == "__main__":
    unittest.main()
