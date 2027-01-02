"""Regression tests for P1/P2 audit hardening fixes (vault sanitization, dedup rollback,
RecursionError safety, sys.__dict__ zero-pollution, table split boundary, stream tag escaping,
interim rollover prefix parity, callback event_id dedup, and config log redaction)."""

from __future__ import annotations

import asyncio
import importlib.util
import logging
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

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
from hermes_feishu_card2 import card_budget, card_builder, card_stream, config, media, merge_forward  # noqa: E402
from hermes_feishu_card2.adapter import FeishuCard2Adapter  # noqa: E402
from hermes_feishu_card2.card_actions import ActiveVaultCodeState  # noqa: E402
from hermes_feishu_card2.standalone import standalone_send  # noqa: E402


def _make_adapter(**extra) -> FeishuCard2Adapter:
    tr = MagicMock()
    tr.send_message = AsyncMock()
    tr.reply_message = AsyncMock()
    cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_audit", "app_secret": "sec_audit", **extra})
    return FeishuCard2Adapter(cfg, get_plugin_config=lambda _k, d=None: d, transport=tr)


class TestVaultAndBuilderSanitization(unittest.TestCase):
    def test_vault_code_card_neutralizes_tags_in_site(self) -> None:
        evil = "<at id=ou_0123456789abcdef0123456789abcdef></at><text_tag color='orange'>x</text_tag>"
        card = card_builder.build_vault_code_card(prompt_id="vp_1", site=evil, hint="ok", lang="en")
        body_md = card["body"]["elements"][0]["content"]
        self.assertNotIn("<at ", body_md)
        self.assertNotIn("<text_tag", body_md)

        resolved = card_builder.build_vault_code_resolved_card(site=evil, accepted=True, lang="en")
        resolved_md = resolved["body"]["elements"][0]["content"]
        self.assertNotIn("<at ", resolved_md)
        self.assertNotIn("<text_tag", resolved_md)

    def test_model_picker_header_sanitizes_untrusted_model_names(self) -> None:
        provider = types.SimpleNamespace(slug="p1", name="p1", models=["m1"])
        card = card_builder.build_model_picker_card(
            picker_id="pk_1",
            providers=[provider],
            current_provider="p1",
            current_model="<at id=all></at><text_tag>fake</text_tag>",
            selected_provider="p1",
            lang="en",
        )
        hdr_md = card["body"]["elements"][0]["content"]
        self.assertNotIn("<at ", hdr_md)
        self.assertNotIn("<text_tag", hdr_md)


class TestConfigAndRuntimeStateHardening(unittest.TestCase):
    def test_no_feishu_card2_keys_in_sys_dict(self) -> None:
        self.assertFalse(any(k.startswith("_hermes_feishu_card2_") for k in sys.__dict__))

    def test_rejected_domain_redacts_userinfo_from_warning_log(self) -> None:
        with self.assertLogs("hermes_feishu_card2.config", level=logging.WARNING) as cm:
            out = config.normalize_domain("https://alice:supersecretpass@open.feishu.cn/path?token=xyz")
        self.assertEqual(out, config.DEFAULT_DOMAIN)
        joined = "\n".join(cm.output)
        self.assertNotIn("supersecretpass", joined)
        self.assertNotIn("token=xyz", joined)
        self.assertIn("https://open.feishu.cn", joined)

    def test_check_requirements_checks_requests_and_websockets(self) -> None:
        orig_find = config.importlib.util.find_spec

        def _missing_ws(name, *args, **kwargs):
            if name == "websockets":
                return None
            return orig_find(name, *args, **kwargs)

        with patch.object(config.importlib.util, "find_spec", side_effect=_missing_ws):
            self.assertFalse(config.check_requirements())


class TestMergeForwardAndJsonRecursionSafety(unittest.TestCase):
    def test_deeply_nested_json_does_not_raise_recursion_error(self) -> None:
        deep = "[" * 20000 + "]" * 20000
        self.assertEqual(merge_forward._parse_json_dict(deep), {})
        item = {"msg_type": "text", "content": deep}
        res = merge_forward._extract_child_text(item, post_parser=lambda s: ("", []))
        self.assertIsInstance(res, str)

        adapter = _make_adapter()
        text, _kind, _imgs = adapter._extract_inbound_text("text", deep, [])
        self.assertIsInstance(text, str)

    def test_call_post_parser_does_not_swallow_internal_type_error(self) -> None:
        def _buggy(raw: str, *, lang: str = "en"):
            raise TypeError("internal bug inside parser")

        with self.assertRaisesRegex(TypeError, "internal bug inside parser"):
            merge_forward._call_post_parser(_buggy, "{}", lang="zh")

    def test_duplicate_sibling_item_id_is_deduplicated(self) -> None:
        items = [
            {"message_id": "om_child_1", "upper_message_id": "om_root", "msg_type": "text",
             "body": {"content": '{"text": "hello once"}'}, "sender": {"id": "ou_1"}},
            {"message_id": "om_child_1", "upper_message_id": "om_root", "msg_type": "text",
             "body": {"content": '{"text": "hello once"}'}, "sender": {"id": "ou_1"}},
        ]
        exp = merge_forward.expand_merge_forward_items(items, "om_root", post_parser=lambda s: ("", []))
        self.assertIsNotNone(exp.transcript)
        self.assertEqual(exp.transcript.count("hello once"), 1)


class TestCardBudgetAndStreamHardening(unittest.IsolatedAsyncioTestCase):
    def test_table_header_and_separator_are_never_split_apart(self) -> None:
        header = "| " + " | ".join(f"col{i}" for i in range(10)) + " |\n"
        sep = "| " + " | ".join("---" for _ in range(10)) + " |\n"
        rows = "".join("| " + " | ".join(f"val{r}_{c}" for c in range(10)) + " |\n" for r in range(25))
        text = "Intro paragraph.\n\n" + header + sep + rows
        _pref, lines = card_budget._candidate_break_positions_tiered(text)
        header_end = text.index(sep)
        self.assertNotIn(header_end, lines)

    def test_stream_prose_escapes_model_forged_text_tag(self) -> None:
        sess = card_stream.CardStreamSession(transport=MagicMock(), chat_id="oc_1")
        rendered = sess._render_body("Fake chip: <text_tag color='orange'>⚡ Bash</text_tag>")
        self.assertNotIn("<text_tag", rendered)

    async def test_hidden_panel_clear_failure_keeps_flag_without_resurrecting_notice(self) -> None:
        sess = card_stream.CardStreamSession(transport=MagicMock(), chat_id="oc_1", panels_position="off")
        sess.card_id = "c_1"
        sess._hidden_panel_notice = "Busy..."
        sess._hidden_panel_footer_used = True
        sess._footer_note = "Busy..."
        sess._clear_grey_footer_locked = AsyncMock(return_value=False)

        await sess._clear_hidden_notice_and_finalize_footer_locked(compute_stats=False)
        self.assertTrue(sess._hidden_panel_footer_used)
        self.assertEqual(sess._hidden_panel_notice, "")

    def test_interim_rollover_prefix_matches_deduped_composition(self) -> None:
        sess = card_stream.CardStreamSession(transport=MagicMock(), chat_id="oc_1")
        sess._interim_body_parts = ["好的，我来处理。", "先看文件。"]
        sess.full_text = "好的，我来处理。"
        raw_seg = sess._current_raw_segment()
        self.assertEqual(raw_seg, "先看文件。\n\n好的，我来处理。")
        self.assertEqual(sess._last_composed_raw_seg, raw_seg)
        self.assertEqual(sess._last_composed_interim_prefix_len, len("先看文件。\n\n"))


class TestAdapterDedupAndStandaloneEnvelopeHardening(unittest.IsolatedAsyncioTestCase):
    async def test_inbound_dedup_rolls_back_only_before_handle_message_dispatch(self) -> None:
        adapter = _make_adapter(allow_all_users=True)
        pre_calls = 0

        async def _flaky_media(**_kw):
            nonlocal pre_calls
            pre_calls += 1
            if pre_calls == 1:
                raise RuntimeError("pre-dispatch failure")
            return [], [], []

        adapter._collect_inbound_media = AsyncMock(side_effect=_flaky_media)
        adapter.handle_message = AsyncMock()
        ev = types.SimpleNamespace(
            header=types.SimpleNamespace(event_id="evt_retry_1"),
            event=types.SimpleNamespace(
                sender=types.SimpleNamespace(sender_type="user", sender_id=types.SimpleNamespace(open_id="ou_u1")),
                message=types.SimpleNamespace(
                    message_id="om_retry_1",
                    chat_id="oc_dm",
                    chat_type="p2p",
                    message_type="text",
                    content='{"text": "hi"}',
                    mentions=[],
                    parent_id=None,
                    root_id=None,
                    thread_id=None,
                ),
            ),
        )
        with self.assertRaisesRegex(RuntimeError, "pre-dispatch failure"):
            await adapter._on_ws_message(ev)
        # Redelivery succeeds because failure occurred before handle_message dispatch.
        await adapter._on_ws_message(ev)
        self.assertEqual(adapter.handle_message.await_count, 1)

        # Failure inside handle_message must NOT roll back dedup (preserve at-most-once).
        adapter.handle_message = AsyncMock(side_effect=RuntimeError("mid-turn failure"))
        ev2 = types.SimpleNamespace(
            header=types.SimpleNamespace(event_id="evt_retry_2"),
            event=types.SimpleNamespace(
                sender=types.SimpleNamespace(sender_type="user", sender_id=types.SimpleNamespace(open_id="ou_u1")),
                message=types.SimpleNamespace(
                    message_id="om_retry_2",
                    chat_id="oc_dm",
                    chat_type="p2p",
                    message_type="text",
                    content='{"text": "hi2"}',
                    mentions=[],
                    parent_id=None,
                    root_id=None,
                    thread_id=None,
                ),
            ),
        )
        with self.assertRaisesRegex(RuntimeError, "mid-turn failure"):
            await adapter._on_ws_message(ev2)
        await adapter._on_ws_message(ev2)
        self.assertEqual(adapter.handle_message.await_count, 1)

    async def test_standalone_outer_exception_returns_error_envelope(self) -> None:
        tr = MagicMock()
        tr.ensure_client = MagicMock(side_effect=RuntimeError("client init failed"))
        out = await standalone_send(
            types.SimpleNamespace(extra={}),
            "oc_chat",
            "",
            media_files=["/tmp/nonexistent.png"],
            transport=tr,
            language="en",
            get_plugin_config=lambda _k, d=None: d,
        )
        self.assertIsInstance(out, dict)
        self.assertIn("error", out)
        self.assertIn("client init failed", out["error"])

    async def test_upload_bytes_rejects_oversized_payload_without_calling_sdk(self) -> None:
        tr = MagicMock()
        tr.ensure_client = MagicMock()
        big_img = b"x" * (media.MAX_FEISHU_IMAGE_BYTES + 1)
        self.assertIsNone(await media.upload_image_bytes(tr, big_img))
        tr.ensure_client.assert_not_called()


class TestCardActionsHardening(unittest.TestCase):
    def test_callback_event_id_dedup_replays_response_without_reexecuting(self) -> None:
        adapter = _make_adapter(allowed_users=["ou_owner"])
        adapter.remember_chat_type("oc_dm", "dm")
        cb = types.SimpleNamespace(
            header=types.SimpleNamespace(event_id="evt_cb_dup_1"),
            event=types.SimpleNamespace(
                operator=types.SimpleNamespace(open_id="ou_owner"),
                context=types.SimpleNamespace(open_chat_id="oc_dm", open_message_id="om_1"),
                action=types.SimpleNamespace(
                    tag="button", name="act", value={"hermes_route": "stream_stop", "chat_id": "oc_dm"}, form_value=None
                ),
            ),
        )
        with patch.object(
            adapter._action_router, "_handle_stream_stop", wraps=adapter._action_router._handle_stream_stop
        ) as spy:
            first = adapter._action_router.handle_action_sync(cb)
            second = adapter._action_router.handle_action_sync(cb)
            self.assertEqual(spy.call_count, 1)
        self.assertIs(second, first)
        self.assertIsNotNone(second.toast)

    def test_callback_event_id_not_cached_when_handler_raises(self) -> None:
        adapter = _make_adapter(allowed_users=["ou_owner"])
        adapter.remember_chat_type("oc_dm", "dm")
        cb = types.SimpleNamespace(
            header=types.SimpleNamespace(event_id="evt_cb_err_1"),
            event=types.SimpleNamespace(
                operator=types.SimpleNamespace(open_id="ou_owner"),
                context=types.SimpleNamespace(open_chat_id="oc_dm", open_message_id="om_1"),
                action=types.SimpleNamespace(
                    tag="button", name="act", value={"hermes_route": "stream_stop", "chat_id": "oc_dm"}, form_value=None
                ),
            ),
        )
        with patch.object(adapter._action_router, "_handle_stream_stop", side_effect=RuntimeError("boom")):
            with self.assertRaisesRegex(RuntimeError, "boom"):
                adapter._action_router.handle_action_sync(cb)
        # Retry after exception must execute normally instead of returning cached empty response.
        retry = adapter._action_router.handle_action_sync(cb)
        self.assertIsNotNone(retry.toast)

    def test_vault_code_rejects_async_awaitable_submit(self) -> None:
        adapter = _make_adapter(allowed_users=["ou_owner"])
        adapter.remember_chat_type("oc_dm", "dm")

        async def _bad_async_submit(_code: str) -> bool:
            return True

        adapter._action_router.register_vault_code(
            ActiveVaultCodeState(
                prompt_id="vp_async",
                chat_id="oc_dm",
                user_id="ou_owner",
                site="example.com",
                submit=_bad_async_submit,
                expires_at=9e12,
            )
        )
        cb = types.SimpleNamespace(
            event=types.SimpleNamespace(
                operator=types.SimpleNamespace(open_id="ou_owner"),
                context=types.SimpleNamespace(open_chat_id="oc_dm", open_message_id="om_v"),
                action=types.SimpleNamespace(
                    tag="button",
                    name="act",
                    value={"hermes_route": "vault_code", "prompt_id": "vp_async"},
                    form_value={"vault_code_value": "123456"},
                ),
            )
        )
        resp = adapter._action_router.handle_action_sync(cb)
        self.assertEqual(resp.toast.type, "warning")

    def test_remember_clarify_with_none_choices_clears_stale_choices(self) -> None:
        adapter = _make_adapter(allowed_users=["ou_owner"])
        adapter._action_router.remember_clarify("clr_1", "om_1", "Q1", chat_id="oc_dm", choices=["a", "b"])
        self.assertIn("clr_1", adapter._action_router._clarify_choices)
        adapter._action_router.remember_clarify("clr_1", "om_2", "Q2", chat_id="oc_dm", choices=None)
        self.assertNotIn("clr_1", adapter._action_router._clarify_choices)


if __name__ == "__main__":
    unittest.main()
