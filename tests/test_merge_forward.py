"""Unit tests for inbound Feishu ``merge_forward`` REST expansion and fallbacks."""

from __future__ import annotations

import importlib.util
import json
import re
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
from gateway.platforms.event import MessageType  # noqa: E402
from hermes_feishu_card2.adapter import FeishuCard2Adapter, parse_inbound_post_content  # noqa: E402
from hermes_feishu_card2.merge_forward import (  # noqa: E402
    MERGE_FORWARD_FALLBACK_TEXT,
    MERGE_FORWARD_HEADER,
    MERGE_FORWARD_MAX_CHARS,
    MERGE_FORWARD_TRUNCATION_MARKER,
    MERGE_FORWARD_MAX_MEDIA,
    expand_merge_forward_items,
    fetch_merge_forward_text,
    format_merge_forward_items,
)
from hermes_feishu_card2.transport import FeishuApiResult, FeishuTransport, normalize_base_response  # noqa: E402

CJK_RE = re.compile(r"[\u4e00-\u9fff]")


def _make_adapter(transport: object) -> FeishuCard2Adapter:
    cfg = PlatformConfig(
        enabled=True,
        extra={
            "app_id": "cli_mf_test",
            "app_secret": "sec_mf_test",
            "allowed_users": ["ou_sender_1"],
            "group_allowed_chats": ["oc_group_1"],
        },
    )
    adapter = FeishuCard2Adapter(cfg, get_plugin_config=lambda _k, d=None: d, transport=transport)
    adapter._bot_open_id = "ou_bot_self"
    adapter.handle_message = AsyncMock()
    return adapter


def _make_ws_event(
    *,
    message_id: str = "om_mf_root",
    msg_type: str = "merge_forward",
    content: str = '{"title":"Shell Placeholder","content":"ignored_shell"}',
    chat_type: str = "p2p",
    chat_id: str = "oc_dm_1",
    mentions: list[object] | None = None,
) -> types.SimpleNamespace:
    return types.SimpleNamespace(
        event=types.SimpleNamespace(
            sender=types.SimpleNamespace(
                sender_type="user",
                sender_id=types.SimpleNamespace(open_id="ou_sender_1"),
            ),
            message=types.SimpleNamespace(
                message_id=message_id,
                chat_id=chat_id,
                chat_type=chat_type,
                message_type=msg_type,
                content=content,
                mentions=mentions or [],
                root_id=None,
                parent_id=None,
            ),
        )
    )


class TestMergeForward(unittest.IsolatedAsyncioTestCase):
    def test_extract_inbound_text_merge_forward_explicit_fallback_and_no_cjk(self) -> None:
        adapter = _make_adapter(transport=None)
        shell = '{"title":"Group Chat History","content":"raw_placeholder"}'
        text, kind, imgs = adapter._extract_inbound_text("merge_forward", shell, [])
        self.assertEqual(text, MERGE_FORWARD_FALLBACK_TEXT)
        self.assertEqual(kind, MessageType.TEXT)
        self.assertEqual(imgs, [])
        self.assertNotIn("Group Chat History", text)
        self.assertNotIn("raw_placeholder", text)
        self.assertIsNone(CJK_RE.search(text))
        self.assertIsNone(CJK_RE.search(MERGE_FORWARD_TRUNCATION_MARKER))
        self.assertEqual(MERGE_FORWARD_MAX_CHARS, 12_000)

    def test_extract_inbound_text_mention_order_replaces_user_10_before_user_1(self) -> None:
        adapter = _make_adapter(transport=None)
        mentions = [
            types.SimpleNamespace(key="@_user_1", name="Bot", id=types.SimpleNamespace(open_id="ou_bot_self")),
            types.SimpleNamespace(key="@_user_10", name="Bot10", id=types.SimpleNamespace(open_id="ou_bot_self")),
        ]
        text, kind, _ = adapter._extract_inbound_text(
            "text",
            json.dumps({"text": "@_user_10 check @_user_1 please"}),
            mentions,
        )
        self.assertEqual(kind, MessageType.TEXT)
        self.assertEqual(text, "check  please")
        self.assertNotIn("0", text)

    async def test_ws_message_merge_forward_expands_rich_child_types(self) -> None:
        items = [
            {
                "message_id": "om_mf_root",
                "msg_type": "merge_forward",
                "body": {"content": "Merged and Forwarded Message"},
            },
            {
                "message_id": "om_child_1",
                "upper_message_id": "om_mf_root",
                "create_time": "100",
                "msg_type": "text",
                "sender": {"name": "Alice", "id": "ou_alice"},
                "mentions": [
                    {"key": "@_user_1", "name": "Bob"},
                    {"key": "@_user_10", "name": "Charlie"},
                ],
                "body": {"content": json.dumps({"text": "Ping @_user_10 and @_user_1"})},
            },
            {
                "message_id": "om_child_2",
                "upper_message_id": "om_mf_root",
                "create_time": "200",
                "msg_type": "post",
                "sender": {"id": "ou_bob_only"},
                "body": {
                    "content": json.dumps(
                        {
                            "zh_cn": {
                                "title": "Release Plan",
                                "content": [
                                    [{"tag": "text", "text": "See diagram"}],
                                    [{"tag": "img", "image_key": "img_1"}],
                                ],
                            }
                        }
                    )
                },
            },
            {
                "message_id": "om_child_3",
                "upper_message_id": "om_mf_root",
                "create_time": "300",
                "msg_type": "image",
                "sender": {"sender_id": {"open_id": "ou_nested_sid"}},
                "body": {"content": json.dumps({"image_key": "img_child"})},
            },
            {
                "message_id": "om_child_4",
                "upper_message_id": "om_mf_root",
                "create_time": "400",
                "msg_type": "file",
                "sender": {"name": "Carol"},
                "body": {"content": json.dumps({"file_key": "f_1", "file_name": "report.pdf"})},
            },
            {
                "message_id": "om_child_5",
                "upper_message_id": "om_mf_root",
                "create_time": "500",
                "msg_type": "audio",
                "sender": {"name": "Dave"},
                "body": {"content": json.dumps({"file_key": "a_1"})},
            },
            {
                "message_id": "om_child_6",
                "upper_message_id": "om_mf_root",
                "create_time": "600",
                "msg_type": "media",
                "sender": {"name": "Eve"},
                "body": {"content": json.dumps({"file_key": "m_1", "file_name": "demo.mp4"})},
            },
            {
                "message_id": "om_child_7",
                "upper_message_id": "om_mf_root",
                "create_time": "700",
                "msg_type": "interactive",
                "sender": {"name": "MonitorBot"},
                "body": {
                    "content": json.dumps(
                        {
                            "title": "Build Alert",
                            "elements": [[{"tag": "text", "text": "Pipeline green"}, {"tag": "a", "text": "logs", "href": "https://example.com"}]],
                        }
                    )
                },
            },
            {
                "message_id": "om_child_8",
                "upper_message_id": "om_mf_root",
                "create_time": "800",
                "msg_type": "interactive",
                "sender": {"name": "Card2Bot"},
                "body": {
                    "content": json.dumps(
                        {
                            "schema": "2.0",
                            "header": {"title": {"tag": "plain_text", "content": "Deploy Summary"}},
                            "body": {
                                "elements": [
                                    {"tag": "markdown", "content": "Step 1 done"},
                                    {
                                        "tag": "collapsible_panel",
                                        "header": {"title": {"tag": "plain_text", "content": "Details"}},
                                        "elements": [
                                            {
                                                "tag": "column_set",
                                                "columns": [
                                                    {
                                                        "tag": "column",
                                                        "elements": [
                                                            {"tag": "div", "text": {"tag": "lark_md", "content": "Col A"}}
                                                        ],
                                                    }
                                                ],
                                            }
                                        ],
                                    },
                                ]
                            },
                        }
                    )
                },
            },
            {
                "message_id": "om_child_9",
                "upper_message_id": "om_mf_root",
                "create_time": "900",
                "msg_type": "share_chat",
                "sender": {"name": "Frank"},
                "body": {"content": json.dumps({"chat_name": "Ops Room", "chat_id": "oc_ops"})},
            },
            {
                "message_id": "om_child_10",
                "upper_message_id": "om_mf_root",
                "create_time": "1000",
                "deleted": True,
                "msg_type": "text",
                "sender": {"name": "Grace"},
                "body": {"content": json.dumps({"text": "secret"})},
            },
        ]

        tr = MagicMock()
        tr.get_message = AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={"items": items}))
        adapter = _make_adapter(tr)

        ws_ev = _make_ws_event(
            message_id="om_mf_root",
            content='{"title":"DO_NOT_LEAK_SHELL","content":"SHELL_RESIDUE"}',
        )
        async def fake_cache(_tr, *, message_id, file_key, msg_type, file_name=None):
            mime = {"image": "image/jpeg", "file": "application/pdf", "audio": "audio/ogg", "media": "video/mp4"}[msg_type]
            return f"/tmp/{file_key}", mime

        with patch("hermes_feishu_card2.adapter.cache_inbound_resource", side_effect=fake_cache) as cache_mock:
            await adapter._on_ws_message(ws_ev)

        self.assertEqual(
            [(c.kwargs["file_key"], c.kwargs["message_id"]) for c in cache_mock.await_args_list],
            [("img_1", "om_mf_root"), ("img_child", "om_mf_root"), ("f_1", "om_mf_root"),
             ("a_1", "om_mf_root"), ("m_1", "om_mf_root")],
        )
        tr.get_message.assert_awaited_once_with("om_mf_root")
        adapter.handle_message.assert_awaited_once()
        evt = adapter.handle_message.await_args.args[0]
        self.assertEqual(evt.message_type, MessageType.TEXT)
        self.assertNotIn("DO_NOT_LEAK_SHELL", evt.text)
        self.assertNotIn("SHELL_RESIDUE", evt.text)
        self.assertTrue(evt.text.startswith(MERGE_FORWARD_HEADER))
        self.assertIn("[Alice] Ping @Charlie and @Bob", evt.text)
        self.assertIn("[ou_bob_only] **Release Plan**\nSee diagram [image]", evt.text)
        self.assertIn("[ou_nested_sid] [image]", evt.text)
        self.assertIn("[Carol] [file: report.pdf]", evt.text)
        self.assertIn("[Dave] [audio]", evt.text)
        self.assertIn("[Eve] [video: demo.mp4]", evt.text)
        self.assertIn("[MonitorBot] Build Alert\nPipeline green[logs](https://example.com)", evt.text)
        self.assertIn("[Card2Bot] Deploy Summary\nStep 1 done\nDetails\nCol A", evt.text)
        self.assertIn("[Frank] [shared chat: Ops Room]", evt.text)
        self.assertIn("[Grace] [deleted message]", evt.text)
        self.assertNotIn("secret", evt.text)
        self.assertEqual([evt.media_filenames[2], evt.media_filenames[4]], ["report.pdf", "demo.mp4"])
        self.assertEqual(len(evt.media_urls), 5)

    async def test_transport_without_get_message_falls_back_to_request_json(self) -> None:
        tr = types.SimpleNamespace(
            request_json=AsyncMock(
                return_value=FeishuApiResult(
                    ok=True,
                    code=0,
                    data={
                        "items": [
                            {
                                "message_id": "om_c1",
                                "upper_message_id": "om_root_rj",
                                "msg_type": "text",
                                "sender": {"name": "Alice"},
                                "body": {"content": json.dumps({"text": "via request_json"})},
                            }
                        ]
                    },
                )
            )
        )
        out = await fetch_merge_forward_text(tr, "om_root_rj", post_parser=parse_inbound_post_content)
        tr.request_json.assert_awaited_once_with(
            "GET",
            "/open-apis/im/v1/messages/:message_id",
            paths={"message_id": "om_root_rj"},
            queries=[("card_msg_content_type", "user_card_content")],
        )
        self.assertIsNotNone(out)
        assert out is not None
        self.assertIn("[Alice] via request_json", out)

    def test_chronological_sort_by_create_time(self) -> None:
        items = [
            {
                "message_id": "om_3",
                "upper_message_id": "om_root",
                "create_time": "3000",
                "msg_type": "text",
                "sender": {"name": "C"},
                "body": {"content": json.dumps({"text": "third"})},
            },
            {
                "message_id": "om_1",
                "upper_message_id": "om_root",
                "create_time": "1000",
                "msg_type": "text",
                "sender": {"name": "A"},
                "body": {"content": json.dumps({"text": "first"})},
            },
            {
                "message_id": "om_2",
                "upper_message_id": "om_root",
                "create_time": 2000,
                "msg_type": "text",
                "sender": {"name": "B"},
                "body": {"content": json.dumps({"text": "second"})},
            },
        ]
        out = format_merge_forward_items(items, "om_root", post_parser=parse_inbound_post_content)
        self.assertEqual(
            out,
            f"{MERGE_FORWARD_HEADER}\n[A] first\n[B] second\n[C] third",
        )

    def test_nested_merge_forward_unexpanded_and_cycle_safe(self) -> None:
        items = [
            {
                "message_id": "om_nested_1",
                "upper_message_id": "om_root",
                "create_time": "100",
                "msg_type": "merge_forward",
                "sender": {"name": "Alice"},
                "body": {"content": "{}"},
            },
            {
                "message_id": "om_inner_1",
                "upper_message_id": "om_nested_1",
                "create_time": "110",
                "msg_type": "text",
                "sender": {"name": "Bob"},
                "body": {"content": json.dumps({"text": "inside nested\nline two"})},
            },
            {
                "message_id": "om_cycle",
                "upper_message_id": "om_nested_1",
                "create_time": "120",
                "msg_type": "merge_forward",
                "sender": {"name": "Loop"},
                "body": {"content": "{}"},
            },
            {
                "message_id": "om_back_to_nested",
                "upper_message_id": "om_cycle",
                "create_time": "130",
                "msg_type": "merge_forward",
                "sender": {"name": "Back"},
                "body": {"content": "{}"},
            },
            # Unexpanded nested forward (no children in items)
            {
                "message_id": "om_nested_empty",
                "upper_message_id": "om_root",
                "create_time": "200",
                "msg_type": "merge_forward",
                "sender": {"name": "Carol"},
                "body": {"content": "{}"},
            },
        ]
        # Introduce cycle om_cycle -> om_nested_1 via another entry pointing back
        items.append(
            {
                "message_id": "om_nested_1",
                "upper_message_id": "om_cycle",
                "create_time": "140",
                "msg_type": "merge_forward",
                "sender": {"name": "Revisit"},
                "body": {"content": "{}"},
            }
        )
        out = format_merge_forward_items(items, "om_root", post_parser=parse_inbound_post_content)
        self.assertIsNotNone(out)
        assert out is not None
        self.assertIn("[Alice] [Nested forwarded chat]", out)
        self.assertIn("  [Bob] inside nested\n  line two", out)
        self.assertIn("  [Loop] [Nested forwarded chat]", out)
        self.assertIn("    [Revisit] [nested forwarded chat]", out)
        self.assertIn("[Carol] [nested forwarded chat]", out)

    def test_truncation_enforces_max_chars_and_marker(self) -> None:
        items = [
            {
                "message_id": f"om_{i}",
                "upper_message_id": "om_root",
                "create_time": str(i),
                "msg_type": "text",
                "sender": {"name": f"User{i}"},
                "body": {"content": json.dumps({"text": "x" * 60})},
            }
            for i in range(10)
        ]
        limit = 140
        out = format_merge_forward_items(items, "om_root", post_parser=parse_inbound_post_content, max_chars=limit)
        self.assertIsNotNone(out)
        assert out is not None
        self.assertLessEqual(len(out), limit)
        self.assertTrue(out.endswith(MERGE_FORWARD_TRUNCATION_MARKER))

    async def test_explicit_fallback_on_rest_failures(self) -> None:
        # 1. REST ok=False
        tr_err = MagicMock()
        tr_err.get_message = AsyncMock(return_value=FeishuApiResult(ok=False, code=230002, msg="forbidden"))
        adapter = _make_adapter(tr_err)
        await adapter._on_ws_message(_make_ws_event(message_id="om_fail_1"))
        self.assertEqual(adapter.handle_message.await_args.args[0].text, MERGE_FORWARD_FALLBACK_TEXT)

        # 2. Raised exception
        tr_exc = MagicMock()
        tr_exc.get_message = AsyncMock(side_effect=RuntimeError("network down"))
        adapter2 = _make_adapter(tr_exc)
        await adapter2._on_ws_message(_make_ws_event(message_id="om_fail_2"))
        self.assertEqual(adapter2.handle_message.await_args.args[0].text, MERGE_FORWARD_FALLBACK_TEXT)

        # 3. Root-only / empty items
        tr_empty = MagicMock()
        tr_empty.get_message = AsyncMock(
            return_value=FeishuApiResult(
                ok=True,
                code=0,
                data={"items": [{"message_id": "om_fail_3", "msg_type": "merge_forward"}]},
            )
        )
        adapter3 = _make_adapter(tr_empty)
        await adapter3._on_ws_message(_make_ws_event(message_id="om_fail_3"))
        self.assertEqual(adapter3.handle_message.await_args.args[0].text, MERGE_FORWARD_FALLBACK_TEXT)

        # 4. transport=None
        adapter4 = _make_adapter(None)
        await adapter4._on_ws_message(_make_ws_event(message_id="om_fail_4"))
        self.assertEqual(adapter4.handle_message.await_args.args[0].text, MERGE_FORWARD_FALLBACK_TEXT)

    async def test_sdk_simplenamespace_items_and_transport_helpers(self) -> None:
        sdk_items = [
            types.SimpleNamespace(
                message_id="om_sdk_1",
                upper_message_id="om_sdk_root",
                msg_type="text",
                deleted=False,
                sender=types.SimpleNamespace(name="SDKUser", id="ou_sdk"),
                mentions=[],
                body=types.SimpleNamespace(content=json.dumps({"text": "hello from SDK model"})),
            )
        ]
        out = format_merge_forward_items(sdk_items, "om_sdk_root", post_parser=parse_inbound_post_content)
        self.assertEqual(out, f"{MERGE_FORWARD_HEADER}\n[SDKUser] hello from SDK model")

        fake_resp = types.SimpleNamespace(
            code=0,
            msg="ok",
            raw=types.SimpleNamespace(content=b""),
            data=types.SimpleNamespace(items=sdk_items),
            success=lambda: True,
        )
        normalized = normalize_base_response(fake_resp)
        self.assertTrue(normalized.ok)
        self.assertEqual(normalized.data.get("items"), sdk_items)

        tr = FeishuTransport("cli_test", "sec_test")
        tr.request_json = AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={"items": []}))  # type: ignore[method-assign]
        res = await tr.get_message("om_123")
        self.assertTrue(res.ok)
        tr.request_json.assert_awaited_once_with(
            "GET",
            "/open-apis/im/v1/messages/:message_id",
            paths={"message_id": "om_123"},
            queries=[("card_msg_content_type", "user_card_content")],
        )

    def test_card2_user_card_content_raw_ast_and_downgrade_stub(self) -> None:
        raw_ast_json_card = json.dumps(
            {
                "schema": "2.0",
                "body": {
                    "tag": "body",
                    "property": {
                        "elements": [
                            {
                                "tag": "markdown",
                                "property": {
                                    "elements": [
                                        {"tag": "plain_text", "property": {"content": "Hello "}},
                                        {"tag": "code_span", "property": {"content": "world"}},
                                        {"tag": "br", "property": {}},
                                        {"tag": "br", "property": {}},
                                        {"tag": "plain_text", "property": {"content": "Second line"}},
                                    ]
                                },
                            }
                        ]
                    },
                },
            },
            ensure_ascii=False,
        )
        items = [
            {
                "message_id": "om_c2_1",
                "upper_message_id": "om_card_root",
                "create_time": "100",
                "msg_type": "interactive",
                "sender": {"id": "cli_bot_1"},
                "body": {
                    "content": json.dumps(
                        {
                            "schema": "2.0",
                            "body": {
                                "elements": [
                                    {
                                        "element_id": "stream_md",
                                        "tag": "markdown",
                                        "content": "First card `hello` reply.\n\nLine two.",
                                    }
                                ]
                            },
                        }
                    )
                },
            },
            {
                "message_id": "om_c2_2",
                "upper_message_id": "om_card_root",
                "create_time": "200",
                "msg_type": "interactive",
                "sender": {"id": "cli_bot_1"},
                "body": {
                    "content": json.dumps(
                        {
                            "json_card": raw_ast_json_card,
                            "card_schema": 2,
                        }
                    )
                },
            },
            {
                "message_id": "om_c2_3_stub_zh",
                "upper_message_id": "om_card_root",
                "create_time": "300",
                "msg_type": "interactive",
                "sender": {"id": "cli_bot_2"},
                "body": {
                    "content": json.dumps(
                        {
                            "title": None,
                            "elements": [
                                [
                                    {"tag": "img", "image_key": "img_stub"},
                                    {"tag": "text", "text": "请升级至最新版本客户端，以查看内容"},
                                    {"tag": "text", "text": ""},
                                ]
                            ],
                        },
                        ensure_ascii=False,
                    )
                },
            },
            {
                "message_id": "om_c2_4_stub_en",
                "upper_message_id": "om_card_root",
                "create_time": "400",
                "msg_type": "interactive",
                "sender": {"id": "cli_bot_2"},
                "body": {
                    "content": json.dumps(
                        {
                            "title": None,
                            "elements": [
                                [
                                    {"tag": "img", "image_key": "img_stub_2"},
                                    {"tag": "text", "text": "Please upgrade to the latest version to view content"},
                                ]
                            ],
                        }
                    )
                },
            },
        ]
        out = format_merge_forward_items(items, "om_card_root", post_parser=parse_inbound_post_content)
        self.assertIsNotNone(out)
        assert out is not None
        self.assertIn("[cli_bot_1] First card `hello` reply.\n\nLine two.", out)
        self.assertIn("[cli_bot_1] Hello `world`\n\nSecond line", out)
        self.assertIn("[cli_bot_2] [interactive card (content unavailable)]", out)
        self.assertNotIn("[image]", out)
        self.assertNotIn("请升级至最新版本客户端", out)


def _child(mid, mtype, content, ct, deleted=False):
    return {
        "message_id": mid, "upper_message_id": "om_root", "create_time": str(ct),
        "msg_type": mtype, "deleted": deleted, "sender": {"name": "U"},
        "body": {"content": json.dumps(content)},
    }


class TestMergeForwardMedia(unittest.IsolatedAsyncioTestCase):
    def _items(self):
        return [
            _child("c1", "post", {"zh_cn": {"title": "", "content": [
                [{"tag": "text", "text": "hi"}, {"tag": "img", "image_key": "img_1"}],
                [{"tag": "media", "file_key": "vid_1"}]]}}, 1),
            _child("c2", "image", {"image_key": "img_1"}, 2),  # type-dup of img_1 -> deduped
            _child("c3", "file", {"file_key": "f_1", "file_name": "report.pdf"}, 3),
            _child("c4", "audio", {"file_key": "a_1"}, 4),
            _child("c5", "media", {"file_key": "m_1", "file_name": "demo.mp4"}, 5),
            _child("c6", "image", {"image_key": "img_deleted"}, 6, deleted=True),
            _child("c7", "sticker", {"file_key": "st_1"}, 7),
            _child("c8", "interactive", {"title": None, "elements": [[{"tag": "img", "image_key": "img_stub"}]]}, 8),
        ]

    def test_media_extraction_dedup_deleted_and_stickers(self) -> None:
        exp = expand_merge_forward_items(self._items(), "om_root", post_parser=parse_inbound_post_content)
        got = [(m.msg_type, m.file_key, m.file_name) for m in exp.media]
        self.assertEqual(
            got,
            [("image", "img_1", None), ("media", "vid_1", None), ("file", "f_1", "report.pdf"),
             ("audio", "a_1", None), ("media", "m_1", "demo.mp4")],
        )
        self.assertEqual(MERGE_FORWARD_MAX_MEDIA, 10)
        capped = expand_merge_forward_items(self._items(), "om_root", post_parser=parse_inbound_post_content, max_media=3)
        self.assertEqual(len(capped.media), 3)
        none = expand_merge_forward_items(self._items(), "om_root", post_parser=parse_inbound_post_content, max_media=0)
        self.assertEqual(none.media, [])

    async def test_ws_downloads_with_root_id_and_tolerates_failures(self) -> None:
        tr = MagicMock()
        tr.get_message = AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={"items": self._items()}))
        adapter = _make_adapter(tr)

        async def fake_cache(_tr, *, message_id, file_key, msg_type, file_name=None):
            if file_key == "vid_1":
                return None
            if file_key == "f_1":
                raise RuntimeError("download timeout")
            mime = {"image": "image/jpeg", "audio": "audio/ogg", "media": "video/mp4"}[msg_type]
            return f"/tmp/{file_key}", mime

        with patch("hermes_feishu_card2.adapter.cache_inbound_resource", side_effect=fake_cache) as m:
            await adapter._on_ws_message(_make_ws_event(message_id="om_root"))
        for call in m.await_args_list:
            self.assertEqual(call.kwargs["message_id"], "om_root")
        evt = adapter.handle_message.await_args.args[0]
        self.assertTrue(evt.text.startswith(MERGE_FORWARD_HEADER))
        self.assertEqual(evt.media_urls, ["/tmp/img_1", "/tmp/a_1", "/tmp/m_1"])
        self.assertEqual(evt.media_types, ["image/jpeg", "audio/ogg", "video/mp4"])

    async def test_cache_inbound_resource_routing(self) -> None:
        from hermes_feishu_card2 import media as mm

        async def dl(*a, **k):
            return dl.data

        with patch.object(mm, "download_message_resource", side_effect=dl), \
                patch.object(mm, "cache_image_from_bytes_async", AsyncMock(return_value="/c/x.jpg")) as img, \
                patch.object(mm, "cache_audio_from_bytes_async", AsyncMock(return_value="/c/a.mp3")) as aud, \
                patch.object(mm, "cache_video_from_bytes_async", AsyncMock(return_value="/c/v.mp4")) as vid, \
                patch.object(mm, "cache_document_from_bytes_async", AsyncMock(return_value="/c/d.pdf")) as doc:
            for data, ext, mime in [
                (b"\xff\xd8\xff\xe0rest", ".jpg", "image/jpeg"),
                (b"\x89PNG\r\n\x1a\nrest", ".png", "image/png"),
                (b"RIFF\x00\x00\x00\x00WEBPrest", ".webp", "image/webp"),
            ]:
                dl.data = data
                out = await mm.cache_inbound_resource(None, message_id="m", file_key="k", msg_type="image")
                self.assertEqual(img.await_args.kwargs["ext"], ext)
                self.assertEqual(out[1], mime)
            dl.data = b"x"
            self.assertEqual((await mm.cache_inbound_resource(None, message_id="m", file_key="k", msg_type="audio"))[1], "audio/mpeg")
            self.assertEqual(aud.await_count, 1)
            out = await mm.cache_inbound_resource(None, message_id="m", file_key="k", msg_type="media", file_name="demo.mp4")
            self.assertEqual(out[1], "video/mp4")
            self.assertEqual(vid.await_count, 1)
            self.assertEqual(aud.await_count, 1)
            out = await mm.cache_inbound_resource(None, message_id="m", file_key="k", msg_type="file", file_name="report.pdf")
            self.assertEqual(out[1], "application/pdf")
            self.assertEqual(doc.await_count, 1)

    def test_post_with_top_level_files_array(self) -> None:
        item = _child("c1", "post", {
            "title": "", "content": [[{"tag": "text", "text": "look"}]],
            "files": [{"file_key": "fk1", "file_name": "soul.md", "is_folder": False},
                      {"file_key": "dir", "file_name": "d", "is_folder": True}],
        }, 1)
        exp = expand_merge_forward_items([item], "om_root", post_parser=parse_inbound_post_content)
        self.assertIn("[U] look [file: soul.md]", exp.transcript)
        self.assertEqual([(m.msg_type, m.file_key, m.file_name) for m in exp.media], [("file", "fk1", "soul.md")])

    def test_describe_other_message_types(self) -> None:
        from hermes_feishu_card2.merge_forward import describe_other_message as d

        self.assertEqual(d("folder", json.dumps({"file_key": "k", "file_name": "docs"})), "[folder: docs]")
        self.assertEqual(d("hongbao", json.dumps({"text": "[红包]"})), "[red packet]")
        self.assertEqual(d("video_chat", json.dumps({"topic": "Sync", "start_time": "1608265395000"})), "[video call: Sync (2020-12-18 04:23 UTC)]")
        self.assertEqual(d("todo", json.dumps({"summary": {"title": "", "content": [[{"tag": "text", "text": "Buy milk"}]]}})), "[task: Buy milk]")
        self.assertEqual(d("vote", json.dumps({"topic": "Lunch", "options": ["A", "B"]})), "[vote: Lunch — options: A, B]")
        self.assertIn("[calendar event: Standup (", d("share_calendar_event", json.dumps({"summary": "Standup", "start_time": "1608265395000", "end_time": "1608267015000"})))
        self.assertEqual(d("future_type", json.dumps({"title": "Hello"})), "[future_type: Hello]")
        self.assertEqual(d("future_type", "{}"), "[future_type message]")

    def test_post_resources_any_layout_and_standalone_post_files(self) -> None:
        raw = json.dumps({"zh_cn": {"title": "", "content": [[{"tag": "emotion", "emoji_type": "SMILE"}, {"tag": "img", "image_key": "i1"}]],
                                    "files": [{"file_key": "f9", "file_name": "a.pdf"}]},
                          "content_v2": [[{"tag": "img", "image_key": "i1"}]]})
        from hermes_feishu_card2.merge_forward import _walk_post_resources
        self.assertEqual(sorted(_walk_post_resources(raw)), [("file", "f9", "a.pdf"), ("image", "i1", None)])
        a = _make_adapter(None)
        text, kind, imgs = a._extract_inbound_text("post", raw, [])
        self.assertIn(":SMILE:", text)
        self.assertIn("[file: a.pdf]", text)
        self.assertEqual(imgs, ["i1"])
        self.assertEqual(a._extract_inbound_text("hongbao", "{}", [])[0], "[red packet]")

    def test_standalone_audio_and_video_kinds(self) -> None:
        a = _make_adapter(None)
        self.assertEqual(a._extract_inbound_text("audio", "{}", [])[1], MessageType.VOICE)
        self.assertEqual(a._extract_inbound_text("media", "{}", [])[1], MessageType.VIDEO)


if __name__ == "__main__":
    unittest.main()
