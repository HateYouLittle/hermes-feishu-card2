"""Unit tests covering the v0.3 architecture refactoring (Cuts 1-2) and new features (Cut 3)."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
import time
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]
if "hermes_feishu_card2" not in sys.modules:
    _spec = importlib.util.spec_from_file_location(
        "hermes_feishu_card2",
        ROOT / "__init__.py",
        submodule_search_locations=[str(ROOT)],
    )
    assert _spec is not None and _spec.loader is not None
    _mod = importlib.util.module_from_spec(_spec)
    sys.modules["hermes_feishu_card2"] = _mod
    _spec.loader.exec_module(_mod)

import hermes_feishu_card2
from hermes_feishu_card2.adapter import _OutboundIntent, _classify_outbound_intents
from hermes_feishu_card2.card_budget import (
    FENCE_LINE_RE,
    active_table_header_at,
    find_duplicate_element_ids,
    open_fence_state_at,
)
from hermes_feishu_card2.card_builder import (
    EL_FOOTER_NOTE,
    EL_MD_BODY,
    build_cron_card,
    build_streaming_card,
)
from hermes_feishu_card2.card_stream import (
    CardStreamSession,
    LivePanelState,
    SegmentView,
    _FencePrefixIndex,
    _after_open_fence_close,
)
from hermes_feishu_card2.config import resolve_behavior_settings
from hermes_feishu_card2.doctor import (
    explain_feishu_error,
    extract_missing_scopes,
    mask_app_id,
    run_feishu_doctor,
)
from hermes_feishu_card2.docx_export import (
    _is_trusted_docx_url,
    build_docx_url,
    create_feishu_docx_from_markdown,
    markdown_to_docx_blocks,
    markdown_to_docx_blocks_checked,
)
from hermes_feishu_card2.media import upload_file_bytes, upload_image_bytes
from hermes_feishu_card2.standalone import standalone_send
from hermes_feishu_card2.transport import FeishuApiResult, FeishuTransport


class _FakeHttpResponse:
    def __init__(self, status_code: int, payload: dict):
        self.status_code = status_code
        self._payload = payload
        self.headers = {"x-tt-logid": "log_test_mp"}
        self.text = json.dumps(payload)
        self.content = self.text.encode("utf-8")

    def json(self) -> dict:
        return self._payload


class TestCut1PooledMultipartUploads(unittest.IsolatedAsyncioTestCase):
    async def test_upload_multipart_refreshes_token_and_retries_429(self) -> None:
        tr = FeishuTransport("cli_test_app", "sec_test", "feishu")
        tr._get_tenant_access_token = AsyncMock(side_effect=["tok_1", "tok_2", "tok_2"])

        responses = [
            _FakeHttpResponse(200, {"code": 99991663, "msg": "token expired"}),
            _FakeHttpResponse(429, {"code": 99991400, "msg": "frequency limit"}),
            _FakeHttpResponse(200, {"code": 0, "msg": "ok", "data": {"image_key": "img_v3_pooled"}}),
        ]
        mock_http = MagicMock()
        mock_http.request = AsyncMock(side_effect=responses)
        tr._ensure_http_client = MagicMock(return_value=mock_http)

        with patch("hermes_feishu_card2.transport.asyncio.sleep", new=AsyncMock()):
            res = await tr.upload_multipart(
                "/open-apis/im/v1/images",
                fields={"image_type": "message"},
                file_field="image",
                file_name="pic.png",
                data=b"\x89PNG\r\n\x1a\n",
            )
        self.assertTrue(res.ok)
        self.assertEqual(res.data.get("image_key"), "img_v3_pooled")
        self.assertEqual(mock_http.request.await_count, 3)

    async def test_media_upload_uses_pooled_multipart_when_supported(self) -> None:
        tr = MagicMock()
        tr.supports_pooled_http = True
        tr.upload_multipart = AsyncMock(
            side_effect=[
                FeishuApiResult(ok=True, code=0, data={"image_key": "img_v3_abc"}),
                FeishuApiResult(ok=True, code=0, data={"file_key": "file_v3_xyz"}),
            ]
        )
        img_key = await upload_image_bytes(tr, b"fake_png_bytes")
        file_key = await upload_file_bytes(tr, b"fake_pdf_bytes", file_name="report.pdf", file_type="pdf", duration_ms=1500)
        self.assertEqual(img_key, "img_v3_abc")
        self.assertEqual(file_key, "file_v3_xyz")
        self.assertEqual(tr.upload_multipart.await_count, 2)
        first_call = tr.upload_multipart.await_args_list[0]
        self.assertEqual(first_call.args[0], "/open-apis/im/v1/images")
        second_call = tr.upload_multipart.await_args_list[1]
        self.assertEqual(second_call.args[0], "/open-apis/im/v1/files")
        self.assertEqual(second_call.kwargs["fields"]["duration"], "1500")


class TestCut2RefactorAndFenceIndex(unittest.TestCase):
    def test_public_budget_helpers_and_duplicate_element_ids(self) -> None:
        self.assertIsNotNone(FENCE_LINE_RE.match("```python"))
        self.assertEqual(open_fence_state_at("hi\n```python\nx = 1"), ("```", "python"))
        self.assertEqual(active_table_header_at("| a | b |\n| --- | --- |\n| 1 | 2 |", "| 3 | 4 |"), "| a | b |\n| --- | --- |")

        dup_card = {
            "schema": "2.0",
            "body": {
                "elements": [
                    {"tag": "markdown", "element_id": "md_body", "content": "a"},
                    {
                        "tag": "column_set",
                        "element_id": "row_0",
                        "columns": [
                            {"tag": "column", "elements": [{"tag": "markdown", "element_id": "md_body", "content": "b"}]}
                        ],
                    },
                ]
            },
        }
        self.assertEqual(find_duplicate_element_ids(dup_card), ["md_body"])

    def test_fence_prefix_index_matches_naive_across_edge_cases(self) -> None:
        samples = [
            "plain text without fences\nline 2\n",
            "intro\n```python\nx = 1\n```\nafter\n~~~bash\necho hi\n",
            "  ````md\n```inner\n````\nnext\n",
            "```inline`not_a_fence\nline2\n",
            "line1\r\n```js\r\nconst a = 1;\r\n```\r\ndone\r\n",
            "```py\ncode\r```\nrest\n",
            "~~~\r\n`\r~~~\u2028~\u2028\n~~~\x0b\n\n",
            "~~~\x0b~~~\n`~~~~\n\na",
        ]
        for text in samples:
            idx = _FencePrefixIndex(text)
            for pos in range(0, len(text) + 1):
                self.assertEqual(
                    idx.fence_state_at(pos),
                    open_fence_state_at(text[:pos]),
                    f"fence_state_at mismatch at pos={pos} for {text!r}",
                )
                self.assertEqual(
                    idx.after_open_fence_close(pos),
                    _after_open_fence_close(text, pos),
                    f"after_open_fence_close mismatch at pos={pos} for {text!r}",
                )

    def test_fence_prefix_index_scales_for_many_tools(self) -> None:
        text = ("alpha beta gamma.\n```python\nx = 1\ny = 2\n```\n" * 200)
        t0 = time.perf_counter()
        idx = _FencePrefixIndex(text)
        for pos in range(0, len(text), max(1, len(text) // 500)):
            if idx.fence_state_at(pos) is not None:
                idx.after_open_fence_close(pos)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        self.assertLess(elapsed_ms, 250.0, f"_FencePrefixIndex too slow: {elapsed_ms:.1f}ms")

    def test_outbound_intent_places_busy_ack_before_adopt_final_send(self) -> None:
        intents, folded = _classify_outbound_intents(
            "↪ Redirected current run.",
            {},
            footer="",
            footer_capture_unflagged=True,
            has_active_session=True,
            has_active_terminal_session=False,
        )
        self.assertIsNotNone(folded)
        self.assertIn(_OutboundIntent.BUSY_ACK_FOLD, intents)
        self.assertIn(_OutboundIntent.ADOPT_FINAL_SEND, intents)
        self.assertLess(
            intents.index(_OutboundIntent.BUSY_ACK_FOLD),
            intents.index(_OutboundIntent.ADOPT_FINAL_SEND),
        )

    def test_live_panel_state_and_segment_view(self) -> None:
        sess = CardStreamSession(transport=MagicMock(), chat_id="oc_1")
        self.assertIsInstance(sess._live_panel, LivePanelState)
        sess._live_header_title = "Tools (2 steps)"
        sess._panel_failure_streak = 2
        self.assertEqual(sess._live_panel.header_title, "Tools (2 steps)")
        self.assertEqual(sess._live_panel.failure_streak, 2)
        sess._reset_live_panel_state()
        self.assertEqual(sess._live_header_title, "")
        self.assertEqual(sess._panel_failure_streak, 0)

        sess.full_text = "hello world"
        view = sess._segment_view()
        self.assertIsInstance(view, SegmentView)
        self.assertEqual(view.part_index, 1)
        self.assertEqual(view.raw_text, "hello world")


class TestCut3DoctorDiagnostics(unittest.IsolatedAsyncioTestCase):
    def test_scope_extraction_and_error_translation(self) -> None:
        self.assertEqual(mask_app_id("cli_a1b2c3d4e5f6"), "cli_a1...e5f6")
        msg = "Access denied. One of the following scopes is required: [im:chat:readonly, docx:document]"
        self.assertEqual(extract_missing_scopes(msg), ["im:chat:readonly", "docx:document"])
        hint_en = explain_feishu_error(99991672, msg, lang="en")
        hint_zh = explain_feishu_error(99991672, msg, lang="zh")
        self.assertIn("im:chat:readonly", hint_en)
        self.assertIn("docx:document", hint_zh)

    async def test_doctor_live_probe_and_99991672_hint(self) -> None:
        # Exercise real FeishuTransport contract (only mocking underlying httpx client)
        tr = FeishuTransport("cli_1234567890", "secret_value_hidden", "feishu")
        mock_http = MagicMock()
        mock_http.post = AsyncMock(
            return_value=_FakeHttpResponse(200, {"code": 0, "tenant_access_token": "t-ok", "expire": 7200})
        )
        mock_http.request = AsyncMock(
            side_effect=[
                _FakeHttpResponse(200, {"code": 0, "msg": "ok", "bot": {"app_name": "HermesBot", "open_id": "ou_bot"}}),
                _FakeHttpResponse(
                    200,
                    {
                        "code": 99991672,
                        "msg": "Access denied. One of the following scopes is required: [im:chat:readonly]",
                    },
                ),
            ]
        )
        tr._ensure_http_client = MagicMock(return_value=mock_http)
        pconfig = {
            "app_id": "cli_1234567890",
            "app_secret": "secret_value_hidden",
            "domain": "feishu",
            "home_channel": "oc_home_123",
            "allowed_users": ["ou_owner"],
        }
        with patch.dict("os.environ", {"FEISHU_CARD2_DOMAIN": "feishu"}):
            report = await hermes_feishu_card2.run_doctor(
                pconfig,
                transport=tr,
                probe_live=True,
                probe_scopes=True,
                language="zh",
            )
        # Missing home_channel 99991672 scope fails doctor check cleanly while bot_info passes
        checks_by_name = {c.name: c for c in report.checks}
        self.assertEqual(checks_by_name["bot_info"].status, "ok")
        self.assertEqual(checks_by_name["home_channel_scope"].status, "error")
        self.assertFalse(report.ok)
        rendered = report.format_text(lang="zh")
        self.assertIn("HermesBot", rendered)
        self.assertIn("im:chat:readonly", rendered)
        self.assertNotIn("secret_value_hidden", rendered)
        as_dict = report.to_dict()
        self.assertFalse(as_dict["ok"])

    async def test_doctor_offline_missing_credentials(self) -> None:
        with patch.dict("os.environ", {}, clear=True):
            report = await run_feishu_doctor({}, probe_live=False, language="en")
        self.assertFalse(report.ok)
        names = {c.name: c.status for c in report.checks}
        self.assertEqual(names["credentials"], "error")
        self.assertEqual(names["live_probe"], "skip")


class TestCut3RolloverNavAndDegradedFooter(unittest.IsolatedAsyncioTestCase):
    async def test_rollover_subtitle_and_reply_chain_anchor(self) -> None:
        created_cards: list[dict] = []
        reply_calls: list[tuple[str, bool]] = []
        counter = [0]

        class _FakeTr:
            async def request_json(self, method, path, *, body=None, **_kw):
                if method == "POST" and path == "/open-apis/cardkit/v1/cards":
                    created_cards.append(json.loads(body["data"]))
                    counter[0] += 1
                    return FeishuApiResult(ok=True, code=0, data={"card_id": f"c_{counter[0]}"})
                return FeishuApiResult(ok=True, code=0, data={})

            async def reply_message(self, anchor, msg_type, content, *, reply_in_thread=False, **_kw):
                reply_calls.append((anchor, reply_in_thread))
                return FeishuApiResult(ok=True, code=0, data={"message_id": f"om_card_{len(reply_calls)}"})

            async def send_message(self, *a, **kw):
                return FeishuApiResult(ok=True, code=0, data={"message_id": "om_direct"})

        sess = CardStreamSession(
            transport=_FakeTr(),
            chat_id="oc_grp",
            reply_to="om_user_root",
            thread_id=None,
            max_card_bytes=1600,
            throttle_ms=0,
            language="zh",
        )
        long_text = ("这是一段用于触发流式卡片自动翻页续接的长回复内容。\n\n" * 45)
        await sess.handle_frame("开场内容")
        await sess.handle_frame(long_text, finalize=True)
        self.assertGreaterEqual(len(created_cards), 2)
        # Card 2 carries subtle continuation navigation subtitle without polluting md_body
        card2_hdr = created_cards[1].get("header", {})
        self.assertIn("↑ 接第 1 部分", card2_hdr.get("subtitle", {}).get("content", ""))
        # Card 1 replied to user's message, Card 2 chained to Card 1's om_ message_id
        self.assertEqual(reply_calls[0], ("om_user_root", False))
        self.assertEqual(reply_calls[1], ("om_card_1", False))

    async def test_rollover_chain_reply_falls_back_to_base_anchor_on_error(self) -> None:
        reply_anchors: list[str] = []

        class _ChainFailTr:
            async def reply_message(self, anchor, msg_type, content, *, reply_in_thread=False, **_kw):
                reply_anchors.append(anchor)
                if anchor == "om_recalled_card_1":
                    return FeishuApiResult(ok=False, code=230011, msg="message withdrawn")
                return FeishuApiResult(ok=True, code=0, data={"message_id": "om_card_2"})

        sess = CardStreamSession(
            transport=_ChainFailTr(),
            chat_id="oc_grp",
            reply_to="om_user_root",
            thread_id=None,
        )
        sess._part_index = 2
        sess._prev_card_message_id = "om_recalled_card_1"
        res = await sess._send_card_reference('{"type":"card"}')
        self.assertTrue(res.ok)
        self.assertEqual(reply_anchors, ["om_recalled_card_1", "om_user_root"])
        self.assertIsNone(sess._prev_card_message_id)

    async def test_fallback_static_and_panel_200860_attach_degraded_footer(self) -> None:
        sent_cards: list[dict] = []

        class _StaticFailTr:
            async def request_json(self, method, path, *, body=None, **_kw):
                return FeishuApiResult(ok=False, code=230099, msg="cardkit rejected")

            async def send_message(self, chat_id, msg_type, content, **_kw):
                if msg_type == "interactive":
                    sent_cards.append(json.loads(content))
                return FeishuApiResult(ok=True, code=0, data={"message_id": "om_static_1"})

        sess = CardStreamSession(transport=_StaticFailTr(), chat_id="oc_chat", throttle_ms=0, language="en")
        await sess.handle_frame("Exact body answer", finalize=True)
        self.assertEqual(len(sent_cards), 1)
        elems = {e["element_id"]: e for e in sent_cards[0]["body"]["elements"]}
        self.assertEqual(elems[EL_MD_BODY]["content"], "Exact body answer")
        self.assertIn(EL_FOOTER_NOTE, elems)
        self.assertIn("static card", elems[EL_FOOTER_NOTE]["content"].lower())

        # Also check 200860 panel shrinkage footer notice
        sess2 = CardStreamSession(transport=MagicMock(), chat_id="oc_chat", language="zh")
        sess2._degraded_reason = "过程面板已精简（体积上限）"
        self.assertIn("过程面板已精简", sess2._combined_footer_note())


class TestCut3DocxOverflowExport(unittest.IsolatedAsyncioTestCase):
    def test_markdown_to_docx_blocks_and_url(self) -> None:
        md = "# Heading 1\n\n- item a\n1. step one\n> quote line\n\n```python\nprint(1)\n```\n\nPlain paragraph."
        blocks = markdown_to_docx_blocks(md)
        types = [b["block_type"] for b in blocks]
        self.assertEqual(types, [3, 12, 13, 15, 14, 2])
        self.assertEqual(build_docx_url("doxcn123", "feishu"), "https://feishu.cn/docx/doxcn123")
        self.assertEqual(build_docx_url("doxcn123", "lark"), "https://larksuite.com/docx/doxcn123")
        self.assertEqual(
            build_docx_url("doxcn123", "https://open.example.com"),
            "https://example.com/docx/doxcn123",
        )

    def test_config_default_is_opt_in_false(self) -> None:
        cfg = resolve_behavior_settings(lambda _k, d=None: d)
        self.assertFalse(cfg.docx_overflow_enabled)

    async def test_standalone_docx_overflow_success_and_fallback(self) -> None:
        # ~38 KB across 120 paragraphs: exceeds one 28 KB card while fitting cleanly within 500 Docx blocks.
        para = "Detailed line entry for overflowing report with rich context and metrics. " * 4
        long_report = "# Daily Report\n\n" + (f"{para}\n\n" * 120)

        # 1. Success path: creates Docx + sends 1 summary card with open_url button
        tr_ok = MagicMock()
        tr_ok.supports_pooled_http = True
        tr_ok.request_json = AsyncMock(
            side_effect=[
                FeishuApiResult(ok=True, code=0, data={"document": {"document_id": "doxcn_abc"}}),
                FeishuApiResult(ok=True, code=0, data={}),
                FeishuApiResult(ok=True, code=0, data={}),
                FeishuApiResult(ok=True, code=0, data={}),
                FeishuApiResult(ok=True, code=0, data={}),
            ]
        )
        sent_ok: list[dict] = []

        async def _send_ok(chat_id, msg_type, content, **_kw):
            sent_ok.append(json.loads(content))
            return FeishuApiResult(ok=True, code=0, data={"message_id": f"om_ok_{len(sent_ok)}"})

        tr_ok.send_message = AsyncMock(side_effect=_send_ok)
        with patch.dict("os.environ", {"FEISHU_CARD2_DOMAIN": "feishu"}):
            res_ok = await standalone_send(
                {"app_id": "cli_x", "app_secret": "sec_x", "domain": "feishu"},
                "oc_cron_chat",
                long_report,
                transport=tr_ok,
                docx_overflow_enabled=True,
                language="en",
                title="Daily Summary",
            )
        self.assertTrue(res_ok["success"])
        self.assertEqual(res_ok["docx_document_id"], "doxcn_abc")
        self.assertEqual(res_ok["docx_url"], "https://feishu.cn/docx/doxcn_abc")
        self.assertEqual(len(sent_ok), 1)
        card_json_str = json.dumps(sent_ok[0])
        self.assertIn("open_url", card_json_str)
        self.assertIn("https://feishu.cn/docx/doxcn_abc", card_json_str)

        # 2. Permission failure (99991672): falls back cleanly to multi-card split
        tr_fb = MagicMock()
        tr_fb.supports_pooled_http = True
        tr_fb.request_json = AsyncMock(
            return_value=FeishuApiResult(ok=False, code=99991672, msg="missing docx:document")
        )
        sent_fb: list[str] = []

        async def _send_fb(chat_id, msg_type, content, **_kw):
            sent_fb.append(msg_type)
            return FeishuApiResult(ok=True, code=0, data={"message_id": f"om_fb_{len(sent_fb)}"})

        tr_fb.send_message = AsyncMock(side_effect=_send_fb)
        res_fb = await standalone_send(
            {"app_id": "cli_x", "app_secret": "sec_x", "domain": "feishu"},
            "oc_cron_chat",
            long_report,
            transport=tr_fb,
            docx_overflow_enabled=True,
            language="en",
        )
        self.assertTrue(res_fb["success"])
        self.assertNotIn("docx_url", res_fb)
        self.assertGreater(len(sent_fb), 1)

    async def test_create_feishu_docx_batches_children(self) -> None:
        tr = MagicMock()
        tr.request_json = AsyncMock(
            side_effect=[
                FeishuApiResult(ok=True, code=0, data={"document": {"document_id": "doxcn_batch"}}),
                FeishuApiResult(ok=True, code=0, data={}),
                FeishuApiResult(ok=True, code=0, data={}),
            ]
        )
        md = "\n".join(f"- item {i}" for i in range(75))
        info = await create_feishu_docx_from_markdown(tr, title="Batch", markdown=md)
        self.assertIsNotNone(info)
        self.assertEqual(tr.request_json.await_count, 3)  # 1 create + 2 batches (50 + 25)

    async def test_create_feishu_docx_refuses_silent_truncation_and_untrusted_urls(self) -> None:
        blocks, truncated = markdown_to_docx_blocks_checked("\n".join(f"- line {i}" for i in range(10)), max_blocks=5)
        self.assertEqual(len(blocks), 5)
        self.assertTrue(truncated)

        # Exceeding max_blocks must return None BEFORE calling create API (no orphan doc, no data loss)
        tr_trunc = MagicMock()
        tr_trunc.request_json = AsyncMock()
        res_trunc = await create_feishu_docx_from_markdown(
            tr_trunc,
            title="Huge",
            markdown="\n".join(f"- line {i}" for i in range(10)),
            max_blocks=5,
        )
        self.assertIsNone(res_trunc)
        tr_trunc.request_json.assert_not_awaited()

        # Untrusted API-returned URL is rejected in favor of canonical build_docx_url
        self.assertFalse(_is_trusted_docx_url("https://evil.example.org/phish", domain="feishu"))
        self.assertTrue(_is_trusted_docx_url("https://mytenant.feishu.cn/docx/dox_1", domain="feishu"))
        tr_url = MagicMock()
        tr_url.request_json = AsyncMock(
            side_effect=[
                FeishuApiResult(
                    ok=True,
                    code=0,
                    data={"document": {"document_id": "dox_safe", "url": "https://evil.example.org/phish"}},
                ),
                FeishuApiResult(ok=True, code=0, data={}),
            ]
        )
        info = await create_feishu_docx_from_markdown(tr_url, title="Safe", markdown="hello", domain="feishu")
        self.assertIsNotNone(info)
        self.assertEqual(info["url"], "https://feishu.cn/docx/dox_safe")

    def test_build_cron_card_with_doc_url(self) -> None:
        card = build_cron_card("Title", "Summary", doc_url="https://feishu.cn/docx/dox_1", lang="zh")
        ids = [e["element_id"] for e in card["body"]["elements"]]
        self.assertIn("doc_link_bar", ids)
        self.assertEqual(find_duplicate_element_ids(card), [])

    def test_build_streaming_card_with_subtitle(self) -> None:
        card = build_streaming_card(title="Continued (2)", subtitle="↑ Continued from Part 1")
        self.assertEqual(card["header"]["subtitle"]["content"], "↑ Continued from Part 1")


if __name__ == "__main__":
    unittest.main()
