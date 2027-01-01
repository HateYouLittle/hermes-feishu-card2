"""Regression tests for R4 review fixes (HEAD bca5740 follow-up: P1-1..P3-2)."""

from __future__ import annotations

import asyncio
import importlib.util
import io
import json
import sys
import tempfile
import threading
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
from gateway.platforms.event import MessageEvent, MessageType, ProcessingOutcome, SessionSource  # noqa: E402
from hermes_feishu_card2.adapter import FeishuCard2Adapter, _classify_feishu_send_error  # noqa: E402
from hermes_feishu_card2.card_budget import (  # noqa: E402
    _open_fence_state_at,
    _split_table_row,
    measure_card_envelope_bytes,
)
from hermes_feishu_card2.card_builder import (  # noqa: E402
    build_approval_card,
    build_choice_picker_card,
    build_clarify_card,
    build_model_picker_card,
    build_slash_confirm_card,
)
from hermes_feishu_card2.card_stream import (  # noqa: E402
    CardStreamSession,
    ERR_BODY_TOO_LARGE,
    ERR_STREAM_TIMEOUT_CLOSED,
    StreamState,
)
from hermes_feishu_card2.config import MAX_CARD_BYTES  # noqa: E402
import hermes_feishu_card2.media as media_mod  # noqa: E402
from hermes_feishu_card2.standalone import standalone_send  # noqa: E402
from hermes_feishu_card2.transport import FeishuApiResult, FeishuTransport  # noqa: E402


def _cb(
    *,
    clicker: str = "ou_owner",
    chat_id: str = "oc_grp",
    message_id: str = "om_r4_1",
    value: dict | None = None,
    form_value: dict | None = None,
):
    return types.SimpleNamespace(
        event=types.SimpleNamespace(
            operator=types.SimpleNamespace(open_id=clicker),
            context=types.SimpleNamespace(open_chat_id=chat_id, open_message_id=message_id),
            action=types.SimpleNamespace(
                tag="button",
                name="act",
                value=value if value is not None else {},
                form_value=form_value,
                option=None,
            ),
        )
    )


def _make_adapter(*, extra: dict | None = None, tr: MagicMock | None = None) -> tuple[FeishuCard2Adapter, MagicMock]:
    if tr is None:
        tr = MagicMock()
        tr.send_message = AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={"message_id": "om_r4_1"}))
        tr.reply_message = AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={"message_id": "om_r4_r1"}))
        tr.patch_message = AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={}))
        tr.request_json = AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={"card_id": "c_r4_1"}))
    cfg = PlatformConfig(
        enabled=True,
        extra=extra
        if extra is not None
        else {
            "app_id": "cli_r4",
            "app_secret": "sec_r4",
            "allowed_users": ["ou_owner", "ou_alice", "ou_bob", "ou_admin"],
            "group_allowed_chats": ["oc_grp"],
        },
    )
    adapter = FeishuCard2Adapter(
        cfg,
        get_plugin_config=lambda k, d=None: {"throttle_ms": 0}.get(k, d),
        transport=tr,
    )
    adapter.handle_message = AsyncMock()
    return adapter, tr


class TestP1ErrorClassificationAndSecurity(unittest.IsolatedAsyncioTestCase):
    async def test_p1_1_230001_card_schema_error_falls_back_to_text_and_preserves_thread(self) -> None:
        self.assertEqual(_classify_feishu_send_error(230001, "invalid card schema"), ("bad_format", False))
        self.assertEqual(_classify_feishu_send_error(230001, "Your request contains an invalid request parameter"), ("bad_format", False))
        self.assertEqual(_classify_feishu_send_error(230001, "message_id_invalid"), ("not_found", False))
        self.assertEqual(_classify_feishu_send_error(230001, "parent message recalled"), ("not_found", False))
        self.assertEqual(_classify_feishu_send_error(230011, "message withdrawn"), ("not_found", False))

        # 1. Direct send: 230001 schema error retries a simplified card, then falls back to plain text
        tr1 = MagicMock()
        tr1.send_message = AsyncMock(
            side_effect=[
                FeishuApiResult(ok=False, code=230001, msg="invalid card schema"),
                FeishuApiResult(ok=False, code=230001, msg="invalid card schema"),
                FeishuApiResult(ok=True, code=0, data={"message_id": "om_txt_direct"}),
            ]
        )
        adapter1, _ = _make_adapter(tr=tr1)
        res1 = await adapter1._send_one_card_or_text(
            chat_id="oc_grp",
            card_json="{}",
            plain_fallback="plain body",
            reply_to=None,
            reply_in_thread=False,
        )
        self.assertTrue(res1.success)
        self.assertEqual(res1.message_id, "om_txt_direct")
        self.assertEqual(tr1.send_message.await_count, 3)
        self.assertEqual(tr1.send_message.await_args_list[1].args[1], "interactive")
        self.assertEqual(tr1.send_message.await_args_list[2].args[1], "text")

        # 2. Thread reply: 230001 schema error keeps reply_to & reply_in_thread across simplified retry and text fallback
        tr2 = MagicMock()
        tr2.reply_message = AsyncMock(
            side_effect=[
                FeishuApiResult(ok=False, code=230001, msg="invalid card schema"),
                FeishuApiResult(ok=False, code=230001, msg="invalid card schema"),
                FeishuApiResult(ok=True, code=0, data={"message_id": "om_txt_thread"}),
            ]
        )
        tr2.send_message = AsyncMock()
        adapter2, _ = _make_adapter(tr=tr2)
        res2 = await adapter2._send_one_card_or_text(
            chat_id="oc_grp",
            card_json="{}",
            plain_fallback="thread body",
            reply_to="om_anchor_1",
            reply_in_thread=True,
            thread_id="omt_1",
        )
        self.assertTrue(res2.success)
        self.assertEqual(res2.message_id, "om_txt_thread")
        tr2.send_message.assert_not_awaited()
        self.assertEqual(tr2.reply_message.await_count, 3)
        self.assertEqual(tr2.reply_message.await_args_list[1].args[0], "om_anchor_1")
        self.assertEqual(tr2.reply_message.await_args_list[1].args[1], "interactive")
        self.assertTrue(tr2.reply_message.await_args_list[1].kwargs.get("reply_in_thread"))
        self.assertEqual(tr2.reply_message.await_args_list[2].args[0], "om_anchor_1")
        self.assertEqual(tr2.reply_message.await_args_list[2].args[1], "text")
        self.assertTrue(tr2.reply_message.await_args_list[2].kwargs.get("reply_in_thread"))

        # 3. Thread reply: 230001 message_id_invalid strips anchor and retries interactive via send_message
        tr3 = MagicMock()
        tr3.reply_message = AsyncMock(
            return_value=FeishuApiResult(ok=False, code=230001, msg="message_id_invalid")
        )
        tr3.send_message = AsyncMock(
            return_value=FeishuApiResult(ok=True, code=0, data={"message_id": "om_direct_card"})
        )
        adapter3, _ = _make_adapter(tr=tr3)
        res3 = await adapter3._send_one_card_or_text(
            chat_id="oc_grp",
            card_json='{"schema":"2.0"}',
            plain_fallback="fallback",
            reply_to="om_deleted",
            reply_in_thread=True,
        )
        self.assertTrue(res3.success)
        self.assertEqual(res3.message_id, "om_direct_card")
        tr3.send_message.assert_awaited_once()
        self.assertEqual(tr3.send_message.await_args.args[1], "interactive")

    async def test_p1_2_stop_empty_open_message_id_fail_closed_and_group_admin_allowed(self) -> None:
        tr = MagicMock()
        tr.request_json = AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={"card_id": "c_stop_1"}))
        tr.send_message = AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={"message_id": "om_stream_1"}))
        tr.reply_message = AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={"message_id": "om_stream_1"}))
        adapter, _ = _make_adapter(
            extra={
                "app_id": "cli_r4",
                "app_secret": "sec_r4",
                "allowed_users": ["ou_alice", "ou_bob", "ou_dm_admin", "ou_grp_admin"],
                "group_allowed_chats": ["oc_grp"],
                "allow_admin_from": ["ou_dm_admin"],
                "group_allow_admin_from": ["ou_grp_admin"],
            },
            tr=tr,
        )
        adapter._main_loop = asyncio.get_running_loop()
        adapter.remember_chat_type("oc_grp", "group")
        adapter.remember_message_sender("om_alice_msg", "ou_alice")

        async def _host_stop(evt):  # the host closes the card of an accepted /stop through this hook
            await adapter.interrupt_session_activity("", evt.source.chat_id)

        adapter.handle_message = AsyncMock(side_effect=_host_stop)
        await adapter.send_stream_frame("Working...", finalize=False, chat_id="oc_grp", reply_to="om_alice_msg")
        sess = adapter._stream_manager._sessions[("oc_grp", "")]
        self.assertEqual(sess.state, StreamState.STREAMING)

        # 1. Empty open_message_id MUST fail-closed even for the initiator
        empty_mid = adapter._action_router.handle_action_sync(
            _cb(
                clicker="ou_alice",
                chat_id="oc_grp",
                message_id="",
                value={"hermes_route": "stream_stop", "chat_id": "oc_grp", "thread_id": ""},
            )
        )
        self.assertEqual(empty_mid.toast.type, "warning")
        await asyncio.sleep(0.03)
        self.assertEqual(sess.state, StreamState.STREAMING)
        adapter.handle_message.assert_not_awaited()

        # 2. DM-only admin (allow_admin_from) is NOT a group admin and cannot stop Alice's group turn
        dm_admin_resp = adapter._action_router.handle_action_sync(
            _cb(
                clicker="ou_dm_admin",
                chat_id="oc_grp",
                message_id="om_stream_1",
                value={"hermes_route": "stream_stop", "chat_id": "oc_grp", "thread_id": ""},
            )
        )
        self.assertEqual(dm_admin_resp.toast.type, "warning")
        await asyncio.sleep(0.03)
        self.assertEqual(sess.state, StreamState.STREAMING)

        # 3. Group admin (group_allow_admin_from) CAN stop Alice's group turn
        grp_admin_resp = adapter._action_router.handle_action_sync(
            _cb(
                clicker="ou_grp_admin",
                chat_id="oc_grp",
                message_id="om_stream_1",
                value={"hermes_route": "stream_stop", "chat_id": "oc_grp", "thread_id": ""},
            )
        )
        self.assertEqual(grp_admin_resp.toast.type, "info")
        await asyncio.sleep(0.05)
        self.assertEqual(sess.state, StreamState.CLOSED)
        adapter.handle_message.assert_awaited_once()

    async def test_p1_2_update_prompt_recovery_concurrent_double_click_and_replay_guard(self) -> None:
        adapter, _ = _make_adapter()
        adapter.remember_chat_type("oc_dm", "dm")

        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            (home / ".update_pending.json").write_text(
                json.dumps({"platform": "feishu_card2", "chat_id": "oc_dm", "chat_type": "dm"}),
                encoding="utf-8",
            )
            barrier = threading.Barrier(2)
            results: list[tuple[str, str]] = []

            def _click(ans: str) -> None:
                barrier.wait(timeout=2)
                resp = adapter._action_router.handle_action_sync(
                    _cb(
                        clicker="ou_owner",
                        chat_id="oc_dm",
                        value={"hermes_route": "update_prompt", "prompt_id": "upd_race", "answer": ans},
                    )
                )
                results.append((ans, resp.toast.type))

            with (
                patch("hermes_feishu_card2.card_actions.update_prompt_refusal", return_value=None),
                patch("hermes_constants.get_hermes_home", return_value=home),
            ):
                t1 = threading.Thread(target=_click, args=("y",))
                t2 = threading.Thread(target=_click, args=("n",))
                t1.start()
                t2.start()
                t1.join(timeout=5)
                t2.join(timeout=5)

                success_answers = [ans for ans, ttype in results if ttype == "success"]
                warning_answers = [ans for ans, ttype in results if ttype == "warning"]
                self.assertEqual(len(success_answers), 1)
                self.assertEqual(len(warning_answers), 1)
                self.assertEqual((home / ".update_response").read_text(encoding="utf-8"), success_answers[0])

                # Even if updater deletes .update_response before .update_pending.json, replay of same prompt_id is blocked
                (home / ".update_response").unlink()
                replay = adapter._action_router.handle_action_sync(
                    _cb(
                        clicker="ou_owner",
                        chat_id="oc_dm",
                        value={"hermes_route": "update_prompt", "prompt_id": "upd_race", "answer": "n"},
                    )
                )
                self.assertEqual(replay.toast.type, "warning")
                self.assertFalse((home / ".update_response").exists())

    async def test_p1_2_slash_confirm_stateless_fail_closed_and_no_dead_chat_id_field(self) -> None:
        card = build_slash_confirm_card(
            confirm_id="cfm_clean",
            session_key="sk_clean",
            chat_id="oc_dm",
            title="Reload MCP",
            message="Confirm?",
        )
        for col in card["body"]["elements"][1]["columns"]:
            btn = col["elements"][0]
            self.assertNotIn("chat_id", btn["value"])

        adapter, _ = _make_adapter()
        adapter._main_loop = asyncio.get_running_loop()
        adapter.remember_chat_type("oc_grp", "group")
        with (
            patch("hermes_feishu_card2.card_actions.slash_confirm_refusal", return_value=None),
            patch("hermes_feishu_card2.card_actions.resolve_slash_confirm", new=AsyncMock(return_value="OK")) as mock_res,
        ):
            # No server-side state registered -> must fail closed as expired even if session_key is non-empty
            resp = adapter._action_router.handle_action_sync(
                _cb(
                    clicker="ou_owner",
                    chat_id="oc_grp",
                    value={"hermes_route": "slash_confirm", "confirm_id": "cfm_unregistered", "session_key": "sk_1", "choice": "once"},
                )
            )
            self.assertEqual(resp.toast.type, "warning")
            self.assertIsNotNone(resp.card)
            self.assertEqual(resp.card.data["header"]["template"], "grey")
            await asyncio.sleep(0.02)
            mock_res.assert_not_awaited()


class TestP2StandaloneStreamTransportMediaAndBuilders(unittest.IsolatedAsyncioTestCase):
    async def test_p2_1_standalone_native_media_failure_does_not_reupload_or_reread(self) -> None:
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_1", "app_secret": "sec_1"})
        with tempfile.TemporaryDirectory() as td:
            ogg = Path(td) / "voice.ogg"
            ogg.write_bytes(b"OggS\x00\x02\x00\x00OpusHead\x01\x01")
            mp4 = Path(td) / "clip.mp4"
            mp4.write_bytes(b"\x00\x00\x00\x18ftypmp42")
            png = Path(td) / "pic.png"
            png.write_bytes(b"\x89PNG\r\n\x1a\n1234")

            # 1. Upload returning None must fail immediately with 1 read and 1 upload call
            for media_path, is_img in ((ogg, False), (mp4, False), (png, True)):
                tr = MagicMock()
                tr.ensure_client = MagicMock()
                tr.send_message = AsyncMock()
                read_calls = 0
                orig_read = Path.read_bytes

                def _counting_read(self_p: Path) -> bytes:
                    nonlocal read_calls
                    read_calls += 1
                    return orig_read(self_p)

                with (
                    patch.object(Path, "read_bytes", _counting_read),
                    patch("hermes_feishu_card2.standalone.upload_file_bytes", AsyncMock(return_value=None)) as mock_up_f,
                    patch("hermes_feishu_card2.standalone.upload_image_bytes", AsyncMock(return_value=None)) as mock_up_i,
                    patch("hermes_feishu_card2.standalone.probe_media_duration_ms", return_value=1000),
                ):
                    out = await standalone_send(cfg, "oc_1", "", media_files=[str(media_path)], transport=tr)
                self.assertIn("error", out)
                self.assertEqual(read_calls, 1, f"read_bytes called {read_calls}x for {media_path.name}")
                if is_img:
                    self.assertEqual(mock_up_i.await_count, 1)
                    self.assertEqual(mock_up_f.await_count, 0)
                else:
                    self.assertEqual(mock_up_f.await_count, 1)
                tr.send_message.assert_not_awaited()

            # 2. Send returning 230002 (forbidden) must NOT fall through to re-read/re-upload generic file
            for media_path, is_img in ((ogg, False), (mp4, False), (png, True)):
                tr = MagicMock()
                tr.ensure_client = MagicMock()
                tr.send_message = AsyncMock(return_value=FeishuApiResult(ok=False, code=230002, msg="not in chat"))
                read_calls = 0
                orig_read = Path.read_bytes

                def _counting_read2(self_p: Path) -> bytes:
                    nonlocal read_calls
                    read_calls += 1
                    return orig_read(self_p)

                with (
                    patch.object(Path, "read_bytes", _counting_read2),
                    patch("hermes_feishu_card2.standalone.upload_file_bytes", AsyncMock(return_value="fk_1")) as mock_up_f,
                    patch("hermes_feishu_card2.standalone.upload_image_bytes", AsyncMock(return_value="ik_1")) as mock_up_i,
                    patch("hermes_feishu_card2.standalone.probe_media_duration_ms", return_value=1000),
                    patch("hermes_feishu_card2.standalone.extract_video_thumbnail_bytes", return_value=None),
                ):
                    out = await standalone_send(cfg, "oc_1", "", media_files=[str(media_path)], transport=tr)
                self.assertIn("error", out)
                self.assertEqual(read_calls, 1)
                self.assertEqual(tr.send_message.await_count, 1)
                if is_img:
                    self.assertEqual(mock_up_i.await_count, 1)
                    self.assertEqual(mock_up_f.await_count, 0)
                else:
                    self.assertEqual(mock_up_f.await_count, 1)

            # 3. Image format error (230001) falls back to generic file reusing cached_data (still 1 read_bytes)
            tr_fb = MagicMock()
            tr_fb.ensure_client = MagicMock()
            tr_fb.send_message = AsyncMock(
                side_effect=[
                    FeishuApiResult(ok=False, code=230001, msg="invalid image"),
                    FeishuApiResult(ok=True, code=0, data={"message_id": "om_file_fb"}),
                ]
            )
            read_calls_fb = 0
            orig_read = Path.read_bytes

            def _counting_read3(self_p: Path) -> bytes:
                nonlocal read_calls_fb
                read_calls_fb += 1
                return orig_read(self_p)

            with (
                patch.object(Path, "read_bytes", _counting_read3),
                patch("hermes_feishu_card2.standalone.upload_image_bytes", AsyncMock(return_value="ik_bad")),
                patch("hermes_feishu_card2.standalone.upload_file_bytes", AsyncMock(return_value="fk_good")),
            ):
                out_fb = await standalone_send(cfg, "oc_1", "", media_files=[str(png)], transport=tr_fb)
            self.assertNotIn("error", out_fb)
            self.assertEqual(read_calls_fb, 1)
            self.assertEqual(tr_fb.send_message.await_args_list[1].args[1], "file")

    async def test_p2_2_rollover_200850_preserves_carry_prefix_and_200860_avoids_empty_card(self) -> None:
        # Part A: Card 2 carries ```python\n with _last_committed_raw_len == 0 and hits 200850 -> Card 3 keeps carry_prefix
        card_seq = {"n": 1}
        put_contents: list[tuple[str, str]] = []

        async def _req(method, uri, *, body=None, paths=None, queries=None):
            if method == "POST" and uri == "/open-apis/cardkit/v1/cards":
                card_seq["n"] += 1
                return FeishuApiResult(ok=True, code=0, data={"card_id": f"c_p22_{card_seq['n']}"})
            if method == "PUT" and "/content" in uri:
                cid = (paths or {}).get("card_id", "")
                if cid == "c_p22_1":
                    return FeishuApiResult(ok=False, code=ERR_STREAM_TIMEOUT_CLOSED, msg="stream timeout")
                put_contents.append((cid, (body or {}).get("content", "")))
                return FeishuApiResult(ok=True, code=0, data={})
            if method == "PATCH" and (paths or {}).get("card_id") == "c_p22_1":
                return FeishuApiResult(ok=False, code=ERR_STREAM_TIMEOUT_CLOSED, msg="closed")
            return FeishuApiResult(ok=True, code=0, data={})

        tr = MagicMock()
        tr.request_json = AsyncMock(side_effect=_req)
        tr.send_message = AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={"message_id": "om_p22"}))
        tr.reply_message = AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={"message_id": "om_p22"}))

        sess = CardStreamSession(transport=tr, chat_id="oc_1", throttle_ms=0)
        sess.card_id = "c_p22_1"
        sess.state = StreamState.STREAMING
        sess._part_index = 2
        sess.full_text = "x = 1\nprint(x)\n```"
        sess.segment_start_offset = 0
        sess._carry_prefix = "```python\n"
        sess._last_committed_raw_len = 0

        ok = await sess._flush_body_locked(is_final=False)
        self.assertTrue(ok)
        self.assertEqual(sess.card_id, "c_p22_2")
        self.assertTrue(put_contents)
        self.assertTrue(put_contents[-1][1].startswith("```python\n"), f"Lost carry prefix: {put_contents[-1][1]!r}")

        # Part B: 200860 retry where cut_r >= len(raw_seg) and not carry_r must NOT open a blank continuation card
        created_cards: list[str] = []
        put_calls = {"n": 0}

        async def _req_200860(method, uri, *, body=None, paths=None, queries=None):
            if method == "POST" and uri == "/open-apis/cardkit/v1/cards":
                created_cards.append(uri)
                return FeishuApiResult(ok=True, code=0, data={"card_id": f"c_extra_{len(created_cards)}"})
            if method == "PUT" and "/content" in uri:
                put_calls["n"] += 1
                if put_calls["n"] == 1:
                    return FeishuApiResult(ok=False, code=ERR_BODY_TOO_LARGE, msg="too large")
                return FeishuApiResult(ok=True, code=0, data={})
            return FeishuApiResult(ok=True, code=0, data={})

        tr2 = MagicMock()
        tr2.request_json = AsyncMock(side_effect=_req_200860)
        tr2.send_message = AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={"message_id": "om_2"}))
        sess2 = CardStreamSession(transport=tr2, chat_id="oc_1", throttle_ms=0)
        sess2.card_id = "c_orig"
        sess2.state = StreamState.STREAMING
        sess2.full_text = "Short remaining text"
        sess2.segment_start_offset = 0

        with patch(
            "hermes_feishu_card2.card_stream.find_markdown_split_point",
            return_value=(len(sess2.full_text), sess2.full_text, ""),
        ):
            ok2 = await sess2._perform_rollover_locked(
                sess2.full_text,
                10,
                sess2.full_text[:10],
                "",
                is_final=False,
            )
        self.assertTrue(ok2)
        self.assertEqual(sess2.state, StreamState.STREAMING)
        self.assertEqual(sess2.card_id, "c_orig")
        self.assertEqual(created_cards, [])

    async def test_p2_4_map_feishu_file_type_offloaded_and_stream_releases_conn_before_sleep(self) -> None:
        # 1. adapter.send_document offloads map_feishu_file_type to asyncio.to_thread
        with tempfile.TemporaryDirectory() as td:
            ogg = Path(td) / "doc.ogg"
            ogg.write_bytes(b"OggS\x00\x02\x00\x00OpusHead\x01\x01")
            adapter, _ = _make_adapter()
            real_to_thread = asyncio.to_thread
            offloaded: list[str] = []

            async def _track(fn, *args, **kwargs):
                offloaded.append(getattr(fn, "__name__", str(fn)))
                return await real_to_thread(fn, *args, **kwargs)

            with (
                patch("hermes_feishu_card2.adapter.asyncio.to_thread", side_effect=_track),
                patch("hermes_feishu_card2.adapter.upload_file_bytes", AsyncMock(return_value="fk_doc")),
            ):
                res = await adapter.send_document("oc_grp", str(ogg))
            self.assertTrue(res.success)
            self.assertIn("map_feishu_file_type", offloaded)

        # 2. transport.stream_message_resource exits http.stream context BEFORE asyncio.sleep
        active_streams = {"open": 0}
        sleep_observed_open: list[int] = []
        attempt = {"n": 0}

        class _FakeStreamCtx:
            def __init__(self, status_code: int, body: bytes, headers: dict[str, str]):
                self.status_code = status_code
                self._body = body
                self.headers = headers

            async def __aenter__(self):
                active_streams["open"] += 1
                return self

            async def __aexit__(self, exc_type, exc, tb):
                active_streams["open"] -= 1
                return False

            async def aread(self) -> bytes:
                return self._body

            async def aiter_bytes(self):
                yield self._body

        class _FakeHttp:
            is_closed = False

            def stream(self, *_a, **_kw):
                attempt["n"] += 1
                if attempt["n"] == 1:
                    return _FakeStreamCtx(429, b"", {"Retry-After": "0.01"})
                if attempt["n"] == 2:
                    return _FakeStreamCtx(200, b'{"code": 99991400, "msg": "freq"}', {"content-type": "application/json"})
                return _FakeStreamCtx(200, b"PNGDATA", {"content-type": "image/png"})

        tr = FeishuTransport("cli_1", "sec_1", http_client=_FakeHttp())
        tr._get_tenant_access_token = AsyncMock(return_value="tok_1")

        async def _fake_sleep(_delay: float) -> None:
            sleep_observed_open.append(active_streams["open"])

        with patch("hermes_feishu_card2.transport.asyncio.sleep", side_effect=_fake_sleep):
            data = await tr.stream_message_resource("om_1", "fk_1", resource_type="image")
        self.assertEqual(data, b"PNGDATA")
        self.assertEqual(sleep_observed_open, [0, 0])

    async def test_p2_5_sdk_download_limit_zero_bounded_and_reaction_cancel_cleanup(self) -> None:
        # 1. SDK fallback path with get_inbound_media_max_bytes=None enforces MAX_FEISHU_FILE_BYTES
        class _FakeResp:
            def success(self) -> bool:
                return True

            file = io.BytesIO(b"X" * 256)

        fake_client = types.SimpleNamespace(
            im=types.SimpleNamespace(
                v1=types.SimpleNamespace(
                    message_resource=types.SimpleNamespace(aget=AsyncMock(return_value=_FakeResp()))
                )
            )
        )
        tr = MagicMock()
        tr.supports_pooled_http = False
        tr.ensure_client = MagicMock(return_value=fake_client)

        with (
            patch.object(media_mod, "get_inbound_media_max_bytes", None),
            patch.object(media_mod, "MAX_FEISHU_FILE_BYTES", 100),
            patch.object(media_mod, "validate_inbound_media_size", lambda *_a, **_kw: None),
        ):
            with self.assertRaises(ValueError):
                await media_mod.download_message_resource(tr, "om_1", "fk_1", resource_type="file")

        # 2. on_processing_start CancelledError cleans up _completed_inflight_reactions too
        adapter, _ = _make_adapter()
        started = asyncio.Event()
        gate = asyncio.Event()

        async def _slow_add(_cid: str, _mid: str, _emoji: str) -> str:
            started.set()
            await gate.wait()
            return "rx_1"

        adapter._add_reaction = _slow_add  # type: ignore[method-assign]
        evt = MessageEvent(
            text="hi",
            source=SessionSource(platform=adapter.platform, chat_id="oc_grp", chat_type="group"),
            user_id="ou_owner",
            message_id="om_cancel_1",
            message_type=MessageType.TEXT,
        )
        task = asyncio.create_task(adapter.on_processing_start(evt))
        await started.wait()
        # Complete arrives while _add_reaction is inflight, marking _completed_inflight_reactions
        await adapter.on_processing_complete(evt, ProcessingOutcome.SUCCESS)
        self.assertIn("om_cancel_1", adapter._completed_inflight_reactions)

        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertNotIn("om_cancel_1", adapter._inflight_processing_reactions)
        self.assertNotIn("om_cancel_1", adapter._completed_inflight_reactions)

    async def test_p2_6_and_p3_2_builder_budget_clarify_mapping_and_empty_model_dict(self) -> None:
        # 1. build_approval_card closes truncated ~~~ fence (both line-1 and line-2+ fences)
        for desc in (
            "~~~bash\n" + ("echo hello\n" * 200) + "~~~",
            "Context:\n~~~bash\n" + ("echo hello\n" * 200) + "~~~",
        ):
            apr = build_approval_card("x" * 25000, desc, session_key="sk_1")
            self.assertLessEqual(measure_card_envelope_bytes(apr), MAX_CARD_BYTES)
            self.assertIsNone(_open_fence_state_at(apr["body"]["elements"][0]["content"]))

        # 2. build_choice_picker_card enforces 28 KB budget on oversized title
        cp = build_choice_picker_card(
            picker_id="cp_big",
            title="Long title " + ("A" * 35000),
            choices=[{"value": "v1", "label": "Opt 1"}],
        )
        self.assertLessEqual(measure_card_envelope_bytes(cp), MAX_CARD_BYTES)

        # 3. _split_table_row handles even/odd backslashes before trailing pipe
        self.assertEqual(_split_table_row(r"| foo\\|"), [r"foo\\"])
        self.assertEqual(_split_table_row(r"| foo\|bar |"), ["foo|bar"])
        self.assertEqual(_split_table_row(r"| foo\\\|"), [r"foo\\|"])

        # 4. build_clarify_card multi-select reverse-maps #idx dedupe & >120-char values back to originals
        long_a = "opt_" + ("a" * 130) + "_FIRST"
        long_b = "opt_" + ("a" * 130) + "_SECOND"
        adapter, _ = _make_adapter()
        adapter.remember_chat_type("oc_grp", "group")
        await adapter.send_clarify(
            "oc_grp",
            "Choose items",
            [{"label": "First", "value": long_a}, {"label": "Second", "value": long_b}],
            "clr_map",
            "sk_map",
            metadata={"multi_select": True},
        )
        card_probe = build_clarify_card(
            "clr_map",
            "Choose items",
            [{"label": "First", "value": long_a}, {"label": "Second", "value": long_b}],
            multi_select=True,
        )
        from hermes_feishu_card2.card_builder import normalize_clarify_multi_options
        form_opts, _ = normalize_clarify_multi_options(
            [{"label": "First", "value": long_a}, {"label": "Second", "value": long_b}]
        )
        opt_vals = [o["value"] for o in form_opts]
        self.assertTrue(opt_vals[1].endswith("#1"))

        with (
            patch("hermes_feishu_card2.card_actions.clarify_refusal", return_value=None),
            patch("hermes_feishu_card2.card_actions.get_pending", return_value=types.SimpleNamespace(question="Choose items")),
            patch("hermes_feishu_card2.card_actions.resolve_gateway_clarify", return_value=True) as mock_res,
        ):
            resp = adapter._action_router.handle_action_sync(
                _cb(
                    clicker="ou_owner",
                    chat_id="oc_grp",
                    value={"hermes_route": "clarify", "clarify_id": "clr_map", "mode": "multi_form"},
                    form_value={"clarify_choices": opt_vals},
                )
            )
            self.assertEqual(resp.toast.type, "success")
            # Core decodes multi-select answers from a JSON array string (tools.clarify_tool._clean_answer).
            mock_res.assert_called_once_with("clr_map", json.dumps([long_a, long_b]))

        # 5. build_model_picker_card does not stringify empty {} dict as "{}"
        mp = build_model_picker_card(
            picker_id="mp_empty",
            providers=[{"slug": "openai", "label": "OpenAI", "models": [{}, {"id": "gpt-5"}]}],
            current_model="gpt-5",
            current_provider="openai",
        )
        first_btn = mp["body"]["elements"][1]["columns"][0]["elements"][0]
        self.assertEqual(first_btn["value"]["model"], "")
        self.assertEqual(first_btn["text"]["content"], "#1")


if __name__ == "__main__":
    unittest.main()
