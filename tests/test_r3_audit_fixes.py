"""Regression tests for R3 audit fixes (P0-1..P0-5, P1-1..P1-7, P2-1..P2-5)."""

from __future__ import annotations

import asyncio
import importlib.util
import io
import json
import sys
import tempfile
import threading
import time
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
from gateway.platforms.event import ProcessingOutcome  # noqa: E402
from hermes_feishu_card2.adapter import FeishuCard2Adapter, _looks_like_runtime_footer  # noqa: E402
from hermes_feishu_card2.card_budget import (  # noqa: E402
    _display_width,
    degrade_excess_tables,
    find_markdown_split_point,
)
from hermes_feishu_card2.card_builder import (  # noqa: E402
    EL_FOOTER_NOTE,
    EL_STATUS_PLACEHOLDER,
    EL_STOP_BAR,
    build_approval_card,
    build_model_picker_card,
    build_slash_confirm_card,
    build_static_card,
    build_vault_code_card,
)
from hermes_feishu_card2.card_stream import (  # noqa: E402
    CardStreamManager,
    CardStreamSession,
    ERR_BODY_TOO_LARGE,
    StreamState,
)
from hermes_feishu_card2.config import check_requirements, normalize_domain  # noqa: E402
from hermes_feishu_card2.media import (  # noqa: E402
    MAX_FEISHU_FILE_BYTES,
    MAX_FEISHU_IMAGE_BYTES,
    download_message_resource,
    download_remote_bytes,
    extract_video_thumbnail_bytes,
    is_ogg_opus_file,
    map_feishu_file_type,
    prepare_opus_voice_file,
)
from hermes_feishu_card2.merge_forward import (  # noqa: E402
    expand_merge_forward_items,
    resolve_post_body,
)
from hermes_feishu_card2.standalone import standalone_send  # noqa: E402
from hermes_feishu_card2.transport import (  # noqa: E402
    FeishuApiResult,
    FeishuTransport,
    _build_isolated_ws_client,
    _call_ws_connect_kwargs,
    resolve_lark_domain,
)
from hermes_feishu_card2.turn_registry import TurnContextRegistry  # noqa: E402


def _make_cardkit_transport() -> tuple[MagicMock, list[dict]]:
    calls: list[dict] = []
    state = {"card_seq": 0, "msg_seq": 0}

    async def _req(method, uri, *, body=None, paths=None, queries=None):
        calls.append({"method": method, "uri": uri, "body": dict(body or {}), "paths": dict(paths or {})})
        if method == "POST" and uri == "/open-apis/cardkit/v1/cards":
            state["card_seq"] += 1
            return FeishuApiResult(ok=True, code=0, data={"card_id": f"c_r3_{state['card_seq']}"})
        return FeishuApiResult(ok=True, code=0, data={})

    async def _send(receive_id, msg_type, content, *, receive_id_type="chat_id", req_uuid=None):
        state["msg_seq"] += 1
        calls.append({"method": "IM_SEND", "receive_id": receive_id, "msg_type": msg_type, "content": content})
        return FeishuApiResult(ok=True, code=0, data={"message_id": f"om_r3_{state['msg_seq']}"})

    async def _reply(message_id, msg_type, content, *, reply_in_thread=False, req_uuid=None):
        state["msg_seq"] += 1
        calls.append(
            {
                "method": "IM_REPLY",
                "reply_to": message_id,
                "reply_in_thread": reply_in_thread,
                "msg_type": msg_type,
                "content": content,
            }
        )
        return FeishuApiResult(ok=True, code=0, data={"message_id": f"om_r3_rep_{state['msg_seq']}"})

    tr = MagicMock()
    tr.request_json = AsyncMock(side_effect=_req)
    tr.send_message = AsyncMock(side_effect=_send)
    tr.reply_message = AsyncMock(side_effect=_reply)
    tr.patch_message = AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={}))
    return tr, calls


def _cb_event(
    *,
    clicker: str,
    chat_id: str,
    value: dict,
    message_id: str = "om_r3_1",
    form_value: dict | None = None,
    option: str | None = None,
) -> types.SimpleNamespace:
    return types.SimpleNamespace(
        event=types.SimpleNamespace(
            operator=types.SimpleNamespace(open_id=clicker),
            context=types.SimpleNamespace(open_chat_id=chat_id, open_message_id=message_id),
            action=types.SimpleNamespace(
                tag="button",
                name="act",
                value=value,
                form_value=form_value,
                option=option,
            ),
        )
    )


class TestP0AndP1TransportWS(unittest.IsolatedAsyncioTestCase):
    def test_p0_1_ws_connect_kwargs_supports_zero_arg_and_one_arg_sdk(self) -> None:
        # Simulate lark-oapi 1.6.2..pre-cf4595da 0-arg _ws_connect_kwargs()
        def _zero_arg():
            return {"ping_interval": None}

        # Simulate newer 1-arg _ws_connect_kwargs(connection_headers=None)
        def _one_arg(connection_headers=None):
            return {"additional_headers": connection_headers}

        self.assertEqual(_call_ws_connect_kwargs(_zero_arg, {"X-Test": "1"}), {"ping_interval": None})
        self.assertEqual(
            _call_ws_connect_kwargs(_one_arg, {"X-Test": "1"}),
            {"additional_headers": {"X-Test": "1"}},
        )
        self.assertEqual(_call_ws_connect_kwargs(None, None), {})

    def test_p1_1_receive_loop_fatal_reconnect_failure_wakes_start_and_raises(self) -> None:
        import lark_oapi as lark

        handler = lark.EventDispatcherHandler.builder("", "").build()
        client = _build_isolated_ws_client(
            lark,
            app_id="cli_ws_exit",
            app_secret="sec_ws_exit",
            event_handler=handler,
            log_level=lark.LogLevel.WARNING,
            domain=lark.FEISHU_DOMAIN,
            auto_reconnect=True,
        )

        class _BoomConn:
            async def recv(self):
                raise RuntimeError("socket dropped")

            async def close(self):
                return None

        async def _fake_connect():
            client._conn = _BoomConn()
            asyncio.get_running_loop().create_task(client._receive_message_loop())

        async def _fake_reconnect():
            raise RuntimeError("reconnect exhausted")

        async def _fake_ping():
            await asyncio.sleep(60)

        client._connect = _fake_connect
        client._reconnect = _fake_reconnect
        client._ping_loop = _fake_ping

        ws_loop = asyncio.new_event_loop()
        client.bind_loop(ws_loop)
        raised: list[BaseException] = []

        def _run():
            asyncio.set_event_loop(ws_loop)
            try:
                client.start()
            except BaseException as exc:
                raised.append(exc)
            finally:
                pending = [t for t in asyncio.all_tasks(ws_loop) if not t.done()]
                for t in pending:
                    t.cancel()
                if pending:
                    ws_loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
                ws_loop.close()

        th = threading.Thread(target=_run)
        th.start()
        th.join(timeout=3.0)
        self.assertFalse(th.is_alive(), "start() must exit instead of hanging forever on fatal receive error")
        self.assertEqual(len(raised), 1)
        self.assertIn("reconnect exhausted", str(raised[0]))

    def test_p1_1_get_conn_url_guards_empty_data(self) -> None:
        import lark_oapi as lark
        from lark_oapi.ws.exception import ServerException

        handler = lark.EventDispatcherHandler.builder("", "").build()
        client = _build_isolated_ws_client(
            lark,
            app_id="cli_empty",
            app_secret="sec_empty",
            event_handler=handler,
            log_level=lark.LogLevel.WARNING,
            domain=lark.FEISHU_DOMAIN,
        )

        class _EmptyDataResp:
            status_code = 200
            content = json.dumps({"code": 0, "msg": "ok", "data": None}).encode("utf-8")

        with patch("requests.post", return_value=_EmptyDataResp()):
            with self.assertRaises(ServerException):
                client._get_conn_url()

    async def test_p2_3_domain_https_enforcement_uri_encoding_and_429_retry(self) -> None:
        self.assertEqual(normalize_domain("http://evil.example.com"), "feishu")
        self.assertEqual(normalize_domain("http://127.0.0.1:8080"), "http://127.0.0.1:8080")
        self.assertEqual(normalize_domain("https://open.custom.cn/"), "https://open.custom.cn")

        fake_lark = types.SimpleNamespace(FEISHU_DOMAIN="https://open.feishu.cn", LARK_DOMAIN="https://open.larksuite.com")
        self.assertEqual(resolve_lark_domain("http://evil.example.com", fake_lark), "https://open.feishu.cn")

        self.assertEqual(
            FeishuTransport._format_uri("/open-apis/im/v1/messages/:id", {"id": "a/b?c=1"}),
            "/open-apis/im/v1/messages/a%2Fb%3Fc%3D1",
        )

        # Verify 429 retry-after backoff succeeds on second attempt
        responses = [
            MagicMock(status_code=429, content=b'{"code":99991400,"msg":"rate limited"}', headers={"retry-after": "0.05"}, json=lambda: {"code": 99991400, "msg": "rate limited"}),
            MagicMock(status_code=200, content=b'{"code":0,"msg":"ok","data":{"ok":true}}', headers={}, json=lambda: {"code": 0, "msg": "ok", "data": {"ok": True}}),
        ]
        http_client = MagicMock()
        http_client.is_closed = False
        http_client.request = AsyncMock(side_effect=responses)
        tr = FeishuTransport("cli_rl", "sec_rl", http_client=http_client)
        tr._tenant_token = "tok_1"
        tr._token_expires_at = time.monotonic() + 3600

        res = await tr._request_json_pooled("GET", "/open-apis/test")
        self.assertTrue(res.ok)
        self.assertEqual(http_client.request.await_count, 2)


class TestP0CrossThreadStopAndSubagentAnchor(unittest.IsolatedAsyncioTestCase):
    async def test_p0_2_interrupt_for_chat_never_kills_other_threads(self) -> None:
        tr, _calls = _make_cardkit_transport()
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_t", "app_secret": "sec_t"})
        adapter = FeishuCard2Adapter(cfg, get_plugin_config=lambda k, d=None: {"throttle_ms": 0}.get(k, d), transport=tr)
        adapter.remember_message_thread("om_in_b", "omt_B")
        mgr = adapter._stream_manager

        await mgr.handle_stream_frame("Topic B streaming...", finalize=False, chat_id="oc_grp", reply_to="om_in_b")
        sess_b = mgr._sessions[("oc_grp", "omt_B")]
        self.assertEqual(sess_b.state, StreamState.STREAMING)

        # Interrupting ended Topic A MUST NOT kill Topic B!
        await mgr.interrupt_for_chat("oc_grp", thread_id="omt_A")
        self.assertIn(("oc_grp", "omt_B"), mgr._sessions)
        self.assertEqual(sess_b.state, StreamState.STREAMING)

    async def test_p0_4_old_card_stop_button_and_non_initiator_in_group_rejected(self) -> None:
        tr, _calls = _make_cardkit_transport()
        cfg = PlatformConfig(
            enabled=True,
            extra={
                "app_id": "cli_st",
                "app_secret": "sec_st",
                "allowed_users": ["ou_alice", "ou_bob"],
                "group_allowed_chats": ["oc_grp"],
            },
        )
        adapter = FeishuCard2Adapter(cfg, get_plugin_config=lambda k, d=None: {"throttle_ms": 0}.get(k, d), transport=tr)
        adapter._main_loop = asyncio.get_running_loop()
        adapter.remember_chat_type("oc_grp", "group")
        adapter.remember_message_sender("om_user_alice", "ou_alice")
        async def _host_stop(evt):  # the host closes the card of an accepted /stop through this hook
            await adapter.interrupt_session_activity("", evt.source.chat_id)

        adapter.handle_message = AsyncMock(side_effect=_host_stop)

        await adapter.send_stream_frame("Alice's task running...", finalize=False, chat_id="oc_grp", reply_to="om_user_alice")
        sess = adapter._stream_manager._sessions[("oc_grp", "")]
        self.assertEqual(sess.initiator_id, "ou_alice")
        current_mid = sess.card_message_id

        # 1. Stale old card's Stop button must NOT stop current turn
        stale = adapter._action_router.handle_action_sync(
            _cb_event(
                clicker="ou_alice",
                chat_id="oc_grp",
                message_id="om_old_card_999",
                value={"hermes_route": "stream_stop", "chat_id": "oc_grp", "thread_id": ""},
            )
        )
        self.assertEqual(stale.toast.type, "info")
        await asyncio.sleep(0.03)
        self.assertEqual(sess.state, StreamState.STREAMING)
        adapter.handle_message.assert_not_awaited()

        # 2. Another group member (ou_bob) cannot stop Alice's task
        bob_resp = adapter._action_router.handle_action_sync(
            _cb_event(
                clicker="ou_bob",
                chat_id="oc_grp",
                message_id=current_mid,
                value={"hermes_route": "stream_stop", "chat_id": "oc_grp", "thread_id": ""},
            )
        )
        self.assertEqual(bob_resp.toast.type, "warning")
        await asyncio.sleep(0.03)
        self.assertEqual(sess.state, StreamState.STREAMING)
        adapter.handle_message.assert_not_awaited()

        # 3. Initiator (ou_alice) with matching card_message_id CAN stop it
        ok_resp = adapter._action_router.handle_action_sync(
            _cb_event(
                clicker="ou_alice",
                chat_id="oc_grp",
                message_id=current_mid,
                value={"hermes_route": "stream_stop", "chat_id": "oc_grp", "thread_id": ""},
            )
        )
        self.assertEqual(ok_resp.toast.type, "info")
        await asyncio.sleep(0.05)
        self.assertEqual(sess.state, StreamState.CLOSED)
        adapter.handle_message.assert_awaited_once()

    async def test_p0_3_subagent_anchor_fifo_not_hijacked_by_caption_and_resolves_thread(self) -> None:
        from hermes_feishu_card2.turn_registry import get_turn_registry

        tr, calls = _make_cardkit_transport()
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_sa", "app_secret": "sec_sa"})
        adapter = FeishuCard2Adapter(cfg, get_plugin_config=lambda _k, d=None: d, transport=tr)
        reg = get_turn_registry()
        reg.record_subagent_reply_anchor("oc_sa_q", None, "om_dispatch_1")
        reg.record_subagent_reply_anchor("oc_sa_q", None, "om_dispatch_2")
        adapter.remember_message_thread("om_dispatch_1", "omt_topic_1")

        # Sending a document with caption must NOT steal the subagent anchor, nor leak card_json in caption
        with tempfile.TemporaryDirectory() as tmpdir:
            doc = Path(tmpdir) / "note.txt"
            doc.write_text("hello", encoding="utf-8")
            with patch("hermes_feishu_card2.adapter.upload_file_bytes", new=AsyncMock(return_value="fk_doc")):
                await adapter.send_document(
                    "oc_sa_q",
                    str(doc),
                    caption="Doc caption",
                    metadata={"card_json": '{"polluted":true}', "_runtime_footer": True},
                )

        # Anchors must still be intact in FIFO order!
        res1 = await adapter.send("oc_sa_q", "Subagent 1 finished.")
        self.assertTrue(res1.success)
        reply_calls = [c for c in calls if c["method"] == "IM_REPLY"]
        self.assertEqual(reply_calls[-1]["reply_to"], "om_dispatch_1")
        self.assertTrue(reply_calls[-1]["reply_in_thread"])

        res2 = await adapter.send("oc_sa_q", "Subagent 2 finished.")
        self.assertTrue(res2.success)
        reply_calls = [c for c in calls if c["method"] == "IM_REPLY"]
        self.assertEqual(reply_calls[-1]["reply_to"], "om_dispatch_2")


class TestP0MediaAndP1StreamingAndSecurity(unittest.IsolatedAsyncioTestCase):
    async def test_p0_5_amr_non_opus_ogg_and_mov_handling(self) -> None:
        self.assertEqual(map_feishu_file_type(Path("voice.amr")), "stream")
        self.assertEqual(map_feishu_file_type(Path("clip.mov")), "stream")

        with tempfile.TemporaryDirectory() as tmpdir:
            amr = Path(tmpdir) / "clip.amr"
            amr.write_bytes(b"#!AMR\nfake-amr-data")
            vorbis_ogg = Path(tmpdir) / "vorbis.ogg"
            vorbis_ogg.write_bytes(b"OggS\x00\x02\x00\x00\x01vorbis-stream")
            opus_ogg = Path(tmpdir) / "real.ogg"
            opus_ogg.write_bytes(b"OggS\x00\x02\x00\x00OpusHead\x01\x01")
            mov = Path(tmpdir) / "demo.mov"
            mov.write_bytes(b"\x00\x00\x00\x14ftypqt  ")

            self.assertFalse(is_ogg_opus_file(vorbis_ogg))
            self.assertTrue(is_ogg_opus_file(opus_ogg))

            # Without ffmpeg/transcode, .amr and non-Opus .ogg MUST be sent as file (stream), NEVER disguised as opus
            tr, calls = _make_cardkit_transport()
            cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_m2", "app_secret": "sec_m2"})
            adapter = FeishuCard2Adapter(cfg, get_plugin_config=lambda _k, d=None: d, transport=tr)

            with (
                patch("hermes_feishu_card2.media.transcode_to_ogg_opus", None),
                patch("hermes_feishu_card2.adapter.probe_media_duration_ms", return_value=1200),
                patch("hermes_feishu_card2.adapter.upload_file_bytes", new=AsyncMock(return_value="fk_1")) as up_mock,
            ):
                p_out, clean = prepare_opus_voice_file(vorbis_ogg)
                self.assertEqual((p_out, clean), (vorbis_ogg, False))

                await adapter.send_voice("oc_dm", str(amr))
                self.assertEqual(up_mock.await_args.kwargs["file_type"], "stream")
                self.assertEqual(up_mock.await_args.kwargs["file_name"], "clip.amr")
                self.assertEqual(calls[-1]["msg_type"], "file")

                await adapter.send_voice("oc_dm", str(vorbis_ogg))
                self.assertEqual(up_mock.await_args.kwargs["file_type"], "stream")
                self.assertEqual(calls[-1]["msg_type"], "file")

                # Real Ogg/Opus skips transcode and sends native audio bubble
                await adapter.send_voice("oc_dm", str(opus_ogg))
                self.assertEqual(up_mock.await_args.kwargs["file_type"], "opus")
                self.assertEqual(calls[-1]["msg_type"], "audio")

                # .mov delegates to send_document (file), NEVER native media bubble
                await adapter.send_video("oc_dm", str(mov))
                self.assertEqual(up_mock.await_args.kwargs["file_type"], "stream")
                self.assertEqual(calls[-1]["msg_type"], "file")

    async def test_p1_2_slash_confirm_unavailable_fail_closed_and_update_prompt_recovery(self) -> None:
        tr, _calls = _make_cardkit_transport()
        cfg = PlatformConfig(
            enabled=True,
            extra={"app_id": "cli_ic2", "app_secret": "sec_ic2", "allowed_users": ["ou_owner"]},
        )
        adapter = FeishuCard2Adapter(cfg, get_plugin_config=lambda _k, d=None: d, transport=tr)
        adapter.remember_chat_type("oc_dm", "dm")

        # When approval.slash_confirm:resolve is unavailable, send_slash_confirm fails cleanly and callback doesn't fake success
        with patch("hermes_feishu_card2.card_actions.resolve_slash_confirm", None):
            send_res = await adapter.send_slash_confirm("oc_dm", "Reload", "Reload?", "sk_1", "cfm_1")
            self.assertFalse(send_res.success)
            cb_res = adapter._action_router.handle_action_sync(
                _cb_event(
                    clicker="ou_owner",
                    chat_id="oc_dm",
                    value={"hermes_route": "slash_confirm", "confirm_id": "cfm_1", "session_key": "sk_1", "choice": "once"},
                )
            )
            self.assertEqual(cb_res.toast.type, "warning")
            self.assertIsNone(cb_res.card)

        # Empty chat_id must fail-closed when expected_chat_id is set
        adapter._action_router.remember_approval(request_id="req_1", session_key="sk_a", command="ls", chat_id="oc_dm")
        empty_chat = adapter._action_router.handle_action_sync(
            _cb_event(
                clicker="ou_owner",
                chat_id="",
                value={"hermes_route": "approval", "request_id": "req_1", "session_key": "sk_a", "choice": "once"},
            )
        )
        self.assertIsNone(empty_chat.card)

        # vault_code with empty user_id MUST fail-closed
        submitted = []
        await adapter.send_vault_code_prompt(
            chat_id="oc_dm",
            site="example.com",
            hint="OTP",
            user_id="",
            submit=lambda c: (submitted.append(c) or True),
        )
        pid = next(iter(adapter._action_router._vault_codes))
        vc_res = adapter._action_router.handle_action_sync(
            _cb_event(
                clicker="ou_owner",
                chat_id="oc_dm",
                value={"hermes_route": "vault_code", "prompt_id": pid},
                form_value={"vault_code_value": "123456"},
            )
        )
        self.assertEqual(vc_res.toast.type, "warning")
        self.assertEqual(submitted, [])

        # update_prompt restart recovery from .update_pending.json
        with tempfile.TemporaryDirectory() as tmpdir:
            home = Path(tmpdir)
            (home / ".update_pending.json").write_text(
                json.dumps({"platform": "feishu_card2", "chat_id": "oc_dm"}),
                encoding="utf-8",
            )
            adapter._action_router._active_update_prompt = None
            with (
                patch("hermes_feishu_card2.card_actions.update_prompt_refusal", return_value=None),
                patch("hermes_constants.get_hermes_home", return_value=home),
            ):
                rec_resp = adapter._action_router.handle_action_sync(
                    _cb_event(
                        clicker="ou_owner",
                        chat_id="oc_dm",
                        value={"hermes_route": "update_prompt", "prompt_id": "upd_restarted", "answer": "y"},
                    )
                )
            self.assertEqual(rec_resp.toast.type, "success")
            self.assertEqual((home / ".update_response").read_text(encoding="utf-8"), "y")

        # /model select_static long slug truncation & invalid option guard
        long_slug = "prov_" + ("x" * 140)
        providers = [
            {"slug": "short", "label": "Short", "models": [{"id": "m1"}]},
            {"slug": long_slug, "label": "Long", "models": [{"id": "m_long"}]},
        ]
        card = build_model_picker_card(
            picker_id="mp_long",
            providers=providers,
            current_model="m_long",
            current_provider=long_slug,
            selected_provider=long_slug,
        )
        sel = next(el for el in card["body"]["elements"] if el.get("tag") == "select_static")
        self.assertEqual(sel["initial_option"], long_slug[:120])
        self.assertIn(sel["initial_option"], [o["value"] for o in sel["options"]])

        await adapter.send_model_picker("oc_dm", providers, "m1", "short", "sk_mp", AsyncMock())
        mp_id = next(iter(adapter._action_router._pickers))
        with patch("hermes_feishu_card2.card_actions.picker_refusal", return_value=None):
            # Invalid provider ignored
            adapter._action_router.handle_action_sync(
                _cb_event(
                    clicker="ou_owner",
                    chat_id="oc_dm",
                    value={"hermes_route": "picker", "picker_id": mp_id, "action_kind": "provider"},
                    option="nonexistent_provider",
                )
            )
            self.assertEqual(adapter._action_router._pickers[mp_id].selected_provider, "short")
            # Truncated slug resolves back to full slug
            adapter._action_router.handle_action_sync(
                _cb_event(
                    clicker="ou_owner",
                    chat_id="oc_dm",
                    value={"hermes_route": "picker", "picker_id": mp_id, "action_kind": "provider"},
                    option=long_slug[:120],
                )
            )
            self.assertEqual(adapter._action_router._pickers[mp_id].selected_provider, long_slug)

    async def test_p1_3_rollover_preserves_subagents_200860_backfill_and_fallback_removes_stop_bar(self) -> None:
        tr, calls = _make_cardkit_transport()
        sess = CardStreamSession(
            transport=tr,
            chat_id="oc_roll",
            throttle_ms=0,
            thinking_throttle_ms=0,
            qps_limit=1000.0,
            show_stop_button=True,
        )
        await sess.record_tool_start("read_file", {"path": "a.py"})
        await sess.record_tool_end("read_file")
        await sess.record_subagent_start(role="worker", goal="Task A", child_id="child_a")
        await sess.record_subagent_start(role="worker", goal="Task B", child_id="child_b")

        # Archive for rollover drops completed read_file, keeps both running subagents and remaps indices
        sess._archive_panel_content_for_rollover()
        self.assertEqual(sess._active_subagents, {"child_a": 0, "child_b": 1})

        # Stop child_b specifically -> updates index 1, NOT index 0!
        await sess.record_subagent_stop(role="worker", child_id="child_b", status="completed", duration_ms=5000, tool_count=3)
        self.assertEqual(sess._tool_entries[0]["status"], "running")
        self.assertEqual(sess._tool_entries[1]["status"], "done")
        self.assertIn("5s · 3 tools", sess._tool_entries[1]["preview"])

        # Fallback cleanup MUST remove EL_STOP_BAR
        sess.card_id = "c_fb"
        sess._stop_bar_present = True
        sess._status_deleted = True
        sess._panel_inserted = False
        await sess._best_effort_cleanup_card_before_fallback_locked()
        deleted_ids = [c["paths"].get("element_id") for c in calls if c["method"] == "DELETE"]
        self.assertIn(EL_STOP_BAR, deleted_ids)
        self.assertFalse(sess._stop_bar_present)

        # Closed panel backfill retries on 200860 with reduced budget
        put_attempts = 0

        async def _req_200860(method, uri, *, body=None, paths=None, queries=None):
            nonlocal put_attempts
            if method == "PUT" and (paths or {}).get("element_id") == "thinking_panel":
                put_attempts += 1
                if put_attempts == 1:
                    return FeishuApiResult(ok=False, code=ERR_BODY_TOO_LARGE, msg="too large")
            return FeishuApiResult(ok=True, code=0, data={})

        tr.request_json = AsyncMock(side_effect=_req_200860)
        sess._panel_inserted = True
        await sess._refresh_closed_panel_locked()
        self.assertEqual(put_attempts, 2)

    async def test_p1_4_grandchild_subagent_isolated_and_explicit_sid_mismatch_blocked(self) -> None:
        reg = TurnContextRegistry()
        tr, _calls = _make_cardkit_transport()
        sess = CardStreamSession(transport=tr, chat_id="oc_gc", throttle_ms=0, thinking_throttle_ms=0, loop=asyncio.get_running_loop())
        reg.register_stream(sess, chat_id="oc_gc", turn_id="t_parent")
        reg.bind_session_id("sess_parent", sess)

        def _env(key, default=""):
            return {
                "HERMES_SESSION_PLATFORM": "feishu_card2",
                "HERMES_SESSION_CHAT_ID": "oc_gc",
                "HERMES_SESSION_ID": "sess_parent",
            }.get(key, default)

        with patch("hermes_feishu_card2.turn_registry.get_session_env", side_effect=_env):
            reg.dispatch_hook(
                "subagent_start",
                {"parent_session_id": "sess_parent", "parent_turn_id": "t_parent", "child_session_id": "sess_child", "child_role": "lead"},
            )
            # Child spawns grandchild
            reg.dispatch_hook(
                "subagent_start",
                {"parent_session_id": "sess_child", "child_session_id": "sess_grandchild", "child_role": "leaf"},
            )
            # Grandchild tool call must NOT leak to grandparent card
            reg.dispatch_hook(
                "on_tool_start",
                {"tool_name": "terminal", "args": {"command": "secret"}, "session_id": "sess_grandchild"},
            )
            # Unknown explicit session_id (even not in _active_child_sessions) must NOT fall back to parent bound to sess_parent
            reg.dispatch_hook(
                "on_tool_start",
                {"tool_name": "terminal", "args": {"command": "leaked"}, "session_id": "sess_stranger_99"},
            )
            reg.dispatch_hook(
                "subagent_stop",
                {"parent_session_id": "sess_child", "child_session_id": "sess_grandchild", "child_role": "leaf"},
            )
            await asyncio.sleep(0.05)

        self.assertEqual([e["tool"] for e in sess._tool_entries], ["🤖 lead"])
        self.assertIsNone(reg.pop_subagent_reply_anchor("oc_gc", None))

    async def test_p1_5_streaming_remote_download_limit_and_standalone_size_guard(self) -> None:
        # Remote streaming rejects oversized Content-Length before reading body
        class _FakeStreamResp:
            headers = {"content-length": str(MAX_FEISHU_IMAGE_BYTES + 100), "content-type": "image/png"}

            def raise_for_status(self):
                return None

            async def aiter_bytes(self):
                raise AssertionError("must reject oversized Content-Length before streaming chunks")
                yield b""  # pragma: no cover

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

        class _FakeClient:
            def stream(self, *_a, **_kw):
                return _FakeStreamResp()

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

        with patch("hermes_feishu_card2.media.platform_http_client", return_value=_FakeClient()):
            with self.assertRaises(ValueError):
                await download_remote_bytes("https://example.com/huge.png", max_bytes=MAX_FEISHU_IMAGE_BYTES)

        # download_message_resource stops reading once limit is exceeded
        fake_resp = MagicMock()
        fake_resp.success.return_value = True
        fake_resp.file = io.BytesIO(b"x" * 200_000)
        fake_client = MagicMock()
        fake_client.im.v1.message_resource.aget = AsyncMock(return_value=fake_resp)
        fake_tr = MagicMock()
        fake_tr.ensure_client.return_value = fake_client
        with (
            patch("hermes_feishu_card2.media.get_inbound_media_max_bytes", return_value=100_000),
            patch("hermes_feishu_card2.media.validate_inbound_media_size", side_effect=ValueError("too big")),
        ):
            with self.assertRaises(ValueError):
                await download_message_resource(fake_tr, "om_1", "fk_1")

        # standalone_send enforces size guard before reading bytes
        with tempfile.TemporaryDirectory() as tmpdir:
            big = Path(tmpdir) / "big.pdf"
            big.write_bytes(b"a")
            tr, _calls = _make_cardkit_transport()
            with (
                patch.object(Path, "stat", return_value=MagicMock(st_size=MAX_FEISHU_FILE_BYTES + 1)),
                patch.object(Path, "is_file", return_value=True),
                patch.object(Path, "read_bytes", side_effect=AssertionError("must not read oversized file")),
            ):
                out = await standalone_send({}, "oc_cron", "", media_files=[str(big)], transport=tr)
            self.assertIn("error", out)

    async def test_p1_6_and_p1_7_placeholder_retry_edit_metadata_reactions_and_footer(self) -> None:
        tr, calls = _make_cardkit_transport()
        delete_attempts = {"n": 0}
        orig_req = tr.request_json.side_effect

        async def _flaky_delete(method, uri, *, body=None, paths=None, queries=None):
            if method == "DELETE" and (paths or {}).get("element_id") == EL_STATUS_PLACEHOLDER:
                delete_attempts["n"] += 1
                if delete_attempts["n"] == 1:
                    return FeishuApiResult(ok=False, code=500, msg="transient")
            return await orig_req(method, uri, body=body, paths=paths, queries=queries)

        tr.request_json = AsyncMock(side_effect=_flaky_delete)
        sess = CardStreamSession(transport=tr, chat_id="oc_fw", throttle_ms=0, thinking_throttle_ms=0, qps_limit=1000.0)
        await sess.record_tool_start("read_file", {"path": "a.py"})
        self.assertFalse(sess._status_deleted)
        # Second panel update retries deleting EL_STATUS_PLACEHOLDER and succeeds!
        await sess.record_tool_end("read_file")
        self.assertTrue(sess._status_deleted)
        self.assertEqual(delete_attempts["n"], 2)

        # edit_message preserves title/template/footer_note from metadata
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_e", "app_secret": "sec_e"})
        adapter = FeishuCard2Adapter(cfg, get_plugin_config=lambda _k, d=None: d, transport=tr)
        await adapter.edit_message(
            "oc_dm",
            "om_edit_1",
            "Updated body",
            metadata={"title": "Keep Title", "template": "green", "footer_note": "glm-5 · <1s"},
        )
        patched_card = json.loads(tr.patch_message.await_args.args[1])
        self.assertEqual(patched_card["header"]["title"]["content"], "Keep Title")
        self.assertEqual(patched_card["header"]["template"], "green")
        footer_el = next(e for e in patched_card["body"]["elements"] if e["element_id"] == EL_FOOTER_NOTE)
        self.assertIn("≤1s", footer_el["content"])
        self.assertNotIn("<1s", footer_el["content"])

        # Pure numeric prefix rejected by _looks_like_runtime_footer
        self.assertFalse(_looks_like_runtime_footer("2026 · 10s"))
        self.assertTrue(_looks_like_runtime_footer("glm-5.4 · ≤1s"))

        # _fetch_quoted_message_context tolerates transport without get_message
        tr_no_get = types.SimpleNamespace()
        adapter.transport = tr_no_get  # type: ignore[assignment]
        self.assertEqual(await adapter._fetch_quoted_message_context("om_p1"), (None, None, False))

        # on_processing_complete still adds CrossMark on FAILURE even if Typing removal fails
        react_calls: list[tuple[str, str, dict]] = []

        async def _react_req(method, uri, *, body=None, paths=None, queries=None):
            react_calls.append((method, uri, dict(body or {})))
            if method == "DELETE":
                return FeishuApiResult(ok=False, code=429, msg="rate limited")
            return FeishuApiResult(ok=True, code=0, data={"reaction_id": "r_1"})

        tr.request_json = AsyncMock(side_effect=_react_req)
        adapter.transport = tr
        evt = types.SimpleNamespace(source=types.SimpleNamespace(chat_id="oc_r"), message_id="om_r1")
        await adapter.on_processing_start(evt)
        await adapter.on_processing_complete(evt, ProcessingOutcome.FAILURE)
        posted_emojis = [b["reaction_type"]["emoji_type"] for m, _u, b in react_calls if m == "POST"]
        self.assertEqual(posted_emojis, ["Typing", "CrossMark"])


class TestP2BudgetBuilderMergeAndConfig(unittest.TestCase):
    def test_p2_1_single_col_table_escaped_pipe_backticks_and_emoji_width(self) -> None:
        tables = "\n\n".join(
            [
                "| OnlyCol |\n| --- |\n| a\\|b |",
                "| A | B |\n| - | -- |\n| 1 | ```boom``` |",
                "| A | B |\n| --- | --- |\n| 1 | 2 |",
                "| A | B |\n| --- | --- |\n| 1 | 2 |",
                "| A | B |\n| --- | --- |\n| 1 | 2 |",
                "| Col1 | Col2 |\n| - | - |\n| x\\|y | ```nested``` |",
            ]
        )
        out = degrade_excess_tables(tables, max_tables=5)
        self.assertIn("````text", out)
        self.assertIn("x|y", out)
        # ZWJ emoji sequence width stays compact
        self.assertEqual(_display_width("👨‍👩‍👧"), 2)

        # Table split carry_prefix preserved even when budget triggers shrink loop
        big_table = "| H1 | H2 |\n| --- | --- |\n" + "\n".join(f"| row{i} | {'v' * 40} |" for i in range(40))
        _cut, _head, carry = find_markdown_split_point(big_table, max_bytes=300)
        self.assertTrue(carry.startswith("| H1 | H2 |\n| --- | --- |\n"))

    def test_p2_2_builder_details_and_thumbnail_fallback(self) -> None:
        sc = build_slash_confirm_card(confirm_id="c1", session_key="s1", chat_id="oc_1", title="T", message="M")
        self.assertEqual(sc["body"]["elements"][1]["flex_mode"], "bisect")

        vc = build_vault_code_card(prompt_id="v1", site="github.com")
        inp = vc["body"]["elements"][1]["elements"][0]
        self.assertTrue(inp["required"])
        self.assertEqual(inp["max_length"], 64)

        apr = build_approval_card("ls", "bad ```bash\nrm -rf /\n``` desc", session_key="s1")
        self.assertNotIn("```bash\nrm -rf /", apr["body"]["elements"][0]["content"])

        st = build_static_card("ok", footer_note="gpt-5 · <1s")
        self.assertIn("≤1s", st["body"]["elements"][1]["content"])

        # Thumbnail fallback from -ss 0.5 to -ss 0 for short videos
        seeks: list[str] = []

        def _fake_run(cmd, **_kw):
            seeks.append(cmd[cmd.index("-ss") + 1])
            if seeks[-1] == "0.5":
                return types.SimpleNamespace(returncode=0, stdout=b"")
            return types.SimpleNamespace(returncode=0, stdout=b"\xff\xd8\xffjpeg")

        with (
            patch("hermes_feishu_card2.media.shutil.which", return_value="/usr/bin/ffmpeg"),
            patch("hermes_feishu_card2.media.subprocess.run", side_effect=_fake_run),
        ):
            thumb = extract_video_thumbnail_bytes(Path("/tmp/short.mp4"))
        self.assertEqual(seeks, ["0.5", "0"])
        self.assertEqual(thumb, b"\xff\xd8\xffjpeg")

    def test_p2_4_and_p2_5_partial_create_time_sort_post_locale_and_requirements(self) -> None:
        items = [
            {"message_id": "m3", "upper_message_id": "root", "msg_type": "text", "body": {"content": '{"text":"third"}'}, "create_time": "300"},
            {"message_id": "m_none", "upper_message_id": "root", "msg_type": "text", "body": {"content": '{"text":"missing_ts"}'}},
            {"message_id": "m1", "upper_message_id": "root", "msg_type": "text", "body": {"content": '{"text":"first"}'}, "create_time": "100"},
        ]
        exp = expand_merge_forward_items(items, "root", post_parser=lambda _s: ("", []))
        assert exp.transcript is not None
        self.assertLess(exp.transcript.index("first"), exp.transcript.index("third"))
        self.assertLess(exp.transcript.index("third"), exp.transcript.index("missing_ts"))

        payload = {"zh_cn": {"title": "中文", "content": []}, "en_us": {"title": "English", "content": []}}
        self.assertEqual(resolve_post_body(payload, lang="en")["title"], "English")
        self.assertEqual(resolve_post_body(payload, lang="zh")["title"], "中文")

        with patch("hermes_feishu_card2.config.importlib.util.find_spec", side_effect=lambda name: None if name == "httpx" else object()):
            self.assertFalse(check_requirements())


if __name__ == "__main__":
    unittest.main()
