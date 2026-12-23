"""Regression tests for I/O & config audit fixes (transport, media, merge_forward, config)."""

from __future__ import annotations

import asyncio
import importlib.util
import io
import json
import os
import subprocess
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

from hermes_feishu_card2.config import (  # noqa: E402
    FeishuCard2Credentials,
    YAML_BRIDGE_SPEC,
    is_allowed_domain_url,
    normalize_domain,
    parse_csv_list,
)
from hermes_feishu_card2.media import (  # noqa: E402
    MAX_FEISHU_FILE_BYTES,
    _safe_filename,
    cache_inbound_resource,
    download_message_resource,
    download_remote_bytes,
    extract_video_thumbnail_bytes,
    map_feishu_file_type,
    prepare_opus_voice_file,
    probe_media_duration_ms,
    upload_file_bytes,
)
from hermes_feishu_card2.merge_forward import (  # noqa: E402
    _extract_raw_card_ast_node,
    _extract_text_obj,
    _fmt_ms,
    _format_card_table,
    _replace_mentions,
    describe_other_message,
    expand_merge_forward_items,
    resolve_post_body,
)
from hermes_feishu_card2.transport import (  # noqa: E402
    DEFAULT_SDK_TIMEOUT_S,
    FeishuTransport,
    _build_isolated_ws_client,
    _schedule_threadsafe_coro,
    normalize_base_response,
    resolve_lark_domain,
)


class TestConfigAuditFixes(unittest.TestCase):
    def test_is_allowed_domain_url_rejects_malformed_ipv6_bad_port_userinfo_query_fragment(self) -> None:
        self.assertFalse(is_allowed_domain_url("https://[::1"))
        self.assertFalse(is_allowed_domain_url("https://open.feishu.cn:99999"))
        self.assertFalse(is_allowed_domain_url("https://open.feishu.cn:abc"))
        self.assertFalse(is_allowed_domain_url("https://user:pass@open.feishu.cn"))
        self.assertFalse(is_allowed_domain_url("https://open.feishu.cn?foo=bar"))
        self.assertFalse(is_allowed_domain_url("https://open.feishu.cn#frag"))
        self.assertFalse(is_allowed_domain_url("http://open.feishu.cn"))
        self.assertTrue(is_allowed_domain_url("https://open.feishu.cn"))
        self.assertTrue(is_allowed_domain_url("https://proxy.corp.internal:8443/FeishuAPI"))
        self.assertTrue(is_allowed_domain_url("http://127.0.0.1:8080"))
        self.assertTrue(is_allowed_domain_url("http://[::1]:8080"))

    def test_normalize_domain_warns_on_unrecognized_token(self) -> None:
        with self.assertLogs("hermes_feishu_card2.config", level="WARNING") as cm:
            self.assertEqual(normalize_domain("open.larksuite.com"), "feishu")
        self.assertTrue(any("Unrecognized domain" in msg for msg in cm.output))

        # Empty / None falls back quietly without warning
        self.assertEqual(normalize_domain(""), "feishu")
        self.assertEqual(normalize_domain(None), "feishu")
        self.assertEqual(normalize_domain("intl"), "lark")

    def test_credentials_repr_hides_app_secret(self) -> None:
        creds = FeishuCard2Credentials(app_id="cli_abc", app_secret="super_secret_xyz")
        rendered = repr(creds)
        self.assertIn("cli_abc", rendered)
        self.assertNotIn("super_secret_xyz", rendered)

    def test_parse_csv_list_skips_none_and_rejects_dicts(self) -> None:
        self.assertEqual(parse_csv_list(["ou_1", None, "  ", "ou_2", {"bad": 1}]), ["ou_1", "ou_2"])
        self.assertEqual(parse_csv_list({"ou_1": True}), [])
        self.assertEqual(parse_csv_list(True), [])

    def test_yaml_bridge_domain_preserves_case(self) -> None:
        domain_entries = [entry for entry in YAML_BRIDGE_SPEC if entry[0] == "domain"]
        self.assertEqual(len(domain_entries), 1)
        self.assertEqual(domain_entries[0][2], "str")


class TestTransportAuditFixes(unittest.IsolatedAsyncioTestCase):
    def test_ensure_client_sets_timeout(self) -> None:
        fake_builder = MagicMock()
        fake_builder.app_id.return_value = fake_builder
        fake_builder.app_secret.return_value = fake_builder
        fake_builder.domain.return_value = fake_builder
        fake_builder.log_level.return_value = fake_builder
        fake_builder.timeout.return_value = fake_builder
        fake_client = MagicMock()
        fake_builder.build.return_value = fake_client

        fake_lark = types.SimpleNamespace(
            FEISHU_DOMAIN="https://open.feishu.cn",
            LARK_DOMAIN="https://open.larksuite.com",
            LogLevel=types.SimpleNamespace(WARNING="WARN"),
            Client=types.SimpleNamespace(builder=lambda: fake_builder),
        )
        tr = FeishuTransport("cli_t", "sec_t", domain="intl")
        with patch("hermes_feishu_card2.transport._import_lark", return_value=fake_lark):
            client = tr.ensure_client()
        self.assertIs(client, fake_client)
        fake_builder.domain.assert_called_once_with("https://open.larksuite.com")
        fake_builder.timeout.assert_called_once_with(DEFAULT_SDK_TIMEOUT_S)

    def test_domain_resolution_aliases_and_whitespace_and_uri_prefix_collision(self) -> None:
        fake_lark = types.SimpleNamespace(
            FEISHU_DOMAIN="https://open.feishu.cn",
            LARK_DOMAIN="https://open.larksuite.com",
        )
        self.assertEqual(resolve_lark_domain("intl", fake_lark), "https://open.larksuite.com")
        self.assertEqual(
            resolve_lark_domain("  https://open.custom.cn/  ", fake_lark),
            "https://open.custom.cn",
        )
        tr = FeishuTransport("cli_1", "sec_1", domain="  https://open.custom.cn/  ")
        self.assertEqual(tr._resolve_base_url(), "https://open.custom.cn")
        tr_intl = FeishuTransport("cli_1", "sec_1", domain="international")
        self.assertEqual(tr_intl._resolve_base_url(), "https://open.larksuite.com")

        self.assertEqual(
            FeishuTransport._format_uri(
                "/open-apis/cardkit/v1/:card/items/:card_id",
                {"card": "cards", "card_id": "c_123"},
            ),
            "/open-apis/cardkit/v1/cards/items/c_123",
        )

    def test_ws_get_conn_url_disables_redirects(self) -> None:
        import lark_oapi as lark

        handler = lark.EventDispatcherHandler.builder("", "").build()
        client = _build_isolated_ws_client(
            lark,
            app_id="cli_nr",
            app_secret="sec_nr",
            event_handler=handler,
            log_level=lark.LogLevel.WARNING,
            domain=lark.FEISHU_DOMAIN,
        )
        captured: list[dict] = []

        class _Resp:
            status_code = 200
            content = json.dumps(
                {"code": 0, "msg": "ok", "data": {"URL": "wss://open.feishu.cn/ws?device_id=d1&service_id=1"}}
            ).encode("utf-8")

        def _fake_post(url, **kw):
            captured.append(kw)
            return _Resp()

        with patch("requests.post", side_effect=_fake_post):
            client._get_conn_url()
        self.assertIs(captured[0].get("allow_redirects"), False)

    async def test_token_refresh_not_repeated_on_429_and_concurrent_expiry_deduped(self) -> None:
        auth_calls = 0

        async def _fake_post(url, json=None):
            nonlocal auth_calls
            auth_calls += 1
            await asyncio.sleep(0.02)
            return MagicMock(
                status_code=200,
                content=b'{"code":0,"tenant_access_token":"tok_new","expire":7200}',
                json=lambda: {"code": 0, "tenant_access_token": "tok_new", "expire": 7200},
            )

        # 1) Token expired -> refresh once -> 429 -> retry MUST reuse tok_new without re-POSTing auth
        req_responses = [
            MagicMock(
                status_code=200,
                content=b'{"code":99991663,"msg":"token expired"}',
                headers={},
                json=lambda: {"code": 99991663, "msg": "token expired"},
            ),
            MagicMock(
                status_code=429,
                content=b'{"code":99991400,"msg":"rate limited"}',
                headers={"retry-after": "0.01"},
                json=lambda: {"code": 99991400, "msg": "rate limited"},
            ),
            MagicMock(
                status_code=200,
                content=b'{"code":0,"msg":"ok","data":{"done":true}}',
                headers={},
                json=lambda: {"code": 0, "msg": "ok", "data": {"done": True}},
            ),
        ]
        http_client = MagicMock()
        http_client.is_closed = False
        http_client.post = AsyncMock(side_effect=_fake_post)
        http_client.request = AsyncMock(side_effect=req_responses)
        tr = FeishuTransport("cli_tr", "sec_tr", http_client=http_client)
        tr._tenant_token = "tok_old"
        tr._token_expires_at = time.monotonic() + 3600

        res = await tr._request_json_pooled("GET", "/open-apis/test")
        self.assertTrue(res.ok)
        self.assertEqual(auth_calls, 1)

        # 2) Concurrent expiry: 5 tasks all see stale tok_old -> only 1 auth POST total
        auth_calls = 0
        tr2 = FeishuTransport("cli_tr2", "sec_tr2", http_client=http_client)
        tr2._tenant_token = "tok_stale"
        tr2._token_expires_at = time.monotonic() + 3600
        tokens = await asyncio.gather(
            *(tr2._get_tenant_access_token(stale_token="tok_stale") for _ in range(5))
        )
        self.assertEqual(tokens, ["tok_new"] * 5)
        self.assertEqual(auth_calls, 1)

        # 3) Failed forced refresh clears cached dead token
        http_fail = MagicMock()
        http_fail.is_closed = False
        http_fail.post = AsyncMock(side_effect=RuntimeError("auth down"))
        tr3 = FeishuTransport("cli_tr3", "sec_tr3", http_client=http_fail)
        tr3._tenant_token = "tok_dead"
        tr3._token_expires_at = time.monotonic() + 3600
        with self.assertRaises(RuntimeError):
            await tr3._get_tenant_access_token(stale_token="tok_dead")
        self.assertEqual(tr3._tenant_token, "")
        self.assertEqual(tr3._token_expires_at, 0.0)

    async def test_non_numeric_and_none_error_codes_never_crash_or_mask_as_zero(self) -> None:
        http_client = MagicMock()
        http_client.is_closed = False
        http_client.request = AsyncMock(
            side_effect=[
                MagicMock(
                    status_code=502,
                    content=b'{"code":"BAD_GATEWAY","msg":"proxy err"}',
                    headers={},
                    json=lambda: {"code": "BAD_GATEWAY", "msg": "proxy err"},
                ),
                MagicMock(
                    status_code=500,
                    content=b'{"code":0,"msg":"internal"}',
                    headers={},
                    json=lambda: {"code": 0, "msg": "internal"},
                ),
            ]
        )
        tr = FeishuTransport("cli_ec", "sec_ec", http_client=http_client)
        tr._tenant_token = "tok_1"
        tr._token_expires_at = time.monotonic() + 3600

        r1 = await tr._request_json_pooled("GET", "/open-apis/test")
        self.assertFalse(r1.ok)
        self.assertEqual(r1.code, 502)

        r2 = await tr._request_json_pooled("GET", "/open-apis/test")
        self.assertFalse(r2.ok)
        self.assertEqual(r2.code, 500)

        # normalize_base_response with code=None and no success() must NOT be ok=True or code=0
        no_success_resp = types.SimpleNamespace(code=None, msg="boom", raw=None)
        norm1 = normalize_base_response(no_success_resp)
        self.assertFalse(norm1.ok)
        self.assertEqual(norm1.code, -1)

        failed_none_code = types.SimpleNamespace(success=lambda: False, code=None, msg="err", raw=None)
        norm2 = normalize_base_response(failed_none_code)
        self.assertFalse(norm2.ok)
        self.assertEqual(norm2.code, -1)

    async def test_get_retries_remote_protocol_error_once_but_post_does_not(self) -> None:
        import httpx

        http_client = MagicMock()
        http_client.is_closed = False
        http_client.request = AsyncMock(
            side_effect=[
                httpx.RemoteProtocolError("stale keep-alive"),
                MagicMock(
                    status_code=200,
                    content=b'{"code":0,"msg":"ok","data":{"k":1}}',
                    headers={},
                    json=lambda: {"code": 0, "msg": "ok", "data": {"k": 1}},
                ),
            ]
        )
        tr = FeishuTransport("cli_rp", "sec_rp", http_client=http_client)
        tr._tenant_token = "tok_1"
        tr._token_expires_at = time.monotonic() + 3600

        res = await tr._request_json_pooled("GET", "/open-apis/test")
        self.assertTrue(res.ok)
        self.assertEqual(http_client.request.await_count, 2)

        http_client.request = AsyncMock(side_effect=httpx.RemoteProtocolError("post drop"))
        with self.assertRaises(httpx.RemoteProtocolError):
            await tr._request_json_pooled("POST", "/open-apis/test", body={"a": 1})
        self.assertEqual(http_client.request.await_count, 1)

    def test_ws_stop_before_start_prevents_zombie_and_request_stop_exits_cleanly(self) -> None:
        import lark_oapi as lark

        handler = lark.EventDispatcherHandler.builder("", "").build()
        stop_ev = threading.Event()
        stop_ev.set()
        client = _build_isolated_ws_client(
            lark,
            app_id="cli_stop",
            app_secret="sec_stop",
            event_handler=handler,
            log_level=lark.LogLevel.WARNING,
            domain=lark.FEISHU_DOMAIN,
            stop_event=stop_ev,
        )
        client._connect = AsyncMock(side_effect=AssertionError("must not connect when already stopped"))
        loop = asyncio.new_event_loop()
        client.bind_loop(loop)
        try:
            client.start()
        finally:
            loop.close()
        client._connect.assert_not_awaited()

        # Verify request_stop() cleanly wakes _idle_forever() without raising
        client2 = _build_isolated_ws_client(
            lark,
            app_id="cli_stop2",
            app_secret="sec_stop2",
            event_handler=handler,
            log_level=lark.LogLevel.WARNING,
            domain=lark.FEISHU_DOMAIN,
        )
        started = threading.Event()

        async def _fake_connect():
            started.set()

        async def _fake_ping():
            await asyncio.sleep(60)

        client2._connect = _fake_connect
        client2._ping_loop = _fake_ping
        tr = FeishuTransport("cli_stop2", "sec_stop2")
        ws_loop = asyncio.new_event_loop()
        client2.bind_loop(ws_loop)
        errors: list[BaseException] = []

        def _runner():
            asyncio.set_event_loop(ws_loop)
            try:
                client2.start()
            except BaseException as exc:
                errors.append(exc)
            finally:
                pending = [t for t in asyncio.all_tasks(ws_loop) if not t.done()]
                for t in pending:
                    t.cancel()
                if pending:
                    ws_loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
                ws_loop.close()

        th = threading.Thread(target=_runner, daemon=True)
        tr._ws_client = client2
        tr._ws_loop = ws_loop
        tr._ws_thread = th
        th.start()
        self.assertTrue(started.wait(timeout=2.0))
        time.sleep(0.05)
        tr.stop_ws()
        self.assertFalse(th.is_alive())
        self.assertEqual(errors, [])

    def test_schedule_threadsafe_coro_closes_coro_when_loop_closed(self) -> None:
        closed_loop = asyncio.new_event_loop()
        closed_loop.close()

        async def _noop():
            return 1

        coro = _noop()
        _schedule_threadsafe_coro(coro, closed_loop, "test")
        # Coroutine must already be closed (cr_frame is None), preventing RuntimeWarning
        self.assertIsNone(coro.cr_frame)

    def test_ensure_http_client_recreates_on_event_loop_change(self) -> None:
        tr = FeishuTransport("cli_lc", "sec_lc")

        async def _get_client():
            return tr._ensure_http_client()

        c1 = asyncio.run(_get_client())
        c2 = asyncio.run(_get_client())
        self.assertIsNot(c1, c2)
        asyncio.run(tr.aclose())


class TestMediaAuditFixes(unittest.IsolatedAsyncioTestCase):
    async def test_download_message_resource_streams_via_pooled_http_with_cap_and_closes_fallback(self) -> None:
        class _FakeStreamResp:
            def __init__(self, status_code=200, headers=None, chunks=None):
                self.status_code = status_code
                self.headers = headers or {}
                self._chunks = chunks or []

            async def aiter_bytes(self):
                for ch in self._chunks:
                    yield ch

            async def aread(self):
                return b"".join(self._chunks)

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

        # 1) Content-Length oversize rejected BEFORE reading any chunk
        class _FailIfReadResp(_FakeStreamResp):
            async def aiter_bytes(self):
                raise AssertionError("must reject Content-Length before iterating chunks")
                yield b""  # pragma: no cover

        http_client = MagicMock()
        http_client.is_closed = False
        http_client.stream = MagicMock(
            return_value=_FailIfReadResp(status_code=200, headers={"content-length": "999999"})
        )
        tr = FeishuTransport("cli_dl", "sec_dl", http_client=http_client)
        tr._tenant_token = "tok_1"
        tr._token_expires_at = time.monotonic() + 3600

        with (
            patch("hermes_feishu_card2.media.get_inbound_media_max_bytes", return_value=1000),
            patch("hermes_feishu_card2.media.validate_inbound_media_size", side_effect=ValueError("too large")),
        ):
            with self.assertRaises(ValueError):
                await download_message_resource(tr, "om_1", "fk_1", resource_type="file")

        # 2) Valid .json attachment with Content-Disposition is NOT misclassified as API error
        http_client.stream = MagicMock(
            return_value=_FakeStreamResp(
                status_code=200,
                headers={"content-type": "application/json", "content-disposition": 'attachment; filename="a.json"'},
                chunks=[b'{"code": 1, "hello": "world"}'],
            )
        )
        with patch("hermes_feishu_card2.media.validate_inbound_media_size"):
            data = await download_message_resource(tr, "om_1", "fk_json", resource_type="file")
        self.assertEqual(data, b'{"code": 1, "hello": "world"}')

        # 3) SDK fallback path closes raw_file even when validate_inbound_media_size raises
        class _TrackingBytesIO(io.BytesIO):
            def __init__(self, initial: bytes) -> None:
                super().__init__(initial)
                self.was_closed = False

            def close(self) -> None:
                self.was_closed = True
                super().close()

        tracked = _TrackingBytesIO(b"x" * 200_000)
        fake_resp = MagicMock()
        fake_resp.success.return_value = True
        fake_resp.file = tracked
        fake_sdk_client = MagicMock()
        fake_sdk_client.im.v1.message_resource.aget = AsyncMock(return_value=fake_resp)
        fake_tr = MagicMock()
        fake_tr.ensure_client.return_value = fake_sdk_client

        with (
            patch("hermes_feishu_card2.media.get_inbound_media_max_bytes", return_value=100_000),
            patch("hermes_feishu_card2.media.validate_inbound_media_size", side_effect=ValueError("too big")),
        ):
            with self.assertRaises(ValueError):
                await download_message_resource(fake_tr, "om_1", "fk_2")
        self.assertTrue(tracked.was_closed)

    async def test_safe_filename_and_cache_inbound_ext_sanitization(self) -> None:
        self.assertEqual(_safe_filename("..\\..\\etc\\passwd", "fb.bin"), "passwd")
        self.assertEqual(_safe_filename("bad\x00name\r\n.pdf", "fb.bin"), "badname.pdf")
        self.assertEqual(_safe_filename("..", "fb.bin"), "fb.bin")

        long_name = ("a" * 260) + ".pdf"
        capped = _safe_filename(long_name, "fb.bin", max_len=240)
        self.assertLessEqual(len(capped), 240)
        self.assertTrue(capped.endswith(".pdf"))

        # cache_inbound_resource must sanitize malicious file_name extensions
        with (
            patch("hermes_feishu_card2.media.download_message_resource", AsyncMock(return_value=b"raw-video")),
            patch("hermes_feishu_card2.media.cache_video_from_bytes_async", AsyncMock(return_value="/tmp/v.mp4")) as cv,
            patch("hermes_feishu_card2.media.cache_audio_from_bytes_async", AsyncMock(return_value="/tmp/a.ogg")) as ca,
        ):
            await cache_inbound_resource(
                MagicMock(),
                message_id="om_1",
                file_key="fk_v",
                msg_type="media",
                file_name="clip.\\..\\evil",
            )
            self.assertEqual(cv.await_args.kwargs["ext"], ".mp4")

            await cache_inbound_resource(
                MagicMock(),
                message_id="om_1",
                file_key="fk_a",
                msg_type="audio",
                file_name="voice." + ("x" * 50),
            )
            self.assertEqual(ca.await_args.kwargs["ext"], ".ogg")

    async def test_upload_file_bytes_preserves_extension_and_sanitizes_name(self) -> None:
        captured_reqs = []

        def _fake_create(req):
            captured_reqs.append(req)
            return MagicMock(success=lambda: True, data=types.SimpleNamespace(file_key="fk_ok"))

        fake_client = MagicMock()
        # Uploads always run the sync SDK ``create`` in a worker thread (acreate blocks on token refresh).
        fake_client.im.v1.file.create = MagicMock(side_effect=_fake_create)
        fake_tr = MagicMock()
        fake_tr.ensure_client.return_value = fake_client

        fk = await upload_file_bytes(fake_tr, b"hello", file_name=("r" * 260) + ".docx", file_type="doc")
        self.assertEqual(fk, "fk_ok")
        sent_name = captured_reqs[0].request_body.file_name
        self.assertLessEqual(len(sent_name), 240)
        self.assertTrue(sent_name.endswith(".docx"))

        fk2 = await upload_file_bytes(fake_tr, b"hello", file_name="..", file_type="stream")
        self.assertEqual(fk2, "fk_ok")
        self.assertEqual(captured_reqs[1].request_body.file_name, "attachment.bin")

    def test_map_feishu_file_type_checks_ogg_opus_header(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            vorbis = Path(td) / "music.ogg"
            vorbis.write_bytes(b"OggS\x00\x02\x00\x00\x01vorbis")
            opus = Path(td) / "voice.ogg"
            opus.write_bytes(b"OggS\x00\x02\x00\x00OpusHead\x01")
            self.assertEqual(map_feishu_file_type(vorbis), "stream")
            self.assertEqual(map_feishu_file_type(opus), "opus")

    def test_prepare_opus_voice_file_guards_same_file_and_empty_output(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            orig_cwd = os.getcwd()
            try:
                os.chdir(td)
                rel = Path("./clip.oga")
                rel.write_bytes(b"OggSfake")
                abs_same = str(rel.resolve())
                # Returning resolved path of the same input file MUST NOT set should_cleanup=True
                with patch("hermes_feishu_card2.media.transcode_to_ogg_opus", return_value=abs_same):
                    out_path, should_cleanup = prepare_opus_voice_file(rel)
                self.assertEqual(out_path, rel)
                self.assertFalse(should_cleanup)

                # Empty 0-byte temp file must be unlinked and fall back to original path
                empty_out = Path(td) / "empty.ogg"
                empty_out.write_bytes(b"")
                with patch("hermes_feishu_card2.media.transcode_to_ogg_opus", return_value=str(empty_out)):
                    out_path2, should_cleanup2 = prepare_opus_voice_file(rel)
                self.assertEqual(out_path2, rel)
                self.assertFalse(should_cleanup2)
                self.assertFalse(empty_out.exists())
            finally:
                os.chdir(orig_cwd)

    def test_ffprobe_and_ffmpeg_subprocess_hardening(self) -> None:
        captured: list[tuple[list[str], dict]] = []

        def _fake_run(cmd, **kw):
            captured.append((cmd, kw))
            if "ffprobe" in cmd[0]:
                return types.SimpleNamespace(returncode=0, stdout="inf\n")
            return types.SimpleNamespace(returncode=0, stdout=b"\xff\xd8\xffjpeg")

        with tempfile.TemporaryDirectory() as td:
            f = Path(td) / "-evil:file.mp4"
            f.write_bytes(b"data")
            with (
                patch("hermes_feishu_card2.media.shutil.which", side_effect=lambda b: f"/usr/bin/{b}"),
                patch("hermes_feishu_card2.media.subprocess.run", side_effect=_fake_run),
            ):
                dur = probe_media_duration_ms(f)
                thumb = extract_video_thumbnail_bytes(f)

        self.assertIsNone(dur)  # inf rejected
        self.assertEqual(thumb, b"\xff\xd8\xffjpeg")
        probe_cmd, probe_kw = captured[0]
        self.assertIn("--", probe_cmd)
        self.assertEqual(probe_cmd[-1], str(f.resolve()))
        self.assertEqual(probe_kw.get("stdin"), subprocess.DEVNULL)

        ffmpeg_cmd, ffmpeg_kw = captured[1]
        self.assertIn("-nostdin", ffmpeg_cmd)
        self.assertIn("-protocol_whitelist", ffmpeg_cmd)
        self.assertEqual(ffmpeg_cmd[ffmpeg_cmd.index("-protocol_whitelist") + 1], "file")
        self.assertEqual(ffmpeg_cmd[ffmpeg_cmd.index("-i") + 1], str(f.resolve()))
        self.assertEqual(ffmpeg_kw.get("stdin"), subprocess.DEVNULL)

    async def test_download_remote_bytes_strips_query_for_mime_and_uses_fallback_cap(self) -> None:
        class _FakeStreamResp:
            headers = {}

            def raise_for_status(self):
                return None

            async def aiter_bytes(self):
                yield b"png-bytes"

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

        with (
            patch("hermes_feishu_card2.media.platform_http_client", return_value=_FakeClient()),
            patch("hermes_feishu_card2.media.get_inbound_media_max_bytes", None),
            patch("hermes_feishu_card2.media.validate_inbound_media_size"),
        ):
            _data, mime = await download_remote_bytes("https://cdn.example.com/photo.png?sig=abc.123")
        self.assertEqual(mime, "image/png")

        # Fallback cap rejects > MAX_FEISHU_FILE_BYTES when get_inbound_media_max_bytes is None & max_bytes is None
        class _HugeResp(_FakeStreamResp):
            async def aiter_bytes(self):
                yield b"a" * (MAX_FEISHU_FILE_BYTES + 1)

        class _HugeClient(_FakeClient):
            def stream(self, *_a, **_kw):
                return _HugeResp()

        with (
            patch("hermes_feishu_card2.media.platform_http_client", return_value=_HugeClient()),
            patch("hermes_feishu_card2.media.get_inbound_media_max_bytes", None),
            patch("hermes_feishu_card2.media.validate_inbound_media_size"),
        ):
            with self.assertRaises(ValueError):
                await download_remote_bytes("https://cdn.example.com/huge.bin")


class TestMergeForwardAuditFixes(unittest.TestCase):
    def test_extract_text_obj_recurses_nested_dicts_without_dict_repr(self) -> None:
        nested = {"text": {"tag": "plain_text", "content": "Approved"}}
        self.assertEqual(_extract_text_obj(nested), "Approved")
        tbl = _format_card_table(
            [{"name": "status", "display_name": {"text": {"content": "Status"}}}],
            [{"status": nested}],
        )
        self.assertEqual(tbl, "Status\nApproved")
        self.assertNotIn("plain_text", tbl)

    def test_extract_raw_card_ast_node_preserves_inline_elements_and_node_text(self) -> None:
        p_node = {
            "tag": "p",
            "property": {
                "elements": [
                    {"tag": "plain_text", "property": {"content": "Run "}},
                    {"tag": "code_span", "property": {"content": "git status"}},
                    {"tag": "text", "text": " and see "},
                    {"tag": "link", "property": {"content": "docs", "href": "https://example.com"}},
                ]
            },
        }
        rendered = _extract_raw_card_ast_node(p_node)
        self.assertEqual(rendered, "Run `git status` and see [docs](https://example.com)")

    def test_resolve_post_body_skips_empty_locale_and_merge_forward_forwards_lang(self) -> None:
        payload = {
            "zh_cn": {},
            "en_us": {"title": "English Title", "content": [[{"tag": "text", "text": "Hello"}]]},
        }
        self.assertEqual(resolve_post_body(payload, lang="zh")["title"], "English Title")

        bilingual_post = json.dumps(
            {
                "zh_cn": {
                    "title": "中文",
                    "content": [[{"tag": "img", "image_key": "img_zh"}]],
                },
                "en_us": {
                    "title": "English",
                    "content": [[{"tag": "img", "image_key": "img_en"}]],
                },
            }
        )
        items = [
            {
                "message_id": "om_child_post",
                "upper_message_id": "om_root",
                "msg_type": "post",
                "body": {"content": bilingual_post},
            }
        ]

        def _lang_aware_parser(raw: str, *, lang: str | None = None):
            body = resolve_post_body(json.loads(raw), lang=lang)
            return body.get("title", ""), []

        exp_en = expand_merge_forward_items(items, "om_root", post_parser=_lang_aware_parser, lang="en")
        self.assertIn("English", exp_en.transcript or "")
        self.assertEqual([m.file_key for m in exp_en.media], ["img_en"])

    def test_fmt_ms_overflow_location_zero_system_none_mentions_self_parent_and_omitted_dedup(self) -> None:
        self.assertEqual(_fmt_ms(float("inf")), "")
        self.assertEqual(_fmt_ms(float("nan")), "")

        loc = describe_other_message(
            "location",
            json.dumps({"name": "Null Island", "latitude": 0.0, "longitude": 0.0}),
        )
        self.assertEqual(loc, "[location: Null Island (0.0, 0.0)]")

        sys_msg = describe_other_message(
            "system",
            json.dumps({"template": "{from_user} invited {to_chatters}", "from_user": [None, "Alice"], "to_chatters": ["Bob", None]}),
        )
        self.assertEqual(sys_msg, "[system: Alice invited Bob]")

        # Mention replacement: single-pass (no cascade) and preserves newlines
        self.assertEqual(
            _replace_mentions("@_user_1", {"@_user_1": "@_user_2", "@_user_2": "@Bob"}),
            "@_user_2",
        )
        self.assertEqual(
            _replace_mentions("Line 1 @_user_99\nLine 2", {}),
            "Line 1 \nLine 2",
        )

        # Self-parenting root item skipped & duplicate omitted media not overcounted
        items = [
            {
                "message_id": "om_root",
                "upper_message_id": "om_root",
                "msg_type": "merge_forward",
                "body": {"content": "{}"},
            },
            {
                "message_id": "m1",
                "upper_message_id": "om_root",
                "msg_type": "image",
                "body": {"content": '{"image_key":"img_1"}'},
            },
            {
                "message_id": "m2",
                "upper_message_id": "om_root",
                "msg_type": "image",
                "body": {"content": '{"image_key":"img_dup"}'},
            },
            {
                "message_id": "m3",
                "upper_message_id": "om_root",
                "msg_type": "image",
                "body": {"content": '{"image_key":"img_dup"}'},
            },
            {
                "message_id": "m4",
                "upper_message_id": "om_root",
                "msg_type": "image",
                "body": {"content": '{"image_key":"img_dup"}'},
            },
        ]
        exp = expand_merge_forward_items(items, "om_root", post_parser=lambda _s: ("", []), max_media=1)
        self.assertNotIn("nested forwarded chat", (exp.transcript or "").lower())
        self.assertEqual(len(exp.media), 1)
        self.assertEqual(exp.omitted_media, 1)

    def test_stream_message_resource_enforces_max_bytes_even_when_on_size_check_is_noop(self) -> None:
        class _FakeResp:
            def __init__(self, headers=None, chunks=None):
                self.status_code = 200
                self.headers = headers or {}
                self._chunks = chunks or []

            async def aiter_bytes(self):
                for ch in self._chunks:
                    yield ch

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

        async def _run():
            http_client = MagicMock()
            http_client.is_closed = False
            tr = FeishuTransport("cli_cap", "sec_cap", http_client=http_client)
            tr._tenant_token = "tok_1"
            tr._token_expires_at = time.monotonic() + 3600

            # 1) Content-Length exceeds max_bytes while on_size_check is a no-op
            checked_cl: list[int] = []
            http_client.stream = MagicMock(return_value=_FakeResp(headers={"content-length": "500"}, chunks=[b"x" * 500]))
            with self.assertRaises(ValueError):
                await tr.stream_message_resource(
                    "om_1", "fk_1", resource_type="file", max_bytes=100, on_size_check=checked_cl.append
                )
            self.assertEqual(checked_cl, [500])

            # 2) Chunked stream (no Content-Length) exceeds max_bytes while on_size_check is a no-op
            checked_buf: list[int] = []
            http_client.stream = MagicMock(return_value=_FakeResp(headers={}, chunks=[b"a" * 60, b"b" * 60]))
            with self.assertRaises(ValueError):
                await tr.stream_message_resource(
                    "om_1", "fk_2", resource_type="file", max_bytes=100, on_size_check=checked_buf.append
                )
            self.assertEqual(checked_buf, [120])

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
