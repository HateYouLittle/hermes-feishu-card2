"""Regression tests for docs/ops audit fixes: standalone.py, setup_wizard.py, feishu_smoke.py, plugin.yaml."""

from __future__ import annotations

import asyncio
import dataclasses
import importlib.util
import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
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
from hermes_feishu_card2 import _HOOK_NAMES  # noqa: E402
from hermes_feishu_card2.card_budget import measure_card_envelope_bytes  # noqa: E402
from hermes_feishu_card2.config import (  # noqa: E402
    ENV_ALLOW_ALL_USERS,
    ENV_ALLOWED_USERS,
    ENV_APP_ID,
    ENV_APP_SECRET,
    ENV_DOMAIN,
    ENV_GROUP_ALLOWED_CHATS,
    ENV_HOME_CHANNEL,
    FeishuCard2BehaviorSettings,
    MAX_CARD_BYTES,
    SUPPORTED_CARD_WIDTH_MODES,
    SUPPORTED_LANGUAGES,
    SUPPORTED_PANEL_STREAMING_MODES,
    SUPPORTED_PANEL_WIDTHS,
    SUPPORTED_PANELS_POSITIONS,
    resolve_behavior_settings,
)
from hermes_feishu_card2.media import MAX_FEISHU_FILE_BYTES, MAX_FEISHU_IMAGE_BYTES  # noqa: E402
from hermes_feishu_card2.setup_wizard import interactive_setup  # noqa: E402
from hermes_feishu_card2.standalone import standalone_send  # noqa: E402
from hermes_feishu_card2.transport import FeishuApiResult  # noqa: E402


def _load_smoke_module():
    spec = importlib.util.spec_from_file_location("feishu_smoke_mod", ROOT / "scripts" / "feishu_smoke.py")
    assert spec is not None and spec.loader is not None
    smoke_mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(smoke_mod)
    return smoke_mod


def _make_mock_transport(*, send_ok: bool = True, fail_msg_types: set[str] | None = None) -> tuple[MagicMock, list[dict]]:
    sent: list[dict] = []
    seq = {"n": 0}
    failing = fail_msg_types or set()

    async def _send(receive_id, msg_type, content, *, receive_id_type="chat_id", req_uuid=None):
        sent.append({"method": "IM_SEND", "receive_id": receive_id, "msg_type": msg_type, "content": content})
        if not send_ok or msg_type in failing:
            return FeishuApiResult(ok=False, code=230002, msg=f"rejected {msg_type}")
        seq["n"] += 1
        return FeishuApiResult(ok=True, code=0, data={"message_id": f"om_st_{seq['n']}"})

    async def _reply(message_id, msg_type, content, *, reply_in_thread=False, req_uuid=None):
        sent.append(
            {
                "method": "IM_REPLY",
                "reply_to": message_id,
                "msg_type": msg_type,
                "content": content,
                "reply_in_thread": reply_in_thread,
            }
        )
        if not send_ok or msg_type in failing:
            return FeishuApiResult(ok=False, code=230002, msg=f"rejected {msg_type}")
        seq["n"] += 1
        return FeishuApiResult(ok=True, code=0, data={"message_id": f"om_st_r_{seq['n']}"})

    tr = MagicMock()
    tr.ensure_client = MagicMock()
    tr.send_message = AsyncMock(side_effect=_send)
    tr.reply_message = AsyncMock(side_effect=_reply)
    tr.aclose = AsyncMock()
    return tr, sent


class TestStandaloneSendFixes(unittest.IsolatedAsyncioTestCase):
    async def test_missing_media_file_fails_non_retryable_and_sends_no_empty_card(self) -> None:
        tr, sent = _make_mock_transport()
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_1", "app_secret": "sec_1"})

        out = await standalone_send(cfg, "oc_1", "", media_files=["/nonexistent/path/report.pdf"], transport=tr)
        self.assertIn("error", out)
        self.assertIn("not found", out["error"].lower())
        self.assertNotEqual(out.get("retryable"), True)
        self.assertEqual(sent, [])

    async def test_oversized_media_fails_non_retryable(self) -> None:
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_1", "app_secret": "sec_1"})
        with tempfile.TemporaryDirectory() as td:
            big_img = Path(td) / "huge.png"
            big_img.write_bytes(b"\x89PNG")
            big_file = Path(td) / "huge.pdf"
            big_file.write_bytes(b"%PDF")

            tr1, sent1 = _make_mock_transport()
            with patch.object(Path, "stat", return_value=MagicMock(st_size=MAX_FEISHU_IMAGE_BYTES + 1)):
                out_img = await standalone_send(cfg, "oc_1", "", media_files=[str(big_img)], transport=tr1)
            self.assertIn("error", out_img)
            self.assertNotEqual(out_img.get("retryable"), True)
            self.assertEqual(sent1, [])

            tr2, sent2 = _make_mock_transport()
            with patch.object(Path, "stat", return_value=MagicMock(st_size=MAX_FEISHU_FILE_BYTES + 1)):
                out_file = await standalone_send(cfg, "oc_1", "", media_files=[str(big_file)], transport=tr2)
            self.assertIn("error", out_file)
            self.assertNotEqual(out_file.get("retryable"), True)
            self.assertEqual(sent2, [])

    async def test_failed_upload_and_failed_file_send_return_error_not_false_success(self) -> None:
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_1", "app_secret": "sec_1"})
        with tempfile.TemporaryDirectory() as td:
            doc = Path(td) / "report.pdf"
            doc.write_bytes(b"%PDF-1.4")

            # 1. upload_file_bytes returns None with empty message -> error, no bogus "(empty message)" card
            tr1, sent1 = _make_mock_transport()
            with patch("hermes_feishu_card2.standalone.upload_file_bytes", AsyncMock(return_value=None)):
                out1 = await standalone_send(cfg, "oc_1", "", media_files=[str(doc)], transport=tr1)
            self.assertIn("error", out1)
            self.assertNotEqual(out1.get("retryable"), True)
            self.assertEqual(sent1, [])

            # 2. Text lands, then file send fails -> partial failure with delivered_message_ids
            tr2, _sent2 = _make_mock_transport(fail_msg_types={"file"})
            with patch("hermes_feishu_card2.standalone.upload_file_bytes", AsyncMock(return_value="fk_fail")):
                out2 = await standalone_send(cfg, "oc_1", "Summary body", media_files=[str(doc)], transport=tr2)
            self.assertIn("error", out2)
            self.assertEqual(out2.get("delivery"), "partial")
            self.assertEqual(out2.get("delivered_message_ids"), ["om_st_1"])
            self.assertNotEqual(out2.get("retryable"), True)

    async def test_native_image_audio_video_and_force_document_paths(self) -> None:
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_1", "app_secret": "sec_1"})
        with tempfile.TemporaryDirectory() as td:
            img = Path(td) / "chart.png"
            img.write_bytes(b"\x89PNG\r\n\x1a\n1234")
            ogg = Path(td) / "voice.ogg"
            ogg.write_bytes(b"OggS\x00\x02\x00\x00OpusHead\x01\x01")
            mp4 = Path(td) / "clip.mp4"
            mp4.write_bytes(b"\x00\x00\x00\x18ftypmp42")

            # Native image + Ogg/Opus audio + MP4 video with cover thumbnail
            tr, sent = _make_mock_transport()
            real_to_thread = asyncio.to_thread
            offloaded_fns: list[object] = []

            async def _track_to_thread(fn, *args, **kwargs):
                offloaded_fns.append(fn)
                return await real_to_thread(fn, *args, **kwargs)

            with (
                patch("hermes_feishu_card2.standalone.asyncio.to_thread", side_effect=_track_to_thread),
                patch("hermes_feishu_card2.standalone.upload_image_bytes", AsyncMock(side_effect=["img_k1", "thumb_k1"])),
                patch("hermes_feishu_card2.standalone.upload_file_bytes", AsyncMock(side_effect=["aud_k1", "vid_k1"])),
                patch("hermes_feishu_card2.standalone.probe_media_duration_ms", return_value=2500),
                patch("hermes_feishu_card2.standalone.extract_video_thumbnail_bytes", return_value=b"\xff\xd8\xff"),
            ):
                out = await standalone_send(
                    cfg,
                    "oc_1",
                    "",
                    media_files=[str(img), str(ogg), str(mp4)],
                    transport=tr,
                )
            self.assertNotIn("error", out)
            self.assertEqual([c["msg_type"] for c in sent], ["image", "audio", "media"])
            self.assertEqual(json.loads(sent[2]["content"]), {"file_key": "vid_k1", "image_key": "thumb_k1"})
            self.assertTrue(any(getattr(fn, "__name__", "") == "is_ogg_opus_file" for fn in offloaded_fns))
            tr.ensure_client.assert_called_once()

            # force_document=True forces msg_type="file" for image/audio/video
            tr_doc, sent_doc = _make_mock_transport()
            with patch("hermes_feishu_card2.standalone.upload_file_bytes", AsyncMock(side_effect=["f1", "f2", "f3"])):
                out_doc = await standalone_send(
                    cfg,
                    "oc_1",
                    "",
                    media_files=[str(img), str(ogg), str(mp4)],
                    force_document=True,
                    transport=tr_doc,
                )
            self.assertNotIn("error", out_doc)
            self.assertEqual([c["msg_type"] for c in sent_doc], ["file", "file", "file"])

    async def test_text_only_skips_eager_ensure_client_and_respects_cron_card_envelope_budget(self) -> None:
        cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_1", "app_secret": "sec_1"})
        tr, sent = _make_mock_transport()

        # Construct text near the 28 KB boundary so card header/footer overhead matters.
        long_msg = "\n\n".join(f"Paragraph {i}: " + ("A" * 500) for i in range(60))
        out = await standalone_send(cfg, "oc_1", long_msg, title="Long Scheduled Report Title", transport=tr)
        self.assertNotIn("error", out)
        tr.ensure_client.assert_not_called()
        self.assertGreaterEqual(len(sent), 2)
        for call in sent:
            card = json.loads(call["content"])
            self.assertLessEqual(measure_card_envelope_bytes(card), MAX_CARD_BYTES)


class TestSetupWizardFixes(unittest.TestCase):
    def test_allowlist_path_saves_exact_env_values(self) -> None:
        prompts = iter(["  cli_app_1  ", "  sec_app_1  "])
        csvs = iter(["ou_u1,ou_u2", "oc_g1"])
        with (
            patch("hermes_feishu_card2.setup_wizard.print_setup_header"),
            patch("hermes_feishu_card2.setup_wizard.print_info"),
            patch("hermes_feishu_card2.setup_wizard.print_success"),
            patch("hermes_feishu_card2.setup_wizard.print_warning"),
            patch("hermes_feishu_card2.setup_wizard.prompt", side_effect=lambda *_a, **_kw: next(prompts)),
            patch("hermes_feishu_card2.setup_wizard.prompt_choice", return_value=1),
            patch("hermes_feishu_card2.setup_wizard.prompt_csv", side_effect=lambda *_a, **_kw: next(csvs)),
            patch("hermes_feishu_card2.setup_wizard.save_env_values") as mock_save,
            patch("hermes_feishu_card2.setup_wizard.offer_home_channel") as mock_home,
        ):
            interactive_setup(language="en")

        mock_save.assert_called_once_with(
            **{
                ENV_APP_ID: "cli_app_1",
                ENV_APP_SECRET: "sec_app_1",
                ENV_DOMAIN: "lark",
                ENV_ALLOWED_USERS: "ou_u1,ou_u2",
                ENV_ALLOW_ALL_USERS: "false",
                ENV_GROUP_ALLOWED_CHATS: "oc_g1",
            }
        )
        mock_home.assert_called_once()
        self.assertEqual(mock_home.call_args.args[0], ENV_HOME_CHANNEL)

    def test_blank_allowlist_clears_stale_allowlist_and_offers_two_policies(self) -> None:
        for dm_choice_idx, expected_allow_all in ((0, "false"), (1, "true")):
            prompts = iter(["cli_app_2", "sec_app_2"])
            csvs = iter(["", ""])
            choices_seen: list[list[str]] = []

            def _fake_choice(_label, opts, _default):
                choices_seen.append(list(opts))
                return 0 if len(choices_seen) == 1 else dm_choice_idx

            with (
                patch("hermes_feishu_card2.setup_wizard.print_setup_header"),
                patch("hermes_feishu_card2.setup_wizard.print_info"),
                patch("hermes_feishu_card2.setup_wizard.print_success"),
                patch("hermes_feishu_card2.setup_wizard.print_warning"),
                patch("hermes_feishu_card2.setup_wizard.prompt", side_effect=lambda *_a, **_kw: next(prompts)),
                patch("hermes_feishu_card2.setup_wizard.prompt_choice", side_effect=_fake_choice),
                patch("hermes_feishu_card2.setup_wizard.prompt_csv", side_effect=lambda *_a, **_kw: next(csvs)),
                patch("hermes_feishu_card2.setup_wizard.save_env_values") as mock_save,
                patch("hermes_feishu_card2.setup_wizard.offer_home_channel"),
            ):
                interactive_setup(language="en")

            self.assertEqual(len(choices_seen), 2)
            self.assertEqual(len(choices_seen[1]), 2, "DM policy menu must expose only the 2 expressible policies")
            mock_save.assert_called_once_with(
                **{
                    ENV_APP_ID: "cli_app_2",
                    ENV_APP_SECRET: "sec_app_2",
                    ENV_DOMAIN: "feishu",
                    ENV_ALLOWED_USERS: "",
                    ENV_ALLOW_ALL_USERS: expected_allow_all,
                }
            )

    def test_eof_none_from_prompt_exits_cleanly(self) -> None:
        # 1. None on App ID
        with (
            patch("hermes_feishu_card2.setup_wizard.print_setup_header"),
            patch("hermes_feishu_card2.setup_wizard.print_info"),
            patch("hermes_feishu_card2.setup_wizard.print_warning") as mock_warn,
            patch("hermes_feishu_card2.setup_wizard.prompt", return_value=None),
            patch("hermes_feishu_card2.setup_wizard.save_env_values") as mock_save,
        ):
            interactive_setup(language="en")
        mock_warn.assert_called_once()
        mock_save.assert_not_called()

        # 2. None on App Secret
        prompts = iter(["cli_app_3", None])
        with (
            patch("hermes_feishu_card2.setup_wizard.print_setup_header"),
            patch("hermes_feishu_card2.setup_wizard.print_info"),
            patch("hermes_feishu_card2.setup_wizard.print_warning") as mock_warn,
            patch("hermes_feishu_card2.setup_wizard.prompt", side_effect=lambda *_a, **_kw: next(prompts)),
            patch("hermes_feishu_card2.setup_wizard.save_env_values") as mock_save,
        ):
            interactive_setup(language="en")
        mock_warn.assert_called_once()
        mock_save.assert_not_called()


class TestFeishuSmokeScript(unittest.IsolatedAsyncioTestCase):
    def test_run_dry_run_validates_all_templates(self) -> None:
        smoke = _load_smoke_module()
        with redirect_stdout(io.StringIO()):
            summary = smoke.run_dry_run()
        self.assertTrue(summary["dry_run"])
        self.assertTrue(summary["streaming_has_stop_bar"])
        self.assertEqual(summary["approval_buttons"], 4)
        self.assertEqual(summary["slash_confirm_buttons"], 3)
        self.assertTrue(summary["vault_code_has_password_input"])
        self.assertEqual(summary["update_prompt_buttons"], 2)
        self.assertTrue(summary["close_settings_has_summary"])

    async def test_live_scenarios_fail_nonzero_on_probe_send_and_frame_errors(self) -> None:
        smoke = _load_smoke_module()
        env = {
            "FEISHU_E2E_APP_ID": "cli_smoke",
            "FEISHU_E2E_APP_SECRET": "sec_smoke",
            "FEISHU_E2E_CHAT_ID": "oc_smoke",
        }

        # 1. Failed bot probe -> raises RuntimeError
        fake_tr = MagicMock()
        fake_tr.ensure_client = MagicMock()
        fake_tr.probe_bot_info_raw = AsyncMock(return_value=None)
        fake_tr.aclose = AsyncMock()
        with (
            redirect_stdout(io.StringIO()),
            patch.dict(os.environ, env),
            patch("hermes_feishu_card2.transport.FeishuTransport", return_value=fake_tr),
        ):
            with self.assertRaises(RuntimeError):
                await smoke.run_live_scenarios("interactive")
        fake_tr.aclose.assert_awaited_once()

        # 2. Failed interactive send -> raises RuntimeError
        fake_tr2 = MagicMock()
        fake_tr2.ensure_client = MagicMock()
        fake_tr2.probe_bot_info_raw = AsyncMock(return_value={"open_id": "ou_bot", "app_name": "Bot"})
        fake_tr2.send_message = AsyncMock(return_value=FeishuApiResult(ok=False, code=230002, msg="forbidden"))
        fake_tr2.aclose = AsyncMock()
        with (
            redirect_stdout(io.StringIO()),
            patch.dict(os.environ, env),
            patch("hermes_feishu_card2.transport.FeishuTransport", return_value=fake_tr2),
        ):
            with self.assertRaises(RuntimeError):
                await smoke.run_live_scenarios("interactive")

        # 3. Failed cron standalone_send -> raises RuntimeError
        fake_tr3 = MagicMock()
        fake_tr3.ensure_client = MagicMock()
        fake_tr3.probe_bot_info_raw = AsyncMock(return_value={"open_id": "ou_bot", "app_name": "Bot"})
        fake_tr3.aclose = AsyncMock()
        with (
            redirect_stdout(io.StringIO()),
            patch.dict(os.environ, env),
            patch("hermes_feishu_card2.transport.FeishuTransport", return_value=fake_tr3),
            patch("hermes_feishu_card2.standalone.standalone_send", AsyncMock(return_value={"error": "boom"})),
        ):
            with self.assertRaises(RuntimeError):
                await smoke.run_live_scenarios("cron")

        # 4. Failed handle_frame -> raises RuntimeError
        fake_tr4 = MagicMock()
        fake_tr4.ensure_client = MagicMock()
        fake_tr4.probe_bot_info_raw = AsyncMock(return_value={"open_id": "ou_bot", "app_name": "Bot"})
        fake_tr4.aclose = AsyncMock()
        fake_sess = MagicMock()
        fake_sess.handle_frame = AsyncMock(return_value=False)
        with (
            redirect_stdout(io.StringIO()),
            patch.dict(os.environ, env),
            patch("hermes_feishu_card2.transport.FeishuTransport", return_value=fake_tr4),
            patch("hermes_feishu_card2.card_stream.CardStreamSession", return_value=fake_sess),
        ):
            with self.assertRaises(RuntimeError):
                await smoke.run_live_scenarios("stream")

    def test_main_returns_exit_code_1_on_live_failure(self) -> None:
        smoke = _load_smoke_module()
        buf = io.StringIO()
        with (
            patch.object(sys, "argv", ["feishu_smoke.py", "--scenario", "cron"]),
            patch.object(smoke, "run_live_scenarios", AsyncMock(side_effect=RuntimeError("smoke failed"))),
            redirect_stderr(buf),
        ):
            rc = smoke.main()
        self.assertEqual(rc, 1)
        self.assertIn("smoke failed", buf.getvalue())


class TestManifestConfigParity(unittest.TestCase):
    @staticmethod
    def _parse_yaml_scalar(raw: str):
        val = raw.strip()
        if val == "{}":
            return {}
        if not val:
            return ""
        if val.startswith("[") and val.endswith("]"):
            inner = val[1:-1].strip()
            if not inner:
                return []
            return [TestManifestConfigParity._parse_yaml_scalar(part) for part in inner.split(",")]
        if (val.startswith('"') and val.endswith('"')) or (val.startswith("'") and val.endswith("'")):
            return val[1:-1]
        if val == "true":
            return True
        if val == "false":
            return False
        try:
            return int(val)
        except ValueError:
            return val

    def _load_plugin_yaml(self) -> dict:
        text = (ROOT / "plugin.yaml").read_text(encoding="utf-8")
        try:
            import yaml  # type: ignore[import-not-found]

            data = yaml.safe_load(text)
            assert isinstance(data, dict)
            return data
        except ImportError:
            pass

        # Minimal stdlib fallback parser for plugin.yaml when PyYAML is absent.
        result: dict = {}
        section: str | None = None
        current_schema_key: str | None = None
        current_list_item: dict | None = None

        for raw_line in text.splitlines():
            if not raw_line.strip() or raw_line.lstrip().startswith("#"):
                continue
            indent = len(raw_line) - len(raw_line.lstrip(" "))
            stripped = raw_line.strip()

            if indent == 0:
                current_schema_key = None
                current_list_item = None
                key, _, val = stripped.partition(":")
                key = key.strip()
                val = val.strip()
                if val:
                    result[key] = self._parse_yaml_scalar(val)
                    section = None
                else:
                    section = key
                    result[key] = {} if key == "config_schema" else []
                continue

            if section == "config_schema":
                if indent == 2 and stripped.endswith(":"):
                    current_schema_key = stripped[:-1].strip()
                    result[section][current_schema_key] = {}
                elif indent == 4 and current_schema_key is not None:
                    k, _, v = stripped.partition(":")
                    result[section][current_schema_key][k.strip()] = self._parse_yaml_scalar(v)
                continue

            if section is not None:
                if stripped.startswith("- "):
                    item_body = stripped[2:].strip()
                    if ":" in item_body:
                        k, _, v = item_body.partition(":")
                        current_list_item = {k.strip(): self._parse_yaml_scalar(v)}
                        result[section].append(current_list_item)
                    else:
                        current_list_item = None
                        result[section].append(self._parse_yaml_scalar(item_body))
                elif current_list_item is not None and ":" in stripped:
                    k, _, v = stripped.partition(":")
                    current_list_item[k.strip()] = self._parse_yaml_scalar(v)

        return result

    def test_plugin_yaml_matches_config_schema_defaults_types_and_choices(self) -> None:
        manifest = self._load_plugin_yaml()
        schema = manifest["config_schema"]
        dc_fields = {f.name: f for f in dataclasses.fields(FeishuCard2BehaviorSettings)}
        defaults_obj = resolve_behavior_settings(lambda _k, d=None: d)

        self.assertEqual(set(schema.keys()), set(dc_fields.keys()))
        self.assertEqual(len(schema), 28)

        type_map = {"bool": bool, "int": int, "str": str, "dict": dict}
        for key, spec in schema.items():
            expected_default = getattr(defaults_obj, key)
            self.assertIn(spec["type"], type_map, f"Unexpected schema type for {key}: {spec['type']}")
            expected_py_type = type_map[spec["type"]]
            self.assertIs(type(spec["default"]), expected_py_type, f"Default type mismatch for {key}")
            self.assertEqual(spec["default"], expected_default, f"Default mismatch for {key}")

        self.assertEqual(set(schema["language"]["choices"]), set(SUPPORTED_LANGUAGES))
        self.assertEqual(set(schema["panel_streaming_mode"]["choices"]), set(SUPPORTED_PANEL_STREAMING_MODES))
        self.assertEqual(set(schema["panels_position"]["choices"]), set(SUPPORTED_PANELS_POSITIONS))
        self.assertEqual(set(schema["panel_width"]["choices"]), set(SUPPORTED_PANEL_WIDTHS))
        self.assertEqual(set(schema["card_width_mode"]["choices"]), set(SUPPORTED_CARD_WIDTH_MODES))

    def test_manifest_hooks_env_and_version_parity(self) -> None:
        import tomllib

        manifest = self._load_plugin_yaml()
        pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))

        self.assertEqual(manifest["version"], pyproject["project"]["version"])
        self.assertEqual(tuple(manifest["provides_hooks"]), _HOOK_NAMES)

        req_env = [item["name"] for item in manifest["requires_env"]]
        opt_env = [item["name"] for item in manifest["optional_env"]]
        self.assertEqual(req_env, [ENV_APP_ID, ENV_APP_SECRET])
        self.assertEqual(
            opt_env,
            [
                ENV_DOMAIN,
                ENV_HOME_CHANNEL,
                ENV_ALLOWED_USERS,
                ENV_ALLOW_ALL_USERS,
                ENV_GROUP_ALLOWED_CHATS,
            ],
        )


if __name__ == "__main__":
    unittest.main()
