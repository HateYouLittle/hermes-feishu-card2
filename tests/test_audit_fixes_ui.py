"""Regression tests for UI audit fixes (card_builder.py, card_actions.py, i18n.py)."""

from __future__ import annotations

import asyncio
import importlib.util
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
from hermes_feishu_card2.adapter import FeishuCard2Adapter  # noqa: E402
from hermes_feishu_card2.card_actions import ActivePickerState  # noqa: E402
from hermes_feishu_card2.card_budget import (  # noqa: E402
    _open_fence_state_at,
    measure_card_envelope_bytes,
)
from hermes_feishu_card2.card_builder import (  # noqa: E402
    _escape_untrusted_markdown,
    build_approval_card,
    build_approval_resolved_card,
    build_choice_picker_card,
    build_clarify_card,
    build_clarify_resolved_card,
    build_cron_card,
    build_model_picker_card,
    build_slash_confirm_card,
    build_slash_confirm_resolved_card,
    build_static_card,
    build_streaming_card,
    build_thinking_panel_element,
    build_update_prompt_card,
    build_update_prompt_resolved_card,
    build_vault_code_card,
    build_vault_code_resolved_card,
)
from hermes_feishu_card2.config import MAX_CARD_BYTES  # noqa: E402
from hermes_feishu_card2.i18n import get_approval_choice_label, t  # noqa: E402
from hermes_feishu_card2.transport import FeishuApiResult  # noqa: E402


def _make_adapter(*, extra: dict | None = None, language: str = "en") -> tuple[FeishuCard2Adapter, MagicMock]:
    tr = MagicMock()
    tr.send_message = AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={"message_id": "om_ui_1"}))
    tr.reply_message = AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={"message_id": "om_ui_r1"}))
    tr.patch_message = AsyncMock(return_value=FeishuApiResult(ok=True, code=0, data={}))
    cfg = PlatformConfig(
        enabled=True,
        extra=extra
        if extra is not None
        else {
            "app_id": "cli_ui",
            "app_secret": "sec_ui",
            "allowed_users": ["ou_owner"],
            "group_allowed_chats": ["oc_grp"],
        },
    )
    adapter = FeishuCard2Adapter(
        cfg,
        get_plugin_config=lambda k, d=None: language if k == "language" else d,
        transport=tr,
    )
    adapter.handle_message = AsyncMock()
    return adapter, tr


def _cb(
    *,
    clicker: str = "ou_owner",
    chat_id: str = "oc_grp",
    message_id: str = "om_ui_1",
    value: dict | None = None,
    form_value: dict | None = None,
    option: object = None,
    tag: str = "button",
):
    return types.SimpleNamespace(
        event=types.SimpleNamespace(
            operator=types.SimpleNamespace(open_id=clicker),
            context=types.SimpleNamespace(open_chat_id=chat_id, open_message_id=message_id),
            action=types.SimpleNamespace(
                tag=tag,
                name="act",
                value=value if value is not None else {},
                form_value=form_value,
                option=option,
            ),
        )
    )


class TestP0CustomFormAuthzPickerValidationAndConcurrency(unittest.IsolatedAsyncioTestCase):
    async def test_p0_1_custom_or_form_enforces_admission_and_guards_cold_rest_lookup(self) -> None:
        adapter, _tr = _make_adapter()
        adapter._main_loop = asyncio.get_running_loop()
        adapter.get_chat_info = AsyncMock(return_value={"name": "Cold DM", "type": "dm"})
        adapter.remember_chat_type("oc_grp", "group")

        # 1. Empty clicker_id rejected synchronously
        empty_resp = adapter._action_router.handle_action_sync(
            _cb(clicker="", chat_id="oc_grp", value={"k": "v"})
        )
        self.assertEqual(empty_resp.toast.type, "warning")
        await asyncio.sleep(0.02)
        adapter.handle_message.assert_not_awaited()

        # 2. Unauthorized user in cached chat rejected synchronously
        unauth_cached = adapter._action_router.handle_action_sync(
            _cb(clicker="ou_stranger", chat_id="oc_grp", value={"k": "v"})
        )
        self.assertEqual(unauth_cached.toast.type, "warning")
        await asyncio.sleep(0.02)
        adapter.handle_message.assert_not_awaited()

        # 3. Unauthorized user in uncached cold-start oc_* chat blocked BEFORE get_chat_info REST call
        unauth_cold = adapter._action_router.handle_action_sync(
            _cb(clicker="ou_stranger", chat_id="oc_cold_unknown", value={"k": "v"})
        )
        self.assertEqual(unauth_cold.toast.type, "warning")
        await asyncio.sleep(0.02)
        adapter.get_chat_info.assert_not_awaited()
        adapter.handle_message.assert_not_awaited()

        # 4. Admitted user in uncached oc_* chat that resolves to an unallowlisted group is dropped post-lookup
        #    and only receives a neutral processing toast synchronously (never a premature green "Submitted.").
        adapter.get_chat_info = AsyncMock(return_value={"name": "Other Group", "type": "group"})
        resp_other_grp = adapter._action_router.handle_action_sync(
            _cb(clicker="ou_owner", chat_id="oc_other_group", value={"k": "v"})
        )
        self.assertEqual(resp_other_grp.toast.type, "info")
        await asyncio.sleep(0.02)
        adapter.get_chat_info.assert_awaited_once_with("oc_other_group")
        adapter.handle_message.assert_not_awaited()

        # 5. Admitted user in uncached oc_* chat resolving to DM dispatches handle_message
        adapter.get_chat_info = AsyncMock(return_value={"name": "Owner DM", "type": "dm"})
        resp_dm = adapter._action_router.handle_action_sync(
            _cb(clicker="ou_owner", chat_id="oc_cold_dm", value={"k": "v"})
        )
        self.assertEqual(resp_dm.toast.type, "info")
        await asyncio.sleep(0.02)
        adapter.handle_message.assert_awaited_once()

    async def test_p0_2_picker_validates_action_kind_page_provider_model_and_server_label(self) -> None:
        adapter, tr = _make_adapter()
        adapter._main_loop = asyncio.get_running_loop()
        adapter.remember_chat_type("oc_dm", "dm")

        long_slug = "prov_" + ("a" * 130)
        providers = [
            {"slug": long_slug, "label": "LongProv", "models": [{"id": "m_valid", "label": "Valid Model"}]},
        ]
        selected: list[tuple[str, str, str]] = []

        async def _on_model(chat_id: str, model_id: str, prov_slug: str) -> str:
            selected.append((chat_id, model_id, prov_slug))
            return f"Switched to {prov_slug}/{model_id}"

        await adapter.send_model_picker("oc_dm", providers, "m_valid", long_slug, "sk_mp", _on_model)
        mp_id = next(iter(adapter._action_router._pickers))

        with patch("hermes_feishu_card2.card_actions.picker_refusal", return_value=None):
            # Unknown action_kind rejected without popping picker
            bad_kind = adapter._action_router.handle_action_sync(
                _cb(chat_id="oc_dm", value={"hermes_route": "picker", "picker_id": mp_id, "action_kind": "bogus"})
            )
            self.assertEqual(bad_kind.toast.type, "warning")
            self.assertIsNone(bad_kind.card)
            self.assertIn(mp_id, adapter._action_router._pickers)

            # Non-numeric and bool page values rejected cleanly (no ValueError)
            for bad_page in ("not_an_int", True, ["1"]):
                bad_pg = adapter._action_router.handle_action_sync(
                    _cb(
                        chat_id="oc_dm",
                        value={"hermes_route": "picker", "picker_id": mp_id, "action_kind": "page", "page": bad_page},
                    )
                )
                self.assertEqual(bad_pg.toast.type, "warning")
                self.assertIsNone(bad_pg.card)

            # Invalid model or unknown provider rejected without popping
            bad_mod = adapter._action_router.handle_action_sync(
                _cb(
                    chat_id="oc_dm",
                    value={
                        "hermes_route": "picker",
                        "picker_id": mp_id,
                        "action_kind": "select",
                        "provider": long_slug,
                        "model": "injected_model",
                        "label": "**Injected**",
                    },
                )
            )
            self.assertEqual(bad_mod.toast.type, "warning")
            self.assertIsNone(bad_mod.card)
            self.assertIn(mp_id, adapter._action_router._pickers)
            self.assertEqual(selected, [])

            # Valid selection with truncated slug + forged label uses server-side label and full slug
            ok_mod = adapter._action_router.handle_action_sync(
                _cb(
                    chat_id="oc_dm",
                    value={
                        "hermes_route": "picker",
                        "picker_id": mp_id,
                        "action_kind": "select",
                        "provider": long_slug[:120],
                        "model": "m_valid",
                        "label": "FORGED_LABEL",
                    },
                )
            )
            self.assertEqual(ok_mod.toast.type, "success")
            self.assertIsNotNone(ok_mod.card)
            card_blob = json.dumps(ok_mod.card.data, ensure_ascii=False)
            self.assertNotIn("FORGED_LABEL", card_blob)
            # Picker labels are escaped as untrusted markdown (``_`` -> ``\\_``) in the result card body.
            self.assertIn(_escape_untrusted_markdown(f"{long_slug}/m_valid"), ok_mod.card.data["body"]["elements"][0]["content"])
            await asyncio.sleep(0.03)
            self.assertEqual(selected, [("oc_dm", "m_valid", long_slug)])

        # Choice picker rejects invalid/empty value and uses server-side label
        picked_choices: list[tuple[str, str]] = []

        async def _on_choice(chat_id: str, val: str) -> str:
            picked_choices.append((chat_id, val))
            return f"Chose {val}"

        await adapter.send_choice_picker(
            "oc_dm",
            "Pick one",
            [{"value": "opt_1", "label": "Real Option 1"}],
            "sk_cp",
            _on_choice,
        )
        cp_id = next(iter(adapter._action_router._pickers))
        with patch("hermes_feishu_card2.card_actions.picker_refusal", return_value=None):
            bad_ch = adapter._action_router.handle_action_sync(
                _cb(
                    chat_id="oc_dm",
                    value={"hermes_route": "picker", "picker_id": cp_id, "action_kind": "select", "value": "evil"},
                )
            )
            self.assertEqual(bad_ch.toast.type, "warning")
            self.assertIn(cp_id, adapter._action_router._pickers)

            ok_ch = adapter._action_router.handle_action_sync(
                _cb(
                    chat_id="oc_dm",
                    value={
                        "hermes_route": "picker",
                        "picker_id": cp_id,
                        "action_kind": "select",
                        "value": "opt_1",
                        "label": "SPOOFED",
                    },
                )
            )
            self.assertEqual(ok_ch.toast.type, "success")
            self.assertNotIn("SPOOFED", json.dumps(ok_ch.card.data))
            self.assertIn("Real Option 1", json.dumps(ok_ch.card.data))
            await asyncio.sleep(0.03)
            self.assertEqual(picked_choices, [("oc_dm", "opt_1")])

    async def test_p0_3_router_lock_prevents_concurrent_vault_double_submit_and_mutation_errors(self) -> None:
        adapter, _tr = _make_adapter()
        adapter.remember_chat_type("oc_dm", "dm")
        submitted: list[str] = []
        submit_lock = threading.Lock()

        def _submit(code: str) -> bool:
            time.sleep(0.005)
            with submit_lock:
                submitted.append(code)
            return True

        await adapter.send_vault_code_prompt(
            chat_id="oc_dm",
            site="example.com",
            hint="OTP",
            user_id="ou_owner",
            submit=_submit,
        )
        pid = next(iter(adapter._action_router._vault_codes))

        errors: list[Exception] = []
        barrier = threading.Barrier(6)

        def _worker(idx: int) -> None:
            try:
                barrier.wait()
                if idx < 4:
                    adapter._action_router.handle_action_sync(
                        _cb(
                            clicker="ou_owner",
                            chat_id="oc_dm",
                            value={"hermes_route": "vault_code", "prompt_id": pid},
                            form_value={"vault_code_value": f"12345{idx}"},
                        )
                    )
                else:
                    for i in range(40):
                        adapter._action_router.remember_approval(
                            request_id=f"req_{idx}_{i}",
                            session_key=f"sk_{idx}_{i}",
                            command="ls",
                            chat_id="oc_dm",
                        )
                        adapter._action_router.remember_clarify(f"c_{idx}_{i}", f"m_{i}", "q?", chat_id="oc_dm")
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=_worker, args=(i,)) for i in range(6)]
        for th in threads:
            th.start()
        for th in threads:
            th.join()

        self.assertEqual(errors, [])
        self.assertEqual(len(submitted), 1, f"Vault code must submit at most once, got {submitted}")


class TestP1ActionsHardening(unittest.IsolatedAsyncioTestCase):
    async def test_p1_1_approval_cross_chat_session_fallback_request_id_type_and_choice_validation(self) -> None:
        adapter, _tr = _make_adapter()
        adapter.remember_chat_type("oc_dm_1", "dm")
        adapter.remember_chat_type("oc_dm_2", "dm")
        adapter._action_router.remember_approval(
            request_id="req_strict",
            session_key="sk_strict",
            command="rm -rf /tmp/x",
            chat_id="oc_dm_1",
        )

        # 1. Non-scalar request_id rejected cleanly without TypeError
        bad_req = adapter._action_router.handle_action_sync(
            _cb(
                chat_id="oc_dm_1",
                value={"hermes_route": "approval", "request_id": ["unhashable"], "session_key": "sk_strict", "choice": "once"},
            )
        )
        self.assertEqual(bad_req.toast.type, "warning")
        self.assertIsNone(bad_req.card)

        # 2. Omitting request_id in a different chat is STILL blocked via session_key -> chat_id map
        with patch("hermes_feishu_card2.card_actions.resolve_gateway_approval_card") as mock_res:
            cross_chat = adapter._action_router.handle_action_sync(
                _cb(
                    chat_id="oc_dm_2",
                    value={"hermes_route": "approval", "session_key": "sk_strict", "choice": "once"},
                )
            )
            self.assertEqual(cross_chat.toast.type, "warning")
            self.assertIsNone(cross_chat.card)
            mock_res.assert_not_called()

        # 3. Empty chat_id rejected even when approval entry is unknown
        empty_chat = adapter._action_router.handle_action_sync(
            _cb(
                chat_id="",
                value={"hermes_route": "approval", "request_id": "req_missing", "session_key": "sk_missing", "choice": "once"},
            )
        )
        self.assertEqual(empty_chat.toast.type, "warning")
        self.assertIsNone(empty_chat.card)

        # 4. Invalid choice rejected without resolving
        with patch("hermes_feishu_card2.card_actions.resolve_gateway_approval_card") as mock_res:
            bad_choice = adapter._action_router.handle_action_sync(
                _cb(
                    chat_id="oc_dm_1",
                    value={"hermes_route": "approval", "request_id": "req_strict", "session_key": "sk_strict", "choice": "approve_everything"},
                )
            )
            self.assertEqual(bad_choice.toast.type, "warning")
            self.assertIsNone(bad_choice.card)
            mock_res.assert_not_called()

        # 5. Uppercase/whitespace " DENY " normalizes to "deny" -> red denied card
        with (
            patch("hermes_feishu_card2.card_actions.approval_refusal", return_value=None),
            patch("hermes_feishu_card2.card_actions.resolve_gateway_approval_card", return_value=1) as mock_res,
        ):
            deny_resp = adapter._action_router.handle_action_sync(
                _cb(
                    chat_id="oc_dm_1",
                    value={"hermes_route": "approval", "request_id": "req_strict", "session_key": "sk_strict", "choice": " DENY "},
                )
            )
            self.assertEqual(mock_res.call_args.args[1], "deny")
            self.assertEqual(deny_resp.card.data["header"]["template"], "red")

    async def test_p1_2_slash_confirm_replay_empty_id_and_loop_unavailable(self) -> None:
        adapter, tr = _make_adapter()
        adapter.remember_chat_type("oc_dm", "dm")

        with (
            patch("hermes_feishu_card2.card_actions.slash_confirm_refusal", return_value=None),
            patch("hermes_feishu_card2.card_actions.resolve_slash_confirm", new=AsyncMock(return_value="OK")) as mock_res,
        ):
            await adapter.send_slash_confirm("oc_dm", "Reload", "Reload?", "sk_sc", "cfm_replay")

            # Without _main_loop -> refuses with warning toast, keeps state intact
            no_loop = adapter._action_router.handle_action_sync(
                _cb(
                    chat_id="oc_dm",
                    value={"hermes_route": "slash_confirm", "confirm_id": "cfm_replay", "session_key": "sk_sc", "choice": "once"},
                )
            )
            self.assertEqual(no_loop.toast.type, "warning")
            self.assertIsNone(no_loop.card)
            self.assertIn("cfm_replay", adapter._action_router._slash_confirms)

            # With _main_loop -> first click succeeds
            adapter._main_loop = asyncio.get_running_loop()
            first = adapter._action_router.handle_action_sync(
                _cb(
                    chat_id="oc_dm",
                    value={"hermes_route": "slash_confirm", "confirm_id": "cfm_replay", "session_key": "sk_sc", "choice": "once"},
                )
            )
            self.assertEqual(first.toast.type, "success")
            await asyncio.sleep(0.03)
            self.assertEqual(mock_res.await_count, 1)

            # Replay click with session_key present -> toast only (the card keeps its result), never re-invokes resolve
            replay = adapter._action_router.handle_action_sync(
                _cb(
                    chat_id="oc_dm",
                    value={"hermes_route": "slash_confirm", "confirm_id": "cfm_replay", "session_key": "sk_sc", "choice": "once"},
                )
            )
            self.assertEqual(replay.toast.type, "warning")
            self.assertIsNone(replay.card)
            await asyncio.sleep(0.03)
            self.assertEqual(mock_res.await_count, 1)

            # Empty confirm_id rejected even when session_key is non-empty
            empty_id = adapter._action_router.handle_action_sync(
                _cb(
                    chat_id="oc_dm",
                    value={"hermes_route": "slash_confirm", "confirm_id": "", "session_key": "sk_sc", "choice": "once"},
                )
            )
            self.assertEqual(empty_id.toast.type, "warning")
            self.assertEqual(mock_res.await_count, 1)

    async def test_p1_3_update_prompt_cold_start_dm_recovery_with_group_allowlist(self) -> None:
        # group_allowed_chats is set AND _chat_types cache is EMPTY (post-restart cold start)
        adapter, _tr = _make_adapter(
            extra={
                "app_id": "cli_upd",
                "app_secret": "sec_upd",
                "allowed_users": ["ou_owner"],
                "group_allowed_chats": ["oc_only_group"],
            }
        )
        self.assertFalse(adapter.has_cached_chat_type("oc_dm_after_restart"))

        with tempfile.TemporaryDirectory() as td:
            home = Path(td)
            (home / ".update_pending.json").write_text(
                json.dumps({"platform": "feishu_card2", "chat_id": "oc_dm_after_restart"}),
                encoding="utf-8",
            )
            with (
                patch("hermes_feishu_card2.card_actions.update_prompt_refusal", return_value=None),
                patch("hermes_constants.get_hermes_home", return_value=home),
            ):
                # Unauthorized user is still rejected
                stranger = adapter._action_router.handle_action_sync(
                    _cb(
                        clicker="ou_stranger",
                        chat_id="oc_dm_after_restart",
                        value={"hermes_route": "update_prompt", "prompt_id": "upd_1", "answer": "y"},
                    )
                )
                self.assertEqual(stranger.toast.type, "warning")
                self.assertFalse((home / ".update_response").exists())

                # Authorized DM owner recovers cleanly despite group_allowed_chats
                ok = adapter._action_router.handle_action_sync(
                    _cb(
                        clicker="ou_owner",
                        chat_id="oc_dm_after_restart",
                        value={"hermes_route": "update_prompt", "prompt_id": "upd_1", "answer": "y"},
                    )
                )
                self.assertEqual(ok.toast.type, "success")
                self.assertEqual((home / ".update_response").read_text(encoding="utf-8"), "y")

            # Explicit chat_type="group" in .update_pending.json still enforces group_allowed_chats
            (home / ".update_response").unlink()
            (home / ".update_pending.json").write_text(
                json.dumps({"platform": "feishu_card2", "chat_id": "oc_unallowed_grp", "chat_type": "group"}),
                encoding="utf-8",
            )
            with (
                patch("hermes_feishu_card2.card_actions.update_prompt_refusal", return_value=None),
                patch("hermes_constants.get_hermes_home", return_value=home),
            ):
                denied_grp = adapter._action_router.handle_action_sync(
                    _cb(
                        clicker="ou_owner",
                        chat_id="oc_unallowed_grp",
                        value={"hermes_route": "update_prompt", "prompt_id": "upd_2", "answer": "y"},
                    )
                )
                self.assertEqual(denied_grp.toast.type, "warning")
                self.assertFalse((home / ".update_response").exists())

    async def test_p1_7_clarify_mark_awaiting_failure_empty_single_and_expired_eviction(self) -> None:
        adapter, _tr = _make_adapter()
        adapter.remember_chat_type("oc_dm", "dm")
        await adapter.send_clarify("oc_dm", "Question?", ["A", "B"], "clr_1", "sk_c1")

        # 1. mark_awaiting_text returns False -> retired card + warning toast + cache evicted
        with (
            patch("hermes_feishu_card2.card_actions.clarify_refusal", return_value=None),
            patch("hermes_feishu_card2.card_actions.get_pending", return_value=types.SimpleNamespace(question="Question?")),
            patch("hermes_feishu_card2.card_actions.mark_awaiting_text", return_value=False),
        ):
            resp = adapter._action_router.handle_action_sync(
                _cb(chat_id="oc_dm", value={"hermes_route": "clarify", "clarify_id": "clr_1", "mode": "custom_text"})
            )
            self.assertEqual(resp.toast.type, "warning")
            self.assertEqual(resp.card.data["header"]["template"], "grey")
            self.assertIsNone(adapter._action_router.get_clarify_message("clr_1"))

        # 2. Empty single-choice payload rejected without calling resolve_gateway_clarify
        await adapter.send_clarify("oc_dm", "Question 2?", ["A"], "clr_2", "sk_c2")
        with (
            patch("hermes_feishu_card2.card_actions.clarify_refusal", return_value=None),
            patch("hermes_feishu_card2.card_actions.get_pending", return_value=types.SimpleNamespace(question="Question 2?")),
            patch("hermes_feishu_card2.card_actions.resolve_gateway_clarify") as mock_res,
        ):
            empty_choice = adapter._action_router.handle_action_sync(
                _cb(chat_id="oc_dm", value={"hermes_route": "clarify", "clarify_id": "clr_2", "mode": "single"})
            )
            self.assertEqual(empty_choice.toast.type, "warning")
            self.assertIsNone(empty_choice.card)
            mock_res.assert_not_called()

        # 3. Expired pending is None evicts clarify_id from _clarify_messages
        with (
            patch("hermes_feishu_card2.card_actions.clarify_refusal", return_value=None),
            patch("hermes_feishu_card2.card_actions.get_pending", return_value=None),
        ):
            exp = adapter._action_router.handle_action_sync(
                _cb(chat_id="oc_dm", value={"hermes_route": "clarify", "clarify_id": "clr_2", "mode": "single", "choice_label": "A"})
            )
            self.assertEqual(exp.toast.type, "warning")
            self.assertIsNone(adapter._action_router.get_clarify_message("clr_2"))

    async def test_p1_8_picker_and_slash_confirm_patch_error_card_on_async_exception(self) -> None:
        adapter, tr = _make_adapter()
        adapter._main_loop = asyncio.get_running_loop()
        adapter.remember_chat_type("oc_dm", "dm")

        async def _boom(*_args):
            raise RuntimeError("backend failed")

        # Register picker without state.message_id so open_message_id fallback is verified
        state = ActivePickerState(
            picker_id="cp_err",
            kind="choice",
            chat_id="oc_dm",
            title="Pick",
            on_selected=_boom,
            choices=[{"value": "v1", "label": "Label 1"}],
            message_id="",
        )
        adapter._action_router.register_picker(state)

        with patch("hermes_feishu_card2.card_actions.picker_refusal", return_value=None):
            resp = adapter._action_router.handle_action_sync(
                _cb(
                    chat_id="oc_dm",
                    message_id="om_fallback_mid",
                    value={"hermes_route": "picker", "picker_id": "cp_err", "action_kind": "select", "value": "v1"},
                )
            )
            self.assertEqual(resp.toast.type, "success")
            await asyncio.sleep(0.03)

        tr.patch_message.assert_awaited_once()
        self.assertEqual(tr.patch_message.await_args.args[0], "om_fallback_mid")
        self.assertIn("Failed to apply selection", tr.patch_message.await_args.args[1])

        # Same error patch verification for slash_confirm
        tr.patch_message.reset_mock()
        with (
            patch("hermes_feishu_card2.card_actions.slash_confirm_refusal", return_value=None),
            patch("hermes_feishu_card2.card_actions.resolve_slash_confirm", new=AsyncMock(side_effect=RuntimeError("boom"))),
        ):
            await adapter.send_slash_confirm("oc_dm", "Reload", "Reload?", "sk_err", "cfm_err")
            resp2 = adapter._action_router.handle_action_sync(
                _cb(
                    chat_id="oc_dm",
                    value={"hermes_route": "slash_confirm", "confirm_id": "cfm_err", "session_key": "sk_err", "choice": "once"},
                )
            )
            self.assertEqual(resp2.toast.type, "success")
            await asyncio.sleep(0.03)
        tr.patch_message.assert_awaited_once()
        self.assertIn("Failed to execute confirmation", tr.patch_message.await_args.args[1])

        # Picker without open main loop does NOT pop state
        adapter._main_loop = None
        state2 = ActivePickerState(
            picker_id="cp_noloop",
            kind="choice",
            chat_id="oc_dm",
            title="Pick",
            on_selected=_boom,
            choices=[{"value": "v1", "label": "Label 1"}],
        )
        adapter._action_router.register_picker(state2)
        with patch("hermes_feishu_card2.card_actions.picker_refusal", return_value=None):
            res_noloop = adapter._action_router.handle_action_sync(
                _cb(
                    chat_id="oc_dm",
                    value={"hermes_route": "picker", "picker_id": "cp_noloop", "action_kind": "select", "value": "v1"},
                )
            )
            self.assertEqual(res_noloop.toast.type, "warning")
            self.assertIsNone(res_noloop.card)
            self.assertIn("cp_noloop", adapter._action_router._pickers)


class TestCardBuilderBudgetSanitizationAndI18n(unittest.TestCase):
    def test_p0_4_form_submit_buttons_omit_legacy_action_type(self) -> None:
        clarify = build_clarify_card("clr_f", "Pick", ["A", "B"], multi_select=True)
        clarify_form = next(el for el in clarify["body"]["elements"] if el.get("tag") == "form")
        clarify_btn = clarify_form["elements"][-1]
        self.assertEqual(clarify_btn["form_action_type"], "submit")
        self.assertNotIn("action_type", clarify_btn)

        vault = build_vault_code_card(prompt_id="vc_f", site="github.com", hint="OTP")
        vault_btn = vault["body"]["elements"][1]["elements"][1]
        self.assertEqual(vault_btn["form_action_type"], "submit")
        self.assertNotIn("action_type", vault_btn)

    def test_p1_4_interactive_and_resolved_cards_respect_28kb_budget_and_close_fences(self) -> None:
        huge_cmd = "echo start\n" + ("echo ```backticks``` " + ("x" * 200) + "\n") * 220
        apr = build_approval_card(huge_cmd, "desc " * 1000, session_key="sk_big", request_id="req_big")
        self.assertLessEqual(measure_card_envelope_bytes(apr), MAX_CARD_BYTES)
        apr_md = apr["body"]["elements"][0]["content"]
        self.assertIn("truncated", apr_md)
        self.assertIsNone(_open_fence_state_at(apr_md))

        apr_res = build_approval_resolved_card(huge_cmd, "Allow Once", "ou_1")
        self.assertLessEqual(measure_card_envelope_bytes(apr_res), MAX_CARD_BYTES)
        self.assertIsNone(_open_fence_state_at(apr_res["body"]["elements"][0]["content"]))

        huge_md = "```python\n" + ("val = 1234567890\n" * 2500) + "```"
        clr = build_clarify_card("clr_big", huge_md, ["A", "B"])
        self.assertLessEqual(measure_card_envelope_bytes(clr), MAX_CARD_BYTES)
        self.assertIsNone(_open_fence_state_at(clr["body"]["elements"][0]["content"]))

        clr_res = build_clarify_resolved_card(huge_md, huge_md, "ou_1")
        self.assertLessEqual(measure_card_envelope_bytes(clr_res), MAX_CARD_BYTES)

        sc = build_slash_confirm_card(confirm_id="c1", session_key="s1", title="Big", message=huge_md)
        self.assertLessEqual(measure_card_envelope_bytes(sc), MAX_CARD_BYTES)
        self.assertIsNone(_open_fence_state_at(sc["body"]["elements"][0]["content"]))

        sc_res = build_slash_confirm_resolved_card(title="Big", decision_label="Approve Once", actor_id="ou_1", result_text=huge_md)
        self.assertLessEqual(measure_card_envelope_bytes(sc_res), MAX_CARD_BYTES)
        self.assertIsNone(_open_fence_state_at(sc_res["body"]["elements"][0]["content"]))

        upd = build_update_prompt_card(prompt_id="u1", prompt_text=huge_md, default="y")
        self.assertLessEqual(measure_card_envelope_bytes(upd), MAX_CARD_BYTES)
        self.assertIsNone(_open_fence_state_at(upd["body"]["elements"][0]["content"]))

    def test_p1_5_markdown_sanitization_in_thinking_panel_vault_code_and_clarify_resolved(self) -> None:
        table = "| ColA | ColB |\n| --- | --- |\n| 1 | 2 |"
        panel = build_thinking_panel_element(thinking_text=table, tools_text=table)
        self.assertIn("```text", panel["elements"][0]["content"])
        self.assertIn("```text", panel["elements"][2]["content"])

        vc = build_vault_code_card(
            prompt_id="vc_sec",
            site="evil.com`\n[phish](https://bad)",
            hint="Click [here](https://evil.example) <font color='red'>URGENT</font> ```bash",
        )
        vc_md = vc["body"]["elements"][0]["content"]
        self.assertNotIn("[here](https://evil.example)", vc_md)
        self.assertNotIn("<font color='red'>", vc_md)
        self.assertNotIn("&lt;", vc_md)
        self.assertNotIn("evil.com`\n", vc_md)

        vc_res = build_vault_code_resolved_card(site="evil.com`\nnext", accepted=True)
        self.assertNotIn("evil.com`\n", vc_res["body"]["elements"][0]["content"])

        many_tables = "\n\n".join(f"| K{i} | V{i} |\n| --- | --- |\n| a | b |" for i in range(6))
        clr_res = build_clarify_resolved_card(many_tables, many_tables, "ou_1")
        # Clarify Q/A is untrusted text: table pipes are escaped, so no table (or table budget) can render.
        self.assertNotIn("| --- |", clr_res["body"]["elements"][0]["content"])
        self.assertIn("\\| --- \\|", clr_res["body"]["elements"][0]["content"])

    def test_p1_6_clarify_multi_select_deduplicates_option_values(self) -> None:
        prefix = "x" * 120
        choices = [
            {"label": "Same", "value": "dup"},
            {"label": "Same", "value": "dup"},
            {"label": "Long A", "value": prefix + "_A"},
            {"label": "Long B", "value": prefix + "_B"},
        ]
        card = build_clarify_card("clr_dedup", "Pick:", choices, multi_select=True)
        import json as _json
        toggles = _json.dumps(card, ensure_ascii=False).count('"tag": "checker"')
        self.assertEqual(toggles, 3)
        from hermes_feishu_card2.card_builder import normalize_clarify_multi_options
        options, _vmap = normalize_clarify_multi_options(choices)
        vals = [o["value"] for o in options]
        self.assertEqual(len(vals), len(set(vals)), f"Option values must be unique: {vals}")
        self.assertTrue(all(len(v) <= 120 for v in vals))

    def test_p2_1_picker_ttl_expiration(self) -> None:
        adapter, _tr = _make_adapter()
        adapter.remember_chat_type("oc_dm", "dm")
        expired_state = ActivePickerState(
            picker_id="cp_old",
            kind="choice",
            chat_id="oc_dm",
            title="Old",
            on_selected=AsyncMock(),
            choices=[{"value": "a", "label": "A"}],
            expires_at=time.monotonic() - 5.0,
        )
        adapter._action_router._pickers["cp_old"] = expired_state
        resp = adapter._action_router.handle_action_sync(
            _cb(
                chat_id="oc_dm",
                value={"hermes_route": "picker", "picker_id": "cp_old", "action_kind": "select", "value": "a"},
            )
        )
        self.assertEqual(resp.toast.type, "warning")
        self.assertNotIn("cp_old", adapter._action_router._pickers)

    def test_p2_2_and_p2_3_summaries_titles_and_i18n_hardening(self) -> None:
        stream_card = build_streaming_card(summary_text="   ")
        self.assertTrue(stream_card["config"]["summary"]["content"].strip())

        static_card = build_static_card("Body", summary="   ")
        self.assertNotIn("summary", static_card["config"])

        cron_card = build_cron_card("Report", "## **Heading** [link](https://example.com)")
        self.assertNotIn("##", cron_card["config"]["summary"]["content"])
        self.assertNotIn("**", cron_card["config"]["summary"]["content"])
        self.assertIn("Heading link", cron_card["config"]["summary"]["content"])

        cp_card = build_choice_picker_card(picker_id="cp_blank", title="   ", choices=[{"value": "", "label": ""}])
        self.assertEqual(cp_card["header"]["title"]["content"], "Please Select")
        self.assertEqual(cp_card["body"]["elements"][0]["content"], "Please Select")
        first_btn = cp_card["body"]["elements"][1]["columns"][0]["elements"][0]
        self.assertTrue(first_btn["text"]["content"].strip())

        # i18n zh localization & format safety
        self.assertEqual(t("approval_command_unknown", "zh"), "(未知命令)")
        self.assertEqual(t("approval_command_placeholder", "zh"), "(命令)")
        self.assertEqual(get_approval_choice_label(" ONCE ", "zh"), "允许一次")
        # Missing/bad kwargs must never crash t()
        self.assertIsInstance(t("approval_result_toast", "en", wrong_key="x"), str)

        # Missing actor_id / site use localized i18n fallbacks in zh (no hardcoded 'unknown')
        zh_apr = build_approval_resolved_card("ls", "允许一次", "", lang="zh")
        self.assertIn("`用户`", zh_apr["body"]["elements"][0]["content"])
        zh_vc = build_vault_code_card(prompt_id="vc_zh", site="", lang="zh")
        self.assertIn("`未知站点`", zh_vc["body"]["elements"][0]["content"])
        zh_upd = build_update_prompt_resolved_card(answer="y", actor_id="", lang="zh")
        self.assertIn("`用户`", zh_upd["body"]["elements"][0]["content"])


if __name__ == "__main__":
    unittest.main()
