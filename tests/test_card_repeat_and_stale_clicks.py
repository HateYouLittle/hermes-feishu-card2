"""Repeat clicks keep the settled card, and DM cards clicked after a restart read as expired."""
from __future__ import annotations

import asyncio
import json
import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

REPO_ROOT = Path(__file__).resolve().parents[1]
if "hermes_feishu_card2" not in sys.modules:
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "hermes_feishu_card2",
        REPO_ROOT / "__init__.py",
        submodule_search_locations=[str(REPO_ROOT)],
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules["hermes_feishu_card2"] = mod
    spec.loader.exec_module(mod)

from approval import slash_confirm
from gateway.config import PlatformConfig

from hermes_feishu_card2.adapter import FeishuCard2Adapter
from hermes_feishu_card2.i18n import t
from hermes_feishu_card2.transport import FeishuApiResult


def _adapter(**extra) -> tuple[FeishuCard2Adapter, MagicMock]:
    ok = FeishuApiResult(ok=True, code=0, data={"message_id": "om_card"})
    tr = MagicMock()
    tr.send_message = AsyncMock(return_value=ok)
    tr.reply_message = AsyncMock(return_value=ok)
    tr.patch_message = AsyncMock(return_value=ok)
    cfg = PlatformConfig(enabled=True, extra={"app_id": "cli_r", "app_secret": "s", **extra})
    return FeishuCard2Adapter(cfg, get_plugin_config=lambda _k, d=None: d, transport=tr), tr


def _click(adapter, value: dict, *, clicker: str = "ou_owner", chat_id: str = "oc_dm", form: dict | None = None):
    return adapter._action_router.handle_action_sync(types.SimpleNamespace(event=types.SimpleNamespace(
        operator=types.SimpleNamespace(open_id=clicker),
        context=types.SimpleNamespace(open_chat_id=chat_id, open_message_id="om_card"),
        action=types.SimpleNamespace(tag="button", name="act", value=value, form_value=form),
    )))


class _IsolatedHome(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)
        env = patch.dict(os.environ, {"HERMES_HOME": tmp.name})
        env.start()
        self.addCleanup(env.stop)
        for name in [n for n in os.environ if n.startswith("FEISHU")]:
            del os.environ[name]


class TestRepeatClicks(_IsolatedHome):
    async def asyncSetUp(self) -> None:
        self.adapter, self.transport = _adapter(allowed_users=["ou_owner"])
        self.adapter._main_loop = asyncio.get_running_loop()
        self.adapter.remember_chat_type("oc_dm", "dm")

    async def test_slash_confirm_keeps_the_result_card(self) -> None:
        ran: list[str] = []

        async def handler(choice: str) -> str:
            ran.append(choice)
            return "reload done"

        slash_confirm.register("sk_rep", "cfm_rep", "reload-mcp", handler, authority={})
        self.addCleanup(slash_confirm.clear, "sk_rep")
        await self.adapter.send_slash_confirm("oc_dm", "Reload", "Reload?", "sk_rep", "cfm_rep")
        value = {"hermes_route": "slash_confirm", "confirm_id": "cfm_rep", "choice": "once"}

        self.assertIsNotNone(_click(self.adapter, value).card)
        await asyncio.sleep(0.05)
        self.assertIn("reload done", self.transport.patch_message.await_args.args[1])
        again = _click(self.adapter, value)

        self.assertIsNone(again.card, "a repeat click must not replace the patched result")
        self.assertEqual(again.toast.content, t("slash_confirm_expired_toast", "en"))
        self.assertEqual(ran, ["once"])

    async def test_vault_code_replays_the_submitted_card(self) -> None:
        got: list[str] = []
        await self.adapter.send_vault_code_prompt(
            "oc_dm", "x.com", "", user_id="ou_owner", submit=lambda code: got.append(code) or True)
        prompt_id = next(iter(self.adapter._action_router._vault_codes))
        value = {"hermes_route": "vault_code", "prompt_id": prompt_id}
        form = {"vault_code_value": "123456"}

        first = _click(self.adapter, value, form=form)
        again = _click(self.adapter, value, form=form)

        self.assertEqual(again.card.data, first.card.data)
        self.assertEqual(got, ["123456"])

    async def test_update_prompt_is_answered_once(self) -> None:
        response = self.home / ".update_response"
        (self.home / ".update_pending.json").write_text(
            json.dumps({"platform": "feishu_card2", "chat_id": "oc_dm", "chat_type": "dm"}), encoding="utf-8")
        self.adapter._action_router.register_update_prompt("upd_1", "oc_dm")
        value = {"hermes_route": "update_prompt", "prompt_id": "upd_1", "answer": "y"}

        self.assertIsNotNone(_click(self.adapter, value).card)
        response.unlink()  # the updater consumed the answer
        again = _click(self.adapter, value)

        self.assertFalse(response.exists(), "the old card must not answer the next prompt")
        self.assertIsNone(again.card)
        self.assertEqual(again.toast.type, "warning")

        # Still so once a newer prompt is up: the answered card keeps showing its answer.
        self.adapter._action_router.register_update_prompt("upd_2", "oc_dm")
        self.assertIsNone(_click(self.adapter, value).card)
        self.assertFalse(response.exists())


class TestClicksAfterRestart(_IsolatedHome):
    """A fresh adapter: no card state, and the chat's type is not cached yet."""

    ROUTES = (
        {"hermes_route": "approval", "request_id": "gone", "session_key": "sk_gone", "choice": "once"},
        {"hermes_route": "clarify", "clarify_id": "gone", "choice_index": 0},
        {"hermes_route": "picker", "picker_id": "gone", "action_kind": "select", "value": "x"},
        {"hermes_route": "slash_confirm", "confirm_id": "gone", "choice": "once"},
        {"hermes_route": "vault_code", "prompt_id": "gone"},
        {"hermes_route": "update_prompt", "prompt_id": "gone", "answer": "y"},
        {"hermes_route": "stream_stop", "chat_id": "oc_cold"},
    )

    async def test_dm_user_is_told_the_card_expired(self) -> None:
        adapter, _tr = _adapter(allow_all_users=True)
        for value in self.ROUTES:
            with self.subTest(value["hermes_route"]):
                resp = _click(adapter, value, clicker="ou_guest", chat_id="oc_cold")
                self.assertEqual(resp.toast.content, t("card_action_stale_toast", "en"))
                self.assertIsNone(resp.card, "nothing may be rewritten for an unadmitted click")

    async def test_refusals_that_are_not_about_a_lost_chat_type_stay_unauthorized(self) -> None:
        unauthorized = t("card_action_unauthorized_toast", "en")
        stranger, _tr = _adapter(allowed_users=["ou_owner"])
        known_group, _tr2 = _adapter(allow_all_users=True)
        known_group.remember_chat_type("oc_cold", "group")
        for value in self.ROUTES:
            if value["hermes_route"] == "approval":
                continue  # the host words approval refusals itself
            with self.subTest(value["hermes_route"]):
                for adapter in (stranger, known_group):
                    resp = _click(adapter, value, clicker="ou_guest", chat_id="oc_cold")
                    self.assertEqual(resp.toast.content, unauthorized)


    async def test_live_card_in_uncached_group_reports_unauthorized_not_stale(self) -> None:
        adapter, _tr = _adapter(allow_all_users=True)
        adapter._main_loop = asyncio.get_running_loop()
        await adapter.send_vault_code_prompt(
            "oc_uncached_grp", "x.com", "", user_id="ou_owner", submit=lambda _code: True
        )
        prompt_id = next(iter(adapter._action_router._vault_codes))
        resp = _click(
            adapter,
            {"hermes_route": "vault_code", "prompt_id": prompt_id},
            clicker="ou_guest",
            chat_id="oc_uncached_grp",
            form={"vault_code_value": "123456"},
        )
        self.assertEqual(resp.toast.content, t("card_action_unauthorized_toast", "en"))

    async def test_vault_code_concurrent_pop_race_does_not_overwrite_settled_card(self) -> None:
        adapter, _tr = _adapter(allowed_users=["ou_owner"])
        adapter.remember_chat_type("oc_dm", "dm")
        await adapter.send_vault_code_prompt(
            "oc_dm", "x.com", "", user_id="ou_owner", submit=lambda _code: True
        )
        prompt_id = next(iter(adapter._action_router._vault_codes))
        orig_pop = adapter._action_router._vault_codes.pop

        def _simulate_loser_pop(key, default=None):
            orig_pop(key, default)
            return None  # simulate Thread 1 already popped and hasn't cached handled result yet

        with patch.object(adapter._action_router._vault_codes, "pop", side_effect=_simulate_loser_pop):
            resp = _click(
                adapter,
                {"hermes_route": "vault_code", "prompt_id": prompt_id},
                clicker="ou_owner",
                chat_id="oc_dm",
                form={"vault_code_value": "123456"},
            )
        self.assertIsNone(resp.card, "concurrent double-click must not overwrite the settled card")

    async def test_update_prompt_empty_prompt_id_repeat_keeps_card(self) -> None:
        adapter, _tr = _adapter(allowed_users=["ou_owner"])
        adapter.remember_chat_type("oc_dm", "dm")
        response = self.home / ".update_response"
        (self.home / ".update_pending.json").write_text(
            json.dumps({"platform": "feishu_card2", "chat_id": "oc_dm", "chat_type": "dm"}), encoding="utf-8"
        )
        value = {"hermes_route": "update_prompt", "prompt_id": "", "answer": "y"}
        first = _click(adapter, value)
        self.assertIsNotNone(first.card)
        response.unlink()
        again = _click(adapter, value)
        self.assertIsNone(again.card)
        self.assertFalse(response.exists())


if __name__ == "__main__":
    unittest.main()
