"""Tests for Batch 2 #2: embedded Stop button on active CardKit streaming cards."""

from __future__ import annotations

import asyncio
import json
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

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

from gateway.config import PlatformConfig
from gateway.platforms.event import MessageType

from hermes_feishu_card2.adapter import FeishuCard2Adapter
from hermes_feishu_card2.card_builder import EL_STOP_BAR
from hermes_feishu_card2.card_stream import StreamState
from hermes_feishu_card2.transport import FeishuApiResult


def _make_recording_transport() -> tuple[MagicMock, list[tuple[str, str, dict, dict]]]:
    calls: list[tuple[str, str, dict, dict]] = []

    async def _req(method, uri, *, body=None, paths=None, queries=None):
        calls.append((method, uri, dict(body or {}), dict(paths or {})))
        if uri.endswith("/cards"):
            return FeishuApiResult(ok=True, code=0, data={"card_id": "card_stop_1"})
        return FeishuApiResult(ok=True, code=0, data={})

    tr = MagicMock()
    tr.request_json = AsyncMock(side_effect=_req)
    tr.send_message = AsyncMock(
        return_value=FeishuApiResult(ok=True, code=0, data={"message_id": "om_stream_stop_1"})
    )
    tr.reply_message = AsyncMock(
        return_value=FeishuApiResult(ok=True, code=0, data={"message_id": "om_stream_stop_1"})
    )
    return tr, calls


def _make_adapter(
    *,
    show_stop_button: bool = True,
) -> tuple[FeishuCard2Adapter, list[tuple[str, str, dict, dict]]]:
    tr, calls = _make_recording_transport()
    cfg = PlatformConfig(
        enabled=True,
        extra={
            "app_id": "cli_stop",
            "app_secret": "sec_stop",
            "allowed_users": ["ou_owner"],
        },
    )
    settings = {"show_stop_button": show_stop_button, "throttle_ms": 0}
    adapter = FeishuCard2Adapter(
        cfg,
        get_plugin_config=lambda k, d=None: settings.get(k, d),
        transport=tr,
    )
    adapter.remember_chat_type("oc_dm", "dm")
    adapter.handle_message = AsyncMock()
    return adapter, calls


def _stop_cb(*, clicker: str, chat_id: str, thread_id: str = "") -> types.SimpleNamespace:
    return types.SimpleNamespace(
        event=types.SimpleNamespace(
            operator=types.SimpleNamespace(open_id=clicker),
            context=types.SimpleNamespace(open_chat_id=chat_id, open_message_id="om_stream_stop_1"),
            action=types.SimpleNamespace(
                tag="button",
                name="stop_btn",
                value={"hermes_route": "stream_stop", "chat_id": chat_id, "thread_id": thread_id},
                form_value=None,
            ),
        )
    )


class TestStreamingStopButton(unittest.IsolatedAsyncioTestCase):
    async def test_stop_button_embedded_during_streaming_and_deleted_on_finalize(self) -> None:
        adapter, calls = _make_adapter(show_stop_button=True)

        self.assertTrue(await adapter.send_stream_frame("Generating answer...", finalize=False, chat_id="oc_dm"))
        create_calls = [body for m, u, body, _p in calls if m == "POST" and u.endswith("/cards")]
        self.assertEqual(len(create_calls), 1)
        created_card = json.loads(create_calls[0]["data"])
        el_ids = [el["element_id"] for el in created_card["body"]["elements"]]
        self.assertIn(EL_STOP_BAR, el_ids)
        stop_bar = next(el for el in created_card["body"]["elements"] if el["element_id"] == EL_STOP_BAR)
        stop_col = stop_bar["columns"][0]
        stop_btn = stop_col["elements"][0]
        self.assertEqual(stop_col["horizontal_align"], "right")
        self.assertEqual(stop_btn["type"], "default")
        self.assertEqual(stop_btn["size"], "tiny")
        self.assertNotIn("⏹", stop_btn["text"]["content"])

        # Finalize must cleanly delete EL_STOP_BAR
        self.assertTrue(await adapter.send_stream_frame("Generating answer... Done.", finalize=True, chat_id="oc_dm"))
        deleted_ids = [
            p.get("element_id")
            for m, u, _b, p in calls
            if m == "DELETE" and "/elements/" in u
        ]
        self.assertIn(EL_STOP_BAR, deleted_ids)

    async def test_stop_button_disabled_via_setting(self) -> None:
        adapter, calls = _make_adapter(show_stop_button=False)
        self.assertTrue(await adapter.send_stream_frame("Quiet card", finalize=False, chat_id="oc_dm"))
        created_card = json.loads(
            [body for m, u, body, _p in calls if m == "POST" and u.endswith("/cards")][0]["data"]
        )
        el_ids = [el["element_id"] for el in created_card["body"]["elements"]]
        self.assertNotIn(EL_STOP_BAR, el_ids)

    async def test_stop_button_click_enforces_authz_and_aborts_active_stream(self) -> None:
        adapter, calls = _make_adapter(show_stop_button=True)
        adapter._main_loop = asyncio.get_running_loop()

        async def _host_stop(evt):  # the host closes the card of an accepted /stop through this hook
            await adapter.interrupt_session_activity("", evt.source.chat_id)

        adapter.handle_message.side_effect = _host_stop

        self.assertTrue(await adapter.send_stream_frame("Long running output", finalize=False, chat_id="oc_dm"))
        sess = adapter._stream_manager._sessions[("oc_dm", "")]
        self.assertEqual(sess.state, StreamState.STREAMING)

        # Unauthorized user blocked
        unauth = adapter._action_router.handle_action_sync(_stop_cb(clicker="ou_stranger", chat_id="oc_dm"))
        self.assertEqual(unauth.toast.type, "warning")
        await asyncio.sleep(0.03)
        self.assertEqual(sess.state, StreamState.STREAMING)
        adapter.handle_message.assert_not_awaited()

        # Authorized user aborts stream and dispatches /stop
        resp = adapter._action_router.handle_action_sync(_stop_cb(clicker="ou_owner", chat_id="oc_dm"))
        self.assertEqual(resp.toast.type, "info")
        self.assertIsNone(resp.card)
        await asyncio.sleep(0.05)

        adapter.handle_message.assert_awaited_once()
        stop_evt = adapter.handle_message.await_args.args[0]
        self.assertEqual(stop_evt.text, "/stop")
        self.assertEqual(stop_evt.message_type, MessageType.COMMAND)
        self.assertTrue(stop_evt.allow_gateway_control)
        self.assertEqual(sess.state, StreamState.CLOSED)
        deleted_ids = [
            p.get("element_id")
            for m, u, _b, p in calls
            if m == "DELETE" and "/elements/" in u
        ]
        self.assertIn(EL_STOP_BAR, deleted_ids)

        # Clicking again after already closed returns "already finished" without dispatching /stop again
        adapter.handle_message.reset_mock()
        after = adapter._action_router.handle_action_sync(_stop_cb(clicker="ou_owner", chat_id="oc_dm"))
        self.assertEqual(after.toast.type, "info")
        await asyncio.sleep(0.03)
        adapter.handle_message.assert_not_awaited()


class TestStopOnCardWhoseTurnIsOver(unittest.IsolatedAsyncioTestCase):
    """``/stop`` for a session with no running turn makes the host stop every run in the chat."""

    async def _card(self, *, running: bool):
        adapter, _calls = _make_adapter()
        adapter._main_loop = asyncio.get_running_loop()
        self.assertTrue(await adapter.send_stream_frame("output", finalize=False, chat_id="oc_dm"))
        sess = adapter._stream_manager._sessions[("oc_dm", "")]
        source = adapter._action_router._build_event_source(
            chat_id="oc_dm", chat_type="dm", user_id="ou_owner", thread_id=None, message_id="m"
        )
        sess._owner_session_key = adapter._source_session_key(source)
        sess.initiator_id = "ou_owner"
        other = "agent:main:feishu_card2:group:oc_dm:ou_other"
        adapter._active_sessions[sess._owner_session_key if running else other] = asyncio.Event()
        return adapter, sess

    async def _click(self, adapter):
        resp = adapter._action_router.handle_action_sync(_stop_cb(clicker="ou_owner", chat_id="oc_dm"))
        await asyncio.sleep(0.05)
        return resp

    async def test_leftover_card_is_closed_without_dispatching_stop(self) -> None:
        adapter, sess = await self._card(running=False)
        await self._click(adapter)
        adapter.handle_message.assert_not_awaited()
        self.assertEqual(sess.state, StreamState.CLOSED)

    async def test_card_parked_for_its_final_answer_is_left_to_finish(self) -> None:
        adapter, sess = await self._card(running=False)
        adapter._stream_manager._pending_final_cards[("oc_dm", "")] = sess
        await self._click(adapter)
        adapter.handle_message.assert_not_awaited()
        self.assertEqual(sess.state, StreamState.STREAMING)

    async def test_running_turn_still_gets_stop(self) -> None:
        adapter, _sess = await self._card(running=True)
        await self._click(adapter)
        adapter.handle_message.assert_awaited_once()

    async def test_drained_turn_in_runner_running_agents_is_not_killed_as_leftover(self) -> None:
        # Drained / session_authority turns may not be in adapter._active_sessions, but are in runner._running_agents.
        adapter, sess = await self._card(running=False)
        adapter.gateway_runner = types.SimpleNamespace(
            _running_agents={sess._owner_session_key: object()},
            _profile_name_for_source=lambda *_a, **_k: None,
        )
        await self._click(adapter)
        adapter.handle_message.assert_awaited_once()

    async def test_resumed_turn_matched_by_bound_session_id_is_not_killed_as_leftover(self) -> None:
        adapter, sess = await self._card(running=False)
        adapter._stream_manager._registry.bind_session_id("sid_resumed", sess)
        adapter.gateway_runner = types.SimpleNamespace(
            _running_agents={"agent:main:feishu_card2:resumed_key": types.SimpleNamespace(session_id="sid_resumed")},
            _profile_name_for_source=lambda *_a, **_k: None,
        )
        await self._click(adapter)
        adapter.handle_message.assert_awaited_once()

    async def test_empty_active_sessions_without_runner_fails_open(self) -> None:
        # Replacement delivery adapter with empty _active_sessions and no runner._running_agents must not kill live card.
        adapter, _sess = await self._card(running=False)
        adapter._active_sessions.clear()
        await self._click(adapter)
        adapter.handle_message.assert_awaited_once()

    async def test_toctou_turn_finishing_before_main_loop_dispatch_does_not_send_stop(self) -> None:
        adapter, sess = await self._card(running=True)
        # Click while running -> scheduled on main loop; turn finishes before loop runs _trigger_stop.
        resp = adapter._action_router.handle_action_sync(_stop_cb(clicker="ou_owner", chat_id="oc_dm"))
        self.assertEqual(resp.toast.type, "info")
        adapter._active_sessions.pop(sess._owner_session_key, None)
        adapter._active_sessions["agent:main:feishu_card2:group:oc_dm:ou_other"] = asyncio.Event()
        await asyncio.sleep(0.05)
        adapter.handle_message.assert_not_awaited()
        self.assertEqual(sess.state, StreamState.CLOSED)


if __name__ == "__main__":
    unittest.main()
