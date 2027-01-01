"""Child process for ``test_stop_card_owner``: the card Stop button against a real ``GatewayRunner``.

Real: runner, slash access, session keys, plugin discovery, adapter and card stream manager.
Faked: the Feishu transport and the agent turn body (a blocking fake agent in the running slot).
Runs in its own process because the runner binds ``HERMES_HOME`` at import time.

Usage: ``python _stop_host_harness.py <repo_root> <work_dir>``; the last stdout line is JSON.
"""
from __future__ import annotations

import asyncio
import itertools
import json
import os
import shutil
import socket
import subprocess
import sys
import types
from pathlib import Path

REPO_ROOT, BASE = Path(sys.argv[1]), Path(sys.argv[2])
HOME = BASE / "home"
(HOME / "plugins").mkdir(parents=True)
shutil.copytree(REPO_ROOT, HOME / "plugins/feishu-card2", ignore=shutil.ignore_patterns(".git", "tests", "docs"))
for name in list(os.environ):
    if name.startswith(("FEISHU", "GATEWAY_ALLOW", "HERMES_SESSION_")):
        del os.environ[name]
os.environ.update(
    HERMES_HOME=str(HOME),
    HERMES_GATEWAY_LOCK_DIR=str(BASE / "locks"),
    XDG_STATE_HOME=str(BASE / "state"),
    HERMES_DISABLE_LAZY_INSTALLS="1",
)
(HOME / "config.yaml").write_text(json.dumps({"plugins": {"enabled": ["feishu-card2"], "entries": {
    "feishu-card2": {"settings": {"resolve_user_names": False, "processing_reactions": False}}}}}))


def _offline(*_a, **_k):
    raise OSError("blocked in test")


class _NoPopen(subprocess.Popen):
    def __init__(self, *_a, **_k):
        raise OSError("blocked in test")


socket.getaddrinfo = _offline
subprocess.Popen = _NoPopen

import hermes_bootstrap  # noqa: E402,F401
from gateway.config import GatewayConfig, Platform, PlatformConfig  # noqa: E402
from gateway.run import GatewayRunner  # noqa: E402
from gateway.session_context import set_session_vars  # noqa: E402
from hermes_cli.plugins import discover_plugins  # noqa: E402

CHAT = "oc_g"
_ids = itertools.count(1)
ns = types.SimpleNamespace


class _Res:
    def __init__(self, data):
        self.ok, self.code, self.msg, self.data = True, 0, "", data


class FakeTransport:
    sent: list = []

    def __init__(self, *_a, **_k):
        pass

    def ensure_client(self):
        pass

    async def probe_bot_info_raw(self):
        return {"open_id": "ou_bot", "app_name": "B"}

    def start_ws(self, *_a, **_k):
        pass

    def stop_ws(self):
        pass

    def __getattr__(self, name):
        async def call(*a, **k):
            n = next(_ids)
            FakeTransport.sent.append((name, a, k))
            return _Res({"card_id": f"card{n}", "message_id": f"om_out{n}", "items": []})

        return call


class FakeAgent:
    def __init__(self, who):
        self.session_id = "sid_" + who
        self.stopped = asyncio.Event()
        self.done = asyncio.Event()

    def interrupt(self, *_a, **_k):
        self.stopped.set()

    hard_interrupt = interrupt

    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)
        return lambda *a, **k: None


async def scenario(name, *, extra=None, running, clicker, owner="ou_bob", thread=None, ctype="group",
                   per_user=True, thread_per_user=False, forget_initiator=False):
    FakeTransport.sent.clear()
    platform = Platform("feishu_card2")
    pc = PlatformConfig(enabled=True, extra={
        "app_id": "cli_x", "app_secret": "s", "allowed_users": ["ou_bob", "ou_alice", "ou_carol"],
        "group_sessions_per_user": per_user, "thread_sessions_per_user": thread_per_user, **(extra or {})})
    runner = GatewayRunner(GatewayConfig(
        platforms={platform: pc}, sessions_dir=BASE / "sessions" / name,
        group_sessions_per_user=per_user, thread_sessions_per_user=thread_per_user))
    adapter = runner._create_adapter(platform, pc)
    sys.modules[type(adapter).__module__].FeishuTransport = FakeTransport
    runner.adapters[platform] = adapter
    runner._wire_adapter_handlers(adapter)
    adapter.gateway_runner = runner
    assert await adapter.connect()
    runner._running = True
    agents, cards = {}, {}

    async def turn(event, source, quick_key, generation):
        who = source.user_id
        agent = agents[who] = FakeAgent(who)
        runner._session_state(quick_key).turn.agent = agent
        set_session_vars(platform="feishu_card2", chat_id=source.chat_id, user_id=who,
                         session_key=quick_key, message_id=event.message_id)
        await adapter._stream_manager.handle_stream_frame(
            f"working for {who}", chat_id=source.chat_id, reply_to=event.message_id,
            thread_id=source.thread_id, turn_id="t_" + who)
        cards[who] = adapter._stream_manager._turn_sessions["t_" + who]
        await agent.done.wait()

    runner._handle_message_with_agent = turn
    for who in running:
        mid = f"om_{name}_{who}"
        await adapter._on_ws_message(ns(header=ns(event_id="ev" + mid), event=ns(
            sender=ns(sender_type="user", sender_id=ns(open_id=who)),
            message=ns(message_id=mid, chat_id=CHAT, chat_type=ctype, message_type="text",
                       content=json.dumps({"text": "go"}),
                       mentions=[ns(key="@_user_1", name="Bot", id=ns(open_id="ou_bot"))],
                       root_id=thread, parent_id=thread, thread_id=None))))
        for _ in range(200):
            if who in cards:
                break
            await asyncio.sleep(0.02)
    card = cards[owner]
    await asyncio.sleep(0.2)
    if forget_initiator:
        card.initiator_id = None
    FakeTransport.sent.clear()
    resp = adapter._on_card_action(ns(event=ns(
        operator=ns(open_id=clicker),
        context=ns(open_chat_id=CHAT, open_message_id=card.card_message_id),
        action=ns(tag="button", name="", option=None, form_value=None,
                  value={"hermes_route": "stream_stop", "chat_id": CHAT, "thread_id": card.thread_id or ""}))))
    await asyncio.sleep(0.6)
    delivered = json.dumps([[n, a, k] for n, a, k in FakeTransport.sent], default=str, ensure_ascii=False)
    result = {
        "toast": resp.toast.content,
        "stopped": sorted(who for who, agent in agents.items() if agent.stopped.is_set()),
        "open_cards": sorted(who for who, c in cards.items() if c.state.name != "CLOSED"),
        "running": sorted(agents),
        "refusal_delivered": "admin-only" in delivered,
        # The host must never read ``user_id_alt`` as the identity it authorizes.
        "alt_grants_access": runner._is_user_authorized(
            adapter.build_source(chat_id=CHAT, chat_type="group", user_id="ou_stranger", user_id_alt="ou_bob")),
    }
    gated = extra or {}
    if "group_allow_admin_from" in gated and "group_user_allowed_commands" not in gated:
        probe = adapter.build_source(chat_id=CHAT, chat_type="group", user_id="ou_carol", user_id_alt="ou_alice")
        result["alt_grants_command"] = runner._check_slash_access(probe, "stop") is None
    for agent in agents.values():
        agent.done.set()
    await asyncio.sleep(0.1)
    return result


async def main():
    discover_plugins()
    admin = {"group_allow_admin_from": ["ou_alice"]}
    specs = {
        "admin_busy": dict(extra=admin, running=["ou_bob", "ou_alice", "ou_carol"], clicker="ou_alice"),
        "admin_idle": dict(extra=admin, running=["ou_bob", "ou_carol"], clicker="ou_alice"),
        "self_ungated": dict(running=["ou_bob", "ou_carol"], clicker="ou_bob"),
        "self_refused": dict(extra=admin, running=["ou_bob", "ou_carol"], clicker="ou_bob"),
        "self_allowed": dict(extra={**admin, "group_user_allowed_commands": ["stop"]},
                             running=["ou_bob", "ou_carol"], clicker="ou_bob"),
        "shared_group": dict(extra=admin, running=["ou_bob"], clicker="ou_alice", per_user=False),
        "topic_admin": dict(extra=admin, running=["ou_bob"], clicker="ou_alice", thread="om_root1", ctype="topic"),
        "topic_per_user": dict(extra=admin, running=["ou_bob", "ou_carol"], clicker="ou_alice",
                               thread="om_root1", ctype="topic", thread_per_user=True),
        "dm_self": dict(running=["ou_bob"], clicker="ou_bob", ctype="p2p"),
        "dm_refused": dict(extra={"allow_admin_from": ["ou_alice"]}, running=["ou_bob"], clicker="ou_bob",
                           ctype="p2p"),
        "unknown_owner": dict(extra=admin, running=["ou_bob", "ou_carol"], clicker="ou_alice",
                              forget_initiator=True),
    }
    return {name: await scenario(name, **spec) for name, spec in specs.items()}


results = asyncio.run(main())
print(json.dumps(results), flush=True)
os._exit(0)
