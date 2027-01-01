"""Shared harness: a stateful fake CardKit server driven by the real ``GatewayStreamConsumer``."""
from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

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
from gateway.stream_consumer import GatewayStreamConsumer, StreamConsumerConfig  # noqa: E402
from hermes_feishu_card2.adapter import FeishuCard2Adapter  # noqa: E402
from hermes_feishu_card2.card_stream import CardStreamSession  # noqa: E402
from hermes_feishu_card2.transport import FeishuApiResult  # noqa: E402

CREATE = "POST cards"
PUT_CONTENT = "PUT cards/:card_id/elements/:element_id/content"
PATCH_ELEMENT = "PATCH cards/:card_id/elements/:element_id"
POST_ELEMENTS = "POST cards/:card_id/elements"
SETTINGS = "PATCH cards/:card_id/settings"


class ServerTransport:
    """Applies each write to an in-memory card first, then (optionally) delays the response."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str | None]] = []
        self.cards: dict[str, dict] = {}
        self.sequences: dict[str, list[int]] = {}  # accepted writes only
        self.msgs: list[tuple[str, str]] = []
        self.delay: dict[str, float] = {}
        # kind -> error code (always fails) or list of codes (consumed one per call)
        self.fail: dict[str, object] = {}

    def ensure_client(self):
        return MagicMock()

    async def probe_bot_info_raw(self):
        return {"open_id": "ou_bot", "app_name": "Harness"}

    def start_ws(self, *_a, **_k):
        pass

    def stop_ws(self):
        pass

    def _injected(self, kind: str):
        queued = self.fail.get(kind)
        if isinstance(queued, list):
            return queued.pop(0) if queued else None
        return queued

    async def request_json(self, method, uri, *, body=None, paths=None, queries=None):
        kind = method + " " + uri.replace("/open-apis/cardkit/v1/", "")
        element_id = (paths or {}).get("element_id")
        self.calls.append((kind, element_id))
        code = self._injected(kind)
        if code:
            await asyncio.sleep(self.delay.get(kind, 0))
            return FeishuApiResult(ok=False, code=code, msg=f"injected {code}")
        result = FeishuApiResult(ok=True, code=0)
        if kind == CREATE:
            card_id = f"c{len(self.cards) + 1}"
            card = json.loads(body["data"])
            self.cards[card_id] = {
                "els": {e.get("element_id"): e for e in card["body"]["elements"]},
                "streaming": True,
            }
            result = FeishuApiResult(ok=True, code=0, data={"card_id": card_id})
        else:
            card = self.cards[paths["card_id"]]
            els = card["els"]
            if body and "sequence" in body:
                self.sequences.setdefault(paths["card_id"], []).append(body["sequence"])
            if kind == PUT_CONTENT:
                els.setdefault(element_id, {})["content"] = body["content"]
            elif kind == SETTINGS:
                card["streaming"] = json.loads(body["settings"])["config"]["streaming_mode"]
            elif kind == POST_ELEMENTS:
                for element in json.loads(body["elements"]):
                    if element["element_id"] in els:
                        result = FeishuApiResult(ok=False, code=300305, msg="duplicate element_id")
                    else:
                        els[element["element_id"]] = element
            elif method == "DELETE":
                els.pop(element_id, None)
            elif method == "PUT":
                els[element_id] = json.loads(body["element"])
            elif kind == PATCH_ELEMENT:
                els.setdefault(element_id, {}).update(json.loads(body["partial_element"]))
        await asyncio.sleep(self.delay.get(kind, 0))
        return result

    async def send_message(self, receive_id, msg_type, content, **_kw):
        self.msgs.append((msg_type, content))
        return FeishuApiResult(ok=True, code=0, data={"message_id": f"om_{len(self.msgs)}"})

    async def reply_message(self, anchor, msg_type, content, **_kw):
        return await self.send_message(anchor, msg_type, content)

    async def patch_message(self, message_id, content):
        return FeishuApiResult(ok=True, code=0, data={"message_id": message_id})

    async def delete_message(self, message_id):
        return FeishuApiResult(ok=True, code=0, data={})

    # -- what the user can see ------------------------------------------------
    def body(self, card_id: str) -> str:
        return self.cards[card_id]["els"].get("md_body", {}).get("content", "")

    def static_and_text_messages(self) -> list[str]:
        out = []
        for msg_type, content in self.msgs:
            data = json.loads(content)
            if data.get("type") == "card":
                continue
            if msg_type == "text":
                out.append(data["text"])
                continue
            elements = data.get("body", data).get("elements", [])
            out.append("\n".join(e.get("content", "") for e in elements))
        return out

    def visible(self) -> list[str]:
        return [self.body(c) for c in self.cards] + self.static_and_text_messages()


async def make_adapter(case, **settings):
    transport = ServerTransport()
    config = PlatformConfig(enabled=True, extra={"app_id": "cli_h", "app_secret": "sec_h"})
    overrides = {"throttle_ms": 0, "resolve_user_names": False, **settings}
    adapter = FeishuCard2Adapter(
        config, get_plugin_config=lambda k, d=None: overrides.get(k, d), transport=transport
    )
    adapter._acquire_platform_lock = MagicMock(return_value=True)
    adapter._release_platform_lock = MagicMock()
    adapter.handle_message = AsyncMock()
    await adapter.connect()
    case.addAsyncCleanup(adapter.disconnect)
    return adapter, transport


def make_session(transport, **kwargs) -> CardStreamSession:
    kwargs.setdefault("throttle_ms", 0)
    kwargs.setdefault("thinking_throttle_ms", 0)
    kwargs.setdefault("qps_limit", 1000)
    return CardStreamSession(transport=transport, chat_id="oc_x", **kwargs)


class Turn:
    """One gateway turn: the real consumer plus run_turn's "send the final if unconfirmed" rule."""

    def __init__(self, adapter, *, streaming: bool = True, reply_to: str = "om_q") -> None:
        config = StreamConsumerConfig(
            edit_interval=0.05, buffer_threshold=40, cursor=" ▉", transport="auto", chat_type="dm"
        )
        self.adapter = adapter
        self.reply_to = reply_to
        self.consumer = GatewayStreamConsumer(adapter, "oc_x", config, initial_reply_to_id=reply_to)
        self.consumer.stream_deltas_enabled = streaming
        self.task = asyncio.create_task(self.consumer.run())

    async def settle(self, seconds: float = 0.15) -> None:
        await asyncio.sleep(seconds)

    @property
    def session(self):
        return next(iter(self.adapter._stream_manager._sessions.values()), None)

    async def finish(self, final: str) -> None:
        self.consumer.finish(final)
        await asyncio.wait_for(self.task, 10)
        consumer = self.consumer
        confirmed = (consumer.final_response_sent or consumer.final_content_delivered) and (
            consumer.delivered_final_matches(final) is not False
        )
        if not confirmed:
            await self.adapter.send("oc_x", final, reply_to=self.reply_to, metadata={"notify": True})
        await asyncio.sleep(0.1)
