"""Feishu / Lark SDK transport wrapper (REST + CardKit v1 + WebSocket long connection).

All ``lark_oapi`` imports are kept inside runtime helpers/methods so importing
the plugin package for manifest validation or config checks remains lightweight.
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Any, Callable, Optional

from .config import DEFAULT_LANGUAGE
from .i18n import t

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class FeishuApiResult:
    """Normalized result from a Feishu OpenAPI or CardKit REST call."""

    ok: bool
    code: int = 0
    msg: str = ""
    data: dict[str, Any] = None  # type: ignore[assignment]
    log_id: str = ""

    def __post_init__(self) -> None:
        if self.data is None:
            object.__setattr__(self, "data", {})


def _import_lark() -> Any:
    import lark_oapi as lark
    return lark


def resolve_lark_domain(domain: str, lark_mod: Any) -> str:
    """Map logical domain token ('feishu' | 'lark') or URL to lark_oapi domain."""
    normalized = str(domain or "feishu").strip().lower()
    if normalized == "lark":
        return str(getattr(lark_mod, "LARK_DOMAIN", "https://open.larksuite.com"))
    if normalized == "feishu":
        return str(getattr(lark_mod, "FEISHU_DOMAIN", "https://open.feishu.cn"))
    if normalized.startswith(("https://", "http://")):
        return str(domain).rstrip("/")
    return str(getattr(lark_mod, "FEISHU_DOMAIN", "https://open.feishu.cn"))


def parse_raw_response_payload(resp: Any) -> dict[str, Any]:
    """Decode BaseResponse.raw.content JSON safely."""
    raw = getattr(resp, "raw", None)
    content = getattr(raw, "content", None)
    if not content:
        return {}
    if isinstance(content, (bytes, bytearray)):
        text = content.decode("utf-8", errors="replace")
    else:
        text = str(content)
    try:
        loaded = json.loads(text)
    except (TypeError, ValueError):
        return {}
    return loaded if isinstance(loaded, dict) else {}


def normalize_base_response(resp: Any) -> FeishuApiResult:
    """Convert any lark_oapi BaseResponse into FeishuApiResult."""
    payload = parse_raw_response_payload(resp)
    success_fn = getattr(resp, "success", None)
    ok = bool(success_fn()) if callable(success_fn) else int(getattr(resp, "code", -1) or 0) == 0
    code = int(getattr(resp, "code", payload.get("code", 0 if ok else -1)) or 0)
    msg = str(getattr(resp, "msg", payload.get("msg", "")) or "")
    data = payload.get("data")
    if not isinstance(data, dict):
        data = {}
        inner = getattr(resp, "data", None)
        if inner is not None:
            for key in ("message_id", "card_id", "chat_id", "name", "chat_type", "image_key", "file_key", "items"):
                val = getattr(inner, key, None)
                if val is not None:
                    data[key] = val
    log_id = ""
    get_log_id = getattr(resp, "get_log_id", None)
    if callable(get_log_id):
        try:
            log_id = str(get_log_id() or "")
        except Exception:
            log_id = ""
    return FeishuApiResult(ok=ok, code=code, msg=msg, data=data, log_id=log_id)


class FeishuTransport:
    """Thin async wrapper over persistent Keep-Alive httpx pool + lark_oapi WS/media client."""

    def __init__(
        self,
        app_id: str,
        app_secret: str,
        domain: str = "feishu",
        *,
        client: Any = None,
        http_client: Any = None,
        language_getter: Optional[Callable[[], str]] = None,
    ) -> None:
        self.app_id = app_id
        self.app_secret = app_secret
        self.domain = domain
        self._custom_client = client
        self._client = client
        self._http_client = http_client
        self._custom_http_client = http_client is not None
        self._language_getter = language_getter
        self._tenant_token: str = ""
        self._token_expires_at: float = 0.0
        self._token_lock: Optional[asyncio.Lock] = None
        self._token_lock_loop: Optional[asyncio.AbstractEventLoop] = None
        self._ws_client: Any = None
        self._ws_thread: Optional[threading.Thread] = None
        self._ws_loop: Optional[asyncio.AbstractEventLoop] = None
        self._ws_stop_event = threading.Event()
        self._lock = threading.Lock()

    def _resolve_base_url(self) -> str:
        normalized = str(self.domain or "feishu").strip().lower()
        if normalized == "lark":
            return "https://open.larksuite.com"
        if normalized == "feishu":
            return "https://open.feishu.cn"
        if normalized.startswith(("https://", "http://")):
            return str(self.domain).rstrip("/")
        return "https://open.feishu.cn"

    def ensure_client(self) -> Any:
        if self._client is not None:
            return self._client
        lark = _import_lark()
        domain_url = resolve_lark_domain(self.domain, lark)
        self._client = (
            lark.Client.builder()
            .app_id(self.app_id)
            .app_secret(self.app_secret)
            .domain(domain_url)
            .log_level(lark.LogLevel.WARNING)
            .build()
        )
        return self._client

    def _ensure_http_client(self) -> Any:
        if self._http_client is not None and not getattr(self._http_client, "is_closed", False):
            return self._http_client
        import httpx

        self._http_client = httpx.AsyncClient(
            timeout=httpx.Timeout(12.0, connect=5.0),
            limits=httpx.Limits(max_connections=20, max_keepalive_connections=10),
        )
        return self._http_client

    def _get_token_lock(self) -> asyncio.Lock:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None
        if self._token_lock is None or self._token_lock_loop is not loop:
            self._token_lock = asyncio.Lock()
            self._token_lock_loop = loop
        return self._token_lock

    async def _get_tenant_access_token(self, *, force_refresh: bool = False) -> str:
        if not force_refresh and self._tenant_token and time.monotonic() < self._token_expires_at:
            return self._tenant_token
        async with self._get_token_lock():
            if not force_refresh and self._tenant_token and time.monotonic() < self._token_expires_at:
                return self._tenant_token
            http = self._ensure_http_client()
            url = f"{self._resolve_base_url()}/open-apis/auth/v3/tenant_access_token/internal"
            resp = await http.post(
                url,
                json={"app_id": self.app_id, "app_secret": self.app_secret},
            )
            try:
                payload = resp.json() if resp.content else {}
            except (TypeError, ValueError):
                payload = {}
            token = str(payload.get("tenant_access_token") or "") if isinstance(payload, dict) else ""
            if not token:
                code = payload.get("code", resp.status_code) if isinstance(payload, dict) else resp.status_code
                msg = payload.get("msg", "failed to obtain tenant_access_token") if isinstance(payload, dict) else "auth error"
                raise RuntimeError(f"Feishu tenant_access_token error {code}: {msg}")
            expire_s = int(payload.get("expire", 7200) or 7200)
            self._tenant_token = token
            self._token_expires_at = time.monotonic() + max(60, expire_s - 300)
            return token

    async def aclose(self) -> None:
        """Close the persistent httpx AsyncClient pool."""
        http = self._http_client
        self._http_client = None
        if http is not None and not self._custom_http_client and not getattr(http, "is_closed", False):
            try:
                await http.aclose()
            except Exception as exc:
                logger.debug("Error closing httpx AsyncClient: %s", exc)

    @staticmethod
    def _format_uri(uri: str, paths: Optional[dict[str, str]]) -> str:
        resolved = uri
        if paths:
            for k, v in paths.items():
                resolved = resolved.replace(f":{k}", str(v))
        return resolved

    async def _request_json_pooled(
        self,
        method: str,
        uri: str,
        *,
        body: Optional[dict[str, Any]] = None,
        paths: Optional[dict[str, str]] = None,
        queries: Optional[list[tuple[str, str]]] = None,
    ) -> FeishuApiResult:
        url = f"{self._resolve_base_url()}{self._format_uri(uri, paths)}"
        http = self._ensure_http_client()
        for attempt in range(2):
            token = await self._get_tenant_access_token(force_refresh=(attempt > 0))
            resp = await http.request(
                method.upper(),
                url,
                headers={"Authorization": f"Bearer {token}"},
                params=queries or None,
                json=body,
            )
            try:
                payload = resp.json() if resp.content else {}
            except (TypeError, ValueError):
                payload = {}
            if not isinstance(payload, dict):
                payload = {}
            code = int(payload.get("code", 0 if 200 <= resp.status_code < 300 else resp.status_code) or 0)
            msg = str(payload.get("msg") or "")
            # Refresh expired/invalid tenant token once automatically.
            if attempt == 0 and code in {99991663, 99991668, 99991661}:
                continue
            data = payload.get("data")
            if not isinstance(data, dict):
                data = {}
            if "bot" in payload and isinstance(payload["bot"], dict) and "bot" not in data:
                data["bot"] = payload["bot"]
            log_id = str(resp.headers.get("x-tt-logid") or "")
            ok = code == 0 and 200 <= resp.status_code < 300
            return FeishuApiResult(ok=ok, code=code, msg=msg, data=data, log_id=log_id)
        return FeishuApiResult(ok=False, code=-1, msg="unexpected retry exhaustion")

    async def request_json(
        self,
        method: str,
        uri: str,
        *,
        body: Optional[dict[str, Any]] = None,
        paths: Optional[dict[str, str]] = None,
        queries: Optional[list[tuple[str, str]]] = None,
    ) -> FeishuApiResult:
        """Execute an arbitrary tenant-authenticated Feishu/CardKit REST API call."""
        if self._custom_client is None:
            return await self._request_json_pooled(
                method,
                uri,
                body=body,
                paths=paths,
                queries=queries,
            )

        lark = _import_lark()
        client = self.ensure_client()
        http_method = getattr(lark.HttpMethod, method.upper())
        builder = (
            lark.BaseRequest.builder()
            .http_method(http_method)
            .uri(uri)
            .token_types({lark.AccessTokenType.TENANT})
        )
        if paths:
            builder = builder.paths(paths)
        if queries:
            builder = builder.queries(queries)
        if body is not None:
            builder = builder.body(body)
        req = builder.build()
        if hasattr(client, "arequest"):
            resp = await client.arequest(req)
        else:
            resp = await asyncio.to_thread(client.request, req)
        return normalize_base_response(resp)

    async def probe_bot_info(self) -> Optional[dict[str, str]]:
        """Fetch bot open_id and display name via /open-apis/bot/v3/info."""
        try:
            res = await self.request_json("GET", "/open-apis/bot/v3/info")
        except Exception as exc:
            logger.debug("Bot info probe failed: %s", exc)
            return None
        if not res.ok:
            logger.debug("Bot info probe returned code=%s msg=%s", res.code, res.msg)
            return None
        bot = res.data.get("bot") if isinstance(res.data.get("bot"), dict) else None
        if bot is None:
            return None
        return {
            "open_id": str(bot.get("open_id") or ""),
            "app_name": str(bot.get("app_name") or ""),
        }

    async def probe_bot_info_raw(self) -> Optional[dict[str, str]]:
        """Fetch bot info handling top-level `bot` JSON field (bot/v3/info returns {code, msg, bot})."""
        if self._custom_client is None:
            return await self.probe_bot_info()
        lark = _import_lark()
        client = self.ensure_client()
        req = (
            lark.BaseRequest.builder()
            .http_method(lark.HttpMethod.GET)
            .uri("/open-apis/bot/v3/info")
            .token_types({lark.AccessTokenType.TENANT})
            .build()
        )
        try:
            resp = await (client.arequest(req) if hasattr(client, "arequest") else asyncio.to_thread(client.request, req))
        except Exception as exc:
            logger.debug("Bot info probe failed: %s", exc)
            return None
        payload = parse_raw_response_payload(resp)
        bot = payload.get("bot")
        if not isinstance(bot, dict):
            return None
        return {
            "open_id": str(bot.get("open_id") or ""),
            "app_name": str(bot.get("app_name") or ""),
        }

    async def send_message(
        self,
        receive_id: str,
        msg_type: str,
        content: str,
        *,
        receive_id_type: str = "chat_id",
        req_uuid: Optional[str] = None,
    ) -> FeishuApiResult:
        """Send a new message via POST /open-apis/im/v1/messages."""
        return await self.request_json(
            "POST",
            "/open-apis/im/v1/messages",
            queries=[("receive_id_type", receive_id_type)],
            body={
                "receive_id": receive_id,
                "msg_type": msg_type,
                "content": content,
                "uuid": req_uuid or str(uuid.uuid4()),
            },
        )

    async def reply_message(
        self,
        message_id: str,
        msg_type: str,
        content: str,
        *,
        reply_in_thread: bool = False,
        req_uuid: Optional[str] = None,
    ) -> FeishuApiResult:
        """Reply to a message via POST /open-apis/im/v1/messages/:message_id/reply."""
        body: dict[str, Any] = {
            "msg_type": msg_type,
            "content": content,
            "uuid": req_uuid or str(uuid.uuid4()),
        }
        if reply_in_thread:
            body["reply_in_thread"] = True
        return await self.request_json(
            "POST",
            "/open-apis/im/v1/messages/:message_id/reply",
            paths={"message_id": message_id},
            body=body,
        )

    async def patch_message(self, message_id: str, content: str) -> FeishuApiResult:
        """Update an existing interactive card message via PATCH /open-apis/im/v1/messages/:message_id."""
        return await self.request_json(
            "PATCH",
            "/open-apis/im/v1/messages/:message_id",
            paths={"message_id": message_id},
            body={"content": content},
        )

    async def delete_message(self, message_id: str) -> FeishuApiResult:
        """Recall/delete an existing message via DELETE /open-apis/im/v1/messages/:message_id."""
        return await self.request_json(
            "DELETE",
            "/open-apis/im/v1/messages/:message_id",
            paths={"message_id": message_id},
        )

    async def get_chat_info(self, chat_id: str) -> FeishuApiResult:
        """Fetch chat metadata via GET /open-apis/im/v1/chats/:chat_id."""
        return await self.request_json(
            "GET",
            "/open-apis/im/v1/chats/:chat_id",
            paths={"chat_id": chat_id},
        )

    async def get_message(
        self,
        message_id: str,
        *,
        card_msg_content_type: Optional[str] = "user_card_content",
    ) -> FeishuApiResult:
        """Fetch a message (including merge_forward children) via GET /open-apis/im/v1/messages/:message_id."""
        queries = [("card_msg_content_type", card_msg_content_type)] if card_msg_content_type else None
        return await self.request_json(
            "GET",
            "/open-apis/im/v1/messages/:message_id",
            paths={"message_id": message_id},
            queries=queries,
        )

    def start_ws(
        self,
        main_loop: asyncio.AbstractEventLoop,
        on_message: Callable[[Any], Any],
        on_card_action: Optional[Callable[[Any], Any]] = None,
    ) -> None:
        """Start lark_oapi WebSocket client in a dedicated background daemon thread."""
        with self._lock:
            if self._ws_thread is not None and self._ws_thread.is_alive():
                return
            self._ws_stop_event.clear()

        lark = _import_lark()
        domain_url = resolve_lark_domain(self.domain, lark)

        def _handle_msg_sync(data: Any) -> None:
            if main_loop.is_closed():
                return
            asyncio.run_coroutine_threadsafe(on_message(data), main_loop)

        def _handle_card_sync(data: Any) -> Any:
            from lark_oapi.event.callback.model.p2_card_action_trigger import (
                CallBackToast,
                P2CardActionTriggerResponse,
            )

            if on_card_action is None or main_loop.is_closed():
                return P2CardActionTriggerResponse({})
            try:
                res = on_card_action(data)
                if asyncio.iscoroutine(res):
                    fut = asyncio.run_coroutine_threadsafe(res, main_loop)
                    out = fut.result(timeout=2.6)
                else:
                    out = res
                if isinstance(out, P2CardActionTriggerResponse):
                    return out
                return P2CardActionTriggerResponse(out if isinstance(out, dict) else {})
            except Exception as exc:
                logger.warning("Card action callback handler error: %s", exc, exc_info=True)
                resp = P2CardActionTriggerResponse({})
                toast = CallBackToast()
                toast.type = "warning"
                lang = self._language_getter() if callable(self._language_getter) else DEFAULT_LANGUAGE
                toast.content = t("callback_timeout_error", lang)
                resp.toast = toast
                return resp

        builder = lark.EventDispatcherHandler.builder("", "").register_p2_im_message_receive_v1(_handle_msg_sync)
        if on_card_action is not None:
            builder = builder.register_p2_card_action_trigger(_handle_card_sync)
        handler = builder.build()

        ws_client = lark.ws.Client(
            self.app_id,
            self.app_secret,
            event_handler=handler,
            log_level=lark.LogLevel.WARNING,
            domain=domain_url,
            auto_reconnect=True,
        )
        self._ws_client = ws_client

        def _run_ws() -> None:
            ws_loop = asyncio.new_event_loop()
            asyncio.set_event_loop(ws_loop)
            self._ws_loop = ws_loop
            try:
                import lark_oapi.ws.client as ws_client_mod
                ws_client_mod.loop = ws_loop
            except Exception:
                pass
            try:
                ws_client.start()
            except Exception as exc:
                if not self._ws_stop_event.is_set():
                    logger.warning("Feishu WS client stopped with error: %s", exc)
            finally:
                try:
                    ws_loop.close()
                except Exception:
                    pass

        thread = threading.Thread(target=_run_ws, name=f"feishu-card2-ws-{self.app_id[:8]}", daemon=True)
        self._ws_thread = thread
        thread.start()

    def stop_ws(self) -> None:
        """Signal the background WS client to stop cleanly."""
        self._ws_stop_event.set()
        ws_client = self._ws_client
        ws_loop = self._ws_loop
        if ws_client is not None:
            try:
                setattr(ws_client, "_auto_reconnect", False)
            except Exception:
                pass
            disconnect_fn = getattr(ws_client, "_disconnect", None)
            if callable(disconnect_fn) and ws_loop is not None and not ws_loop.is_closed():
                try:
                    asyncio.run_coroutine_threadsafe(disconnect_fn(), ws_loop)
                except Exception:
                    pass
        if ws_loop is not None and not ws_loop.is_closed():
            try:
                ws_loop.call_soon_threadsafe(ws_loop.stop)
            except Exception:
                pass
        if self._ws_thread is not None and self._ws_thread.is_alive():
            self._ws_thread.join(timeout=2.0)
        self._ws_thread = None
        self._ws_client = None
        self._ws_loop = None
