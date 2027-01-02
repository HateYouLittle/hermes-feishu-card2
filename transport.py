"""Feishu / Lark SDK transport wrapper (REST + CardKit v1 + WebSocket long connection).

All ``lark_oapi`` imports are kept inside runtime helpers/methods so importing
the plugin package for manifest validation or config checks remains lightweight.
"""

from __future__ import annotations

import asyncio
import contextvars
import http
import inspect
import io
import json
import logging
import re
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Any, Callable, Optional
from urllib.parse import parse_qs, quote, urlparse

from .config import DEFAULT_LANGUAGE, is_allowed_domain_url, normalize_domain
from .i18n import t

logger = logging.getLogger(__name__)

DEFAULT_WS_ENDPOINT_TIMEOUT: tuple[float, float] = (10.0, 30.0)
DEFAULT_SDK_TIMEOUT_S: float = 30.0
_RATE_LIMIT_MAX_RETRIES = 2
_RATE_LIMIT_MAX_DELAY_S = 2.0
_TOKEN_INVALID_CODES = frozenset({99991663, 99991668, 99991661})
_URI_PARAM_RE = re.compile(r":([a-zA-Z_][a-zA-Z0-9_]*)")


def _coerce_int_code(raw: Any, fallback: int) -> int:
    """Safely coerce an API/HTTP code to int without crashing or masking None/bool."""
    if raw is None or isinstance(raw, bool):
        return fallback
    try:
        return int(raw)
    except (TypeError, ValueError, OverflowError):
        return fallback


def _parse_retry_after_delay(headers: Any, rate_retries: int) -> float:
    retry_after_hdr = str(headers.get("retry-after") or "").strip() if headers is not None else ""
    delay_s = 0.5 * rate_retries
    if retry_after_hdr:
        try:
            parsed = float(retry_after_hdr)
            if parsed == parsed:  # guard NaN
                delay_s = max(0.05, min(parsed, _RATE_LIMIT_MAX_DELAY_S))
        except ValueError:
            pass
    return delay_s


def _is_remote_protocol_error(exc: BaseException) -> bool:
    """Return True if ``exc`` is an ``httpx.RemoteProtocolError`` (stale keep-alive connection)."""
    cls = type(exc)
    if cls.__name__ == "RemoteProtocolError" and cls.__module__.startswith(("httpx", "httpcore")):
        return True
    try:
        import httpx

        return isinstance(exc, httpx.RemoteProtocolError)
    except Exception:
        return False


def _schedule_threadsafe_coro(coro: Any, loop: asyncio.AbstractEventLoop, label: str) -> None:
    """Schedule ``coro`` onto ``loop`` from a worker thread with exception logging and close guard."""
    if loop.is_closed():
        if asyncio.iscoroutine(coro):
            coro.close()
        return
    try:
        fut = asyncio.run_coroutine_threadsafe(coro, loop)
    except RuntimeError:
        if asyncio.iscoroutine(coro):
            coro.close()
        return

    def _on_done(done_fut: Any) -> None:
        if done_fut.cancelled():
            return
        try:
            exc = done_fut.exception()
        except Exception:
            return
        if exc is not None:
            logger.warning("[feishu_card2] Unhandled exception in %s: %s", label, exc, exc_info=exc)

    fut.add_done_callback(_on_done)


def _call_ws_connect_kwargs(ws_connect_kwargs_fn: Any, conn_headers: Any) -> dict[str, Any]:
    """Call ``lark_oapi.ws.client._ws_connect_kwargs`` across both 0-arg and 1-arg SDK versions."""
    if not callable(ws_connect_kwargs_fn):
        return {}
    accepts_arg = False
    try:
        sig = inspect.signature(ws_connect_kwargs_fn)
        for param in sig.parameters.values():
            if param.kind in (
                inspect.Parameter.POSITIONAL_ONLY,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                inspect.Parameter.VAR_POSITIONAL,
            ):
                accepts_arg = True
                break
    except (TypeError, ValueError):
        accepts_arg = conn_headers is not None
    if accepts_arg:
        try:
            res = ws_connect_kwargs_fn(conn_headers)
            return res if isinstance(res, dict) else {}
        except TypeError:
            pass
    res = ws_connect_kwargs_fn()
    return res if isinstance(res, dict) else {}


def _build_isolated_ws_client(
    lark_mod: Any,
    *,
    app_id: str,
    app_secret: str,
    event_handler: Any,
    log_level: Any,
    domain: str,
    auto_reconnect: bool = True,
    endpoint_timeout: tuple[float, float] = DEFAULT_WS_ENDPOINT_TIMEOUT,
    stop_event: Optional[threading.Event] = None,
    on_connection_change: Optional[Callable[[bool], None]] = None,
) -> Any:
    """Create a per-instance ``lark.ws.Client`` subclass with isolated loop and HTTP timeout.

    Avoids process-wide rebinding of ``lark_oapi.ws.client.loop`` / ``.requests`` and
    installs zero shared state on ``sys``.
    """
    import requests
    import websockets
    from lark_oapi.core.const import UTF_8
    from lark_oapi.core.json import JSON
    from lark_oapi.core.utils import Strings
    from lark_oapi.ws import client as ws_mod
    from lark_oapi.ws.const import DEVICE_ID, GEN_ENDPOINT_URI, INTERNAL_ERROR, NO_CREDENTIAL, OK, SERVICE_ID, SYSTEM_BUSY
    from lark_oapi.ws.exception import ClientException, ConnectionClosedException, ServerException
    from lark_oapi.ws.model import EndpointResp

    base_cls = lark_mod.ws.Client
    invalid_handshake_exc = getattr(ws_mod, "InvalidHandshake", Exception)
    parse_conn_exc = getattr(ws_mod, "_parse_ws_conn_exception", None)
    build_conn_url = getattr(ws_mod, "build_connection_url", None)
    ws_connect_kwargs_fn = getattr(ws_mod, "_ws_connect_kwargs", None)
    select_fn = getattr(ws_mod, "_select", None)
    extract_aud = getattr(ws_mod, "extract_aud_from_url", None)
    build_proxy_url = getattr(ws_mod, "build_proxy_url", None)
    user_agent_hdr = getattr(ws_mod, "USER_AGENT", "User-Agent")
    x_target_service_hdr = getattr(ws_mod, "X_TARGET_SERVICE", "X-Target-Service")

    class _IsolatedLarkWsClient(base_cls):  # type: ignore[misc,valid-type]
        def __init__(self) -> None:
            super().__init__(
                app_id,
                app_secret,
                event_handler=event_handler,
                log_level=log_level,
                domain=domain,
                auto_reconnect=auto_reconnect,
            )
            self._own_loop: Optional[asyncio.AbstractEventLoop] = None
            self._endpoint_timeout: tuple[float, float] = endpoint_timeout
            self._fatal_event: Optional[asyncio.Event] = None
            self._fatal_exc: Optional[BaseException] = None
            self._stop_event: Optional[threading.Event] = stop_event
            self._stopped_cleanly: bool = False
            self._bg_tasks: set[asyncio.Task[Any]] = set()

        def bind_loop(self, ws_loop: asyncio.AbstractEventLoop) -> None:
            self._own_loop = ws_loop

        def _is_stopping(self) -> bool:
            return self._stopped_cleanly or (self._stop_event is not None and self._stop_event.is_set())

        def _track_task(
            self,
            coro: Any,
            *,
            loop: Optional[asyncio.AbstractEventLoop] = None,
            label: str = "ws_task",
        ) -> asyncio.Task[Any]:
            target_loop = loop or asyncio.get_running_loop()
            task = target_loop.create_task(coro)
            self._bg_tasks.add(task)

            def _on_done(done_task: asyncio.Task[Any]) -> None:
                self._bg_tasks.discard(done_task)
                if done_task.cancelled():
                    return
                try:
                    exc = done_task.exception()
                except Exception:
                    return
                if exc is not None:
                    logger.debug("[feishu_card2] WS task %s exited with error: %s", label, exc)

            task.add_done_callback(_on_done)
            return task

        def request_stop(self) -> None:
            self._stopped_cleanly = True
            self._auto_reconnect = False
            ev = self._fatal_event
            if ev is not None and not ev.is_set():
                ev.set()

        def _signal_fatal(self, exc: BaseException) -> None:
            if self._fatal_exc is None:
                self._fatal_exc = exc
            ev = self._fatal_event
            if ev is not None and not ev.is_set():
                ev.set()

        def _report_connection(self, connected: bool) -> None:
            if on_connection_change is not None and not self._is_stopping():
                on_connection_change(connected)

        async def _reconnect(self) -> None:
            # Wrapped here instead of using the SDK's on_reconnecting/on_reconnected hooks, which
            # not every supported lark-oapi release has.
            self._report_connection(False)
            await super()._reconnect()
            if self._conn is not None:
                self._report_connection(True)

        async def _idle_forever(self) -> None:
            ev = self._fatal_event
            if ev is not None:
                await ev.wait()
                return
            if callable(select_fn):
                await select_fn()
                return
            while True:
                await asyncio.sleep(3600)

        def start(self) -> None:
            ws_loop = self._own_loop
            if ws_loop is None:
                ws_loop = asyncio.new_event_loop()
                asyncio.set_event_loop(ws_loop)
                self._own_loop = ws_loop
            self._fatal_exc = None
            self._stopped_cleanly = False
            self._fatal_event = asyncio.Event()
            if self._is_stopping():
                return
            try:
                ws_loop.run_until_complete(self._connect())
            except ClientException as exc:
                logger.error("[feishu_card2] WS connect failed: %s", exc)
                raise
            except Exception as exc:
                logger.error("[feishu_card2] WS connect failed: %s", exc)
                ws_loop.run_until_complete(self._disconnect())
                if self._auto_reconnect and not self._is_stopping():
                    ws_loop.run_until_complete(self._reconnect())
                elif not self._is_stopping():
                    raise
                else:
                    return

            if self._is_stopping():
                return
            self._track_task(self._ping_loop(), loop=ws_loop, label="ping_loop")
            ws_loop.run_until_complete(self._idle_forever())
            if self._fatal_exc is not None and not self._stopped_cleanly:
                raise self._fatal_exc

        async def _connect(self) -> None:
            if self._conn is not None or self._is_stopping():
                return
            # Fetch endpoint URL before taking _lock so stop_ws/_disconnect is not blocked for up to 30s.
            raw_url = await asyncio.to_thread(self._get_conn_url)
            if self._is_stopping():
                return
            await self._lock.acquire()
            if self._conn is not None or self._is_stopping():
                self._lock.release()
                return
            try:
                conn_host = getattr(self, "_connection_host", None)
                conn_url = build_conn_url(raw_url, conn_host) if callable(build_conn_url) else raw_url
                parsed = urlparse(conn_url)
                query = parse_qs(parsed.query)
                conn_id = query[DEVICE_ID][0]
                service_id = query[SERVICE_ID][0]

                conn_headers = getattr(self, "_connection_headers", None)
                connect_kwargs = _call_ws_connect_kwargs(ws_connect_kwargs_fn, conn_headers)
                conn = await websockets.connect(conn_url, **connect_kwargs)
                if self._is_stopping():
                    try:
                        await conn.close()
                    except Exception:
                        pass
                    return
                self._conn = conn
                self._conn_url = conn_url
                self._conn_id = conn_id
                self._service_id = service_id

                logger.info(
                    "[feishu_card2] WS connected to %s://%s%s (service_id=%s)",
                    parsed.scheme,
                    parsed.netloc,
                    parsed.path,
                    service_id,
                )
                self._track_task(self._receive_message_loop(), label="receive_loop")
            except invalid_handshake_exc as exc:
                if callable(parse_conn_exc):
                    parse_conn_exc(exc)
                raise
            finally:
                self._lock.release()

        async def _receive_message_loop(self) -> None:
            try:
                while True:
                    if self._conn is None:
                        raise ConnectionClosedException("connection is closed")
                    msg = await self._conn.recv()
                    self._track_task(self._handle_message(msg), label="handle_message")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if self._is_stopping():
                    await self._disconnect()
                    return
                logger.error("[feishu_card2] WS receive loop exited: %s", exc)
                await self._disconnect()
                if self._auto_reconnect and not self._is_stopping():
                    try:
                        await self._reconnect()
                    except Exception as rec_exc:
                        if not self._is_stopping():
                            logger.error("[feishu_card2] WS reconnect failed permanently: %s", rec_exc)
                            self._signal_fatal(rec_exc)
                elif not self._is_stopping():
                    self._signal_fatal(exc)

        def _get_conn_url(self) -> str:
            assertion_provider = getattr(self, "_client_assertion_provider", None)
            if Strings.is_empty(self._app_id) or (
                assertion_provider is None and Strings.is_empty(self._app_secret)
            ):
                raise ClientException(
                    NO_CREDENTIAL,
                    "app_id is required and either app_secret or client_assertion_provider is required",
                )

            headers = dict(getattr(self, "_headers", {}) or {})
            headers.update({"locale": "zh"})
            user_agent = getattr(self, "_user_agent", None)
            if user_agent:
                headers[user_agent_hdr] = user_agent

            url = self._domain + GEN_ENDPOINT_URI
            body: dict[str, Any] = {"AppID": self._app_id}
            if assertion_provider is not None and callable(extract_aud):
                aud = extract_aud(self._domain)
                assertion_token = assertion_provider.retrieve_token(aud)
                if assertion_token is None or Strings.is_empty(assertion_token.value):
                    raise ClientException(7101, "client assertion token is empty")
                body["AppSecret"] = ""
                body["ClientAssertion"] = assertion_token.value
                if assertion_token.target_info is not None and callable(build_proxy_url):
                    url = build_proxy_url(assertion_token.target_info, GEN_ENDPOINT_URI)
                    headers[x_target_service_hdr] = aud
            else:
                body["AppSecret"] = self._app_secret

            response = requests.post(
                url,
                headers=headers,
                json=body,
                timeout=self._endpoint_timeout,
                allow_redirects=False,
            )
            if response.status_code != http.HTTPStatus.OK:
                msg = "system busy"
                try:
                    payload = json.loads(str(response.content, UTF_8))
                    msg = payload.get("msg") or msg
                except Exception:
                    pass
                raise ServerException(response.status_code, msg)

            resp = JSON.unmarshal(str(response.content, UTF_8), EndpointResp)
            if resp.code == OK:
                pass
            elif resp.code == SYSTEM_BUSY:
                raise ServerException(resp.code, "system busy")
            elif resp.code == INTERNAL_ERROR:
                raise ServerException(resp.code, resp.msg)
            else:
                raise ClientException(resp.code, resp.msg)

            data = resp.data
            if data is None or not getattr(data, "URL", None):
                raise ServerException(INTERNAL_ERROR, "empty websocket endpoint data")
            if data.ClientConfig is not None:
                self._configure(data.ClientConfig)

            return data.URL

    return _IsolatedLarkWsClient()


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
    """Map logical domain token ('feishu' | 'lark') or HTTPS URL to lark_oapi domain."""
    normalized = normalize_domain(domain)
    if normalized == "lark":
        return str(getattr(lark_mod, "LARK_DOMAIN", "https://open.larksuite.com"))
    if normalized == "feishu":
        return str(getattr(lark_mod, "FEISHU_DOMAIN", "https://open.feishu.cn"))
    return normalized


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
    raw_code = getattr(resp, "code", None)
    if raw_code is None:
        raw_code = payload.get("code")
    success_fn = getattr(resp, "success", None)
    if callable(success_fn):
        ok = bool(success_fn())
    else:
        ok = _coerce_int_code(raw_code, -1) == 0
    code = _coerce_int_code(raw_code, 0 if ok else -1)
    if not ok and code == 0:
        code = -1
    raw_msg = getattr(resp, "msg", None)
    msg = str(raw_msg if raw_msg is not None else (payload.get("msg", "") or ""))
    data = payload.get("data")
    if not isinstance(data, dict):
        data = {}
        inner = getattr(resp, "data", None)
        if inner is not None:
            for key in ("message_id", "card_id", "chat_id", "name", "chat_type", "chat_mode", "image_key", "file_key", "items"):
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
        self._http_client_loop: Optional[asyncio.AbstractEventLoop] = None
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

    @property
    def supports_pooled_http(self) -> bool:
        return self._custom_client is None

    def _resolve_base_url(self) -> str:
        normalized = normalize_domain(self.domain)
        if normalized == "lark":
            return "https://open.larksuite.com"
        if normalized == "feishu":
            return "https://open.feishu.cn"
        return normalized

    def ensure_client(self) -> Any:
        with self._lock:
            if self._client is not None:
                return self._client
            lark = _import_lark()
            domain_url = resolve_lark_domain(self.domain, lark)
            builder = (
                lark.Client.builder()
                .app_id(self.app_id)
                .app_secret(self.app_secret)
                .domain(domain_url)
                .log_level(lark.LogLevel.WARNING)
            )
            timeout_fn = getattr(builder, "timeout", None)
            if callable(timeout_fn):
                builder = timeout_fn(DEFAULT_SDK_TIMEOUT_S)
            self._client = builder.build()
            return self._client

    def _ensure_http_client(self) -> Any:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None
        if self._http_client is not None and not getattr(self._http_client, "is_closed", False):
            if self._custom_http_client or self._http_client_loop is None or self._http_client_loop is loop:
                if not self._custom_http_client and self._http_client_loop is None:
                    self._http_client_loop = loop
                return self._http_client
            # Event loop changed; schedule best-effort close if old loop is still running.
            old_client = self._http_client
            old_loop = self._http_client_loop
            self._http_client = None
            self._http_client_loop = None
            if (
                old_loop is not None
                and not old_loop.is_closed()
                and old_loop.is_running()
                and not getattr(old_client, "is_closed", False)
            ):
                try:
                    old_loop.call_soon_threadsafe(old_loop.create_task, old_client.aclose())
                except RuntimeError:
                    pass
            elif not getattr(old_client, "is_closed", False):
                close_sync = getattr(old_client, "close", None)
                if callable(close_sync):
                    try:
                        close_sync()
                    except Exception:
                        pass
        import httpx

        self._http_client = httpx.AsyncClient(
            timeout=httpx.Timeout(12.0, connect=5.0),
            limits=httpx.Limits(max_connections=20, max_keepalive_connections=10),
        )
        self._http_client_loop = loop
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

    async def _get_tenant_access_token(
        self,
        *,
        force_refresh: bool = False,
        stale_token: Optional[str] = None,
    ) -> str:
        now = time.monotonic()
        if (
            not force_refresh
            and stale_token is None
            and self._tenant_token
            and now < self._token_expires_at
        ):
            return self._tenant_token
        async with self._get_token_lock():
            now = time.monotonic()
            if (
                not force_refresh
                and self._tenant_token
                and self._tenant_token != stale_token
                and now < self._token_expires_at
            ):
                return self._tenant_token
            if force_refresh or (stale_token is not None and self._tenant_token == stale_token):
                self._tenant_token = ""
                self._token_expires_at = 0.0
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
            expire_s = _coerce_int_code(payload.get("expire") if isinstance(payload, dict) else None, 7200)
            if expire_s <= 0:
                expire_s = 7200
            self._tenant_token = token
            self._token_expires_at = time.monotonic() + max(60, expire_s - 300)
            return token

    async def get_tenant_access_token(self, *, force_refresh: bool = False) -> str:
        """Public accessor returning a cached or freshly fetched tenant_access_token."""
        return await self._get_tenant_access_token(force_refresh=force_refresh)

    async def aclose(self) -> None:
        """Close the persistent httpx AsyncClient pool."""
        http = self._http_client
        self._http_client = None
        self._http_client_loop = None
        if http is not None and not self._custom_http_client and not getattr(http, "is_closed", False):
            try:
                await http.aclose()
            except Exception as exc:
                logger.debug("Error closing httpx AsyncClient: %s", exc)

    @staticmethod
    def _format_uri(uri: str, paths: Optional[dict[str, str]]) -> str:
        if not paths:
            return uri
        return _URI_PARAM_RE.sub(
            lambda m: quote(str(paths[m.group(1)]), safe="") if m.group(1) in paths else m.group(0),
            uri,
        )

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
        method_upper = method.upper()
        http = self._ensure_http_client()
        did_refresh_token = False
        stale_token: Optional[str] = None
        rate_retries = 0
        protocol_retried = False
        while True:
            token = await self._get_tenant_access_token(stale_token=stale_token)
            stale_token = None
            try:
                resp = await http.request(
                    method_upper,
                    url,
                    headers={"Authorization": f"Bearer {token}"},
                    params=queries or None,
                    json=body,
                )
            except Exception as exc:
                if method_upper == "GET" and not protocol_retried and _is_remote_protocol_error(exc):
                    protocol_retried = True
                    continue
                raise
            try:
                payload = resp.json() if resp.content else {}
            except (TypeError, ValueError):
                payload = {}
            if not isinstance(payload, dict):
                payload = {}
            http_ok = 200 <= resp.status_code < 300
            code = _coerce_int_code(payload.get("code"), 0 if http_ok else resp.status_code)
            if not http_ok and code == 0:
                code = resp.status_code
            msg = str(payload.get("msg") or "")
            # Refresh expired/invalid tenant token once automatically.
            if not did_refresh_token and code in _TOKEN_INVALID_CODES:
                did_refresh_token = True
                stale_token = token
                continue
            # Bounded backoff retry on HTTP 429 or Feishu frequency limit 99991400.
            if (resp.status_code == 429 or code == 99991400) and rate_retries < _RATE_LIMIT_MAX_RETRIES:
                rate_retries += 1
                await asyncio.sleep(_parse_retry_after_delay(resp.headers, rate_retries))
                continue
            data = payload.get("data")
            if not isinstance(data, dict):
                data = {}
            if "bot" in payload and isinstance(payload["bot"], dict) and "bot" not in data:
                data["bot"] = payload["bot"]
            log_id = str(resp.headers.get("x-tt-logid") or "")
            ok = code == 0 and http_ok
            return FeishuApiResult(ok=ok, code=code, msg=msg, data=data, log_id=log_id)

    async def upload_multipart(
        self,
        uri: str,
        *,
        fields: dict[str, str],
        file_field: str,
        file_name: str,
        data: bytes,
        content_type: str = "application/octet-stream",
    ) -> FeishuApiResult:
        """Upload multipart/form-data over the pooled httpx client (async, no global SDK lock)."""
        url = f"{self._resolve_base_url()}{uri}"
        http = self._ensure_http_client()
        did_refresh_token = False
        stale_token: Optional[str] = None
        rate_retries = 0
        protocol_retried = False
        req_kwargs: dict[str, Any] = {}
        if not self._custom_http_client:
            import httpx

            req_kwargs["timeout"] = httpx.Timeout(DEFAULT_SDK_TIMEOUT_S, connect=5.0)
        while True:
            token = await self._get_tenant_access_token(stale_token=stale_token)
            stale_token = None
            try:
                resp = await http.request(
                    "POST",
                    url,
                    headers={"Authorization": f"Bearer {token}"},
                    data=fields,
                    files={file_field: (file_name, data, content_type)},
                    **req_kwargs,
                )
            except Exception as exc:
                if not protocol_retried and _is_remote_protocol_error(exc):
                    protocol_retried = True
                    continue
                return FeishuApiResult(ok=False, code=-1, msg=str(exc) or type(exc).__name__, data={})
            try:
                payload = resp.json() if resp.content else {}
            except (TypeError, ValueError):
                payload = {}
            if not isinstance(payload, dict):
                payload = {}
            http_ok = 200 <= resp.status_code < 300
            code = _coerce_int_code(payload.get("code"), 0 if http_ok else resp.status_code)
            if not http_ok and code == 0:
                code = resp.status_code
            msg = str(payload.get("msg") or "")
            if not did_refresh_token and code in _TOKEN_INVALID_CODES:
                did_refresh_token = True
                stale_token = token
                continue
            if (resp.status_code == 429 or code == 99991400) and rate_retries < _RATE_LIMIT_MAX_RETRIES:
                rate_retries += 1
                await asyncio.sleep(_parse_retry_after_delay(resp.headers, rate_retries))
                continue
            resp_data = payload.get("data")
            if not isinstance(resp_data, dict):
                resp_data = {}
            log_id = str(resp.headers.get("x-tt-logid") or "")
            return FeishuApiResult(ok=(code == 0 and http_ok), code=code, msg=msg, data=resp_data, log_id=log_id)

    async def stream_message_resource(
        self,
        message_id: str,
        file_key: str,
        *,
        resource_type: str = "image",
        max_bytes: int = 0,
        on_size_check: Optional[Callable[[int], None]] = None,
    ) -> Optional[bytes]:
        """Stream GET /open-apis/im/v1/messages/:message_id/resources/:file_key with bounded memory."""
        url = (
            f"{self._resolve_base_url()}"
            f"{self._format_uri('/open-apis/im/v1/messages/:message_id/resources/:file_key', {'message_id': message_id, 'file_key': file_key})}"
        )
        http = self._ensure_http_client()
        did_refresh_token = False
        stale_token: Optional[str] = None
        rate_retries = 0
        protocol_retried = False
        stream_kwargs: dict[str, Any] = {}
        if not self._custom_http_client:
            import httpx

            stream_kwargs["timeout"] = httpx.Timeout(DEFAULT_SDK_TIMEOUT_S, connect=5.0)
        while True:
            token = await self._get_tenant_access_token(stale_token=stale_token)
            stale_token = None
            retry_delay: Optional[float] = None
            retry_token_refresh = False
            try:
                async with http.stream(
                    "GET",
                    url,
                    headers={"Authorization": f"Bearer {token}"},
                    params={"type": resource_type},
                    **stream_kwargs,
                ) as resp:
                    status = resp.status_code
                    if status == 429 and rate_retries < _RATE_LIMIT_MAX_RETRIES:
                        rate_retries += 1
                        retry_delay = _parse_retry_after_delay(resp.headers, rate_retries)
                    elif status < 200 or status >= 300:
                        raw_err = await resp.aread()
                        try:
                            err_payload = json.loads(raw_err.decode("utf-8", errors="replace")) if raw_err else {}
                        except (TypeError, ValueError):
                            err_payload = {}
                        if not isinstance(err_payload, dict):
                            err_payload = {}
                        err_code = _coerce_int_code(err_payload.get("code"), status)
                        if err_code == 0:
                            err_code = status
                        if not did_refresh_token and err_code in _TOKEN_INVALID_CODES:
                            did_refresh_token = True
                            stale_token = token
                            retry_token_refresh = True
                        elif err_code == 99991400 and rate_retries < _RATE_LIMIT_MAX_RETRIES:
                            rate_retries += 1
                            retry_delay = _parse_retry_after_delay(resp.headers, rate_retries)
                        else:
                            logger.warning(
                                "[feishu_card2] Failed to download resource %s (%s): code=%s msg=%s",
                                file_key,
                                resource_type,
                                err_code,
                                err_payload.get("msg"),
                            )
                            return None
                    else:
                        cl_hdr = str(resp.headers.get("content-length") or "").strip()
                        if cl_hdr:
                            try:
                                declared = int(cl_hdr)
                            except ValueError:
                                declared = 0
                            if declared > 0:
                                if on_size_check is not None:
                                    on_size_check(declared)
                                if max_bytes > 0 and declared > max_bytes:
                                    raise ValueError(
                                        f"Inbound {resource_type} exceeds {max_bytes} byte limit ({declared} bytes)"
                                    )

                        ctype = str(resp.headers.get("content-type") or "").split(";")[0].strip().lower()
                        has_disposition = bool(resp.headers.get("content-disposition"))
                        # BytesIO.getvalue() hands back its buffer without the extra full-size
                        # copy that ``bytes(bytearray)`` makes (peak ~1x instead of ~2x payload).
                        with io.BytesIO() as buf:
                            received = 0
                            async for chunk in resp.aiter_bytes():
                                if not chunk:
                                    continue
                                next_size = received + len(chunk)
                                if max_bytes > 0 and next_size > max_bytes:
                                    if on_size_check is not None:
                                        on_size_check(next_size)
                                    raise ValueError(
                                        f"Inbound {resource_type} exceeds {max_bytes} byte limit ({next_size} bytes)"
                                    )
                                buf.write(chunk)
                                received = next_size
                            data = buf.getvalue()
                        if ctype == "application/json" and not has_disposition and data.startswith(b"{"):
                            try:
                                err_payload = json.loads(data.decode("utf-8", errors="replace"))
                            except (TypeError, ValueError):
                                err_payload = None
                            if isinstance(err_payload, dict) and "code" in err_payload:
                                err_code = _coerce_int_code(err_payload.get("code"), 0)
                                if err_code != 0:
                                    if not did_refresh_token and err_code in _TOKEN_INVALID_CODES:
                                        did_refresh_token = True
                                        stale_token = token
                                        retry_token_refresh = True
                                    elif err_code == 99991400 and rate_retries < _RATE_LIMIT_MAX_RETRIES:
                                        rate_retries += 1
                                        retry_delay = _parse_retry_after_delay(resp.headers, rate_retries)
                                    else:
                                        logger.warning(
                                            "[feishu_card2] Failed to download resource %s (%s): code=%s msg=%s",
                                            file_key,
                                            resource_type,
                                            err_code,
                                            err_payload.get("msg"),
                                        )
                                        return None
                        if not retry_token_refresh and retry_delay is None:
                            if on_size_check is not None:
                                on_size_check(len(data))
                            return data
            except Exception as exc:
                if not protocol_retried and _is_remote_protocol_error(exc):
                    protocol_retried = True
                    continue
                raise
            if retry_token_refresh:
                continue
            if retry_delay is not None:
                # Sleep AFTER exiting http.stream() so the pooled connection slot is released first.
                await asyncio.sleep(retry_delay)
                continue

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

    async def probe_bot_info_result(self) -> FeishuApiResult:
        """Fetch /open-apis/bot/v3/info returning the full FeishuApiResult (code/msg/data) for diagnostics."""
        return await self.request_json("GET", "/open-apis/bot/v3/info")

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

    async def get_chat_members(self, chat_id: str, *, max_pages: int = 3) -> FeishuApiResult:
        """Fetch chat members (open_id + name) via GET /open-apis/im/v1/chats/:chat_id/members.

        Bounded to ``max_pages`` pages so a huge group can never stall inbound handling.
        Requires ``im:chat.members:read`` (or broader ``im:chat:readonly``).
        """
        items: list[dict[str, Any]] = []
        page_token = ""
        truncated = False
        for _page in range(max(1, max_pages)):
            queries = [("member_id_type", "open_id"), ("page_size", "100")]
            if page_token:
                queries.append(("page_token", page_token))
            res = await self.request_json(
                "GET",
                "/open-apis/im/v1/chats/:chat_id/members",
                paths={"chat_id": chat_id},
                queries=queries,
            )
            if not res.ok:
                return res
            data = res.data if isinstance(res.data, dict) else {}
            batch = data.get("items")
            if isinstance(batch, list):
                items.extend(x for x in batch if isinstance(x, dict))
            page_token = str(data.get("page_token") or "")
            if not data.get("has_more") or not page_token:
                break
        else:
            truncated = True
        return FeishuApiResult(ok=True, code=0, data={"items": items, "truncated": truncated})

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
        *,
        on_ws_exit: Optional[Callable[[Optional[BaseException]], Any]] = None,
        on_connection_change: Optional[Callable[[bool], None]] = None,
    ) -> None:
        """Start lark_oapi WebSocket client in a dedicated background daemon thread."""
        with self._lock:
            if self._ws_thread is not None and self._ws_thread.is_alive():
                return

        lark = _import_lark()
        domain_url = resolve_lark_domain(self.domain, lark)

        def _handle_msg_sync(data: Any) -> None:
            if main_loop.is_closed():
                return
            _schedule_threadsafe_coro(on_message(data), main_loop, "on_message")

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

        with self._lock:
            if self._ws_thread is not None and self._ws_thread.is_alive():
                return
            stop_event = threading.Event()
            self._ws_stop_event = stop_event

            def _notify_connection_change(connected: bool) -> None:
                if on_connection_change is None or stop_event.is_set():
                    return

                def _deliver() -> None:
                    if not stop_event.is_set():
                        on_connection_change(connected)

                try:
                    main_loop.call_soon_threadsafe(_deliver)
                except RuntimeError:  # main loop already closed
                    pass

            ws_client = _build_isolated_ws_client(
                lark,
                app_id=self.app_id,
                app_secret=self.app_secret,
                event_handler=handler,
                log_level=lark.LogLevel.WARNING,
                domain=domain_url,
                auto_reconnect=True,
                stop_event=stop_event,
                on_connection_change=_notify_connection_change,
            )
            self._ws_client = ws_client

            def _run_ws() -> None:
                if stop_event.is_set():
                    return
                ws_loop = asyncio.new_event_loop()
                asyncio.set_event_loop(ws_loop)
                with self._lock:
                    if stop_event.is_set() or self._ws_client is not ws_client:
                        ws_loop.close()
                        return
                    self._ws_loop = ws_loop
                ws_client.bind_loop(ws_loop)
                exit_exc: Optional[BaseException] = None
                try:
                    ws_client.start()
                except Exception as exc:
                    exit_exc = exc
                    if not stop_event.is_set():
                        logger.warning("Feishu WS client stopped with error: %s", exc)
                finally:
                    try:
                        pending = [t for t in asyncio.all_tasks(ws_loop) if not t.done()]
                        for task in pending:
                            task.cancel()
                        if pending and not ws_loop.is_closed():
                            ws_loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
                    except Exception:
                        pass
                    try:
                        ws_loop.close()
                    except Exception:
                        pass
                    with self._lock:
                        if self._ws_loop is ws_loop:
                            self._ws_loop = None
                        if self._ws_client is ws_client:
                            self._ws_client = None
                    if not stop_event.is_set() and on_ws_exit is not None and not main_loop.is_closed():
                        try:
                            if asyncio.iscoroutinefunction(on_ws_exit):
                                _schedule_threadsafe_coro(on_ws_exit(exit_exc), main_loop, "on_ws_exit")
                            else:
                                def _dispatch_exit() -> None:
                                    res = on_ws_exit(exit_exc)
                                    if asyncio.iscoroutine(res):
                                        main_loop.create_task(res)
                                main_loop.call_soon_threadsafe(_dispatch_exit)
                        except Exception as cb_exc:
                            logger.debug("Failed dispatching on_ws_exit callback: %s", cb_exc)

            # A new thread starts with an empty context: carry over the caller's, which holds the
            # profile's HERMES_HOME and secret scope under a multiplexed gateway.
            thread = threading.Thread(
                target=contextvars.copy_context().run,
                args=(_run_ws,),
                name=f"feishu-card2-ws-{self.app_id[:8]}",
                daemon=True,
            )
            self._ws_thread = thread
            thread.start()

    def stop_ws(self) -> None:
        """Signal the background WS client to stop cleanly."""
        with self._lock:
            self._ws_stop_event.set()
            ws_client = self._ws_client
            ws_loop = self._ws_loop
            ws_thread = self._ws_thread
            self._ws_thread = None
            self._ws_client = None
            self._ws_loop = None
        if ws_client is not None:
            try:
                setattr(ws_client, "_auto_reconnect", False)
            except Exception:
                pass
            disconnect_fn = getattr(ws_client, "_disconnect", None)
            if callable(disconnect_fn) and ws_loop is not None and not ws_loop.is_closed():
                try:
                    fut = asyncio.run_coroutine_threadsafe(disconnect_fn(), ws_loop)
                    fut.result(timeout=2.0)
                except Exception:
                    pass
        if ws_loop is not None and not ws_loop.is_closed():
            request_stop_fn = getattr(ws_client, "request_stop", None) if ws_client is not None else None
            try:
                if callable(request_stop_fn):
                    ws_loop.call_soon_threadsafe(request_stop_fn)
                else:
                    ws_loop.call_soon_threadsafe(ws_loop.stop)
            except Exception:
                pass
        if ws_thread is not None and ws_thread.is_alive():
            ws_thread.join(timeout=2.0)
            if ws_thread.is_alive() and ws_loop is not None and not ws_loop.is_closed():
                try:
                    ws_loop.call_soon_threadsafe(ws_loop.stop)
                except Exception:
                    pass
                ws_thread.join(timeout=0.5)
