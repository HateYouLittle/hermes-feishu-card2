"""Configuration resolution for the ``feishu-card2`` platform plugin.

Keeps connection credentials and access-control env/YAML keys strictly separate
from display/behavior toggles stored under ``plugins.entries.feishu-card2.settings``.
"""

from __future__ import annotations

import importlib.util
import json
import logging
from dataclasses import dataclass, field
from typing import Any, Callable, Optional
from urllib.parse import urlparse

from gateway.platforms._shared import (
    apply_yaml_bridge,
    decode_json_list_literal,
    extra_or_secret,
    seed_extra_from_env,
)

PLUGIN_ID = "feishu-card2"
PLATFORM_NAME = "feishu_card2"

ENV_APP_ID = "FEISHU_CARD2_APP_ID"
ENV_APP_SECRET = "FEISHU_CARD2_APP_SECRET"
ENV_DOMAIN = "FEISHU_CARD2_DOMAIN"
ENV_HOME_CHANNEL = "FEISHU_CARD2_HOME_CHANNEL"
ENV_ALLOWED_USERS = "FEISHU_CARD2_ALLOWED_USERS"
ENV_ALLOW_ALL_USERS = "FEISHU_CARD2_ALLOW_ALL_USERS"
ENV_GROUP_ALLOWED_CHATS = "FEISHU_CARD2_GROUP_ALLOWED_CHATS"

DEFAULT_DOMAIN = "feishu"
DEFAULT_LANGUAGE = "en"
SUPPORTED_LANGUAGES = frozenset({"en", "zh"})
DEFAULT_PANEL_STREAMING_MODE = "fixed-window"
SUPPORTED_PANEL_STREAMING_MODES = frozenset({"fixed-window", "compact"})
DEFAULT_PANELS_POSITION = "top"
SUPPORTED_PANELS_POSITIONS = frozenset({"top", "bottom", "off"})
DEFAULT_PANEL_WIDTH = "full"
SUPPORTED_PANEL_WIDTHS = frozenset({"full", "auto"})
DEFAULT_CARD_WIDTH_MODE = "fill"
SUPPORTED_CARD_WIDTH_MODES = frozenset({"fill", "default", "compact"})
DEFAULT_THROTTLE_MS = 200
DEFAULT_THINKING_THROTTLE_MS = 500
DEFAULT_PANEL_THROTTLE_MS = DEFAULT_THINKING_THROTTLE_MS
DEFAULT_THINKING_PREVIEW_LINES = 2
DEFAULT_FIXED_WINDOW_TOOL_SLOTS = 3
MAX_FIXED_WINDOW_TOOL_SLOTS = 5
DEFAULT_TOOL_PREVIEW_CHARS = 80
DEFAULT_TOOL_PREVIEW_MAX_PARAMS = 2
DEFAULT_TOOL_TIMELINE_MAX_ENTRIES = 0
DEFAULT_THINKING_MAX_CHARS = 0
DEFAULT_PANEL_MAX_BYTES = 12 * 1024
MAX_CARD_BYTES = 28 * 1024
MAX_CARD_ELEMENTS = 180
MAX_CARD_TABLES = 5

YAML_BRIDGE_SPEC: tuple[tuple[str, str, str], ...] = (
    ("app_id", ENV_APP_ID, "str"),
    ("app_secret", ENV_APP_SECRET, "str"),
    ("domain", ENV_DOMAIN, "str"),
    ("home_channel", ENV_HOME_CHANNEL, "str"),
    ("allowed_users", ENV_ALLOWED_USERS, "csv"),
    ("allow_all_users", ENV_ALLOW_ALL_USERS, "lower"),
    ("group_allowed_chats", ENV_GROUP_ALLOWED_CHATS, "csv"),
)

logger = logging.getLogger(__name__)

_TRUTHY = frozenset({"1", "true", "yes", "on"})
_FALSY = frozenset({"0", "false", "no", "off"})
# Admission switches must match Hermes core authz (``gateway.authz_mixin._TRUTHY``): core reads the
# same env var, so "on" enabling it here but not in core would split the verdict.
_ADMISSION_TRUTHY = frozenset({"true", "1", "yes"})
_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})

PLATFORM_HINT = (
    "You are on Feishu / Lark Card 2.0. Full Markdown, collapsible panels, and tables are supported. "
    "Keep at most 5 Markdown tables per reply (extra tables will degrade to aligned code blocks), "
    "avoid overly deep nesting, and you may use MEDIA:/absolute/path/to/file for images/files."
)


def parse_bool(value: Any, default: bool = False) -> bool:
    """Coerce bool or truthy/falsy string tokens cleanly."""
    if isinstance(value, bool):
        return value
    if value is None:
        return default
    token = str(value).strip().lower()
    if not token:
        return default
    if token in _TRUTHY:
        return True
    if token in _FALSY:
        return False
    logger.warning("[feishu_card2] Unrecognized boolean setting %r; falling back to %r", value, default)
    return default


def parse_admission_bool(value: Any) -> bool:
    """Parse an access-control switch with the core truthy set only (``true``/``1``/``yes``)."""
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).strip().lower() in _ADMISSION_TRUTHY


def parse_csv_list(value: Any) -> list[str]:
    """Parse list, JSON array string, or comma-separated string into unique stripped items."""
    if value is None or isinstance(value, (bool, dict)):
        return []
    decoded = decode_json_list_literal(value)
    if decoded is None or isinstance(decoded, (bool, dict)):
        return []
    if isinstance(decoded, (list, tuple, set)):
        raw_items = [
            str(item).strip()
            for item in decoded
            if item is not None and not isinstance(item, (bool, dict, list, tuple, set))
        ]
    else:
        raw_items = [part.strip() for part in str(decoded).split(",")]
    seen: set[str] = set()
    result: list[str] = []
    for item in raw_items:
        if item and item not in seen:
            seen.add(item)
            result.append(item)
    return result


def parse_int(value: Any, default: int, *, min_value: int = 0, max_value: int = 60_000) -> int:
    """Coerce an integer setting with bounds clamping."""
    if isinstance(value, bool) or value is None:
        return default
    try:
        parsed = int(value)
    except (TypeError, ValueError, OverflowError):
        logger.warning("[feishu_card2] Invalid integer setting %r; falling back to %d", value, default)
        return default
    clamped = max(min_value, min(parsed, max_value))
    if clamped != parsed:
        logger.debug(
            "[feishu_card2] Integer setting %d out of range [%d, %d]; clamped to %d",
            parsed,
            min_value,
            max_value,
            clamped,
        )
    return clamped


def normalize_language(value: Any) -> str:
    """Normalize language setting to ``'en'`` or ``'zh'``, falling back to ``'en'``."""
    if value is None or isinstance(value, bool):
        return DEFAULT_LANGUAGE
    token = str(value).strip().lower().replace("_", "-")
    if not token:
        return DEFAULT_LANGUAGE
    if token == "zh" or token.startswith("zh-") or token in {"chinese", "cn"}:
        return "zh"
    if token == "en" or token.startswith("en-") or token == "english":
        return "en"
    return DEFAULT_LANGUAGE


def normalize_panel_streaming_mode(value: Any) -> str:
    """Normalize live panel streaming mode to ``'fixed-window'`` or ``'compact'``."""
    if value is None or isinstance(value, bool):
        return DEFAULT_PANEL_STREAMING_MODE
    token = str(value).strip().lower().replace("_", "-")
    if token in {"fixed-window", "fixed", "window", "scheme-a", "a"}:
        return "fixed-window"
    if token in {"compact", "bar", "status-bar", "scheme-b", "b"}:
        return "compact"
    return DEFAULT_PANEL_STREAMING_MODE


def normalize_panels_position(value: Any) -> str:
    """Normalize panel placement to ``'top'``, ``'bottom'`` or ``'off'`` (hide thinking/tool panel)."""
    if value is None or isinstance(value, bool):
        return DEFAULT_PANELS_POSITION
    token = str(value).strip().lower()
    if token in {"bottom", "below", "after"}:
        return "bottom"
    if token in {"off", "hidden", "hide", "none", "disabled"}:
        return "off"
    return DEFAULT_PANELS_POSITION


def normalize_panel_width(value: Any) -> str:
    """Normalize collapsible panel width to ``'full'`` or ``'auto'`` (hug title width)."""
    if value is None or isinstance(value, bool):
        return DEFAULT_PANEL_WIDTH
    token = str(value).strip().lower()
    if token in {"auto", "fit", "hug", "shrink"}:
        return "auto"
    return DEFAULT_PANEL_WIDTH


def normalize_card_width_mode(value: Any) -> str:
    """Normalize Card 2.0 ``config.width_mode`` to ``'fill'``, ``'default'`` (600px) or ``'compact'`` (400px)."""
    if value is None or isinstance(value, bool):
        return DEFAULT_CARD_WIDTH_MODE
    token = str(value).strip().lower()
    if token in SUPPORTED_CARD_WIDTH_MODES:
        return token
    return DEFAULT_CARD_WIDTH_MODE


def is_allowed_domain_url(url: str) -> bool:
    """Return True if ``url`` uses HTTPS or is an explicit local loopback HTTP endpoint."""
    try:
        parsed = urlparse(str(url or "").strip())
        scheme = (parsed.scheme or "").lower()
        host = (parsed.hostname or "").lower()
        _ = parsed.port  # Validates numeric port in 0..65535
    except ValueError:
        return False
    if not host:
        return False
    if parsed.username is not None or parsed.password is not None:
        return False
    if parsed.query or parsed.fragment:
        return False
    if scheme == "https":
        return True
    if scheme == "http" and host in _LOOPBACK_HOSTS:
        return True
    return False


def _redact_url_for_log(raw: str) -> str:
    """Strip userinfo, query, and fragment so rejected domain URLs never leak secrets into logs."""
    try:
        parsed = urlparse(raw)
        scheme = (parsed.scheme or "").lower()
        host = (parsed.hostname or "").lower()
        if scheme and host:
            return f"{scheme}://{host}"
    except ValueError:
        pass
    return "<invalid-url>"


def normalize_domain(value: Any) -> str:
    """Normalize domain to 'feishu', 'lark', or an explicit HTTPS (or loopback HTTP) base URL."""
    if value is None:
        return DEFAULT_DOMAIN
    token = str(value).strip()
    if not token:
        return DEFAULT_DOMAIN
    lowered = token.lower()
    if lowered in {"feishu", "cn", "china"}:
        return "feishu"
    if lowered in {"lark", "intl", "international"}:
        return "lark"
    if lowered.startswith(("https://", "http://")):
        if is_allowed_domain_url(token):
            return token.rstrip("/")
        logger.warning(
            "[feishu_card2] Rejecting invalid or non-HTTPS remote domain %r; falling back to %r",
            _redact_url_for_log(token),
            DEFAULT_DOMAIN,
        )
        return DEFAULT_DOMAIN
    logger.warning(
        "[feishu_card2] Unrecognized domain %r; falling back to %r",
        _redact_url_for_log(token) if ("@" in token or "://" in token or token.startswith("//")) else token[:64],
        DEFAULT_DOMAIN,
    )
    return DEFAULT_DOMAIN


@dataclass(frozen=True)
class FeishuCard2Credentials:
    """Connection credentials and access-control inputs resolved per profile."""

    app_id: str = ""
    app_secret: str = field(default="", repr=False)
    domain: str = DEFAULT_DOMAIN
    home_channel: str = ""
    allowed_users: list[str] = field(default_factory=list)
    allow_all_users: bool = False
    group_allowed_chats: list[str] = field(default_factory=list)

    @property
    def is_configured(self) -> bool:
        return bool(self.app_id and self.app_secret)


@dataclass(frozen=True)
class FeishuCard2BehaviorSettings:
    """Display and streaming toggles resolved strictly from plugin config_schema."""

    streaming_enabled: bool = True
    show_thinking: bool = True
    show_tool_timeline: bool = True
    inline_tool_chips: bool = False
    resolve_user_names: bool = True
    user_names: dict[str, str] = field(default_factory=dict)
    user_names_ttl_seconds: int = 3600
    footer_stats: bool = True
    footer_capture_unflagged: bool = True
    throttle_ms: int = DEFAULT_THROTTLE_MS
    require_mention_in_group: bool = True
    mention_free_chat_ids: str = ""
    language: str = DEFAULT_LANGUAGE
    tool_preview_chars: int = DEFAULT_TOOL_PREVIEW_CHARS
    tool_preview_max_params: int = DEFAULT_TOOL_PREVIEW_MAX_PARAMS
    tool_timeline_max_entries: int = DEFAULT_TOOL_TIMELINE_MAX_ENTRIES
    thinking_max_chars: int = DEFAULT_THINKING_MAX_CHARS
    panel_streaming_mode: str = DEFAULT_PANEL_STREAMING_MODE
    panels_position: str = DEFAULT_PANELS_POSITION
    panel_width: str = DEFAULT_PANEL_WIDTH
    card_width_mode: str = DEFAULT_CARD_WIDTH_MODE
    panel_throttle_ms: int = DEFAULT_PANEL_THROTTLE_MS
    thinking_preview_lines: int = DEFAULT_THINKING_PREVIEW_LINES
    processing_reactions: bool = True
    show_stop_button: bool = True
    completion_notify: bool = False
    completion_notify_min_seconds: int = 0
    docx_overflow_enabled: bool = False


def parse_str_map(value: Any) -> dict[str, str]:
    """Parse ``{"k": "v"}``, a JSON object string, or ``"k1=v1,k2=v2"`` into ``dict[str, str]``."""
    out: dict[str, str] = {}
    if isinstance(value, dict):
        items = list(value.items())
    elif isinstance(value, str) and value.strip():
        text = value.strip()
        if text.startswith("{"):
            if len(text) > 65536:
                return out
            try:
                parsed = json.loads(text)
            except (TypeError, ValueError, RecursionError):
                parsed = None
            if isinstance(parsed, dict):
                items = list(parsed.items())
            else:
                return out
        else:
            items = [part.split("=", 1) for part in text.split(",") if "=" in part]
    else:
        return out
    for pair in items:
        try:
            k, v = pair[0], pair[1]
        except (IndexError, TypeError):
            continue
        ks = "" if k is None else str(k).strip()
        vs = "" if v is None else "".join(ch for ch in str(v) if ch >= " " and ch != "\x7f").strip()[:64]
        if ks and vs:
            out[ks] = vs
    return out


def _extract_extra(config: Any) -> dict[str, Any]:
    if config is None:
        return {}
    if isinstance(config, dict):
        extra = config.get("extra")
        return extra if isinstance(extra, dict) else config
    extra = getattr(config, "extra", None)
    return extra if isinstance(extra, dict) else {}


def resolve_credentials(config: Any = None) -> FeishuCard2Credentials:
    """Resolve credentials and routing gates using ``scoped env > config.extra > default``."""
    extra = _extract_extra(config)
    app_id = str(extra_or_secret(extra, "app_id", ENV_APP_ID, "") or "").strip()
    app_secret = str(extra_or_secret(extra, "app_secret", ENV_APP_SECRET, "") or "").strip()
    domain = normalize_domain(extra_or_secret(extra, "domain", ENV_DOMAIN, DEFAULT_DOMAIN))
    home_channel = str(extra_or_secret(extra, "home_channel", ENV_HOME_CHANNEL, "") or "").strip()
    allowed_users = parse_csv_list(extra_or_secret(extra, "allowed_users", ENV_ALLOWED_USERS, []))
    allow_all_users = parse_admission_bool(extra_or_secret(extra, "allow_all_users", ENV_ALLOW_ALL_USERS, False))
    group_allowed_chats = parse_csv_list(
        extra_or_secret(extra, "group_allowed_chats", ENV_GROUP_ALLOWED_CHATS, [])
    )
    return FeishuCard2Credentials(
        app_id=app_id,
        app_secret=app_secret,
        domain=domain,
        home_channel=home_channel,
        allowed_users=allowed_users,
        allow_all_users=allow_all_users,
        group_allowed_chats=group_allowed_chats,
    )


def resolve_behavior_settings(
    get_config: Optional[Callable[[str, Any], Any]] = None,
) -> FeishuCard2BehaviorSettings:
    """Resolve behavior settings strictly from plugin settings (never from env/YAML extra)."""
    reader = get_config if get_config is not None else (lambda _k, default=None: default)
    return FeishuCard2BehaviorSettings(
        streaming_enabled=parse_bool(reader("streaming_enabled", True), True),
        show_thinking=parse_bool(reader("show_thinking", True), True),
        show_tool_timeline=parse_bool(reader("show_tool_timeline", True), True),
        inline_tool_chips=parse_bool(reader("inline_tool_chips", False), False),
        resolve_user_names=parse_bool(reader("resolve_user_names", True), True),
        user_names=parse_str_map(reader("user_names", {})),
        user_names_ttl_seconds=parse_int(
            reader("user_names_ttl_seconds", 3600), 3600, min_value=60, max_value=86400
        ),
        footer_stats=parse_bool(reader("footer_stats", True), True),
        footer_capture_unflagged=parse_bool(reader("footer_capture_unflagged", True), True),
        throttle_ms=parse_int(reader("throttle_ms", DEFAULT_THROTTLE_MS), DEFAULT_THROTTLE_MS, min_value=50, max_value=2000),
        require_mention_in_group=parse_bool(reader("require_mention_in_group", True), True),
        mention_free_chat_ids=",".join(parse_csv_list(reader("mention_free_chat_ids", ""))),
        language=normalize_language(reader("language", DEFAULT_LANGUAGE)),
        tool_preview_chars=parse_int(
            reader("tool_preview_chars", DEFAULT_TOOL_PREVIEW_CHARS),
            DEFAULT_TOOL_PREVIEW_CHARS,
            min_value=0,
            max_value=20_000,
        ),
        tool_preview_max_params=parse_int(
            reader("tool_preview_max_params", DEFAULT_TOOL_PREVIEW_MAX_PARAMS),
            DEFAULT_TOOL_PREVIEW_MAX_PARAMS,
            min_value=0,
            max_value=50,
        ),
        tool_timeline_max_entries=parse_int(
            reader("tool_timeline_max_entries", DEFAULT_TOOL_TIMELINE_MAX_ENTRIES),
            DEFAULT_TOOL_TIMELINE_MAX_ENTRIES,
            min_value=0,
            max_value=500,
        ),
        thinking_max_chars=parse_int(
            reader("thinking_max_chars", DEFAULT_THINKING_MAX_CHARS),
            DEFAULT_THINKING_MAX_CHARS,
            min_value=0,
            max_value=50_000,
        ),
        panel_streaming_mode=normalize_panel_streaming_mode(
            reader("panel_streaming_mode", DEFAULT_PANEL_STREAMING_MODE)
        ),
        panels_position=normalize_panels_position(
            reader("panels_position", DEFAULT_PANELS_POSITION)
        ),
        panel_width=normalize_panel_width(reader("panel_width", DEFAULT_PANEL_WIDTH)),
        card_width_mode=normalize_card_width_mode(reader("card_width_mode", DEFAULT_CARD_WIDTH_MODE)),
        panel_throttle_ms=parse_int(
            reader("panel_throttle_ms", DEFAULT_PANEL_THROTTLE_MS),
            DEFAULT_PANEL_THROTTLE_MS,
            min_value=100,
            max_value=5000,
        ),
        thinking_preview_lines=parse_int(
            reader("thinking_preview_lines", DEFAULT_THINKING_PREVIEW_LINES),
            DEFAULT_THINKING_PREVIEW_LINES,
            min_value=1,
            max_value=6,
        ),
        processing_reactions=parse_bool(reader("processing_reactions", True), True),
        show_stop_button=parse_bool(reader("show_stop_button", True), True),
        completion_notify=parse_bool(reader("completion_notify", False), False),
        completion_notify_min_seconds=parse_int(
            reader("completion_notify_min_seconds", 0), 0, min_value=0, max_value=86400
        ),
        docx_overflow_enabled=parse_bool(reader("docx_overflow_enabled", False), False),
    )


def check_requirements() -> bool:
    """Read-only probe checking that required runtime deps are importable without side effects."""
    for pkg in ("lark_oapi", "httpx", "requests", "websockets"):
        try:
            if importlib.util.find_spec(pkg) is None:
                return False
        except (ValueError, ImportError):
            return False
    return True


def validate_config(config: Any) -> bool:
    """PlatformEntry.validate_config / is_connected predicate."""
    return resolve_credentials(config).is_configured


def apply_yaml_config(
    yaml_cfg: dict[str, Any],
    platform_cfg: Optional[dict[str, Any]] = None,
) -> Optional[dict[str, Any]]:
    """Bridge ``gateway.platforms.feishu_card2`` YAML block into profile env and extra.

    Accepts Hermes' two-argument ``(yaml_cfg, platform_cfg)`` contract while remaining
    compatible with single-argument callers passing the platform section directly.
    """
    target = platform_cfg if platform_cfg is not None else yaml_cfg
    if not isinstance(target, dict):
        return None
    return apply_yaml_bridge(target, YAML_BRIDGE_SPEC)


def env_enablement() -> dict[str, Any]:
    """Seed PlatformConfig.extra from ``FEISHU_CARD2_*`` environment variables."""
    spec = (
        (ENV_APP_ID, "app_id", None),
        (ENV_APP_SECRET, "app_secret", None),
        (ENV_DOMAIN, "domain", lambda v: normalize_domain(v)),
        (ENV_ALLOWED_USERS, "allowed_users", parse_csv_list),
        (ENV_ALLOW_ALL_USERS, "allow_all_users", parse_admission_bool),
        (ENV_GROUP_ALLOWED_CHATS, "group_allowed_chats", parse_csv_list),
    )
    return seed_extra_from_env(spec, home_env=ENV_HOME_CHANNEL)
