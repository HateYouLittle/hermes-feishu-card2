"""Hermes plugin entrypoint for ``feishu-card2``.

Top-level imports stay strictly lightweight: no ``lark_oapi`` or heavy adapter
modules are loaded until ``adapter_factory``, ``standalone_sender_fn``, or ``setup_fn``
is actually invoked.
"""

from __future__ import annotations

import dataclasses
import re
import sys
import threading
import types
from pathlib import Path
from typing import Any, Callable, Optional

from gateway.platform_registry import PlatformEntry

from .config import (
    ENV_ALLOW_ALL_USERS,
    ENV_ALLOWED_USERS,
    ENV_APP_ID,
    ENV_APP_SECRET,
    ENV_DOMAIN,
    ENV_GROUP_ALLOWED_CHATS,
    ENV_HOME_CHANNEL,
    PLATFORM_HINT,
    PLATFORM_NAME,
    apply_yaml_config,
    check_requirements,
    env_enablement,
    validate_config,
)

__all__ = ["register", "run_doctor"]

_PLUGIN_CONFIG_GETTER: Optional[Callable[[str, Any], Any]] = None
_RUNTIME_STATE_MODULE = "_hermes_feishu_card2_runtime_state"
_CONFIG_GETTER_SLOT_KEY: tuple[str, str] = (__name__, str(Path(__file__).resolve()))
_DISPATCH_LIFECYCLE_HOOK: Optional[Callable[[str, dict[str, Any]], Any]] = None


def _config_getter_slot_key() -> tuple[str, str]:
    return _CONFIG_GETTER_SLOT_KEY


_RUNTIME_BRIDGE_LOCK = threading.Lock()


def _get_config_getter_slot() -> dict[tuple[str, str], Optional[Callable[[str, Any], Any]]]:
    with _RUNTIME_BRIDGE_LOCK:
        bridge = sys.modules.setdefault(_RUNTIME_STATE_MODULE, types.ModuleType(_RUNTIME_STATE_MODULE))
        slots = getattr(bridge, "config_getters", None)
        if not isinstance(slots, dict):
            slots = {}
            bridge.config_getters = slots  # type: ignore[attr-defined]
        return slots


_HOOK_NAMES = (
    "pre_llm_call",
    "on_tool_start",
    "pre_tool_call",
    "post_tool_call",
    "on_stream_start",
    "on_stream_delta",
    "on_stream_end",
    "subagent_start",
    "subagent_stop",
    "post_compaction",
    "pre_approval_request",
    "post_approval_response",
    "agent_loop_stopped",
)

_TARGET_CHAT_RE = re.compile(r"^(?:oc|ou)_[a-zA-Z0-9_-]{4,120}$")
_TARGET_THREAD_RE = re.compile(r"^om_[a-zA-Z0-9_-]{4,120}$")


def _parse_target_ref(ref: str) -> Optional[tuple[str, Optional[str]]]:
    """Parse native Feishu target syntax: ``oc_xxx``, ``ou_xxx``, or ``oc_xxx:om_yyy``."""
    raw = str(ref or "").strip()
    if not raw:
        return None
    if ":" in raw:
        chat_part, _, thread_part = raw.partition(":")
        chat_part = chat_part.strip()
        thread_part = thread_part.strip()
        if _TARGET_CHAT_RE.match(chat_part) and _TARGET_THREAD_RE.match(thread_part):
            return (chat_part, thread_part)
        return None
    if _TARGET_CHAT_RE.match(raw):
        return (raw, None)
    return None


def _validate_target_ref(ref: str) -> bool | str:
    """Validate resolved Feishu chat/user ID targets."""
    raw = str(ref or "").strip()
    if _TARGET_CHAT_RE.match(raw):
        return True
    if _parse_target_ref(raw) is not None:
        return True
    return (
        f"Invalid Feishu target {ref!r}; expected chat_id (oc_...), user open_id (ou_...), "
        "or thread root anchor (oc_...:om_...)"
    )


def get_plugin_config(key: str, default: Any = None) -> Any:
    """Read plugin settings via the active PluginContext getter when registered."""
    bridge = sys.modules.get(_RUNTIME_STATE_MODULE)
    slots = getattr(bridge, "config_getters", None) if bridge is not None else None
    getter = slots.get(_CONFIG_GETTER_SLOT_KEY) if isinstance(slots, dict) else None
    if getter is None:
        getter = _PLUGIN_CONFIG_GETTER
    if getter is None:
        return default
    try:
        return getter(key, default)
    except TypeError:
        try:
            return getter(key)
        except Exception:
            return default
    except Exception:
        return default


def _build_adapter(config: Any) -> Any:
    from .adapter import FeishuCard2Adapter
    return FeishuCard2Adapter(config, get_plugin_config=get_plugin_config)


async def _standalone_sender(*args: Any, **kwargs: Any) -> dict[str, Any]:
    from .standalone import standalone_send
    return await standalone_send(*args, **kwargs)


def _interactive_setup(*args: Any, **kwargs: Any) -> Any:
    from .setup_wizard import interactive_setup
    return interactive_setup(*args, **kwargs)


async def run_doctor(*args: Any, **kwargs: Any) -> Any:
    """Run Feishu Card 2.0 diagnostics (lazy-loaded to keep package import lightweight)."""
    from .doctor import run_feishu_doctor

    kwargs.setdefault("get_plugin_config", get_plugin_config)
    return await run_feishu_doctor(*args, **kwargs)


def _make_hook_handler(hook_name: str) -> Callable[..., Any]:
    def _hook(**kwargs: Any) -> Any:
        global _DISPATCH_LIFECYCLE_HOOK
        dispatch_fn = _DISPATCH_LIFECYCLE_HOOK
        if dispatch_fn is None:
            try:
                from .turn_registry import dispatch_lifecycle_hook as dispatch_fn
            except ImportError:
                return None
            _DISPATCH_LIFECYCLE_HOOK = dispatch_fn
        return dispatch_fn(hook_name, kwargs)

    _hook.__name__ = f"_feishu_card2_{hook_name}"
    return _hook


def register(ctx: Any) -> None:
    """Register the ``feishu_card2`` platform adapter and lifecycle hooks."""
    global _PLUGIN_CONFIG_GETTER
    _PLUGIN_CONFIG_GETTER = getattr(ctx, "get_config", None)
    _get_config_getter_slot()[_config_getter_slot_key()] = _PLUGIN_CONFIG_GETTER

    entry_fields = {f.name for f in dataclasses.fields(PlatformEntry)}
    optional_entry_kwargs: dict[str, Any] = {
        "is_connected": validate_config,
        "apply_yaml_config_fn": apply_yaml_config,
        "env_enablement_fn": env_enablement,
        "cron_deliver_env_var": ENV_HOME_CHANNEL,
        "allowed_users_env": ENV_ALLOWED_USERS,
        "allow_all_env": ENV_ALLOW_ALL_USERS,
        "group_allowed_chats_env": ENV_GROUP_ALLOWED_CHATS,
        "allowlist_suppresses_pairing": True,
        "display_tier": "high",
        "display_overrides": {"streaming": True},
        "emoji": "🪶",
        "max_message_length": 28_000,
        "platform_hint": PLATFORM_HINT,
        "standalone_sender_fn": _standalone_sender,
        "setup_fn": _interactive_setup,
        "thread_reply_anchor": True,
        "opus_voice": True,
        "parse_target_ref_fn": _parse_target_ref,
        "validate_target_ref_fn": _validate_target_ref,
        "docs_url": "https://github.com/HateYouLittle/hermes-feishu-card2",
        "dashboard_label": "Feishu Card 2.0",
        "dashboard_description": "Full Feishu/Lark Card JSON 2.0 & CardKit v1 streaming adapter.",
        "dashboard_env_vars": (ENV_APP_ID, ENV_APP_SECRET, ENV_DOMAIN, ENV_HOME_CHANNEL),
        "dashboard_required_env": (ENV_APP_ID, ENV_APP_SECRET),
    }
    filtered_kwargs = {k: v for k, v in optional_entry_kwargs.items() if k in entry_fields}

    ctx.register_platform(
        name=PLATFORM_NAME,
        label="Feishu Card 2.0",
        adapter_factory=_build_adapter,
        check_fn=check_requirements,
        validate_config=validate_config,
        required_env=[ENV_APP_ID, ENV_APP_SECRET],
        install_hint="Install dependencies: pip install 'lark-oapi>=1.6.8,<2' 'httpx>=0.27,<1'",
        **filtered_kwargs,
    )

    register_hook = getattr(ctx, "register_hook", None)
    if callable(register_hook):
        for hook_name in _HOOK_NAMES:
            try:
                register_hook(hook_name, _make_hook_handler(hook_name))
            except ValueError:
                # Older Hermes cores may not recognize newer observer hooks; skip gracefully.
                continue
