"""Hermes plugin entrypoint for ``feishu-card2``.

Top-level imports stay strictly lightweight: no ``lark_oapi`` or heavy adapter
modules are loaded until ``adapter_factory``, ``standalone_sender_fn``, or ``setup_fn``
is actually invoked.
"""

from __future__ import annotations

import dataclasses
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

__all__ = ["register"]

_PLUGIN_CONFIG_GETTER: Optional[Callable[[str, Any], Any]] = None

_HOOK_NAMES = (
    "pre_llm_call",
    "pre_tool_call",
    "post_tool_call",
    "on_stream_start",
    "on_stream_delta",
    "on_stream_end",
)


def get_plugin_config(key: str, default: Any = None) -> Any:
    """Read plugin settings via the active PluginContext getter when registered."""
    if _PLUGIN_CONFIG_GETTER is None:
        return default
    try:
        return _PLUGIN_CONFIG_GETTER(key, default)
    except TypeError:
        return _PLUGIN_CONFIG_GETTER(key)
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


def _make_hook_handler(hook_name: str) -> Callable[..., Any]:
    def _hook(**kwargs: Any) -> Any:
        try:
            from .turn_registry import dispatch_lifecycle_hook
        except ImportError:
            return None
        return dispatch_lifecycle_hook(hook_name, kwargs)

    _hook.__name__ = f"_feishu_card2_{hook_name}"
    return _hook


def register(ctx: Any) -> None:
    """Register the ``feishu_card2`` platform adapter and lifecycle hooks."""
    global _PLUGIN_CONFIG_GETTER
    _PLUGIN_CONFIG_GETTER = getattr(ctx, "get_config", None)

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
        install_hint="Install dependency: pip install 'lark-oapi>=1.6.8,<2'",
        **filtered_kwargs,
    )

    register_hook = getattr(ctx, "register_hook", None)
    if callable(register_hook):
        for hook_name in _HOOK_NAMES:
            register_hook(hook_name, _make_hook_handler(hook_name))
