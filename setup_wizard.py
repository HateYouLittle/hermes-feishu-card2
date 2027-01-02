"""Interactive ``hermes gateway setup`` wizard for Feishu Card 2.0."""

from __future__ import annotations

from typing import Any, Callable, Optional
import re

try:
    from hermes_cli.cli_output import print_info, print_success, print_warning
    from hermes_cli.gateway_setup_wizard import (
        offer_home_channel,
        print_setup_header,
        prompt_csv,
        save_env_values,
    )
    from hermes_cli.setup import prompt, prompt_choice
except ImportError:  # pragma: no cover - defensive fallback if host CLI helpers move
    def print_info(msg: str) -> None:
        print(msg)

    def print_success(msg: str) -> None:
        print(msg)

    def print_warning(msg: str) -> None:
        print(msg)

    def print_setup_header(msg: str) -> None:
        print(msg)

    def prompt(msg: str, password: bool = False) -> str:
        if password:
            import getpass
            return getpass.getpass(f"{msg}: ")
        return input(f"{msg}: ")

    def prompt_csv(msg: str, default: str = "") -> str:
        return input(f"{msg}: ") or default

    def prompt_choice(msg: str, choices: list[str], default: int = 0) -> int:
        print(msg)
        for idx, label in enumerate(choices, 1):
            print(f"  {idx}. {label}")
        raw = input(f"Choice [{default + 1}]: ").strip()
        try:
            picked = int(raw) - 1
            if 0 <= picked < len(choices):
                return picked
        except ValueError:
            pass
        return default

    def save_env_values(**_values: str) -> None:
        raise RuntimeError("hermes_cli.gateway_setup_wizard.save_env_values is unavailable")

    def offer_home_channel(_env_var: str, _chat_id: str, _label: str) -> None:
        return None

from .config import (
    DEFAULT_LANGUAGE,
    ENV_ALLOW_ALL_USERS,
    ENV_ALLOWED_USERS,
    ENV_APP_ID,
    ENV_APP_SECRET,
    ENV_DOMAIN,
    ENV_GROUP_ALLOWED_CHATS,
    ENV_HOME_CHANNEL,
    normalize_domain,
    normalize_language,
)
from .i18n import t


def _resolve_setup_language(
    language: Optional[str],
    get_plugin_config: Optional[Callable[[str, Any], Any]],
) -> str:
    if language is not None:
        return normalize_language(language)
    if get_plugin_config is not None:
        return normalize_language(get_plugin_config("language", DEFAULT_LANGUAGE))
    from . import get_plugin_config as _pkg_get_config

    return normalize_language(_pkg_get_config("language", DEFAULT_LANGUAGE))


def interactive_setup(
    *,
    language: Optional[str] = None,
    get_plugin_config: Optional[Callable[[str, Any], Any]] = None,
) -> None:
    """Configure Feishu / Lark Card 2.0 credentials and allowlists via Hermes CLI setup."""
    lang = _resolve_setup_language(language, get_plugin_config)
    print_setup_header(t("setup_header", lang))
    print_info(t("setup_step_1", lang))
    print_info(t("setup_step_2", lang))
    print_info(t("setup_step_3", lang))

    app_id = (prompt(t("setup_prompt_app_id", lang), password=False) or "").strip()
    if not app_id:
        print_warning(t("setup_skipped_app_id", lang))
        return
    app_secret = (prompt(t("setup_prompt_app_secret", lang), password=True) or "").strip()
    if not app_secret:
        print_warning(t("setup_skipped_app_secret", lang))
        return
    if not re.fullmatch(r"cli_[A-Za-z0-9_-]+", app_id):
        print_warning(t("setup_invalid_app_id_warning", lang))

    domain_idx = prompt_choice(
        t("setup_prompt_domain", lang),
        [t("setup_domain_feishu", lang), t("setup_domain_lark", lang)],
        0,
    )
    domain = normalize_domain("lark" if domain_idx == 1 else "feishu")

    env_updates: dict[str, str] = {
        ENV_APP_ID: app_id,
        ENV_APP_SECRET: app_secret,
        ENV_DOMAIN: domain,
    }

    allowed_users = (prompt_csv(t("setup_prompt_allowed_users", lang), "") or "").strip()
    if allowed_users:
        env_updates[ENV_ALLOWED_USERS] = allowed_users
        env_updates[ENV_ALLOW_ALL_USERS] = "false"
        print_success(t("setup_allowlist_saved", lang))
    else:
        # Clear any previously saved allowlist so re-runs do not silently override the chosen DM policy.
        env_updates[ENV_ALLOWED_USERS] = ""
        allow_all_idx = prompt_choice(
            t("setup_prompt_dm_policy", lang),
            [
                t("setup_dm_pairing", lang),
                t("setup_dm_allow_all", lang),
            ],
            0,
        )
        env_updates[ENV_ALLOW_ALL_USERS] = "true" if allow_all_idx == 1 else "false"

    group_chats = (prompt_csv(t("setup_prompt_group_chats", lang), "") or "").strip()
    if group_chats:
        env_updates[ENV_GROUP_ALLOWED_CHATS] = group_chats

    save_env_values(**env_updates)
    # Only offer a concrete chat: offering "" (default Yes) would overwrite a saved home channel with blank.
    home_candidates = [c for c in group_chats.split(",") if c.strip()] if group_chats else []
    if len(home_candidates) == 1:
        offer_home_channel(ENV_HOME_CHANNEL, home_candidates[0].strip(), t("setup_home_channel_label", lang))
    else:
        print_warning(t("setup_home_channel_manual_hint", lang))
    print_success(t("setup_complete", lang))
