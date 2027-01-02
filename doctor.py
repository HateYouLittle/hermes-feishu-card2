"""Self-check diagnostics (``feishu-card2 doctor``) and Feishu permission/scope error translator."""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import sys
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from .config import (
    DEFAULT_LANGUAGE,
    MAX_CARD_BYTES,
    MAX_CARD_ELEMENTS,
    MAX_CARD_TABLES,
    check_requirements,
    normalize_language,
    resolve_behavior_settings,
    resolve_credentials,
)
from .i18n import t
from .transport import FeishuTransport

_SCOPE_LIST_RE = re.compile(r"\[([a-zA-Z0-9_:.,\-\s\"']+)\]")
_SINGLE_SCOPE_RE = re.compile(r"\b(?:im|cardkit|docx|contact|drive|bitable|wiki):[a-zA-Z0-9_.:-]+\b")
_STRICT_CHAT_ID_RE = re.compile(r"^oc_[A-Za-z0-9_-]{4,120}$")

_KNOWN_ERROR_HINTS: dict[int, str] = {
    99991672: "doctor_hint_99991672",
    99991663: "doctor_hint_invalid_token",
    99991664: "doctor_hint_invalid_token",
    230002: "doctor_hint_not_in_chat",
    230013: "doctor_hint_not_in_chat",
    230027: "doctor_hint_not_in_chat",
    200860: "doctor_hint_200860",
    300309: "doctor_hint_300309",
}


def mask_app_id(app_id: str) -> str:
    """Return a non-sensitive preview of a Feishu App ID (never returns secrets)."""
    raw = str(app_id or "").strip()
    if not raw:
        return "(unset)"
    if len(raw) <= 8:
        return f"{raw[:2]}***"
    return f"{raw[:6]}...{raw[-4:]}"


def extract_missing_scopes(msg: str) -> list[str]:
    """Parse required scope names from a Feishu ``99991672`` permission denial message."""
    text = str(msg or "")
    scopes: list[str] = []
    seen: set[str] = set()
    bracket = _SCOPE_LIST_RE.search(text)
    if bracket:
        for item in bracket.group(1).split(","):
            tok = item.strip().strip("\"'")
            if tok and _SINGLE_SCOPE_RE.fullmatch(tok) and tok not in seen:
                seen.add(tok)
                scopes.append(tok)
        if scopes:
            return scopes
    for m in _SINGLE_SCOPE_RE.finditer(text):
        tok = m.group(0).strip()
        if tok and tok not in seen:
            seen.add(tok)
            scopes.append(tok)
    return scopes


def explain_feishu_error(code: int, msg: str = "", *, lang: Optional[str] = None) -> str:
    """Translate common Feishu OpenAPI error codes (especially ``99991672``) into actionable hints."""
    resolved = normalize_language(lang)
    if code == 99991672:
        scopes = extract_missing_scopes(msg)
        if scopes:
            return t("doctor_hint_99991672_scopes", resolved, scopes=", ".join(scopes))
        return t("doctor_hint_99991672", resolved)
    key = _KNOWN_ERROR_HINTS.get(int(code or 0))
    if key:
        return t(key, resolved)
    return ""


@dataclass(frozen=True)
class DoctorCheck:
    """One diagnostic check outcome."""

    name: str
    status: str  # "ok" | "warn" | "error" | "skip"
    summary: str
    detail: str = ""
    hint: str = ""

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "name": self.name,
            "status": self.status,
            "summary": self.summary,
        }
        if self.detail:
            out["detail"] = self.detail
        if self.hint:
            out["hint"] = self.hint
        return out


@dataclass
class DoctorReport:
    """Aggregate result of :func:`run_feishu_doctor`."""

    checks: list[DoctorCheck] = field(default_factory=list)
    domain: str = "feishu"
    app_id_masked: str = "(unset)"
    language: str = DEFAULT_LANGUAGE

    @property
    def ok(self) -> bool:
        return all(c.status != "error" for c in self.checks)

    @property
    def has_warnings(self) -> bool:
        return any(c.status == "warn" for c in self.checks)

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "has_warnings": self.has_warnings,
            "domain": self.domain,
            "app_id": self.app_id_masked,
            "checks": [c.to_dict() for c in self.checks],
        }

    def format_text(self, *, lang: Optional[str] = None) -> str:
        resolved = normalize_language(lang or self.language)
        icons = {"ok": "✅", "warn": "⚠️", "error": "❌", "skip": "⏭️"}
        lines = [
            t("doctor_report_header", resolved, domain=self.domain, app_id=self.app_id_masked),
        ]
        for chk in self.checks:
            icon = icons.get(chk.status, "•")
            lines.append(f"{icon} [{chk.name}] {chk.summary}")
            if chk.detail:
                lines.append(f"   {chk.detail}")
            if chk.hint:
                lines.append(f"   {t('doctor_hint_prefix', resolved)} {chk.hint}")
        verdict_key = "doctor_verdict_ok" if self.ok else "doctor_verdict_fail"
        lines.append(t(verdict_key, resolved))
        return "\n".join(lines)


async def run_feishu_doctor(
    pconfig: Any = None,
    *,
    get_plugin_config: Optional[Callable[[str, Any], Any]] = None,
    transport: Optional[FeishuTransport] = None,
    probe_live: bool = True,
    probe_scopes: bool = True,
    language: Optional[str] = None,
) -> DoctorReport:
    """Run offline and optional live Feishu Card 2.0 health & permission checks."""
    settings = resolve_behavior_settings(get_plugin_config)
    lang = normalize_language(language or settings.language)
    creds = resolve_credentials(pconfig)
    report = DoctorReport(
        domain=creds.domain,
        app_id_masked=mask_app_id(creds.app_id),
        language=lang,
    )

    # 1. Runtime Python dependencies
    if check_requirements():
        report.checks.append(
            DoctorCheck(
                name="dependencies",
                status="ok",
                summary=t("doctor_deps_ok", lang),
            )
        )
    else:
        report.checks.append(
            DoctorCheck(
                name="dependencies",
                status="error",
                summary=t("doctor_deps_missing", lang),
                hint="pip install 'lark-oapi>=1.6.8,<2' 'httpx>=0.27,<1' 'requests>=2.31,<3' 'websockets>=12,<16'",
            )
        )

    # 2. Credentials & domain
    if creds.is_configured:
        if not creds.app_id.startswith("cli_"):
            report.checks.append(
                DoctorCheck(
                    name="credentials",
                    status="warn",
                    summary=t("doctor_creds_warn_prefix", lang, app_id=report.app_id_masked, domain=creds.domain),
                    hint=t("setup_invalid_app_id_warning", lang),
                )
            )
        else:
            report.checks.append(
                DoctorCheck(
                    name="credentials",
                    status="ok",
                    summary=t("doctor_creds_ok", lang, app_id=report.app_id_masked, domain=creds.domain),
                )
            )
    elif transport is not None:
        report.checks.append(
            DoctorCheck(
                name="credentials",
                status="ok",
                summary=t("doctor_creds_injected", lang, domain=creds.domain),
            )
        )
    else:
        report.checks.append(
            DoctorCheck(
                name="credentials",
                status="error",
                summary=t("doctor_creds_missing", lang),
                hint=t("doctor_creds_missing_hint", lang),
            )
        )

    # 3. Access-control & behavior settings sanity
    has_access_rule = bool(creds.allow_all_users or creds.allowed_users or creds.group_allowed_chats)
    cfg_detail = (
        f"streaming={settings.streaming_enabled}, panels_position={settings.panels_position}, "
        f"card_width_mode={settings.card_width_mode}, docx_overflow={settings.docx_overflow_enabled}, "
        f"require_mention_in_group={settings.require_mention_in_group}"
    )
    if not has_access_rule:
        report.checks.append(
            DoctorCheck(
                name="config_sanity",
                status="warn",
                summary=t("doctor_config_pairing_only", lang),
                detail=cfg_detail,
                hint=t("doctor_config_pairing_hint", lang),
            )
        )
    else:
        report.checks.append(
            DoctorCheck(
                name="config_sanity",
                status="ok",
                summary=t("doctor_config_ok", lang),
                detail=cfg_detail,
            )
        )

    # 4. Card budget & transport mode
    report.checks.append(
        DoctorCheck(
            name="card_budget",
            status="ok",
            summary=t(
                "doctor_budget_ok",
                lang,
                max_bytes=MAX_CARD_BYTES,
                max_elements=MAX_CARD_ELEMENTS,
                max_tables=MAX_CARD_TABLES,
            ),
        )
    )

    if not probe_live:
        report.checks.append(
            DoctorCheck(
                name="live_probe",
                status="skip",
                summary=t("doctor_live_skipped", lang),
            )
        )
        return report

    if not creds.is_configured and transport is None:
        report.checks.append(
            DoctorCheck(
                name="live_probe",
                status="skip",
                summary=t("doctor_live_no_creds", lang),
            )
        )
        return report

    owns_transport = transport is None
    tr = transport or FeishuTransport(creds.app_id, creds.app_secret, creds.domain)
    try:
        # 5. Tenant access token
        get_tok = getattr(tr, "get_tenant_access_token", None) or getattr(tr, "_get_tenant_access_token", None)
        if callable(get_tok):
            try:
                tok = await get_tok()
                if tok:
                    exp = getattr(tr, "_token_expires_at", 0.0)
                    ttl_s = max(0, int(exp - time.monotonic())) if isinstance(exp, (int, float)) and exp > 0 else 0
                    ttl_str = f"TTL ~{ttl_s}s" if ttl_s > 0 else "active"
                    report.checks.append(
                        DoctorCheck(
                            name="tenant_token",
                            status="ok",
                            summary=t("doctor_token_ok", lang, ttl=ttl_str),
                        )
                    )
                else:
                    report.checks.append(
                        DoctorCheck(
                            name="tenant_token",
                            status="error",
                            summary=t("doctor_token_empty", lang),
                        )
                    )
            except Exception as exc:
                report.checks.append(
                    DoctorCheck(
                        name="tenant_token",
                        status="error",
                        summary=t("doctor_token_error", lang, error=str(exc)),
                        hint=t("doctor_token_error_hint", lang),
                    )
                )
                return report

        # 6. Bot identity probe (/open-apis/bot/v3/info)
        probe_res_fn = getattr(tr, "probe_bot_info_result", None)
        probe_raw_fn = getattr(tr, "probe_bot_info_raw", None)
        if callable(probe_res_fn) or callable(probe_raw_fn):
            try:
                res = await (probe_res_fn() if callable(probe_res_fn) else probe_raw_fn())
                if isinstance(res, dict):
                    bot = res.get("bot") if isinstance(res.get("bot"), dict) else res
                    app_name = str(bot.get("app_name") or "").strip() or "(unnamed)"
                    open_id = str(bot.get("open_id") or "").strip() or "(unknown)"
                    if open_id != "(unknown)" or app_name != "(unnamed)":
                        report.checks.append(
                            DoctorCheck(
                                name="bot_info",
                                status="ok",
                                summary=t("doctor_bot_ok", lang, app_name=app_name, open_id=open_id),
                            )
                        )
                    else:
                        report.checks.append(
                            DoctorCheck(
                                name="bot_info",
                                status="error",
                                summary=t("doctor_api_failed", lang, endpoint="bot/v3/info", code=-1, msg="empty bot info"),
                                hint=explain_feishu_error(99991672, "", lang=lang),
                            )
                        )
                elif res is None:
                    report.checks.append(
                        DoctorCheck(
                            name="bot_info",
                            status="error",
                            summary=t("doctor_api_failed", lang, endpoint="bot/v3/info", code=-1, msg="probe returned None"),
                            hint=explain_feishu_error(99991672, "", lang=lang),
                        )
                    )
                elif getattr(res, "ok", False):
                    data_dict = getattr(res, "data", None) or {}
                    bot = data_dict.get("bot") if isinstance(data_dict.get("bot"), dict) else data_dict
                    app_name = str(bot.get("app_name") or "").strip() or "(unnamed)"
                    open_id = str(bot.get("open_id") or "").strip() or "(unknown)"
                    report.checks.append(
                        DoctorCheck(
                            name="bot_info",
                            status="ok",
                            summary=t("doctor_bot_ok", lang, app_name=app_name, open_id=open_id),
                        )
                    )
                else:
                    code = int(getattr(res, "code", -1) or -1)
                    msg = str(getattr(res, "msg", "") or "")
                    report.checks.append(
                        DoctorCheck(
                            name="bot_info",
                            status="error",
                            summary=t("doctor_api_failed", lang, endpoint="bot/v3/info", code=code, msg=msg),
                            hint=explain_feishu_error(code, msg, lang=lang),
                        )
                    )
            except Exception as exc:
                report.checks.append(
                    DoctorCheck(
                        name="bot_info",
                        status="error",
                        summary=t("doctor_api_exception", lang, endpoint="bot/v3/info", error=str(exc)),
                    )
                )

        # 7. Optional home-channel read probe (verifies im:chat:readonly & bot membership)
        if probe_scopes and creds.home_channel and _STRICT_CHAT_ID_RE.fullmatch(creds.home_channel):
            req_json = getattr(tr, "request_json", None)
            if callable(req_json):
                try:
                    res = await req_json(
                        "GET",
                        "/open-apis/im/v1/chats/:chat_id",
                        paths={"chat_id": creds.home_channel},
                    )
                    if getattr(res, "ok", False):
                        chat_name = str((res.data or {}).get("name") or creds.home_channel)
                        chat_mode = str((res.data or {}).get("chat_mode") or "group")
                        report.checks.append(
                            DoctorCheck(
                                name="home_channel_scope",
                                status="ok",
                                summary=t(
                                    "doctor_home_chat_ok",
                                    lang,
                                    chat_id=creds.home_channel,
                                    name=chat_name,
                                    mode=chat_mode,
                                ),
                            )
                        )
                    else:
                        code = int(getattr(res, "code", -1) or -1)
                        msg = str(getattr(res, "msg", "") or "")
                        report.checks.append(
                            DoctorCheck(
                                name="home_channel_scope",
                                status="error" if code == 99991672 else "warn",
                                summary=t(
                                    "doctor_api_failed",
                                    lang,
                                    endpoint=f"im/v1/chats/{creds.home_channel}",
                                    code=code,
                                    msg=msg,
                                ),
                                hint=explain_feishu_error(code, msg, lang=lang),
                            )
                        )
                except Exception as exc:
                    report.checks.append(
                        DoctorCheck(
                            name="home_channel_scope",
                            status="warn",
                            summary=t("doctor_api_exception", lang, endpoint="im/v1/chats", error=str(exc)),
                        )
                    )
    finally:
        if owns_transport:
            aclose_fn = getattr(tr, "aclose", None)
            if callable(aclose_fn):
                await aclose_fn()

    return report


def _main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Feishu Card 2.0 plugin diagnostics")
    parser.add_argument("--json", action="store_true", dest="as_json", help="Emit machine-readable JSON")
    parser.add_argument("--offline", action="store_true", help="Skip live Feishu OpenAPI probes")
    parser.add_argument("--no-scopes", action="store_true", help="Skip optional home-channel scope probes")
    parser.add_argument("--lang", choices=("en", "zh"), default=None, help="Output language (en/zh)")
    args = parser.parse_args(argv)

    report = asyncio.run(
        run_feishu_doctor(
            probe_live=not args.offline,
            probe_scopes=not args.no_scopes,
            language=args.lang,
        )
    )
    if args.as_json:
        print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
    else:
        print(report.format_text(lang=args.lang))
    return 0 if report.ok else 1


if __name__ == "__main__":  # pragma: no cover - CLI entrypoint
    sys.exit(_main())
