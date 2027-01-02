"""Core Hermes BasePlatformAdapter implementation for Feishu Card 2.0."""

from __future__ import annotations

import asyncio
import dataclasses
import hashlib
import inspect
import json
import logging
import re
import sys
import threading
import time
import uuid
from collections import OrderedDict
from contextlib import nullcontext
from pathlib import Path
from typing import Any, Callable, Optional

from gateway.config import Platform, PlatformConfig
from gateway.platforms._shared import get_scoped_secret
from gateway.platforms.base import BasePlatformAdapter, ExecApprovalPrompt, SendResult
from gateway.platforms.event import MessageEvent, MessageType
try:
    from gateway.platforms.event import ProcessingOutcome
except ImportError:  # pragma: no cover - backward compatibility with older Hermes versions
    from enum import Enum

    class ProcessingOutcome(Enum):  # type: ignore[no-redef]
        SUCCESS = "success"
        FAILURE = "failure"
        CANCELLED = "cancelled"
from gateway.platforms.helpers import MessageDeduplicator

from .card_actions import (
    ActivePickerState,
    ActiveSlashConfirmState,
    ActiveVaultCodeState,
    CardActionRouter,
)
from .card_budget import measure_cardkit_create_bytes, prepare_card_markdown, split_markdown_for_cards
from .card_builder import (
    build_approval_card,
    build_choice_picker_card,
    build_clarify_card,
    build_clarify_retired_card,
    build_model_picker_card,
    build_slash_confirm_card,
    build_static_card,
    build_update_prompt_card,
    build_vault_code_card,
    clarify_checker_entries,
    normalize_clarify_multi_options,
)
from .card_stream import (
    CardStreamManager,
    VIRTUAL_INTERIM_MSG_PREFIX,
    VIRTUAL_PROGRESS_MSG_PREFIX,
    VIRTUAL_STATUS_MSG_PREFIX,
    _is_progress_overlay_block,
)
from .config import (
    FeishuCard2BehaviorSettings,
    FeishuCard2Credentials,
    PLATFORM_NAME,
    parse_csv_list,
    resolve_behavior_settings,
    resolve_credentials,
)
from .i18n import HEARTBEAT_EXTRA_MARKERS, t
from .media import (
    MAX_FEISHU_FILE_BYTES,
    MAX_FEISHU_IMAGE_BYTES,
    cache_inbound_resource,
    check_outbound_file_size,
    download_remote_bytes,
    extract_video_thumbnail_bytes,
    is_ogg_opus_file,
    map_feishu_file_type,
    prepare_opus_voice_file,
    probe_media_duration_ms,
    upload_file_bytes,
    upload_image_bytes,
)
from .merge_forward import (
    INTERACTIVE_CARD_GENERIC_TEXT,
    INTERACTIVE_CARD_UNAVAILABLE_TEXT,
    MERGE_FORWARD_FALLBACK_TEXT,
    MERGE_FORWARD_MAX_MEDIA,
    MergeForwardMediaItem,
    _extract_post_folders,
    _walk_post_resources,
    describe_other_message,
    extract_interactive_card_text,
    fetch_interactive_card_text,
    fetch_merge_forward_expansion,
    resolve_post_body,
)
from .transport import FeishuApiResult, FeishuTransport
from .turn_registry import get_turn_registry

logger = logging.getLogger(__name__)

_VALID_REPLY_MSG_RE = re.compile(r"^om_[a-zA-Z0-9_]+$")
_OU_ID_FULL_RE = re.compile(r"ou_[A-Za-z0-9]{1,64}")
_MENTION_PLACEHOLDER_RE = re.compile(r"@_user_\d+\s*")
_QUOTED_TEXT_MAX_CHARS = 2000
_SEND_RESULT_FIELDS = {f.name for f in dataclasses.fields(SendResult)} if dataclasses.is_dataclass(SendResult) else set()


def _make_send_result(**kwargs: Any) -> SendResult:
    """Construct ``SendResult`` filtering optional fields unsupported by older Hermes cores."""
    if _SEND_RESULT_FIELDS:
        filtered = {k: v for k, v in kwargs.items() if k in _SEND_RESULT_FIELDS}
    else:
        filtered = kwargs
    return SendResult(**filtered)


# Transport exceptions after the request body was (possibly) delivered: a blind resend may duplicate.
_OUTCOME_UNKNOWN_ERRORS = frozenset({"ReadTimeout", "WriteTimeout"})
# Connection never established: nothing reached Feishu, a resend is safe.
_NEVER_SENT_ERRORS = frozenset({"ConnectTimeout", "ConnectError", "PoolTimeout"})
# A retry after an ambiguous/retryable failure (exception, 5xx, 429) within this window reuses its
# Feishu request ``uuid`` so the server dedupes it. Successful sends and terminal business errors evict
# the entry immediately, so a legitimately repeated identical message still posts.
_SEND_UUID_REUSE_WINDOW_S = 180.0
_SEND_UUID_CACHE_MAX = 512
# How many other known in-topic messages to try when a reply anchor was recalled.
_MAX_ANCHOR_FALLBACKS = 3
# The card itself was refused: a retry is useless, and anything simpler loses its buttons and fields.
_CARD_REJECTED_KINDS = frozenset({"bad_format", "too_long", "unknown"})
# How long a message waits for earlier ones of its conversation (attachments still downloading) before it is
# handed to the host anyway, so a stuck download can never wedge a chat.
_INBOUND_ORDER_WAIT_S = 60.0
# Plain-word answers core accepts to a blocking approval (its English and Chinese lists). Only used to let
# them skip the inbound queue, so a false positive merely delivers a short message early.
_BARE_APPROVAL_REPLIES = frozenset(
    "approve|yes|ok|okay|confirm|y|deny|no|reject|cancel|n|always|approve always|always approve|session|"
    "approve session|session approve|批准|是|好|确认|同意|可以|拒绝|否|不|取消|不行|👍|👎".split("|")
)
# How long the unsent tail of a partly delivered split reply is kept for a resume. Core retries inline within
# seconds and its delivery ledger within minutes; the cap bounds memory held by replies nobody asks for again.
_PARTIAL_DELIVERY_TTL_S = 3600.0
_PARTIAL_DELIVERY_MAX = 32
# Tail-only retries inside send() itself, for callers (cron delivery, notices) with no resume of their own.
_PARTIAL_INLINE_RETRY_DELAYS = (1.0, 2.0)
# Leads every "Recovered reply" marker core's delivery ledger prepends when it re-sends a final reply.
_LEDGER_MARKER_HEAD = "\u267b\ufe0f"


@dataclasses.dataclass
class _OutboundPart:
    """One not-yet-delivered message of a split reply."""

    content: str
    plain: str
    msg_type: str = "interactive"
    # False for prompts that are useless without their controls: report a rejected card instead.
    degradable: bool = True
    # (reply_to, thread_id, reply_in_thread); None derives it from the delivery's own routing.
    route: Optional[tuple[Optional[str], Optional[str], bool]] = None


@dataclasses.dataclass
class _SplitDelivery:
    """A reply being delivered part by part; kept after a partial failure so only the tail is re-sent."""

    chat_id: str
    content: str
    parts: list[_OutboundPart]
    reply_to: Optional[str]
    thread_id: Optional[str]
    sent_ids: list[str] = dataclasses.field(default_factory=list)
    # The failed part certainly never arrived, so an immediate re-send cannot duplicate it.
    certain: bool = False
    expires_at: float = 0.0
    notify: bool = False  # final answer: owes the completion notice once every part is out


def _certainly_undelivered(code: int = 0, exc: Optional[BaseException] = None, msg: str = "") -> bool:
    """True only when Feishu cannot have created the message: an explicit refusal, or no connection."""
    if exc is not None:
        return bool({cls.__name__ for cls in type(exc).__mro__} & _NEVER_SENT_ERRORS)
    if code <= 0 or 500 <= code < 600:
        return False
    lowered = str(msg or "").lower()
    if any(tok in lowered for tok in ("timeout", "timed out", "server error", "internal error")):
        return False
    return True


def _mark_certainty(
    result: SendResult, *, code: int = 0, exc: Optional[BaseException] = None, msg: str = ""
) -> SendResult:
    result.raw_response = {"certain": _certainly_undelivered(code, exc, msg)}
    return result


def _name_rate_limit(error: str, error_kind: Optional[str]) -> str:
    """Core recognises a rate limit by its wording; Feishu says "frequency limit", which it does not."""
    if error_kind == "rate_limited" and "rate limit" not in error.lower():
        return f"rate limit: {error}"
    return error


def _classify_feishu_send_error(
    code: int = 0,
    msg: str = "",
    *,
    exc: Optional[BaseException] = None,
) -> tuple[str, bool]:
    """Map Feishu OpenAPI errors or transport exceptions to ``(error_kind, retryable)``."""
    lowered = f"{msg or ''} {exc or ''}".lower()
    if exc is not None:
        exc_names = {cls.__name__ for cls in type(exc).__mro__}
        if exc_names & _OUTCOME_UNKNOWN_ERRORS:
            # The request left the client; Feishu may already have created the message.
            return "transient", False
        if exc_names & _NEVER_SENT_ERRORS:
            return "transient", True
        if isinstance(exc, (TimeoutError, ConnectionError, OSError)) or any(
            tok in lowered for tok in ("timeout", "timed out", "connection", "reset", "temporarily", "502", "503", "504")
        ):
            return "transient", True
        if isinstance(exc, ValueError) and any(
            tok in lowered for tok in ("exceed", "too large", "too long", "limit", "max_bytes")
        ):
            return "too_long", False
        return "unknown", False
    if code in {99991400, 429} or "rate limit" in lowered or "frequency" in lowered:
        return "rate_limited", True
    if code in {200860, 230025} or "too large" in lowered or "too long" in lowered:
        return "too_long", False
    if code in {99991672, 230002, 230013, 230027, 403} or any(
        tok in lowered for tok in ("permission", "forbidden", "not in chat", "no access")
    ):
        return "forbidden", False
    if code == 230001:
        if any(
            tok in lowered
            for tok in (
                "message_id",
                "parent",
                "not found",
                "recalled",
                "withdrawn",
                "deleted",
                "thread",
            )
        ):
            return "not_found", False
        return "bad_format", False
    if code in {230011, 230006, 404} or any(
        tok in lowered for tok in ("not found", "message_id_invalid", "chat not found")
    ):
        return "not_found", False
    if code in {230099, 11310, 230004, 99992402, 300309, 200570, 100290}:
        return "bad_format", False
    # Feishu 6-digit business codes must NOT fall into ">= 500 -> transient": 500-599 are HTTP
    # statuses; >=100000 without an explicit transient classification is non-retryable.
    if code == -1 or 500 <= code < 600 or any(tok in lowered for tok in ("timeout", "server error", "internal error")):
        return "transient", True
    return "unknown", False


def _make_send_error_result(
    *,
    code: int = 0,
    msg: str = "",
    exc: Optional[BaseException] = None,
    error: Optional[str] = None,
    error_kind_override: Optional[str] = None,
    retryable_override: Optional[bool] = None,
) -> SendResult:
    """Build a classified failure ``SendResult`` across all outbound methods."""
    err_kind, retryable = _classify_feishu_send_error(code, msg, exc=exc)
    if error_kind_override is not None:
        err_kind = error_kind_override
    if retryable_override is not None:
        retryable = retryable_override
    if error is None:
        if exc is not None:
            exc_name = type(exc).__name__
            exc_msg = str(exc)
            # Core's _is_timeout_error checks the error string for "readtimeout"/"writetimeout";
            # bare httpx.ReadTimeout("") / WriteTimeout("") have an empty message.
            error = exc_msg if exc_name in exc_msg else (f"{exc_name}: {exc_msg}" if exc_msg else exc_name)
        else:
            error = f"Feishu error {code}: {msg}"
    return _make_send_result(
        success=False,
        error=_name_rate_limit(error, err_kind),
        error_kind=err_kind,
        retryable=retryable,
    )

# Processing-status reactions (on by default; opt out via ``processing_reactions: false``). Feishu reactions render
# as prominent badges, so only the start (Typing) and failure (CrossMark) are marked; the
# reply itself is the success signal.
_REACTION_IN_PROGRESS = "Typing"
_REACTION_FAILURE = "CrossMark"
# Bound on the (message_id -> reaction_id) handle cache. Happy-path entries drain on
# completion; the cap is a safeguard against unbounded growth from delete-failures.
_PROCESSING_REACTION_CACHE_MAX = 256


def _resolve_platform_enum() -> Platform:
    try:
        plat = Platform(PLATFORM_NAME)
        if plat is not None:
            return plat
    except ValueError:
        pass
    # Unit tests may instantiate the adapter without calling register(ctx).
    # Platform.FEISHU was removed in Hermes v0.23.6+ when Feishu moved to a plugin.
    return getattr(Platform, "FEISHU", Platform.LOCAL)


def _strip_plugin_chip_rows(text: str) -> str:
    """Remove inline tool-chip tags (never valid in a simplified/no-tag card) from fallback text."""
    return re.sub(r"[^\S\n]*(?:<text_tag[^>]*>[^<\n]*</text_tag>[^\n]*)+\n?", "", text or "")


def _resolve_inbound_thread_id(message: Any, *, is_group: bool) -> Optional[str]:
    """Distinguish true Feishu topic/thread replies from plain quote-replies.

    Real Feishu ``EventMessage`` payloads include ``thread_id`` (``omt_...``) ONLY when
    the message belongs to an actual thread/topic. Plain quote-replies in DMs or normal
    groups set ``parent_id`` (and often ``root_id == parent_id``) with an empty
    ``thread_id`` — treating those as threads splits the user's conversation into a new
    session and forces ``reply_in_thread=True`` on outbound replies.
    """
    native_thread_id = str(getattr(message, "thread_id", "") or "").strip() or None
    root_id = str(getattr(message, "root_id", "") or "").strip() or None
    parent_id = str(getattr(message, "parent_id", "") or "").strip() or None
    has_thread_attr = hasattr(message, "thread_id")

    if native_thread_id:
        # Only ``om_`` ids leave this adapter: a topic's first post has no root, so it names the topic itself.
        message_id = str(getattr(message, "message_id", "") or "").strip()
        return next((i for i in (root_id, message_id) if i and i.startswith("om_")), None)
    if has_thread_attr:
        return None
    if not is_group and parent_id:
        return None
    if root_id and (not parent_id or root_id != parent_id):
        return root_id
    return None


def _normalize_rest_mentions(raw_mentions: Any) -> list[Any]:
    """Convert REST ``im/v1/messages`` mention dicts into objects compatible with ``_extract_inbound_text``."""
    out: list[Any] = []
    for item in raw_mentions or ():
        if isinstance(item, dict):
            raw_id = item.get("id")
            open_id = str(raw_id.get("open_id") or "") if isinstance(raw_id, dict) else str(raw_id or "")
            out.append(
                type(
                    "_RestMention",
                    (),
                    {
                        "key": str(item.get("key") or ""),
                        "name": str(item.get("name") or ""),
                        "id": type("_RestMentionId", (), {"open_id": open_id})(),
                    },
                )()
            )
        else:
            out.append(item)
    return out


def _is_valid_message_id(message_id: Optional[str]) -> bool:
    return bool(message_id and _VALID_REPLY_MSG_RE.match(message_id.strip()))


def _is_working_heartbeat_text(content: str) -> bool:
    """Detect Hermes Gateway periodic ``⏳ Working`` liveness heartbeats (excluding system advisories)."""
    stripped = (content or "").strip()
    if not stripped or "\n" in stripped or len(stripped) > 200:
        return False
    if not stripped.startswith("⏳"):
        return False
    lowered = stripped.lower()
    if any(
        phrase in lowered
        for phrase in (
            "saved and will be answered",
            "too many messages",
            "hermes is restarting",
            "another hermes process",
            "compression",
            "temporarily unavailable",
            "automatic recovery",
            "retrying in",
        )
    ):
        return False
    return any(marker in lowered for marker in ("—", "——", "iteration", " min", *HEARTBEAT_EXTRA_MARKERS))


# Built-in Hermes locale head strings for the 17 bundled locales (en, zh, zh-hant,
# ja, ko, de, es, fr, it, pt, ru, tr, uk, af, ar, ga, hu). Kept static so matching
# never imports yaml or private Hermes core modules (catalog rule 9).
_BUSY_ACK_STATIC_HEADS = (
    # en
    "↪ Redirected current run",
    "⏩ Steered into current run and its active subagent(s)",
    "⏩ Steered into current run",
    "⏳ Subagent working",
    "⏳ Compressing context",
    "⏳ Queued for the next turn",
    "⚡ Interrupting current task",
    # zh
    "↪ 已重定向当前运行",
    "⏩ 已引导至当前运行及其活跃的子代理",
    "⏩ 已引导至当前运行",
    "⏳ 子代理正在工作",
    "⏳ 正在压缩上下文",
    "⏳ 已排队至下一回合",
    "⚡ 正在中断当前任务",
    # zh-hant
    "↪ 已重新導向目前的執行",
    "⏩ 已引導至目前的執行及其進行中的子代理",
    "⏩ 已引導至目前的執行",
    "⏳ 子代理工作中",
    "⏳ 正在壓縮上下文",
    "⏳ 已排入下一輪佇列",
    "⚡ 正在中斷目前任務",
    # ja
    "↪ 現在の実行をリダイレクトしました",
    "⏩ 現在の実行とそのアクティブなサブエージェントにステアしました",
    "⏩ 現在の実行にステアしました",
    "⏳ サブエージェントが作業中",
    "⏳ コンテキストを圧縮中",
    "⏳ 次のターンにキューしました",
    "⚡ 現在のタスクを中断中",
    # ko
    "↪ 현재 실행 방향을 바꿨어요",
    "⏩ 현재 실행과 활성 서브에이전트에 조정 메시지를 전달했어요",
    "⏩ 현재 실행에 조정 메시지를 전달했어요",
    "⏳ 서브에이전트 작업 중",
    "⏳ 컨텍스트 압축 중",
    "⏳ 다음 턴 대기열에 추가됨",
    "⚡ 현재 작업 중단 중",
    # de
    "↪ Aktuellen Lauf umgelenkt",
    "⏩ In den aktuellen Lauf und seine aktiven Subagenten gelenkt",
    "⏩ In den aktuellen Lauf gelenkt",
    "⏳ Subagent arbeitet",
    "⏳ Kontext wird komprimiert",
    "⏳ Für den nächsten Zug eingereiht",
    "⚡ Aktuelle Aufgabe wird unterbrochen",
    # es
    "↪ Ejecución actual redirigida",
    "⏩ Redirigido a la ejecución actual y a sus subagentes activos",
    "⏩ Redirigido a la ejecución actual",
    "⏳ Subagente trabajando",
    "⏳ Comprimiendo el contexto",
    "⏳ En cola para el siguiente turno",
    "⚡ Interrumpiendo la tarea actual",
    # fr
    "↪ Exécution en cours redirigée",
    "⏩ Orienté vers l'exécution en cours et ses sous-agents actifs",
    "⏩ Orienté vers l'exécution en cours",
    "⏳ Sous-agent au travail",
    "⏳ Compression du contexte",
    "⏳ Mis en file pour le prochain tour",
    "⚡ Interruption de la tâche en cours",
    # it
    "↪ Esecuzione corrente reindirizzata",
    "⏩ Indirizzato nell'esecuzione corrente e nei suoi subagenti attivi",
    "⏩ Indirizzato nell'esecuzione corrente",
    "⏳ Subagente al lavoro",
    "⏳ Compressione del contesto",
    "⏳ In coda per il prossimo turno",
    "⚡ Interruzione dell'attività corrente",
    # pt
    "↪ Execução atual redirecionada",
    "⏩ Redirecionado para a execução atual e seus subagentes ativos",
    "⏩ Redirecionado para a execução atual",
    "⏳ Subagente trabalhando",
    "⏳ Comprimindo contexto",
    "⏳ Na fila para o próximo turno",
    "⚡ Interrompendo a tarefa atual",
    # ru
    "↪ Текущий запуск перенаправлен",
    "⏩ Корректировка передана в текущий запуск и его активные подагенты",
    "⏩ Корректировка передана в текущий запуск",
    "⏳ Подагент работает",
    "⏳ Сжимаю контекст",
    "⏳ В очереди на следующий ход",
    "⚡ Прерываю текущую задачу",
    # tr
    "↪ Mevcut çalışma yeniden yönlendirildi",
    "⏩ Mevcut çalışmaya ve aktif alt ajan(lar)ına yönlendirildi",
    "⏩ Mevcut çalışmaya yönlendirildi",
    "⏳ Alt ajan çalışıyor",
    "⏳ Bağlam sıkıştırılıyor",
    "⏳ Sonraki tur için sıraya alındı",
    "⚡ Mevcut görev kesiliyor",
    # uk
    "↪ Поточний запуск перенаправлено",
    "⏩ Скеровано в поточний запуск і його активних субагентів",
    "⏩ Скеровано в поточний запуск",
    "⏳ Субагент працює",
    "⏳ Стискаю контекст",
    "⏳ У черзі на наступний хід",
    "⚡ Перериваю поточне завдання",
    # af
    "↪ Huidige lopie herlei",
    "⏩ In die huidige lopie en sy aktiewe subagent(e) ingestuur",
    "⏩ In die huidige lopie ingestuur",
    "⏳ Subagent werk",
    "⏳ Konteks word saamgepers",
    "⏳ In die tou vir die volgende beurt",
    "⚡ Huidige taak word onderbreek",
    # ar
    "↪ أُعيد توجيه التشغيل الحالي",
    "⏩ تم التوجيه إلى التشغيل الحالي ووكلائه الفرعيين النشطين",
    "⏩ تم التوجيه إلى التشغيل الحالي",
    "⏳ الوكيل الفرعي يعمل",
    "⏳ جارٍ ضغط السياق",
    "⏳ في قائمة الانتظار للدور التالي",
    "⚡ جارٍ مقاطعة المهمة الحالية",
    # ga
    "↪ Rith reatha atreoraithe",
    "⏩ Stiúrtha isteach sa rith reatha agus a fho-ghníomhaire(í) gníomhach(a)",
    "⏩ Stiúrtha isteach sa rith reatha",
    "⏳ Fo-ghníomhaire ag obair",
    "⏳ Ag dlúthú an chomhthéacs",
    "⏳ I scuaine don chéad seal eile",
    "⚡ Ag cur isteach ar an tasc reatha",
    # hu
    "↪ A futó feladat átirányítva",
    "⏩ Beirányítva a futó feladatba és az aktív alügynök(ök)be",
    "⏩ Beirányítva a futó feladatba",
    "⏳ Az alügynök dolgozik",
    "⏳ Kontextus tömörítése",
    "⏳ Sorba állítva a következő körre",
    "⚡ A jelenlegi feladat megszakítása",
)

_BUSY_ACK_BOUNDARY_CHARS = frozenset({".", "。", " ", "（", "(", "—", "-"})


def _normalize_busy_ack_head(text: str) -> str:
    """Drop an optional emoji variation selector right after the leading symbol."""
    if len(text) >= 2 and text[1] == "\ufe0f":
        return text[0] + text[2:]
    return text


def _is_busy_ack_notice(content: str) -> bool:
    """Detect Hermes Gateway mid-turn busy-ack replies (redirect/steer/queue/subagent/...)."""
    stripped = (content or "").strip()
    if not stripped or "\n" in stripped or len(stripped) > 260:
        return False
    normalized = _normalize_busy_ack_head(stripped)
    if normalized[0] not in {"↪", "⏩", "⏳", "⚡"}:
        return False
    for head in _BUSY_ACK_STATIC_HEADS:
        if not normalized.startswith(head):
            continue
        if len(normalized) == len(head) or normalized[len(head)] in _BUSY_ACK_BOUNDARY_CHARS:
            return True
    return False


_BUSY_ACK_MAX_FOLD_CHARS = 600


def _busy_ack_notice_text(content: str) -> Optional[str]:
    """Return normalized busy-ack text to fold into the active card, or ``None``.

    Accepts single-line gateway busy-ack replies (existing grammar) and the one-time
    ``ack\\n\\n💡 First-time tip — ...`` onboarding suffix: EXACTLY one trailing block starting
    with ``"💡 "`` on a single line (CRLF normalized first). Any other trailing block, extra
    tip blocks, multi-line tips or ``"💡x"`` without a space are rejected (fail-safe: sent
    normally, never silently swallowed). Callers must exclude model interim commentary
    (``_interim_send``), which can coincidentally begin with ``⏳ Compressing context``.
    """
    stripped = (content or "").replace("\r\n", "\n").strip()
    if not stripped or len(stripped) > _BUSY_ACK_MAX_FOLD_CHARS:
        return None
    if _is_busy_ack_notice(stripped):
        return stripped
    blocks = [b.strip() for b in stripped.split("\n\n") if b.strip()]
    if len(blocks) != 2 or not _is_busy_ack_notice(blocks[0]):
        return None
    tip = blocks[1]
    if tip.startswith("💡 ") and "\n" not in tip:
        return f"{blocks[0]}\n\n{tip}"
    return None


# Hermes runtime footer line grammar (``format_runtime_footer``): segments joined by
# ``" · "`` on a single line. Used only for the *unflagged* footer capture heuristic —
# pre-flag Hermes cores (<= v1.0.6) send the footer as a plain trailing message.
_RUNTIME_FOOTER_MAX_LEN = 120
_MODEL_TOKEN = r"(?=[A-Za-z0-9_.:+/-]*[A-Za-z])[A-Za-z0-9][A-Za-z0-9_.:+/-]*"
_RUNTIME_FOOTER_MODEL_RE = re.compile(_MODEL_TOKEN)
_RUNTIME_FOOTER_SERVED_RE = re.compile(rf"{_MODEL_TOKEN} → {_MODEL_TOKEN}")
_RUNTIME_FOOTER_TAIL_RES = (
    re.compile(r"\d{1,3}%"),  # context_pct
    re.compile(r"(?:[<≤]1s|\d+s|\d+m\d{2}s)"),  # latency
    _RUNTIME_FOOTER_SERVED_RE,  # served_model (X → Y)
    re.compile(r"[~/][^\s·]+"),  # cwd (~/... or /...)
    re.compile(r"↑[\d.]+[kKmM]? ↓[\d.]+[kKmM]?(?: 💭[\d.]+[kKmM]?)?"),  # tokens
    re.compile(r"\$[\d.]+"),  # cost
    re.compile(r"\d+ (?:calls|次调用)"),  # api_calls
)


def _looks_like_runtime_footer(text: Any) -> bool:
    """Conservatively decide whether a bare send matches the Hermes runtime footer line.

    Requires a single line of 2-6 `` · ``-joined segments: a model short name (or an
    ``X → Y`` served-model pair) first, then only recognized footer segments (context
    %, latency, served-model, cwd, tokens, cost, api calls). Anything else — prose,
    one-word lines, long or multi-line text — must fall through to the normal send path.
    """
    line = str(text or "").strip()
    if not line or "\n" in line or len(line) > _RUNTIME_FOOTER_MAX_LEN:
        return False
    segments = line.split(" · ")
    if not 2 <= len(segments) <= 6:
        return False
    head_ok = _RUNTIME_FOOTER_MODEL_RE.fullmatch(segments[0]) or _RUNTIME_FOOTER_SERVED_RE.fullmatch(segments[0])
    if not head_ok:
        return False
    return all(any(rx.fullmatch(seg) for rx in _RUNTIME_FOOTER_TAIL_RES) for seg in segments[1:])


def parse_inbound_post_content(
    raw_content: str,
    mention_keys: Optional[dict[str, str]] = None,
    *,
    lang: Optional[str] = None,
) -> tuple[str, list[str]]:
    """Extract clean readable text and image keys from a Feishu rich-text (`post`) payload."""
    try:
        payload = json.loads(raw_content) if isinstance(raw_content, str) else raw_content
    except (TypeError, ValueError, RecursionError):
        return "", []
    if not isinstance(payload, dict):
        return "", []
    # Feishu post payloads can be wrapped under locale key (`zh_cn`/`en_us`) or directly have `content`/`content_v2`.
    body = resolve_post_body(payload, lang=lang)

    lines: list[str] = []
    image_keys: list[str] = []
    title = str(body.get("title") or "").strip()
    if title:
        lines.append(f"**{title}**")

    rows = body.get("content")
    if not isinstance(rows, list) or not rows:
        rows = body.get("content_v2")
    if isinstance(rows, list):
        for row in rows:
            if not isinstance(row, list):
                continue
            row_parts: list[str] = []
            for elem in row:
                if not isinstance(elem, dict):
                    continue
                tag = str(elem.get("tag") or "").lower()
                if tag in {"text", "md"}:
                    text = str(elem.get("text") or "")
                    row_parts.append(text)
                elif tag == "a":
                    label = str(elem.get("text") or "").strip()
                    href = str(elem.get("href") or "").strip()
                    row_parts.append(f"[{label}]({href})" if href and label else (href or label))
                elif tag == "at":
                    user_id = str(elem.get("user_id") or "").strip()
                    user_name = str(elem.get("user_name") or "").strip()
                    if mention_keys and user_id in mention_keys:
                        row_parts.append("")
                    elif user_name:
                        row_parts.append(f"@{user_name}")
                    elif user_id.lower() == "all":
                        row_parts.append("@all")
                    elif user_id.startswith("@_user_"):
                        row_parts.append(user_id)
                elif tag == "code_block":
                    lang = str(elem.get("language") or "").strip()
                    code = str(elem.get("text") or elem.get("content") or "")
                    row_parts.append(f"\n```{lang}\n{code}\n```\n")
                elif tag == "emotion":
                    emoji = str(elem.get("emoji_type") or "").strip()
                    if emoji:
                        row_parts.append(f":{emoji}:")
                elif tag == "hr":
                    row_parts.append("---")
                elif tag == "img":
                    img_key = str(elem.get("image_key") or "").strip()
                    if img_key:
                        image_keys.append(img_key)
            line = "".join(row_parts).strip()
            if line:
                lines.append(line)
    return "\n".join(lines).strip(), image_keys


class FeishuCard2Adapter(BasePlatformAdapter):
    """Feishu / Lark gateway adapter built for Card JSON 2.0 and CardKit v1."""

    SUPPORTS_NATIVE_STREAMING = True
    # Opt-out of Hermes core closing/degrading the native stream on Approval boundaries
    # (core capability flag NATIVE_STREAM_KEEP_OPEN_ON_APPROVAL; inert until core support lands).
    NATIVE_STREAM_KEEP_OPEN_ON_APPROVAL = True
    supports_code_blocks = True
    splits_long_messages = True

    def __init__(
        self,
        config: PlatformConfig,
        *,
        get_plugin_config: Optional[Callable[[str, Any], Any]] = None,
        transport: Optional[FeishuTransport] = None,
    ) -> None:
        super().__init__(config, _resolve_platform_enum())
        self._get_plugin_config = get_plugin_config
        self._creds: FeishuCard2Credentials = resolve_credentials(config)
        self._transport_override = transport
        self.transport: Optional[FeishuTransport] = transport
        self._dedup = MessageDeduplicator()
        self._bot_open_id: str = ""
        self._bot_name: str = ""
        # Lazy bot identity re-probe after a failed connect-time probe (monotonic deadline + backoff).
        self._bot_probe_next_at: float = 0.0
        self._bot_probe_backoff: float = 0.0
        self._lock_acquired: bool = False
        self._main_loop: Optional[asyncio.AbstractEventLoop] = None
        # Thread-safe lock guarding cross-thread LRU caches read from the WS callback thread.
        self._cache_lock = threading.RLock()
        # Bounded cache mapping inbound message_id -> thread_id so send_stream_frame(reply_to=...)
        # preserves Feishu thread anchors even when the core stream consumer omits thread_id.
        self._message_threads: OrderedDict[str, str] = OrderedDict()
        self._max_thread_cache = 2048
        # Bounded cache of chat_id -> is_forum for canonical om_ root thread_id resolution (post-auth).
        self._forum_chat_cache: dict[str, bool] = {}
        # Bounded cache mapping inbound message_id -> sender open_id for Stop-button ownership in groups.
        self._message_senders: OrderedDict[str, str] = OrderedDict()
        self._max_sender_cache = 2048
        # Bounded caches for sender display-name resolution (roster REST calls are post-gating only):
        # open_id -> (name, fetched_at), chat_id -> last successful roster fetch,
        # chat_id -> (failed_at, cooldown_s) per-chat failure backoff, and per-chat single-flight tasks.
        self._user_names: OrderedDict[str, tuple[str, float]] = OrderedDict()
        # Bounded LRU of group chat_id -> known member open_ids (populated from roster fetches,
        # inbound authorized messages, and harvested mentions) for chat-scoped mention resolution.
        self._chat_member_ids: OrderedDict[str, set[str]] = OrderedDict()
        self._chat_members_fetched: OrderedDict[str, float] = OrderedDict()
        self._chat_members_failed: OrderedDict[str, tuple[float, float]] = OrderedDict()
        self._chat_members_inflight: dict[str, Any] = {}
        self._max_user_name_cache = 2048
        self._max_chat_members_per_chat = 512
        # Bounded LRU cache mapping chat_id -> normalized chat_type ("dm" | "group" | "forum").
        # Feishu DM and group chat_ids both start with "oc_", so prefix matching is invalid.
        self._chat_types: OrderedDict[str, str] = OrderedDict()
        self._max_chat_type_cache = 2048
        # message_id -> reaction_id for the in-progress "Typing" badge (drained on completion).
        self._pending_processing_reactions: OrderedDict[str, str] = OrderedDict()
        self._inflight_processing_reactions: set[str] = set()
        self._completed_inflight_reactions: set[str] = set()
        self._stream_manager = CardStreamManager(self, get_turn_registry())
        self._action_router = CardActionRouter(self)

    def rewire_plugin_handlers(self) -> None:
        super().rewire_plugin_handlers()
        current = self._get_plugin_config
        if (
            getattr(current, "__module__", None) == (__package__ or "")
            and getattr(current, "__name__", None) == "get_plugin_config"
        ):
            package_module = sys.modules.get(__package__ or "")
            refreshed = getattr(package_module, "get_plugin_config", None)
            if callable(refreshed):
                self._get_plugin_config = refreshed

    @property
    def credentials(self) -> FeishuCard2Credentials:
        return self._creds

    @property
    def behavior_settings(self) -> FeishuCard2BehaviorSettings:
        return resolve_behavior_settings(self._get_plugin_config)

    @property
    def bot_open_id(self) -> str:
        return self._bot_open_id

    async def _canonical_forum_thread_id(
        self,
        chat_id: str,
        thread_id: Optional[str],
        root_id: str,
        message_id: str,
        is_group: bool,
        *,
        chat_type: str = "",
    ) -> Optional[str]:
        """Return canonical om_ thread_id for forum topic posts; leave plain groups unchanged.

        Must only be called after mention gating and inbound authorization pass.
        In a topic (forum) group, the root post has no root_id while replies carry
        root_id = root post's om_ message ID. Keying topic sessions by thread_id = message_id
        (om_...) unifies root posts and replies into the same om_ session key, which also
        works directly with /reply anchors, Cron delivery and approval replies (zero message lookups).

        Plain non-forum group quote-replies also carry root_id (om_...) with an empty native
        thread_id; those must remain thread_id=None and must never be promoted to threads.
        """
        if not (is_group and chat_id and message_id):
            return thread_id
        if thread_id and str(thread_id).strip().startswith("om_"):
            return str(thread_id).strip()
        root_om = str(root_id or "").strip()

        is_forum: Optional[bool] = True if str(chat_type or "").strip().lower() == "forum" else None
        if is_forum is None:
            with self._cache_lock:
                is_forum = self._forum_chat_cache.get(chat_id)
        if is_forum is None:
            if self.transport is None:
                return thread_id
            try:
                info = await asyncio.wait_for(self._fetch_chat_info_strict(chat_id), timeout=4.0)
            except Exception:
                info = None
            if not isinstance(info, dict):
                # Transient lookup failure: leave uncached so a later turn can retry.
                return thread_id
            is_forum = str(info.get("type") or "").strip().lower() == "forum"
            with self._cache_lock:
                if len(self._forum_chat_cache) >= 512 and chat_id not in self._forum_chat_cache:
                    self._forum_chat_cache.pop(next(iter(self._forum_chat_cache)))
                self._forum_chat_cache[chat_id] = is_forum
        if is_forum:
            return root_om if root_om.startswith("om_") else message_id
        return thread_id

    def remember_message_thread(self, message_id: Optional[str], thread_id: Optional[str]) -> None:
        if not message_id or not thread_id:
            return
        mid = message_id.strip()
        tid = thread_id.strip()
        if not mid or not tid:
            return
        with self._cache_lock:
            self._message_threads[mid] = tid
            self._message_threads.move_to_end(mid)
            while len(self._message_threads) > self._max_thread_cache:
                self._message_threads.popitem(last=False)

    def _known_thread_anchors(self, thread_id: Optional[str], exclude: Any = ()) -> list[str]:
        """Real ``om_`` messages known to sit inside ``thread_id``: the root first, then newest."""
        tid = str(thread_id or "").strip()
        if not tid:
            return []
        out: list[str] = [tid] if _is_valid_message_id(tid) else []
        with self._cache_lock:
            out.extend(mid for mid, t_id in reversed(self._message_threads.items()) if t_id == tid)
        skip = {str(x).strip() for x in exclude if x}
        return [m for m in dict.fromkeys(out) if _is_valid_message_id(m) and m not in skip]

    @staticmethod
    def _logical_send_key(*parts: Any) -> str:
        return hashlib.sha256("\x1f".join(str(p or "") for p in parts).encode("utf-8")).hexdigest()

    def _logical_send_uuid(self, *parts: Any) -> str:
        """Feishu request ``uuid`` reused for retries of an ambiguously failed message."""
        key = self._logical_send_key(*parts)
        now = time.monotonic()
        with self._cache_lock:
            cache = self.__dict__.setdefault("_send_uuid_cache", OrderedDict())
            hit = cache.get(key)
            if hit is not None and now - hit[1] <= _SEND_UUID_REUSE_WINDOW_S:
                return hit[0]
            value = str(uuid.uuid4())
            cache[key] = (value, now)
            cache.move_to_end(key)
            while len(cache) > _SEND_UUID_CACHE_MAX:
                cache.popitem(last=False)
            return value

    def _evict_logical_send_uuid(self, *parts: Any) -> None:
        """Drop a cached ``uuid`` so a future identical message is not deduplicated by Feishu."""
        key = self._logical_send_key(*parts)
        with self._cache_lock:
            cache = self.__dict__.get("_send_uuid_cache")
            if cache:
                cache.pop(key, None)

    def lookup_thread_for_reply(self, reply_to: Optional[str], explicit_thread_id: Optional[str] = None) -> Optional[str]:
        if explicit_thread_id:
            return explicit_thread_id
        if not reply_to:
            return None
        with self._cache_lock:
            return self._message_threads.get(reply_to.strip())

    def remember_message_sender(self, message_id: Optional[str], sender_open_id: Optional[str]) -> None:
        mid = str(message_id or "").strip()
        sid = str(sender_open_id or "").strip()
        if not mid or not sid:
            return
        with self._cache_lock:
            self._message_senders[mid] = sid
            self._message_senders.move_to_end(mid)
            while len(self._message_senders) > self._max_sender_cache:
                self._message_senders.popitem(last=False)

    def lookup_sender_for_message(self, message_id: Optional[str]) -> Optional[str]:
        if not message_id:
            return None
        with self._cache_lock:
            return self._message_senders.get(message_id.strip())

    def _ensure_name_caches(self) -> None:
        """Lazily create name caches and their lock (resilient to subclasses that skip ``super().__init__``)."""
        if not hasattr(self, "_cache_lock"):
            self._cache_lock = threading.RLock()
        if not hasattr(self, "_user_names"):
            self._user_names = OrderedDict()
        if not hasattr(self, "_chat_member_ids"):
            self._chat_member_ids = OrderedDict()
        if not hasattr(self, "_chat_members_fetched"):
            self._chat_members_fetched = OrderedDict()
        if not hasattr(self, "_chat_members_failed"):
            self._chat_members_failed = OrderedDict()
        if not hasattr(self, "_chat_members_inflight"):
            self._chat_members_inflight = {}
        if not hasattr(self, "_max_user_name_cache"):
            self._max_user_name_cache = 2048
        if not hasattr(self, "_max_chat_members_per_chat"):
            self._max_chat_members_per_chat = 512
        if not hasattr(self, "_max_chat_type_cache"):
            self._max_chat_type_cache = 2048

    @staticmethod
    def _sanitize_display_name(name: Any) -> str:
        """Normalize and strip control/format chars (incl. zero-width & bidi) and angle brackets."""
        import unicodedata

        raw = unicodedata.normalize("NFKC", str(name or ""))
        cleaned = "".join(
            ch for ch in raw
            if unicodedata.category(ch) not in {"Cc", "Cf"} and ch not in "<>"
        ).strip()
        return cleaned[:64]

    def _is_dm_chat_for_mentions(self, chat_id: str) -> bool:
        """True when ``chat_id`` is definitely a 1:1 DM (``ou_`` target or cached DM chat_type)."""
        cid = str(chat_id or "").strip()
        if not cid:
            return True
        if cid.startswith("ou_"):
            return True
        chat_types = getattr(self, "_chat_types", None)
        if chat_types:
            with self._cache_lock:
                if chat_types.get(cid) == "dm":
                    return True
        return False

    def _record_chat_member(self, chat_id: Optional[str], open_id: Optional[str]) -> None:
        """Track ``open_id`` as a known member of group ``chat_id`` (bounded LRU of chats)."""
        cid = str(chat_id or "").strip()
        oid = str(open_id or "").strip()
        if not cid.startswith("oc_") or not _OU_ID_FULL_RE.fullmatch(oid):
            return
        if self._bot_open_id and oid == self._bot_open_id:
            return
        self._ensure_name_caches()
        if self._is_dm_chat_for_mentions(cid):
            return
        cap = self._max_chat_members_per_chat
        with self._cache_lock:
            members = self._chat_member_ids.get(cid)
            if members is None:
                members = set()
                self._chat_member_ids[cid] = members
            self._chat_member_ids.move_to_end(cid)
            if oid in members or len(members) < cap:
                members.add(oid)
            while len(self._chat_member_ids) > self._max_user_name_cache:
                self._chat_member_ids.popitem(last=False)

    def remember_user_name(
        self, open_id: Optional[str], name: Optional[str], *, chat_id: Optional[str] = None
    ) -> None:
        """Cache an ``open_id -> display name`` pair (e.g. harvested free from message mentions)."""
        oid = str(open_id or "").strip()
        nm = self._sanitize_display_name(name)
        if not _OU_ID_FULL_RE.fullmatch(oid) or not nm:
            return
        if self._bot_open_id and oid == self._bot_open_id:
            return
        self._ensure_name_caches()
        with self._cache_lock:
            self._user_names[oid] = (nm, time.monotonic())
            self._user_names.move_to_end(oid)
            while len(self._user_names) > self._max_user_name_cache:
                self._user_names.popitem(last=False)
        if chat_id:
            self._record_chat_member(chat_id, oid)

    def mention_snapshot(self, chat_id: Optional[str] = None) -> Callable[[str], Optional[str]]:
        """Build an O(1) ``name -> open_id`` lookup snapshot for one render/flush pass.

        Avoids re-reading ``behavior_settings`` and scanning the 2048-entry LRU under lock for
        every ``@`` candidate during markdown rendering. Ambiguous names (two members with the
        same sanitized name) map to ``None``; ambiguity is evaluated per scope, so same-named
        members in different chats still resolve inside their own chat.

        Scope rules:
        - ``chat_id`` given (group/forum): only open_ids known to belong to that chat (via roster
          fetch, authorized inbound messages, or harvested mentions there) are eligible; static
          ``user_names`` config entries override cache entries for members of that chat only.
        - ``chat_id`` empty/omitted, a DM/p2p chat (``ou_`` target or cached ``dm`` chat_type), or
          a chat with no known members: returns an empty lookup (no global fallback) when
          ``chat_id`` is passed. Passing ``chat_id=None`` explicitly keeps the legacy
          process-wide snapshot for internal helpers such as :meth:`open_id_for_name`.
        """
        scoped = chat_id is not None
        cid = str(chat_id or "").strip()
        if scoped and (not cid or self._is_dm_chat_for_mentions(cid)):
            return lambda _name: None

        settings = self.behavior_settings
        bot_oid = self._bot_open_id or ""
        table: dict[str, Optional[str]] = {}
        ambiguous: set[str] = set()
        allowed_oids: Optional[set[str]] = None
        ttl = self._name_ttl()
        now = time.monotonic()
        self._ensure_name_caches()
        if scoped:
            with self._cache_lock:
                members = self._chat_member_ids.get(cid)
                if members:
                    self._chat_member_ids.move_to_end(cid)
                    allowed_oids = set(members)
            if not allowed_oids:
                return lambda _name: None

        def _add(oid: str, raw_name: Any) -> None:
            oid_s = str(oid or "").strip()
            if not _OU_ID_FULL_RE.fullmatch(oid_s) or (bot_oid and oid_s == bot_oid):
                return
            if allowed_oids is not None and oid_s not in allowed_oids:
                return
            nm = self._sanitize_display_name(raw_name)
            if not nm or nm in ambiguous:
                return
            if nm in table and table[nm] != oid_s:
                table[nm] = None
                ambiguous.add(nm)
            else:
                table[nm] = oid_s

        with self._cache_lock:
            for oid, (nm, ts) in self._user_names.items():
                if (now - ts) <= ttl:
                    _add(oid, nm)
        # Static config overrides cache entries (within scope when chat-scoped).
        for oid, nm in (getattr(settings, "user_names", None) or {}).items():
            oid_s = str(oid)
            if allowed_oids is not None and oid_s not in allowed_oids:
                continue
            nm_s = self._sanitize_display_name(nm)
            if nm_s:
                ambiguous.discard(nm_s)
                if _OU_ID_FULL_RE.fullmatch(oid_s) and oid_s != bot_oid:
                    table[nm_s] = oid_s

        def _lookup(name: str) -> Optional[str]:
            return table.get(self._sanitize_display_name(name))

        return _lookup

    def open_id_for_name(self, name: Optional[str], *, chat_id: Optional[str] = None) -> Optional[str]:
        """Reverse lookup ``display name -> open_id`` (static map first, then cache; unique only)."""
        return self.mention_snapshot(chat_id)(str(name or ""))

    def _harvest_mention_names(self, mentions: Any, *, chat_id: Optional[str] = None) -> None:
        """Learn ``open_id -> name`` pairs carried for free inside an inbound event's mentions."""
        if not getattr(self.behavior_settings, "resolve_user_names", True):
            return
        for m in mentions or ():
            mid = getattr(m, "id", None)
            oid = getattr(mid, "open_id", None) if mid is not None else None
            if not oid and isinstance(m, dict):
                oid = (m.get("id") or {}).get("open_id") if isinstance(m.get("id"), dict) else None
            nm = getattr(m, "name", None) if not isinstance(m, dict) else m.get("name")
            self.remember_user_name(oid, nm, chat_id=chat_id)

    def _name_ttl(self) -> float:
        return float(getattr(self.behavior_settings, "user_names_ttl_seconds", 3600) or 3600)

    def _cached_user_name(self, open_id: str) -> Optional[str]:
        static_map = getattr(self.behavior_settings, "user_names", None) or {}
        if open_id in static_map:
            cleaned = self._sanitize_display_name(static_map[open_id])
            if cleaned:
                return cleaned
        ttl = self._name_ttl()
        now = time.monotonic()
        self._ensure_name_caches()
        with self._cache_lock:
            hit = self._user_names.get(open_id)
            if hit is not None:
                nm, ts = hit
                if now - ts <= ttl:
                    self._user_names.move_to_end(open_id)
                    return nm
                self._user_names.pop(open_id, None)
        return None

    def _roster_state(self, chat_id: str) -> tuple[bool, bool]:
        """Return ``(fresh_ok, in_failure_cooldown)`` for a chat's member roster."""
        now = time.monotonic()
        self._ensure_name_caches()
        with self._cache_lock:
            expires_at = self._chat_members_fetched.get(chat_id)
            fail = self._chat_members_failed.get(chat_id)
            if fail is not None and (now - fail[0]) > 3600.0:
                self._chat_members_failed.pop(chat_id, None)
                fail = None
        fresh = expires_at is not None and now <= expires_at
        cooling = fail is not None and (now - fail[0]) <= fail[1]
        return fresh, cooling

    def _mark_roster_ok(self, chat_id: str, *, truncated: bool = False) -> None:
        self._ensure_name_caches()
        base_ttl = self._name_ttl()
        ttl = min(300.0, base_ttl) if truncated else base_ttl
        with self._cache_lock:
            self._chat_members_fetched[chat_id] = time.monotonic() + ttl
            self._chat_members_fetched.move_to_end(chat_id)
            self._chat_members_failed.pop(chat_id, None)
            while len(self._chat_members_fetched) > self._max_user_name_cache:
                self._chat_members_fetched.popitem(last=False)

    def _mark_roster_failed(self, chat_id: str, *, cooldown: float) -> None:
        self._ensure_name_caches()
        with self._cache_lock:
            self._chat_members_failed[chat_id] = (time.monotonic(), cooldown)
            self._chat_members_failed.move_to_end(chat_id)
            while len(self._chat_members_failed) > self._max_user_name_cache:
                self._chat_members_failed.popitem(last=False)

    async def _fetch_roster_once(self, chat_id: str) -> None:
        """Single-flight roster fetch: concurrent callers in the same chat share one request."""
        self._ensure_name_caches()
        task = self._chat_members_inflight.get(chat_id)
        if task is None:
            task = asyncio.ensure_future(self._fetch_roster(chat_id))
            self._chat_members_inflight[chat_id] = task

            def _clear_inflight(_t: Any, c: str = chat_id) -> None:
                # Guard against clearing a newer task registered after reconnect/clear.
                if self._chat_members_inflight.get(c) is _t:
                    self._chat_members_inflight.pop(c, None)

            task.add_done_callback(_clear_inflight)
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=3.0)
        except Exception as exc:  # noqa: BLE001 - name lookup must never break inbound
            logger.debug("[feishu_card2] roster await(%s) failed: %s", chat_id, exc)

    async def _fetch_roster(self, chat_id: str) -> None:
        transport = self.transport
        try:
            res = await asyncio.wait_for(transport.get_chat_members(chat_id), timeout=6.0)
            if res is None or not getattr(res, "ok", False):
                code = getattr(res, "code", None)
                msg = getattr(res, "msg", "")
                # Permission errors (missing scope 99991672 / no access 99991679) cool down longer;
                # 99991663 is an expired/invalid tenant token (transient) and uses the short cooldown.
                cooldown = 1800.0 if code in (99991672, 99991679) else 120.0
                logger.warning(
                    "[feishu_card2] get_chat_members(%s) failed code=%s msg=%s (cooldown=%ss)",
                    chat_id, code, msg, int(cooldown),
                )
                self._mark_roster_failed(chat_id, cooldown=cooldown)
                return
            data = res.data if isinstance(res.data, dict) else {}
            for item in (data.get("items") or []):
                if isinstance(item, dict):
                    self.remember_user_name(item.get("member_id"), item.get("name"), chat_id=chat_id)
            self._mark_roster_ok(chat_id, truncated=bool(data.get("truncated")))
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.warning("[feishu_card2] get_chat_members(%s) error: %s", chat_id, exc)
            self._mark_roster_failed(chat_id, cooldown=120.0)

    async def _resolve_sender_name(
        self, chat_id: str, open_id: Optional[str], *, is_group: bool = True
    ) -> Optional[str]:
        """Best-effort display name for an *already authorized* sender; never raises.

        Order: static ``user_names`` config -> LRU cache (incl. names harvested free from
        mentions) -> one single-flight cached chat-roster fetch per group per TTL (groups only;
        DMs skip the roster call and return ``None`` when unknown so core keeps ``**User ID:**``).
        Unknown group senders (bots/agents, which Feishu's roster omits) get an explicit
        ``unknown:<id6>`` label so shared sessions never leave the model guessing who spoke.
        Contact API is intentionally NOT used (rejects bot open_ids with 41050).
        """
        oid = str(open_id or "").strip()
        if not _OU_ID_FULL_RE.fullmatch(oid) or not getattr(self.behavior_settings, "resolve_user_names", True):
            return None
        fallback: Optional[str] = f"unknown:{oid[-6:]}" if is_group else None
        try:
            cached = self._cached_user_name(oid)
            if cached:
                return cached
            cid = str(chat_id or "").strip()
            transport = self.transport
            if (
                is_group
                and cid.startswith("oc_")
                and transport is not None
                and inspect.iscoroutinefunction(getattr(transport, "get_chat_members", None))
            ):
                fresh, cooling = self._roster_state(cid)
                if not fresh and not cooling:
                    await self._fetch_roster_once(cid)
                    cached = self._cached_user_name(oid)
                    if cached:
                        return cached
        except Exception as exc:  # noqa: BLE001 - fail-open, never drop the inbound message
            logger.debug("[feishu_card2] _resolve_sender_name(%s) degraded: %s", oid, exc)
        return fallback

    def remember_chat_type(self, chat_id: Optional[str], chat_type: Optional[str]) -> None:
        cid = str(chat_id or "").strip()
        raw = str(chat_type or "").strip().lower()
        if not cid or not raw:
            return
        if raw in {"dm", "p2p"}:
            normalized = "dm"
        elif any(tok in raw for tok in ("topic", "thread", "forum")):
            normalized = "forum"
        elif raw == "group":
            normalized = "group"
        else:
            return
        with self._cache_lock:
            self._chat_types[cid] = normalized
            self._chat_types.move_to_end(cid)
            while len(self._chat_types) > self._max_chat_type_cache:
                self._chat_types.popitem(last=False)

    def lookup_chat_type(self, chat_id: Optional[str], default: str = "group") -> str:
        cid = str(chat_id or "").strip()
        if cid.startswith("ou_"):
            return "dm"
        if cid:
            with self._cache_lock:
                val = self._chat_types.get(cid)
                if val is not None:
                    self._chat_types.move_to_end(cid)
                    return val
        return default

    def has_cached_chat_type(self, chat_id: Optional[str]) -> bool:
        cid = str(chat_id or "").strip()
        if not cid:
            return False
        with self._cache_lock:
            return cid in self._chat_types

    async def connect(self, *, is_reconnect: bool = False, **kwargs: Any) -> bool:
        self._creds = resolve_credentials(self.config)
        if not self._creds.is_configured:
            logger.error("[feishu_card2] Missing FEISHU_CARD2_APP_ID or FEISHU_CARD2_APP_SECRET")
            return False

        if not self._acquire_platform_lock("feishu_card2", self._creds.app_id, "Feishu Card 2.0 bot"):
            logger.error("[feishu_card2] Another active profile already holds lock for app_id=%s", self._creds.app_id)
            return False
        self._lock_acquired = True

        try:
            self._main_loop = asyncio.get_running_loop()
            if self._transport_override is not None:
                self.transport = self._transport_override
            else:
                prev_transport = self.transport
                if prev_transport is not None:
                    try:
                        await asyncio.to_thread(prev_transport.stop_ws)
                    except Exception as exc:
                        logger.debug("[feishu_card2] Error stopping previous WS transport: %s", exc)
                    prev_aclose = getattr(prev_transport, "aclose", None)
                    if callable(prev_aclose):
                        try:
                            await prev_aclose()
                        except Exception as exc:
                            logger.debug("[feishu_card2] Error closing previous HTTP transport: %s", exc)
                self.transport = FeishuTransport(
                    self._creds.app_id,
                    self._creds.app_secret,
                    self._creds.domain,
                    language_getter=lambda: self.behavior_settings.language,
                )
            self.transport.ensure_client()
            bot_info = await self.transport.probe_bot_info_raw()
            if bot_info:
                self._bot_open_id = bot_info.get("open_id", "")
                self._bot_name = bot_info.get("app_name", "")
            if not self._bot_open_id:
                # Retry lazily on the next group inbound instead of dropping every @mention.
                self._bot_probe_next_at = 0.0
                self._bot_probe_backoff = 0.0
                logger.warning(
                    "[feishu_card2] Bot identity probe returned no open_id; will re-probe on group inbound"
                )
            self._ws_down = False
            try:
                self.transport.start_ws(
                    self._main_loop,
                    self._on_ws_message,
                    self._on_card_action,
                    on_ws_exit=self._on_ws_unexpected_exit,
                    on_connection_change=self._on_ws_connection_change,
                )
            except TypeError:
                try:
                    self.transport.start_ws(
                        self._main_loop,
                        self._on_ws_message,
                        self._on_card_action,
                        on_ws_exit=self._on_ws_unexpected_exit,
                    )
                except TypeError:
                    self.transport.start_ws(
                        self._main_loop,
                        self._on_ws_message,
                        self._on_card_action,
                    )
            wire_handlers = getattr(self, "_wire_plugin_handlers", None)
            if callable(wire_handlers):
                try:
                    wire_handlers()
                except Exception as wire_exc:
                    logger.debug("[feishu_card2] _wire_plugin_handlers skipped: %s", wire_exc)
            # Use the base helper so the runtime status (keyed by
            # ``<profile>:feishu_card2`` under multiplexing) is published too.
            self._mark_connected()
            logger.info(
                "[feishu_card2] Connected (domain=%s, bot_open_id=%s)",
                self._creds.domain,
                self._bot_open_id or "unknown",
            )
            return True
        except asyncio.CancelledError:
            # Runner connect timeout cancels us: release the HTTP client and platform lock first.
            try:
                await asyncio.shield(self.disconnect())
            except BaseException as exc:
                logger.debug("[feishu_card2] Cleanup after cancelled connect failed: %s", exc)
            raise
        except Exception as exc:
            logger.error("[feishu_card2] Failed to connect: %s", exc, exc_info=True)
            await self.disconnect()
            return False

    async def _ensure_bot_identity(self) -> None:
        """Re-probe the bot open_id after a failed connect-time probe (rate-limited, never raises)."""
        if self._bot_open_id or self.transport is None:
            return
        now = time.monotonic()
        if now < getattr(self, "_bot_probe_next_at", 0.0):
            return
        backoff = min(max(getattr(self, "_bot_probe_backoff", 0.0) * 2, 30.0), 600.0)
        self._bot_probe_backoff = backoff
        self._bot_probe_next_at = now + backoff
        try:
            bot_info = await asyncio.wait_for(self.transport.probe_bot_info_raw(), timeout=5.0)
        except Exception as exc:
            logger.debug("[feishu_card2] Bot identity re-probe failed: %s", exc)
            return
        if bot_info and bot_info.get("open_id"):
            self._bot_open_id = str(bot_info.get("open_id") or "")
            self._bot_name = str(bot_info.get("app_name") or "")
            self._bot_probe_backoff = 0.0
            logger.info("[feishu_card2] Bot identity resolved on re-probe: %s", self._bot_open_id)

    DEGRADED_STATUS_CODE = "feishu_ws_reconnecting"
    DEGRADED_STATUS_MESSAGE = "Feishu long connection is down; messages are not received until it reconnects"

    @property
    def send_path_degraded(self) -> bool:
        """True while the long connection is down; the host then publishes ``retrying``, not ``connected``."""
        return getattr(self, "_ws_down", False)

    def _on_ws_connection_change(self, connected: bool) -> None:
        self._ws_down = not connected
        if not self._running:
            return
        if connected:
            mark_connected = getattr(self, "_mark_connected", None)
            if callable(mark_connected):
                mark_connected()
        else:
            logger.warning("[feishu_card2] WebSocket connection lost; reconnecting")
            mark_degraded = getattr(self, "_mark_degraded", None)
            if callable(mark_degraded):
                mark_degraded()

    async def _on_ws_unexpected_exit(self, exc: Optional[BaseException] = None) -> None:
        """Report unexpected WebSocket thread termination so GatewayRunner can reconnect."""
        if not self._running:
            return
        reason = f"Feishu WebSocket stopped unexpectedly: {exc}" if exc else "Feishu WebSocket stopped unexpectedly"
        logger.warning("[feishu_card2] %s", reason)
        set_fatal = getattr(self, "_set_fatal_error", None)
        notify_fatal = getattr(self, "_notify_fatal_error", None)
        if callable(set_fatal):
            set_fatal("feishu_ws_exit", reason, retryable=True)
            if callable(notify_fatal):
                try:
                    await notify_fatal()
                except Exception as notify_exc:
                    logger.debug("[feishu_card2] _notify_fatal_error failed: %s", notify_exc)
        else:
            self._mark_disconnected()

    async def disconnect(self) -> None:
        for _t in list(getattr(self, "_chat_members_inflight", {}).values()):
            try:
                _t.cancel()
            except Exception:  # noqa: BLE001
                pass
        if hasattr(self, "_chat_members_inflight"):
            self._chat_members_inflight.clear()
        self._mark_disconnected()
        close_all = getattr(self._stream_manager, "close_all", None)
        if callable(close_all):
            try:
                await close_all()
            except Exception as exc:
                logger.debug("[feishu_card2] Error closing active stream sessions: %s", exc)
        self._pending_processing_reactions.clear()
        self._inflight_processing_reactions.clear()
        self._completed_inflight_reactions.clear()
        transport = self.transport
        self.transport = None
        if transport is not None:
            try:
                await asyncio.to_thread(transport.stop_ws)
            except Exception as exc:
                logger.debug("[feishu_card2] Error stopping WS transport: %s", exc)
            aclose_fn = getattr(transport, "aclose", None)
            if callable(aclose_fn):
                try:
                    await aclose_fn()
                except Exception as exc:
                    logger.debug("[feishu_card2] Error closing HTTP transport: %s", exc)
        if self._lock_acquired:
            try:
                self._release_platform_lock()
            finally:
                self._lock_acquired = False

    def supports_native_streaming(
        self,
        chat_type: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None,
    ) -> bool:
        return bool(self.behavior_settings.streaming_enabled and self.transport is not None)

    def format_tool_event(
        self,
        event: Any,
        *,
        mode: str = "all",
        preview_max_len: int = 40,
    ) -> Optional[str]:
        # When streaming + tool timeline are enabled, tools render inside thinking_panel
        # rather than polluting md_body with inline plain-text markers.
        settings = self.behavior_settings
        if settings.streaming_enabled and settings.show_tool_timeline:
            return None
        return super().format_tool_event(event, mode=mode, preview_max_len=preview_max_len)

    async def send_stream_frame(
        self,
        text: str,
        *,
        finalize: bool = False,
        chat_id: Optional[str] = None,
        reply_to: Optional[str] = None,
        turn_id: Optional[str] = None,
        **kwargs: Any,
    ) -> bool:
        meta = kwargs.get("metadata") if isinstance(kwargs.get("metadata"), dict) else {}
        raw_thread_id = kwargs.get("thread_id") or meta.get("thread_id")
        explicit_thread_id = str(raw_thread_id).strip() if raw_thread_id else None
        if reply_to and explicit_thread_id:
            self.remember_message_thread(reply_to, explicit_thread_id)
        handle_kwargs: dict[str, Any] = {
            "finalize": finalize,
            "chat_id": chat_id,
            "reply_to": reply_to,
            "turn_id": turn_id,
        }
        if explicit_thread_id:
            try:
                return await self._stream_manager.handle_stream_frame(
                    text,
                    thread_id=explicit_thread_id,
                    **handle_kwargs,
                )
            except TypeError:
                pass
        return await self._stream_manager.handle_stream_frame(
            text,
            **handle_kwargs,
        )

    async def interrupt_session_activity(
        self,
        session_key: str,
        chat_id: str,
        metadata: Any = None,
    ) -> None:
        thread_id = metadata.get("thread_id") if isinstance(metadata, dict) else None
        try:
            # Base sets the session's interrupt guard (has_pending_interrupt) and stops typing.
            await super().interrupt_session_activity(session_key, chat_id, metadata=metadata)
        except Exception as exc:
            logger.debug("[feishu_card2] Base interrupt_session_activity failed: %s", exc)
        try:
            reason = t("stream_interrupted", self.behavior_settings.language)
            try:
                await self._stream_manager.interrupt_for_chat(
                    chat_id,
                    thread_id=thread_id,
                    reason=reason,
                    session_key=session_key,
                )
            except TypeError as exc:
                if "session_key" not in str(exc):
                    raise
                # Older CardStreamManager without session_key narrowing (pre-PR #19).
                await self._stream_manager.interrupt_for_chat(
                    chat_id,
                    thread_id=thread_id,
                    reason=reason,
                )
        except Exception as exc:
            logger.debug("[feishu_card2] Stream interrupt for chat %s failed: %s", chat_id, exc)

    async def send(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None,
    ) -> SendResult:
        """Send standalone Card JSON 2.0 (with budget split & plain-text fallback)."""
        if not chat_id:
            return SendResult(success=False, error="chat_id is required")
        if self.transport is None:
            return SendResult(success=False, error="Feishu transport is not connected")

        meta = metadata or {}
        thread_id = self.lookup_thread_for_reply(reply_to, meta.get("thread_id"))
        original_content = str(content or "")

        # Core's delivery ledger re-sends a failed final whole, behind a "Recovered reply" marker.
        unfinished = self._take_redelivered_partial(chat_id, original_content, thread_id)
        if unfinished is not None:
            return await self._deliver_parts(unfinished)

        # Hermes runtime footer: gateway.core wraps non-streamed final replies as a
        # ``FooteredReply`` (a ``str`` subclass carrying ``.runtime_footer``). Duck-typed on
        # purpose — never import ``gateway.runtime_footer`` at module import time.
        footer = ""
        if isinstance(content, str):
            footer = str(getattr(content, "runtime_footer", "") or "")
        if footer:
            text = str(content)
            tail = "\n\n" + footer
            if text.endswith(tail):
                content = text[: -len(tail)]

        # Streamed replies: the gateway delivers the footer AFTER the stream as a
        # footer-only send flagged via metadata. Current Hermes versions do not set the
        # flag yet — without it the footer keeps flowing through the normal text paths.
        if meta.get("_runtime_footer"):
            footer_text = (footer or str(content or "")).strip()
            if not footer_text:
                return SendResult(success=True, message_id="")
            if await self._stream_manager.set_footer_note(chat_id, footer_text, thread_id=thread_id):
                return SendResult(success=True, message_id="")
            card = build_static_card(
                " ",
                footer_note=footer_text,
                summary=footer_text[:60],
                prepare_markdown=False,
                width_mode=getattr(self.behavior_settings, "card_width_mode", "fill"),
            )
            part = _OutboundPart(json.dumps(card, ensure_ascii=False), footer_text)
            return await self._deliver_parts(
                _SplitDelivery(chat_id, original_content, [part], reply_to, thread_id)
            )

        # Pre-flag Hermes cores send the runtime footer as a plain trailing message.
        # Capture it into the card that was just finalized for this chat instead of
        # letting it become its own card; on any miss, fall through to a normal send.
        if (
            self.behavior_settings.footer_capture_unflagged
            and not meta.get("_interim_send")
            and not meta.get("_skip_footer_capture")
            and not meta.get("title")
            and not meta.get("template")
            and not isinstance(meta.get("card_json"), str)
            and _looks_like_runtime_footer(content)
        ):
            captured_id = await self._stream_manager.capture_unflagged_footer(
                chat_id,
                str(content).strip(),
                thread_id=thread_id,
            )
            if captured_id is not None:
                return SendResult(success=True, message_id=captured_id)

        explicit_card = meta.get("card_json")
        if (
            meta.get("_interim_send")
            and not isinstance(explicit_card, str)
            and _is_working_heartbeat_text(content or "")
        ):
            virtual_id = await self._stream_manager.update_status_notice(
                chat_id,
                (content or "").strip(),
                thread_id=thread_id,
            )
            if virtual_id:
                return SendResult(success=True, message_id=virtual_id)
        folded_ack = None if meta.get("_interim_send") else _busy_ack_notice_text(content or "")
        if (
            not isinstance(explicit_card, str)
            and not meta.get("title")
            and not meta.get("template")
            and not meta.get("notify")
            and not footer
            and folded_ack is not None
        ):
            virtual_id = await self._stream_manager.fold_busy_ack_notice(
                chat_id,
                folded_ack,
                thread_id=thread_id,
            )
            if virtual_id:
                return SendResult(success=True, message_id=virtual_id)
        if (
            not isinstance(explicit_card, str)
            # Command replies ("⛔ /stop is admin-only…") are notify sends the user must see.
            and not meta.get("notify")
            and self._stream_manager.has_active_session(chat_id, thread_id=thread_id)
            and _is_progress_overlay_block(
                content or "",
                allow_bare_code_blocks=self._stream_manager.has_active_terminal_session(
                    chat_id,
                    thread_id=thread_id,
                ),
            )
        ):
            return SendResult(
                success=True,
                message_id=f"{VIRTUAL_PROGRESS_MSG_PREFIX}{chat_id}|{thread_id or ''}",
            )
        if (
            meta.get("_interim_send")
            and not meta.get("expect_edits")
            and not meta.get("is_approval_prompt")
            and not meta.get("non_conversational")
            and not meta.get("_skip_adopt")
            and not isinstance(explicit_card, str)
            and not meta.get("notify")
            and not meta.get("title")
            and not meta.get("template")
            and (content or "").strip()
        ):
            interim_id = await self._stream_manager.append_interim_body(
                chat_id,
                content or "",
                thread_id=thread_id,
            )
            if interim_id:
                return SendResult(success=True, message_id=interim_id)
        if (
            not isinstance(explicit_card, str)
            and not meta.get("_interim_send")
            and not meta.get("_skip_adopt")
            and not meta.get("title")
            and not meta.get("template")
            and (content or "").strip()
        ):
            adopted_id = await self._stream_manager.adopt_final_send(
                chat_id,
                content,
                thread_id=thread_id,
                footer_note=footer or None,
                reply_to=reply_to,
            )
            if adopted_id:
                return SendResult(
                    success=True,
                    message_id="" if adopted_id == "__adopted__" else adopted_id,
                )
        if isinstance(explicit_card, str):
            part = _OutboundPart(explicit_card, content or "", degradable=not meta.get("_card_required"))
            return await self._deliver_parts(
                _SplitDelivery(chat_id, original_content, [part], reply_to, thread_id)
            )

        if not reply_to and not meta.get("_interim_send") and not meta.get("_skip_subagent_anchor"):
            anchored = get_turn_registry().pop_subagent_reply_anchor(chat_id, thread_id)
            if anchored:
                reply_to = anchored
                if not thread_id:
                    thread_id = self.lookup_thread_for_reply(reply_to, meta.get("thread_id"))

        lang = self.behavior_settings.language
        template = str(meta.get("template") or "blue")

        def _static_card_factory(chunk_md: str) -> dict[str, Any]:
            # Worst-case probe (continuation title + footer) so every chunk fits once embedded.
            probe_title = t("static_cont_title", lang, idx=99, total=99)
            return build_static_card(
                chunk_md,
                title=probe_title if not meta.get("title") else f"{meta.get('title')} {probe_title}",
                template=template,
                footer_note=footer or None,
                summary=chunk_md[:60],
                prepare_markdown=False,
                width_mode=getattr(self.behavior_settings, "card_width_mode", "fill"),
            )

        # The card JSON rides as a string inside the request body, so quotes/backslashes are
        # escaped twice; measure that real envelope, not the bare card dict.
        chunks = split_markdown_for_cards(
            content or "",
            card_factory=_static_card_factory,
            size_fn=measure_cardkit_create_bytes,
            render_fn=lambda s: prepare_card_markdown(s, escape_tags=True),
        )
        parts: list[_OutboundPart] = []
        for idx, chunk in enumerate(chunks):
            title = (
                t("static_cont_title", lang, idx=idx + 1, total=len(chunks))
                if len(chunks) > 1 and idx > 0
                else meta.get("title")
            )
            card = build_static_card(
                chunk,
                title=title,
                template=str(meta.get("template") or "blue"),
                footer_note=footer if idx == len(chunks) - 1 else None,
                summary=chunk[:60],
                prepare_markdown=False,
                width_mode=getattr(self.behavior_settings, "card_width_mode", "fill"),
            )
            parts.append(_OutboundPart(json.dumps(card, ensure_ascii=False), chunk))
        delivery = _SplitDelivery(chat_id, original_content, parts, reply_to, thread_id)
        delivery.notify = bool(meta.get("notify"))
        return await self._deliver_parts(delivery)

    async def _deliver_parts(
        self, delivery: _SplitDelivery, *, retry_delays: tuple[float, ...] | None = None
    ) -> SendResult:
        """Send the remaining parts in order; a failure after visible output reports ``partial_overflow``."""
        last_raw: Any = None
        delays = list(_PARTIAL_INLINE_RETRY_DELAYS if retry_delays is None else retry_delays)
        while delivery.parts:
            part = delivery.parts[0]
            if part.route is not None:
                reply_to, thread_id, reply_in_thread = part.route
            else:
                thread_id = delivery.thread_id
                if not delivery.sent_ids:
                    reply_to = delivery.reply_to
                elif thread_id and not _is_valid_message_id(thread_id):
                    reply_to = delivery.sent_ids[0]
                else:
                    reply_to = None
                reply_in_thread = bool(thread_id)
            res = await self._send_part(delivery.chat_id, part, reply_to, thread_id, reply_in_thread)
            if not res.success:
                raw = res.raw_response if isinstance(res.raw_response, dict) else {}
                if raw.get("undelivered_parts"):
                    # The simplified re-split of this part got partly through: only its tail remains.
                    delivery.parts[:1] = raw["undelivered_parts"]
                    delivery.sent_ids.extend(x for x in raw.get("delivered_ids", ()) if x)
                throttled = getattr(res, "error_kind", None) in {"rate_limited", "transient"}
                if delivery.sent_ids and delays and throttled and raw.get("certain"):
                    await asyncio.sleep(delays.pop(0))
                    continue
                return self._partial_send_result(delivery, res)
            ids = (*getattr(res, "continuation_message_ids", ()), res.message_id)
            delivery.sent_ids.extend(x for x in ids if x)
            delivery.parts.pop(0)
            last_raw = res.raw_response

        if delivery.notify:
            self._stream_manager.notify_after_final_send(
                delivery.chat_id, thread_id=delivery.thread_id, reply_to=delivery.reply_to
            )
        return _make_send_result(
            success=True,
            message_id=delivery.sent_ids[-1] if delivery.sent_ids else "",
            raw_response=last_raw,
            continuation_message_ids=tuple(delivery.sent_ids[:-1]),
        )

    async def _send_part(
        self,
        chat_id: str,
        part: _OutboundPart,
        reply_to: Optional[str],
        thread_id: Optional[str],
        reply_in_thread: bool,
    ) -> SendResult:
        if part.msg_type == "interactive":
            return await self._send_one_card_or_text(
                chat_id=chat_id,
                card_json=part.content,
                plain_fallback=part.plain,
                reply_to=reply_to,
                reply_in_thread=reply_in_thread,
                thread_id=thread_id,
                allow_degrade=part.degradable,
            )
        try:
            res = await self._dispatch_outbound(
                chat_id=chat_id,
                msg_type=part.msg_type,
                content=part.content,
                reply_to=reply_to,
                reply_in_thread=reply_in_thread,
                thread_id=thread_id,
            )
        except Exception as exc:
            logger.warning("[feishu_card2] Outbound message send error (chat=%s): %s", chat_id, exc)
            return _mark_certainty(_make_send_error_result(exc=exc), exc=exc)
        if not res.ok:
            return _mark_certainty(_make_send_error_result(code=res.code, msg=res.msg), code=res.code, msg=res.msg)
        return SendResult(success=True, message_id=str(res.data.get("message_id") or ""), raw_response=res.data)

    def _partial_send_result(self, delivery: _SplitDelivery, failed: SendResult) -> SendResult:
        raw = failed.raw_response if isinstance(failed.raw_response, dict) else {}
        if not delivery.sent_ids:
            return failed  # nothing is visible yet: re-sending the whole reply is safe
        delivery.certain = bool(raw.get("certain"))
        delivery.expires_at = time.monotonic() + _PARTIAL_DELIVERY_TTL_S
        key = uuid.uuid4().hex
        store = self._partial_store()
        store[key] = delivery
        while len(store) > _PARTIAL_DELIVERY_MAX:
            store.popitem(last=False)
        error_kind = getattr(failed, "error_kind", None)
        return _make_send_result(
            success=False,
            error=failed.error,
            message_id=delivery.sent_ids[-1],
            raw_response={
                "partial_overflow": True,
                "fc2_resume": key,
                "delivered_ids": list(delivery.sent_ids),
                "remainder_code": raw.get("remainder_code"),
            },
            error_kind=error_kind,
            retryable=delivery.certain and error_kind in {"rate_limited", "transient"},
            continuation_message_ids=tuple(delivery.sent_ids[:-1]),
        )

    def _partial_store(self) -> OrderedDict[str, _SplitDelivery]:
        store = getattr(self, "_partial_deliveries", None)
        if store is None:
            store = self._partial_deliveries = OrderedDict()
        now = time.monotonic()
        for key in [k for k, d in store.items() if d.expires_at <= now]:
            del store[key]
        return store

    def _take_redelivered_partial(
        self, chat_id: str, content: str, thread_id: Optional[str]
    ) -> Optional[_SplitDelivery]:
        """The unfinished delivery a ledger redelivery (marker + the same content) is asking for."""
        if not content.startswith(_LEDGER_MARKER_HEAD):
            return None
        store = self._partial_store()
        for key, delivery in list(store.items()):
            if delivery.chat_id != chat_id or not content.endswith("\n\n" + delivery.content):
                continue
            if (thread_id or None) != (delivery.thread_id or None):
                continue
            return store.pop(key)
        return None

    async def _resume_partial_send(
        self, chat_id: str, result: SendResult, *, reply_to: Optional[str], metadata: Any
    ) -> Optional[SendResult]:
        """Core ``_send_with_retry`` hook: send only what a partial ``send()`` could not deliver."""
        raw = result.raw_response if isinstance(result.raw_response, dict) else {}
        store = self._partial_store()
        key = raw.get("fc2_resume")
        delivery = store.get(key) if key else None
        if delivery is None or not delivery.certain:
            return None
        del store[key]
        return await self._deliver_parts(delivery, retry_delays=())  # core owns the backoff here

    async def edit_message(
        self,
        chat_id: str,
        message_id: str,
        content: str,
        *,
        finalize: bool = False,
        metadata: Any = None,
    ) -> SendResult:
        """Edit an existing Feishu interactive card or active stream heartbeat notice."""
        if not message_id:
            return SendResult(success=False, error="message_id is required")
        if message_id.startswith(VIRTUAL_PROGRESS_MSG_PREFIX):
            return SendResult(success=True, message_id=message_id)
        if message_id.startswith(VIRTUAL_INTERIM_MSG_PREFIX):
            # Interim prose lives in the card's md_body and is replaced at finalize; never edit into it.
            return SendResult(success=False, error="Virtual interim body slot is not editable")
        if message_id.startswith(VIRTUAL_STATUS_MSG_PREFIX):
            ok = await self._stream_manager.update_status_notice_by_virtual_id(
                message_id,
                (content or "").strip(),
            )
            if ok:
                return SendResult(success=True, message_id=message_id)
            return SendResult(success=False, error="Active stream session unavailable")
        if self.transport is None:
            return SendResult(success=False, error="Feishu transport is not connected")

        meta = metadata if isinstance(metadata, dict) else {}
        explicit_card = meta.get("card_json")
        if isinstance(explicit_card, str):
            card_json = explicit_card
        else:
            body_text = content or ""
            footer = ""
            if isinstance(content, str):
                footer = str(getattr(content, "runtime_footer", "") or "")
            if footer:
                tail = "\n\n" + footer
                if body_text.endswith(tail):
                    body_text = body_text[: -len(tail)]
            footer_note = footer or (str(meta.get("footer_note") or "").strip() or None)
            card = build_static_card(
                body_text,
                title=meta.get("title"),
                template=str(meta.get("template") or "blue"),
                footer_note=footer_note,
                summary=body_text[:60],
                width_mode=getattr(self.behavior_settings, "card_width_mode", "fill"),
            )
            card_json = json.dumps(card, ensure_ascii=False)
        try:
            res = await self.transport.patch_message(message_id, card_json)
        except Exception as exc:
            logger.warning("[feishu_card2] edit_message(%s) failed: %s", message_id, exc)
            return _make_send_error_result(exc=exc)
        if not res.ok:
            return _make_send_error_result(code=res.code, msg=res.msg)
        return SendResult(success=True, message_id=message_id, raw_response=res.data)

    async def delete_message(self, chat_id: str, message_id: str) -> bool:
        """Delete a sent Feishu message or clear a virtual stream heartbeat notice."""
        if not message_id:
            return False
        if message_id.startswith(VIRTUAL_PROGRESS_MSG_PREFIX):
            return True
        if message_id.startswith(VIRTUAL_INTERIM_MSG_PREFIX):
            # Interim prose lives in the card's md_body; there is no standalone message to delete.
            return False
        if message_id.startswith(VIRTUAL_STATUS_MSG_PREFIX):
            return await self._stream_manager.clear_status_notice_by_virtual_id(message_id)
        if self.transport is None:
            return False
        try:
            res = await self.transport.delete_message(message_id)
            return bool(res.ok)
        except Exception as exc:
            logger.debug("[feishu_card2] delete_message(%s) failed: %s", message_id, exc)
            return False

    # --- Processing status reactions (opt-in; driven by core lifecycle hooks) ---

    def _reactions_enabled(self) -> bool:
        return self.behavior_settings.processing_reactions

    async def _add_reaction(self, chat_id: str, message_id: str, emoji: str) -> str | None:
        """React ``emoji`` on a message; return the ``reaction_id`` needed for later removal."""
        del chat_id  # Feishu REST reactions are addressed by message_id alone; kept for base contract.
        if self.transport is None or not message_id or not emoji:
            return None
        try:
            res = await self.transport.request_json(
                "POST",
                "/open-apis/im/v1/messages/:message_id/reactions",
                paths={"message_id": message_id},
                body={"reaction_type": {"emoji_type": emoji}},
            )
            if res.ok:
                return str(res.data.get("reaction_id") or "") or None
            logger.debug(
                "[feishu_card2] Add reaction %s on %s rejected: code=%s msg=%s",
                emoji,
                message_id,
                res.code,
                res.msg,
            )
        except Exception as exc:  # noqa: BLE001 - lifecycle hooks must never break message flow
            logger.debug("[feishu_card2] Add reaction %s on %s failed: %s", emoji, message_id, exc)
        return None

    async def _remove_reaction(self, chat_id: str, message_id: str, reaction_id: str | None = None) -> bool:
        del chat_id  # Feishu REST reactions are addressed by message_id alone; kept for base contract.
        if self.transport is None or not message_id or not reaction_id:
            return False
        try:
            res = await self.transport.request_json(
                "DELETE",
                "/open-apis/im/v1/messages/:message_id/reactions/:reaction_id",
                paths={"message_id": message_id, "reaction_id": reaction_id},
            )
            if res.ok:
                return True
            logger.debug(
                "[feishu_card2] Remove reaction %s on %s rejected: code=%s msg=%s",
                reaction_id,
                message_id,
                res.code,
                res.msg,
            )
        except Exception as exc:  # noqa: BLE001 - lifecycle hooks must never break message flow
            logger.debug("[feishu_card2] Remove reaction %s on %s failed: %s", reaction_id, message_id, exc)
        return False

    async def on_processing_start(self, event: MessageEvent) -> None:
        message_id = str(getattr(event, "message_id", "") or "").strip()
        if (
            not self._reactions_enabled()
            or not _is_valid_message_id(message_id)
            or message_id in self._pending_processing_reactions
            or message_id in self._inflight_processing_reactions
        ):
            return
        chat_id = getattr(event.source, "chat_id", None)
        if not chat_id:
            return
        self._inflight_processing_reactions.add(message_id)
        self._completed_inflight_reactions.discard(message_id)
        try:
            reaction_id = await self._add_reaction(chat_id, message_id, _REACTION_IN_PROGRESS)
        except BaseException:
            self._completed_inflight_reactions.discard(message_id)
            raise
        finally:
            self._inflight_processing_reactions.discard(message_id)
        if not reaction_id:
            self._completed_inflight_reactions.discard(message_id)
            return
        if message_id in self._completed_inflight_reactions:
            self._completed_inflight_reactions.discard(message_id)
            if not await self._remove_reaction(chat_id, message_id, reaction_id):
                cache = self._pending_processing_reactions
                cache[message_id] = reaction_id
                cache.move_to_end(message_id)
                while len(cache) > _PROCESSING_REACTION_CACHE_MAX:
                    cache.popitem(last=False)
            return
        cache = self._pending_processing_reactions
        cache[message_id] = reaction_id
        cache.move_to_end(message_id)
        while len(cache) > _PROCESSING_REACTION_CACHE_MAX:
            cache.popitem(last=False)

    async def on_processing_complete(self, event: MessageEvent, outcome: ProcessingOutcome) -> None:
        message_id = str(getattr(event, "message_id", "") or "").strip()
        if not _is_valid_message_id(message_id):
            return
        chat_id = getattr(event.source, "chat_id", None)
        if not chat_id:
            return
        if message_id in self._inflight_processing_reactions:
            self._completed_inflight_reactions.add(message_id)
        start_reaction_id = self._pending_processing_reactions.get(message_id)
        if start_reaction_id:
            if await self._remove_reaction(chat_id, message_id, start_reaction_id):
                self._pending_processing_reactions.pop(message_id, None)
        if not self._reactions_enabled():
            return
        is_failure = outcome is ProcessingOutcome.FAILURE or str(getattr(outcome, "value", outcome) or "").lower() == "failure"
        if is_failure:
            await self._add_reaction(chat_id, message_id, _REACTION_FAILURE)

    async def _send_one_card_or_text(
        self,
        *,
        chat_id: str,
        card_json: str,
        plain_fallback: str,
        reply_to: Optional[str],
        reply_in_thread: bool,
        thread_id: Optional[str] = None,
        allow_degrade: bool = True,
    ) -> SendResult:
        effective_reply_to = reply_to
        effective_thread_id = thread_id
        effective_reply_in_thread = reply_in_thread
        simplified_cont_ids: tuple[str, ...] = ()
        try:
            res = await self._dispatch_outbound(
                chat_id=chat_id,
                msg_type="interactive",
                content=card_json,
                reply_to=reply_to,
                reply_in_thread=reply_in_thread,
                thread_id=thread_id,
            )
            if not res.ok:
                err_kind, _retryable = _classify_feishu_send_error(res.code, res.msg)
                first_anchor = (
                    reply_to
                    if _is_valid_message_id(reply_to)
                    else (thread_id if _is_valid_message_id(thread_id) else next(iter(self._known_thread_anchors(thread_id)), None))
                )
                if err_kind == "not_found" and first_anchor:
                    # A topic group has no "create inside topic" API: before degrading to a create
                    # (a NEW top-level topic), reply to another real message known in the same topic.
                    topic_id = thread_id or self.lookup_thread_for_reply(reply_to)
                    tried = {first_anchor}
                    recovered = False
                    for alt_anchor in self._known_thread_anchors(topic_id, exclude=tried)[:_MAX_ANCHOR_FALLBACKS]:
                        logger.warning(
                            "[feishu_card2] Reply anchor not found (code=%s msg=%s), retrying via topic anchor %s",
                            res.code,
                            res.msg,
                            alt_anchor,
                        )
                        tried.add(alt_anchor)
                        res = await self._dispatch_outbound(
                            chat_id=chat_id,
                            msg_type="interactive",
                            content=card_json,
                            reply_to=alt_anchor,
                            reply_in_thread=True,
                            thread_id=topic_id,
                        )
                        if res.ok:
                            recovered = True
                            effective_reply_to = alt_anchor
                            effective_thread_id = topic_id
                            effective_reply_in_thread = True
                            break
                        err_kind, _retryable = _classify_feishu_send_error(res.code, res.msg)
                        if err_kind != "not_found":
                            effective_reply_to = alt_anchor
                            effective_thread_id = topic_id
                            effective_reply_in_thread = True
                            recovered = True
                            break
                    if not recovered:
                        logger.warning(
                            "[feishu_card2] Reply anchor not found (code=%s msg=%s) and no other known anchor in "
                            "topic=%s; falling back to direct send in chat=%s",
                            res.code,
                            res.msg,
                            topic_id,
                            chat_id,
                        )
                        effective_reply_to = None
                        effective_thread_id = None
                        effective_reply_in_thread = False
                        res = await self._dispatch_outbound(
                            chat_id=chat_id,
                            msg_type="interactive",
                            content=card_json,
                            reply_to=None,
                            reply_in_thread=False,
                            thread_id=None,
                        )
                    if not res.ok:
                        err_kind, _retryable = _classify_feishu_send_error(res.code, res.msg)
                if not res.ok and allow_degrade and err_kind in _CARD_REJECTED_KINDS:
                    logger.warning(
                        "[feishu_card2] Interactive card send failed (code=%s msg=%s), trying simplified card",
                        res.code,
                        res.msg,
                    )
                    # Kitty-style rich-block downgrade on the real production fallback path:
                    # tables -> aligned code blocks, no mentions/pills, re-split to stay <= 30 KB.
                    width_mode = getattr(self.behavior_settings, "card_width_mode", "fill")
                    simplified = prepare_card_markdown(
                        _strip_plugin_chip_rows(plain_fallback or ""), max_tables=0, escape_tags=True, allow_mentions=False
                    )
                    if simplified.strip():
                        sub_chunks = split_markdown_for_cards(
                            simplified,
                            card_factory=lambda md: build_static_card(
                                md, prepare_markdown=False, width_mode=width_mode
                            ),
                            size_fn=measure_cardkit_create_bytes,
                            render_fn=lambda s: s,
                        )
                        def _sub_card(md: str) -> str:
                            card = build_static_card(md, summary=md[:60], prepare_markdown=False, width_mode=width_mode)
                            return json.dumps(card, ensure_ascii=False)

                        sub_ids: list[str] = []
                        sub_exc: Optional[Exception] = None
                        for sub in sub_chunks:
                            try:
                                res = await self._dispatch_outbound(
                                    chat_id=chat_id,
                                    msg_type="interactive",
                                    content=_sub_card(sub),
                                    reply_to=effective_reply_to,
                                    reply_in_thread=effective_reply_in_thread,
                                    thread_id=effective_thread_id,
                                )
                            except Exception as exc:
                                if not sub_ids:
                                    raise
                                sub_exc = exc
                                break
                            if not res.ok:
                                break
                            sub_ids.append(str(res.data.get("message_id") or ""))
                            # Re-anchor continuation chunks to the first delivered card (mirrors
                            # the static send path) so reply-only sends never detach to chat level.
                            if effective_reply_to and not effective_thread_id:
                                first_id = sub_ids[0]
                                if _is_valid_message_id(first_id):
                                    effective_reply_to = first_id
                                else:
                                    effective_reply_to = None
                                    effective_reply_in_thread = False
                            elif not effective_reply_to:
                                effective_reply_in_thread = False
                        if sub_ids and (sub_exc is not None or not res.ok):
                            # Partial delivery: never re-send already-delivered sub-chunks.
                            delivered_count = len(sub_ids)
                            prior_ids = tuple(x for x in sub_ids[:-1] if x)
                            fail_exc: Optional[Exception] = sub_exc
                            fail_code, fail_msg = (0, str(sub_exc)) if sub_exc is not None else (res.code, res.msg)
                            err_kind, _ = _classify_feishu_send_error(fail_code, fail_msg, exc=fail_exc)
                            route = (effective_reply_to, effective_thread_id, effective_reply_in_thread)
                            undelivered = [
                                _OutboundPart(_sub_card(md), md, route=route)
                                for md in sub_chunks[delivered_count:]
                            ]
                            rem_res = None
                            # A throttled or unreachable API would refuse the text too: leave the tail to a resume.
                            if err_kind not in {"rate_limited", "transient"}:
                                remainder = "\n\n".join(sub_chunks[delivered_count:])
                                rem_payload = json.dumps({"text": remainder}, ensure_ascii=False)
                                rem_reply_to = sub_ids[0] if _is_valid_message_id(sub_ids[0]) else effective_reply_to
                                undelivered = [
                                    _OutboundPart(
                                        rem_payload,
                                        remainder,
                                        msg_type="text",
                                        route=(rem_reply_to, effective_thread_id, effective_reply_in_thread),
                                    )
                                ]
                                try:
                                    rem_res = await self._dispatch_outbound(
                                        chat_id=chat_id,
                                        msg_type="text",
                                        content=rem_payload,
                                        reply_to=rem_reply_to,
                                        reply_in_thread=effective_reply_in_thread,
                                        thread_id=effective_thread_id,
                                    )
                                    fail_exc, fail_code, fail_msg = None, rem_res.code, rem_res.msg
                                except Exception as exc:
                                    fail_exc, fail_code, fail_msg = exc, 0, str(exc)
                                err_kind, _ = _classify_feishu_send_error(fail_code, fail_msg, exc=fail_exc)
                            if rem_res is not None and rem_res.ok:
                                last_id = str((rem_res.data or {}).get("message_id") or "")
                                res = FeishuApiResult(ok=True, code=0, msg="partial_simplified", data={"message_id": last_id})
                                simplified_cont_ids = prior_ids
                            else:
                                # Surface an honest failure carrying delivered IDs and the unsent tail
                                # (never fake ok=True, never re-send delivered chunks as full text).
                                logger.warning(
                                    "[feishu_card2] Partial simplified delivery (chat=%s): delivered=%d/%d, remainder failed code=%s msg=%s",
                                    chat_id,
                                    delivered_count,
                                    len(sub_chunks),
                                    fail_code,
                                    fail_msg,
                                )
                                certain = _certainly_undelivered(fail_code, fail_exc, fail_msg)
                                error = (
                                    f"partial delivery ({delivered_count}/{len(sub_chunks)}); "
                                    f"remainder failed: code={fail_code} {fail_msg}"
                                )
                                return _make_send_result(
                                    success=False,
                                    error=_name_rate_limit(error, err_kind),
                                    message_id=sub_ids[-1],
                                    raw_response={
                                        "partial_overflow": True,
                                        "delivered_ids": sub_ids,
                                        "remainder_code": fail_code,
                                        "undelivered_parts": undelivered,
                                        "certain": certain,
                                    },
                                    error_kind=err_kind,
                                    retryable=certain and err_kind in {"rate_limited", "transient"},
                                    continuation_message_ids=prior_ids,
                                )
                        elif sub_ids:
                            simplified_cont_ids = tuple(x for x in sub_ids[:-1] if x)
                    if not res.ok:
                        logger.warning(
                            "[feishu_card2] Simplified card unavailable/rejected; falling back to plain text"
                        )
                        text_payload = json.dumps({"text": plain_fallback or ""}, ensure_ascii=False)
                        res = await self._dispatch_outbound(
                            chat_id=chat_id,
                            msg_type="text",
                            content=text_payload,
                            reply_to=effective_reply_to,
                            reply_in_thread=effective_reply_in_thread,
                            thread_id=effective_thread_id,
                        )
        except Exception as exc:
            logger.warning("[feishu_card2] Outbound message send error (chat=%s): %s", chat_id, exc)
            return _mark_certainty(_make_send_error_result(exc=exc), exc=exc)
        if not res.ok:
            return _mark_certainty(_make_send_error_result(code=res.code, msg=res.msg), code=res.code, msg=res.msg)
        msg_id = str(res.data.get("message_id") or "")
        if msg_id and effective_thread_id:
            self.remember_message_thread(msg_id, effective_thread_id)
        return SendResult(
            success=True,
            message_id=msg_id,
            raw_response=res.data,
            continuation_message_ids=simplified_cont_ids,
        )

    async def _dispatch_outbound(
        self,
        *,
        chat_id: str,
        msg_type: str,
        content: str,
        reply_to: Optional[str],
        reply_in_thread: bool,
        thread_id: Optional[str] = None,
    ) -> FeishuApiResult:
        assert self.transport is not None
        anchor = (
            reply_to.strip()
            if _is_valid_message_id(reply_to)
            else (thread_id.strip() if _is_valid_message_id(thread_id) else None)
        )
        force_in_thread = False
        if anchor is None and thread_id:
            # ``omt_`` topic ids cannot be a create receiver; reply to a known in-topic message instead.
            known = self._known_thread_anchors(thread_id)
            if known:
                anchor = known[0]
                force_in_thread = True
        # Reuse the uuid only across retries of an ambiguous failure (transport exception,
        # 5xx or 429). Success and terminal business errors evict it so an intentional repeat posts.
        cache_parts = (chat_id, anchor, msg_type, content)
        req_uuid = self._logical_send_uuid(*cache_parts)
        if anchor is not None:
            res = await self.transport.reply_message(
                anchor,
                msg_type,
                content,
                reply_in_thread=bool(reply_in_thread or force_in_thread or _is_valid_message_id(thread_id)),
                req_uuid=req_uuid,
            )
        else:
            if thread_id:
                logger.warning(
                    "[feishu_card2] No known reply anchor for topic=%s; sending to chat=%s directly",
                    thread_id,
                    chat_id,
                )
            receive_id_type = "open_id" if chat_id.startswith("ou_") else "chat_id"
            res = await self.transport.send_message(
                chat_id,
                msg_type,
                content,
                receive_id_type=receive_id_type,
                req_uuid=req_uuid,
            )
        if res.ok:
            self._evict_logical_send_uuid(*cache_parts)
        else:
            _err_kind, retryable = _classify_feishu_send_error(res.code, res.msg)
            if not retryable:
                self._evict_logical_send_uuid(*cache_parts)
        if res.ok and thread_id:
            out_msg_id = str(res.data.get("message_id") or "").strip()
            if out_msg_id:
                self.remember_message_thread(out_msg_id, thread_id)
        return res

    async def get_chat_info(self, chat_id: str) -> dict[str, Any]:
        if not chat_id:
            return {"name": "", "type": "dm"}
        if chat_id.startswith("ou_"):
            return {"name": chat_id, "type": "dm"}
        if self.transport is not None:
            info = await self._fetch_chat_info_strict(chat_id)
            if info is not None:
                return info
        return {"name": chat_id, "type": self.lookup_chat_type(chat_id, default="group" if chat_id.startswith("oc_") else "dm")}

    async def _fetch_chat_info_strict(self, chat_id: str) -> Optional[dict[str, Any]]:
        """Resolve chat name/type via REST; ``None`` on any failure so callers never cache a guess."""
        if not chat_id or self.transport is None:
            return None
        try:
            res = await self.transport.get_chat_info(chat_id)
            if res.ok and res.data:
                chat_mode = str(res.data.get("chat_mode") or "").strip().lower()
                raw_chat_type = str(res.data.get("chat_type") or "").strip().lower()
                if chat_mode == "p2p":
                    chat_type = "dm"
                elif any(tok in chat_mode for tok in ("topic", "thread", "forum")):
                    chat_type = "forum"
                elif chat_mode == "group":
                    chat_type = "group"
                else:
                    # Feishu chat_type="private" denotes a private group, never a DM.
                    chat_type = "dm" if raw_chat_type == "p2p" else "group"
                self.remember_chat_type(chat_id, chat_type)
                return {
                    "name": str(res.data.get("name") or chat_id),
                    "type": chat_type,
                }
        except Exception as exc:
            logger.debug("[feishu_card2] get_chat_info(%s) failed: %s", chat_id, exc)
        return None

    def _is_inbound_fetch_authorized(
        self,
        *,
        sender_open_id: str,
        chat_type: str,
        chat_id: str,
        thread_id: Optional[str] = None,
    ) -> bool:
        """Authorize inbound REST expansion / attachment cache fetches (fail-closed)."""
        sender = str(sender_open_id or "").strip()
        chat_kind = str(chat_type or "").lower()
        chat = str(chat_id or "").strip()

        if chat_kind in {"group", "forum", "topic"} and not self._allow_all_group_admitted(sender, chat):
            return False

        parent_check = getattr(self, "_is_sender_authorized", None)
        if callable(parent_check):
            try:
                result = parent_check(sender, chat_type, chat_id, thread_id=thread_id)
            except Exception as exc:  # noqa: BLE001 - optional parent check must never break admission fallback
                logger.debug("[feishu_card2] parent sender authorization check failed: %s", exc)
                result = None
            if result is True:
                return True
            if result is False:
                return False

        creds = self._admission_credentials()
        allowed_users = list(creds.allowed_users or [])
        group_allowed_chats = list(creds.group_allowed_chats or [])

        if chat_kind in {"group", "forum", "topic"}:
            if group_allowed_chats:
                if "*" not in group_allowed_chats and chat not in group_allowed_chats:
                    return False
                if not allowed_users:
                    return True
            if allowed_users:
                return bool(sender and ("*" in allowed_users or sender in allowed_users))
            return bool(creds.allow_all_users)

        if not sender:
            return False
        if allowed_users:
            return bool("*" in allowed_users or sender in allowed_users)
        if creds.allow_all_users:
            return True
        return False

    def _admission_credentials(self) -> FeishuCard2Credentials:
        """Resolve admission settings without letting ``__new__`` test adapters read host env implicitly."""
        config = getattr(self, "config", None)
        if config is not None:
            return resolve_credentials(config)
        cached = getattr(self, "_creds", None)
        if isinstance(cached, FeishuCard2Credentials):
            return cached
        return FeishuCard2Credentials()

    def _is_sender_pairing_approved(self, sender_open_id: str) -> bool:
        """Check the core pairing store via runner/store attributes (no private core import)."""
        uid = str(sender_open_id or "").strip()
        if not uid:
            return False
        # Plugin pairing grants are keyed by the registered platform name ("feishu_card2"),
        # not the fallback Platform enum value used before plugin registration in unit tests.
        platform_name = PLATFORM_NAME

        store = getattr(self, "pairing_store", None) or getattr(self, "_pairing_store", None)
        runner = getattr(self, "gateway_runner", None)
        if store is None and runner is not None:
            profile_store_fn = getattr(runner, "_pairing_store_for", None)
            looked_up_via_profile_fn = False
            if callable(profile_store_fn):
                try:
                    source = self.build_source(chat_id="oc_pairing_check", chat_type="group", user_id=uid)
                    store = profile_store_fn(source)
                    looked_up_via_profile_fn = True
                except Exception as exc:  # noqa: BLE001 - profile store lookup is best-effort
                    logger.debug("[feishu_card2] runner pairing store lookup failed: %s", exc)
                    store = None
            if store is None and not looked_up_via_profile_fn:
                profile = getattr(self, "_owner_profile", None)
                per_profile = getattr(runner, "pairing_stores", None)
                if profile and isinstance(per_profile, dict):
                    store = per_profile.get(profile)
                if store is None:
                    store = getattr(runner, "pairing_store", None)

        is_approved = getattr(store, "is_approved", None) if store is not None else None
        if not callable(is_approved):
            return False
        try:
            # Literal True only: a MagicMock store must never auto-truthy into an admission grant.
            return is_approved(platform_name, uid) is True
        except Exception as exc:  # noqa: BLE001 - pairing store lookup must fail closed
            logger.debug("[feishu_card2] pairing store check failed: %s", exc)
            return False

    def _allow_all_group_admitted(self, sender_open_id: str, chat_id: str) -> bool:
        """Keep ``allow_all_users`` DM-only: core admits everyone once it is set, so groups re-check here.

        With the switch on, group/topic traffic is admitted the way core admits groups when
        ``allow_all`` is off: plugin ``group_allowed_chats`` / ``allowed_users``, core's global
        ``GATEWAY_ALLOWED_USERS``, an approved pairing-store entry, or ``GATEWAY_ALLOW_ALL_USERS``
        as a fallback only when no explicit allowlist is configured.
        With the switch off core's own verdict already applies, so this returns True.
        """
        creds = self._admission_credentials()
        if not creds.allow_all_users:
            return True
        chats = list(creds.group_allowed_chats or [])
        users = list(creds.allowed_users or [])
        if chat_id and ("*" in chats or chat_id in chats):
            return True
        if sender_open_id and ("*" in users or sender_open_id in users):
            return True
        global_users = parse_csv_list(get_scoped_secret("GATEWAY_ALLOWED_USERS", "") or "")
        if sender_open_id and ("*" in global_users or sender_open_id in global_users):
            return True
        if self._is_sender_pairing_approved(sender_open_id):
            return True
        if not (chats or users or global_users):
            global_allow_all = get_scoped_secret("GATEWAY_ALLOW_ALL_USERS", "")
            if str(global_allow_all or "").strip().lower() in {"true", "1", "yes"}:
                return True
        return False

    def _is_pending_clarify_reply(
        self,
        *,
        chat_id: str,
        chat_type: str,
        sender_open_id: str,
        thread_id: Optional[str],
        root_id: Optional[str] = None,
    ) -> bool:
        """True when ``sender`` is the requester of an active clarify in this chat and topic.

        Matches plugin-tracked clarify cards by ``(chat_id, requester_id)`` via public
        ``get_pending(clarify_id)``. The mention gate runs before forum thread canonicalization,
        so instead of deriving a ``session_key`` here, the topic's ``om_`` id is read off the
        pending entry's key and compared with ``thread_id`` or ``root_id``.
        """
        del chat_type
        cid_chat = str(chat_id or "").strip()
        sender = str(sender_open_id or "").strip()
        if not cid_chat or not sender:
            return False
        router = getattr(self, "_action_router", None)
        messages = getattr(router, "_clarify_messages", None) if router is not None else None
        if not messages:
            return False
        lock = getattr(router, "_lock", None)
        lock_ctx = lock if lock is not None and hasattr(lock, "__enter__") else nullcontext()
        try:
            with lock_ctx:
                candidate_ids = [
                    key
                    for key, entry in list(messages.items())
                    if isinstance(entry, (tuple, list))
                    and len(entry) >= 3
                    and str(entry[2] or "").strip() == cid_chat
                ]
            if not candidate_ids:
                return False

            from tools.clarify_gateway import get_pending

            stale_ids: list[str] = []
            for clarify_id in candidate_ids:
                pending = get_pending(clarify_id)
                if pending is None:
                    stale_ids.append(clarify_id)
                    continue
                authority = getattr(pending, "authority", None)
                requester = (
                    str(authority.get("requester_id") or "").strip()
                    if isinstance(authority, dict)
                    else ""
                )
                key_parts = str(getattr(pending, "session_key", "") or "").split(":")
                topic = next((part for part in key_parts[4:] if part.startswith("om_")), None)
                in_topic = topic in (thread_id, root_id) if topic else thread_id is None
                if requester and requester == sender and in_topic:
                    return True
            if stale_ids:
                with lock_ctx:
                    forget = getattr(router, "_forget_clarify", None)
                    for clarify_id in stale_ids:
                        if callable(forget):
                            forget(clarify_id)
                        elif hasattr(messages, "pop"):
                            messages.pop(clarify_id, None)
            return False
        except Exception as exc:  # noqa: BLE001 - clarify lookup must fail closed to mention gate
            logger.debug("[feishu_card2] pending clarify lookup failed: %s", exc)
            return False

    @staticmethod
    def _inbound_lane_key(data: Any) -> tuple[str, str, str]:
        """``(chat, topic, sender)`` from the raw event alone: no REST, usable before any gate."""
        event_obj = getattr(data, "event", None)
        message = getattr(event_obj, "message", None)
        chat_id = str(getattr(message, "chat_id", "") or "")
        # The native thread id is shared by a topic's root post and its replies.
        topic = str(getattr(message, "thread_id", "") or "")
        sender = ""
        if not topic and str(getattr(message, "chat_type", "") or "").lower() not in {"p2p", "dm"}:
            sender_id = getattr(getattr(event_obj, "sender", None), "sender_id", None)
            sender = str(getattr(sender_id, "open_id", "") or "")
        return chat_id, topic, sender

    def _bypasses_inbound_order(self, event: MessageEvent, *, chat_type: str, sender_open_id: str) -> bool:
        """Commands and answers to a blocked turn must not queue behind a download."""
        text = (event.text or "").strip().lower()
        if text.startswith("/") or text.rstrip(".!。！") in _BARE_APPROVAL_REPLIES:
            return True
        source = event.source
        return self._is_pending_clarify_reply(
            chat_id=source.chat_id, chat_type=chat_type, sender_open_id=sender_open_id, thread_id=source.thread_id
        )

    async def _on_ws_message(self, data: Any) -> None:
        # Claim the place in line before the first await: tasks start in arrival order.
        lanes = getattr(self, "_inbound_lanes", None)
        if lanes is None:
            lanes = self._inbound_lanes = {}
        key = self._inbound_lane_key(data)
        lane = lanes.setdefault(key, [])
        earlier = list(lane)
        turn = asyncio.get_running_loop().create_future()
        lane.append(turn)
        try:
            await self._process_ws_message(data, earlier, lane)
        finally:
            if not turn.done():
                turn.set_result(None)
            if turn in lane:
                lane.remove(turn)
            if not lane and lanes.get(key) is lane:
                lanes.pop(key, None)

    async def _process_ws_message(
        self, data: Any, earlier: list[asyncio.Future], lane: Optional[list[asyncio.Future]] = None
    ) -> None:
        event_obj = getattr(data, "event", None)
        if event_obj is None:
            return
        message = getattr(event_obj, "message", None)
        sender = getattr(event_obj, "sender", None)
        if message is None or sender is None:
            return

        message_id = str(getattr(message, "message_id", "") or "").strip()
        # Feishu redelivers an unacked event with the same header.event_id; key it too (namespaced).
        # Guard isinstance(str) so MagicMock headers never stringify into a shared dedup key.
        raw_event_id = getattr(getattr(data, "header", None), "event_id", "")
        event_id = raw_event_id.strip() if isinstance(raw_event_id, str) else ""
        claimed_dedup: list[str] = []
        if event_id:
            evt_key = f"evt:{event_id}"
            if self._dedup.is_duplicate(evt_key):
                return
            claimed_dedup.append(evt_key)
        if message_id:
            if self._dedup.is_duplicate(message_id):
                return
            claimed_dedup.append(message_id)

        dispatched = False
        try:
            evt = await self._prepare_claimed_ws_message(data, event_obj, message, sender, message_id, earlier, lane)
            if evt is None:
                return
            dispatched = True
            await self.handle_message(evt)
        except Exception:
            # Roll back dedup claims ONLY if we failed before handing off to handle_message
            # (preserve at-most-once once the host/agent may have produced side effects).
            if not dispatched:
                discard = getattr(self._dedup, "discard", None)
                if callable(discard):
                    for key in claimed_dedup:
                        discard(key)
            raise

    async def _prepare_claimed_ws_message(
        self,
        data: Any,
        event_obj: Any,
        message: Any,
        sender: Any,
        message_id: str,
        earlier: list[asyncio.Future],
        lane: Optional[list[asyncio.Future]],
    ) -> Optional[MessageEvent]:
        sender_type = str(getattr(sender, "sender_type", "") or "").lower()
        sender_id_obj = getattr(sender, "sender_id", None)
        sender_open_id = str(getattr(sender_id_obj, "open_id", "") or "").strip()
        if sender_type == "app" or (self._bot_open_id and sender_open_id == self._bot_open_id):
            return

        chat_id = str(getattr(message, "chat_id", "") or "").strip()
        raw_chat_type = str(getattr(message, "chat_type", "") or "").strip().lower()
        if raw_chat_type in {"p2p", "dm"}:
            chat_type = "dm"
        elif any(tok in raw_chat_type for tok in ("topic", "thread", "forum")):
            chat_type = "forum"
        else:
            chat_type = "group"
        is_group = chat_type != "dm"

        parent_id = str(getattr(message, "parent_id", "") or "").strip() or None
        thread_id = _resolve_inbound_thread_id(message, is_group=is_group)
        reply_to_message_id = parent_id if _is_valid_message_id(parent_id) else None

        mentions = getattr(message, "mentions", None) or []
        settings = self.behavior_settings
        mention_free_ids = set(parse_csv_list(getattr(settings, "mention_free_chat_ids", "")))
        # Pure in-memory, zero-REST harvest before mention gating: any authorized message in an
        # admitted group that @s a user or bot teaches us their display name even when it does
        # not @ this bot. Reuse the single inbound authorization check (local only, includes
        # allow_all_users DM-only group gating, GATEWAY_ALLOWED_USERS and pairing) so
        # unauthorized groups/senders can never poison the shared name or membership caches.
        if is_group and self._is_inbound_fetch_authorized(
            sender_open_id=sender_open_id,
            chat_type=chat_type,
            chat_id=chat_id,
            thread_id=thread_id,
        ):
            self._harvest_mention_names(mentions, chat_id=chat_id)
        need_mention = settings.require_mention_in_group and (chat_id not in mention_free_ids)
        if is_group and need_mention:
            if not self._bot_open_id and mentions:
                await self._ensure_bot_identity()
            if not self._bot_mentioned(mentions) and not self._is_pending_clarify_reply(
                chat_id=chat_id,
                chat_type=chat_type,
                sender_open_id=sender_open_id,
                thread_id=thread_id,
                root_id=str(getattr(message, "root_id", "") or "").strip() or None,
            ):
                return
        if is_group and not self._allow_all_group_admitted(sender_open_id, chat_id):
            # allow_all_users is DM-only; core would admit this group sender, so drop here (fail-closed).
            logger.debug(
                "[feishu_card2] Dropping group message from non-allowlisted chat=%s sender=%s",
                chat_id,
                sender_open_id,
            )
            return

        fetch_allowed = self._is_inbound_fetch_authorized(
            sender_open_id=sender_open_id,
            chat_type=chat_type,
            chat_id=chat_id,
            thread_id=thread_id,
        )
        raw_root_id = str(getattr(message, "root_id", "") or "").strip()
        if fetch_allowed and is_group and message_id:
            # Post-gating only: unify topic root posts and replies under canonical om_ root message_id.
            thread_id = await self._canonical_forum_thread_id(
                chat_id, thread_id, raw_root_id, message_id, is_group, chat_type=chat_type
            )

        msg_type = str(getattr(message, "message_type", "") or "text").lower()
        raw_content = str(getattr(message, "content", "") or "")
        merge_forward_media: list[MergeForwardMediaItem] = []
        if msg_type == "merge_forward":
            if fetch_allowed:
                try:
                    text, merge_forward_media = await self._expand_merge_forward(message_id)
                except Exception as exc:
                    logger.warning(
                        "[feishu_card2] merge_forward expansion failed msg=%s: %s", message_id, exc, exc_info=True
                    )
                    text, merge_forward_media = MERGE_FORWARD_FALLBACK_TEXT, []
            else:
                logger.debug(
                    "[feishu_card2] Skipping merge_forward REST expansion for unauthorized sender=%s chat=%s msg=%s",
                    sender_open_id,
                    chat_id,
                    message_id,
                )
                text, merge_forward_media = MERGE_FORWARD_FALLBACK_TEXT, []
            msg_kind = MessageType.TEXT
            post_img_keys: list[str] = []
        else:
            text, msg_kind, post_img_keys = self._extract_inbound_text(msg_type, raw_content, mentions)
            if (
                fetch_allowed
                and msg_type in {"interactive", "card"}
                and message_id
                and self.transport is not None
                and text in {INTERACTIVE_CARD_UNAVAILABLE_TEXT, INTERACTIVE_CARD_GENERIC_TEXT}
            ):
                try:
                    refetched = await fetch_interactive_card_text(self.transport, message_id)
                except Exception as exc:
                    logger.warning(
                        "[feishu_card2] interactive card backfill failed msg=%s: %s", message_id, exc, exc_info=True
                    )
                    refetched = None
                if refetched:
                    text = refetched
        if not text and msg_kind == MessageType.TEXT and not post_img_keys and not reply_to_message_id:
            return

        failed_downloads: list[str] = []
        omitted_counts: list[int] = []
        if fetch_allowed:
            media_urls, media_types, media_filenames = await self._collect_inbound_media(
                message_id=message_id,
                msg_type=msg_type,
                raw_content=raw_content,
                post_image_keys=post_img_keys,
                merge_forward_media=merge_forward_media,
                failed_out=failed_downloads,
                omitted_out=omitted_counts,
            )
        else:
            media_urls, media_types, media_filenames = [], [], []
        if omitted_counts and omitted_counts[0] > 0:
            text = (
                f"{text}\n[Note: {omitted_counts[0]} additional attachment(s) omitted "
                f"(limit: {MERGE_FORWARD_MAX_MEDIA})]"
            ).strip()
        if failed_downloads:
            shown = ", ".join(failed_downloads[:5])
            suffix = ", ..." if len(failed_downloads) > 5 else ""
            text = (
                f"{text}\n[Note: {len(failed_downloads)} attachment(s) could not be downloaded: "
                f"{shown}{suffix}]"
            ).strip()

        if fetch_allowed:
            self.remember_chat_type(chat_id, chat_type)
            if is_group:
                self._record_chat_member(chat_id, sender_open_id)
            self.remember_message_thread(message_id, thread_id)
            if thread_id and str(thread_id).startswith("om_"):
                # Also index root/parent so stream frames resolve via lookup_thread_for_reply.
                for _tid_anchor in (parent_id, raw_root_id):
                    if _tid_anchor and str(_tid_anchor).startswith("om_"):
                        self.remember_message_thread(str(_tid_anchor), thread_id)
            self.remember_message_sender(message_id, sender_open_id)

        reply_to_text: Optional[str] = None
        reply_to_author_id: Optional[str] = None
        reply_to_is_own_message = False
        if reply_to_message_id and fetch_allowed and self.transport is not None:
            reply_to_text, reply_to_author_id, reply_to_is_own_message = await self._fetch_quoted_message_context(
                reply_to_message_id
            )

        # Post-gating only (AGENTS.md rule 2): resolve the authorized sender's display name from
        # cache / group roster so group sessions know who is speaking instead of an opaque ou_ id.
        # Never call Feishu when inbound fetch is not authorized for this sender.
        sender_name = (
            await self._resolve_sender_name(chat_id, sender_open_id, is_group=is_group)
            if fetch_allowed
            else None
        )

        source = self.build_source(
            chat_id=chat_id,
            chat_type=chat_type,
            user_id=sender_open_id or None,
            user_name=sender_name,
            thread_id=thread_id,
            message_id=message_id or None,
        )
        evt = MessageEvent(
            text=text,
            source=source,
            user_id=sender_open_id or None,
            message_id=message_id or None,
            message_type=msg_kind,
            raw_message=data,
            media_urls=media_urls,
            media_types=media_types,
            media_filenames=media_filenames,
            reply_to_message_id=reply_to_message_id,
            reply_to_text=reply_to_text,
            reply_to_author_id=reply_to_author_id,
            reply_to_is_own_message=reply_to_is_own_message,
        )
        if earlier and not self._bypasses_inbound_order(evt, chat_type=chat_type, sender_open_id=sender_open_id):
            _done, stuck = await asyncio.wait(earlier, timeout=_INBOUND_ORDER_WAIT_S)
            if stuck:
                if lane is not None:
                    for fut in stuck:
                        if fut in lane:
                            lane.remove(fut)
                logger.warning(
                    "[feishu_card2] Earlier message still processing after %.0fs; delivering msg=%s out of order",
                    _INBOUND_ORDER_WAIT_S,
                    message_id,
                )
        return evt

    async def _fetch_quoted_message_context(
        self,
        parent_id: str,
    ) -> tuple[Optional[str], Optional[str], bool]:
        """Fetch quoted parent message text and author metadata for authorized inbound replies."""
        if not parent_id or self.transport is None:
            return None, None, False
        get_msg_fn = getattr(self.transport, "get_message", None)
        if not callable(get_msg_fn):
            return None, None, False
        try:
            res = await get_msg_fn(parent_id)
        except Exception as exc:
            logger.debug("[feishu_card2] Quoted message fetch failed (%s): %s", parent_id, exc)
            return None, None, False
        if not getattr(res, "ok", False) or not isinstance(getattr(res, "data", None), dict):
            return None, None, False

        items = res.data.get("items")
        if isinstance(items, list) and items and isinstance(items[0], dict):
            item = items[0]
        elif isinstance(res.data.get("body"), dict) or "msg_type" in res.data:
            item = res.data
        else:
            return None, None, False

        sender = item.get("sender") if isinstance(item.get("sender"), dict) else {}
        sender_type = str(sender.get("sender_type") or "").lower()
        raw_sid = sender.get("id")
        if isinstance(raw_sid, dict):
            author_id = str(raw_sid.get("open_id") or raw_sid.get("user_id") or "").strip() or None
        else:
            author_id = str(raw_sid or "").strip() or None
        if not author_id and isinstance(sender.get("sender_id"), dict):
            author_id = str(sender["sender_id"].get("open_id") or "").strip() or None
        own_app_id = str(getattr(self._creds, "app_id", "") or "").strip()
        is_own = bool(
            (self._bot_open_id and author_id and author_id == self._bot_open_id)
            or (own_app_id and author_id and author_id == own_app_id)
            or (sender_type == "app" and not author_id)
        )

        if item.get("deleted"):
            return "[recalled message]", author_id, is_own

        q_type = str(item.get("msg_type") or item.get("message_type") or "text").lower()
        body = item.get("body")
        if isinstance(body, dict):
            raw_q_content = body.get("content")
        else:
            raw_q_content = item.get("content")
        if isinstance(raw_q_content, dict):
            q_content = json.dumps(raw_q_content, ensure_ascii=False)
        else:
            q_content = str(raw_q_content or "")

        q_mentions = _normalize_rest_mentions(item.get("mentions"))
        q_text, _kind, _imgs = self._extract_inbound_text(q_type, q_content, q_mentions)
        q_text = (q_text or "").strip()
        if not q_text:
            return None, author_id, is_own
        if len(q_text) > _QUOTED_TEXT_MAX_CHARS:
            q_text = q_text[: _QUOTED_TEXT_MAX_CHARS - 1].rstrip() + "…"
        return q_text, author_id, is_own

    async def _collect_inbound_media(
        self,
        *,
        message_id: str,
        msg_type: str,
        raw_content: str,
        post_image_keys: list[str],
        merge_forward_media: Optional[list[MergeForwardMediaItem]] = None,
        failed_out: Optional[list[str]] = None,
        omitted_out: Optional[list[int]] = None,
    ) -> tuple[list[str], list[str], list[str]]:
        if not message_id or self.transport is None:
            return [], [], []
        try:
            parsed = json.loads(raw_content) if raw_content else {}
        except (TypeError, ValueError, RecursionError):
            parsed = {}
        if not isinstance(parsed, dict):
            parsed = {}

        targets: list[tuple[str, str, Optional[str]]] = []
        if msg_type == "image":
            img_key = str(parsed.get("image_key") or "").strip()
            if img_key:
                targets.append((img_key, "image", None))
        elif msg_type in {"file", "audio", "media"}:
            file_key = str(parsed.get("file_key") or "").strip()
            file_name = str(parsed.get("file_name") or "").strip() or None
            if file_key:
                targets.append((file_key, msg_type, file_name))
        elif msg_type == "post":
            post_lang = self._configured_post_locale()
            seen_post: set[tuple[str, str]] = set()
            for kind, key, name in [("image", k, None) for k in post_image_keys] + _walk_post_resources(
                raw_content, lang=post_lang
            ):
                if key and (kind, key) not in seen_post:
                    seen_post.add((kind, key))
                    targets.append((key, kind, name))
            if len(targets) > MERGE_FORWARD_MAX_MEDIA:
                omitted = len(targets) - MERGE_FORWARD_MAX_MEDIA
                targets = targets[:MERGE_FORWARD_MAX_MEDIA]
                logger.info(
                    "[feishu_card2] Capped post media for %s at %d (omitted %d)",
                    message_id,
                    MERGE_FORWARD_MAX_MEDIA,
                    omitted,
                )
                if omitted_out is not None:
                    omitted_out.append(omitted)
        elif msg_type == "merge_forward" and merge_forward_media:
            # Feishu only serves child resources via the TOP-LEVEL merge_forward message_id.
            for m in merge_forward_media:
                if m.file_key:
                    targets.append((m.file_key, m.msg_type, m.file_name))

        if not targets:
            return [], [], []

        sem = asyncio.Semaphore(4)

        async def _fetch_one(file_key: str, kind: str, fname: Optional[str]) -> Optional[tuple[str, str, str]]:
            async with sem:
                try:
                    cached = await cache_inbound_resource(
                        self.transport,
                        message_id=message_id,
                        file_key=file_key,
                        msg_type=kind,
                        file_name=fname,
                    )
                except Exception as exc:
                    logger.warning("[feishu_card2] Failed caching inbound %s (%s): %s", kind, file_key, exc)
                    cached = None
            if cached:
                local_path, mime = cached
                return local_path, mime, (fname or Path(local_path).name)
            if failed_out is not None:
                failed_out.append(fname or f"{kind}:{file_key}")
            return None

        results = await asyncio.gather(*(_fetch_one(fk, k, fn) for fk, k, fn in targets))
        media_urls: list[str] = []
        media_types: list[str] = []
        media_filenames: list[str] = []
        for item in results:
            if item is not None:
                media_urls.append(item[0])
                media_types.append(item[1])
                media_filenames.append(item[2])
        return media_urls, media_types, media_filenames

    def _configured_post_locale(self) -> Optional[str]:
        """Return explicit plugin language setting for bilingual ``post`` locale selection, or None for default."""
        if not callable(self._get_plugin_config):
            return None
        try:
            raw = self._get_plugin_config("language", None)
        except Exception:
            return None
        return str(raw).strip() if raw else None

    def _bot_mentioned(self, mentions: list[Any]) -> bool:
        if not mentions:
            return False
        for m in mentions:
            m_id = getattr(m, "id", None)
            m_open_id = str(getattr(m_id, "open_id", "") or "").strip()
            m_name = str(getattr(m, "name", "") or "").strip()
            if self._bot_open_id and m_open_id == self._bot_open_id:
                return True
            if not self._bot_open_id and self._bot_name and m_name == self._bot_name:
                return True
        return False

    async def _expand_merge_forward(self, message_id: str) -> tuple[str, list[MergeForwardMediaItem]]:
        """Expand a ``merge_forward`` message via REST, falling back explicitly on failure."""
        expansion = await fetch_merge_forward_expansion(
            self.transport,
            message_id,
            post_parser=parse_inbound_post_content,
            lang=self._configured_post_locale(),
        )
        if expansion.transcript:
            return expansion.transcript, list(expansion.media)
        return MERGE_FORWARD_FALLBACK_TEXT, []

    def _extract_inbound_text(
        self, msg_type: str, raw_content: str, mentions: list[Any]
    ) -> tuple[str, MessageType, list[str]]:
        bot_mention_keys: dict[str, str] = {}
        mention_replacements: dict[str, str] = {}
        for m in mentions or ():
            key = str(getattr(m, "key", "") or "").strip()
            m_id = getattr(m, "id", None)
            m_open_id = str(getattr(m_id, "open_id", "") or "").strip()
            m_name = str(getattr(m, "name", "") or "").strip()
            is_bot = bool(
                (self._bot_open_id and m_open_id == self._bot_open_id)
                or (not self._bot_open_id and self._bot_name and m_name == self._bot_name)
            )
            if is_bot:
                if key:
                    bot_mention_keys[key] = m_name
                    mention_replacements[key] = ""
                if m_open_id:
                    bot_mention_keys[m_open_id] = m_name
            elif key:
                mention_replacements[key] = f"@{m_name}" if m_name else ""

        if msg_type == "text":
            try:
                parsed = json.loads(raw_content) if raw_content else {}
            except (TypeError, ValueError, RecursionError):
                parsed = {"text": raw_content}
            text = str(parsed.get("text") or "") if isinstance(parsed, dict) else str(raw_content)
            for key in sorted(mention_replacements, key=len, reverse=True):
                text = text.replace(key, mention_replacements[key])
            text = _MENTION_PLACEHOLDER_RE.sub("", text).strip()
            return text, MessageType.TEXT, []

        if msg_type == "post":
            post_lang = self._configured_post_locale()
            text, img_keys = parse_inbound_post_content(
                raw_content,
                bot_mention_keys,
                lang=post_lang,
            )
            for key in sorted(mention_replacements, key=len, reverse=True):
                text = text.replace(key, mention_replacements[key])
            text = _MENTION_PLACEHOLDER_RE.sub("", text).strip()
            resources = _walk_post_resources(raw_content, lang=post_lang)
            merged_imgs: list[str] = []
            seen_imgs: set[str] = set()
            for k in [str(x).strip() for x in img_keys] + [k for t, k, _n in resources if t == "image"]:
                if k and k not in seen_imgs:
                    seen_imgs.add(k)
                    merged_imgs.append(k)
            extra: list[str] = []
            n_video = sum(1 for t, _k, _n in resources if t == "media")
            if n_video:
                extra.append("[video]" if n_video == 1 else f"[video x{n_video}]")
            for t, _k, n in resources:
                if t == "file":
                    extra.append(f"[file: {n}]" if n else "[file]")
            for folder_name in _extract_post_folders(raw_content, lang=post_lang):
                extra.append(f"[folder: {folder_name}]" if folder_name else "[folder]")
            if extra:
                text = f"{text} {' '.join(extra)}".strip() if text else " ".join(extra)
            return text, MessageType.TEXT, merged_imgs

        if msg_type == "image":
            return "[User sent an image]", MessageType.PHOTO, []
        if msg_type == "audio":
            return "[User sent audio]", MessageType.VOICE, []
        if msg_type == "media":
            return "[User sent a video]", MessageType.VIDEO, []
        if msg_type == "file":
            return "[User sent a file]", MessageType.DOCUMENT, []
        if msg_type == "merge_forward":
            return MERGE_FORWARD_FALLBACK_TEXT, MessageType.TEXT, []

        if msg_type in {"interactive", "card"}:
            return extract_interactive_card_text(raw_content), MessageType.TEXT, []
        if msg_type:
            return describe_other_message(msg_type, raw_content), MessageType.TEXT, []
        return raw_content.strip(), MessageType.TEXT, []

    @staticmethod
    def _exec_approval_core_notes(prompt: Any) -> list[str]:
        """Core notice lines carried in ``prompt.text`` (preview cut / deny-only, deadline, smart deny).

        The card renders command and reason itself, so only these core-owned notices are lifted from the
        shared prompt text, in core's order. Recognition patterns come from our own ``i18n.py`` catalog
        (no private core imports), while returned lines are verbatim from ``prompt.text`` so core's active
        locale and timeout wording are preserved. A line core did not emit is never invented.
        """
        text = str(getattr(prompt, "text", "") or "")
        if not text:
            return []

        def _patterns(key: str) -> list[re.Pattern[str]]:
            compiled: list[re.Pattern[str]] = []
            for locale in ("en", "zh"):
                parts = re.split(r"(\{[a-z_]+\})", t(key, locale))
                body = "".join(
                    (r"\d+" if part == "{total}" else r"[^\n]+?")
                    if part.startswith("{") and part.endswith("}")
                    else re.escape(part)
                    for part in parts
                )
                compiled.append(re.compile(f"^{body}$"))
            return compiled

        cut_patterns = _patterns("approval_truncated_deny_only_notice") + _patterns(
            "approval_truncated_full_above_notice"
        )
        deadline_patterns = _patterns("approval_deadline_notice")
        smart_patterns = (
            _patterns("approval_smart_deny_notice") if getattr(prompt, "smart_denied", False) else []
        )

        notes: list[str] = []
        seen: set[str] = set()
        for raw_line in text.splitlines():
            line = raw_line.strip()
            if not line or line in seen:
                continue
            if (
                any(p.match(line) for p in cut_patterns)
                or any(p.match(line) for p in deadline_patterns)
                or (smart_patterns and any(p.match(line) for p in smart_patterns))
            ):
                seen.add(line)
                notes.append(line)
        return notes

    async def _send_exec_approval_prompt(self, prompt: ExecApprovalPrompt) -> SendResult:
        """Send standalone Card 2.0 execution approval prompt (never shares active CardKit stream)."""
        command = getattr(prompt, "command", "") or getattr(prompt, "text", "") or ""
        description = getattr(prompt, "description", "") or ""
        request_id = getattr(prompt, "request_id", None)
        session_key = getattr(prompt, "session_key", "") or ""
        self._action_router.remember_approval(
            request_id=request_id,
            session_key=session_key,
            command=command,
            chat_id=prompt.chat_id,
        )
        card = build_approval_card(
            command=command,
            description=description,
            session_key=session_key,
            request_id=request_id,
            actions=getattr(prompt, "actions", None),
            notes=self._exec_approval_core_notes(prompt),
            lang=self.behavior_settings.language,
        )
        meta = dict(getattr(prompt, "metadata", None) or {})
        if meta.get("chat_type"):
            self.remember_chat_type(prompt.chat_id, meta.get("chat_type"))
        meta["card_json"] = json.dumps(card, ensure_ascii=False)
        meta["_skip_subagent_anchor"] = True
        meta["_card_required"] = True
        return await self.send(prompt.chat_id, prompt.text or command, metadata=meta)

    async def send_clarify(
        self,
        chat_id: str,
        question: str,
        choices: Optional[list[Any]],
        clarify_id: str,
        session_key: str,
        metadata: Optional[dict[str, Any]] = None,
    ) -> SendResult:
        """Send single-choice or multi-choice form Card 2.0 prompt."""
        meta = dict(metadata or {})
        if meta.get("chat_type"):
            self.remember_chat_type(chat_id, meta.get("chat_type"))
        multi_select = bool(meta.get("multi_select")) or self._clarify_pending_multi_select(clarify_id)
        option_value_map: dict[str, str] = {}
        if multi_select and choices:
            _opts, option_value_map = normalize_clarify_multi_options(choices)
        card = build_clarify_card(
            clarify_id=clarify_id,
            question=question,
            choices=choices,
            multi_select=multi_select,
            lang=self.behavior_settings.language,
        )
        meta["card_json"] = json.dumps(card, ensure_ascii=False)
        meta["_skip_subagent_anchor"] = True
        # Without choices the question alone is answerable, so that card may degrade.
        meta["_card_required"] = bool(choices)
        # Shared normalization (deduped (label, value) pairs, capped to the checker limit) so cached
        # indices match rendered clr_chk_<i> rows and dict labels are preserved for display answers.
        checker_choices: Optional[list[tuple[str, str]]] = None
        if multi_select and choices:
            checker_choices, _total = clarify_checker_entries(choices)
        res = await self.send(chat_id, question, metadata=meta)
        if not res.success and choices and getattr(res, "error_kind", None) in _CARD_REJECTED_KINDS:
            # Core's numbered-text prompt keeps the options answerable; tracking it here keeps the
            # requester's reply exempt from the group @mention gate.
            text_meta = {**(metadata or {}), "_skip_subagent_anchor": True, "_skip_adopt": True}
            res = await super().send_clarify(chat_id, question, choices, clarify_id, session_key, metadata=text_meta)
        if res.success and res.message_id:
            self._action_router.remember_clarify(
                clarify_id,
                res.message_id,
                question,
                chat_id=chat_id,
                option_value_map=option_value_map,
                choices=checker_choices,
            )
        return res

    @staticmethod
    def _clarify_pending_multi_select(clarify_id: str) -> bool:
        """Core keeps the multi-select flag on the pending clarify entry, not in send metadata."""
        from . import card_actions as _card_actions

        try:
            return bool(getattr(_card_actions.get_pending(clarify_id), "multi_select", False))
        except Exception:
            return False

    async def retire_clarify_card(self, clarify_id: str, notice: str) -> None:
        """Patch expired/completed clarify card with a buttonless retired notice."""
        if self.transport is None:
            return
        entry = self._action_router.get_clarify_message(clarify_id)
        if not entry:
            return
        msg_id, _question = entry
        card = build_clarify_retired_card(notice, lang=self.behavior_settings.language)
        try:
            await self.transport.patch_message(msg_id, json.dumps(card, ensure_ascii=False))
        except Exception as exc:
            logger.debug("[feishu_card2] retire_clarify_card(%s) patch failed: %s", clarify_id, exc)

    async def send_model_picker(
        self,
        chat_id: str,
        providers: list[Any],
        current_model: str,
        current_provider: str,
        session_key: str,
        on_model_selected: Any,
        metadata: Optional[dict[str, Any]] = None,
    ) -> SendResult:
        """Send paginated interactive model picker card."""
        lang = self.behavior_settings.language
        picker_id = f"mp_{uuid.uuid4().hex[:10]}"
        picker_title = t("model_picker_title", lang)
        state = ActivePickerState(
            picker_id=picker_id,
            kind="model",
            chat_id=chat_id,
            title=picker_title,
            on_selected=on_model_selected,
            providers=list(providers or ()),
            current_model=current_model,
            current_provider=current_provider,
            selected_provider=current_provider,
        )
        self._action_router.register_picker(state)
        card = build_model_picker_card(
            picker_id=picker_id,
            providers=state.providers,
            current_model=current_model,
            current_provider=current_provider,
            selected_provider=current_provider,
            page=0,
            lang=lang,
        )
        meta = dict(metadata or {})
        if meta.get("chat_type"):
            self.remember_chat_type(chat_id, meta.get("chat_type"))
        meta["card_json"] = json.dumps(card, ensure_ascii=False)
        meta["_skip_subagent_anchor"] = True
        meta["_card_required"] = True
        res = await self.send(chat_id, picker_title, metadata=meta)
        if res.success:
            if res.message_id:
                state.message_id = res.message_id
        else:
            self._rollback_router_entry("_pickers", picker_id, state)
        return res

    async def send_choice_picker(
        self,
        chat_id: str,
        title: str,
        choices: list[dict[str, Any]],
        session_key: str,
        on_choice_selected: Any,
        metadata: Optional[dict[str, Any]] = None,
    ) -> SendResult:
        """Send paginated generic choice picker card."""
        lang = self.behavior_settings.language
        picker_id = f"cp_{uuid.uuid4().hex[:10]}"
        resolved_title = title or t("picker_default_title", lang)
        state = ActivePickerState(
            picker_id=picker_id,
            kind="choice",
            chat_id=chat_id,
            title=resolved_title,
            on_selected=on_choice_selected,
            choices=list(choices or ()),
        )
        self._action_router.register_picker(state)
        card = build_choice_picker_card(
            picker_id=picker_id,
            title=state.title,
            choices=state.choices,
            page=0,
            lang=lang,
        )
        meta = dict(metadata or {})
        if meta.get("chat_type"):
            self.remember_chat_type(chat_id, meta.get("chat_type"))
        meta["card_json"] = json.dumps(card, ensure_ascii=False)
        meta["_skip_subagent_anchor"] = True
        meta["_card_required"] = True
        res = await self.send(chat_id, resolved_title, metadata=meta)
        if res.success:
            if res.message_id:
                state.message_id = res.message_id
        else:
            self._rollback_router_entry("_pickers", picker_id, state)
        return res

    async def send_slash_confirm(
        self,
        chat_id: str,
        title: str,
        message: str,
        session_key: str,
        confirm_id: str,
        metadata: Optional[dict[str, Any]] = None,
    ) -> SendResult:
        """Send three-button Card 2.0 confirmation prompt for sensitive slash commands."""
        from . import card_actions as _card_actions

        if not callable(getattr(_card_actions, "resolve_slash_confirm", None)):
            return SendResult(
                success=False,
                error="approval.slash_confirm:resolve is unavailable in this Hermes version",
            )
        lang = self.behavior_settings.language
        resolved_title = (title or "").strip() or t("slash_confirm_default_title", lang)
        state = ActiveSlashConfirmState(
            confirm_id=confirm_id,
            session_key=session_key,
            chat_id=chat_id,
            title=resolved_title,
        )
        self._action_router.register_slash_confirm(state)
        card = build_slash_confirm_card(
            confirm_id=confirm_id,
            session_key=session_key,
            chat_id=chat_id,
            title=resolved_title,
            message=message,
            lang=lang,
        )
        meta = dict(metadata or {})
        if meta.get("chat_type"):
            self.remember_chat_type(chat_id, meta.get("chat_type"))
        meta["card_json"] = json.dumps(card, ensure_ascii=False)
        meta["_skip_subagent_anchor"] = True
        meta["_card_required"] = True
        res = await self.send(chat_id, message or resolved_title, metadata=meta)
        if res.success:
            if res.message_id:
                state.message_id = res.message_id
        else:
            self._rollback_router_entry("_slash_confirms", confirm_id, state)
        return res

    async def send_vault_code_prompt(
        self,
        chat_id: str,
        site: str,
        hint: str,
        *,
        user_id: str,
        submit: Callable[[str], bool],
        timeout_s: float = 300.0,
        metadata: Optional[dict[str, Any]] = None,
    ) -> SendResult:
        """Send an author-only Card 2.0 form prompt for one-time 2FA/OTP entry."""
        lang = self.behavior_settings.language
        prompt_id = f"vc_{uuid.uuid4().hex[:12]}"
        ttl = max(15.0, float(timeout_s or 300.0))
        state = ActiveVaultCodeState(
            prompt_id=prompt_id,
            chat_id=chat_id,
            user_id=str(user_id or "").strip(),
            site=str(site or "").strip(),
            submit=submit,
            expires_at=time.monotonic() + ttl,
        )
        self._action_router.register_vault_code(state)
        card = build_vault_code_card(
            prompt_id=prompt_id,
            site=state.site,
            hint=hint or "",
            lang=lang,
        )
        meta = dict(metadata or {})
        if meta.get("chat_type"):
            self.remember_chat_type(chat_id, meta.get("chat_type"))
        meta["card_json"] = json.dumps(card, ensure_ascii=False)
        meta["_skip_subagent_anchor"] = True
        meta["_card_required"] = True
        res = await self.send(chat_id, t("vault_code_card_title", lang), metadata=meta)
        if res.success:
            if res.message_id:
                state.message_id = res.message_id
        else:
            self._rollback_router_entry("_vault_codes", prompt_id, state)
        return res

    async def send_update_prompt(
        self,
        chat_id: str,
        prompt: str,
        default: str = "",
        session_key: str = "",
        metadata: Optional[dict[str, Any]] = None,
    ) -> SendResult:
        """Send a Yes/No Card 2.0 prompt for ``hermes update --gateway``."""
        del session_key  # tracked by single active prompt_id + chat_id
        lang = self.behavior_settings.language
        prompt_id = f"upd_{uuid.uuid4().hex[:12]}"
        prev_prompt = self._snapshot_active_update_prompt()
        self._action_router.register_update_prompt(prompt_id, chat_id)
        card = build_update_prompt_card(
            prompt_id=prompt_id,
            prompt_text=prompt,
            default=default,
            lang=lang,
        )
        meta = dict(metadata or {})
        if meta.get("chat_type"):
            self.remember_chat_type(chat_id, meta.get("chat_type"))
        meta["card_json"] = json.dumps(card, ensure_ascii=False)
        meta["_skip_subagent_anchor"] = True
        fallback = f"{prompt or t('update_prompt_card_title', lang)}\n\n{t('update_prompt_text_hint', lang)}"
        res = await self.send(chat_id, fallback, metadata=meta)
        if not res.success:
            self._restore_active_update_prompt(prompt_id, chat_id, prev_prompt)
        return res

    def _rollback_router_entry(self, store_attr: str, key: str, expected: Any) -> None:
        lock = getattr(self._action_router, "_lock", None)
        store = getattr(self._action_router, store_attr, None)
        if not isinstance(store, dict):
            return
        if lock is not None:
            with lock:
                if store.get(key) is expected:
                    store.pop(key, None)
        elif store.get(key) is expected:
            store.pop(key, None)

    def _snapshot_active_update_prompt(self) -> Any:
        lock = getattr(self._action_router, "_lock", None)
        if lock is not None:
            with lock:
                return getattr(self._action_router, "_active_update_prompt", None)
        return getattr(self._action_router, "_active_update_prompt", None)

    def _restore_active_update_prompt(self, prompt_id: str, chat_id: str, prev_prompt: Any) -> None:
        expected = (prompt_id, str(chat_id or "").strip())
        lock = getattr(self._action_router, "_lock", None)
        if lock is not None:
            with lock:
                if getattr(self._action_router, "_active_update_prompt", None) == expected:
                    self._action_router._active_update_prompt = prev_prompt
        elif getattr(self._action_router, "_active_update_prompt", None) == expected:
            self._action_router._active_update_prompt = prev_prompt

    @staticmethod
    def _build_caption_metadata(meta: Optional[dict[str, Any]]) -> dict[str, Any]:
        """Build a clean metadata dict for attachment captions (strips card_json/_runtime_footer/etc.)."""
        clean: dict[str, Any] = {
            "_skip_subagent_anchor": True,
            "_skip_footer_capture": True,
            "_skip_adopt": True,
        }
        if isinstance(meta, dict):
            for key in ("thread_id", "chat_type"):
                if meta.get(key) is not None:
                    clean[key] = meta[key]
        return clean

    async def send_image(
        self,
        chat_id: str,
        image_url: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None,
    ) -> SendResult:
        if not chat_id:
            return SendResult(success=False, error="chat_id is required")
        if self.transport is None:
            return SendResult(success=False, error="Feishu transport is not connected")
        try:
            data, _mime = await download_remote_bytes(image_url, max_bytes=MAX_FEISHU_IMAGE_BYTES)
            if len(data) > MAX_FEISHU_IMAGE_BYTES:
                return _make_send_result(
                    success=False,
                    error=f"Remote image exceeds Feishu 10 MB limit ({len(data) / (1024 * 1024):.1f} MB)",
                    error_kind="too_long",
                    retryable=False,
                )
            image_key = await upload_image_bytes(self.transport, data)
            if not image_key:
                return SendResult(success=False, error="Failed to upload remote image to Feishu")
            return await self._send_uploaded_image(chat_id, image_key, caption=caption, reply_to=reply_to, metadata=metadata)
        except Exception as exc:
            logger.warning("[feishu_card2] send_image failed: %s", exc)
            return _make_send_error_result(exc=exc)

    async def send_image_file(
        self,
        chat_id: str,
        image_path: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None,
        **kwargs: Any,
    ) -> SendResult:
        if not chat_id:
            return SendResult(success=False, error="chat_id is required")
        if self.transport is None:
            return SendResult(success=False, error="Feishu transport is not connected")
        path = Path(image_path)
        if not path.is_file():
            return SendResult(success=False, error=f"Image file not found: {image_path}")
        size_err = check_outbound_file_size(path, max_bytes=MAX_FEISHU_IMAGE_BYTES, label="image")
        if size_err:
            return _make_send_result(success=False, error=size_err, error_kind="too_long", retryable=False)
        try:
            data = await asyncio.to_thread(path.read_bytes)
            image_key = await upload_image_bytes(self.transport, data)
            if not image_key:
                return SendResult(success=False, error="Failed to upload image file to Feishu")
            return await self._send_uploaded_image(chat_id, image_key, caption=caption, reply_to=reply_to, metadata=metadata)
        except Exception as exc:
            logger.warning("[feishu_card2] send_image_file failed: %s", exc)
            return _make_send_error_result(exc=exc)

    async def _send_uploaded_image(
        self,
        chat_id: str,
        image_key: str,
        *,
        caption: Optional[str],
        reply_to: Optional[str],
        metadata: Optional[dict[str, Any]],
    ) -> SendResult:
        meta = metadata or {}
        thread_id = self.lookup_thread_for_reply(reply_to, meta.get("thread_id"))
        if caption and caption.strip():
            elements: list[dict[str, Any]] = [
                {"tag": "img", "element_id": "img_main", "img_key": image_key, "alt": {"tag": "plain_text", "content": caption[:80]}},
                {
                    "tag": "markdown",
                    "element_id": "md_caption",
                    "content": prepare_card_markdown(
                        caption.strip(), allow_mentions=False, escape_tags=True
                    )
                    or " ",
                },
            ]
            card = {
                "schema": "2.0",
                "config": {"width_mode": "fill", "update_multi": True},
                "body": {"elements": elements},
            }
            res = await self._dispatch_outbound(
                chat_id=chat_id,
                msg_type="interactive",
                content=json.dumps(card, ensure_ascii=False),
                reply_to=reply_to,
                reply_in_thread=bool(thread_id),
                thread_id=thread_id,
            )
            if res.ok:
                return SendResult(success=True, message_id=str(res.data.get("message_id") or ""), raw_response=res.data)

        res = await self._dispatch_outbound(
            chat_id=chat_id,
            msg_type="image",
            content=json.dumps({"image_key": image_key}, ensure_ascii=False),
            reply_to=reply_to,
            reply_in_thread=bool(thread_id),
            thread_id=thread_id,
        )
        if not res.ok:
            return _make_send_error_result(code=res.code, msg=res.msg)
        return SendResult(success=True, message_id=str(res.data.get("message_id") or ""), raw_response=res.data)

    async def send_document(
        self,
        chat_id: str,
        file_path: str,
        caption: Optional[str] = None,
        file_name: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None,
        **kwargs: Any,
    ) -> SendResult:
        if not chat_id:
            return SendResult(success=False, error="chat_id is required")
        if self.transport is None:
            return SendResult(success=False, error="Feishu transport is not connected")
        path = Path(file_path)
        if not path.is_file():
            return SendResult(success=False, error=f"Document not found: {file_path}")
        size_err = check_outbound_file_size(path, max_bytes=MAX_FEISHU_FILE_BYTES, label="file")
        if size_err:
            return _make_send_result(success=False, error=size_err, error_kind="too_long", retryable=False)
        try:
            data = await asyncio.to_thread(path.read_bytes)
            effective_name = file_name or path.name
            file_type = await asyncio.to_thread(map_feishu_file_type, path)
            file_key = await upload_file_bytes(
                self.transport,
                data,
                file_name=effective_name,
                file_type=file_type,
            )
            if not file_key:
                return SendResult(success=False, error="Failed to upload document to Feishu")
            meta = metadata or {}
            thread_id = self.lookup_thread_for_reply(reply_to, meta.get("thread_id"))
            res = await self._dispatch_outbound(
                chat_id=chat_id,
                msg_type="file",
                content=json.dumps({"file_key": file_key}, ensure_ascii=False),
                reply_to=reply_to,
                reply_in_thread=bool(thread_id),
                thread_id=thread_id,
            )
            if not res.ok:
                return _make_send_error_result(code=res.code, msg=res.msg)
            if caption and caption.strip():
                await self.send(
                    chat_id,
                    caption.strip(),
                    reply_to=reply_to,
                    metadata=self._build_caption_metadata(meta),
                )
            return SendResult(success=True, message_id=str(res.data.get("message_id") or ""), raw_response=res.data)
        except Exception as exc:
            logger.warning("[feishu_card2] send_document failed: %s", exc)
            return _make_send_error_result(exc=exc)

    async def send_voice(
        self,
        chat_id: str,
        audio_path: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None,
        **kwargs: Any,
    ) -> SendResult:
        if not chat_id or self.transport is None:
            return SendResult(success=False, error="Feishu transport is not ready")
        path = Path(audio_path)
        if not path.is_file():
            return SendResult(success=False, error=f"Audio file not found: {audio_path}")
        size_err = check_outbound_file_size(path, max_bytes=MAX_FEISHU_FILE_BYTES, label="audio")
        if size_err:
            return _make_send_result(success=False, error=size_err, error_kind="too_long", retryable=False)
        send_path = path
        cleanup_temp = False
        try:
            send_path, cleanup_temp = await asyncio.to_thread(prepare_opus_voice_file, path)
            out_size_err = check_outbound_file_size(send_path, max_bytes=MAX_FEISHU_FILE_BYTES, label="audio")
            if out_size_err:
                return _make_send_result(success=False, error=out_size_err, error_kind="too_long", retryable=False)
            duration_ms = await asyncio.to_thread(probe_media_duration_ms, send_path)
            data = await asyncio.to_thread(send_path.read_bytes)
            is_opus = (
                cleanup_temp
                or send_path.suffix.lower() == ".opus"
                or (send_path.suffix.lower() == ".ogg" and await asyncio.to_thread(is_ogg_opus_file, send_path))
            )
            file_type = "opus" if is_opus else "stream"
            upload_name = f"{path.stem}.opus" if file_type == "opus" else send_path.name
            file_key = await upload_file_bytes(
                self.transport,
                data,
                file_name=upload_name,
                file_type=file_type,
                duration_ms=duration_ms,
            )
            if not file_key:
                return SendResult(success=False, error="Failed to upload audio to Feishu")
            meta = metadata or {}
            thread_id = self.lookup_thread_for_reply(reply_to, meta.get("thread_id"))
            msg_type = "audio" if file_type == "opus" else "file"
            res = await self._dispatch_outbound(
                chat_id=chat_id,
                msg_type=msg_type,
                content=json.dumps({"file_key": file_key}, ensure_ascii=False),
                reply_to=reply_to,
                reply_in_thread=bool(thread_id),
                thread_id=thread_id,
            )
            if not res.ok and msg_type == "audio":
                logger.warning(
                    "[feishu_card2] Native audio send failed (code=%s msg=%s), falling back to file",
                    res.code,
                    res.msg,
                )
                res = await self._dispatch_outbound(
                    chat_id=chat_id,
                    msg_type="file",
                    content=json.dumps({"file_key": file_key}, ensure_ascii=False),
                    reply_to=reply_to,
                    reply_in_thread=bool(thread_id),
                    thread_id=thread_id,
                )
            if not res.ok:
                err_kind, retryable = _classify_feishu_send_error(res.code, res.msg)
                return _make_send_result(
                    success=False,
                    error=f"Feishu error {res.code}: {res.msg}",
                    error_kind=err_kind,
                    retryable=retryable,
                )
            if caption and caption.strip():
                await self.send(
                    chat_id,
                    caption.strip(),
                    reply_to=reply_to,
                    metadata=self._build_caption_metadata(meta),
                )
            return SendResult(success=True, message_id=str(res.data.get("message_id") or ""), raw_response=res.data)
        except Exception as exc:
            logger.warning("[feishu_card2] send_voice failed: %s", exc)
            return _make_send_error_result(exc=exc)
        finally:
            if cleanup_temp and send_path != path:
                try:
                    send_path.unlink(missing_ok=True)
                except OSError:
                    pass

    async def send_video(
        self,
        chat_id: str,
        video_path: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None,
        **kwargs: Any,
    ) -> SendResult:
        if not chat_id:
            return SendResult(success=False, error="chat_id is required")
        if self.transport is None:
            return SendResult(success=False, error="Feishu transport is not connected")
        path = Path(video_path)
        if not path.is_file():
            return SendResult(success=False, error=f"Video file not found: {video_path}")
        size_err = check_outbound_file_size(path, max_bytes=MAX_FEISHU_FILE_BYTES, label="video")
        if size_err:
            return _make_send_result(success=False, error=size_err, error_kind="too_long", retryable=False)
        if path.suffix.lower() != ".mp4":
            return await self.send_document(
                chat_id,
                video_path,
                caption=caption,
                reply_to=reply_to,
                metadata=metadata,
                **kwargs,
            )
        try:
            duration_ms = await asyncio.to_thread(probe_media_duration_ms, path)
            data = await asyncio.to_thread(path.read_bytes)
            file_key = await upload_file_bytes(
                self.transport,
                data,
                file_name=path.name,
                file_type="mp4",
                duration_ms=duration_ms,
            )
            if not file_key:
                return SendResult(success=False, error="Failed to upload video to Feishu")

            image_key: Optional[str] = None
            thumb_bytes = await asyncio.to_thread(extract_video_thumbnail_bytes, path)
            if thumb_bytes:
                image_key = await upload_image_bytes(self.transport, thumb_bytes)

            meta = metadata or {}
            thread_id = self.lookup_thread_for_reply(reply_to, meta.get("thread_id"))
            media_payload: dict[str, Any] = {"file_key": file_key}
            if image_key:
                media_payload["image_key"] = image_key
            res = await self._dispatch_outbound(
                chat_id=chat_id,
                msg_type="media",
                content=json.dumps(media_payload, ensure_ascii=False),
                reply_to=reply_to,
                reply_in_thread=bool(thread_id),
                thread_id=thread_id,
            )
            if not res.ok:
                logger.warning(
                    "[feishu_card2] Native video send failed (code=%s msg=%s), falling back to file",
                    res.code,
                    res.msg,
                )
                res = await self._dispatch_outbound(
                    chat_id=chat_id,
                    msg_type="file",
                    content=json.dumps({"file_key": file_key}, ensure_ascii=False),
                    reply_to=reply_to,
                    reply_in_thread=bool(thread_id),
                    thread_id=thread_id,
                )
            if not res.ok:
                err_kind, retryable = _classify_feishu_send_error(res.code, res.msg)
                return _make_send_result(
                    success=False,
                    error=f"Feishu error {res.code}: {res.msg}",
                    error_kind=err_kind,
                    retryable=retryable,
                )
            if caption and caption.strip():
                await self.send(
                    chat_id,
                    caption.strip(),
                    reply_to=reply_to,
                    metadata=self._build_caption_metadata(meta),
                )
            return SendResult(success=True, message_id=str(res.data.get("message_id") or ""), raw_response=res.data)
        except Exception as exc:
            logger.warning("[feishu_card2] send_video failed: %s", exc)
            return _make_send_error_result(exc=exc)

    def _on_card_action(self, data: Any) -> Any:
        resp = self._action_router.handle_action_sync(data)
        try:
            event = getattr(data, "event", None)
            action = getattr(event, "action", None)
            raw_val = getattr(action, "value", None)
            if isinstance(raw_val, str):
                try:
                    parsed_val = json.loads(raw_val)
                    val = parsed_val if isinstance(parsed_val, dict) else None
                except (ValueError, RecursionError):
                    val = None
            elif isinstance(raw_val, dict):
                val = raw_val
            else:
                val = None
            if (
                isinstance(val, dict)
                and val.get("hermes_route") == "approval"
                and getattr(resp, "card", None) is not None
            ):
                ctx = getattr(event, "context", None)
                chat_id = str(getattr(ctx, "open_chat_id", "") or "").strip()
                open_message_id = str(getattr(ctx, "open_message_id", "") or "").strip()
                thread_id = self.lookup_thread_for_reply(open_message_id) if open_message_id else None
                loop = self._main_loop
                try:
                    running = asyncio.get_running_loop()
                except RuntimeError:
                    running = None
                if loop is None:
                    loop = running
                if chat_id and loop is not None and not loop.is_closed():
                    coro = self._stream_manager.clear_approval_waiting_notice(chat_id, thread_id=thread_id)
                    try:
                        if running is loop:
                            loop.create_task(coro)
                        else:
                            asyncio.run_coroutine_threadsafe(coro, loop)
                    except Exception as sched_exc:
                        coro.close()
                        logger.debug("[feishu_card2] Failed scheduling approval notice clear: %s", sched_exc)
        except Exception as exc:
            logger.debug("[feishu_card2] Post-action approval notice clear failed: %s", exc)
        return resp
