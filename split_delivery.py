"""Outbound split-delivery structures, Feishu send-error classification, and dispatch intent."""

from __future__ import annotations

import dataclasses
from enum import Enum
from typing import Any, Optional

from gateway.platforms.base import SendResult

_SEND_RESULT_FIELDS = (
    {f.name for f in dataclasses.fields(SendResult)} if dataclasses.is_dataclass(SendResult) else set()
)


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
# How long the unsent tail of a partly delivered split reply is kept for a resume. Core retries inline within
# seconds and its delivery ledger within minutes; the cap bounds memory held by replies nobody asks for again.
_PARTIAL_DELIVERY_TTL_S = 3600.0
_PARTIAL_DELIVERY_MAX = 32
# Tail-only retries inside send() itself, for callers (cron delivery, notices) with no resume of their own.
_PARTIAL_INLINE_RETRY_DELAYS = (1.0, 2.0)
# Leads every "Recovered reply" marker core's delivery ledger prepends when it re-sends a final reply.
_LEDGER_MARKER_HEAD = "\u267b\ufe0f"


class _OutboundIntent(str, Enum):
    """Explicit priority-ordered outbound send intents (busy-ack MUST precede final adoption)."""

    RUNTIME_FOOTER = "runtime_footer"
    UNFLAGGED_FOOTER = "unflagged_footer"
    HEARTBEAT_NOTICE = "heartbeat_notice"
    BUSY_ACK_FOLD = "busy_ack_fold"
    PROGRESS_OVERLAY = "progress_overlay"
    INTERIM_BODY = "interim_body"
    ADOPT_FINAL_SEND = "adopt_final_send"
    EXPLICIT_CARD = "explicit_card"
    SPLIT_STATIC_CARD = "split_static_card"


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
            tok in lowered
            for tok in ("timeout", "timed out", "connection", "reset", "temporarily", "502", "503", "504")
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
