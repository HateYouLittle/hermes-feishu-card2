"""Pure stateless inbound parsing, thread-id normalization, and gateway notice classifiers."""

from __future__ import annotations

import json
import re
from typing import Any, Optional

from .i18n import HEARTBEAT_EXTRA_MARKERS
from .merge_forward import resolve_post_body

_VALID_REPLY_MSG_RE = re.compile(r"^om_[a-zA-Z0-9_]+$")
_OU_ID_FULL_RE = re.compile(r"ou_[A-Za-z0-9]{1,64}")
_MENTION_PLACEHOLDER_RE = re.compile(r"@_user_\d+\s*")
_QUOTED_TEXT_MAX_CHARS = 2000

# Plain-word answers core accepts to a blocking approval (its English and Chinese lists). Only used to let
# them skip the inbound queue, so a false positive merely delivers a short message early.
_BARE_APPROVAL_REPLIES = frozenset(
    "approve|yes|ok|okay|confirm|y|deny|no|reject|cancel|n|always|approve always|always approve|session|"
    "approve session|session approve|批准|是|好|确认|同意|可以|拒绝|否|不|取消|不行|👍|👎".split("|")
)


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
                    lang_code = str(elem.get("language") or "").strip()
                    code = str(elem.get("text") or elem.get("content") or "")
                    row_parts.append(f"\n```{lang_code}\n{code}\n```\n")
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
