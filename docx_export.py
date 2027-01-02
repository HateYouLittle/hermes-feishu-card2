"""Opt-in Markdown -> Feishu Docx v1 exporter for overflowing long reports.

Uses the optional ``docx:document`` scope ONLY when ``docx_overflow_enabled`` is
explicitly enabled. Any API or permission error returns ``None`` so callers
seamlessly fall back to standard multi-card splitting.
"""

from __future__ import annotations

import logging
import re
from typing import Any, Optional
from urllib.parse import urlparse

from .card_budget import FENCE_LINE_RE, is_valid_fence_open

logger = logging.getLogger(__name__)

# Feishu Docx v1 block_type constants
_BLOCK_TEXT = 2
_BLOCK_HEADING_BASE = 2  # heading1=3 .. heading6=8
_BLOCK_BULLET = 12
_BLOCK_ORDERED = 13
_BLOCK_CODE = 14
_BLOCK_QUOTE = 15

_HEADING_LEVEL_RE = re.compile(r"^(#{1,6})\s+(.*)$")
_BULLET_LINE_RE = re.compile(r"^[ \t]*[-*+]\s+(.*)$")
_ORDERED_LINE_RE = re.compile(r"^[ \t]*\d+\.\s+(.*)$")
_QUOTE_LINE_RE = re.compile(r"^[ \t]*>\s?(.*)$")

_DOCX_BATCH_SIZE = 50
_DOCX_MAX_BLOCK_TEXT = 4000
_DOCX_DEFAULT_MAX_BLOCKS = 500
_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})


def _text_block(block_type: int, key: str, content: str, *, extra: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    body: dict[str, Any] = {
        "elements": [
            {
                "text_run": {
                    "content": (content or " ")[:_DOCX_MAX_BLOCK_TEXT],
                }
            }
        ]
    }
    if extra:
        body.update(extra)
    return {"block_type": block_type, key: body}


def markdown_to_docx_blocks_checked(
    markdown_text: str,
    *,
    max_blocks: int = _DOCX_DEFAULT_MAX_BLOCKS,
) -> tuple[list[dict[str, Any]], bool]:
    """Convert Markdown into Feishu Docx v1 blocks, returning ``(blocks, truncated)``.

    Never silently drops content: if input exceeds ``max_blocks``, ``truncated`` is True so
    callers can refuse partial export and fall back to multi-card splitting without data loss.
    """
    if not markdown_text or not markdown_text.strip():
        return [], False

    lines = markdown_text.replace("\r\n", "\n").replace("\r", "\n").splitlines()
    blocks: list[dict[str, Any]] = []
    truncated = False
    para_buf: list[str] = []
    in_fence = False
    fence_char = ""
    fence_len = 0
    code_buf: list[str] = []

    def _append_block(block: dict[str, Any]) -> bool:
        nonlocal truncated
        if len(blocks) >= max_blocks:
            truncated = True
            return False
        blocks.append(block)
        return True

    def _flush_para() -> None:
        nonlocal truncated
        if not para_buf:
            return
        text = "\n".join(para_buf).strip()
        para_buf.clear()
        if not text:
            return
        pos = 0
        while pos < len(text):
            if not _append_block(_text_block(_BLOCK_TEXT, "text", text[pos : pos + _DOCX_MAX_BLOCK_TEXT])):
                return
            pos += _DOCX_MAX_BLOCK_TEXT

    def _flush_code() -> None:
        nonlocal truncated
        if not code_buf:
            return
        code_text = "\n".join(code_buf)
        code_buf.clear()
        pos = 0
        while pos < len(code_text):
            if not _append_block(
                _text_block(
                    _BLOCK_CODE,
                    "code",
                    code_text[pos : pos + _DOCX_MAX_BLOCK_TEXT],
                    extra={"style": {"language": 1, "wrap": True}},
                )
            ):
                return
            pos += _DOCX_MAX_BLOCK_TEXT

    for line in lines:
        if truncated:
            break
        fm = FENCE_LINE_RE.match(line)
        if not in_fence and fm:
            _indent, marker, info = fm.groups()
            if is_valid_fence_open(marker, info):
                _flush_para()
                in_fence = True
                fence_char = marker[0]
                fence_len = len(marker)
                code_buf = []
                continue
        elif in_fence:
            if fm:
                _indent, marker, info = fm.groups()
                if marker[0] == fence_char and len(marker) >= fence_len and not info.strip():
                    in_fence = False
                    _flush_code()
                    continue
            code_buf.append(line)
            continue

        if not line.strip():
            _flush_para()
            continue

        hm = _HEADING_LEVEL_RE.match(line)
        if hm:
            _flush_para()
            level = min(6, len(hm.group(1)))
            heading_text = hm.group(2).strip()
            if heading_text:
                _append_block(_text_block(_BLOCK_HEADING_BASE + level, f"heading{level}", heading_text))
            continue

        bm = _BULLET_LINE_RE.match(line)
        if bm:
            _flush_para()
            _append_block(_text_block(_BLOCK_BULLET, "bullet", bm.group(1).strip()))
            continue

        om = _ORDERED_LINE_RE.match(line)
        if om:
            _flush_para()
            _append_block(_text_block(_BLOCK_ORDERED, "ordered", om.group(1).strip()))
            continue

        qm = _QUOTE_LINE_RE.match(line)
        if qm:
            _flush_para()
            _append_block(_text_block(_BLOCK_QUOTE, "quote", qm.group(1).strip()))
            continue

        para_buf.append(line)

    if in_fence and not truncated:
        _flush_code()
    if not truncated:
        _flush_para()
    return blocks, truncated


def markdown_to_docx_blocks(
    markdown_text: str,
    *,
    max_blocks: int = _DOCX_DEFAULT_MAX_BLOCKS,
) -> list[dict[str, Any]]:
    """Convert Markdown text into a bounded list of Feishu Docx v1 block dicts."""
    blocks, _truncated = markdown_to_docx_blocks_checked(markdown_text, max_blocks=max_blocks)
    return blocks


def _is_trusted_docx_url(url: str, domain: str = "feishu") -> bool:
    """Validate that a Docx URL uses HTTPS (or loopback) and belongs to Feishu/Lark/configured host."""
    try:
        parsed = urlparse(str(url or "").strip())
    except ValueError:
        return False
    scheme = (parsed.scheme or "").lower()
    host = (parsed.hostname or "").lower()
    if not host or parsed.username is not None or parsed.password is not None:
        return False
    if scheme != "https" and not (scheme == "http" and host in _LOOPBACK_HOSTS):
        return False
    if host in {"feishu.cn", "larksuite.com"} or host.endswith((".feishu.cn", ".larksuite.com")):
        return True
    dom = str(domain or "").strip().lower()
    if dom.startswith(("https://", "http://")):
        dom_host = (urlparse(dom).hostname or "").lower()
        if dom_host.startswith("open."):
            dom_host = dom_host[len("open.") :]
        if dom_host and (host == dom_host or host.endswith(f".{dom_host}")):
            return True
    return False


def build_docx_url(document_id: str, domain: str = "feishu") -> str:
    """Derive a browser-clickable Feishu/Lark Docx URL for ``document_id``."""
    doc_id = str(document_id or "").strip()
    dom = str(domain or "feishu").strip().lower()
    if dom == "lark":
        return f"https://larksuite.com/docx/{doc_id}"
    if dom.startswith(("https://", "http://")):
        parsed = urlparse(dom)
        host = parsed.netloc or "feishu.cn"
        hostname = (parsed.hostname or "").lower()
        if host.startswith("open."):
            host = host[len("open.") :]
        scheme = parsed.scheme if (parsed.scheme == "https" or hostname in _LOOPBACK_HOSTS) else "https"
        return f"{scheme}://{host}/docx/{doc_id}"
    return f"https://feishu.cn/docx/{doc_id}"


async def create_feishu_docx_from_markdown(
    transport: Any,
    *,
    title: str,
    markdown: str,
    domain: str = "feishu",
    folder_token: Optional[str] = None,
    max_blocks: int = _DOCX_DEFAULT_MAX_BLOCKS,
) -> Optional[dict[str, str]]:
    """Create a Feishu Docx document and populate it with Markdown blocks.

    Returns ``{"document_id": ..., "url": ...}`` on success, or ``None`` on any error
    or when the document exceeds ``max_blocks`` (zero silent truncation; caller falls back
    to multi-card splitting).
    """
    req_json = getattr(transport, "request_json", None)
    if not callable(req_json) or not markdown or not markdown.strip():
        return None

    blocks, truncated = markdown_to_docx_blocks_checked(markdown, max_blocks=max_blocks)
    if not blocks or truncated:
        if truncated:
            logger.warning(
                "[feishu_card2] Report exceeds Docx export block cap (%d); falling back to multi-card split to avoid truncation",
                max_blocks,
            )
        return None

    clean_title = " ".join(str(title or "Report").split()).strip()[:128] or "Report"
    create_body: dict[str, Any] = {"title": clean_title}
    if folder_token:
        create_body["folder_token"] = str(folder_token).strip()

    try:
        create_res = await req_json("POST", "/open-apis/docx/v1/documents", body=create_body)
    except Exception as exc:
        logger.warning("[feishu_card2] Docx document creation failed: %s", exc)
        return None

    if not getattr(create_res, "ok", False):
        logger.warning(
            "[feishu_card2] Docx document creation rejected code=%s msg=%s; falling back to multi-card split",
            getattr(create_res, "code", None),
            getattr(create_res, "msg", ""),
        )
        return None

    doc_obj = (create_res.data or {}).get("document") or create_res.data or {}
    document_id = str(doc_obj.get("document_id") or "").strip()
    if not document_id:
        logger.warning("[feishu_card2] Docx document creation returned empty document_id")
        return None

    for start in range(0, len(blocks), _DOCX_BATCH_SIZE):
        batch = blocks[start : start + _DOCX_BATCH_SIZE]
        try:
            append_res = await req_json(
                "POST",
                "/open-apis/docx/v1/documents/:document_id/blocks/:block_id/children",
                paths={"document_id": document_id, "block_id": document_id},
                body={"children": batch, "index": -1},
            )
        except Exception as exc:
            logger.warning(
                "[feishu_card2] Docx block append failed for %s: %s; falling back to multi-card split",
                document_id,
                exc,
            )
            return None
        if not getattr(append_res, "ok", False):
            logger.warning(
                "[feishu_card2] Docx block append rejected for %s code=%s msg=%s; falling back to multi-card split",
                document_id,
                getattr(append_res, "code", None),
                getattr(append_res, "msg", ""),
            )
            return None

    raw_url = str(doc_obj.get("url") or "").strip()
    doc_url = raw_url if (raw_url and _is_trusted_docx_url(raw_url, domain=domain)) else build_docx_url(document_id, domain=domain)
    return {"document_id": document_id, "url": doc_url}
