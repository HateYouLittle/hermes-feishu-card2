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
_DOCX_DEFAULT_MAX_BLOCKS = 200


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


def markdown_to_docx_blocks(
    markdown_text: str,
    *,
    max_blocks: int = _DOCX_DEFAULT_MAX_BLOCKS,
) -> list[dict[str, Any]]:
    """Convert Markdown text into a bounded list of Feishu Docx v1 block dicts."""
    if not markdown_text or not markdown_text.strip():
        return []

    lines = markdown_text.replace("\r\n", "\n").replace("\r", "\n").splitlines()
    blocks: list[dict[str, Any]] = []
    para_buf: list[str] = []
    in_fence = False
    fence_char = ""
    fence_len = 0
    code_buf: list[str] = []

    def _flush_para() -> None:
        if not para_buf or len(blocks) >= max_blocks:
            para_buf.clear()
            return
        text = "\n".join(para_buf).strip()
        para_buf.clear()
        if not text:
            return
        # Split oversized paragraphs so each text_run stays within Docx limits.
        pos = 0
        while pos < len(text) and len(blocks) < max_blocks:
            blocks.append(_text_block(_BLOCK_TEXT, "text", text[pos : pos + _DOCX_MAX_BLOCK_TEXT]))
            pos += _DOCX_MAX_BLOCK_TEXT

    def _flush_code() -> None:
        if not code_buf or len(blocks) >= max_blocks:
            code_buf.clear()
            return
        code_text = "\n".join(code_buf)
        code_buf.clear()
        pos = 0
        while pos < len(code_text) and len(blocks) < max_blocks:
            blocks.append(
                _text_block(
                    _BLOCK_CODE,
                    "code",
                    code_text[pos : pos + _DOCX_MAX_BLOCK_TEXT],
                    extra={"style": {"language": 1, "wrap": True}},
                )
            )
            pos += _DOCX_MAX_BLOCK_TEXT

    for line in lines:
        if len(blocks) >= max_blocks:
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
            if heading_text and len(blocks) < max_blocks:
                blocks.append(_text_block(_BLOCK_HEADING_BASE + level, f"heading{level}", heading_text))
            continue

        bm = _BULLET_LINE_RE.match(line)
        if bm:
            _flush_para()
            if len(blocks) < max_blocks:
                blocks.append(_text_block(_BLOCK_BULLET, "bullet", bm.group(1).strip()))
            continue

        om = _ORDERED_LINE_RE.match(line)
        if om:
            _flush_para()
            if len(blocks) < max_blocks:
                blocks.append(_text_block(_BLOCK_ORDERED, "ordered", om.group(1).strip()))
            continue

        qm = _QUOTE_LINE_RE.match(line)
        if qm:
            _flush_para()
            if len(blocks) < max_blocks:
                blocks.append(_text_block(_BLOCK_QUOTE, "quote", qm.group(1).strip()))
            continue

        para_buf.append(line)

    if in_fence:
        _flush_code()
    _flush_para()
    return blocks[:max_blocks]


def build_docx_url(document_id: str, domain: str = "feishu") -> str:
    """Derive a browser-clickable Feishu/Lark Docx URL for ``document_id``."""
    doc_id = str(document_id or "").strip()
    dom = str(domain or "feishu").strip().lower()
    if dom == "lark":
        return f"https://larksuite.com/docx/{doc_id}"
    if dom.startswith(("https://", "http://")):
        parsed = urlparse(dom)
        host = parsed.netloc or "feishu.cn"
        if host.startswith("open."):
            host = host[len("open.") :]
        scheme = parsed.scheme or "https"
        return f"{scheme}://{host}/docx/{doc_id}"
    return f"https://feishu.cn/docx/{doc_id}"


async def create_feishu_docx_from_markdown(
    transport: Any,
    *,
    title: str,
    markdown: str,
    domain: str = "feishu",
    folder_token: Optional[str] = None,
) -> Optional[dict[str, str]]:
    """Create a Feishu Docx document and populate it with Markdown blocks.

    Returns ``{"document_id": ..., "url": ...}`` on success, or ``None`` on any error
    (e.g. missing ``docx:document`` scope) so the caller can fall back to multi-card split.
    """
    req_json = getattr(transport, "request_json", None)
    if not callable(req_json) or not markdown or not markdown.strip():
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

    blocks = markdown_to_docx_blocks(markdown)
    for start in range(0, len(blocks), _DOCX_BATCH_SIZE):
        batch = blocks[start : start + _DOCX_BATCH_SIZE]
        try:
            append_res = await req_json(
                "POST",
                f"/open-apis/docx/v1/documents/{document_id}/blocks/{document_id}/children",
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

    doc_url = str(doc_obj.get("url") or "").strip() or build_docx_url(document_id, domain=domain)
    return {"document_id": document_id, "url": doc_url}
