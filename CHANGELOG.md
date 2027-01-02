# Changelog

All notable changes to `feishu-card2` (`HateYouLittle/hermes-feishu-card2`) are documented in this file.

## [Unreleased]

## [0.3.0] - 2027-01-02

### Added
- **Self-check diagnostics (`doctor.py` / `run_doctor`)** (#40): Offline and live health diagnostics checking runtime deps, credentials/domain, access-control config sanity, card budget limits, `tenant_access_token`, `bot/v3/info`, and optional home-channel scope probing with actionable `99991672` missing-scope hints (EN/ZH & JSON).
- **Rollover continuation navigation & explicit degraded footers** (#40): Continuation cards (`part >= 2`) display a subtle `header.subtitle` navigation hint (`↑ Continued from Part N-1` / `↑ 接第 N-1 部分`) and best-effort chain reply anchors to the prior card's `om_` message ID in non-thread chats (falling back immediately to base `reply_to` on error); static/simplified fallbacks and `200860` panel condensation surface explicit grey footer notices (`EL_FOOTER_NOTE`).
- **Opt-in Feishu Docx overflow export (`docx_overflow_enabled`, default `false`)** (#40): Standalone/Cron reports exceeding a single card can optionally export full Markdown to a Feishu Docx (`docx_export.py`, optional `docx:document` scope, 500-block checked cap, trusted Feishu/Lark HTTPS URL validation) and deliver one summary card with an `open_url` button, falling back cleanly to multi-card splitting on any error or overflow.

### Changed & Refactored
- **Pooled async HTTP multipart uploads & CI** (#40): Added `.github/workflows/ci.yml` (`lint-and-manifest` + `unittest`), removed unused `pytest` dev deps from `pyproject.toml`, and migrated `media.py` image/file uploads to `FeishuTransport.upload_multipart(...)` on pooled `httpx` (bounded by per-loop `asyncio.Semaphore(3)`, eliminating the sync `_SDK_UPLOAD_LOCK` bottleneck while keeping SDK fallback for legacy mocks).
- **Restrained flat-module extraction & `O(N + K log N)` fence indexing** (#40): Extracted pure helpers into `stream_text.py`, `split_delivery.py`, and `inbound_gating.py` (100% re-exported for compatibility); introduced lazy `_FencePrefixIndex` (`bisect`), `SegmentView`, `LivePanelState`, explicit priority-ordered `_OutboundIntent`, public `card_budget` fence/table helpers + `find_duplicate_element_ids`, unified `_fit_card_to_budget`, and lazy callback replay helpers.
- **Refreshed v0.2.4+ media & docs** (#39): Updated README banner, screenshots, streaming GIF, and `streaming.enabled` documentation.

### Fixed & Hardened
- **Inline tool chips, completion notifications & hidden-panel busy-ack folding** (#35, #36, #37 by @Clarence-G): Snapped mid-stream inline tool chips to sentence/line boundaries without breaking order or markdown; resolved `completion_notify` requester from bound turn context so DM/non-reply turns still `@`; folded gateway busy-ack notices into the active card's grey footer slot when panels are hidden (`panels_position: "off"`).
- **Untrusted image URLs could exhaust gateway memory** (#38): Remote downloads follow redirects by hand without reading intermediate bodies, ask for `identity` encoding, bound single-layer `gzip`/`deflate` decompression to the byte cap while refusing stacked/unknown encodings, and share a 60s deadline.
- **Streamed replies** (#38): Long answers after a tool round are no longer shown twice; a failed final write sends only the unseen tail; a failed first card create no longer yields three messages; the thinking panel settles after finalize; the card table limit and code fences hold with `inline_tool_chips`; the completion notice waits for pending approval/clarify prompts; `streaming_mode` close is retried and panel writes back off.
- **Delivery, routing, stop button & callbacks** (#38): A partly delivered split reply resumes from the unsent part; messages of one conversation reach the host in arrival order; native `omt_` topic ids are never passed on; a rejected prompt card no longer loses its options; the clarify mention exemption is scoped to the asking topic; Stop button stops only the clicked card's turn and surfaces refused `/stop`; repeat clicks keep the settled card; cards from before a restart report "expired".
- **Gateway, merged forwards, cron & full-codebase audit hardening** (#38, `1658b86`): WebSocket thread keeps the profile scope under a multiplexed gateway; dropped long connections report degraded; message bodies cannot forge speaker lines; dropped attachments are reported on truncation; card and text fallback share one `uuid`; clarify options cut at 12 are announced; hardened P1/P2 edge cases across builder, stream, actions, routing, and transport.

### Verification
- `hermes plugins validate .`: 0 errors, 0 warnings.
- `python -m unittest discover -s tests`: **912/912** tests passing.
- `scripts/feishu_smoke.py --dry-run`: passing.

## [0.2.4] - 2026-12-31

### Added
- **Inline tool chips & eager card creation on first tool event** (#29 by @Clarence-G): Opt-in `inline_tool_chips` renders compact Card 2.0 `<text_tag>` tool status pills inline between interim narration blocks (`⚡` orange while running, `⚙️` neutral once settled, consecutive same-tool grouping `xN`, trailing `+N` overflow cap) and opens the streaming card immediately on the first tool call when panels are hidden or chips are enabled.
- **Panel visibility/width & card width controls** (#28 by @Clarence-G): `panels_position` now supports `"off"` to hide the thinking/tool collapsible panel entirely while decoupling tool recording, footer stats, and progress-overlay stripping from panel visibility; adds `panel_width` (`"full"` | `"auto"`) and `card_width_mode` (`"fill"` | `"default"` | `"compact"`).
- **Native zero-callback multi-select clarify checkers** (#32 by @Clarence-G): Replaces `multi_select_static` dropdowns with native Card 2.0 `checker` rows inside the top-level `form` (zero per-click callbacks, form-authoritative `multi_submit` verified against live Feishu client `action.form_value` booleans, shared option normalization/dedup preserving dict labels and true truncation totals, while remaining backward-compatible with legacy `multi_form` cards).
- **Low-privilege cached group sender display-name resolution** (#31 by @Clarence-G): Resolves human display names for shared-session `[sender]` labels via optional `im:chat.members:read` (`GET /open-apis/im/v1/chats/:chat_id/members`) strictly after mention-gating and `_is_inbound_fetch_authorized` (never DMs, never calls `contact:*`, single-flight coalescing, bounded 2048-entry LRU + per-chat membership sets + per-chat cooldown backoff, fail-open `unknown:<id>` fallback).
- **Chat-scoped trusted in-card `@Name` mentions** (#33 by @Clarence-G): Wires the bounded chat-scoped `mention_snapshot(chat_id=...)` resolver (1s throttled pure-memory lookup, disabled for DMs and unknown chats) into streaming prose rendering so model-authored `@Name` references render as real Feishu `<at id=ou_...></at>` mentions while skipping code blocks/spans, links, and emails, keeping untrusted `<at>`/`@all` neutralization intact, and cleaning card summaries before clipping.

### Fixed & Hardened
- **Tool state settlement by `tool_call_id`, neutral `settled` reconciliation & late-post upgrade** (#34 by @Clarence-G): Pairs tool start/end by `(tool_call_id, tool_name)` with idempotent replay handling, introduces neutral `settled` (`⚪` / neutral compact bar copy) after a 1.0s grace window on narration advance and at finalize boundaries (excluding background subagents), upgrades reconciled entries in place when late `post_tool_call` hooks arrive (blocking archived-ID ghost chips across rollovers), maps `blocked`/`timeout`/`cancelled`/`interrupted` statuses to `error`, and upgrades lifecycle hook failure logging to truncated, rate-limited `WARNING`.
- **Choice picker Markdown rendering & single-line sanitized headers** (#30 by @Clarence-G): Keeps core-authored Markdown rendered in non-model choice pickers and resolved cards while keeping `model` pickers fully escaped, introduces parity-safe bracket escaping and `allow_mentions=False` inside code spans, closes open code fences per field, and extracts a clean single-line `plain_text` header without leaking multiline syntax.

### Verification
- `hermes plugins validate .`: 0 errors, 0 warnings.
- `hermes plugins doctor . --ci`: 0 warnings (`0 tool(s), 13 hook(s)`).
- `python -m unittest discover -s tests -p "test_*.py"`: **722/722** tests passing.
- `scripts/feishu_smoke.py --dry-run`: passing.

## [0.2.3] - 2026-12-31

### Added
- **Inline custom-reply input on single-choice & open-ended clarify cards** (#26 by @Clarence-G): Single-choice clarify cards now render a top-level Card 2.0 `form` (`input[name=clarify_custom_text]` + `form_action_type="submit"` button with `behaviors[type=callback].value`) alongside option buttons, and open-ended questions (no choices) render the input form directly, so users can type and submit custom answers on the card without a chat-typing detour. Empty submissions keep the card open with a hint toast; legacy `mode="custom_text"` callbacks remain supported for previously sent cards.

### Fixed & Hardened
- **Untrusted card markdown sanitization & honest fallback delivery** (#27 by @Clarence-G): Neutralizes invalid/forged `<at>`/`<person>`/lark-md tags (zero-width opener breaking instead of literal `&lt;`, fail-closed on NUL bytes) and non-`img_vN_` image refs (linear-time fixed-point downgrade) across streaming, static, panel and interactive-prompt rendering; classifies 200570/100290 as non-retryable and restricts transient retries to HTTP 5xx; tries simplified cards before text fallback, sends only the undelivered remainder on partial simplified delivery (without duplicating already-delivered sub-chunks), and reports honest non-retryable failures with delivered IDs.
- **Interim assistant commentary folded into the live stream card** (#25 by @Clarence-G): Completed mid-turn commentary sent by Hermes core via `adapter.send(..., metadata={"_interim_send": True})` (typical of narration-heavy models that emit text alongside tool calls) is now appended in order to the active card's `md_body` instead of spawning one static card per iteration; `finalize=True` (including empty/`"✅"` terminal frames) clears interim parts and installs the authoritative final answer. Falls back to a real standalone send when no live card can accept it (including after rollover or once the accumulated interim cap is reached), excludes non-commentary `_interim_send` callers (`is_approval_prompt`, `non_conversational`, `_skip_adopt`, explicit cards, `expect_edits`) and progress-overlay blocks, holds `_card_lock` across IDLE lazy-create to prevent racing with finalize, and accounts for the interim prefix in rollover offset math so no body characters are dropped or recomposed at card boundaries.
- **Card 2.0 form submit buttons declare `behaviors` callback values** (#25, #26 by @Clarence-G): `form_action_type="submit"` buttons (multi-select clarify form, single-choice custom clarify form, vault code form) now declare `behaviors: [{"type": "callback", "value": ...}]` alongside legacy `value`. Without `behaviors`, Feishu returns `form_value` with empty `action.value`, causing form submissions to miss `hermes_route` dispatch and fall through to the generic inbound-message path (redirecting the active turn instead of resolving the prompt).

### Docs
- **Manifest & README permission help alignment**: Aligned `plugin.yaml` and `README.md` descriptions for DM-only `FEISHU_CARD2_ALLOW_ALL_USERS`, group `@mention` exemptions (`mention_free_chat_ids`), and `completion_notify` (per upstream catalog review on #175130); updated `docs/card-protocol-spec.md` for inline single-choice/open-ended clarify forms.

## [0.2.2] - 2026-12-23

### Added
- **Per-Group @Mention Exemption (`mention_free_chat_ids`)** (#16 by @Clarence-G, docs `97d31c6`): Adds a comma-separated group `chat_id` allowlist so designated group chats can bypass `require_mention_in_group` without disabling mention gating globally.
- **Native Stream Keep-Open Across Approval Boundaries** (#14 by @Clarence-G): Opts into keeping native CardKit streaming cards open across approval pauses so approval-resumed turns continue streaming in-place on the same card.

### Fixed & Hardened
- **Streaming Lifecycle, Session Ownership & Concurrency** (#13, #15, #17, #19, #20 by @Clarence-G; follow-ups `51d85f6`, `9be6410`): Keeps streaming cards bound to the Hermes session that opened them (including parked-slot race hardening and cold-start DM lookup), protects busy/approval-paused cards from premature pending-final closure (capped at 30m idle TTL), scopes transient CardKit transport retries strictly to idempotent `PUT`/`PATCH` writes with same-card `PATCH` rescue before static fallback, and hardens idle prune, rate-limit cooldown, and close races.
- **Outbound Delivery & Standalone Envelope** (#18, #21 by @Clarence-G): Returns a `success=True` envelope from `standalone_send` so Hermes core recognizes landed sends, and hardens standalone/adapter outbound paths against loss, oversize payloads, duplicate retries (`req_uuid` cache eviction on success), and missing timeout type diagnostics.
- **Inbound Media, Uploads & `merge_forward` Parsing** (#22 by @Clarence-G; follow-up `8046f47`): Hardens inbound media and `merge_forward` extraction, serializes synchronous SDK uploads, pre-checks `BytesIO` upload size limits, and hardens `_safe_filename` sanitization.
- **Interactive Card Callbacks & Rendering** (#23 by @Clarence-G): Hardens clarify, approval, and picker callbacks, escaping, result caching, and catalog Rule 9 compliance (no private Hermes core imports).
- **Adapter Inbound Admission, Connect Lifecycle & Config Parsing** (#24 by @Clarence-G; follow-up `9be6410`): Hardens inbound admission and authorization fallbacks, `allow_all_users` edge cases, clarify gating, connect lifecycle, and config parsing.

### Verification
- `hermes plugins validate .`: 0 errors, 0 warnings.
- `hermes plugins doctor . --ci`: 0 warnings (`0 tool(s), 13 hook(s)`).
- `python -m unittest discover -s tests -p "test_*.py"`: **509/509** tests passing.
- `scripts/feishu_smoke.py --dry-run`: passing.

---

## [0.2.1] - 2026-12-22

### Added
- **Optional Post-Card Completion Push (`completion_notify` & `completion_notify_min_seconds`)** (#8 by @Clarence-G): Opt-in (`false` by default) non-blocking completion text reply sent after a streaming card finalizes so Feishu clients trigger a push notification for long turns, with configurable minimum duration threshold (`0`–`86400`s), thread-aware `reply_in_thread`, `uuid5` deduplication, 8s timeout, and EN/ZH localization.
- **Configurable Thinking/Tool Panel Placement (`panels_position`)** (#10 by @Clarence-G): Supports `"top"` (default, above reply body) or `"bottom"` (below reply body, above footer stats and Stop button) across live insertions, `batch_update`, and rebuilt cards.
- **Live Background Subagent Badge in `footer_stats`** (#11 by @Clarence-G, follow-up `e819b50`): Seamlessly surfaces running background subagents in the existing grey card footer (`🔄 N background` / `🔄 N 个后台任务运行中`) and updates in-place to `✓ background done` / `✓ 后台任务已完成` once all background subagents complete—zero new config keys, single PATCH per transition, and omits the badge when synchronous subagents finish before card close.
- **MIT License**: Added `LICENSE` file to the repository root (`738d055`).

### Fixed
- **Older Hermes Hook Compatibility without Private Core Imports** (#8 by @Clarence-G, follow-up `31f0063`): Registers both `on_tool_start` and `pre_tool_call` (matching `plugin.yaml`'s 13 declared hooks with zero private core imports / zero catalog Rule 9 warnings) and deduplicates paired tool-start firings in `TurnContextRegistry`.
- **Canonical `om_` Thread Unification for Forum Topic Groups** (#9 by @Clarence-G, follow-up `31f0063`): Unifies topic-group root posts and replies under the canonical `om_` root message ID strictly after mention-gating and inbound authorization, preserves `thread_id=None` for plain quote-replies in non-forum groups, and avoids caching transient `get_chat_info` failures.
- **Turn-Level Concurrent Stream Isolation** (#12 by @Clarence-G): Isolates concurrent turns in the same chat/thread scope by `turn_id` ownership (`_turn_sessions` + `_claim_session_for_turn`) while preserving approval-resume rebinds, with full idle pruning and `close_all()` teardown.
- **Mid-Turn Busy-Ack Folding & Progress Overlay Cleanup** (`8a18ba9`, `b30c036`): Folds mid-turn busy-ack notices into active streaming cards, strips repeat-counted/bare terminal progress overlays, and retries transient CardKit 5xx responses.

### Verification
- `hermes plugins validate .`: 0 errors, 0 warnings.
- `hermes plugins doctor . --ci`: 0 warnings (`0 tool(s), 13 hook(s)`).
- `python -m unittest discover -s tests -p "test_*.py"`: **366/366** tests passing.

---

## [0.2.0] - 2026-12-20

### Added
- **Card 2.0 Interactive Flows**: Native `slash_confirm`, author-only `vault_code` password form, and `update_prompt` cards with restart recovery.
- **Responsive Layouts & Redesigned `/model` Picker**: Adaptive `flex_mode` (`bisect` / `flow` / `stretch`) button layouts and full-width `select_static` provider selector.
- **Stop Generation Button (`show_stop_button`)**: Right-aligned `■ Stop` / `■ 停止` button on active CardKit streaming cards with sender/message verification.
- **12 Lifecycle Hooks & Subagent Isolation**: Added `on_tool_start`, `subagent_start`, `subagent_stop`, `post_compaction`, `pre_approval_request`, `post_approval_response`, and `agent_loop_stopped` with in-place closed-card backfill.
- **Community PRs (#5 & #6 by @ysun0804)**: Default-on `Typing` / `CrossMark` processing-status reactions and card-footer runtime stats (`footer_stats` + `footer_capture_unflagged`).
- **Native Voice & Video Bubbles**: OGG/Opus voice transcoding with duration metadata, MP4 video bubbles with cover frames, and 10 MB image / 30 MB file pre-upload size guards.

### Security & Hardening
- Replaced global `lark_oapi` WS monkey-patching and `sys.__dict__` WS state with per-instance `_IsolatedLarkWsClient`.
- Completed R2–R4 security, concurrency, streaming rollover, and 28 KB card budget audits (323/323 unit tests passing).
