# AGENTS.md — hermes-feishu-card2

Feishu/Lark Card JSON 2.0 streaming plugin for Hermes Agent (published in `NousResearch/hermes-agent` official plugin catalog).

## Architecture
- `adapter.py` — Inbound WS/webhook routing, mention gating, fail-closed auth, turn orchestration.
- `card_stream.py` & `card_builder.py` & `card_budget.py` — CardKit streaming, `300309` recovery via `cardElement.patch`, responsive `column_set` layouts, busy-ack folding.
- `card_actions.py` — Interactive approval/stop/model callbacks.
- `media.py` & `merge_forward.py` — Attachment download (root `message_id` for `merge_forward`, `card_msg_content_type=user_card_content`).
- `transport.py` & `turn_registry.py` — Isolated WS client subclassing & turn state tracking.
- `tests/` — Standard library `unittest` / `IsolatedAsyncioTestCase` suite (no `pytest`).

## Verification Commands
```bash
python3 -m unittest discover -s tests
```
- Before merging or publishing catalog PRs, also verify official catalog compliance (no private Hermes core imports, Rule 9).

## Model & Review Routing
- Architecture / streaming edge cases: `Gemini 4 Neon` (`high`).
- Routine fixes / unit tests: `Gemini 4 Neon` (`medium`).
- Always review external contributor PRs read-only first using `pr-auto-review` workflow before merging.

## Non-Negotiable Safety Rules
1. **Canonical `thread_id` contract**: `evt.source.thread_id` MUST stay `om_...` (NEVER `omt_...`). For `forum` topic root posts with no `root_id`, set `thread_id = message_id` after gating/auth.
2. **Fail-closed gating before REST**: NEVER call `get_chat_info` / `get_message` / media download before `require_mention_in_group` and `_is_inbound_fetch_authorized()` pass.
3. **No global SDK monkey-patching**: NEVER write shared state to `sys.__dict__` or monkey-patch `lark_oapi` module attributes. Use per-instance subclassing and a module-local `threading.Lock` around `asyncio.to_thread` sync SDK calls.
4. **Catalog Rule 9 & immutable tags**: NEVER import private Hermes internals (e.g. `hermes_cli.plugins.VALID_HOOKS`); NEVER force-push published release tags; disclose any new read scopes in `README.md`.
5. **Card 2.0 & `merge_forward` contracts**: Set explicit `flex_mode` + `width: "fill"` on button `column_set`s; pass root `message_id` when downloading `merge_forward` resources and `card_msg_content_type=user_card_content` when fetching Card 2.0 messages; fold busy-ack before `adopt_final_send()`.
6. **No unauthorized `git push` / release**: Verify tests and confirm with the user first.
