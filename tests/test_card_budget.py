"""Phase 2 unit tests for card_budget.py and card_builder.py."""

from __future__ import annotations

import importlib.util
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if "hermes_feishu_card2" not in sys.modules:
    spec = importlib.util.spec_from_file_location(
        "hermes_feishu_card2",
        ROOT / "__init__.py",
        submodule_search_locations=[str(ROOT)],
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules["hermes_feishu_card2"] = mod
    spec.loader.exec_module(mod)

from hermes_feishu_card2.card_budget import (  # noqa: E402
    count_card_elements,
    degrade_excess_tables,
    measure_card_envelope_bytes,
    sanitize_card_schema2,
    sanitize_code_fences,
    split_markdown_for_cards,
    validate_element_id,
)
from hermes_feishu_card2.card_builder import (  # noqa: E402
    build_cron_card,
    build_settings_payload,
    build_static_card,
    build_streaming_card,
    build_thinking_panel_element,
)


class TestCardBudgetAndBuilder(unittest.TestCase):
    def test_schema2_never_emits_wide_screen_mode_230099(self) -> None:
        card = sanitize_card_schema2(
            {
                "schema": "2.0",
                "config": {"wide_screen_mode": True},
                "body": {"elements": [{"tag": "markdown", "element_id": "md_body", "content": "hi"}]},
            }
        )
        self.assertNotIn("wide_screen_mode", card["config"])
        self.assertEqual(card["config"]["width_mode"], "fill")

        stream_card = build_streaming_card(body_text="hello")
        self.assertNotIn("wide_screen_mode", stream_card["config"])
        self.assertEqual(stream_card["config"]["width_mode"], "fill")
        # Must NOT contain an empty thinking_panel on simple Q&A
        elem_ids = [e.get("element_id") for e in stream_card["body"]["elements"]]
        self.assertNotIn("thinking_panel", elem_ids)
        self.assertEqual(elem_ids, ["status_placeholder", "md_body"])

    def test_element_id_validation_and_nesting_guards(self) -> None:
        self.assertEqual(validate_element_id("md_body_1"), "md_body_1")
        for bad in ("1bad", "bad-id", "a" * 21, ""):
            with self.assertRaises(ValueError):
                validate_element_id(bad)

        with self.assertRaises(ValueError):
            count_card_elements(
                {
                    "tag": "collapsible_panel",
                    "elements": [{"tag": "form", "element_id": "bad_form", "elements": []}],
                }
            )

    def test_code_fence_whitespace_sanitized(self) -> None:
        raw = "Text before\n  ```python   \n    x = 1\n  ```  \nText after"
        cleaned = sanitize_code_fences(raw)
        lines = cleaned.splitlines()
        self.assertEqual(lines[1], "```python")
        self.assertEqual(lines[2], "    x = 1")
        self.assertEqual(lines[3], "```")

    def test_table_cap_degrades_6th_table_11310(self) -> None:
        tables = []
        for idx in range(1, 8):
            tables.append(f"### T{idx}\n| ColA | ColB |\n| --- | --- |\n| v{idx} | ok |\n")
        doc = "\n".join(tables)
        degraded = degrade_excess_tables(doc, max_tables=5)
        self.assertEqual(degraded.count("| --- | --- |"), 5)
        self.assertEqual(degraded.count("```text"), 2)
        self.assertIn("-+-", degraded)

    def test_markdown_aware_split_closes_and_reopens_code_fence(self) -> None:
        code_lines = [f"line_{i} = 'abcdefghijklmnopqrstuvwxyz0123456789'" for i in range(160)]
        doc = "Intro\n\n```python\n" + "\n".join(code_lines) + "\n```\n\nConclusion."
        chunks = split_markdown_for_cards(doc, max_bytes=2200)
        self.assertGreater(len(chunks), 2)
        # Chunk containing beginning of code block must close the fence cleanly
        self.assertEqual(chunks[0].count("```") % 2, 0)
        # Middle code chunk must re-open with ```python and close cleanly
        self.assertTrue(chunks[1].startswith("```python\n"))
        self.assertEqual(chunks[1].count("```") % 2, 0)

    def test_settings_payload_always_has_non_empty_summary_99992402(self) -> None:
        payload = json.loads(build_settings_payload(streaming_mode=False, summary="   \n  "))
        self.assertFalse(payload["config"]["streaming_mode"])
        self.assertNotIn("summary", payload)
        self.assertTrue(payload["config"]["summary"]["content"])

        rich = json.loads(build_settings_payload(streaming_mode=False, summary="## **已完成** [报告](https://example.com) `SELECT 1`"))
        self.assertEqual(rich["config"]["summary"]["content"], "已完成 报告 SELECT 1")

    def test_thinking_panel_and_cron_card_shapes(self) -> None:
        panel = build_thinking_panel_element(thinking_text="Step 1", tools_text="- ⏳ `read_file`")
        self.assertEqual(panel["tag"], "collapsible_panel")
        self.assertEqual(panel["element_id"], "thinking_panel")

        cron = build_cron_card("Daily Digest", "All good", status="success", timestamp="2026-12-01 09:00")
        self.assertEqual(cron["header"]["template"], "green")
        self.assertLess(measure_card_envelope_bytes(cron), 28 * 1024)
        build_static_card("hello")


if __name__ == "__main__":
    unittest.main()
