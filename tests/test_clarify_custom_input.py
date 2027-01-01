"""Tests: clarify (AskUser) cards provide an inline custom-text input box for single-choice
and open-ended prompts, with direct form-submit resolution (no chat-typing detour).
"""
from __future__ import annotations

import json
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_card_actions as _tca  # noqa: E402  (also registers hermes_feishu_card2 in sys.modules)

_make_card_trigger = _tca._make_card_trigger
_iter_card_buttons = _tca._iter_card_buttons

from hermes_feishu_card2.card_builder import build_clarify_card  # noqa: E402


def _top_level_forms(card: dict) -> list[dict]:
    return [e for e in card.get("body", {}).get("elements", []) if e.get("tag") == "form"]


def _form_inputs(form: dict) -> list[dict]:
    out = []

    def walk(node):
        if isinstance(node, dict):
            if node.get("tag") == "input":
                out.append(node)
            for v in node.values():
                walk(v)
        elif isinstance(node, list):
            for v in node:
                walk(v)

    walk(form)
    return out


def _form_buttons(form: dict) -> list[dict]:
    return list(_iter_card_buttons(form))


class ClarifyInlineCustomInputTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        # Reuse the same adapter factory as existing Phase 3 card tests
        self._harness = _tca.TestInteractiveCardsPhase3()

    def _adapter(self):
        return self._harness._build_adapter()

    def test_single_choice_card_has_top_level_custom_input_form_and_keeps_option_buttons(self):
        card = build_clarify_card("clr_c1", "选择主题", ["蓝色", "绿色"], multi_select=False, lang="zh")
        forms = _top_level_forms(card)
        tags = [e["tag"] for e in card["body"]["elements"]]
        self.assertEqual(len(forms), 1, f"expected one top-level form, got tags: {tags}")

        inputs = _form_inputs(forms[0])
        names = [i.get("name") for i in inputs]
        self.assertIn("clarify_custom_text", names, "form must contain custom input")

        fbuttons = _form_buttons(forms[0])
        submits = [
            b for b in fbuttons
            if b.get("form_action_type") == "submit"
            and (b.get("value") or {}).get("hermes_route") == "clarify"
            and (b.get("value") or {}).get("mode") == "single_custom_form"
        ]
        self.assertEqual(len(submits), 1, f"expected submit with single_custom_form, got {fbuttons}")

        # Option buttons still present & clickable in 1 click
        modes = [(b.get("value") or {}).get("mode") for b in _iter_card_buttons(card)]
        self.assertIn("single", modes, "single-choice option buttons must still be present")

    def test_new_single_card_drops_only_chat_typing_detour_button(self):
        card = build_clarify_card("clr_c2", "Pick", ["A", "B"], multi_select=False, lang="zh")
        modes = [(b.get("value") or {}).get("mode") for b in _iter_card_buttons(card)]
        self.assertNotIn("custom_text", modes, "new cards must not show the detour-to-chat custom button")

    def test_open_ended_question_without_choices_renders_direct_input_box(self):
        for ch in (None, []):
            with self.subTest(choices=ch):
                card = build_clarify_card("clr_open", "请补充细节", ch, multi_select=False, lang="zh")
                forms = _top_level_forms(card)
                self.assertEqual(len(forms), 1)
                self.assertTrue(_form_inputs(forms[0]))
                modes = [(b.get("value") or {}).get("mode") for b in _iter_card_buttons(card)]
                self.assertNotIn("single", modes)
                self.assertIn("single_custom_form", modes)

    def test_multi_select_form_still_works_as_before(self):
        card = build_clarify_card("clr_m", "多选", ["A", "B"], multi_select=True, lang="zh")
        forms = _top_level_forms(card)
        self.assertEqual(len(forms), 1)
        tags = [e.get("tag") for e in forms[0].get("elements", [])]
        self.assertNotIn("multi_select_static", tags)
        self.assertIn("button", tags)
        self.assertIn("input", tags)

    async def test_single_custom_form_submit_resolves_exact_custom_string(self):
        adapter, _tr = self._adapter()
        await adapter.send_clarify("oc_group_1", "想要什么颜色？", ["红", "蓝"], "clr_s1", "sess_1")

        # Extract submit button value from a freshly built card to prove UI->callback contract
        card = build_clarify_card("clr_s1", "想要什么颜色？", ["红", "蓝"], multi_select=False, lang="zh")
        form = _top_level_forms(card)[0]
        submit_val = _form_buttons(form)[-1]["value"]

        pending = types.SimpleNamespace(question="想要什么颜色？")
        with (
            patch("hermes_feishu_card2.card_actions.clarify_refusal", return_value=None),
            patch("hermes_feishu_card2.card_actions.get_pending", return_value=pending),
            patch("hermes_feishu_card2.card_actions.resolve_gateway_clarify", return_value=True) as mock_res,
        ):
            ev = _make_card_trigger(
                action_value=submit_val,
                form_value={"clarify_custom_text": "我想要青柠色，带一点渐变"},
            )
            resp = adapter._on_card_action(ev)
            mock_res.assert_called_once_with("clr_s1", "我想要青柠色，带一点渐变")
            self.assertIsNotNone(resp.card)
            card_text = json.dumps(resp.card.data, ensure_ascii=False)
            self.assertIn("我想要青柠色，带一点渐变", card_text)
            self.assertIsNotNone(resp.toast)

    async def test_single_custom_form_empty_input_keeps_card_open_and_does_not_resolve(self):
        adapter, _tr = self._adapter()
        await adapter.send_clarify("oc_group_1", "补充一下？", ["A"], "clr_s2", "sess_2")

        card = build_clarify_card("clr_s2", "补充一下？", ["A"], multi_select=False, lang="zh")
        submit_val = _form_buttons(_top_level_forms(card)[0])[-1]["value"]

        pending = types.SimpleNamespace(question="补充一下？")
        with (
            patch("hermes_feishu_card2.card_actions.clarify_refusal", return_value=None),
            patch("hermes_feishu_card2.card_actions.get_pending", return_value=pending),
            patch("hermes_feishu_card2.card_actions.mark_awaiting_text") as mock_await,
            patch("hermes_feishu_card2.card_actions.resolve_gateway_clarify") as mock_res,
        ):
            for fv in ({}, {"clarify_custom_text": "   "}):
                ev = _make_card_trigger(action_value=submit_val, form_value=fv)
                resp = adapter._on_card_action(ev)
                self.assertIsNone(resp.card, "empty input must not close the card")
                self.assertIsNotNone(resp.toast, "empty input should show a hint toast")
            mock_res.assert_not_called()
            mock_await.assert_not_called()

    def test_single_custom_form_submit_declares_behaviors_callback_value(self):
        """Card 2.0 form submit buttons only echo action.value via behaviors."""
        card = build_clarify_card("cid_b", "选哪个？", ["A", "B"], multi_select=False, lang="zh")
        submits = [
            el for el in card["body"]["elements"][-1]["elements"]
            if el.get("tag") == "button" and el.get("form_action_type") == "submit"
        ]
        self.assertEqual(len(submits), 1)
        btn = submits[0]
        cbs = [b for b in (btn.get("behaviors") or []) if isinstance(b, dict) and b.get("type") == "callback"]
        self.assertEqual(len(cbs), 1, f"submit button missing behaviors callback: {btn}")
        self.assertEqual(cbs[0]["value"], btn["value"])
        self.assertEqual(cbs[0]["value"]["hermes_route"], "clarify")
        self.assertEqual(cbs[0]["value"]["mode"], "single_custom_form")


class SingleChoiceTruncationNoticeTest(unittest.TestCase):
    def test_more_than_twelve_choices_are_announced(self):
        def markdown(count, lang):
            card = build_clarify_card("clr_many", "Pick", [f"opt {i}" for i in range(count)], lang=lang)
            return "\n".join(el["content"] for el in card["body"]["elements"] if el.get("tag") == "markdown")

        self.assertIn("Showing first 12 of 15 options", markdown(15, "en"))
        self.assertIn("共 15 项，当前展示前 12 项", markdown(15, "zh"))
        self.assertNotIn("12", markdown(12, "en"))


if __name__ == "__main__":
    unittest.main()
