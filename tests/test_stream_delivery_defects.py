"""Regression tests for stream delivery defects (duplicates, lost text, stale card state)."""
from __future__ import annotations

import asyncio
import os
import re
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _env_isolation import clear_hermes_session_env  # noqa: E402
from agent.i18n import t as host_t  # noqa: E402
from _stream_harness import (  # noqa: E402
    CREATE,
    PATCH_ELEMENT,
    POST_ELEMENTS,
    PUT_CONTENT,
    SETTINGS,
    ServerTransport,
    Turn,
    make_adapter,
    make_session,
)
from hermes_feishu_card2 import card_stream  # noqa: E402
from hermes_feishu_card2.turn_registry import dispatch_lifecycle_hook  # noqa: E402


def _lines(count: int) -> str:
    return "".join("item%05d is explained in this line.\n" % i for i in range(count))


def _items(transport) -> list[str]:
    return [m for text in transport.visible() for m in re.findall(r"item\d{5}", text)]


class _Base(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        clear_hermes_session_env(self)


class LongAnswerAfterToolRoundTest(_Base):
    async def _run(self, preamble: str | None) -> list[str]:
        adapter, transport = await make_adapter(self)
        turn = Turn(adapter)
        await turn.settle()
        if preamble:
            turn.consumer.on_delta(preamble)
            await turn.settle(0.3)
        turn.consumer.on_delta(None)  # tool boundary
        answer = _lines(1100)
        # The host prepends "\n\n" to the first delta after a tool round and strips the final.
        stream = "\n\n" + answer
        for i in range(0, len(stream), 2000):
            turn.consumer.on_delta(stream[i : i + 2000])
            await asyncio.sleep(0.02)
        await turn.settle(0.5)
        await turn.finish(answer.strip())
        return _items(transport)

    async def test_preamble_then_tool_does_not_repeat_the_answer(self):
        shown = await self._run("Let me look first.")
        self.assertEqual(len(set(shown)), 1100)
        self.assertEqual(len(shown), 1100, "answer text repeated across cards")

    async def test_tool_round_without_preamble_does_not_repeat_the_answer(self):
        shown = await self._run(None)
        self.assertEqual(len(set(shown)), 1100)
        self.assertEqual(len(shown), 1100, "answer text repeated across cards")

    async def test_answer_joined_to_the_preamble_without_a_break(self):
        adapter, transport = await make_adapter(self)
        turn = Turn(adapter)
        await turn.settle()
        turn.consumer.on_delta("Let me look first.")
        await turn.settle(0.3)
        turn.consumer.on_delta(None)
        answer = _lines(1100)
        turn.consumer.on_delta(answer)
        await turn.settle(0.5)
        await turn.finish(answer.strip())
        shown = _items(transport)
        self.assertEqual(len(shown), 1100, "answer text repeated across cards")

    async def test_final_carrying_text_the_stream_never_showed_appends_only_the_tail(self):
        adapter, transport = await make_adapter(self)
        turn = Turn(adapter)
        await turn.settle()
        turn.consumer.on_delta("Let me look first.")
        await turn.settle(0.3)
        turn.consumer.on_delta(None)
        answer = _lines(1100)
        turn.consumer.on_delta("\n\n" + answer)
        await turn.settle(0.5)
        await turn.finish(answer + "\nverifier: item99999 checked.")
        shown = _items(transport)
        self.assertEqual(len(shown), len(set(shown)))
        self.assertEqual(len(set(shown)), 1101)


class FinalWriteFailureTest(_Base):
    """A rejected final write degrades to a static send; shown text must not be sent again."""

    async def _run(self, *, preamble: bool, chips: bool, code: int = 230099):
        adapter, transport = await make_adapter(
            self, inline_tool_chips=chips, show_thinking=False, footer_stats=False
        )
        turn = Turn(adapter)
        await turn.settle()
        if preamble:
            turn.consumer.on_delta("PREAMBLE text.")
            await turn.settle(0.3)
        else:
            turn.consumer.on_delta("ANSWER-P0.")
            await turn.settle(0.3)
        await turn.session.record_tool_start("terminal", {"command": "ls"})
        await turn.session.record_tool_end("terminal")
        turn.consumer.on_delta(None)
        turn.consumer.on_delta("\n\nANSWER-P1 already visible.")
        await turn.settle(0.5)
        self.assertIn("ANSWER-P1", transport.body("c1"))
        if code == 200850:
            # Only this card is dead: the PUT, its retry after reopening, and the PATCH rescue.
            transport.fail[PUT_CONTENT] = [code, code]
            transport.fail[PATCH_ELEMENT] = [code]
        else:
            transport.fail[PUT_CONTENT] = code
        await turn.finish("ANSWER-P1 already visible.\n\nANSWER-P2 is new.")
        return transport

    def _assert_each_once(self, transport, *markers):
        everything = "\n".join(transport.visible())
        for marker in markers:
            self.assertEqual(everything.count(marker), 1, f"{marker}: {transport.visible()}")

    async def test_preamble_then_tool_sends_only_the_unseen_tail(self):
        transport = await self._run(preamble=True, chips=False)
        self._assert_each_once(transport, "ANSWER-P1", "ANSWER-P2")

    async def test_inline_chips_send_only_the_unseen_tail(self):
        for preamble in (True, False):
            with self.subTest(preamble=preamble):
                transport = await self._run(preamble=preamble, chips=True)
                self._assert_each_once(transport, "ANSWER-P1", "ANSWER-P2")

    async def test_answer_joined_to_the_preamble_sends_only_the_unseen_tail(self):
        adapter, transport = await make_adapter(self, show_thinking=False, footer_stats=False)
        turn = Turn(adapter)
        await turn.settle()
        turn.consumer.on_delta("PREAMBLE text. ")
        await turn.settle(0.3)
        turn.consumer.on_delta(None)
        turn.consumer.on_delta("ANSWER-P1 already visible.")
        await turn.settle(0.5)
        transport.fail[PUT_CONTENT] = 230099
        await turn.finish("ANSWER-P1 already visible.\n\nANSWER-P2 is new.")
        self._assert_each_once(transport, "ANSWER-P1", "ANSWER-P2")

    async def test_stream_timeout_rollover_does_not_drop_the_new_tail(self):
        transport = await self._run(preamble=True, chips=False, code=200850)
        self.assertIn("ANSWER-P2", "\n".join(transport.visible()))


class CardCreateFailureTest(_Base):
    """One failed card.create must not leave the session stuck in CREATING."""

    async def test_failed_commentary_card_does_not_produce_a_partial_message(self):
        adapter, transport = await make_adapter(self)
        transport.fail[CREATE] = [99991400]
        turn = Turn(adapter)
        await turn.settle()
        turn.consumer.on_commentary("Let me check the logs.")
        await turn.settle(0.3)
        turn.consumer.on_delta("ANSWER part one. ")
        await turn.settle(0.3)
        turn.consumer.on_delta("ANSWER part two.")
        await turn.settle(0.3)
        await turn.finish("ANSWER part one. ANSWER part two.")
        shown = [text for text in transport.visible() if "ANSWER" in text]
        self.assertEqual(shown, ["ANSWER part one. ANSWER part two."], transport.visible())
        self.assertEqual("\n".join(transport.visible()).count("Let me check the logs."), 1)

    async def test_frame_waiting_on_a_failing_create_is_not_reported_as_failed(self):
        adapter, transport = await make_adapter(self)
        transport.fail[CREATE] = [99991400]
        transport.delay[CREATE] = 0.2
        session = make_session(transport)
        self.addCleanup(session._cancel_timers)
        interim = asyncio.create_task(session.append_interim_body("Checking."))
        await asyncio.sleep(0.05)
        self.assertTrue(await session.handle_frame("ANSWER part one."))
        self.assertFalse(await interim)


class PanelRequestInFlightAtFinalizeTest(_Base):
    async def test_finalize_does_not_cancel_a_panel_insert_already_sent(self):
        adapter, transport = await make_adapter(self, panel_throttle_ms=100)
        turn = Turn(adapter)
        await turn.settle()
        turn.consumer.on_delta("hello")
        await turn.settle(0.3)
        session = turn.session
        transport.delay[POST_ELEMENTS] = 0.5
        async with session._card_lock:  # a body write holds the card: the panel goes to its timer
            await session.append_thinking_delta("thinking...")
        for _ in range(200):
            if any(kind == POST_ELEMENTS for kind, _eid in transport.calls):
                break
            await asyncio.sleep(0.01)
        await turn.finish("hello world")
        panel = transport.cards["c1"]["els"]["thinking_panel"]
        self.assertFalse(panel["expanded"], panel["header"]["title"]["content"])


def _tables(first: int, last: int) -> str:
    return "".join(f"Table {i}.\n\n| a | b |\n|---|---|\n| {i} | x |\n\n" for i in range(first, last))


def _fenced_chips(body: str) -> list[str]:
    """Chip rows that ended up inside a code block (rendered as literal tags)."""
    inside, leaked = False, []
    for line in body.split("\n"):
        if line.startswith("```"):
            inside = not inside
        elif inside and "<text_tag" in line:
            leaked.append(line)
    return leaked


class InlineChipMarkdownTest(_Base):
    """``inline_tool_chips`` splits the body into segments; card-wide rules must still hold."""

    async def _turn(self, **settings):
        adapter, transport = await make_adapter(
            self, inline_tool_chips=True, show_thinking=False, footer_stats=False, **settings
        )
        turn = Turn(adapter)
        await turn.settle()
        return turn, transport

    async def _tool(self, turn):
        await turn.session.record_tool_start("terminal", {"command": "ls"})
        await turn.session.record_tool_end("terminal")
        turn.consumer.on_delta(None)
        await turn.settle(0.3)

    async def test_table_limit_applies_to_the_whole_card(self):
        turn, transport = await self._turn()
        turn.consumer.on_delta(_tables(0, 4))
        await turn.settle(0.3)
        await self._tool(turn)
        turn.consumer.on_delta("\n\n" + _tables(4, 8))
        await turn.settle(0.5)
        body = transport.body("c1")
        self.assertIn("<text_tag", body)
        self.assertEqual(len(re.findall(r"(?m)^\|---\|---\|$", body)), 5, body)
        turn.consumer.finish(None)
        await asyncio.wait_for(turn.task, 10)


_CODE = "".join("x = %d\n" % i for i in range(700))


def _code_outside_fence(body: str) -> list[str]:
    inside, outside = False, []
    for line in body.split("\n"):
        if line.startswith("```"):
            inside = not inside
        elif not inside and line.startswith("x = "):
            outside.append(line)
    return outside


class InlineChipFenceTest(_Base):
    def _session(self, **kwargs):
        transport = ServerTransport()
        session = make_session(
            transport, inline_tool_chips=True, show_thinking=False, show_tool_timeline=False,
            footer_stats=False, **kwargs,
        )
        self.addCleanup(session._cancel_timers)
        return session, transport

    async def _tool(self, session):
        await session.record_tool_start("terminal", {"command": "ls"})
        await session.record_tool_end("terminal")
        await asyncio.sleep(0.2)

    def _assert_clean(self, transport):
        live = f"c{len(transport.cards)}"
        for card_id in transport.cards:
            body = transport.body(card_id)
            if card_id != live:  # sealed cards are never written again
                self.assertEqual(body.count("```") % 2, 0, f"{card_id} unbalanced: {body[-200:]!r}")
            self.assertEqual(_fenced_chips(body), [], card_id)
            self.assertEqual(_code_outside_fence(body), [], card_id)

    async def test_rollover_after_a_tool_keeps_the_head_card_fence_closed(self):
        session, transport = self._session(max_card_bytes=5000)
        await session.handle_frame("Let me check.\n\n")
        await self._tool(session)
        await session.handle_frame("Let me check.\n\nScript:\n\n```python\n" + _CODE)
        await asyncio.sleep(0.2)
        self.assertGreater(len(transport.cards), 1)
        self._assert_clean(transport)

    async def test_tool_inside_an_open_fence_stays_outside_the_code_block(self):
        for size in (5000, 28000):
            with self.subTest(max_card_bytes=size):
                session, transport = self._session(max_card_bytes=size)
                await session.handle_frame("Script:\n\n```python\nx = 1\n")
                await self._tool(session)
                await session.handle_frame("Script:\n\n```python\nx = 1\n" + _CODE[:6000])
                await asyncio.sleep(0.2)
                for card_id in transport.cards:
                    self.assertEqual(_fenced_chips(transport.body(card_id)), [], card_id)
                    self.assertEqual(_code_outside_fence(transport.body(card_id)), [], card_id)

    async def test_tool_on_a_continuation_card_keeps_the_carried_fence(self):
        session, transport = self._session(max_card_bytes=5000)
        head = "Script:\n\n```python\n" + _CODE[:5000]
        await session.handle_frame(head)
        await asyncio.sleep(0.2)
        self.assertGreater(len(transport.cards), 1)
        await self._tool(session)
        await session.handle_frame(head + _CODE[5000:5600] + "```\n\nDone.")
        await asyncio.sleep(0.2)
        last = transport.body(f"c{len(transport.cards)}")
        self.assertIn("<text_tag", last)
        self._assert_clean(transport)


class CompletionNotifyWhileWaitingTest(_Base):
    """``completion_notify`` must not say "done" while a prompt still waits for the user."""

    KEY = "sk-notify"

    def setUp(self) -> None:
        super().setUp()
        os.environ["HERMES_SESSION_PLATFORM"] = "feishu_card2"
        os.environ["HERMES_SESSION_KEY"] = self.KEY

    async def _turn(self, preamble: str | None, **settings):
        adapter, transport = await make_adapter(self, completion_notify=True, **settings)
        turn = Turn(adapter)
        await turn.settle()
        if preamble:
            turn.consumer.on_delta(preamble)
            await turn.settle(0.3)
        return adapter, transport, turn

    def _hook(self, name: str, **kwargs):
        dispatch_lifecycle_hook(name, {"session_key": self.KEY, **kwargs})

    async def _boundary(self, turn, kind: str):
        """Host order: the hook fires, the native stream is closed, then the prompt is sent."""
        if kind == "clarify":
            self._hook("pre_tool_call", tool_name="clarify", args={})
            future, _ = turn.consumer.close_for_approval_prompt(
                host_t("gateway.clarify.native_stream_placeholder"), reason="Clarify", reopen=True
            )
        else:
            self._hook("pre_approval_request")
            future, _ = turn.consumer.close_for_approval_prompt(None, reason="Approval")
        await future
        await turn.settle(0.2)

    def _answer(self, kind: str):
        if kind == "clarify":
            self._hook("post_tool_call", tool_name="clarify", result="a")
        else:
            self._hook("post_approval_response", choice="once")

    @staticmethod
    def _notices(transport) -> list[int]:
        return [i for i, (kind, _c) in enumerate(transport.msgs) if kind == "text"]

    async def test_clarify_boundary_notifies_only_when_the_turn_ends(self):
        no_panels = {"show_tool_timeline": False, "footer_stats": False, "show_thinking": False}
        for preamble, settings in (("I need to ask first.", {}), (None, {}), ("Asking.", no_panels)):
            with self.subTest(preamble=preamble, settings=settings):
                _adapter, transport, turn = await self._turn(preamble, **settings)
                await self._boundary(turn, "clarify")
                self.assertEqual(self._notices(transport), [], transport.msgs)
                self._answer("clarify")
                turn.consumer.on_delta("You picked a. Done with it.")
                await turn.settle(0.3)
                await turn.finish("You picked a. Done with it.")
                self.assertEqual(len(self._notices(transport)), 1, transport.msgs)

    async def test_approval_boundary_notifies_after_the_final_send(self):
        _adapter, transport, turn = await self._turn("I will delete the file.")
        await self._boundary(turn, "approval")
        self.assertEqual(self._notices(transport), [], transport.msgs)
        self._answer("approval")
        turn.consumer.on_delta("Deleted the file.")
        await turn.settle(0.2)
        await turn.finish("Deleted the file.")
        notices = self._notices(transport)
        self.assertEqual(len(notices), 1, transport.msgs)
        self.assertIn("Deleted the file.", transport.msgs[notices[0] - 1][1])

    async def test_stop_while_waiting_never_notifies(self):
        adapter, transport, turn = await self._turn("I will delete the file.")
        await self._boundary(turn, "approval")
        self._answer("approval")
        await adapter.interrupt_session_activity(self.KEY, "oc_x")
        await adapter.send("oc_x", "Stopped.", reply_to="om_q", metadata={"notify": True})
        await asyncio.sleep(0.1)
        self.assertEqual(self._notices(transport), [], transport.msgs)
        turn.consumer.finish(None)
        await asyncio.wait_for(turn.task, 10)


class RolloverAfterInterimProseTest(_Base):
    async def test_surrounding_whitespace_does_not_cost_a_character(self):
        words = "".join("w%04d " % i for i in range(1200))
        for lead, trail in (("\n\n", " "), ("\n\n", ""), ("", " "), ("", "")):
            for size in (5000, 5137, 5274):
                with self.subTest(lead=lead, trail=trail, max_card_bytes=size):
                    transport = ServerTransport()
                    session = make_session(
                        transport, max_card_bytes=size, show_thinking=False,
                        show_tool_timeline=False, footer_stats=False,
                    )
                    self.addCleanup(session._cancel_timers)
                    await session.append_interim_body("INTERIM note.")
                    await session.handle_frame(lead + words.rstrip() + trail)
                    self.assertGreater(len(transport.cards), 1)
                    shown = "".join(transport.body(c) for c in transport.cards)
                    shown = "".join(shown.replace("INTERIM note.", "").split())
                    self.assertEqual(shown, "".join(words.split()))


class CloseStreamingModeRetryTest(_Base):
    async def test_card_leaves_streaming_mode_after_repeated_rate_limits(self):
        transport = ServerTransport()
        session = make_session(transport)
        self.addCleanup(session._cancel_timers)
        await session.handle_frame("partial")
        transport.fail[SETTINGS] = [99991400] * 3  # outlasts the inline retries
        with patch.object(card_stream, "_SETTINGS_CLOSE_RETRY_DELAYS_S", (0.05, 0.05), create=True):
            self.assertTrue(await session.handle_frame("final", finalize=True))
            await asyncio.sleep(0.5)
        self.assertFalse(transport.cards["c1"]["streaming"])
        sequences = [seq for seq in transport.sequences["c1"]]
        self.assertEqual(sequences, sorted(sequences))


class PanelWriteFailureCooldownTest(_Base):
    async def test_failing_panel_writes_are_not_retried_on_every_delta(self):
        for code in (99991400, 300305):
            with self.subTest(code=code):
                transport = ServerTransport()
                session = make_session(transport, thinking_throttle_ms=500)
                self.addCleanup(session._cancel_timers)
                await session.handle_frame("x")
                transport.fail[POST_ELEMENTS] = code
                for _ in range(20):
                    await session.append_thinking_delta("d ")
                posts = [kind for kind, _eid in transport.calls if kind == POST_ELEMENTS]
                self.assertLessEqual(len(posts), 3)  # one attempt plus its inline retries

    async def test_panel_recovers_after_the_cooldown(self):
        transport = ServerTransport()
        session = make_session(transport)
        self.addCleanup(session._cancel_timers)
        await session.handle_frame("x")
        transport.fail[POST_ELEMENTS] = [300305]
        with patch.object(card_stream, "_PANEL_FAILURE_COOLDOWN_S", 0.1, create=True):
            await session.append_thinking_delta("first ")
            await session.append_thinking_delta("second")
            await asyncio.sleep(0.4)
        self.assertIn("thinking_panel", transport.cards["c1"]["els"])


class ReviewRegressionGuardsTest(_Base):
    """Regression guards for review-caught stream matching and fence-splicing edge cases."""

    async def test_tool_before_open_code_block_does_not_inject_stray_fence(self):
        transport = ServerTransport()
        session = make_session(
            transport, inline_tool_chips=True, show_thinking=False, footer_stats=False
        )
        self.addCleanup(session._cancel_timers)
        prefix = "Let me check.\n\n"
        await session.handle_frame(prefix)
        await session.record_tool_start("terminal", {"command": "ls"})
        await session.record_tool_end("terminal")
        await session.handle_frame(prefix + "Here is the code:\n\n```python\nx = 1\n")
        body = transport.body("c1")
        self.assertEqual(_fenced_chips(body), [], body)
        self.assertIn("```python\nx = 1", body)
        self.assertNotIn("Let me check.\n```", body)

    def test_visible_prefix_does_not_drop_short_final_on_midword_match(self):
        self.assertEqual(card_stream._visible_prefix_len("Checking step 1", "1"), 0)
        self.assertEqual(card_stream._visible_prefix_len("Status: not OK", "OK"), 0)
        self.assertEqual(card_stream._visible_prefix_len("It is overdone", "done"), 0)
        # Full-card exact prefix at start == 0 still matches short text.
        self.assertEqual(card_stream._visible_prefix_len("OK", "OK"), 2)
        # Long mid-line continuation without a newline still deduplicates.
        long_ans = "Here is the exact final answer that continues."
        self.assertEqual(
            card_stream._visible_prefix_len("Checking. " + long_ans[:23], long_ans),
            23,
        )

    def test_align_final_with_stream_does_not_blank_or_corrupt_card2_on_short_final(self):
        # Card 1 ended with "\nDone.", Card 2 streamed later text; final "Done." must not blank Card 2.
        card1 = "Step 1\nDone."
        streamed = card1 + "Now running step 2..."
        self.assertIsNone(card_stream._align_final_with_stream(streamed, "Done.", len(card1)))
        # Match starting on Card 2 (start >= committed) must not keep Card 2's earlier narration.
        card2_stream = "Card 1 text." + "Let me retry.\nOK, running step 2..."
        self.assertIsNone(card_stream._align_final_with_stream(card2_stream, "OK", len("Card 1 text.")))

    async def test_short_final_is_delivered_on_static_fallback(self):
        adapter, transport = await make_adapter(self, show_thinking=False, footer_stats=False)
        turn = Turn(adapter)
        await turn.settle()
        turn.consumer.on_delta("Checking step 1")
        await turn.settle(0.3)
        transport.fail[PUT_CONTENT] = 230099
        await turn.finish("1")
        self.assertIn("1", transport.visible()[-1])


if __name__ == "__main__":
    unittest.main()
