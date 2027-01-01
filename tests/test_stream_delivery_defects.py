"""Regression tests for stream delivery defects (duplicates, lost text, stale card state)."""
from __future__ import annotations

import asyncio
import re
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _env_isolation import clear_hermes_session_env  # noqa: E402
from _stream_harness import Turn, make_adapter  # noqa: E402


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


if __name__ == "__main__":
    unittest.main()
