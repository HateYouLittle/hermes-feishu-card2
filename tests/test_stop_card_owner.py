"""The card Stop button stops the card's own turn, and a refused ``/stop`` is reported as refused."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
HARNESS = Path(__file__).resolve().parent / "_stop_host_harness.py"


class TestStopCardOwner(unittest.TestCase):
    results: dict

    @classmethod
    def setUpClass(cls) -> None:
        with tempfile.TemporaryDirectory() as work:
            env = dict(os.environ, PYTHONPATH=os.pathsep.join(p for p in sys.path if p))
            proc = subprocess.run(
                [sys.executable, str(HARNESS), str(REPO_ROOT), work],
                env=env, capture_output=True, text=True, timeout=180, cwd=work,
            )
        if proc.returncode != 0 or not proc.stdout.strip():
            raise AssertionError(f"stop harness failed ({proc.returncode}): {proc.stderr[-4000:]}")
        cls.results = json.loads(proc.stdout.strip().splitlines()[-1])

    def _assert_stopped_only_owner(self, name: str) -> None:
        res = self.results[name]
        others = [who for who in res["running"] if who != "ou_bob"]
        self.assertEqual(res["stopped"], ["ou_bob"], f"{name}: {res}")
        self.assertEqual(res["open_cards"], others, f"{name}: {res}")

    def test_admin_with_own_turn_stops_the_clicked_card(self) -> None:
        self._assert_stopped_only_owner("admin_busy")

    def test_idle_admin_does_not_stop_everyone(self) -> None:
        self._assert_stopped_only_owner("admin_idle")

    def test_initiator_stops_own_turn(self) -> None:
        for name in ("self_ungated", "self_allowed", "dm_self"):
            with self.subTest(name):
                self._assert_stopped_only_owner(name)

    def test_shared_group_and_topic_sessions(self) -> None:
        for name in ("shared_group", "topic_admin", "topic_per_user"):
            with self.subTest(name):
                self._assert_stopped_only_owner(name)

    def test_refused_stop_keeps_card_open_and_tells_the_user(self) -> None:
        for name in ("self_refused", "dm_refused"):
            with self.subTest(name):
                res = self.results[name]
                self.assertEqual(res["stopped"], [], res)
                self.assertEqual(res["open_cards"], res["running"], res)
                self.assertTrue(res["refusal_delivered"], res)

    def test_initiator_id_alt_grants_no_access(self) -> None:
        for name, res in self.results.items():
            with self.subTest(name):
                self.assertFalse(res["alt_grants_access"], res)
                self.assertFalse(res.get("alt_grants_command", False), res)

    def test_unattributable_card_stops_nothing(self) -> None:
        res = self.results["unknown_owner"]
        self.assertEqual(res["stopped"], [], res)
        self.assertEqual(res["open_cards"], res["running"], res)


if __name__ == "__main__":
    unittest.main()
