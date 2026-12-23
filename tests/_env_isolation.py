"""Shared test helper: strip inherited ``HERMES_SESSION_*`` variables for one test.

Running the suite from inside a live Hermes session inherits ``HERMES_SESSION_PLATFORM`` /
``HERMES_SESSION_ID`` of the real gateway turn; ``turn_registry.register_stream`` would then bind
that real session id and reject the test's own one. Tests that depend on session binding call
``clear_hermes_session_env(self)`` from ``setUp`` (restored automatically on cleanup).
"""
from __future__ import annotations

import os
import unittest
from unittest.mock import patch


def clear_hermes_session_env(case: unittest.TestCase) -> None:
    patcher = patch.dict(os.environ)
    patcher.start()
    case.addCleanup(patcher.stop)
    for key in [k for k in os.environ if k.startswith("HERMES_SESSION_")]:
        os.environ.pop(key, None)
