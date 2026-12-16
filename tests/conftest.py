"""Suite-wide: reconciliation polling must never really sleep, and
the mock production tests may use a tmp SQLite file.

Intervals are zeroed here; the loop's own tests inject a fake clock
and sleep to assert the real bounds. Attempts stay at the code
default so existing worker/movement tests exercise the loop.

BLAZE_ALLOW_SQLITE_IN_PRODUCTION is the explicit test-only escape
from db.get_conn's production fail-closed (production without
DATABASE_URL refuses SQLite). The suite mocks every provider and
points BLAZE_DB_PATH at tmp_path, so production code paths run
against disposable SQLite; this variable must NEVER be set in a
deployment. The fail-closed tests delete it themselves.
"""
import os

import pytest

os.environ["BLAZE_ALLOW_SQLITE_IN_PRODUCTION"] = "true"


@pytest.fixture(autouse=True)
def no_real_poll_sleep(monkeypatch):
    monkeypatch.setenv("RECONCILIATION_POLL_INITIAL_SECONDS", "0")
    monkeypatch.setenv("RECONCILIATION_POLL_MAX_INTERVAL_SECONDS", "0")
    monkeypatch.setenv("RECONCILIATION_POLL_JITTER", "0")
    monkeypatch.setenv("BLAZE_ALLOW_SQLITE_IN_PRODUCTION", "true")
