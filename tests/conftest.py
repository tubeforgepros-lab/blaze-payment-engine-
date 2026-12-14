"""Suite-wide: reconciliation polling must never really sleep.

Intervals are zeroed here; the loop's own tests inject a fake clock
and sleep to assert the real bounds. Attempts stay at the code
default so existing worker/movement tests exercise the loop.
"""
import pytest


@pytest.fixture(autouse=True)
def no_real_poll_sleep(monkeypatch):
    monkeypatch.setenv("RECONCILIATION_POLL_INITIAL_SECONDS", "0")
    monkeypatch.setenv("RECONCILIATION_POLL_MAX_INTERVAL_SECONDS", "0")
    monkeypatch.setenv("RECONCILIATION_POLL_JITTER", "0")
