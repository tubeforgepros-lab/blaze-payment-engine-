"""Postgres ledger path, which the README notes was never run.

Skipped unless BLAZE_TEST_DATABASE_URL points at a disposable test
database (CI provides one). Sandbox fake money only; no provider calls.
Never point this at a real deployment database.
"""
import os
import sys
import uuid

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import db

pytestmark = pytest.mark.skipif(
    not os.getenv("BLAZE_TEST_DATABASE_URL"),
    reason="BLAZE_TEST_DATABASE_URL not set (disposable Postgres only)")


def test_postgres_init_fund_and_idempotent_claim(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", os.environ["BLAZE_TEST_DATABASE_URL"])
    monkeypatch.setenv("PLAID_ENV", "sandbox")
    monkeypatch.delenv("MERCURY_ENV", raising=False)
    db.init_db()
    suffix = uuid.uuid4().hex[:12]
    reference = f"pg-test-funding-{suffix}"
    assert db.fund_pool(500, reference) is True
    assert db.fund_pool(500, reference) is False  # replay credits nothing
    key = f"pg-test-payout-{suffix}"
    job, created = db.claim_payout(key, 125, "hash-1")
    assert created is True and job["status"] == db.RESERVED
    again, created_again = db.claim_payout(key, 125, "hash-1")
    assert created_again is False and again["idempotency_key"] == key
    with pytest.raises(db.IdempotencyConflict):
        db.claim_payout(key, 126, "hash-2")
    assert db.balances()["accounts"]
