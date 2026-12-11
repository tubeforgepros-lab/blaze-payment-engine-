"""Mock-only reconciliation tests. No Plaid/network calls."""

import os
import sys

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import db
import reconciliation
import server

KEY = {"X-API-Key": "test-operator-key"}


@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path / "blaze.db"))
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_API_KEY", "test-operator-key")
    monkeypatch.delenv("PAYOUTS_ENABLED", raising=False)
    db.init_db()
    db.fund_pool(10_000, "fund-1")


def submitted(key="job-0001", cents=250, status=db.SUBMITTED):
    db.claim_payout(key, cents, f"hash-{key}")
    db.transition_job(key, (db.RESERVED,), db.SUBMITTING)
    return db.transition_job(key, (db.SUBMITTING,), status,
                             authorization_id="a1", transfer_id="t1")


def fetch(monkeypatch, transfer):
    monkeypatch.setattr(reconciliation, "transfer_fetcher",
                        lambda job: transfer)


def balance():
    return db.balances()["accounts"][0]["balance_cents"]


def test_pending_then_posted_then_settled(monkeypatch):
    submitted()
    fetch(monkeypatch, {"id": "t1", "status": "pending", "amount": "2.50"})
    assert reconciliation.sync_job("job-0001")["status"] == db.SUBMITTED
    fetch(monkeypatch, {"id": "t1", "status": "posted", "amount": "2.50"})
    assert reconciliation.sync_job("job-0001")["status"] == db.POSTED
    fetch(monkeypatch, {"id": "t1", "status": "settled", "amount": "2.50"})
    assert reconciliation.sync_job("job-0001")["status"] == db.SETTLED
    assert balance() == 9_750  # settled money stays out of the pool


def test_returned_after_settled_releases_exactly_once(monkeypatch):
    submitted(status=db.SETTLED)
    fetch(monkeypatch, {"id": "t1", "status": "returned", "amount": "2.50",
                        "failure_reason": {"ach_return_code": "R03"}})
    for _ in range(3):  # repeated sync is idempotent
        job = reconciliation.sync_job("job-0001")
    assert job["status"] == db.RETURNED and "R03" in job["failure_reason"]
    assert balance() == 10_000


def test_failed_and_cancelled_release_once(monkeypatch):
    submitted()
    fetch(monkeypatch, {"id": "t1", "status": "failed", "amount": "2.50"})
    assert reconciliation.sync_job("job-0001")["status"] == db.FAILED
    assert reconciliation.sync_job("job-0001")["status"] == db.FAILED
    assert balance() == 10_000


def test_no_backwards_or_mismatched_transitions(monkeypatch):
    submitted(status=db.POSTED)
    fetch(monkeypatch, {"id": "t1", "status": "pending", "amount": "2.50"})
    assert reconciliation.sync_job("job-0001")["status"] == db.POSTED
    fetch(monkeypatch, {"id": "t1", "status": "returned", "amount": "999.99"})
    assert reconciliation.sync_job("job-0001")["status"] == db.POSTED
    fetch(monkeypatch, {"id": "other", "status": "returned", "amount": "2.50"})
    assert reconciliation.sync_job("job-0001")["status"] == db.POSTED
    assert balance() == 9_750


def test_unknown_resolved_by_authorization_without_double_pay(monkeypatch):
    db.claim_payout("job-0001", 250, "hash-1")
    db.transition_job("job-0001", (db.RESERVED,), db.SUBMITTING)
    db.record_provider_ids("job-0001", authorization_id="a1")
    db.transition_job("job-0001", (db.SUBMITTING,), db.UNKNOWN)
    seen = []
    def fetcher(job):
        seen.append(job["provider_authorization_id"])
        return {"id": "t9", "authorization_id": "a1",
                "status": "posted", "amount": "2.50"}
    monkeypatch.setattr(reconciliation, "transfer_fetcher", fetcher)
    job = reconciliation.sync_job("job-0001")
    assert seen == ["a1"]
    assert job["status"] == db.POSTED and job["provider_transfer_id"] == "t9"
    assert balance() == 9_750  # one reservation, no new transfer, no refund


def test_unknown_without_evidence_or_on_error_stays_put(monkeypatch):
    submitted(status=db.UNKNOWN)
    fetch(monkeypatch, None)
    assert reconciliation.sync_job("job-0001")["status"] == db.UNKNOWN
    def boom(job):
        raise TimeoutError("provider down")
    monkeypatch.setattr(reconciliation, "transfer_fetcher", boom)
    assert reconciliation.sync_job("job-0001")["status"] == db.UNKNOWN
    assert balance() == 9_750
    assert db.reconciliation_summary()["needs_attention"] == ["job-0001"]


def test_sync_endpoints_require_auth_and_work(monkeypatch):
    submitted()
    fetch(monkeypatch, {"id": "t1", "status": "settled", "amount": "2.50"})
    client = TestClient(server.app)
    assert client.post("/v1/payouts/job-0001/sync").status_code == 401
    assert client.post("/v1/reconciliation/sync").status_code == 401
    assert client.get("/v1/reconciliation").status_code == 401
    r = client.post("/v1/reconciliation/sync", headers=KEY)
    assert r.json()["changed"] == 1
    r = client.post("/v1/reconciliation/sync", headers=KEY)
    assert r.json()["changed"] == 0  # idempotent sweep
    summary = client.get("/v1/reconciliation", headers=KEY).json()
    assert summary["by_status"]["SETTLED"]["amount_cents"] == 250
    assert client.post("/v1/payouts/nope-0000/sync", headers=KEY).status_code == 404
