"""Mock-only sandbox settlement simulation tests. No Plaid/network calls.

The fake provider enforces Plaid's documented compatible transitions
(pending -> posted -> settled for a credit; anything else is
SANDBOX_TRANSFER_EVENT_TRANSITION_INVALID), so the sequence the code
sends is checked, not just accepted.
"""

import os
import sys
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import db
import reconciliation
import server
import tasks

KEY = {"X-API-Key": "test-operator-key"}
URL = "/v1/sandbox/payouts/sandbox-test-1/simulate-settled"
_ALLOWED = {("pending", "posted"), ("posted", "settled")}


@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path / "blaze.db"))
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_API_KEY", "test-operator-key")
    monkeypatch.setenv("PLAID_CLIENT_ID", "test-client")
    monkeypatch.setenv("PLAID_SECRET", "test-secret")
    for name in ("PAYOUTS_ENABLED", "PLAID_ENV", "MAX_PAYOUT_CENTS"):
        monkeypatch.delenv(name, raising=False)
    db.init_db()
    db.fund_pool(1000, "sandbox-funding-1")


def submitted(key="sandbox-test-1", cents=100, status=db.SUBMITTED,
              transfer_id="t1"):
    db.claim_payout(key, cents, f"hash-{key}")
    db.transition_job(key, (db.RESERVED,), db.SUBMITTING)
    return db.transition_job(key, (db.SUBMITTING,), status,
                             authorization_id="a1",
                             transfer_id=transfer_id)


class FakePlaid:
    """Stateful sandbox transfer: status reads + simulate, no network."""

    def __init__(self, status="pending"):
        self.status = status
        self.calls = []

    def fetch(self, job):
        return {"id": "t1", "authorization_id": "a1",
                "status": self.status, "amount": "1.00"}

    def simulate_transfer(self, *, transfer_id, event_type):
        self.calls.append((transfer_id, event_type))
        if (self.status, event_type) not in _ALLOWED:
            exc = RuntimeError("invalid transition")
            exc.body = {
                "error_code": "SANDBOX_TRANSFER_EVENT_TRANSITION_INVALID",
                "error_message": "incompatible with the current status",
            }
            raise exc
        self.status = event_type
        return {"request_id": "req-1"}

    def install(self, monkeypatch):
        monkeypatch.setattr(reconciliation, "transfer_fetcher", self.fetch)
        client = SimpleNamespace(sandbox=SimpleNamespace(
            simulate_transfer=self.simulate_transfer))
        monkeypatch.setattr(
            server, "sandbox_simulate_executor",
            lambda job: tasks.simulate_sandbox_settled(job, client=client))
        return self


def balance():
    return db.balances()["accounts"][0]["balance_cents"]


def test_requires_auth_and_sandbox(monkeypatch):
    submitted()
    fake = FakePlaid().install(monkeypatch)
    c = TestClient(server.app)
    assert c.post(URL).status_code == 401
    assert c.post(URL, headers={"X-API-Key": "wrong"}).status_code == 401
    monkeypatch.setenv("PLAID_ENV", "production")
    r = c.post(URL, headers=KEY)
    assert r.status_code == 403
    assert fake.calls == []  # refused before any provider call
    assert db.get_job("sandbox-test-1")["status"] == db.SUBMITTED


def test_missing_job_transfer_or_terminal_state(monkeypatch):
    FakePlaid().install(monkeypatch)
    c = TestClient(server.app)
    assert c.post(URL, headers=KEY).status_code == 404
    db.claim_payout("no-transfer-1", 100, "hash-x")  # reserved, no transfer
    r = c.post("/v1/sandbox/payouts/no-transfer-1/simulate-settled",
               headers=KEY)
    assert r.status_code == 409 and "no Plaid transfer ID" in r.text
    submitted(status=db.FAILED)
    r = c.post(URL, headers=KEY)
    assert r.status_code == 409 and "FAILED" in r.text


def test_settles_in_sequence_with_payouts_off(monkeypatch):
    submitted()
    fake = FakePlaid().install(monkeypatch)
    r = TestClient(server.app).post(URL, headers=KEY)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["status"] == db.SETTLED
    assert body["simulated_events"] == ["posted", "settled"]
    assert body["payouts_enabled"] is False  # never needed the kill switch
    assert body["provider_transfer_id"] == "t1"
    assert fake.calls == [("t1", "posted"), ("t1", "settled")]
    assert balance() == 900  # settled money stays out of the pool
    assert "test-secret" not in r.text and "test-operator-key" not in r.text


def test_repeat_is_idempotent(monkeypatch):
    submitted()
    fake = FakePlaid().install(monkeypatch)
    c = TestClient(server.app)
    assert c.post(URL, headers=KEY).json()["status"] == db.SETTLED
    calls = list(fake.calls)
    again = c.post(URL, headers=KEY)
    assert again.status_code == 200, again.text
    assert again.json()["status"] == db.SETTLED
    assert again.json()["simulated_events"] == []
    assert fake.calls == calls  # nothing simulated twice
    assert balance() == 900


def test_already_advanced_at_plaid(monkeypatch):
    submitted()  # local SUBMITTED, but Plaid already posted it
    fake = FakePlaid(status="posted").install(monkeypatch)
    r = TestClient(server.app).post(URL, headers=KEY)
    assert r.status_code == 200, r.text
    assert r.json()["simulated_events"] == ["settled"]  # sync saw posted
    assert r.json()["status"] == db.SETTLED
    assert fake.calls == [("t1", "settled")]


def test_already_settled_at_plaid_simulates_nothing(monkeypatch):
    submitted()
    fake = FakePlaid(status="settled").install(monkeypatch)
    r = TestClient(server.app).post(URL, headers=KEY)
    assert r.json()["status"] == db.SETTLED
    assert r.json()["simulated_events"] == [] and fake.calls == []


def test_invalid_transition_is_skipped_not_forced(monkeypatch):
    # Stale local status passed straight to the executor: Plaid is
    # already posted, so "posted" is invalid there and must be skipped.
    job = submitted()
    fake = FakePlaid(status="posted")
    client = SimpleNamespace(sandbox=SimpleNamespace(
        simulate_transfer=fake.simulate_transfer))
    assert tasks.simulate_sandbox_settled(job, client=client) == ["settled"]
    assert fake.status == "settled"


def test_provider_error_is_clear_and_changes_nothing(monkeypatch):
    submitted()
    fake = FakePlaid().install(monkeypatch)
    def boom(*, transfer_id, event_type):
        exc = RuntimeError("down")
        exc.body = {"error_code": "INTERNAL_SERVER_ERROR",
                    "error_message": "try again"}
        raise exc
    client = SimpleNamespace(sandbox=SimpleNamespace(
        simulate_transfer=boom))
    monkeypatch.setattr(
        server, "sandbox_simulate_executor",
        lambda job: tasks.simulate_sandbox_settled(job, client=client))
    r = TestClient(server.app).post(URL, headers=KEY)
    assert r.status_code == 502 and "INTERNAL_SERVER_ERROR" in r.text
    assert db.get_job("sandbox-test-1")["status"] == db.SUBMITTED
    assert balance() == 900 and fake.status == "pending"


def test_executor_refuses_non_sandbox_and_missing_transfer(monkeypatch):
    job = submitted()
    monkeypatch.setenv("PLAID_ENV", "production")
    with pytest.raises(tasks.PayoutConfigError):
        tasks.simulate_sandbox_settled(job, client=object())
    monkeypatch.delenv("PLAID_ENV")
    with pytest.raises(tasks.SandboxSimulationError):
        tasks.simulate_sandbox_settled(
            {**job, "provider_transfer_id": None}, client=object())
