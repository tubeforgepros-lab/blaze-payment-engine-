"""Mock-only sandbox funding + $1 payout preparation tests. No network."""

import os
import sys
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import db
import server
import tasks

KEY = {"X-API-Key": "test-operator-key"}
BODY = {"reference": "sandbox-funding-1", "amount_cents": 1000}


@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path / "blaze.db"))
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_API_KEY", "test-operator-key")
    for name in ("PAYOUTS_ENABLED", "PLAID_ENV", "MAX_PAYOUT_CENTS"):
        monkeypatch.delenv(name, raising=False)
    db.init_db()


def balance():
    return db.balances()["accounts"][0]["balance_cents"]


def test_fund_requires_auth_and_sandbox(monkeypatch):
    c = TestClient(server.app)
    assert c.post("/v1/sandbox/fund", json=BODY).status_code == 401
    monkeypatch.setenv("PLAID_ENV", "production")
    assert c.post("/v1/sandbox/fund", headers=KEY, json=BODY).status_code == 403
    assert balance() == 0


def test_fund_caps_and_integer_cents():
    c = TestClient(server.app)
    for amount in (0, -1, 10_001, 1.5, 100.0, "1000", True):
        r = c.post("/v1/sandbox/fund", headers=KEY,
                   json={"reference": "sandbox-funding-1", "amount_cents": amount})
        assert r.status_code == 422, (amount, r.text)
    for ref in ("short", "bad ref!", "reserve:x"):
        r = c.post("/v1/sandbox/fund", headers=KEY,
                   json={"reference": ref, "amount_cents": 100})
        assert r.status_code == 422, (ref, r.text)
    assert balance() == 0


def test_fund_idempotent_and_conflict():
    c = TestClient(server.app)
    r = c.post("/v1/sandbox/fund", headers=KEY, json=BODY)
    assert r.status_code == 200, r.text
    assert r.json() == {
        "funded": True, "already_recorded": False,
        "reference": "sandbox-funding-1", "amount_cents": 1000,
        "currency": "USD", "pool_balance_cents": 1000,
        "payouts_enabled": False,
    }
    again = c.post("/v1/sandbox/fund", headers=KEY, json=BODY)
    assert again.json()["funded"] is False
    assert again.json()["already_recorded"] is True
    assert balance() == 1000  # replay credits nothing
    conflict = c.post("/v1/sandbox/fund", headers=KEY,
                      json={"reference": "sandbox-funding-1", "amount_cents": 500})
    assert conflict.status_code == 409
    assert balance() == 1000


def _payout_env(monkeypatch):
    monkeypatch.setenv("PLAID_CLIENT_ID", "test-client")
    monkeypatch.setenv("PLAID_SECRET", "test-secret")
    monkeypatch.setenv("PLAID_LEGAL_NAME", "Test User")
    monkeypatch.setenv("PLAID_ACCESS_TOKEN", "access-sandbox-test")
    monkeypatch.setenv("PLAID_ACCOUNT_ID", "checking-1")
    db.fund_pool(1000, "sandbox-funding-1")
    job, _ = db.claim_payout("sandbox-test-1", 100, "hash")
    return job


def test_one_dollar_payout_arguments(monkeypatch):
    job = _payout_env(monkeypatch)
    calls = []
    def auth(**kw):
        calls.append(("auth", kw)); return {"authorization": {"id": "a1", "decision": "approved"}}
    def create(**kw):
        calls.append(("create", kw)); return {"transfer": {"id": "t1"}}
    client = SimpleNamespace(transfer=SimpleNamespace(
        authorization=SimpleNamespace(create=auth), create=create))
    result = tasks.execute_plaid_payout(job, client=client)
    assert result == {"provider_authorization_id": "a1", "provider_transfer_id": "t1"}
    assert calls[0][1]["amount"] == "1.00"
    assert calls[0][1]["type"] == "credit" and calls[0][1]["network"] == "ach"
    assert calls[0][1]["ach_class"] == "ppd"
    assert calls[0][1]["user"] == {"legal_name": "Test User"}
    assert calls[1][1]["authorization_id"] == "a1"
    assert len(calls[1][1]["description"]) <= 15
    assert db.get_job("sandbox-test-1")["provider_authorization_id"] == "a1"


def test_authorization_error_is_definite_rejection(monkeypatch):
    job = _payout_env(monkeypatch)
    def auth(**kw):
        exc = RuntimeError("nope")
        exc.body = {"error_code": "PRODUCT_NOT_ENABLED",
                    "error_message": "transfer is not enabled"}
        raise exc
    client = SimpleNamespace(transfer=SimpleNamespace(
        authorization=SimpleNamespace(create=auth),
        create=lambda **kw: pytest.fail("transfer must not be created")))
    with pytest.raises(tasks.PayoutRejected, match="PRODUCT_NOT_ENABLED"):
        tasks.execute_plaid_payout(job, client=client)
