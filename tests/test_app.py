"""Mock-only tests. No Plaid/Stripe/network calls are made."""

import os
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import db
import server
import tasks

KEY = {"X-API-Key": "test-operator-key"}


@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path / "blaze.db"))
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_API_KEY", "test-operator-key")
    monkeypatch.delenv("PAYOUTS_ENABLED", raising=False)
    monkeypatch.delenv("PLAID_ENV", raising=False)
    monkeypatch.delenv("MAX_PAYOUT_CENTS", raising=False)
    db.init_db()


@pytest.fixture
def client():
    return TestClient(server.app)


def enable(monkeypatch, executor):
    monkeypatch.setenv("PAYOUTS_ENABLED", "true")
    monkeypatch.setattr(server, "payout_config_check", lambda: None)
    monkeypatch.setattr(server, "payout_executor", executor)


def balance_cents():
    return db.balances()["accounts"][0]["balance_cents"]


def test_route_table_unique_and_dead_rails_gone():
    pairs = [
        (method, route.path)
        for route in server.app.routes
        for method in getattr(route, "methods", None) or []
        if method not in ("HEAD", "OPTIONS")
    ]
    assert all(count == 1 for count in Counter(pairs).values()), Counter(pairs)
    paths = {path for _, path in pairs}
    # Old dead Stripe rails stay gone; only the gated depositor exists.
    assert all(p.startswith(("/v1/stripe/depositor", "/v1/stripe/webhooks"))
               for p in paths if "stripe" in p)
    # Only gated, masked Plaid read-only routes; no Link/token,
    # Auth-number or Transfer routes.
    assert {p for p in paths if "plaid" in p} == {
        "/v1/mercury/plaid-readonly/status",
        "/v1/mercury/plaid-readonly/accounts",
        "/v1/mercury/plaid-readonly/balances",
        "/v1/mercury/plaid-readonly/source-check"}
    assert "/v1/payouts" in paths


def test_health_public_and_fresh_db_is_zero(client):
    assert client.get("/health").json() == {"status": "ok", "payouts_enabled": False, "mercury_environment": "sandbox", "mercury_transfers_enabled": False}
    assert balance_cents() == 0


def test_auth_required_and_fails_closed(client, monkeypatch):
    assert client.get("/v1/ledger/balances").status_code == 401
    assert client.get("/v1/ledger/balances", headers={"X-API-Key": "wrong"}).status_code == 401
    assert client.post("/v1/payouts", json={"idempotency_key": "job-0001", "amount_cents": 1}).status_code == 401
    monkeypatch.delenv("BLAZE_API_KEY")
    assert client.get("/v1/ledger/balances", headers=KEY).status_code == 503


def test_kill_switch_off_by_default(client):
    db.fund_pool(10_000, "fund-1")
    r = client.post("/v1/payouts", headers=KEY,
                    json={"idempotency_key": "job-0001", "amount_cents": 100})
    assert r.status_code == 403
    assert balance_cents() == 10_000
    assert db.get_job("job-0001") is None


def test_money_validation(client, monkeypatch):
    enable(monkeypatch, lambda job: {"provider_transfer_id": "t1"})
    for amount in (0, -5, 1.5, 100.0, "100", 10_001):
        r = client.post("/v1/payouts", headers=KEY,
                        json={"idempotency_key": "job-0001", "amount_cents": amount})
        assert r.status_code == 422, (amount, r.text)
    assert tasks.cents_to_amount(1) == "0.01"
    assert tasks.cents_to_amount(100) == "1.00"
    assert tasks.cents_to_amount(123456789) == "1234567.89"


def test_production_is_refused(monkeypatch):
    monkeypatch.setenv("PLAID_ENV", "production")
    with pytest.raises(tasks.PayoutConfigError):
        tasks.ensure_payout_config()
    monkeypatch.delenv("PLAID_ENV")
    assert tasks.plaid_env() == "sandbox"


def test_duplicate_request_executes_once(client, monkeypatch):
    calls = []

    def executor(job):
        calls.append(job["idempotency_key"])
        return {"provider_authorization_id": "a1", "provider_transfer_id": "t1"}

    enable(monkeypatch, executor)
    db.fund_pool(10_000, "fund-1")
    body = {"idempotency_key": "job-0001", "amount_cents": 250}
    first = client.post("/v1/payouts", headers=KEY, json=body)
    second = client.post("/v1/payouts", headers=KEY, json=body)
    assert first.status_code == second.status_code == 200
    assert first.json()["status"] == "SUBMITTED"
    assert second.json()["provider_transfer_id"] == "t1"
    assert calls == ["job-0001"]
    assert balance_cents() == 9_750


def test_same_key_different_amount_conflicts(client, monkeypatch):
    enable(monkeypatch, lambda job: {"provider_transfer_id": "t1"})
    db.fund_pool(10_000, "fund-1")
    client.post("/v1/payouts", headers=KEY,
                json={"idempotency_key": "job-0001", "amount_cents": 250})
    r = client.post("/v1/payouts", headers=KEY,
                    json={"idempotency_key": "job-0001", "amount_cents": 251})
    assert r.status_code == 409
    assert balance_cents() == 9_750


def test_insufficient_funds_reserves_nothing(client, monkeypatch):
    enable(monkeypatch, lambda job: {"provider_transfer_id": "t1"})
    r = client.post("/v1/payouts", headers=KEY,
                    json={"idempotency_key": "job-0001", "amount_cents": 1})
    assert r.status_code == 409
    assert balance_cents() == 0 and db.get_job("job-0001") is None


def test_definite_rejection_releases_exactly_once(client, monkeypatch):
    def executor(job):
        raise tasks.PayoutRejected("declined")

    enable(monkeypatch, executor)
    db.fund_pool(10_000, "fund-1")
    body = {"idempotency_key": "job-0001", "amount_cents": 250}
    assert client.post("/v1/payouts", headers=KEY, json=body).json()["status"] == "FAILED"
    assert client.post("/v1/payouts", headers=KEY, json=body).json()["status"] == "FAILED"
    assert balance_cents() == 10_000


def test_unknown_outcome_keeps_reservation(client, monkeypatch):
    def executor(job):
        raise TimeoutError("response lost")

    enable(monkeypatch, executor)
    db.fund_pool(10_000, "fund-1")
    r = client.post("/v1/payouts", headers=KEY,
                    json={"idempotency_key": "job-0001", "amount_cents": 250})
    assert r.json()["status"] == "UNKNOWN"
    assert balance_cents() == 9_750


def test_parallel_claims_cannot_overdraw_or_double_claim():
    db.fund_pool(300, "fund-1")

    def claim(i):
        try:
            return db.claim_payout(f"job-{i:04d}", 100, f"hash-{i}")[1]
        except db.InsufficientFunds:
            return False

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(claim, range(8)))
    assert sum(results) == 3
    assert balance_cents() == 0

    winner = results.index(True)  # whichever job actually claimed funds
    with ThreadPoolExecutor(max_workers=8) as pool:
        same = list(pool.map(
            lambda _: db.claim_payout(f"job-{winner:04d}", 100, f"hash-{winner}")[1],
            range(8)))
    assert sum(same) == 0  # already claimed; nobody re-reserves


def test_sandbox_funding_is_idempotent():
    assert db.fund_pool(500, "fund-1") is True
    assert db.fund_pool(500, "fund-1") is False
    assert balance_cents() == 500


def test_deployment_config_matches_root_layout():
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    render = open(os.path.join(root, "render.yaml")).read()
    docker = open(os.path.join(root, "Dockerfile")).read()
    assert "uvicorn server:app" in render and "backend" not in render
    assert 'PAYOUTS_ENABLED' in render and '"false"' in render
    assert "init_ledgers" not in docker
    for name in ("server.py", "tasks.py", "db.py"):
        source = open(os.path.join(root, name)).read()
        assert "100000" not in source
        assert "access-sandbox-" not in source
        assert "import stripe\n" not in source  # no SDK; stdlib depositor
