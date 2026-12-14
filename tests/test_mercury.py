"""Mock-only Mercury sandbox tests. No network, no real token."""

import os
import sys

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import db
import mercury
import mercury_worker
import server

KEY = {"X-API-Key": "test-operator-key"}
SRC, DST = "11111111-1111-1111-1111-111111111111", "22222222-2222-2222-2222-222222222222"


class FakeMercury:
    def __init__(self, balance=500.00, status="pending"):
        self.balance, self.status, self.calls, self.legs = balance, status, [], {}
        self.dst_balance = 10.00

    def accounts(self):
        base = {"status": "active", "kind": "checking",
                "accountNumber": "999888777", "routingNumber": "021000021"}
        return [{**base, "id": SRC, "name": "Operating",
                 "availableBalance": self.balance, "currentBalance": self.balance},
                {**base, "id": DST, "name": "Main",
                 "availableBalance": self.dst_balance,
                 "currentBalance": self.dst_balance}]

    def transfer(self, source, destination, cents, key):
        self.calls.append((source, destination, cents, key))
        debit = {"id": "debit-1", "accountId": source, "amount": -cents / 100,
                 "status": self.status}
        credit = {"id": "credit-1", "accountId": destination,
                  "amount": cents / 100, "status": self.status}
        self.legs = {"debit-1": debit, "credit-1": credit}
        return {"debitTransaction": debit, "creditTransaction": credit}

    def transaction(self, account_id, transaction_id):
        return self.legs[transaction_id]


@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path / "blaze.db"))
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_API_KEY", "test-operator-key")
    monkeypatch.setenv("MERCURY_SANDBOX_TOKEN", "secret-token:TESTONLY")
    for name in ("MERCURY_ENV", "MERCURY_TRANSFERS_ENABLED",
                 "MERCURY_MAX_TRANSFER_CENTS", "MERCURY_SOURCE_ACCOUNT_ID",
                 "MERCURY_DESTINATION_ACCOUNT_ID", "PAYOUTS_ENABLED"):
        monkeypatch.delenv(name, raising=False)
    db.init_db()


@pytest.fixture
def client():
    return TestClient(server.app)


@pytest.fixture
def fake(monkeypatch):
    f = FakeMercury()
    monkeypatch.setattr(mercury, "get_accounts", f.accounts)
    monkeypatch.setattr(mercury, "create_transfer", f.transfer)
    monkeypatch.setattr(mercury, "get_transaction", f.transaction)
    return f


def enable(client, monkeypatch):
    assert client.post("/v1/mercury/sandbox/setup", headers=KEY).status_code == 200
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")


def queue(client, key="mercury-test-1", cents=100):
    return client.post("/v1/mercury/transfers", headers=KEY,
                       json={"idempotency_key": key, "amount_cents": cents})


def test_auth_prod_refused_and_disabled(client, fake, monkeypatch):
    assert client.get("/v1/mercury/status").status_code == 401
    assert queue(client).status_code == 403  # transfers off by default
    monkeypatch.setenv("MERCURY_ENV", "production")
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    for call in (lambda: queue(client),
                 lambda: client.post("/v1/mercury/sandbox/setup", headers=KEY),
                 lambda: client.post("/v1/mercury/worker/run-once", headers=KEY),
                 lambda: client.get("/v1/mercury/accounts", headers=KEY)):
        assert call().status_code == 403
    with pytest.raises(mercury.MercuryConfigError):
        mercury_worker.run_once()
    assert fake.calls == []


def test_setup_masked_no_secrets(client, fake):
    r = client.post("/v1/mercury/sandbox/setup", headers=KEY)
    assert r.status_code == 200
    body = r.json()
    assert body["source"]["name"] == "Operating"
    assert body["source"]["available_balance_cents"] == 50_000
    assert body["transfers_enabled"] is False
    for text in (r.text, client.get("/v1/mercury/accounts", headers=KEY).text,
                 client.get("/v1/mercury/status", headers=KEY).text):
        assert "TESTONLY" not in text and "999888777" not in text
        assert "021000021" not in text and SRC not in text and DST not in text
    assert client.post("/v1/mercury/sandbox/setup", headers=KEY).status_code == 200


def test_cap_and_validation(client, fake, monkeypatch):
    enable(client, monkeypatch)
    assert queue(client, cents=1_001).status_code == 422
    assert queue(client, cents=0).status_code == 422
    assert mercury.cents_to_dollars(100) == 1.0
    assert mercury.cents_to_dollars(1) == 0.01


def test_worker_cycle_idempotent_settled(client, fake, monkeypatch):
    enable(client, monkeypatch)
    assert queue(client).json()["status"] == "QUEUED"
    assert queue(client).json()["status"] == "QUEUED"  # repeat queues nothing
    assert queue(client, cents=200).status_code == 409  # same key, new amount
    out = client.post("/v1/mercury/worker/run-once", headers=KEY).json()
    assert out["processed"]["status"] == "SUBMITTED"
    assert fake.calls == [(SRC, DST, 100, "mercury-test-1")]
    # Repeat everything: no second transfer.
    assert queue(client).json()["status"] == "SUBMITTED"
    client.post("/v1/mercury/worker/run-once", headers=KEY)
    assert len(fake.calls) == 1
    for leg in fake.legs.values():
        leg["status"] = "sent"
    r = client.post("/v1/mercury/transfers/mercury-test-1/sync", headers=KEY)
    assert r.json()["status"] == "SETTLED"
    assert "TESTONLY" not in r.text


def test_insufficient_balance_fails_without_transfer(client, fake, monkeypatch):
    enable(client, monkeypatch)
    fake.balance = 0.50
    queue(client)
    out = mercury_worker.run_once()
    assert out["processed"]["status"] == "FAILED"
    assert "Insufficient" in out["processed"]["failure_reason"]
    assert fake.calls == []


def test_rejected_failed_and_unknown_never_retried(client, fake, monkeypatch):
    enable(client, monkeypatch)
    queue(client, "mercury-rej-1")
    monkeypatch.setattr(mercury, "create_transfer",
                        lambda *a: (_ for _ in ()).throw(
                            mercury.MercuryRejected("Mercury HTTP 400")))
    assert mercury_worker.run_once()["processed"]["status"] == "FAILED"

    calls = []
    def boom(*a):
        calls.append(a)
        raise mercury.MercuryUnknown("Mercury HTTP 500")
    monkeypatch.setattr(mercury, "create_transfer", boom)
    queue(client, "mercury-unk-1")
    assert mercury_worker.run_once()["processed"]["status"] == "UNKNOWN"
    mercury_worker.run_once()
    assert len(calls) == 1  # ambiguous create is never retried


def test_failed_legs_and_disabled_worker(client, fake, monkeypatch):
    enable(client, monkeypatch)
    queue(client)
    monkeypatch.delenv("MERCURY_TRANSFERS_ENABLED")
    assert mercury_worker.run_once()["processed"] is None
    assert fake.calls == []
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    fake.status = "failed"
    assert mercury_worker.run_once()["processed"]["status"] == "FAILED"


def test_error_detail_shapes_and_redaction():
    import json
    for raw, want in [
        ({"message": "IP not whitelisted"}, "IP not whitelisted"),
        ({"errors": [{"code": "forbidden", "message": "missing scope"}]}, "missing scope"),
        ({"detail": "denied", "title": "Forbidden"}, "denied"),
        ({"error": {"code": "ip_not_allowed"}}, "ip_not_allowed"),
    ]:
        assert want in mercury._error_detail(json.dumps(raw))
    out = mercury._error_detail(json.dumps({"message":
        "bad secret-token:abc123 acct 999888777 id 11111111-1111-1111-1111-111111111111 IP 74.220.48.9"}))
    assert "abc123" not in out and "999888777" not in out and "11111111" not in out
    assert "74.220.48.9" in out
    assert mercury._error_detail("Forbidden: scope") == "Forbidden: scope"


def test_diagnostic_token_type_and_403(client, fake, monkeypatch):
    monkeypatch.setenv("MERCURY_SANDBOX_TOKEN", "secret-token:mercury_sandbox_XYZ")
    r = client.get("/v1/mercury/diagnostic", headers=KEY)
    assert r.json()["token_type"] == "sandbox" and r.json()["accounts_ok"] is True
    assert "XYZ" not in r.text
    monkeypatch.setattr(mercury, "get_accounts", lambda: (_ for _ in ()).throw(
        mercury.MercuryRejected("Mercury HTTP 403: IP not whitelisted")))
    r = client.get("/v1/mercury/diagnostic", headers=KEY)
    assert r.status_code == 200 and "IP not whitelisted" in r.json()["detail"]
    monkeypatch.setenv("MERCURY_SANDBOX_TOKEN", "secret-token:mercury_production_XYZ")
    assert mercury.token_type() == "production"
    assert client.get("/v1/mercury/diagnostic").status_code == 401


def _acct(id_, name, routing, kind="checking", balance=100.0, **kw):
    return {"id": id_, "name": name, "status": "active", "type": "mercury",
            "kind": kind, "routingNumber": routing,
            "accountNumber": "555444333", "availableBalance": balance,
            "currentBalance": balance, **kw}


def test_setup_mixed_banks_picks_same_bank(client, fake, monkeypatch):
    # Live failure shape: richest checking is cross-bank to richest savings.
    accounts = [
        _acct("a"*8+"-evolve-check", "Evolve Checking", "091311229", balance=9999),
        _acct("b"*8+"-test-save", "Test Savings", "021000021", "savings", 8888),
        _acct("c"*8+"-test-check", "Test Checking", "021000021", balance=500),
        _acct("d"*8+"-ext", "External", "091311229", balance=7777, type="external"),
        _acct("e"*8+"-closed", "Closed", "091311229", balance=6666, status="archived"),
    ]
    monkeypatch.setattr(mercury, "get_accounts", lambda: accounts)
    r = client.post("/v1/mercury/sandbox/setup", headers=KEY)
    assert r.status_code == 200, r.text
    body = r.json()
    assert (body["source"]["name"], body["destination"]["name"]) == (
        "Test Checking", "Test Savings")
    assert body["same_underlying_bank"] is True
    assert body["routing_last4"] == "...0021"
    for secret in ("091311229", "021000021", "555444333", "TESTONLY"):
        assert secret not in r.text
    assert mercury._compatible_pair(list(reversed(accounts)))[0]["name"] == "Test Checking"


def test_setup_no_compatible_pair_errors_clearly(client, fake, monkeypatch):
    monkeypatch.setattr(mercury, "get_accounts", lambda: [
        _acct("a"*12, "Bank A", "091311229"),
        _acct("b"*12, "Bank B", "021000021", "savings")])
    r = client.post("/v1/mercury/sandbox/setup", headers=KEY)
    assert r.status_code == 503
    assert "same underlying bank" in r.json()["detail"]
    assert "091311229" not in r.text and "021000021" not in r.text
    assert mercury.configured_accounts() is None


def test_resetup_replaces_when_off_blocked_when_on(client, fake, monkeypatch):
    assert client.post("/v1/mercury/sandbox/setup", headers=KEY).status_code == 200
    mercury.create_job("mercury-sandbox-1", 100)  # history must survive
    monkeypatch.setattr(mercury, "get_accounts", lambda: [
        _acct("f"*12, "New Checking", "091311229", balance=900),
        _acct("g"*12, "New Savings", "091311229", "savings", 10)])
    body = client.post("/v1/mercury/sandbox/setup", headers=KEY).json()
    assert body["source"]["name"] == "New Checking"
    assert mercury.configured_accounts()["source_account_id"] == "f"*12
    assert mercury.get_job("mercury-sandbox-1") is not None
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    r = client.post("/v1/mercury/sandbox/setup", headers=KEY)
    assert r.status_code == 503 and "disable" in r.json()["detail"]
    assert mercury.configured_accounts()["source_account_id"] == "f"*12
