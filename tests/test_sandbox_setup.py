"""Mock-only sandbox setup tests. No Plaid/network calls."""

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
FAKE_TOKEN = "fake-test-token-value"


@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path / "blaze.db"))
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_API_KEY", "test-operator-key")
    monkeypatch.setenv("PLAID_CLIENT_ID", "test-client")
    monkeypatch.setenv("PLAID_SECRET", "test-secret")
    monkeypatch.setenv("PLAID_LEGAL_NAME", "Test User")
    for name in ("PAYOUTS_ENABLED", "PLAID_ENV",
                 "PLAID_ACCESS_TOKEN", "PLAID_ACCOUNT_ID",
                 "PLAID_SANDBOX_SECRET", "PLAID_SANBOX_SECRET",
                 "PLAID_PRODUCTION_SECRET"):
        monkeypatch.delenv(name, raising=False)
    db.init_db()


def fake_client(calls, fail=None):
    def create_public_token(**kwargs):
        calls.append(("public", kwargs))
        if fail == "public":
            raise RuntimeError("provider down")
        return {"public_token": "public-test"}

    def exchange_public_token(**kwargs):
        calls.append(("exchange", kwargs))
        return {"access_token": FAKE_TOKEN, "item_id": "item-1"}

    def accounts_get(**kwargs):
        calls.append(("accounts", kwargs))
        if fail == "accounts":
            raise RuntimeError("provider down")
        return {"accounts": [
            {"account_id": "savings-1", "type": "depository",
             "subtype": "savings", "mask": "1111"},
            {"account_id": "checking-1", "type": "depository",
             "subtype": "checking", "mask": "2222"},
        ]}

    return SimpleNamespace(
        sandbox=SimpleNamespace(create_public_token=create_public_token),
        item=SimpleNamespace(exchange_public_token=exchange_public_token),
        accounts=SimpleNamespace(get=accounts_get),
    )


def install(monkeypatch, calls, fail=None):
    monkeypatch.setattr(
        server, "sandbox_setup_executor",
        lambda: tasks.create_sandbox_destination(client=fake_client(calls, fail)))


def test_setup_requires_auth_and_sandbox(monkeypatch):
    client = TestClient(server.app)
    assert client.post("/v1/sandbox/setup").status_code == 401
    monkeypatch.setenv("PLAID_ENV", "production")
    install(monkeypatch, [])
    assert client.post("/v1/sandbox/setup", headers=KEY).status_code == 403
    assert db.get_sandbox_destination() is None


def test_setup_stores_checking_and_never_returns_token(monkeypatch):
    calls = []
    install(monkeypatch, calls)
    r = TestClient(server.app).post("/v1/sandbox/setup", headers=KEY)
    assert r.status_code == 200, r.text
    assert r.json() == {
        "configured": True, "source": "database",
        "institution_id": "ins_109508", "account_mask": "2222",
        "account_type": "depository", "account_subtype": "checking",
        "payouts_enabled": False,
    }
    assert FAKE_TOKEN not in r.text and "checking-1" not in r.text
    assert calls[0][1]["initial_products"] == ["transfer"]
    stored = db.get_sandbox_destination()
    assert stored["account_id"] == "checking-1"


def test_second_setup_makes_no_provider_call(monkeypatch):
    calls = []
    install(monkeypatch, calls)
    client = TestClient(server.app)
    assert client.post("/v1/sandbox/setup", headers=KEY).status_code == 200
    first = len(calls)
    assert client.post("/v1/sandbox/setup", headers=KEY).status_code == 200
    assert len(calls) == first  # idempotent: no second test item


def test_failure_leaves_no_partial_config(monkeypatch):
    install(monkeypatch, [], fail="accounts")
    r = TestClient(server.app).post("/v1/sandbox/setup", headers=KEY)
    assert r.status_code == 502 and FAKE_TOKEN not in r.text
    assert db.get_sandbox_destination() is None


def test_stored_destination_satisfies_payout_config(monkeypatch):
    with pytest.raises(tasks.PayoutConfigError, match="sandbox/setup"):
        tasks.ensure_payout_config()
    tasks.create_sandbox_destination(client=fake_client([]))
    tasks.ensure_payout_config()  # no env token/account needed
    assert tasks.configured_destination()["account_id"] == "checking-1"


def test_env_destination_wins_and_half_env_is_an_error(monkeypatch):
    tasks.create_sandbox_destination(client=fake_client([]))
    monkeypatch.setenv("PLAID_ACCESS_TOKEN", "env-token")
    with pytest.raises(tasks.PayoutConfigError, match="together"):
        tasks.configured_destination()
    monkeypatch.setenv("PLAID_ACCOUNT_ID", "env-account")
    destination = tasks.configured_destination()
    assert destination["source"] == "environment"
    assert destination["account_id"] == "env-account"
    calls = []
    install(monkeypatch, calls)
    r = TestClient(server.app).post("/v1/sandbox/setup", headers=KEY)
    assert r.json()["source"] == "environment" and calls == []
    assert "env-token" not in r.text


def test_payout_uses_stored_destination_with_pinned_sdk_shape(monkeypatch):
    tasks.create_sandbox_destination(client=fake_client([]))
    seen = {}

    def authorize(**kwargs):
        seen.update(kwargs)
        return {"authorization": {"id": "a1", "decision": "approved"}}

    def create(**kwargs):
        assert kwargs["account_id"] == "checking-1"
        return {"transfer": {"id": "t1"}}

    fake = SimpleNamespace(transfer=SimpleNamespace(
        authorization=SimpleNamespace(create=authorize), create=create))
    monkeypatch.setattr(tasks, "_plaid_client", lambda: fake)
    db.fund_pool(1000, "fund-1")
    job, _ = db.claim_payout("job-0001", 100, "hash-1")
    assert tasks.execute_plaid_payout(job)["provider_transfer_id"] == "t1"
    assert seen["access_token"] == FAKE_TOKEN and seen["amount"] == "1.00"


def test_plaid_secret_precedence_and_aliases(monkeypatch):
    monkeypatch.setenv("PLAID_SANBOX_SECRET", "typo-alias")
    monkeypatch.setenv("PLAID_SANDBOX_SECRET", "sandbox-name")
    # Canonical PLAID_SECRET (set by fixture) wins over both aliases.
    assert tasks._plaid_secret() == "test-secret"
    monkeypatch.delenv("PLAID_SECRET")
    assert tasks._plaid_secret() == "sandbox-name"
    monkeypatch.delenv("PLAID_SANDBOX_SECRET")
    assert tasks._plaid_secret() == "typo-alias"
    tasks.ensure_status_config()  # typo alias alone unblocks sandbox


def test_production_secret_is_never_used(monkeypatch):
    monkeypatch.delenv("PLAID_SECRET")
    monkeypatch.setenv("PLAID_PRODUCTION_SECRET", "must-not-be-used")
    assert tasks._plaid_secret() is None
    with pytest.raises(tasks.PayoutConfigError, match="PLAID_SECRET"):
        tasks.ensure_status_config()
    with pytest.raises(tasks.PayoutConfigError, match="PLAID_SECRET"):
        tasks._plaid_client()


def test_secret_aliases_still_refused_outside_sandbox(monkeypatch):
    monkeypatch.delenv("PLAID_SECRET")
    monkeypatch.setenv("PLAID_SANBOX_SECRET", "typo-alias")
    monkeypatch.setenv("PLAID_ENV", "production")
    with pytest.raises(tasks.PayoutConfigError, match="sandbox"):
        tasks._plaid_secret()
    with pytest.raises(tasks.PayoutConfigError, match="sandbox"):
        tasks.ensure_status_config()


def test_plaid_client_receives_alias_secret(monkeypatch):
    monkeypatch.delenv("PLAID_SECRET")
    monkeypatch.setenv("PLAID_SANBOX_SECRET", "typo-alias")
    monkeypatch.setenv("PLAID_PRODUCTION_SECRET", "must-not-be-used")
    seen = {}
    fake_env = SimpleNamespace(PlaidEnvironment=SimpleNamespace(SANDBOX="sandbox"))
    fake_plaid = SimpleNamespace(Plaid=lambda **kw: seen.update(kw) or "client")
    monkeypatch.setitem(sys.modules, "plaid", fake_plaid)
    monkeypatch.setitem(sys.modules, "plaid.environment", fake_env)
    assert tasks._plaid_client() == "client"
    assert seen == {"environment": "sandbox",
                    "client_id": "test-client", "secret": "typo-alias"}
