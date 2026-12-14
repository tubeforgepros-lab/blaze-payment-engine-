"""Mock-only fiat proof report tests. No network, no real money."""
import os, sys
import pytest
from fastapi.testclient import TestClient
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import db, injector, mercury, server
from test_injector import Feed, confirm, dep, prod
from test_mercury import KEY, SRC, DST


@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path / "b.db"))
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_API_KEY", "test-operator-key")
    for n in list(os.environ):
        if n.startswith(("MERCURY_", "PLAID_", "INJECTOR_", "MOVEMENT",
                         "RECIPIENTS_", "INVOICES_", "WEBHOOKS_")) or n in (
                "PAYOUTS_ENABLED", "DOCS_ENABLED",
                "BLAZE_RATE_LIMIT_PER_MINUTE"):
            monkeypatch.delenv(n, raising=False)
    server.reset_rate_limits(); db.init_db()


@pytest.fixture
def client():
    return TestClient(server.app)


@pytest.fixture
def feed(monkeypatch):
    f = Feed()
    monkeypatch.setattr(mercury, "get_accounts", f.fake.accounts)
    monkeypatch.setattr(mercury, "create_transfer", f.fake.transfer)
    monkeypatch.setattr(mercury, "get_transaction", f.fake.transaction)
    monkeypatch.setattr(mercury, "list_transactions", f.transactions)
    return f


def rail(out, name):
    return next(r for r in out["rails"] if r["rail"] == name)


def test_auth_and_production_only(client, feed, monkeypatch):
    assert client.get("/v1/mercury/fiat-proof").status_code == 401
    assert client.get("/v1/mercury/fiat-proof",
                      headers=KEY).status_code == 403  # sandbox dummy money


def test_zero_balance_exact_missing_pieces(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    r = client.get("/v1/mercury/fiat-proof", headers=KEY)
    assert r.status_code == 200, r.text
    out = r.json()
    assert out["read_only"] is True and out["money_moved"] is False
    assert out["mercury_read_ok"] is True and len(out["accounts"]) == 2
    assert all(a["enrolled"] for a in out["accounts"])
    assert out["pool"]["available_cents"] == 0
    assert out["reconciliation"]["drift"] is False
    assert out["reconciliation"]["drift_cents"] == 0
    assert out["automation"]["enabled_rules"] == 0
    assert out["caps"]["internal_max_transfer_cents"] == 100
    assert out["gates"]["MOVEMENTS_EXTERNAL_ENABLED"] is False
    internal = rail(out, "internal_transfer")
    assert internal["infrastructure_ready"] is False
    assert any("funded settled" in m for m in internal["missing_pieces"])
    assert any("specific amount" in m
               for m in internal["per_transfer_requirements"])
    ach = rail(out, "ach")
    assert any("MOVEMENTS_EXTERNAL_ENABLED" in m
               for m in ach["missing_pieces"])
    assert any("MOVEMENT_ACH_ENABLED" in m for m in ach["missing_pieces"])
    assert any("recipient" in m for m in ach["per_transfer_requirements"])
    approval = rail(out, "international_wire_approval")
    assert any("token scope" in m for m in approval["missing_pieces"])
    assert feed.fake.calls == []  # no Mercury write, ever
    for secret in (SRC, DST, "999888777", "021000021", "TESTONLY"):
        assert secret not in r.text


def test_funded_drift_and_transaction_record(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    feed.txns = [dep("deposit-proof-0001", 2.50)]
    feed.fake.balance = 2.50
    injector.run_once()
    out = client.get("/v1/mercury/fiat-proof", headers=KEY).json()
    assert out["pool"]["available_cents"] == 250
    assert out["summary"]["available"] == "$2.50"
    assert rail(out, "internal_transfer")["infrastructure_ready"] is True
    record = out["reconciliation_record"]
    assert record[0]["transaction_id"] == "deposit-proof-0001"
    assert record[0]["amount_cents"] == 250
    assert record[0]["account"].startswith("...")
    # Unseen Mercury drop: drift to the cent, rail no longer ready.
    feed.fake.balance = 2.49
    out = client.get("/v1/mercury/fiat-proof", headers=KEY).json()
    assert out["reconciliation"]["drift_cents"] == -1
    assert rail(out, "internal_transfer")["infrastructure_ready"] is False
    assert feed.fake.calls == []


def test_mercury_read_failure_is_unknown_not_zero(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)

    def boom():
        raise mercury.MercuryUnknown("Mercury request outcome unknown: URLError")
    monkeypatch.setattr(mercury, "get_accounts", boom)
    out = client.get("/v1/mercury/fiat-proof", headers=KEY).json()
    assert out["mercury_read_ok"] is False
    assert "unknown" in out["mercury_read_error"]
    assert out["accounts"] == [] and out["summary"]["accounts_seen"] is None
    assert out["reconciliation"]["drift"] is None
    assert out["reconciliation"]["mercury_available_cents"] is None
    assert "not $0" in out["summary"]["headline"]
    assert all(not r["infrastructure_ready"] for r in out["rails"])
