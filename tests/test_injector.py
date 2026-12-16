"""Mock-only Injector tests. No network, no real token, no real money."""
import os, sys
import pytest
from fastapi.testclient import TestClient
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import db, injector, mercury, mercury_worker, server
from test_mercury import FakeMercury, KEY, SRC, DST

@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path/"b.db"))
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_API_KEY", "test-operator-key")
    for n in list(os.environ):
        if n.startswith(("MERCURY_", "PLAID_", "INJECTOR_")) or n in (
                "PAYOUTS_ENABLED", "DOCS_ENABLED", "BLAZE_RATE_LIMIT_PER_MINUTE"):
            monkeypatch.delenv(n, raising=False)
    server.reset_rate_limits(); db.init_db()

@pytest.fixture
def client(): return TestClient(server.app)

class Feed:
    """Mutable mock Mercury: accounts plus a transaction list."""
    def __init__(self, balance=0.0):
        self.fake = FakeMercury(balance=balance)
        # Production pair, both enrolled and polled: an unexplained
        # $10 in the destination would (correctly) read as drift.
        self.fake.dst_balance = 0.0
        self.txns, self.reads, self.by_account = [], [], {}
    def transactions(self, account_id, *, start, end, limit, offset):
        self.reads.append((account_id, start, end, limit, offset))
        rows = self.by_account.get(
            account_id, self.txns if account_id == SRC else [])
        return rows[offset:offset + limit]

@pytest.fixture
def feed(monkeypatch):
    f = Feed()
    monkeypatch.setattr(mercury, "get_accounts", f.fake.accounts)
    monkeypatch.setattr(mercury, "create_transfer", f.fake.transfer)
    monkeypatch.setattr(mercury, "get_transaction", f.fake.transaction)
    monkeypatch.setattr(mercury, "list_transactions", f.transactions)
    return f

def prod(monkeypatch):
    monkeypatch.setenv("MERCURY_ENV", "production")
    monkeypatch.setenv("MERCURY_PRODUCTION_ENABLED", "true")
    monkeypatch.setenv("MERCURY_PRODUCTION_TOKEN",
                       "secret-token:mercury_production_TESTONLY")

def confirm(client):
    a = client.get("/v1/mercury/accounts", headers=KEY).json()["accounts"]
    r = client.post("/v1/mercury/production/confirm-accounts", headers=KEY,
                    json={"source_account_ref": a[0]["account_ref"],
                          "destination_account_ref": a[1]["account_ref"],
                          "confirm": True})
    assert r.status_code == 200, r.text

def dep(id_, dollars, status="sent", **kw):
    return {"id": id_, "amount": dollars, "status": status,
            "kind": "externalTransfer", "createdAt": "2026-12-11T00:00:00Z",
            "postedAt": "2026-12-11T01:00:00Z", **kw}

def entries():
    conn = db.get_conn(); cur = conn.cursor()
    cur.execute("SELECT amount_cents, kind, reference FROM ledger_entries "
                "ORDER BY created_at, reference")
    rows = cur.fetchall(); conn.close(); return rows

def test_production_only_unconfigured_and_disabled(client, feed, monkeypatch):
    assert client.post("/v1/mercury/injector/run-once",
                       headers=KEY).status_code == 403  # sandbox dummy money
    prod(monkeypatch)
    out = injector.run_once()  # no confirmed source: poll nothing
    assert out["configured"] is False and feed.reads == []
    confirm(client)
    monkeypatch.setenv("INJECTOR_ENABLED", "false")
    assert injector.run_once()["injector_enabled"] is False and feed.reads == []
    monkeypatch.delenv("INJECTOR_ENABLED")
    assert injector.injector_enabled() is True  # reading defaults on
    assert mercury.transfers_enabled() is False  # transfers unchanged

def test_pending_not_credited_sent_credited_once(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    feed.txns = [dep("deposit-aaaa-0001", 2.00, "pending"),
                 dep("zero-0002", 0.00),                  # no money moved
                 dep("dead-0003", 9.00, "failed")]       # dead on arrival
    out = injector.run_once()
    assert out["injected_net_cents"] == 0 and entries() == []
    assert out["outcomes"]["pending"] == 1
    feed.txns[0] = dep("deposit-aaaa-0001", 2.50)  # sent, final amount moved
    feed.fake.balance = 2.50
    out = injector.run_once()
    assert out["injected_net_cents"] == 250 and out["drift"] is False
    assert entries() == [(250, "MERCURY_INJECTION", "injection:deposit-aaaa-0001")]
    for _ in range(3):  # behind the scenes forever: never double-credit
        assert injector.run_once()["injected_net_cents"] == 250
    assert len(entries()) == 1
    r = client.get("/v1/mercury/injections", headers=KEY)
    assert r.json()["injections"][0]["transaction_id"] == "...0001"
    for secret in ("deposit-aaaa-0001", SRC, "TESTONLY", "999888777"):
        assert secret not in r.text
    assert client.get("/v1/mercury/injections").status_code == 401

def test_reversal_compensating_entry_and_drift(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    feed.txns = [dep("deposit-bbbb-0001", 10.00)]; feed.fake.balance = 10.00
    assert injector.run_once()["drift"] is False
    feed.fake.balance = 7.00  # unseen drop (no txn in feed)
    out = injector.run_once()
    assert out["drift"] is True and out["drift_cents"] == -300
    assert out["injected_net_cents"] == 1000  # flagged, never auto-fixed
    feed.txns = [dep("deposit-bbbb-0001", 10.00, "reversed")]
    feed.fake.balance = 0.0
    out = injector.run_once()
    assert out["injected_net_cents"] == 0
    assert [e[0] for e in entries()] == [1000, -1000]  # compensating, no delete
    injector.run_once(); assert len(entries()) == 2  # reversal also once

def test_spend_needs_both_balances_and_own_legs_excluded(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    feed.fake.balance = 500.00  # real balance, but Blaze saw nothing arrive
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    q = lambda k: client.post("/v1/mercury/transfers", headers=KEY,
                              json={"idempotency_key": k, "amount_cents": 100})
    assert q("mercury-prod-1").status_code == 200
    out = mercury_worker.run_once()
    # Transient pre-write condition: not terminally consumed.
    assert out["processed"]["status"] == "QUEUED"
    assert out["blocked_reasons"] == ["insufficient_injector_pool"]
    assert "injected" in out["processed"]["failure_reason"]
    assert mercury.list_holds()[0]["status"] == "ACTIVE"
    assert feed.fake.calls == []  # no injection, no transfer
    # Deposit lands; the worker's own injector cycle credits it first,
    # and the SAME queued job (still inside the daily cap) now sends.
    feed.txns = [dep("deposit-cccc-0001", 500.00)]
    out = mercury_worker.run_once()
    assert out["processed"]["status"] == "SUBMITTED" and len(feed.fake.calls) == 1
    assert out["processed"]["idempotency_key"] == "mercury-prod-1"
    # Blaze's own legs appear in the feed: never re-injected.
    feed.txns += [{"id": "credit-1", "amount": 1.00, "status": "sent"},
                  {"id": "debit-1", "amount": -1.00, "status": "sent"}]
    out = injector.run_once()
    assert out["outcomes"]["skipped_own_transfer_leg"] == 2  # debit too
    assert out["injected_net_cents"] == 50_000 and out["spent_cents"] == 100

def test_injector_failure_claims_nothing(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    feed.txns = [dep("deposit-dddd-0001", 500.00)]; feed.fake.balance = 500.00
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    client.post("/v1/mercury/transfers", headers=KEY,
                json={"idempotency_key": "mercury-prod-1", "amount_cents": 100})
    monkeypatch.setattr(mercury, "list_transactions",
                        lambda *a, **k: (_ for _ in ()).throw(
                            mercury.MercuryUnknown("Mercury HTTP 500")))
    out = mercury_worker.run_once()
    assert out["processed"] is None and feed.fake.calls == []
    assert mercury.get_job("mercury-prod-1")["status"] == "QUEUED"  # retryable
    r = client.post("/v1/mercury/injector/run-once", headers=KEY)
    assert r.status_code == 502

def test_worker_off_still_injects_and_pagination(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    feed.txns = [dep(f"deposit-{i:04d}-xxxx", 0.01) for i in range(1001)]
    feed.fake.balance = 10.01
    out = mercury_worker.run_once()  # transfers off, injector behind scenes
    assert out["transfers_enabled"] is False and out["processed"] is None
    assert out["injector"]["injected_net_cents"] == 1001
    assert out["injector"]["transactions_seen"] == 1001  # second page read
    assert feed.reads[0][1] < feed.reads[0][2]  # explicit window, not 30d default

def test_sandbox_worker_untouched(client, feed, monkeypatch):
    feed.fake.balance = 500.00
    assert client.post("/v1/mercury/sandbox/setup", headers=KEY).status_code == 200
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    client.post("/v1/mercury/transfers", headers=KEY,
                json={"idempotency_key": "mercury-test-1", "amount_cents": 100})
    out = mercury_worker.run_once()  # dummy money: no injection required
    assert out["processed"]["status"] == "SUBMITTED" and feed.reads == []

def test_live_drift_old_26_in_26_out_is_zero(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    # Live first run, replayed: old sent deposits credited, $0 at Mercury.
    feed.txns = [dep("old-deposit-0001", 20.00), dep("old-deposit-0002", 6.00)]
    feed.fake.balance = 0.0
    out = injector.run_once()
    assert out["injected_net_cents"] == 2600 and out["drift_cents"] == -2600
    # The 9 sent non-Blaze outflows the old code skipped, totalling $26.
    feed.txns += [dep(f"old-outflow-{i:04d}", -a) for i, a in enumerate(
        (5, 4, 3, 3, 2, 2, 2, 2.50, 2.50), 1)]
    out = injector.run_once()
    assert out["outcomes"]["outflow_recorded"] == 9
    assert out["injected_deposits_cents"] == 2600  # history preserved
    assert out["external_outflows_cents"] == -2600
    assert out["injected_net_cents"] == 0
    assert out["expected_source_balance_cents"] == 0 and out["drift"] is False
    n = len(entries())
    for _ in range(3):  # replay: never double-count either direction
        out = injector.run_once()
        assert out["injected_net_cents"] == 0 and out["drift"] is False
    assert len(entries()) == n == 11  # 2 credits + 9 outflows, no deletes
    assert sum(e[0] for e in entries()) == 0
    r = client.get("/v1/mercury/injections", headers=KEY)
    assert len(r.json()["external_outflows"]) == 9
    assert "old-outflow-0001" not in r.text  # masked

def test_outflow_pending_reversal_and_guards(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    feed.txns = [dep("deposit-eeee-0001", 10.00),
                 dep("outflow-eeee-0002", -4.00, "pending"),
                 dep("outflow-dead-0003", -3.00, "failed")]  # dead on arrival
    feed.fake.balance = 10.00
    out = injector.run_once()
    assert out["injected_net_cents"] == 1000  # pending outflow not counted
    assert out["outcomes"]["pending_outflow"] == 1
    feed.txns[1] = dep("outflow-eeee-0002", -4.25)  # sent, final amount
    feed.fake.balance = 5.75
    out = injector.run_once()
    assert out["injected_net_cents"] == 575 and out["drift"] is False
    feed.txns[1] = dep("outflow-eeee-0002", -4.25, "reversed")
    feed.fake.balance = 10.00
    out = injector.run_once()  # money came back: compensating +425
    assert out["injected_net_cents"] == 1000 and out["drift"] is False
    assert [e[0] for e in entries()] == [1000, -425, 425]
    injector.run_once(); assert len(entries()) == 3  # reversal once
    # Same ID flipping sign is flagged, never applied in both tables.
    feed.txns = [dep("deposit-eeee-0001", -10.00)]
    out = injector.run_once()
    assert out["outcomes"]["direction_mismatch"] == 1
    assert out["injected_net_cents"] == 1000 and len(entries()) == 3

def test_outflows_block_spending(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    feed.txns = [dep("deposit-ffff-0001", 26.00), dep("outflow-ffff-0002", -26.00)]
    feed.fake.balance = 500.00  # isolate the ledger rule from the balance rule
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    assert client.post("/v1/mercury/transfers", headers=KEY,
                       json={"idempotency_key": "mercury-prod-1",
                             "amount_cents": 100}).status_code == 200
    out = mercury_worker.run_once()
    assert out["processed"]["status"] == "QUEUED"  # transient, not consumed
    assert out["blocked_reasons"] == ["insufficient_injector_pool"]
    assert "injected" in out["processed"]["failure_reason"]
    assert mercury.list_holds()[0]["status"] == "ACTIVE"
    assert feed.fake.calls == []  # $26 in, $26 out: nothing to spend

def test_late_learned_own_leg_corrected_not_double_counted(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    feed.txns = [dep("deposit-gggg-0001", 10.00), dep("debit-gggg-0002", -1.00)]
    feed.fake.balance = 9.00
    assert injector.run_once()["injected_net_cents"] == 900  # leg ID unknown yet
    conn = db.get_conn(); cur = conn.cursor()  # UNKNOWN resolved: it was Blaze
    cur.execute("INSERT INTO mercury_transfer_jobs (idempotency_key, request_hash,"
                " amount_cents, currency, status, debit_transaction_id,"
                " created_at, updated_at) VALUES ('k1','h',100,'USD','SETTLED',"
                "'debit-gggg-0002','2026-12-11','2026-12-11')")
    conn.commit(); conn.close()
    out = injector.run_once()
    assert out["outcomes"]["own_leg_corrected"] == 1
    assert out["injected_net_cents"] == 1000 and out["spent_cents"] == 100
    assert out["drift"] is False  # counted once, as a job
    injector.run_once(); assert len(entries()) == 3  # correction once, no delete
