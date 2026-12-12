"""Scaled authoritative Injector tests. Mocks only, no real money.

Credit authority, deposit orders, provider stubs, cycle lock/retries/
metrics, and the pool/vault model (holds, BIGINT cents, no holding cap).
"""
import os, sys
import pytest
from fastapi.testclient import TestClient
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import db, deposit_intents, deposit_providers, injector, mercury, mercury_worker, server
from test_injector import Feed, confirm, dep, entries, prod
from test_mercury import KEY, SRC

@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path/"b.db"))
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_API_KEY", "test-operator-key")
    for n in list(os.environ):
        if n.startswith(("MERCURY_", "PLAID_", "INJECTOR_")) or n in (
                "PAYOUTS_ENABLED", "DOCS_ENABLED", "BLAZE_RATE_LIMIT_PER_MINUTE"):
            monkeypatch.delenv(n, raising=False)
    monkeypatch.setenv("INJECTOR_READ_BACKOFF_BASE_MS", "0")  # fast retries
    server.reset_rate_limits(); db.init_db()

@pytest.fixture
def client(): return TestClient(server.app)

@pytest.fixture
def feed(monkeypatch):
    f = Feed()
    monkeypatch.setattr(mercury, "get_accounts", f.fake.accounts)
    monkeypatch.setattr(mercury, "create_transfer", f.fake.transfer)
    monkeypatch.setattr(mercury, "get_transaction", f.fake.transaction)
    monkeypatch.setattr(mercury, "list_transactions", f.transactions)
    return f

def order(client, key, cents, **kw):
    return client.post("/v1/mercury/injector/deposit-intents", headers=KEY,
                       json={"idempotency_key": key, "amount_cents": cents, **kw})

# --- 1. credit authority ---------------------------------------------------

def test_production_credits_only_from_injector(client, feed, monkeypatch):
    db.fund_pool(1000, "sandbox-fund-1")  # sandbox unchanged
    job, _ = db.claim_payout("plaid-job-1", 400, "h")
    prod(monkeypatch); confirm(client)
    with pytest.raises(db.LedgerCreditRefused):
        db.fund_pool(100, "sneaky-1")
    with pytest.raises(db.LedgerCreditRefused):  # kind spoofing included
        db.fund_pool(100, "sneaky-2", kind="MERCURY_INJECTION")
    with pytest.raises(db.LedgerCreditRefused):
        db.claim_payout("plaid-job-2", 100, "h")
    with pytest.raises(db.LedgerCreditRefused):  # release is a credit
        db.transition_job("plaid-job-1", (db.RESERVED,), db.FAILED,
                          release_reservation=True)
    assert db.get_job("plaid-job-1")["status"] == db.RESERVED  # untouched
    conn = db.get_conn()
    for amount, kind, kw in [(100, "SANDBOX_FUNDING", {}),
                             (100, "MERCURY_INJECTION", {}),  # not via Injector
                             (-100, "MERCURY_INJECTION", {"via_injector": True}),
                             (100, "MADE_UP", {"via_injector": True}),
                             (0, "MERCURY_INJECTION", {"via_injector": True})]:
        with pytest.raises(db.LedgerCreditRefused):
            db.insert_ledger_entry(conn.cursor(), "x", amount, kind, "r", **kw)
    conn.close()
    assert client.post("/v1/sandbox/fund", headers=KEY, json={
        "reference": "sandbox-fund-2", "amount_cents": 100}).status_code == 403
    # Mercury queueing is negative-only, and a real deposit still credits.
    mercury.create_job("mercury-prod-1", 100)
    feed.txns = [dep("deposit-auth-0001", 5.00)]; feed.fake.balance = 5.00
    assert injector.run_once()["injected_net_cents"] == 500
    kinds = {(a > 0, k) for a, k, _ in entries() if "sandbox" not in k.lower()}
    assert (True, "MERCURY_INJECTION") in kinds

# --- 2. deposit orders ------------------------------------------------------

def test_order_never_spendable_settles_oldest_exact_once(client, feed, monkeypatch):
    assert order(client, "order-aaaa-1", 500).status_code == 403  # sandbox
    prod(monkeypatch)
    assert order(client, "order-aaaa-1", 500).status_code == 403  # unconfirmed
    confirm(client)
    r = order(client, "order-aaaa-1", 500)
    assert r.status_code == 200 and r.json()["status"] == "CREATED"
    assert r.json()["credits_ledger"] is False and r.json()["destination_account"]
    assert order(client, "order-bbbb-2", 500).status_code == 200
    assert entries() == [] and injector.pool_balance()["available_cents"] == 0
    out = injector.run_once()  # watching now, still no money
    assert out["intents_settled"] == 0
    assert deposit_intents.get_intent("order-aaaa-1")["status"] == "AWAITING_SETTLEMENT"
    feed.txns = [dep("deposit-ord-0001", 5.00, "pending")]
    injector.run_once()
    assert deposit_intents.get_intent("order-aaaa-1")["status"] == "AWAITING_SETTLEMENT"
    feed.txns = [dep("deposit-ord-0001", 5.00)]; feed.fake.balance = 5.00
    out = injector.run_once()
    assert out["intents_settled"] == 1 and out["injected_net_cents"] == 500
    first = deposit_intents.get_intent("order-aaaa-1")
    assert first["status"] == "SETTLED" and first["settled_transaction"] == "...0001"
    assert deposit_intents.get_intent("order-bbbb-2")["status"] == "AWAITING_SETTLEMENT"
    injector.run_once()  # one deposit never settles two orders
    assert deposit_intents.get_intent("order-bbbb-2")["status"] == "AWAITING_SETTLEMENT"
    feed.txns += [dep("deposit-ord-0002", 5.00)]; feed.fake.balance = 10.00
    assert injector.run_once()["intents_settled"] == 1
    assert deposit_intents.get_intent("order-bbbb-2")["status"] == "SETTLED"
    assert client.get("/v1/mercury/injector/deposit-intents").status_code == 401
    r = client.get("/v1/mercury/injector/deposit-intents", headers=KEY)
    assert "deposit-ord-0001" not in r.text and SRC not in r.text  # masked

def test_unmatched_cancelled_expired_still_credit_real_money(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    order(client, "order-cccc-1", 500)
    feed.txns = [dep("deposit-unm-0001", 4.00)]; feed.fake.balance = 4.00
    out = injector.run_once()  # different amount: real money, unmatched
    assert out["injected_net_cents"] == 400 and out["intents_settled"] == 0
    r = client.post("/v1/mercury/injector/deposit-intents/order-cccc-1/cancel",
                    headers=KEY)
    assert r.json()["status"] == "CANCELLED"
    assert client.post("/v1/mercury/injector/deposit-intents/order-cccc-1/cancel",
                       headers=KEY).json()["status"] == "CANCELLED"  # idempotent
    order(client, "order-dddd-2", 500)
    conn = db.get_conn()  # backdate expiry
    conn.cursor().execute("UPDATE deposit_intents SET expires_at='2020-01-01' "
                          "WHERE idempotency_key='order-dddd-2'")
    conn.commit(); conn.close()
    feed.txns += [dep("deposit-unm-0002", 5.00)]; feed.fake.balance = 9.00
    out = injector.run_once()
    assert out["injected_net_cents"] == 900 and out["intents_settled"] == 0
    assert deposit_intents.get_intent("order-dddd-2")["status"] == "EXPIRED"
    assert client.post("/v1/mercury/injector/deposit-intents/order-dddd-2/cancel",
                       headers=KEY).status_code == 409
    assert client.get("/v1/mercury/injector/deposit-intents/nope-nope",
                      headers=KEY).status_code == 404

def test_reversed_deposit_fails_its_order(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    order(client, "order-eeee-1", 500)
    feed.txns = [dep("deposit-rev-0001", 5.00)]; feed.fake.balance = 5.00
    injector.run_once()
    assert deposit_intents.get_intent("order-eeee-1")["status"] == "SETTLED"
    feed.txns = [dep("deposit-rev-0001", 5.00, "reversed")]; feed.fake.balance = 0
    injector.run_once()
    intent = deposit_intents.get_intent("order-eeee-1")
    assert intent["status"] == "FAILED" and "reversed" in intent["failure_reason"]
    assert injector.pool_balance()["held_cents"] == 0

def test_intent_caps_idempotency_and_pull_stub(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    monkeypatch.setenv("INJECTOR_DAILY_INTENT_MAX_CENTS", "6000")
    assert order(client, "order-ffff-1", 10_001).status_code == 422  # $100/order
    r = order(client, "order-ffff-1", 5000); assert r.json()["created"] is True
    r = order(client, "order-ffff-1", 5000); assert r.json()["created"] is False
    assert order(client, "order-ffff-1", 4000).status_code == 409  # hash conflict
    assert order(client, "order-gggg-2", 2000).status_code == 422  # daily cap
    assert order(client, "order-hhhh-3", 100, provider="nope").status_code == 409
    r = order(client, "order-pull-1", 100, provider="external_pull")
    assert r.status_code == 403 and "disabled" in r.json()["detail"]
    monkeypatch.setenv("INJECTOR_EXTERNAL_PULL_ENABLED", "true")
    assert order(client, "order-pull-1", 100,
                 provider="external_pull").status_code == 403  # no credentials
    monkeypatch.setenv("INJECTOR_EXTERNAL_PULL_API_KEY", "test-only-not-real")
    r = order(client, "order-pull-1", 100, provider="external_pull")
    assert r.status_code == 501 and "not implemented" in r.json()["detail"]
    assert deposit_intents.get_intent("order-pull-1") is None  # no row, no fake
    assert entries() == []

# --- 3. providers -----------------------------------------------------------

def test_provider_interface_and_honest_stub(monkeypatch):
    det, pull = (deposit_providers.MercuryDetectionProvider(),
                 deposit_providers.ExternalPullProvider())
    assert isinstance(det, deposit_providers.DepositProvider)
    assert isinstance(pull, deposit_providers.DepositProvider)
    with pytest.raises(deposit_providers.DepositProviderError,
                       match="no external pull"):
        det.initiate_deposit(idempotency_key="k", amount_cents=100)
    monkeypatch.setenv("INJECTOR_EXTERNAL_PULL_ENABLED", "true")
    monkeypatch.setenv("INJECTOR_EXTERNAL_PULL_API_KEY", "test-only")
    with pytest.raises(deposit_providers.DepositProviderNotImplemented):
        pull.list_settlement_page(account_id="a", start="", end="",
                                  limit=1, offset=0)

# --- 4. scale: pages, retries, lock, metrics, loop --------------------------

def test_streaming_pagination_config_and_truncation(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    feed.txns = [dep(f"deposit-pg-{i:04d}", 0.01) for i in range(5)]
    feed.fake.balance = 0.05
    monkeypatch.setenv("INJECTOR_PAGE_SIZE", "2")
    monkeypatch.setenv("INJECTOR_MAX_PAGES", "2")
    out = injector.run_once()
    # 2 capped pages on the primary + 1 empty page on the enrolled
    # destination: every enrolled account is polled each cycle.
    assert (out["transactions_seen"], out["pages_read"], out["truncated"]) == (4, 3, True)
    monkeypatch.setenv("INJECTOR_MAX_PAGES", "10")
    out = injector.run_once()
    assert out["transactions_seen"] == 5 and out["truncated"] is False
    assert out["injected_net_cents"] == 5  # replayed pages never double-credit
    monkeypatch.setenv("INJECTOR_PAGE_SIZE", "1001")
    with pytest.raises(mercury.MercuryConfigError):
        injector.page_size()

def test_bounded_retries_transient_only(client, feed, monkeypatch):
    delays, calls = [], []
    def flaky():
        calls.append(1)
        if len(calls) < 3: raise mercury.MercuryUnknown("Mercury HTTP 429")
        return "ok"
    monkeypatch.setenv("INJECTOR_READ_BACKOFF_BASE_MS", "500")
    assert injector._with_retries(flaky, sleep=delays.append,
                                  jitter=lambda a, b: 0) == "ok"
    assert delays == [0.5, 1.0]  # exponential, bounded
    prod(monkeypatch); confirm(client)
    monkeypatch.setenv("INJECTOR_READ_BACKOFF_BASE_MS", "0")
    real, seen = feed.transactions, []
    def twice_down(*a, **k):
        seen.append(1)
        if len(seen) <= 2: raise mercury.MercuryUnknown("Mercury HTTP 500")
        return real(*a, **k)
    monkeypatch.setattr(mercury, "list_transactions", twice_down)
    feed.txns = [dep("deposit-rty-0001", 1.00)]; feed.fake.balance = 1.00
    assert injector.run_once()["injected_net_cents"] == 100
    seen.clear()
    def rejected(*a, **k):
        seen.append(1); raise mercury.MercuryRejected("Mercury HTTP 401")
    monkeypatch.setattr(mercury, "list_transactions", rejected)
    with pytest.raises(mercury.MercuryRejected):
        injector.run_once()
    assert len(seen) == 1  # auth errors never retry
    last = injector.recent_cycles()[0]
    assert last["status"] == "FAILED" and last["error_class"] == "MercuryRejected"

def test_cycle_lock_contention_metrics_and_health(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    feed.txns = [dep("deposit-lck-0001", 3.00)]; feed.fake.balance = 3.00
    lock = injector._acquire_cycle_lock()
    try:
        out = injector.run_once()
        assert out["skipped"] is True and entries() == []
        worker = mercury_worker.run_once()  # stale ledger: claim nothing
        assert worker["processed"] is None and "in progress" in worker["detail"]
    finally:
        lock.release()
    assert injector.run_once()["injected_net_cents"] == 300
    r = client.get("/v1/mercury/injector/health", headers=KEY)
    body = r.json()
    assert body["last_cycle"]["status"] == "OK"
    assert body["last_cycle"]["transactions_seen"] == 1
    assert [c["status"] for c in body["recent_cycles"]][:2] == ["OK", "SKIPPED"]
    assert body["external_pull"]["implemented"] is False
    assert body["transfers_enabled"] is False and body["pool"]["held_cents"] == 300
    for secret in (SRC, "TESTONLY", "deposit-lck-0001", "999888777"):
        assert secret not in r.text
    assert client.get("/v1/mercury/injector/health").status_code == 401

def test_loop_survives_errors_with_backoff():
    delays, calls = [], []
    def cycle():
        calls.append(1)
        if len(calls) <= 2: raise RuntimeError("provider down")
        return {"ok": True}
    injector.run_forever(10, max_cycles=4, sleep=delays.append, cycle=cycle)
    assert len(calls) == 4 and delays == [20, 40, 10]  # backoff, then reset

# --- 5. pool / vault ---------------------------------------------------------

def test_large_holding_no_limit_holds_and_pending(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    # $50,000,000.01 mock = 5,000,000,001 cents: past 32-bit, cent-exact,
    # no intent needed, order caps irrelevant, transfer cap still $1.
    feed.txns = [dep("deposit-big-0001", 50_000_000.01),
                 dep("deposit-big-0002", 1000.00, "pending")]
    feed.fake.balance = 50_000_000.01
    injector.run_once()
    pool = client.get("/v1/mercury/injector/pool", headers=KEY).json()
    assert pool["held_cents"] == 5_000_000_001 > 2**32
    assert pool["holding_limit_cents"] is None
    assert pool["pending_deposits_cents"] == 100_000
    assert pool["available_cents"] == 5_000_000_001  # pending NOT spendable
    assert pool["transfer_caps"] == {"max_transfer_cents": 100,
                                     "daily_max_cents": 100,
                                     "transfers_enabled": False}
    mercury.create_job("mercury-prod-1", 100)  # $1 job, durable hold
    pool = injector.pool_balance()
    assert pool["reserved_cents"] == 100
    assert pool["available_cents"] == 5_000_000_001 - 100
    assert mercury.list_holds()[0]["status"] == "ACTIVE"
    mercury.transition("mercury-prod-1", (mercury.QUEUED,), mercury.SUBMITTING)
    mercury.transition("mercury-prod-1", (mercury.SUBMITTING,), mercury.SUBMITTED)
    pool = injector.pool_balance()
    assert pool["spent_cents"] == 100 and pool["reserved_cents"] == 0
    assert pool["held_cents"] == 5_000_000_001 - 100
    mercury.transition("mercury-prod-1", (mercury.SUBMITTED,), mercury.REVERSED)
    pool = injector.pool_balance()  # reversal releases, no credit entry
    assert pool["held_cents"] == 5_000_000_001
    assert pool["released_holds_cents"] == 100
    conn = db.get_conn()  # BIGINT in DDL: Postgres 64-bit, SQLite int64
    for table in ("ledger_entries", "mercury_injections", "mercury_holds",
                  "deposit_intents", "mercury_transfer_jobs",
                  "mercury_external_outflows", "ledger_accounts"):
        types = {r[1]: r[2] for r in conn.cursor().execute(
            f"PRAGMA table_info({table})")}
        money = [c for c in types if c.endswith("_cents")]
        assert money and all(types[c] == "BIGINT" for c in money), table
    conn.close()

def test_failed_job_releases_hold_and_legacy_backfill(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    feed.txns = [dep("deposit-hld-0001", 10.00)]; feed.fake.balance = 10.00
    injector.run_once()
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    assert client.post("/v1/mercury/transfers", headers=KEY, json={
        "idempotency_key": "mercury-prod-1", "amount_cents": 100}).status_code == 200
    assert injector.pool_balance()["available_cents"] == 900
    feed.fake.balance = 0.0  # real balance gone: worker fails it, hold frees
    out = mercury_worker.run_once()
    assert out["processed"]["status"] == "FAILED" and feed.fake.calls == []
    pool = injector.pool_balance()
    assert pool["reserved_cents"] == 0 and pool["available_cents"] == 1000
    assert mercury.list_holds()[0]["status"] == "RELEASED"
    assert mercury.list_holds()[0]["released_at"]
    conn = db.get_conn()  # pre-holds job, as in a database from last tranche
    conn.cursor().execute(
        "INSERT INTO mercury_transfer_jobs (idempotency_key, request_hash,"
        " amount_cents, currency, status, created_at, updated_at) VALUES"
        " ('legacy-job-1','h',250,'USD','SETTLED','2026-12-01','2026-12-01')")
    conn.commit(); conn.close()
    mercury.init_mercury_db()
    legacy = [h for h in mercury.list_holds()
              if h["idempotency_key"] == "legacy-job-1"][0]
    assert legacy["status"] == "SPENT" and legacy["amount_cents"] == 250
    assert injector.pool_balance()["held_cents"] == 750
