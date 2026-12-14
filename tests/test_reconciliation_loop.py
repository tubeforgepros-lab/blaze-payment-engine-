"""Mock-only bounded reconciliation-loop tests. No network, no real
Mercury call, no real money, and no real sleeping: conftest zeroes the
intervals and the bounds tests inject a fake clock/sleep.

The rule under test throughout: SETTLED only when Mercury says sent.
Pending, read errors, unrecognised statuses and UNKNOWN never settle,
and a write is attempted exactly once however often we poll.
"""
import os, sys
import pytest
from fastapi.testclient import TestClient
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import db, injector, injector_automation, mercury, mercury_worker, movements
import reconciliation_loop, server
from test_mercury import KEY, SRC
from test_injector import Feed, entries
from test_movements import Calls, approve, enable, funded, order

@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path/"b.db"))
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_API_KEY", "test-operator-key")
    for n in list(os.environ):
        if n.startswith(("MERCURY_", "PLAID_", "INJECTOR_", "MOVEMENT")) or n in (
                "PAYOUTS_ENABLED", "DOCS_ENABLED", "RECIPIENTS_ENABLED",
                "INVOICES_ENABLED", "WEBHOOKS_ENABLED",
                "BLAZE_RATE_LIMIT_PER_MINUTE"):
            monkeypatch.delenv(n, raising=False)
    server.reset_rate_limits(); db.init_db()

@pytest.fixture
def client(): return TestClient(server.app)

@pytest.fixture
def feed(monkeypatch):
    f = Feed(); f.request = Calls(); f.leg_reads = []
    monkeypatch.setattr(mercury, "get_accounts", f.fake.accounts)
    monkeypatch.setattr(mercury, "create_transfer", f.fake.transfer)
    def transaction(account_id, transaction_id):
        f.leg_reads.append(transaction_id)
        return f.fake.legs[transaction_id]
    monkeypatch.setattr(mercury, "get_transaction", transaction)
    monkeypatch.setattr(mercury, "list_transactions", f.transactions)
    monkeypatch.setattr(mercury, "_request", f.request)
    return f

class Clock:
    def __init__(self): self.t, self.delays = 0.0, []
    def __call__(self): return self.t
    def sleep(self, delay): self.delays.append(delay); self.t += delay

def cfg(**kw):
    return {**reconciliation_loop.config(), "attempts": 5,
            "initial_seconds": 1.0, "max_interval_seconds": 5.0,
            "max_elapsed_seconds": 15.0, "backoff_multiplier": 2.0,
            "jitter": 0.0, **kw}

def legs(feed, status):
    for leg in feed.fake.legs.values(): leg["status"] = status

def queue(client, monkeypatch, key="recon-test-1"):
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    r = client.post("/v1/mercury/transfers", headers=KEY,
                    json={"idempotency_key": key, "amount_cents": 100})
    assert r.status_code == 200, r.text

def submitted(client, feed, monkeypatch):
    funded(client, feed, monkeypatch, 10.00); queue(client, monkeypatch)
    out = mercury_worker.run_once()  # pending legs, zero test intervals
    assert out["processed"]["status"] == "SUBMITTED" and len(feed.fake.calls) == 1
    return out

def test_write_then_poll_pending_to_sent_settles_once(client, feed, monkeypatch):
    funded(client, feed, monkeypatch, 10.00); queue(client, monkeypatch)
    reads = {"n": 0}
    def transaction(account_id, transaction_id):  # poll 1 pending, poll 2 sent
        reads["n"] += 1
        return {**feed.fake.legs[transaction_id],
                "status": "pending" if reads["n"] <= 2 else "sent"}
    monkeypatch.setattr(mercury, "get_transaction", transaction)
    out = mercury_worker.run_once()
    assert out["processed"]["status"] == "SETTLED"
    assert out["reconciliation"]["processed_poll"]["attempts"] == 2
    assert out["reconciliation"]["processed_poll"]["stopped"] == "not_pending"
    assert len(feed.fake.calls) == 1  # exactly one write, however many reads
    settled_entries = entries()
    assert injector.pool_balance()["held_cents"] == 1000  # moved, not created
    legs(feed, "sent")
    monkeypatch.setattr(mercury, "get_transaction",
                        lambda a, t: feed.fake.legs[t])
    again = mercury_worker.reconcile()
    assert again["metrics"]["settled_now"] == 0 and entries() == settled_entries
    assert mercury_worker.sync_job("recon-test-1")["status"] == "SETTLED"
    assert entries() == settled_entries and len(feed.fake.calls) == 1

def test_pending_exhausts_bounds_and_stays_pending(client, feed, monkeypatch):
    submitted(client, feed, monkeypatch)
    clock = Clock()
    job, poll = mercury_worker.poll_job(
        "recon-test-1", cfg=cfg(), sleep=clock.sleep, clock=clock)
    assert job["status"] == "SUBMITTED"  # time passing settles nothing
    assert poll["attempts"] == 5 and poll["stopped"] == "attempts_exhausted"
    assert clock.delays == [1.0, 2.0, 4.0, 5.0]  # backoff, interval-capped
    assert poll["elapsed_seconds"] == 12.0 and len(feed.fake.calls) == 1
    # Next cycle gets another bounded look, still no write.
    out = mercury_worker.reconcile()
    assert out["metrics"]["still_pending"] == 1 and out["metrics"]["writes"] == 0
    assert len(feed.fake.calls) == 1

def test_elapsed_deadline_and_jitter_bounds():
    clock = Clock()
    item, poll = reconciliation_loop.poll_pending(
        lambda: ({"status": "SUBMITTED"}, "unchanged"), ("SUBMITTED",),
        cfg=cfg(max_elapsed_seconds=2.5), sleep=clock.sleep, clock=clock)
    assert (poll["attempts"], poll["stopped"], clock.delays) == (2, "max_elapsed", [1.0])
    clock = Clock()
    _, poll = reconciliation_loop.poll_pending(
        lambda: ({"status": "SUBMITTED"}, "unchanged"), ("SUBMITTED",),
        cfg=cfg(), deadline=1.5, sleep=clock.sleep, clock=clock)
    assert poll["stopped"] == "cycle_deadline" and clock.t == 1.0
    clock = Clock()  # maximum positive jitter still cannot pass the cap
    reconciliation_loop.poll_pending(
        lambda: ({"status": "SUBMITTED"}, "unchanged"), ("SUBMITTED",),
        cfg=cfg(attempts=3, initial_seconds=4.0, jitter=0.5),
        sleep=clock.sleep, clock=clock, random_fn=lambda: 1.0)
    assert clock.delays == [5.0, 5.0]

def test_read_error_unrecognised_and_mismatch_never_settle(client, feed, monkeypatch):
    submitted(client, feed, monkeypatch)
    monkeypatch.setattr(mercury, "get_transaction",
                        lambda *a: (_ for _ in ()).throw(ConnectionError("down")))
    clock = Clock()
    job, poll = mercury_worker.poll_job("recon-test-1", cfg=cfg(attempts=3),
                                        sleep=clock.sleep, clock=clock)
    assert job["status"] == "SUBMITTED" and poll["read_errors"] == 3
    legs(feed, "processing")  # not a documented Mercury status: no guessing
    monkeypatch.setattr(mercury, "get_transaction", lambda a, t: feed.fake.legs[t])
    job, poll = mercury_worker.poll_job("recon-test-1", cfg=cfg(attempts=2),
                                        sleep=Clock().sleep, clock=Clock())
    assert job["status"] == "SUBMITTED" and poll["last_outcome"] == "unrecognised_status"
    legs(feed, "sent")
    feed.fake.legs["debit-1"]["amount"] = -9.99  # sent, but not this money
    job, poll = mercury_worker.poll_job("recon-test-1")
    assert job["status"] == "SUBMITTED"
    assert (poll["attempts"], poll["stopped"]) == (1, "amount_mismatch")
    assert len(feed.fake.calls) == 1

@pytest.mark.parametrize("mercury_status,local", [
    ("failed", "FAILED"), ("cancelled", "FAILED"),
    ("blocked", "FAILED"), ("reversed", "REVERSED")])
def test_dead_legs_release_exactly_once(client, feed, monkeypatch, mercury_status, local):
    submitted(client, feed, monkeypatch)
    assert injector.pool_balance()["available_cents"] == 900
    legs(feed, mercury_status)
    out = mercury_worker.reconcile()
    assert out["synced"][0]["status"] == local and out["metrics"]["released_now"] == 1
    assert injector.pool_balance()["available_cents"] == 1000
    before = entries()
    assert mercury_worker.poll_job("recon-test-1")[1]["attempts"] == 0
    mercury_worker.reconcile(); mercury_worker.sync_job("recon-test-1")
    assert injector.pool_balance()["available_cents"] == 1000 and entries() == before
    assert all(e[0] <= 0 or e[1] == "MERCURY_INJECTION" for e in entries())

def test_unknown_never_read_retried_or_settled(client, feed, monkeypatch):
    funded(client, feed, monkeypatch, 10.00); queue(client, monkeypatch)
    calls = []
    def boom(*a):
        calls.append(a); raise mercury.MercuryUnknown("Mercury HTTP 500")
    monkeypatch.setattr(mercury, "create_transfer", boom)
    assert mercury_worker.run_once()["processed"]["status"] == "UNKNOWN"
    feed.leg_reads.clear()
    job, poll = mercury_worker.poll_job("recon-test-1")
    assert job["status"] == "UNKNOWN"
    assert (poll["attempts"], poll["stopped"]) == (0, "manual_unknown")
    out = mercury_worker.reconcile()
    assert out["metrics"]["unknown_manual"] == 1 and out["metrics"]["items"] == 0
    assert mercury_worker.sync_job("recon-test-1")["status"] == "UNKNOWN"
    assert feed.leg_reads == [] and len(calls) == 1  # no read, no second write
    assert injector.pool_balance()["available_cents"] == 900  # spent until a human says

def test_gates_off_zero_writes_but_open_job_reconciles(client, feed, monkeypatch):
    funded(client, feed, monkeypatch, 10.00)
    mercury.create_job("recon-test-1", 100)  # queued locally, gates off
    out = mercury_worker.run_once()
    assert out["processed"] is None and feed.fake.calls == []
    assert mercury_worker.reconcile()["metrics"]["writes"] == 0
    assert feed.fake.calls == [] and feed.request.calls == []
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    assert mercury_worker.run_once()["processed"]["status"] == "SUBMITTED"
    monkeypatch.delenv("MERCURY_TRANSFERS_ENABLED")  # gates back off
    legs(feed, "sent")
    r = client.post("/v1/mercury/reconciliation/sync", headers=KEY)
    assert r.status_code == 200 and r.json()["synced"][0]["status"] == "SETTLED"
    assert r.json()["metrics"]["writes"] == 0 and len(feed.fake.calls) == 1
    assert client.post("/v1/mercury/reconciliation/sync").status_code == 401

def test_status_counts_config_last_cycle_masked(client, feed, monkeypatch):
    submitted(client, feed, monkeypatch)
    assert client.get("/v1/mercury/reconciliation").status_code == 401
    before = client.get("/v1/mercury/reconciliation", headers=KEY)
    body = before.json()
    assert body["internal_transfers"]["pending"] == 1
    assert body["internal_transfers"]["unknown_manual"] == 0
    assert body["movements"]["open"] == 0 and body["last_cycle"] is None
    assert body["config"]["attempts"] == 5 and "only when Mercury says sent" in body["settlement_rule"]
    assert body["daily_total_cents"] == 100  # existing field kept
    legs(feed, "sent"); mercury_worker.reconcile()
    r = client.get("/v1/mercury/reconciliation", headers=KEY)
    body = r.json()
    assert body["internal_transfers"]["settled"] == 1
    assert body["last_cycle"]["settled_now"] == 1 and body["last_cycle"]["writes"] == 0
    for secret in (SRC, "TESTONLY", "999888777", "021000021"):
        assert secret not in r.text

def test_config_clamped_and_invalid_falls_back(monkeypatch):
    monkeypatch.setenv("RECONCILIATION_POLL_ATTEMPTS", "999")
    monkeypatch.setenv("RECONCILIATION_POLL_MAX_ELAPSED_SECONDS", "99999")
    monkeypatch.setenv("RECONCILIATION_CYCLE_MAX_ITEMS", "not-a-number")
    monkeypatch.setenv("RECONCILIATION_POLL_JITTER", "9")
    c = reconciliation_loop.config()
    assert (c["attempts"], c["max_elapsed_seconds"]) == (10, 120.0)
    assert (c["cycle_max_items"], c["jitter"]) == (20, 0.5)

def _ach(client, feed, monkeypatch, status="pending"):
    funded(client, feed, monkeypatch, 10.00)
    assert order(client).status_code == 200; approve(client)
    enable(monkeypatch, "MOVEMENT_ACH_ENABLED")
    feed.request.handler = lambda m, p, b: {"id": "txn-ach-0001",
                                            "status": status, "amount": -1.00}
    feed.fake.legs["txn-ach-0001"] = {"id": "txn-ach-0001", "amount": -1.00,
                                      "status": status}

def test_external_write_then_poll_to_sent_one_write(client, feed, monkeypatch):
    _ach(client, feed, monkeypatch)
    reads = {"n": 0}
    def transaction(a, t):
        reads["n"] += 1
        return {**feed.fake.legs[t], "status": "pending" if reads["n"] == 1 else "sent"}
    monkeypatch.setattr(mercury, "get_transaction", transaction)
    out = movements.execute_order("movement-test-1")
    assert out["status"] == "SETTLED" and out["reconciliation"]["attempts"] == 2
    assert [c[0] for c in feed.request.calls] == ["POST"]  # one write ever

def test_external_pending_then_failed_releases_once(client, feed, monkeypatch):
    _ach(client, feed, monkeypatch)
    out = movements.execute_order("movement-test-1")
    assert out["status"] == "SUBMITTED"  # an ACH is pending; that is the truth
    assert out["reconciliation"]["attempts"] == 5
    feed.fake.legs["txn-ach-0001"]["status"] = "failed"
    result = mercury_worker.reconcile()
    assert result["movements"][0]["status"] == "FAILED"
    assert result["metrics"]["released_now"] == 1
    assert injector.pool_balance()["available_cents"] == 1000
    mercury_worker.reconcile()
    assert injector.pool_balance()["available_cents"] == 1000
    assert [c[0] for c in feed.request.calls] == ["POST"]

def test_external_unknown_and_approval_single_sync(client, feed, monkeypatch):
    _ach(client, feed, monkeypatch)
    def boom(m, p, b): raise mercury.MercuryUnknown("Mercury HTTP 409")
    feed.request.handler = boom
    assert movements.execute_order("movement-test-1")["status"] == "UNKNOWN"
    feed.leg_reads.clear()
    out = mercury_worker.reconcile()
    assert out["metrics"]["unknown_manual"] == 1 and out["movements"] == []
    assert movements.sync_order("movement-test-1")["status"] == "UNKNOWN"
    assert feed.leg_reads == [] and len(feed.request.calls) == 1

def test_approval_rail_one_sync_per_cycle(client, feed, monkeypatch):
    funded(client, feed, monkeypatch, 10.00)
    assert order(client, rail="ach_approval").status_code == 200; approve(client)
    enable(monkeypatch, "MOVEMENT_ACH_ENABLED", "MOVEMENT_APPROVAL_ENABLED")
    feed.request.handler = lambda m, p, b: {"requestId": "req-ach-0001",
                                            "status": "pendingApproval"}
    assert movements.execute_order("movement-test-1")["status"] == "PENDING_APPROVAL"
    out = mercury_worker.reconcile()
    poll = out["movement_polls"]["movement-test-1"]
    assert (poll["attempts"], poll["stopped"]) == (1, "single_sync_approval_rail")
    assert out["movements"][0]["status"] == "PENDING_APPROVAL"
    assert [c[0] for c in feed.request.calls] == ["POST", "GET"]

def test_automation_cycle_carries_reconciliation(client, feed, monkeypatch):
    funded(client, feed, monkeypatch, 10.00); queue(client, monkeypatch)
    feed.fake.status = "pending"
    reads = {"n": 0}
    def transaction(a, t):
        reads["n"] += 1
        return {**feed.fake.legs[t], "status": "sent"}
    monkeypatch.setattr(mercury, "get_transaction", transaction)
    out = injector_automation.cycle()
    assert out["processed"]["status"] == "SETTLED"
    assert out["reconciliation"]["processed_poll"]["attempts"] == 1
    assert len(feed.fake.calls) == 1
