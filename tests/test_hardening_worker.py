"""Mock-only hardening: Mercury claim/resolution and the worker gate.

No network, no real token, no real money, defaults off. Covered here:
a fresh SUBMITTING or an UNKNOWN job blocks every other claim, a
rule-scoped claim takes only that rule's jobs, stuck SUBMITTING has
the same human drill as UNKNOWN (never a blind resend/requeue),
production run_once gates on pool reconciliation itself (supplied
report or fresh, so CLI/API cannot bypass it), and transient
production pre-write conditions requeue with the hold active instead
of terminally consuming the job -- while a definite provider write
rejection stays FAILED and an ambiguous write stays UNKNOWN.
"""
import os, sys
import pytest
from fastapi.testclient import TestClient
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import db, injector, mercury, mercury_worker, money_safety, server
from test_mercury import SRC, DST
from test_injector import Feed, confirm, dep, prod

CLEAN = {"findings": [], "clean": True, "truncated": False}
HANDED = {"injector_enabled": True, "configured": True}

@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path/"b.db"))
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_API_KEY", "test-operator-key")
    for n in list(os.environ):
        if n.startswith(("MERCURY_", "PLAID_", "INJECTOR_", "MOVEMENT",
                         "WORKER_")) or n in (
                "PAYOUTS_ENABLED", "DOCS_ENABLED",
                "BLAZE_RATE_LIMIT_PER_MINUTE"):
            monkeypatch.delenv(n, raising=False)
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

def sql(statement, args=()):
    conn = db.get_conn(); cur = conn.cursor()
    cur.execute(db.q(statement), args); rows = cur.fetchall()
    conn.commit(); conn.close(); return rows

def jobs(*keys):
    """Queued sandbox jobs in a known oldest-first order."""
    mercury.init_mercury_db()
    for n, key in enumerate(keys):
        mercury.create_job(key, 100)
        sql("UPDATE mercury_transfer_jobs SET created_at = ? "
            "WHERE idempotency_key = ?",
            (f"2026-12-16T00:00:0{n}+00:00", key))

def event(rule_id, action_key):
    mercury.init_mercury_db()
    now = db._now()
    sql("INSERT INTO injector_automation_events (event_id, rule_id, "
        "trigger_key, trigger_type, status, amount_cents, "
        "available_cents, action_key, detail, created_at, updated_at) "
        "VALUES (?, ?, ?, 'injection', 'QUEUED', 100, 1000, ?, '', ?, ?)",
        (f"event-{action_key}", rule_id, f"trigger-{action_key}",
         action_key, now, now))

def hold(key):
    return [h for h in mercury.list_holds()
            if h["idempotency_key"] == key][0]

def funded(client, feed, monkeypatch, dollars=10.00):
    prod(monkeypatch); confirm(client)
    monkeypatch.setenv("MERCURY_MAX_TRANSFER_CENTS", "10000")
    monkeypatch.setenv("MERCURY_DAILY_MAX_CENTS", "10000")
    if dollars:
        feed.txns = [dep("deposit-hard-0001", dollars)]
        feed.fake.balance = dollars
        assert injector.run_once()["injected_net_cents"] == round(dollars * 100)
    else:
        feed.txns = []; feed.fake.balance = 500.00
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")

def cycle(report=CLEAN, **kw):
    """Aggregator-shaped cycle: handed Injector summary, so a test can
    isolate the worker's own gate/claim/pre-write checks."""
    return mercury_worker.run_once(injector_summary=dict(HANDED),
                                   reconciliation_report=report, **kw)

# --- claim: SUBMITTING/UNKNOWN block, rule scope ------------------------

def test_fresh_submitting_and_unknown_block_every_claim():
    jobs("job-1", "job-2", "job-3")
    assert mercury.claim_next_queued()["idempotency_key"] == "job-1"
    assert mercury.get_job("job-1")["status"] == "SUBMITTING"  # fresh
    assert mercury.claim_next_queued() is None  # no second transfer beside it
    mercury.transition("job-1", (mercury.SUBMITTING,), mercury.UNKNOWN)
    assert mercury.claim_next_queued() is None  # UNKNOWN blocks too
    assert mercury.get_job("job-2")["status"] == "QUEUED"
    mercury.transition("job-1", (mercury.UNKNOWN,), mercury.FAILED)
    assert mercury.claim_next_queued()["idempotency_key"] == "job-2"
    # SUBMITTED is provider-acknowledged, not ambiguous: it blocks nothing.
    mercury.transition("job-2", (mercury.SUBMITTING,), mercury.SUBMITTED,
                       debit_id="d-2", credit_id="c-2")
    assert mercury.claim_next_queued()["idempotency_key"] == "job-3"

def test_scoped_claim_takes_only_that_rules_jobs():
    jobs("job-manual", "job-rule-a", "job-rule-b")
    event("rule-a", "job-rule-a"); event("rule-b", "job-rule-b")
    # Oldest overall is manual, then rule-a: scope still picks rule-b's.
    claimed = mercury.claim_next_queued(rule_id="rule-b")
    assert claimed["idempotency_key"] == "job-rule-b"
    assert mercury.claim_next_queued(rule_id="rule-a") is None  # global block
    assert mercury.claim_next_queued() is None
    mercury.transition("job-rule-b", (mercury.SUBMITTING,), mercury.SUBMITTED,
                       debit_id="d-b", credit_id="c-b")
    assert mercury.claim_next_queued(
        rule_id="rule-a")["idempotency_key"] == "job-rule-a"
    mercury.transition("job-rule-a", (mercury.SUBMITTING,), mercury.FAILED)
    assert mercury.claim_next_queued(rule_id="rule-a") is None  # manual is not its
    assert mercury.claim_next_queued(rule_id="no-such-rule") is None
    assert mercury.claim_next_queued()["idempotency_key"] == "job-manual"

# --- safe manual recovery of SUBMITTING ---------------------------------

def test_resolve_submitting_guards_outcomes_and_audit(monkeypatch):
    jobs("job-1", "job-2")
    mercury.claim_next_queued()
    with pytest.raises(mercury.MercuryConfigError):  # no explicit confirm
        mercury.resolve_submitting("job-1", "not_executed")
    with pytest.raises(mercury.MercuryConfigError):  # confirm is strict
        mercury.resolve_submitting("job-1", "not_executed", confirm="true")
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    with pytest.raises(mercury.MercuryConfigError):  # transfers must be off
        mercury.resolve_submitting("job-1", "not_executed", confirm=True)
    monkeypatch.delenv("MERCURY_TRANSFERS_ENABLED")
    for key, resolution, kw in (
            ("job-2", "not_executed", {}),          # QUEUED, not SUBMITTING
            ("job-1", "requeue", {}),               # blind retry: inexpressible
            ("job-1", "resend", {}),
            ("job-1", "executed", {}),              # both leg IDs required
            ("job-1", "executed", {"debit_id": "d-1"}),
            ("job-1", "executed", {"debit_id": "d-1", "credit_id": "  "})):
        with pytest.raises(mercury.MercuryConfigError):
            mercury.resolve_submitting(key, resolution, confirm=True, **kw)
    assert mercury.get_job("job-1")["status"] == "SUBMITTING"  # untouched
    assert mercury.resolve_submitting("no-such-job", "not_executed",
                                      confirm=True) is None
    out = mercury.resolve_submitting("job-1", "executed", confirm=True,
                                     debit_id="d-1", credit_id="c-1",
                                     note="dashboard checked")
    assert out["status"] == "SUBMITTED"  # sync, not a guess, settles it
    assert (out["debit_transaction_id"], out["credit_transaction_id"]) == ("d-1", "c-1")
    assert hold("job-1")["status"] == "SPENT"
    mercury.claim_next_queued()
    out = mercury.resolve_submitting("job-2", "not_executed", confirm=True)
    assert out["status"] == "FAILED" and hold("job-2")["status"] == "RELEASED"
    audits = [a for a in mercury.list_audit()
              if a["event"] == "submitting_manually_resolved"]
    assert len(audits) == 2
    assert {a["detail"]["resolution"] for a in audits} == {"executed", "not_executed"}
    assert all(a["detail"]["from_status"] == "SUBMITTING" for a in audits)
    assert "d-1" not in str(audits)  # leg IDs stay out of the audit log

# --- production reconciliation gate inside run_once ---------------------

def test_supplied_blocking_and_truncated_reports_claim_nothing(
        client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    mercury.create_job("job-1", 100)
    out = cycle({"findings": [{"type": "unknown_transfer", "ref": "a" * 12}],
                 "clean": False, "truncated": False})
    assert out["processed"] is None and out["blocked"] is True
    assert out["blocked_reasons"] == ["unknown_transfer"]
    assert out["blocking_findings"][0]["type"] == "unknown_transfer"
    assert mercury.get_job("job-1")["status"] == "QUEUED" and feed.fake.calls == []
    out = cycle({"findings": [], "clean": True, "truncated": True})
    assert out["processed"] is None
    assert out["blocked_reasons"] == ["reconciliation_truncated"]
    assert mercury.get_job("job-1")["status"] == "QUEUED" and feed.fake.calls == []
    # A stuck QUEUED job is what the worker is for: not a blocker.
    out = cycle({"findings": [{"type": "stuck_transfer", "status": "QUEUED",
                               "ref": "b" * 12}],
                 "clean": False, "truncated": False})
    assert out["processed"]["status"] == "SUBMITTED" and len(feed.fake.calls) == 1

def test_direct_cycle_runs_fresh_reconciliation_no_bypass(
        client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    mercury.create_job("job-1", 100); mercury.create_job("job-2", 100)
    assert mercury.claim_next_queued() is not None  # fresh SUBMITTING, as a crash leaves
    out = mercury_worker.run_once()  # no report handed over: fresh check
    assert out["processed"] is None and out["blocked"] is True
    assert "submitting_transfer" in out["blocked_reasons"]
    assert out["pool_reconciliation"]["transfers_sent"] == 0
    assert feed.fake.calls == []  # nothing claimed, nothing sent
    assert mercury.get_job("job-2")["status"] == "QUEUED"

def test_gate_only_when_transfers_enabled_and_check_error_fails_closed(
        client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    mercury.create_job("job-1", 100)
    monkeypatch.delenv("MERCURY_TRANSFERS_ENABLED")
    out = cycle({"findings": [{"type": "unknown_transfer"}], "clean": False})
    assert out["processed"] is None and "blocked" not in out  # disabled: sync only
    assert "disabled" in out["detail"]
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    monkeypatch.setattr(money_safety, "check_reconciliation",
                        lambda report=None: (_ for _ in ()).throw(
                            ConnectionError("down")))
    out = cycle()
    assert out["processed"] is None and out["blocked"] is True
    assert out["blocked_reasons"] == ["reconciliation_error"]
    assert mercury.get_job("job-1")["status"] == "QUEUED" and feed.fake.calls == []

def test_worker_rule_scope(client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    mercury.create_job("job-manual", 100); mercury.create_job("job-rule", 100)
    sql("UPDATE mercury_transfer_jobs SET created_at = '2026-12-16T00:00:00+00:00' "
        "WHERE idempotency_key = 'job-manual'")
    event("rule-pool", "job-rule")
    out = cycle(rule_id="rule-pool")
    assert out["processed"]["idempotency_key"] == "job-rule"
    assert out["processed"]["status"] == "SUBMITTED"
    assert mercury.get_job("job-manual")["status"] == "QUEUED"
    assert [c[3] for c in feed.fake.calls] == ["job-rule"]
    assert cycle(rule_id="rule-pool")["processed"] is None  # manual is not its

# --- transient pre-write conditions requeue; the write decides ----------

def _break(code, feed, monkeypatch):
    if code == "cap_exceeded":
        monkeypatch.setenv("MERCURY_MAX_TRANSFER_CENTS", "50")
    elif code == "mercury_read_error":
        monkeypatch.setattr(mercury, "get_accounts",
                            lambda: (_ for _ in ()).throw(ConnectionError("down")))
    elif code == "mercury_read_rejected":
        monkeypatch.setattr(mercury, "get_accounts",
                            lambda: (_ for _ in ()).throw(
                                mercury.MercuryRejected("Mercury HTTP 403")))
    elif code == "account_unenrolled":
        sql("UPDATE mercury_enrolled_accounts SET status = 'DISENROLLED' "
            "WHERE account_id = ?", (DST,))
    elif code == "account_not_found":
        accounts = feed.fake.accounts
        monkeypatch.setattr(mercury, "get_accounts",
                            lambda: [a for a in accounts() if a["id"] == SRC])
    elif code == "unknown_mercury_balance":
        accounts = feed.fake.accounts
        monkeypatch.setattr(mercury, "get_accounts", lambda: [
            {**a, "availableBalance": None} if a["id"] == SRC else a
            for a in accounts()])
    elif code == "insufficient_mercury_balance":
        feed.fake.balance = 0.50
    elif code == "insufficient_injector_pool":
        pass  # set up unfunded by the test
    else:  # pragma: no cover
        raise AssertionError(code)

@pytest.mark.parametrize("code", [
    "cap_exceeded", "mercury_read_error", "mercury_read_rejected",
    "account_unenrolled", "account_not_found", "unknown_mercury_balance",
    "insufficient_mercury_balance", "insufficient_injector_pool"])
def test_transient_pre_write_requeues_hold_active(
        client, feed, monkeypatch, code):
    funded(client, feed, monkeypatch,
           dollars=0 if code == "insufficient_injector_pool" else 10.00)
    mercury.create_job("job-1", 100)
    _break(code, feed, monkeypatch)
    out = cycle()
    assert out["processed"]["status"] == "QUEUED", out
    assert out["processed"]["idempotency_key"] == "job-1"
    assert out["blocked"] is True and out["blocked_reasons"] == [code]
    assert "QUEUED" in out["detail"] and out["processed"]["failure_reason"]
    assert hold("job-1")["status"] == "ACTIVE"
    assert hold("job-1")["job_status"] == "QUEUED"
    assert feed.fake.calls == []  # no write was made
    audits = [a for a in mercury.list_audit()
              if a["event"] == "transfer_pre_write_blocked"]
    assert [a["detail"]["reason"] for a in audits] == [code]

def test_same_job_sends_once_condition_clears(client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    mercury.create_job("job-1", 100)
    feed.fake.balance = 0.0
    assert cycle()["processed"]["status"] == "QUEUED"
    feed.fake.balance = 10.00  # balance back: same key, one write
    out = cycle()
    assert out["processed"]["status"] == "SUBMITTED"
    assert [c[3] for c in feed.fake.calls] == ["job-1"]
    assert hold("job-1")["status"] == "SPENT"

def test_write_rejection_failed_ambiguous_unknown_then_blocked(
        client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    mercury.create_job("job-1", 100)
    writes = []
    def rejected(*a):
        writes.append(a); raise mercury.MercuryRejected("Mercury HTTP 400")
    monkeypatch.setattr(mercury, "create_transfer", rejected)
    out = cycle()
    assert out["processed"]["status"] == "FAILED"  # definite: terminal
    assert hold("job-1")["status"] == "RELEASED" and len(writes) == 1
    mercury.create_job("job-2", 100); mercury.create_job("job-3", 100)
    def ambiguous(*a):
        writes.append(a); raise mercury.MercuryUnknown("Mercury HTTP 500")
    monkeypatch.setattr(mercury, "create_transfer", ambiguous)
    out = cycle()
    assert out["processed"]["status"] == "UNKNOWN"
    assert hold("job-2")["status"] == "SPENT" and len(writes) == 2
    # Even a (stale) clean supplied report cannot claim beside UNKNOWN.
    assert cycle()["processed"] is None
    assert mercury.get_job("job-3")["status"] == "QUEUED" and len(writes) == 2
