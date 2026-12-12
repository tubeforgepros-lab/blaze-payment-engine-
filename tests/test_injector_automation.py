"""Mock-only Injector Automation tests. No network, no real
Mercury/Stripe call, no credentials, no real money, no fake production
credit: every cent a rule acts on is a mock settled deposit the real
Injector code credited, and gates stay off unless a test flips a mock
gate to prove a check."""
import os, sys
import pytest
from fastapi.testclient import TestClient
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import db, injector, injector_automation as automation, mercury
import mercury_worker, movements, server
from test_mercury import KEY, SRC, DST
from test_injector import Feed, confirm, dep, entries, prod

THIRD = "33333333-3333-3333-3333-333333333333"
ref = mercury.account_ref
BASE = "/v1/mercury/injector/automation"

@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path/"b.db"))
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_API_KEY", "test-operator-key")
    for n in list(os.environ):
        if n.startswith(("MERCURY_", "PLAID_", "INJECTOR_", "MOVEMENT",
                         "STRIPE_")) or n in (
                "PAYOUTS_ENABLED", "DOCS_ENABLED", "RECIPIENTS_ENABLED",
                "INVOICES_ENABLED", "WEBHOOKS_ENABLED",
                "BLAZE_RATE_LIMIT_PER_MINUTE"):
            monkeypatch.delenv(n, raising=False)
    server.reset_rate_limits(); db.init_db()

@pytest.fixture
def client(): return TestClient(server.app)

@pytest.fixture
def feed(monkeypatch):
    f = Feed(); f.requests = []
    def request(method, path, body=None):
        f.requests.append((method, path))
        raise RuntimeError("automation must make no provider call")
    monkeypatch.setattr(mercury, "get_accounts", f.fake.accounts)
    monkeypatch.setattr(mercury, "create_transfer", f.fake.transfer)
    monkeypatch.setattr(mercury, "get_transaction", f.fake.transaction)
    monkeypatch.setattr(mercury, "list_transactions", f.transactions)
    monkeypatch.setattr(mercury, "_request", request)
    return f

def setup(client, monkeypatch):
    prod(monkeypatch); confirm(client)

def rule(client, rule_id="rule-auto-1", **kw):
    body = {"rule_id": rule_id, "trigger_type": "injection",
            "source_account_ref": ref(SRC),
            "destination_account_ref": ref(DST),
            "fixed_amount_cents": 100, "confirm": True, **kw}
    return client.post(f"{BASE}/rules", headers=KEY, json=body)

def enable(client, rule_id="rule-auto-1", confirm=True):
    return client.post(f"{BASE}/rules/{rule_id}/enable", headers=KEY,
                       json={"confirm": confirm})

def armed(client, monkeypatch, rule_id="rule-auto-1", transfers=True, **kw):
    r = rule(client, rule_id, **kw); assert r.status_code == 200, r.text
    assert enable(client, rule_id).status_code == 200
    monkeypatch.setenv("INJECTOR_AUTOMATION_ENABLED", "true")
    if transfers:
        monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")

def deposit(feed, id_, dollars, **kw):
    feed.txns.append(dep(id_, dollars, **kw))
    feed.fake.balance = round(feed.fake.balance + dollars, 2)

def raise_caps(monkeypatch):
    for n in ("MERCURY_MAX_TRANSFER_CENTS", "MERCURY_DAILY_MAX_CENTS",
              "INJECTOR_AUTOMATION_MAX_CENTS",
              "INJECTOR_AUTOMATION_DAILY_MAX_CENTS",
              "MOVEMENT_MAX_CENTS", "MOVEMENT_DAILY_MAX_CENTS"):
        monkeypatch.setenv(n, "100000")

def rows(table):
    conn = db.get_conn(); cur = conn.cursor()
    cur.execute(f"SELECT COUNT(*) FROM {table}")
    n = cur.fetchone()[0]; conn.close(); return n

def events(): return automation.list_events()

def test_defaults_confirm_unenrolled_immutable_masking(client, feed, monkeypatch):
    assert client.get(f"{BASE}/status", headers=KEY).status_code == 403  # sandbox
    setup(client, monkeypatch)
    assert client.get(f"{BASE}/status").status_code == 401
    s = client.get(f"{BASE}/status", headers=KEY).json()
    assert s["automation_enabled"] is False and s["max_cents"] == 100
    assert s["daily_max_cents"] == 100 and s["real_money_required"] is True
    assert s["self_contained"] is True and s["transfers_enabled"] is False
    assert rule(client, confirm=False).status_code == 409
    assert rule(client, destination_account_ref=ref(THIRD)).status_code == 409
    assert rule(client, fixed_amount_cents=None).status_code == 409
    assert rule(client, trigger_type="threshold").status_code == 409
    r = rule(client); assert r.status_code == 200, r.text
    assert r.json()["enabled"] is False and r.json()["created"] is True
    for secret in (SRC, DST, "999888777", "021000021"):
        assert secret not in r.text
    assert rule(client).json()["created"] is False          # exact replay
    assert rule(client, fixed_amount_cents=200).status_code == 409  # immutable
    assert enable(client, confirm=False).status_code == 409
    assert enable(client).json()["enabled"] is True
    assert client.post(f"{BASE}/rules/rule-auto-1/disable", headers=KEY,
                       json={"confirm": False}).status_code == 409
    assert client.post(f"{BASE}/rules/rule-auto-1/disable", headers=KEY,
                       json={"confirm": True}).json()["enabled"] is False
    assert client.get(f"{BASE}/rules/nope-nope", headers=KEY).status_code == 404
    assert entries() == [] and feed.requests == [] and feed.fake.calls == []

def test_zero_dollars_kill_switch_and_transfer_gate(client, feed, monkeypatch):
    setup(client, monkeypatch); armed(client, monkeypatch)
    # Self-contained engine, no dollars: runs, invents nothing.
    assert automation.evaluate()["results"] == []
    assert events() == [] and entries() == []
    monkeypatch.setenv("INJECTOR_AUTOMATION_ENABLED", "false")
    deposit(feed, "deposit-auto-0001", 5.00)
    out = injector.run_once()  # real (mock) credit; automation hard off
    assert out["injected_net_cents"] == 500
    assert out["automation"]["enabled"] is False
    assert events() == [] and rows("mercury_transfer_jobs") == 0
    assert rows("mercury_holds") == 0 and feed.fake.calls == []
    monkeypatch.setenv("INJECTOR_AUTOMATION_ENABLED", "true")
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "false")
    out = automation.evaluate()  # rail gate off: blocked, not consumed
    assert out["results"][0]["outcome"] == "blocked" and events() == []
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    out = automation.evaluate()
    assert out["results"][0]["outcome"] == "queued"
    assert rows("mercury_transfer_jobs") == 1 and feed.fake.calls == []

def test_behind_the_scenes_exactly_once_hold_and_claim_recovery(client, feed, monkeypatch):
    setup(client, monkeypatch); armed(client, monkeypatch)
    deposit(feed, "deposit-auto-0002", 5.00)
    out = injector.run_once()  # credit + automation in one background cycle
    assert out["automation"]["results"][0]["outcome"] == "queued"
    e = events()[0]
    assert e["status"] == "QUEUED" and e["amount_cents"] == 100
    assert e["trigger"] == "injection:...0002"  # full ID never leaves
    job = mercury.get_job(e["action_key"])
    assert job["status"] == "QUEUED" and job["amount_cents"] == 100
    pool = {a["account_ref"]: a for a in injector.pool_balance()["accounts"]}
    assert pool[ref(SRC)]["reserved_cents"] == 100
    assert pool[ref(SRC)]["available_cents"] == 400
    for _ in range(3):  # replay forever: one claim, one job, one hold
        injector.run_once(); automation.evaluate()
    assert len(events()) == 1 and rows("mercury_transfer_jobs") == 1
    assert rows("mercury_holds") == 1 and feed.fake.calls == []
    # Crash between queue and finish: CLAIMED resumes the SAME action.
    conn = db.get_conn()
    conn.cursor().execute("UPDATE injector_automation_events SET "
                          "status = 'CLAIMED'"); conn.commit(); conn.close()
    assert automation.evaluate()["results"][0]["outcome"] == "queued"
    assert len(events()) == 1 and rows("mercury_transfer_jobs") == 1
    audit = [a["event"] for a in mercury.list_audit()]
    assert "injector_automation_fired" in audit
    assert "injector_automation_rule_enabled" in audit

def test_history_and_disabled_deposits_never_fire(client, feed, monkeypatch):
    setup(client, monkeypatch)
    assert rule(client).status_code == 200
    deposit(feed, "deposit-auto-0003", 5.00); injector.run_once()
    assert enable(client).status_code == 200  # re-arms from now
    monkeypatch.setenv("INJECTOR_AUTOMATION_ENABLED", "true")
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    assert automation.evaluate()["results"] == [] and events() == []
    deposit(feed, "deposit-auto-0004", 1.00); injector.run_once()
    assert len(events()) == 1 and events()[0]["trigger"].endswith("0004")

def test_dry_run_records_would_do_and_moves_nothing(client, feed, monkeypatch):
    setup(client, monkeypatch)
    armed(client, monkeypatch, transfers=False, dry_run=True)
    deposit(feed, "deposit-auto-0005", 5.00)
    out = injector.run_once()  # dry-run works with rail gates off
    assert out["automation"]["results"][0]["outcome"] == "dry_run"
    assert events()[0]["status"] == "DRY_RUN"
    assert rows("mercury_transfer_jobs") == 0 and rows("mercury_holds") == 0
    assert entries() == [(500, "MERCURY_INJECTION",
                          "injection:deposit-auto-0005")]
    injector.run_once(); automation.evaluate()
    assert len(events()) == 1 and feed.fake.calls == [] and feed.requests == []

def test_percent_clamped_fixed_never_changed_and_daily_cap(client, feed, monkeypatch):
    setup(client, monkeypatch)
    armed(client, monkeypatch, fixed_amount_cents=None,
          percent_basis_points=5000)  # 50% of $10, $1 caps
    deposit(feed, "deposit-auto-0006", 10.00); injector.run_once()
    assert events()[0]["amount_cents"] == 100
    deposit(feed, "deposit-auto-0007", 10.00)
    out = injector.run_once()  # $1 automation daily cap reached
    assert out["automation"]["results"][0]["outcome"] == "blocked"
    assert len(events()) == 1

def test_fixed_above_cap_blocks_until_caps_raised(client, feed, monkeypatch):
    setup(client, monkeypatch); armed(client, monkeypatch, fixed_amount_cents=500)
    deposit(feed, "deposit-auto-0008", 10.00)
    out = injector.run_once()
    assert "never silently" in out["automation"]["results"][0]["detail"]
    assert events() == []  # not consumed, not clamped to $1
    raise_caps(monkeypatch)
    assert automation.evaluate()["results"][0]["outcome"] == "queued"
    assert events()[0]["amount_cents"] == 500

def test_keep_balance_and_double_spend_protection(client, feed, monkeypatch):
    setup(client, monkeypatch); raise_caps(monkeypatch)
    armed(client, monkeypatch, min_keep_cents=400)
    deposit(feed, "deposit-auto-0009", 4.50)
    assert injector.run_once()["automation"]["results"][0]["outcome"] == "blocked"
    assert events() == []
    deposit(feed, "deposit-auto-0010", 1.00); injector.run_once()
    assert len(events()) == 1  # oldest trigger, keep balance now covered
    assert injector.available_cents(SRC) == 450

def test_two_rules_cannot_spend_same_dollar(client, feed, monkeypatch):
    setup(client, monkeypatch); raise_caps(monkeypatch)
    armed(client, monkeypatch, "rule-auto-a")
    armed(client, monkeypatch, "rule-auto-b")
    deposit(feed, "deposit-auto-0011", 1.00)
    out = injector.run_once()["automation"]["results"]
    assert [r["outcome"] for r in out] == ["queued", "blocked"]
    assert rows("mercury_holds") == 1 and injector.available_cents(SRC) == 0

def test_cooldown_defers_not_drops(client, feed, monkeypatch):
    setup(client, monkeypatch); raise_caps(monkeypatch)
    armed(client, monkeypatch, cooldown_seconds=3600)
    deposit(feed, "deposit-auto-0012", 5.00); injector.run_once()
    deposit(feed, "deposit-auto-0013", 5.00)
    out = injector.run_once()["automation"]["results"]
    assert out[0]["outcome"] == "blocked" and "Cooldown" in out[0]["detail"]
    assert len(events()) == 1
    conn = db.get_conn()  # an hour passes (test clock, not money)
    conn.cursor().execute("UPDATE injector_automation_rules SET "
                          "last_fired_at = '2026-01-01T00:00:00+00:00'")
    conn.commit(); conn.close()
    assert automation.evaluate()["results"][0]["outcome"] == "queued"
    assert len(events()) == 2

def test_threshold_hysteresis_no_loop_then_rearm(client, feed, monkeypatch):
    setup(client, monkeypatch); raise_caps(monkeypatch)
    armed(client, monkeypatch, trigger_type="threshold", threshold_cents=500)
    deposit(feed, "deposit-auto-0014", 6.00); injector.run_once()
    assert len(events()) == 1 and events()[0]["trigger"] == "threshold:0"
    assert injector.available_cents(SRC) == 500  # still at threshold...
    for _ in range(3):
        assert automation.evaluate()["results"] == []  # ...and no loop
    deposit(feed, "outflow-auto-0015", -2.00); injector.run_once()  # below: rearm
    assert len(events()) == 1
    deposit(feed, "deposit-auto-0016", 3.00); injector.run_once()
    assert len(events()) == 2
    assert {e["trigger"] for e in events()} == {"threshold:0", "threshold:1"}

def test_internal_credits_do_not_loop_unless_allowed(client, feed, monkeypatch):
    setup(client, monkeypatch); raise_caps(monkeypatch)
    feed.fake.status = "sent"
    armed(client, monkeypatch, "rule-auto-ab")
    armed(client, monkeypatch, "rule-auto-ba",
          source_account_ref=ref(DST), destination_account_ref=ref(SRC))
    deposit(feed, "deposit-auto-0017", 5.00); injector.run_once()
    assert len(events()) == 1
    out = mercury_worker.run_once()  # existing worker sends (mock), settles
    assert out["processed"]["status"] == "SETTLED" and len(feed.fake.calls) == 1
    assert injector.available_cents(DST) == 100  # Injector internal credit
    assert automation.evaluate()["results"] == []  # B->A does NOT loop back
    assert len(events()) == 1
    # Explicit opt-in is the only way an internal credit triggers.
    armed(client, monkeypatch, "rule-auto-in", dry_run=True,
          allow_internal_credits=True, source_account_ref=ref(DST),
          destination_account_ref=ref(SRC))
    feed.by_account[DST] = [dep("manual-internal-0018", 2.00,
                                kind="internalTransfer")]
    feed.fake.dst_balance = 3.00
    injector.run_once()
    dry = [e for e in events() if e["rule_id"] == "rule-auto-in"]
    assert len(dry) == 1 and dry[0]["status"] == "DRY_RUN"
    assert len(feed.fake.calls) == 1  # still no second transfer

def test_external_gate_not_bypassed_created_order_only(client, feed, monkeypatch):
    setup(client, monkeypatch)
    armed(client, monkeypatch, action_rail="ach",
          destination_account_ref=None, recipient_id="recipient-123")
    deposit(feed, "deposit-auto-0019", 5.00)
    out = injector.run_once()["automation"]["results"]
    assert out[0]["outcome"] == "blocked" and "no gate bypassed" in out[0]["detail"]
    assert events() == [] and rows("movement_orders") == 0
    monkeypatch.setenv("MOVEMENTS_EXTERNAL_ENABLED", "true")
    assert automation.evaluate()["results"][0]["outcome"] == "blocked"  # rail too
    monkeypatch.setenv("MOVEMENT_ACH_ENABLED", "true")
    assert automation.evaluate()["results"][0]["outcome"] == "order_created"
    order = movements.get_order(events()[0]["action_key"])
    assert order["status"] == "CREATED" and order["rail"] == "ach"
    assert rows("mercury_holds") == 0  # no hold until a human approves
    assert feed.requests == [] and feed.fake.calls == []
    # Execution without local approval is still refused by existing code.
    r = client.post(f"/v1/mercury/movements/{order['idempotency_key']}/execute",
                    headers=KEY)
    assert r.status_code == 409 and feed.requests == []
    automation.evaluate(); assert rows("movement_orders") == 1

def test_one_rule_error_and_automation_failure_never_break_credits(client, feed, monkeypatch):
    setup(client, monkeypatch); raise_caps(monkeypatch)
    armed(client, monkeypatch, "rule-auto-a")
    armed(client, monkeypatch, "rule-auto-b")
    real_queue = automation._queue
    def flaky(rule_, event):
        if rule_["rule_id"] == "rule-auto-a":
            raise RuntimeError("boom")
        return real_queue(rule_, event)
    monkeypatch.setattr(automation, "_queue", flaky)
    deposit(feed, "deposit-auto-0020", 5.00)
    out = injector.run_once()
    assert out["injected_net_cents"] == 500  # credit stands
    assert [r["outcome"] for r in out["automation"]["results"]] == \
        ["error", "queued"]
    monkeypatch.setattr(automation, "evaluate",
                        lambda: (_ for _ in ()).throw(RuntimeError("down")))
    deposit(feed, "deposit-auto-0021", 1.00)
    out = injector.run_once()  # whole automation down: crediting still works
    assert out["injected_net_cents"] == 600
    assert out["automation"]["error_class"] == "RuntimeError"

def test_cycle_real_mercury_reads_gates_off_zero_writes_then_worker_write(client, feed, monkeypatch):
    setup(client, monkeypatch)
    assert rule(client).status_code == 200 and enable(client).status_code == 200
    account_reads = []
    real_accounts = feed.fake.accounts
    monkeypatch.setattr(mercury, "get_accounts",
                        lambda: (account_reads.append(1), real_accounts())[1])
    deposit(feed, "deposit-auto-0022", 5.00)
    # Kill switch + transfers off: direct Mercury reads still run
    # (transactions per enrolled account + accounts), zero writes.
    r = client.post(f"{BASE}/run-once", headers=KEY)
    assert r.status_code == 200, r.text
    assert r.json()["injector"]["injected_net_cents"] == 500
    assert r.json()["automation"]["enabled"] is False
    assert len(feed.reads) >= 2 and account_reads  # mock GETs happened
    assert feed.fake.calls == [] and feed.requests == [] and events() == []
    # Automation on, transfer gate off: reads again, rule blocked, no write.
    monkeypatch.setenv("INJECTOR_AUTOMATION_ENABLED", "true")
    reads_before = len(feed.reads)
    r = client.post(f"{BASE}/run-once", headers=KEY).json()
    assert len(feed.reads) > reads_before
    assert r["automation"]["results"][0]["outcome"] == "blocked"
    assert r["processed"] is None and feed.fake.calls == [] and feed.requests == []
    # Every gate on: reads -> rule -> hold -> existing worker POST /transfer
    # (mock), exactly one write, caps and real/injected balances checked.
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    r = client.post(f"{BASE}/run-once", headers=KEY).json()
    assert r["automation"]["results"][0]["outcome"] == "queued"
    assert r["processed"]["status"] == "SUBMITTED"
    assert len(feed.fake.calls) == 1 and feed.fake.calls[0][2] == 100
    assert feed.requests == []  # internal rail only; no other provider call
    r = client.post(f"{BASE}/run-once", headers=KEY).json()
    assert len(feed.fake.calls) == 1  # exactly once, cycle after cycle

def test_can_send_real_time_payments_masked_or_null(client, feed, monkeypatch):
    setup(client, monkeypatch)
    base = feed.fake.accounts
    monkeypatch.setattr(mercury, "get_accounts", lambda: [
        {**base()[0], "canSendRealTimePayments": True,
         "canReceiveTransactions": True},
        base()[1]])  # Mercury omits it here: null, never guessed
    r = client.get("/v1/mercury/accounts", headers=KEY)
    accounts = {a["account_ref"]: a for a in r.json()["accounts"]}
    assert accounts[ref(SRC)]["can_send_real_time_payments"] is True
    assert accounts[ref(SRC)]["can_receive_transactions"] is True
    assert accounts[ref(DST)]["can_send_real_time_payments"] is None
    for secret in (SRC, DST, "999888777", "021000021", "TESTONLY"):
        assert secret not in r.text
