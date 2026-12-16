"""Mock-only multi-account Injector tests. No network, no real
Mercury/Stripe call, no credentials, no real money, gates off unless a
test flips a mock gate to prove a per-account check."""
import os, sys
import pytest
from fastapi.testclient import TestClient
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import db, injector, mercury, mercury_worker, movements, server, stripe_depositor
from test_mercury import KEY, SRC, DST
from test_injector import Feed, confirm, dep, entries, prod

THIRD = "33333333-3333-3333-3333-333333333333"
ref = mercury.account_ref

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

class Multi(Feed):
    """Three active same-bank accounts, per-account feeds/balances."""
    def __init__(self):
        super().__init__()
        self.balances = {SRC: 0.0, DST: 0.0, THIRD: 0.0}
        self.by_account = {SRC: [], DST: [], THIRD: []}
        self.calls, self.handler = [], None
    def accounts(self):
        base = {"status": "active", "type": "mercury",
                "routingNumber": "021000021"}
        return [{**base, "id": SRC, "name": "Checking", "kind": "checking",
                 "accountNumber": "999888111",
                 "availableBalance": self.balances[SRC],
                 "currentBalance": self.balances[SRC]},
                {**base, "id": DST, "name": "Savings", "kind": "savings",
                 "accountNumber": "999888222",
                 "availableBalance": self.balances[DST],
                 "currentBalance": self.balances[DST]},
                {**base, "id": THIRD, "name": "Second", "kind": "checking",
                 "accountNumber": "999888333",
                 "availableBalance": self.balances[THIRD],
                 "currentBalance": self.balances[THIRD]}]
    def request(self, method, path, body=None):
        self.calls.append((method, path, body))
        return self.handler(method, path, body)
    def deposit(self, account, id_, dollars, **kw):
        self.by_account[account].append(dep(id_, dollars, **kw))
        self.balances[account] = round(self.balances[account] + dollars, 2)

@pytest.fixture
def feed(monkeypatch):
    f = Multi()
    monkeypatch.setattr(mercury, "get_accounts", f.accounts)
    monkeypatch.setattr(mercury, "create_transfer", f.fake.transfer)
    monkeypatch.setattr(mercury, "get_transaction", f.fake.transaction)
    monkeypatch.setattr(mercury, "list_transactions", f.transactions)
    monkeypatch.setattr(mercury, "_request", f.request)
    return f

def setup(client, monkeypatch):
    prod(monkeypatch); confirm(client)

def enroll(client, account=THIRD, **kw):
    return client.post("/v1/mercury/injector/accounts/enroll", headers=KEY,
                       json={"account_ref": ref(account),
                             "confirm": kw.get("confirm", True)})

def pools():
    return {a["account_ref"]: a for a in injector.pool_balance()["accounts"]}

def test_default_pair_enroll_third_rules_and_masking(client, feed, monkeypatch):
    setup(client, monkeypatch)
    r = client.get("/v1/mercury/injector/accounts", headers=KEY)
    assert r.json()["enrolled_accounts"] == 2  # confirmed pair only
    assert [a["role"] for a in r.json()["accounts"]] == [
        "primary_source", "confirmed_destination"]
    assert enroll(client, confirm=False).status_code == 409
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    assert enroll(client).status_code == 409  # registry changes: gates off
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "false")
    monkeypatch.setenv("MOVEMENT_ACH_ENABLED", "true")
    assert enroll(client).status_code == 409
    monkeypatch.delenv("MOVEMENT_ACH_ENABLED")
    r = enroll(client)
    assert r.status_code == 200 and r.json()["account_last4"] == "...8333"
    assert r.json()["transfers_enabled"] is False and entries() == []
    for secret in (THIRD, SRC, "999888333", "021000021"):
        assert secret not in r.text
    assert enroll(client).status_code == 200  # idempotent metadata refresh
    assert injector.pool_balance()["enrolled_accounts"] == 3
    # Confirmed pair cannot be removed; empty idle third can, and back.
    for account in (SRC, DST):
        assert client.post("/v1/mercury/injector/accounts/disenroll",
                           headers=KEY, json={"account_ref": ref(account),
                                              "confirm": True}).status_code == 409
    assert client.post("/v1/mercury/injector/accounts/disenroll", headers=KEY,
                       json={"account_ref": ref(THIRD),
                             "confirm": True}).status_code == 200
    assert injector.pool_balance()["enrolled_accounts"] == 2
    assert enroll(client).status_code == 200  # history row resumed
    assert client.get("/v1/mercury/injector/accounts").status_code == 401

def test_deposits_per_account_consolidated_drift_and_intent(client, feed, monkeypatch):
    setup(client, monkeypatch); assert enroll(client).status_code == 200
    # An order naming the third account is not settled by SRC money.
    r = client.post("/v1/mercury/injector/deposit-intents", headers=KEY,
                    json={"idempotency_key": "order-third-1",
                          "amount_cents": 500,
                          "destination_account_ref": ref(THIRD)})
    assert r.status_code == 200
    feed.deposit(SRC, "dep-src-0001", 5.00)
    feed.deposit(DST, "dep-dst-0001", 3.00)
    feed.deposit(THIRD, "dep-third-01", 2.00)
    out = injector.run_once()
    assert (out["enrolled_accounts"], out["injected_net_cents"]) == (3, 1000)
    assert out["drift"] is False and out["intents_settled"] == 0
    p = pools()
    assert (p[ref(SRC)]["held_cents"], p[ref(DST)]["held_cents"],
            p[ref(THIRD)]["held_cents"]) == (500, 300, 200)
    assert injector.pool_balance()["held_cents"] == 1000
    assert injector.recent_cycles()[0]["account_metrics"][0]["drift_cents"] == 0
    feed.balances[DST] = 2.00  # unseen $1 drop on one account only
    out = injector.run_once()
    by = {a["account_ref"]: a for a in out["accounts"]}
    assert by[ref(DST)]["drift_cents"] == -100 and by[ref(SRC)]["drift"] is False
    assert out["drift"] is True and out["injected_net_cents"] == 1000
    # Nonzero third cannot be disenrolled.
    assert client.post("/v1/mercury/injector/accounts/disenroll", headers=KEY,
                       json={"account_ref": ref(THIRD),
                             "confirm": True}).status_code == 409

def test_settled_internal_moves_held_consolidated_unchanged(client, feed, monkeypatch):
    setup(client, monkeypatch)
    feed.deposit(SRC, "dep-src-0001", 10.00); injector.run_once()
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    feed.fake.status = "sent"
    assert client.post("/v1/mercury/transfers", headers=KEY, json={
        "idempotency_key": "internal-test-1", "amount_cents": 100}).status_code == 200
    assert pools()[ref(SRC)]["reserved_cents"] == 100
    out = mercury_worker.run_once()
    assert out["processed"]["status"] == "SETTLED"
    assert out["processed"]["source_account_ref"] == ref(SRC)
    feed.balances[SRC], feed.balances[DST] = 9.00, 1.00
    p = pools()
    assert (p[ref(SRC)]["held_cents"], p[ref(DST)]["held_cents"]) == (900, 100)
    pool = injector.pool_balance()
    assert pool["held_cents"] == 1000 and pool["internal_in_transit_cents"] == 0
    assert pool["injected_net_cents"] == 1000  # no new deposit invented
    # Own legs now appear on both accounts: excluded, never re-injected.
    feed.by_account[SRC].append(dep("debit-1", -1.00, kind="internalTransfer"))
    feed.by_account[DST].append(dep("credit-1", 1.00, kind="internalTransfer"))
    out = injector.run_once()
    assert out["drift"] is False and out["injected_net_cents"] == 1000
    assert [e for e in entries() if e[1] == "MERCURY_INTERNAL_CREDIT"] == [
        (100, "MERCURY_INTERNAL_CREDIT", "internal-credit:internal-test-1")]
    injector.run_once(); assert injector.pool_balance()["held_cents"] == 1000

def test_pending_internal_in_transit_then_reversal(client, feed, monkeypatch):
    setup(client, monkeypatch)
    feed.deposit(SRC, "dep-src-0001", 10.00); injector.run_once()
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    mercury.create_job("internal-test-1", 100)
    assert mercury_worker.run_once()["processed"]["status"] == "SUBMITTED"
    pool = injector.pool_balance()
    assert pool["held_cents"] == 900 and pool["internal_in_transit_cents"] == 100
    assert pools()[ref(DST)]["held_cents"] == 0  # pending is not spendable
    for leg in feed.fake.legs.values():
        leg["status"] = "sent"
    assert mercury_worker.sync_job("internal-test-1")["status"] == "SETTLED"
    assert injector.pool_balance()["held_cents"] == 1000  # DST credited
    for leg in feed.fake.legs.values():
        leg["status"] = "reversed"
    assert mercury_worker.sync_job("internal-test-1")["status"] == "REVERSED"
    p = pools()
    assert (p[ref(SRC)]["held_cents"], p[ref(DST)]["held_cents"]) == (1000, 0)
    assert any(e[1] == "MERCURY_INTERNAL_CREDIT_REVERSAL" for e in entries())

def test_manual_internal_net_zero_unenrolled_is_outflow(client, feed, monkeypatch):
    setup(client, monkeypatch)  # THIRD deliberately not enrolled
    feed.deposit(SRC, "dep-src-0001", 10.00); injector.run_once()
    feed.by_account[SRC].append(dep("manual-debit-1", -3.00,
                                    kind="internalTransfer"))
    feed.by_account[DST].append(dep("manual-credit-1", 3.00,
                                    kind="internalTransfer"))
    feed.balances[SRC], feed.balances[DST] = 7.00, 3.00
    out = injector.run_once()
    assert out["injected_net_cents"] == 1000 and out["drift"] is False
    p = pools()
    assert (p[ref(SRC)]["held_cents"], p[ref(DST)]["held_cents"]) == (700, 300)
    # To the unenrolled own account: only the outflow leg is ever seen.
    feed.by_account[SRC].append(dep("manual-debit-2", -2.00,
                                    kind="internalTransfer"))
    feed.balances[SRC] = 5.00
    out = injector.run_once()
    assert out["injected_net_cents"] == 800 and out["drift"] is False

def test_balance_in_b_never_funds_a_job_or_rail(client, feed, monkeypatch):
    setup(client, monkeypatch)
    feed.deposit(DST, "dep-dst-0001", 10.00)
    feed.balances[SRC] = 10.00  # real but un-injected: isolate ledger rule
    injector.run_once()
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    mercury.create_job("internal-test-1", 100)  # default SRC, $0 injected
    out = mercury_worker.run_once()
    assert out["processed"]["status"] == "QUEUED" and feed.fake.calls == []
    assert out["blocked_reasons"] == ["insufficient_injector_pool"]
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "false")
    for key, account in (("movement-src-1", None), ("movement-dst-1", DST)):
        body = {"idempotency_key": key, "rail": "ach", "amount_cents": 100,
                "recipient_id": "recipient-123"}
        if account:
            body["source_account_ref"] = ref(account)
        assert client.post("/v1/mercury/movements", headers=KEY,
                           json=body).status_code == 200
        assert client.post(f"/v1/mercury/movements/{key}/approve",
                           headers=KEY, json={"confirm": True}).status_code == 200
        monkeypatch.setenv("MOVEMENTS_EXTERNAL_ENABLED", "true")
        monkeypatch.setenv("MOVEMENT_ACH_ENABLED", "true")
        feed.handler = lambda m, p, b: {"id": "txn-ach-0001",
                                        "status": "pending", "amount": -1.0}
        out = movements.execute_order(key)
        if account is None:
            assert out["status"] == "FAILED" and feed.calls == []
        else:
            assert out["status"] == "SUBMITTED"
            assert feed.calls[0][1] == f"/account/{DST}/transactions"
            assert out["source_account_ref"] == ref(DST)

def test_hold_on_b_does_not_block_a_and_unenrolled_refused(client, feed, monkeypatch):
    setup(client, monkeypatch)
    feed.deposit(SRC, "dep-src-0001", 1.00)
    feed.deposit(DST, "dep-dst-0001", 1.00); injector.run_once()
    # Unenrolled third can be neither source nor destination.
    assert client.post("/v1/mercury/movements", headers=KEY, json={
        "idempotency_key": "movement-x-1", "rail": "ach", "amount_cents": 100,
        "recipient_id": "r-1", "source_account_ref": ref(THIRD)}).status_code == 409
    with pytest.raises(mercury.MercuryConfigError):
        mercury.create_job("internal-x-1", 100,
                           destination_account_ref=ref(THIRD))
    order, _ = movements.create_order("movement-dst-1", "ach", 100,
                                      recipient_id="r-1",
                                      source_account_ref=ref(DST))
    movements.approve_order("movement-dst-1", confirm=True)  # all of DST held
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    mercury.create_job("internal-test-1", 100)  # SRC still fully available
    assert mercury_worker.run_once()["processed"]["status"] == "SUBMITTED"
    assert pools()[ref(DST)]["reserved_cents"] == 100

def test_stripe_and_invoice_credit_nothing_until_injector(client, feed, monkeypatch):
    setup(client, monkeypatch)
    # Invoice into an enrolled non-primary account: tracking only.
    monkeypatch.setenv("INVOICES_ENABLED", "true")
    feed.handler = lambda m, p, b: {"id": "inv-1", "status": "Unpaid"}
    body = {"dueDate": "2027-01-01", "invoiceDate": "2026-12-11",
            "customerId": "cust-1", "ccEmails": [], "creditCardEnabled": False,
            "achDebitEnabled": True, "useRealAccountNumber": False,
            "destination_account_ref": ref(DST),
            "lineItems": [{"name": "Work", "unitPrice": 5.0, "quantity": 1}]}
    assert client.post("/v1/mercury/invoices", headers=KEY,
                       json=body).status_code == 200
    assert feed.calls[0][2]["destinationAccountId"] == DST and entries() == []
    # A live Stripe payout row alone credits/matches nothing; only the
    # Injector-credited settled deposit in an enrolled account does.
    conn = db.get_conn(); now = db._now()
    conn.cursor().execute(db.q(
        "INSERT INTO stripe_payouts (payout_id, stripe_env, amount_cents, "
        "currency, status, provider_created_at, created_at, updated_at) "
        "VALUES ('po_fake_1', 'live', 500, 'USD', 'paid', ?, ?, ?)"),
        (now, now, now)); conn.commit(); conn.close()
    assert stripe_depositor.reconcile()["matched_now"] == 0 and entries() == []
    feed.deposit(DST, "dep-stripe-01", 5.00); injector.run_once()
    before = entries()
    assert stripe_depositor.reconcile()["matched_now"] == 1
    assert entries() == before  # attribution only, Injector already credited
    assert pools()[ref(DST)]["held_cents"] == 500

def test_source_capabilities_and_gates_off_zero_calls(client, feed, monkeypatch):
    setup(client, monkeypatch); assert enroll(client).status_code == 200
    feed.deposit(THIRD, "dep-third-01", 4.00); injector.run_once()
    r = client.get("/v1/mercury/injector/source-capabilities", headers=KEY)
    body = r.json()
    assert body["sole_funding_source"] is True
    assert len(body["accounts"]) == 3
    assert body["consolidated"]["held_cents"] == 400
    rails = {x["rail"]: x for x in body["rails"]}
    refs = {ref(SRC), ref(DST), ref(THIRD)}
    for name in ("internal_transfer", "internal_transfer_approval", "ach",
                 "ach_approval", "domestic_wire", "real_time_payment",
                 "check", "international_wire_approval"):
        assert set(rails[name]["draws_from_account_refs"]) == refs, name
        assert rails[name]["enabled"] is False
    assert rails["invoices"]["draws_from_account_refs"] == []
    assert set(rails["invoices"]["destination_account_refs"]) == refs
    assert not any(body["gates"].values())
    for secret in (SRC, DST, THIRD, "999888111", "021000021"):
        assert secret not in r.text
    # Gates off: a locally approved order executes nothing, zero calls.
    movements.create_order("movement-off-1", "ach", 100, recipient_id="r-1",
                           source_account_ref=ref(THIRD))
    movements.approve_order("movement-off-1", confirm=True)
    assert movements.run_once()["processed"] is None and feed.calls == []
    with pytest.raises(movements.MovementDisabled):
        movements.execute_order("movement-off-1")
    assert feed.calls == [] and feed.fake.calls == []
    assert client.get("/v1/mercury/injector/source-capabilities").status_code == 401
