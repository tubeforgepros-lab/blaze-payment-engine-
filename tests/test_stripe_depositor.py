"""Mock-only Stripe depositor tests. No network, no real Stripe or
Mercury call, no credentials, no real money. Stripe _request is a
recording fake; Mercury is the existing injector feed fake."""
import hashlib, hmac, json, os, sys, time
import pytest
from fastapi.testclient import TestClient
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import db, deposit_intents, injector, mercury, server, stripe_depositor as sd
from test_mercury import KEY, SRC
from test_injector import Feed, confirm, dep, entries, prod

SECRET = "whsec_" + "test-only-fake"

@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path/"b.db"))
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_API_KEY", "test-operator-key")
    for n in list(os.environ):
        if n.startswith(("MERCURY_", "PLAID_", "INJECTOR_", "STRIPE_",
                         "MOVEMENT")) or n in (
                "PAYOUTS_ENABLED", "DOCS_ENABLED",
                "BLAZE_RATE_LIMIT_PER_MINUTE"):
            monkeypatch.delenv(n, raising=False)
    server.reset_rate_limits(); db.init_db()

@pytest.fixture
def client(): return TestClient(server.app)

class Stripe:
    def __init__(self): self.calls, self.handler = [], None
    def __call__(self, method, path, body=None, *, idempotency_key=None,
                 params=None):
        self.calls.append((method, path, body, idempotency_key, params))
        return self.handler(method, path, body)

@pytest.fixture
def feed(monkeypatch):
    f = Feed(); f.stripe = Stripe()
    monkeypatch.setattr(mercury, "get_accounts", f.fake.accounts)
    monkeypatch.setattr(mercury, "create_transfer", f.fake.transfer)
    monkeypatch.setattr(mercury, "get_transaction", f.fake.transaction)
    monkeypatch.setattr(mercury, "list_transactions", f.transactions)
    monkeypatch.setattr(sd, "_request", f.stripe)
    return f

def enable(monkeypatch, mode="test", key=None):
    monkeypatch.setenv("STRIPE_DEPOSITOR_ENABLED", "true")
    monkeypatch.setenv("STRIPE_ENV", mode)
    monkeypatch.setenv("STRIPE_SECRET_KEY", key or f"sk_{mode}_" + "fake")
    monkeypatch.setenv("STRIPE_WEBHOOK_SECRET", SECRET)
    monkeypatch.setenv("STRIPE_CHECKOUT_SUCCESS_URL", "https://example.com/ok")
    monkeypatch.setenv("STRIPE_CHECKOUT_CANCEL_URL", "https://example.com/no")

def session_handler(method, path, body):
    assert (method, path) == ("POST", "/v1/checkout/sessions")
    return {"id": "cs_fake_0001", "url": "https://checkout.example/pay",
            "payment_intent": "pi_fake_0001"}

def create(client, key="stripe-dep-1", cents=10000, **kw):
    return client.post("/v1/stripe/depositor/deposits", headers=KEY,
                       json={"idempotency_key": key, "amount_cents": cents, **kw})

def webhook(client, event, secret=SECRET, ts=None):
    raw = json.dumps(event).encode(); ts = ts or int(time.time())
    sig = hmac.new(secret.encode(), f"{ts}.".encode() + raw,
                   hashlib.sha256).hexdigest()
    return client.post("/v1/stripe/webhooks/receiver", content=raw,
                       headers={"Stripe-Signature": f"t={ts},v1={sig}",
                                "Content-Type": "application/json"})

def event(id_, type_, obj, live=False):
    return {"id": id_, "type": type_, "livemode": live,
            "data": {"object": obj}}

def test_gates_off_zero_stripe_calls_and_webhook_404(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    s = client.get("/v1/stripe/depositor/status", headers=KEY).json()
    assert s["stripe_depositor_enabled"] is False
    assert s["stripe_manual_payouts_enabled"] is False
    assert s["credits_ledger"] is False and s["max_deposit_cents"] == 10000
    assert client.get("/v1/stripe/depositor/status").status_code == 401
    assert create(client).status_code == 403
    assert client.post("/v1/stripe/depositor/deposits/stripe-dep-1/sync",
                       headers=KEY).status_code == 403
    assert client.post("/v1/stripe/depositor/payouts/manual", headers=KEY,
                       json={"idempotency_key": "payout-test-1",
                             "amount_cents": 100,
                             "confirm": True}).status_code == 403
    assert webhook(client, event("evt_1", "payout.paid", {})).status_code == 404
    assert client.post("/v1/stripe/depositor/reconcile",
                       headers=KEY).json()["matched_now"] == 0
    assert feed.stripe.calls == [] and entries() == []
    assert deposit_intents.list_intents() == []  # no orphan order either

def test_key_type_mode_and_live_requires_production(client, feed, monkeypatch):
    enable(monkeypatch, "live")  # Mercury still sandbox
    assert create(client).status_code == 403 and feed.stripe.calls == []
    prod(monkeypatch); confirm(client)
    monkeypatch.setenv("STRIPE_SECRET_KEY", "sk_test_" + "fake")  # mismatch
    assert create(client).status_code == 403 and feed.stripe.calls == []
    monkeypatch.setenv("STRIPE_SECRET_KEY", "not-a-stripe-key")
    assert create(client).status_code == 403 and feed.stripe.calls == []
    monkeypatch.setenv("STRIPE_SECRET_KEY", "rk_live_" + "fake")  # restricted ok
    feed.stripe.handler = session_handler
    assert create(client).status_code == 200

def test_checkout_linkage_idempotency_caps_no_credit(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client); enable(monkeypatch)
    feed.stripe.handler = session_handler
    r = create(client)
    assert r.status_code == 200, r.text
    d = r.json()
    assert d["checkout_url"] and d["credits_ledger"] is False
    assert d["checkout_session"] == "...0001" and "cs_fake_0001" not in r.text
    assert d["mercury_transfers_enabled"] is False
    method, path, body, idem, _ = feed.stripe.calls[0]
    assert idem == "blaze-checkout-stripe-dep-1"
    assert body["payment_method_types"] == ["card", "us_bank_account"]
    assert body["metadata"]["blaze_deposit_intent"] == "stripe-dep-1"
    assert body["payment_intent_data"]["metadata"] == body["metadata"]
    assert body["client_reference_id"] == "stripe-dep-1"
    assert body["line_items"][0]["price_data"]["unit_amount"] == 10000
    assert body["payment_method_options"]["us_bank_account"][
        "financial_connections"]["permissions"] == ["payment_method"]
    assert "destination" not in json.dumps(body)  # bank is Dashboard-only
    intent = deposit_intents.get_intent("stripe-dep-1")
    assert intent["provider"] == "stripe" and intent["amount_cents"] == 10000
    assert create(client).json()["created"] is False  # replay, no 2nd call
    assert len(feed.stripe.calls) == 1
    assert create(client, cents=9000).status_code == 409  # conflict
    assert create(client, "stripe-dep-2", 49).status_code == 422
    assert create(client, "stripe-dep-2", 10001).status_code == 422
    assert create(client, "stripe-dep-2", 500,
                  payment_method_types=["bitcoin"]).status_code == 422
    monkeypatch.setenv("STRIPE_DAILY_DEPOSIT_MAX_CENTS", "10500")
    assert create(client, "stripe-dep-2", 1000).status_code == 422
    assert len(feed.stripe.calls) == 1 and entries() == []
    listed = client.get("/v1/stripe/depositor/deposits", headers=KEY)
    assert "checkout.example" not in listed.text and SRC not in listed.text

def test_webhook_signature_dedupe_ach_processing_never_credits(
        client, feed, monkeypatch):
    prod(monkeypatch); confirm(client); enable(monkeypatch)
    feed.stripe.handler = session_handler; create(client)
    obj = {"id": "cs_fake_0001", "payment_status": "unpaid",
           "payment_intent": "pi_fake_0001",
           "metadata": {"blaze_deposit_intent": "stripe-dep-1"}}
    e = event("evt_ach_1", "checkout.session.completed", obj)
    assert webhook(client, e, secret="whsec_" + "wrong").status_code == 401
    assert webhook(client, e, ts=int(time.time()) - 3600).status_code == 401
    assert webhook(client, event("evt_live", "payout.paid", {}, live=True)
                   ).status_code == 401  # livemode mismatch
    r = webhook(client, e)  # ACH: Checkout done, debit NOT settled
    assert r.status_code == 200 and r.json()["credits_ledger"] is False
    assert sd.get_deposit("stripe-dep-1")["status"] == "PROCESSING"
    assert webhook(client, e).json()["duplicate"] is True
    webhook(client, event("evt_ach_2", "payment_intent.succeeded",
                          {"id": "pi_fake_0001", "metadata":
                           {"blaze_deposit_intent": "stripe-dep-1"}}))
    webhook(client, event("evt_po_1", "payout.paid",
                          {"id": "po_fake_0001", "amount": 9680,
                           "currency": "usd", "status": "paid",
                           "automatic": True, "created": int(time.time())}))
    assert sd.get_deposit("stripe-dep-1")["status"] == "SUCCEEDED"
    assert sd.list_payouts()[0]["net_cents"] == 9680
    assert entries() == []  # succeeded + paid payout still credit NOTHING
    assert injector.pool_balance()["available_cents"] == 0
    assert feed.stripe.calls[1:] == []  # webhooks call nobody

def test_sync_fee_net_from_balance_transaction(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client); enable(monkeypatch)
    feed.stripe.handler = session_handler; create(client)
    feed.stripe.handler = lambda m, p, b: {
        "id": "pi_fake_0001", "status": "succeeded",
        "latest_charge": {"balance_transaction":
                          {"amount": 10000, "fee": 320, "net": 9680}}}
    d = client.post("/v1/stripe/depositor/deposits/stripe-dep-1/sync",
                    headers=KEY).json()
    assert (d["gross_cents"], d["fee_cents"], d["net_cents"]) == (10000, 320, 9680)
    assert entries() == []

def test_live_flow_only_mercury_credits_then_unique_net_match(
        client, feed, monkeypatch):
    prod(monkeypatch); confirm(client); enable(monkeypatch, "live")
    feed.stripe.handler = session_handler; create(client)
    webhook(client, event("evt_s", "payment_intent.succeeded",
                          {"id": "pi_fake_0001", "metadata":
                           {"blaze_deposit_intent": "stripe-dep-1"}}, live=True))
    feed.stripe.handler = lambda m, p, b: {
        "status": "succeeded", "latest_charge": {"balance_transaction":
        {"amount": 10000, "fee": 320, "net": 9680}}}
    client.post("/v1/stripe/depositor/deposits/stripe-dep-1/sync", headers=KEY)
    webhook(client, event("evt_p", "payout.paid",
                          {"id": "po_fake_0001", "amount": 9680,
                           "currency": "usd", "status": "paid",
                           "automatic": True, "created": int(time.time())},
                          live=True))
    assert entries() == []
    assert client.post("/v1/stripe/depositor/reconcile",
                       headers=KEY).json()["matched_now"] == 0  # no bank money yet
    feed.txns = [dep("mercury-stripe-0001", 96.80)]; feed.fake.balance = 96.80
    out = injector.run_once()  # THE credit: net, once, Injector only
    assert out["injected_net_cents"] == 9680 and out["intents_settled"] == 0
    assert deposit_intents.get_intent("stripe-dep-1")["status"] == \
        "AWAITING_SETTLEMENT"  # gross $100 intent never exact-matched
    r = client.post("/v1/stripe/depositor/reconcile", headers=KEY).json()
    assert r["matched_now"] == 1 and r["intents_attributed_now"] == 1
    assert r["payouts_matched_cents"] == 9680 and r["fee_known_cents"] == 320
    assert deposit_intents.get_intent("stripe-dep-1")["status"] == "SETTLED"
    assert sd.get_deposit("stripe-dep-1")["status"] == "MERCURY_CREDITED"
    injector.run_once()
    assert client.post("/v1/stripe/depositor/reconcile",
                       headers=KEY).json()["matched_now"] == 0
    assert [a for a, k, _ in entries()] == [9680]  # never double-credited
    assert mercury.transfers_enabled() is False

def test_ambiguous_and_test_mode_never_force_matched(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client); enable(monkeypatch, "live")
    feed.txns = [dep("mercury-a-0001", 50.00), dep("mercury-b-0002", 50.00)]
    feed.fake.balance = 100.00; injector.run_once()
    webhook(client, event("evt_p", "payout.paid",
                          {"id": "po_fake_0001", "amount": 5000,
                           "currency": "usd", "status": "paid",
                           "created": int(time.time())}, live=True))
    r = sd.reconcile()  # two equal credits: a human decides, not code
    assert r["matched_now"] == 0 and r["ambiguous_or_batched"] == 1
    assert injector.pool_balance()["available_cents"] == 10000  # money intact
    monkeypatch.setenv("STRIPE_ENV", "test")
    monkeypatch.setenv("STRIPE_SECRET_KEY", "sk_test_" + "fake")
    webhook(client, event("evt_t", "payout.paid",
                          {"id": "po_test_0001", "amount": 10000,
                           "currency": "usd", "status": "paid",
                           "created": int(time.time())}))
    assert sd.reconcile()["matched_now"] == 0  # test payouts are not money

def test_manual_payout_separate_gate_confirm_cap_idempotent(
        client, feed, monkeypatch):
    prod(monkeypatch); confirm(client); enable(monkeypatch)
    body = {"idempotency_key": "payout-test-1", "amount_cents": 5000,
            "confirm": True}
    assert client.post("/v1/stripe/depositor/payouts/manual", headers=KEY,
                       json=body).status_code == 403  # separate gate off
    monkeypatch.setenv("STRIPE_MANUAL_PAYOUTS_ENABLED", "true")
    assert client.post("/v1/stripe/depositor/payouts/manual", headers=KEY,
                       json={**body, "confirm": False}).status_code == 409
    assert client.post("/v1/stripe/depositor/payouts/manual", headers=KEY,
                       json={**body, "amount_cents": 10001}).status_code == 422
    assert feed.stripe.calls == []
    feed.stripe.handler = lambda m, p, b: {
        "id": "po_fake_0009", "amount": 5000, "currency": "usd",
        "status": "pending", "automatic": False, "created": int(time.time())}
    r = client.post("/v1/stripe/depositor/payouts/manual", headers=KEY, json=body)
    assert r.status_code == 200 and r.json()["credits_ledger"] is False
    assert feed.stripe.calls[0][1] == "/v1/payouts"
    assert feed.stripe.calls[0][3] == "blaze-payout-payout-test-1"
    assert "destination" not in feed.stripe.calls[0][2]
    assert client.post("/v1/stripe/depositor/payouts/manual", headers=KEY,
                       json=body).json()["created"] is False
    assert len(feed.stripe.calls) == 1 and entries() == []

def test_form_encoding_and_signature_units():
    out = dict(sd._flatten({"a": {"b": [1, "x"]}, "c": True}, "", []))
    assert out == {"a[b][0]": "1", "a[b][1]": "x", "c": "true"}

# --- Injector as THE named source of all Blaze money ------------------------

import mercury_worker, money_sources, movements

def test_source_registry_and_capabilities(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    r = client.get("/v1/mercury/injector/sources", headers=KEY).json()
    assert r["source"] == injector.SOURCE == "mercury_injector_pool"
    assert r["sole_funding_source"] is True and r["credited_deposits_cents"] == 0
    by = {s["id"]: s for s in r["sources"]}
    assert set(by) == {"stripe", "mercury_deposit", "mercury_invoice"}
    assert by["stripe"]["enabled"] is False and by["stripe"]["configured"] is False
    assert by["mercury_invoice"]["settled_cents"] is None  # no invented split
    assert not any(s["credits_ledger"] for s in by.values())
    feed.txns = [dep("mercury-stripe-0001", 96.80), dep("mercury-direct-0002", 5.00)]
    feed.fake.balance = 101.80; injector.run_once()
    conn = db.get_conn()  # live payout tracking row, as a webhook leaves it
    sd._upsert_payout(conn.cursor(), {"id": "po_fake_0001", "amount": 9680,
        "currency": "usd", "status": "paid", "created": int(time.time())}, "live")
    conn.commit(); conn.close()
    assert sd.reconcile()["matched_now"] == 1
    cap = client.get("/v1/mercury/movements/capabilities", headers=KEY).json()
    src = cap["funding_source"]; by = {s["id"]: s for s in src["sources"]}
    assert src["source"] == "mercury_injector_pool"
    assert by["stripe"]["settled_cents"] == 9680
    assert by["mercury_deposit"]["settled_cents"] == 500
    assert 9680 + 500 == src["credited_deposits_cents"] == 10180
    assert src["pool"]["source"] == "mercury_injector_pool"
    assert feed.stripe.calls == []  # registry/capabilities call nobody

def test_uninjected_balance_cannot_fund_transfer_or_movement(
        client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    feed.fake.balance = 100.00; feed.txns = []  # real balance, no injection
    writes = []
    monkeypatch.setattr(mercury, "_request",
                        lambda *a, **k: writes.append(a) or {})
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    mercury.create_job("transfer-src-1", 100)
    out = mercury_worker.run_once()
    assert out["processed"]["status"] == "QUEUED"  # transient, not consumed
    assert out["blocked_reasons"] == ["insufficient_injector_pool"]
    assert "Injector pool source" in out["processed"]["failure_reason"]
    assert feed.fake.calls == []  # no Mercury transfer write
    monkeypatch.delenv("MERCURY_TRANSFERS_ENABLED")
    r = client.post("/v1/mercury/movements", headers=KEY, json={
        "idempotency_key": "movement-src-1", "rail": "ach",
        "amount_cents": 100, "recipient_id": "recipient-123"})
    assert r.status_code == 200, r.text
    client.post("/v1/mercury/movements/movement-src-1/approve",
                headers=KEY, json={"confirm": True})
    monkeypatch.setenv("MOVEMENTS_EXTERNAL_ENABLED", "true")
    monkeypatch.setenv("MOVEMENT_ACH_ENABLED", "true")
    out = movements.execute_order("movement-src-1")
    assert out["status"] == "FAILED" and "Injector pool source" in out["failure_reason"]
    assert writes == []  # no movement write either
    # The requeued transfer's $1 hold is still active against a $0
    # pool: shown negative, never clamped, and nothing spendable.
    assert money_sources.registry()["pool"]["available_cents"] == -100
    assert money_sources.registry()["pool"]["reserved_cents"] == 100
