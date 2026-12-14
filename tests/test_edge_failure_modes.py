"""Local edge-case and failure-mode tests. Temp SQLite, in-process
FastAPI, recording mocks only: no network, no provider call, no real
credential, no money. Uncertain writes must stay UNKNOWN with their
reservation/hold spent and must never be re-executed."""
import hashlib, hmac, io, json, os, sqlite3, sys, time, urllib.error
import pytest
from fastapi.testclient import TestClient
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import db, injector, mercury, mercury_worker, movements, reconciliation
import server, stripe_depositor as sd, tasks
from test_injector import Feed, confirm, dep, entries, prod
from test_mercury import KEY

SECRET = "whsec_" + "test-only-fake"

@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path / "b.db"))
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_API_KEY", "test-operator-key")
    monkeypatch.setenv("BLAZE_RATE_LIMIT_PER_MINUTE", "10000")
    for n in list(os.environ):
        if n.startswith(("MERCURY_", "PLAID_", "INJECTOR_", "STRIPE_",
                         "MOVEMENT", "MAX_PAYOUT")) or n in (
                "PAYOUTS_ENABLED", "DOCS_ENABLED", "WEBHOOKS_ENABLED"):
            monkeypatch.delenv(n, raising=False)
    server.reset_rate_limits(); db.init_db()

@pytest.fixture
def client():
    return TestClient(server.app, raise_server_exceptions=False)

class Calls:
    def __init__(self): self.calls, self.handler = [], None
    def __call__(self, method, path, body=None, **kw):
        self.calls.append((method, path, body, kw))
        return self.handler(method, path, body)

@pytest.fixture
def feed(monkeypatch):
    f = Feed(); f.request, f.stripe = Calls(), Calls()
    monkeypatch.setattr(mercury, "get_accounts", f.fake.accounts)
    monkeypatch.setattr(mercury, "create_transfer", f.fake.transfer)
    monkeypatch.setattr(mercury, "get_transaction", f.fake.transaction)
    monkeypatch.setattr(mercury, "list_transactions", f.transactions)
    monkeypatch.setattr(mercury, "_request", f.request)
    monkeypatch.setattr(sd, "_request", f.stripe)
    return f

def balance():
    return db.balances()["accounts"][0]["balance_cents"]

def enable_payouts(monkeypatch, executor):
    monkeypatch.setenv("PAYOUTS_ENABLED", "true")
    monkeypatch.setattr(server, "payout_config_check", lambda: None)
    monkeypatch.setattr(server, "payout_executor", executor)

# --- API edge cases ----------------------------------------------------

def test_amount_and_body_edges_are_clean_422(client, monkeypatch):
    calls = []
    enable_payouts(monkeypatch, lambda job: calls.append(job) or
                   {"provider_transfer_id": "t1"})
    db.fund_pool(10_000, "fund-1")
    for amount in (0, -1, True, False, 1.5, 100.0, "100", None, [100],
                   {"cents": 100}, 10_001, 2**63, 10**30):
        r = client.post("/v1/payouts", headers=KEY, json={
            "idempotency_key": "job-0001", "amount_cents": amount})
        assert r.status_code == 422, (amount, r.text)
    for body in (b"{bad", b"", b"[]", b'"x"', b"null"):
        r = client.post("/v1/payouts", content=body, headers={
            **KEY, "Content-Type": "application/json"})
        assert r.status_code == 422, body
    for key in ("short", "bad/key1", "kéy-12345", "x" * 129, 12345678):
        r = client.post("/v1/payouts", headers=KEY, json={
            "idempotency_key": key, "amount_cents": 1})
        assert r.status_code == 422, key
    assert calls == [] and balance() == 10_000  # nothing reserved
    assert client.get("/v1/payouts/nope-1234", headers=KEY).status_code == 404

def test_cap_boundary_exact_and_disabled_gate(client, monkeypatch):
    db.fund_pool(10_000, "fund-1")
    body = {"idempotency_key": "job-cap1", "amount_cents": 10_000}
    assert client.post("/v1/payouts", headers=KEY,
                       json=body).status_code == 403  # gate off first
    calls = []
    enable_payouts(monkeypatch, lambda job: calls.append(job) or
                   {"provider_transfer_id": "t-cap"})
    r = client.post("/v1/payouts", headers=KEY, json=body)
    assert r.status_code == 200 and r.json()["status"] == "SUBMITTED"
    assert balance() == 0 and len(calls) == 1
    monkeypatch.setenv("MAX_PAYOUT_CENTS", "not-an-int")
    assert client.post("/v1/payouts", headers=KEY, json={
        "idempotency_key": "job-cap2", "amount_cents": 1}).status_code == 503
    monkeypatch.setenv("MAX_PAYOUT_CENTS", "0")
    assert client.post("/v1/payouts", headers=KEY, json={
        "idempotency_key": "job-cap2", "amount_cents": 1}).status_code == 503

# --- Plaid sandbox failure modes ----------------------------------------

@pytest.mark.parametrize("result", [None, [], "x", {},
    {"provider_transfer_id": None}, {"provider_transfer_id": ""},
    {"provider_transfer_id": 123},
    {"provider_transfer_id": "t1", "provider_authorization_id": 123}])
def test_malformed_payout_result_is_unknown_never_retried(
        client, monkeypatch, result):
    calls = []
    enable_payouts(monkeypatch, lambda job: calls.append(job) or result)
    db.fund_pool(10_000, "fund-1")
    body = {"idempotency_key": "job-mal1", "amount_cents": 250}
    r = client.post("/v1/payouts", headers=KEY, json=body)
    assert r.status_code == 200 and r.json()["status"] == "UNKNOWN"
    assert client.post("/v1/payouts", headers=KEY,
                       json=body).json()["status"] == "UNKNOWN"
    assert len(calls) == 1 and balance() == 9_750  # reservation kept

def test_reconciliation_missing_or_malformed_evidence_changes_nothing(monkeypatch):
    db.fund_pool(10_000, "fund-1")
    db.claim_payout("job-0001", 250, "hash-1")
    db.transition_job("job-0001", (db.RESERVED,), db.SUBMITTING)
    db.transition_job("job-0001", (db.SUBMITTING,), db.UNKNOWN,
                      authorization_id="a1")
    for transfer in ([], "settled", {"status": "settled"},
                     {"id": "t1", "status": "settled"},  # no amount
                     {"id": 123, "status": "settled", "amount": "2.50"},
                     {"id": "t1", "status": "settled", "amount": 2.5},
                     {"id": "t1", "status": "settled", "amount": "2.51"},
                     {"id": "t1", "status": "settled", "amount": "2.50",
                      "authorization_id": "other"},
                     {"id": "t1", "status": "mystery", "amount": "2.50"}):
        monkeypatch.setattr(reconciliation, "transfer_fetcher",
                            lambda job, t=transfer: t)
        assert reconciliation.sync_job("job-0001")["status"] == db.UNKNOWN
        assert balance() == 9_750
    # A dead transfer with a malformed failure_reason still releases
    # exactly once, without crashing the sweep.
    monkeypatch.setattr(reconciliation, "transfer_fetcher", lambda job: {
        "id": "t1", "status": "failed", "amount": "2.50",
        "failure_reason": "not-a-dict"})
    assert reconciliation.sync_job("job-0001")["status"] == db.FAILED
    assert reconciliation.sync_job("job-0001")["status"] == db.FAILED
    assert balance() == 10_000

def test_db_locked_fails_closed_and_reserves_nothing(monkeypatch):
    db.fund_pool(10_000, "fund-1")
    real_connect = sqlite3.connect
    locker = real_connect(os.environ["BLAZE_DB_PATH"], isolation_level=None)
    locker.execute("BEGIN IMMEDIATE")
    monkeypatch.setattr(db.sqlite3, "connect",
                        lambda *a, **kw: real_connect(
                            *a, **{**kw, "timeout": 0.2}))
    try:
        with pytest.raises(sqlite3.OperationalError):
            db.claim_payout("job-lock1", 250, "hash-lock")
    finally:
        locker.execute("ROLLBACK"); locker.close()
    monkeypatch.setattr(db.sqlite3, "connect", real_connect)
    assert db.get_job("job-lock1") is None and balance() == 10_000

# --- transport classification (mocked urlopen, no network) --------------

class _Resp:
    def __init__(self, raw): self.raw = raw
    def read(self): return self.raw
    def __enter__(self): return self
    def __exit__(self, *a): return False

def _urlopen(outcome):
    def fake(req, timeout=None):
        if isinstance(outcome, Exception):
            raise outcome
        return _Resp(outcome)
    return fake

def _http(code, raw=b'{"message":"x"}'):
    return urllib.error.HTTPError("https://example.invalid", code, "x",
                                  {}, io.BytesIO(raw))

@pytest.mark.parametrize("code,rejected", [(400, True), (401, True),
    (403, True), (404, True), (422, True), (408, False), (409, False),
    (429, False), (500, False), (503, False)])
def test_mercury_transport_classification(monkeypatch, code, rejected):
    monkeypatch.setenv("MERCURY_SANDBOX_TOKEN",
                       "secret-token:mercury_sandbox_TESTONLY")
    monkeypatch.setattr(mercury.urllib.request, "urlopen",
                        _urlopen(_http(code)))
    with pytest.raises(mercury.MercuryRejected if rejected
                       else mercury.MercuryUnknown):
        mercury._request("POST", "/transfer", {})

@pytest.mark.parametrize("outcome", [b"[]", b'"x"', b"not json",
    urllib.error.URLError("down"), TimeoutError("slow")])
def test_mercury_malformed_or_lost_response_is_unknown(monkeypatch, outcome):
    monkeypatch.setenv("MERCURY_SANDBOX_TOKEN",
                       "secret-token:mercury_sandbox_TESTONLY")
    monkeypatch.setattr(mercury.urllib.request, "urlopen", _urlopen(outcome))
    with pytest.raises(mercury.MercuryUnknown):
        mercury._request("POST", "/transfer", {})

def _stripe_env(monkeypatch):
    monkeypatch.setenv("STRIPE_DEPOSITOR_ENABLED", "true")
    monkeypatch.setenv("STRIPE_ENV", "test")
    monkeypatch.setenv("STRIPE_SECRET_KEY", "sk_test_" + "fake")
    monkeypatch.setenv("STRIPE_WEBHOOK_SECRET", SECRET)
    monkeypatch.setenv("STRIPE_CHECKOUT_SUCCESS_URL", "https://example.com/ok")
    monkeypatch.setenv("STRIPE_CHECKOUT_CANCEL_URL", "https://example.com/no")

@pytest.mark.parametrize("outcome,unknown", [
    (_http(400), False), (_http(402), False), (_http(408), True),
    (_http(409), True), (_http(429), True), (_http(500, b"[]"), True),
    (b"[]", True), (b"not json", True),
    (urllib.error.URLError("down"), True)])
def test_stripe_transport_classification(monkeypatch, outcome, unknown):
    _stripe_env(monkeypatch)
    # feed fixture is not used here: exercise the real _request with
    # urlopen mocked, so no network can occur.
    monkeypatch.setattr(sd.urllib.request, "urlopen", _urlopen(outcome))
    with pytest.raises(sd.StripeUnknown if unknown else sd.StripeRejected):
        sd._request("POST", "/v1/checkout/sessions", {})

# --- Mercury internal transfer failure modes ----------------------------

def _leg(id_="d1", amount=-1.00, status="pending"):
    return {"id": id_, "amount": amount, "status": status}

@pytest.mark.parametrize("result", [{}, [], "x",
    {"debitTransaction": _leg(status="sent")},
    {"debitTransaction": {"amount": -1.0, "status": "sent"},
     "creditTransaction": {"amount": 1.0, "status": "sent"}},
    {"debitTransaction": _leg(amount=-9.99, status="sent"),
     "creditTransaction": _leg("c1", 9.99, "sent")},
    {"debitTransaction": {"amount": -1.0, "status": "failed"},
     "creditTransaction": {"amount": 1.0, "status": "failed"}},
    {"debitTransaction": _leg(status="sent"),
     "creditTransaction": _leg("c1", 1.0, "failed")},
    {"debitTransaction": _leg(status="processing"),
     "creditTransaction": _leg("c1", 1.0, "pending")}])
def test_internal_malformed_2xx_is_unknown_one_write(
        client, feed, monkeypatch, result):
    feed.fake.balance = 500.00; feed.fake.dst_balance = 10.00
    assert client.post("/v1/mercury/sandbox/setup",
                       headers=KEY).status_code == 200
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    assert client.post("/v1/mercury/transfers", headers=KEY, json={
        "idempotency_key": "mercury-mal-1",
        "amount_cents": 100}).status_code == 200
    calls = []
    monkeypatch.setattr(mercury, "create_transfer",
                        lambda *a: calls.append(a) or result)
    out = mercury_worker.run_once()
    assert out["processed"]["status"] == "UNKNOWN", out
    mercury_worker.run_once()
    assert len(calls) == 1  # ambiguous write is never retried

def test_internal_sync_malformed_legs_untouched(client, feed, monkeypatch):
    feed.fake.balance = 500.00; feed.fake.dst_balance = 10.00
    client.post("/v1/mercury/sandbox/setup", headers=KEY)
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    client.post("/v1/mercury/transfers", headers=KEY, json={
        "idempotency_key": "mercury-mal-1", "amount_cents": 100})
    assert mercury_worker.run_once()["processed"]["status"] == "SUBMITTED"
    for bad in ([], "x", {}, {"id": "other", "amount": -1.0,
                              "status": "sent"}):
        monkeypatch.setattr(mercury, "get_transaction",
                            lambda a, t, b=bad: b)
        assert mercury_worker.sync_job(
            "mercury-mal-1")["status"] == "SUBMITTED"

# --- movements + Stripe --------------------------------------------------

def _funded(client, feed, monkeypatch, dollars=10.00):
    prod(monkeypatch); confirm(client)
    feed.txns = [dep("deposit-edge-0001", dollars)]
    feed.fake.balance = dollars
    assert injector.run_once()["injected_net_cents"] == round(dollars * 100)

@pytest.mark.parametrize("result", [{}, [],
    {"id": "txn-1", "status": "sent"},  # no amount
    {"id": "txn-1", "status": "sent", "amount": -9.99},
    {"id": "txn-1", "status": "failed", "amount": -9.99},
    {"id": 123, "status": "sent", "amount": -1.00}])
def test_movement_malformed_write_is_unknown_hold_spent(
        client, feed, monkeypatch, result):
    _funded(client, feed, monkeypatch)
    r = client.post("/v1/mercury/movements", headers=KEY, json={
        "idempotency_key": "movement-mal-1", "rail": "ach",
        "amount_cents": 100, "recipient_id": "recipient-123"})
    assert r.status_code == 200, r.text
    assert client.post("/v1/mercury/movements/movement-mal-1/approve",
                       headers=KEY, json={"confirm": True}).status_code == 200
    monkeypatch.setenv("MOVEMENTS_EXTERNAL_ENABLED", "true")
    monkeypatch.setenv("MOVEMENT_ACH_ENABLED", "true")
    feed.request.handler = lambda m, p, b: result
    out = movements.execute_order("movement-mal-1")
    assert out["status"] == "UNKNOWN", out
    assert len(feed.request.calls) == 1
    with pytest.raises(movements.MovementError):
        movements.execute_order("movement-mal-1")  # never auto-retried
    assert len(feed.request.calls) == 1
    assert injector.pool_balance()["available_cents"] == 900  # hold spent

def _webhook(client, event):
    raw = json.dumps(event).encode(); ts = int(time.time())
    sig = hmac.new(SECRET.encode(), f"{ts}.".encode() + raw,
                   hashlib.sha256).hexdigest()
    return client.post("/v1/stripe/webhooks/receiver", content=raw,
                       headers={"Stripe-Signature": f"t={ts},v1={sig}",
                                "Content-Type": "application/json"})

def test_stripe_malformed_checkout_and_webhooks(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client); _stripe_env(monkeypatch)
    feed.stripe.handler = lambda m, p, b: {}
    r = client.post("/v1/stripe/depositor/deposits", headers=KEY, json={
        "idempotency_key": "stripe-mal-1", "amount_cents": 10000})
    assert r.status_code == 502 and sd.get_deposit("stripe-mal-1") is None
    # Same key may be retried manually: Stripe sees the same
    # idempotency key, and only then is one row recorded.
    feed.stripe.handler = lambda m, p, b: {
        "id": "cs_fake_0001", "url": "https://checkout.example/pay",
        "payment_intent": "pi_fake_0001"}
    r = client.post("/v1/stripe/depositor/deposits", headers=KEY, json={
        "idempotency_key": "stripe-mal-1", "amount_cents": 10000})
    assert r.status_code == 200, r.text
    keys = [c[3]["idempotency_key"] for c in feed.stripe.calls]
    assert keys == ["blaze-checkout-stripe-mal-1"] * 2
    for event in ([], "x", {"id": 123, "type": "x", "livemode": False},
                  {"id": "evt_1", "type": "x", "livemode": "false"},
                  {"id": "evt_2", "type": "payout.paid", "livemode": False,
                   "data": "not-a-dict"}):
        assert _webhook(client, event).status_code in (200, 401)
    assert entries() == []  # webhooks never credit

def test_stripe_out_of_order_webhook_never_un_succeeds(
        client, feed, monkeypatch):
    prod(monkeypatch); confirm(client); _stripe_env(monkeypatch)
    feed.stripe.handler = lambda m, p, b: {
        "id": "cs_fake_0001", "url": "https://checkout.example/pay",
        "payment_intent": "pi_fake_0001"}
    client.post("/v1/stripe/depositor/deposits", headers=KEY, json={
        "idempotency_key": "stripe-mal-1", "amount_cents": 10000})
    def event(id_, type_):
        return {"id": id_, "type": type_, "livemode": False,
                "data": {"object": {"id": "pi_fake_0001", "metadata": {
                    "blaze_deposit_intent": "stripe-mal-1"}}}}
    _webhook(client, event("evt_ok", "payment_intent.succeeded"))
    assert sd.get_deposit("stripe-mal-1")["status"] == "SUCCEEDED"
    _webhook(client, event("evt_late1", "payment_intent.processing"))
    _webhook(client, event("evt_late2", "payment_intent.payment_failed"))
    _webhook(client, event("evt_ok", "payment_intent.succeeded"))  # replay
    assert sd.get_deposit("stripe-mal-1")["status"] == "SUCCEEDED"
    assert entries() == []
    # Unrecognised sync status changes nothing either.
    feed.stripe.handler = lambda m, p, b: {"id": "pi_fake_0001",
                                           "status": "mystery"}
    assert sd.sync_deposit("stripe-mal-1")["status"] == "SUCCEEDED"

def test_stranded_submitting_is_surfaced_and_never_reexecuted(
        client, feed, monkeypatch):
    # Crash after claim, before/while recording a provider result:
    # the write may have happened, so no retry -- but not silent.
    db.fund_pool(10_000, "fund-1")
    db.claim_payout("job-stuck1", 250, "hash-stuck")
    db.transition_job("job-stuck1", (db.RESERVED,), db.SUBMITTING)
    assert "job-stuck1" in db.reconciliation_summary()["needs_attention"]
    calls = []
    enable_payouts(monkeypatch, lambda job: calls.append(job) or
                   {"provider_transfer_id": "t1"})
    # Replay with the stored hash's payload is not possible here (test
    # hash), so assert the DB claim itself never re-reserves.
    job, created = db.claim_payout("job-stuck1", 250, "hash-stuck")
    assert created is False and job["status"] == db.SUBMITTING
    assert calls == [] and balance() == 9_750

def test_huge_pagination_is_clamped_not_overflow(monkeypatch):
    import dual_ledger, ryan_structure
    prod(monkeypatch)
    mercury.init_mercury_db()
    out = ryan_structure.journal(limit=10**30, offset=10**30)
    assert out["entries"] == []
    out = dual_ledger.tracking(limit=10**30, offset=10**30)
    assert out["records"] == [] and out["offset"] == 2**63 - 1
    assert ryan_structure.journal(limit=-5, offset=-5)["entries"] == []

def test_confirm_must_be_real_bool_and_unknown_account_refused(
        client, feed, monkeypatch):
    from pydantic import ValidationError
    for bad in (1, "true", "yes", "on"):
        with pytest.raises(ValidationError):
            server.ConfirmRequest(confirm=bad)
    assert server.ConfirmRequest(confirm=True).confirm is True
    feed.fake.balance = 500.00; feed.fake.dst_balance = 10.00
    client.post("/v1/mercury/sandbox/setup", headers=KEY)
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    r = client.post("/v1/mercury/transfers", headers=KEY, json={
        "idempotency_key": "mercury-unk-acct", "amount_cents": 100,
        "source_account_ref": "0" * 16})
    assert r.status_code in (409, 422), r.text
    assert mercury.get_job("mercury-unk-acct") is None
    assert client.get("/v1/mercury/transfers/nope-1234",
                      headers=KEY).status_code == 404

def test_huge_env_caps_and_rule_amounts_refused(client, monkeypatch):
    monkeypatch.setenv("MAX_PAYOUT_CENTS", str(10**30))
    with pytest.raises(Exception):
        server.max_payout_cents()
    monkeypatch.setenv("MERCURY_MAX_TRANSFER_CENTS", str(10**30))
    with pytest.raises(mercury.MercuryConfigError):
        mercury.max_transfer_cents()

@pytest.mark.parametrize("raw", ["NaN", "Infinity", "-Infinity", "1e400"])
def test_non_finite_json_is_422_not_500(client, raw):
    r = client.post("/v1/payouts", headers={
        **KEY, "Content-Type": "application/json"},
        content='{"idempotency_key":"job-0001","amount_cents":' + raw + "}")
    assert r.status_code == 422 and db.get_job("job-0001") is None
    r = client.post("/v1/mercury/movements/x/approve", headers={
        **KEY, "Content-Type": "application/json"},
        content='{"confirm":' + raw + "}")
    assert r.status_code == 422

def test_trailing_newline_key_and_bad_caps_clean(client, monkeypatch):
    assert client.post("/v1/payouts", headers=KEY, json={
        "idempotency_key": "job-0001\n",
        "amount_cents": 1}).status_code == 422
    monkeypatch.setenv("MERCURY_MAX_TRANSFER_CENTS", "abc")
    assert client.get("/v1/mercury/status", headers=KEY).status_code == 503
    assert client.post("/v1/mercury/transfers", headers=KEY, json={
        "idempotency_key": "job-0001",
        "amount_cents": 1}).status_code == 503
    monkeypatch.delenv("MERCURY_MAX_TRANSFER_CENTS")
    monkeypatch.setenv("MOVEMENT_MAX_CENTS", "abc")
    assert client.get("/v1/mercury/movements/capabilities",
                      headers=KEY).status_code == 503

def test_concurrent_first_claim_same_and_different_payload():
    import threading
    from concurrent.futures import ThreadPoolExecutor
    db.fund_pool(10_000, "fund-1")
    barrier = threading.Barrier(8)
    def same(_):
        barrier.wait()
        return db.claim_payout("job-same-1", 100, "hash-same")[1]
    with ThreadPoolExecutor(8) as pool:
        assert sum(pool.map(same, range(8))) == 1
    assert balance() == 9_900
    barrier = threading.Barrier(8)
    def different(i):
        barrier.wait()
        try:
            return db.claim_payout("job-diff-1", 100 + i, f"hash-{i}")[1]
        except db.IdempotencyConflict:
            return False
    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(different, range(8)))
    assert sum(results) == 1
    assert balance() == 9_900 - db.get_job("job-diff-1")["amount_cents"]

def test_injector_status_flip_is_mismatch_not_clean(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    feed.fake.balance = 10.00
    feed.txns = [dep("deposit-flip-0001", 10.00)]
    assert injector.run_once()["outcomes"].get("credited") == 1
    feed.txns[0]["status"] = "reversed"; feed.fake.balance = 0.0
    assert injector.run_once()["outcomes"].get("reversed") == 1
    feed.txns[0]["status"] = "sent"; feed.fake.balance = 10.00
    out = injector.run_once()
    assert out["outcomes"].get("status_mismatch") == 1, out["outcomes"]
    assert injector.pool_balance()["available_cents"] == 0  # not re-credited

def test_malformed_recipient_and_invoice_zero_calls(client, feed, monkeypatch):
    _funded(client, feed, monkeypatch)
    monkeypatch.setenv("RECIPIENTS_ENABLED", "true")
    monkeypatch.setenv("INVOICES_ENABLED", "true")
    feed.request.handler = lambda m, p, b: pytest.fail("provider called")
    for body in ({"name": "A", "emails": ["a@example.com"],
                  "electronicRoutingInfo": "x"},
                 {"name": "A", "emails": ["a@example.com"], "checkInfo": "x"},
                 {"name": 123, "emails": ["a@example.com"]},
                 {"name": "A", "emails": [123]}):
        r = client.post("/v1/mercury/recipients", headers=KEY, json=body)
        assert r.status_code in (409, 422), r.text
    base = {"dueDate": "2026-12-20", "invoiceDate": "2026-12-12",
            "customerId": "cust-1", "ccEmails": [],
            "creditCardEnabled": False, "achDebitEnabled": True,
            "useRealAccountNumber": False}
    for items in ([1], "x", [], [{"name": "W", "unitPrice": -5.0, "quantity": 1}],
                  [{"name": "W", "unitPrice": 5.005, "quantity": 1}],
                  [{"name": "W", "unitPrice": 5.0, "quantity": True}],
                  [{"name": "W", "unitPrice": "5", "quantity": 1}]):
        r = client.post("/v1/mercury/invoices", headers=KEY,
                        json={**base, "lineItems": items})
        assert r.status_code in (409, 422), (items, r.text)
    assert feed.request.calls == []

def test_journal_swapped_pairs_not_balanced(client, feed, monkeypatch):
    import ryan_structure
    prod(monkeypatch); confirm(client)
    feed.txns = [dep("deposit-j1", 1.00), dep("deposit-j2", 0.01)]
    feed.fake.balance = 1.01; injector.run_once()
    assert ryan_structure.journal_totals()["balanced"] is True
    conn = db.get_conn(); cur = conn.cursor()
    cur.execute("SELECT entry_id, amount_cents FROM ledger_entries "
                "ORDER BY amount_cents DESC")
    (big, _), (small, _) = cur.fetchall()
    for entry, cents in ((big, 1), (small, 100)):
        cur.execute("UPDATE journal_lines SET debit_cents = "
                    "CASE WHEN debit_cents > 0 THEN ? ELSE 0 END, "
                    "credit_cents = CASE WHEN credit_cents > 0 THEN ? "
                    "ELSE 0 END WHERE ledger_entry_id = ?",
                    (cents, cents, entry))
    conn.commit(); conn.close()
    out = ryan_structure.journal_totals()
    assert out["balanced"] is False and out["unbalanced_entries"] == 2
