"""Mock-only Ryan structure tests. No network, no real money."""
import hashlib, hmac, json, os, sys, time, urllib.error
import pytest
from fastapi.testclient import TestClient
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import db, deposit_intents, injector, mercury, plaid_readonly, server
from test_injector import Feed, confirm, dep, entries, prod
from test_mercury import KEY, SRC
from test_movements import Calls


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
    f = Feed(); f.request = Calls()
    monkeypatch.setattr(mercury, "get_accounts", f.fake.accounts)
    monkeypatch.setattr(mercury, "create_transfer", f.fake.transfer)
    monkeypatch.setattr(mercury, "get_transaction", f.fake.transaction)
    monkeypatch.setattr(mercury, "list_transactions", f.transactions)
    monkeypatch.setattr(mercury, "_request", f.request)
    return f


def test_auth_production_only_and_plaid_readonly_structure(client, feed, monkeypatch):
    assert client.get("/v1/mercury/journal").status_code == 401
    assert client.get("/v1/mercury/journal", headers=KEY).status_code == 403
    prod(monkeypatch); confirm(client)
    out = client.get("/v1/mercury/ryan-structure", headers=KEY).json()
    assert out["provider_calls"] == 0 and out["money_moved"] is False
    plaid = out["doors"]["plaid_readonly"]
    assert plaid["built"] is True and plaid["enabled"] is False
    assert plaid["transfer_code"] is False
    assert plaid["credits_ledger"] is False
    assert any("Not eligible" in m for m in plaid["missing_pieces"])
    assert out["doors"]["invoice_and_receipt"]["invoices_enabled"] is False
    assert feed.request.calls == [] and feed.fake.calls == []


def test_journal_balanced_csv_and_settled_receipt(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    feed.txns = [dep("deposit-ryan-0001", 2.50),
                 dep("outflow-ryan-0001", -0.50)]
    feed.fake.balance = 2.00
    injector.run_once()
    out = client.get("/v1/mercury/journal", headers=KEY).json()
    assert out["balanced"] is True
    assert out["total_debit_cents"] == out["total_credit_cents"] == 300
    assert {e["event"] for e in out["entries"]} == {
        "MERCURY_INJECTION", "MERCURY_EXTERNAL_OUTFLOW"}
    assert all(sum(l["debit_cents"] for l in e["lines"]) ==
               sum(l["credit_cents"] for l in e["lines"])
               for e in out["entries"])
    csv_text = client.get("/v1/mercury/journal.csv", headers=KEY).text
    assert csv_text.startswith("date,journal_entry_id,event,reference")
    assert "MERCURY_INJECTION" in csv_text and SRC not in csv_text
    r = client.get("/v1/mercury/receipts/deposit-ryan-0001", headers=KEY)
    assert r.status_code == 200, r.text
    assert r.json()["amount_cents"] == 250
    assert r.json()["blaze_status"] == "CREDITED" and SRC not in r.text
    assert client.get("/v1/mercury/receipts/nope",
                      headers=KEY).status_code == 404


def test_pending_deposit_has_no_journal_cash_or_receipt(
        client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    feed.txns = [dep("deposit-pending-1", 5.00, status="pending")]
    injector.run_once()
    assert client.get("/v1/mercury/journal",
                      headers=KEY).json()["entries"] == []
    r = client.get("/v1/mercury/receipts/deposit-pending-1", headers=KEY)
    assert r.status_code == 409 and "not a settled" in r.text


def test_webhook_notice_requests_verification_credits_nothing(
        client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    monkeypatch.setenv("WEBHOOKS_ENABLED", "true")
    monkeypatch.setenv("MERCURY_WEBHOOK_SECRET", "test-webhook-secret")
    raw = json.dumps({"id": "evt-ryan-1", "type": "transaction.updated",
                      "resourceId": "txn-secret-9999"}).encode()
    ts = int(time.time())
    sig = hmac.new(b"test-webhook-secret", f"{ts}.".encode() + raw,
                   hashlib.sha256).hexdigest()
    headers = {"Mercury-Signature": f"t={ts},v1={sig}"}
    r = client.post("/v1/mercury/webhooks/receiver", content=raw,
                    headers=headers)
    assert r.json()["verification_requested"] is True
    r = client.post("/v1/mercury/webhooks/receiver", content=raw,
                    headers=headers)
    assert r.json()["duplicate"] is True
    assert r.json()["verification_requested"] is False
    assert entries() == [] and feed.request.calls == []
    reqs = client.get("/v1/mercury/verification-requests",
                      headers=KEY).json()["requests"]
    assert [(x["status"], x["resource_id_masked"]) for x in reqs] == [
        ("PENDING", "...9999")]
    injector.run_once()  # checks Mercury itself; still no deposit
    reqs = client.get("/v1/mercury/verification-requests",
                      headers=KEY).json()["requests"]
    assert reqs[0]["status"] == "VERIFIED" and entries() == []


def test_invoice_link_gated_then_receipt_names_invoice(
        client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    deposit_intents.create_intent("order-ryan-0001", 250)
    url = "/v1/mercury/invoices/inv-1/link-deposit-intent"
    body = {"deposit_intent_key": "order-ryan-0001"}
    assert client.post(url, headers=KEY, json=body).status_code == 403
    assert feed.request.calls == []  # gate off: zero Mercury calls
    monkeypatch.setenv("INVOICES_ENABLED", "true")
    feed.request.handler = lambda m, p, b: {
        "id": "inv-1", "status": "Unpaid", "invoiceNumber": "INV-1"}
    r = client.post(url, headers=KEY, json=body)
    assert r.status_code == 200 and r.json()["created"] is True
    assert entries() == []  # a link is not money
    assert client.post(url, headers=KEY,
                       json=body).json()["created"] is False
    feed.txns = [dep("deposit-invoice-1", 2.50)]
    feed.fake.balance = 2.50
    injector.run_once()
    receipt = client.get("/v1/mercury/receipts/deposit-invoice-1",
                         headers=KEY).json()
    assert receipt["invoice_id"] == "inv-1"
    assert receipt["invoice_number"] == "INV-1"
    assert receipt["deposit_intent_key"] == "order-ryan-0001"


class PlaidHTTP:
    """Mock Plaid HTTPS. Records URLs; returns masked-source data plus
    fields Blaze must drop, so the test proves whitelisting."""
    def __init__(self):
        self.urls = []; self.fail = False
    def __call__(self, req, timeout=None):
        self.urls.append(req.full_url)
        if self.fail:
            raise urllib.error.URLError("mock outage")
        payload = {"accounts": [{
            "account_id": "plaid-account-private-1234", "mask": "6789",
            "name": "Checking", "type": "depository",
            "subtype": "checking",
            "account_number": "123456789012", "routing": "021000021",
            "balances": {"available": 75.25, "current": 80.00,
                         "iso_currency_code": "USD"}}],
            "access_token": "must-never-return"}
        class Response:
            def __enter__(self): return self
            def __exit__(self, *a): return False
            def read(self): return json.dumps(payload).encode()
        return Response()


def test_plaid_readonly_gate_masked_checks_and_invoice(
        client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    http = PlaidHTTP()
    monkeypatch.setattr(plaid_readonly.urllib.request, "urlopen", http)
    base = "/v1/mercury/plaid-readonly"
    assert client.get(base + "/status").status_code == 401
    status = client.get(base + "/status", headers=KEY).json()
    assert status["enabled"] is False and status["provider_calls"] == 0
    assert client.get(base + "/accounts", headers=KEY).status_code == 403
    assert http.urls == []  # gate off: zero Plaid calls
    monkeypatch.setenv("PLAID_READONLY_ENABLED", "true")
    monkeypatch.setenv("PLAID_READONLY_ENV", "production")
    r = client.get(base + "/accounts", headers=KEY)
    assert r.status_code == 403 and "PLAID_READONLY_SECRET" in r.text
    assert http.urls == []  # missing credentials: still zero calls
    monkeypatch.setenv("PLAID_READONLY_CLIENT_ID", "mock-client-id")
    monkeypatch.setenv("PLAID_READONLY_SECRET", "mock-plaid-secret")
    monkeypatch.setenv("PLAID_READONLY_ACCESS_TOKEN", "mock-access-token")
    monkeypatch.setenv("PLAID_READONLY_ACCOUNT_ID",
                       "plaid-account-private-1234")
    # Distinct read-only names are allowed; legacy Transfer secret is not.
    assert mercury.validate_environment() == "production"
    monkeypatch.setenv("PLAID_SECRET", "legacy")
    with pytest.raises(mercury.MercuryConfigError):
        mercury.validate_environment()
    monkeypatch.delenv("PLAID_SECRET")
    r = client.get(base + "/balances", headers=KEY)
    assert r.status_code == 200, r.text
    account = r.json()["accounts"][0]
    assert account["account_mask"] == "...6789"
    assert account["available_cents"] == 7525
    for secret in ("mock-plaid-secret", "mock-access-token",
                   "plaid-account-private-1234", "123456789012",
                   "021000021", "must-never-return"):
        assert secret not in r.text
    enough = client.post(base + "/source-check", headers=KEY,
                         json={"amount_cents": 5000}).json()
    assert enough["result"] == "enough"
    assert enough["external_hold"] is False
    assert enough["paid_or_settled"] is False
    short = client.post(base + "/source-check", headers=KEY,
                        json={"amount_cents": 8000}).json()
    assert short["result"] == "not_enough"
    http.fail = True
    unknown = client.post(base + "/source-check", headers=KEY,
                          json={"amount_cents": 100}).json()
    assert unknown["result"] == "unknown"
    assert unknown["available_cents"] is None  # never $0, never enough
    http.fail = False
    assert entries() == []  # eyes credit nothing
    assert all(u.endswith(("/accounts/get", "/accounts/balance/get"))
               for u in http.urls)
    assert not any("transfer" in u or "/auth/" in u for u in http.urls)
    body = {"dueDate": "2027-01-01", "invoiceDate": "2026-12-12",
            "customerId": "cust-1", "ccEmails": [],
            "creditCardEnabled": False, "achDebitEnabled": False,
            "useRealAccountNumber": False, "invoiceNumber": "INV-R1",
            "lineItems": [{"name": "Work", "unitPrice": 50.0,
                           "quantity": 1}],
            "require_plaid_readonly_check": True,
            "plaid_readonly_check_id": enough["check_id"]}
    assert client.post("/v1/mercury/invoices", headers=KEY,
                       json=body).status_code == 403
    assert feed.request.calls == []  # invoice gate still off
    monkeypatch.setenv("INVOICES_ENABLED", "true")
    feed.request.handler = lambda m, p, b: {
        "id": "inv-plaid-1", "status": "Unpaid", "invoiceNumber": "INV-R1"}
    r = client.post("/v1/mercury/invoices", headers=KEY, json=body)
    assert r.status_code == 200, r.text
    sent = feed.request.calls[0][2]
    assert sent["sendEmailOption"] == "DontSend"
    assert "plaid_readonly_check_id" not in sent
    assert r.json()["plaid_readonly_check"]["account_mask"] == "...6789"
    assert entries() == []  # invoice + balance check are not money
    assert client.post("/v1/mercury/invoices", headers=KEY,
                       json=body).status_code == 409  # check not reusable


def test_integration_loop_zero_clean_idempotent_gates_off(
        client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    feed.fake.calls.clear(); feed.reads.clear()
    assert client.post("/v1/mercury/integration-loop/run-once").status_code == 401
    status = client.get("/v1/mercury/integration-loop/status",
                        headers=KEY).json()
    assert status["provider_calls"] == 0 and status["held_cents"] == 0
    assert status["doors"]["automation_rules_enabled"] == 0
    first = client.post("/v1/mercury/integration-loop/run-once",
                        headers=KEY)
    assert first.status_code == 200, first.text
    out = first.json()
    assert out["steps"] == [
        "plaid_readonly_eyes", "webhook_notices_look_now",
        "injector_mercury_verification", "journal_ledger_check",
        "receipts_for_newly_settled", "doors_and_next_missing_piece"]
    assert out["plaid_readonly"]["result"] == "off"
    assert out["held_cents"] == 0 and out["drift_cents"] == 0
    assert out["journal"]["balanced"] is True and out["clean_cycle"]
    assert "still $0" in out["plain"]
    assert out["rules_created_or_enabled"] == 0
    assert out["invoices_sent"] == out["transfers_made"] == 0
    assert out["doors"]["loop_evaluates_rules"] is False
    assert entries() == [] and feed.request.calls == []
    second = client.post("/v1/mercury/integration-loop/run-once",
                         headers=KEY).json()
    assert second["changed"] is False
    assert second["changes"]["ledger_entries_added"] == 0
    assert second["newly_settled_receipts"] == [] and entries() == []


def test_integration_loop_order_settled_to_journal_receipt(
        client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    order = []
    http = PlaidHTTP()
    real_http = http.__call__
    def plaid_http(req, timeout=None):
        order.append("plaid"); return real_http(req, timeout)
    monkeypatch.setattr(plaid_readonly.urllib.request, "urlopen", plaid_http)
    real_txns = feed.transactions
    def mercury_txns(*a, **kw):
        if "mercury" not in order: order.append("mercury")
        return real_txns(*a, **kw)
    monkeypatch.setattr(mercury, "list_transactions", mercury_txns)
    for name, value in (("PLAID_READONLY_ENABLED", "true"),
                        ("PLAID_READONLY_ENV", "production"),
                        ("PLAID_READONLY_CLIENT_ID", "mock-client"),
                        ("PLAID_READONLY_SECRET", "mock-secret"),
                        ("PLAID_READONLY_ACCESS_TOKEN", "mock-token")):
        monkeypatch.setenv(name, value)
    # A signed notice says look now; it credits nothing by itself.
    monkeypatch.setenv("WEBHOOKS_ENABLED", "true")
    monkeypatch.setenv("MERCURY_WEBHOOK_SECRET", "test-webhook-secret")
    raw = json.dumps({"id": "evt-loop-1", "type": "transaction.updated",
                      "resourceId": "txn-loop-9999"}).encode()
    ts = int(time.time())
    sig = hmac.new(b"test-webhook-secret", f"{ts}.".encode() + raw,
                   hashlib.sha256).hexdigest()
    client.post("/v1/mercury/webhooks/receiver", content=raw,
                headers={"Mercury-Signature": f"t={ts},v1={sig}"})
    assert entries() == []
    feed.txns = [dep("deposit-loop-0001", 2.50)]
    feed.fake.balance = 2.50
    out = client.post("/v1/mercury/integration-loop/run-once",
                      headers=KEY).json()
    assert order == ["plaid", "mercury"]  # eyes first, then Mercury truth
    assert out["plaid_readonly"]["accounts"][0]["account_mask"] == "...6789"
    assert out["notices"]["verified_this_cycle"] == 1
    assert out["held_cents"] == 250 and out["drift_cents"] == 0
    assert out["journal"]["balanced"] is True
    assert out["journal"]["total_debit_cents"] == 250
    # Masked + opaque ref: the full Mercury ID never leaves the loop.
    assert out["newly_settled_receipts"][0]["transaction_id"] == "...0001"
    assert "deposit-loop-0001" not in json.dumps(out)
    by_ref = client.get(
        out["newly_settled_receipts"][0]["receipt_endpoint"], headers=KEY)
    assert by_ref.status_code == 200 and by_ref.json()["amount_cents"] == 250
    assert "deposit-loop-0001" not in by_ref.text
    receipt = client.get("/v1/mercury/receipts/deposit-loop-0001",
                         headers=KEY)
    assert receipt.status_code == 200 and receipt.json()["amount_cents"] == 250
    assert out["transfers_made"] == 0 and feed.request.calls == []
    before = entries()
    second = client.post("/v1/mercury/integration-loop/run-once",
                         headers=KEY).json()
    assert second["changed"] is False and entries() == before
    assert second["newly_settled_receipts"] == []


# --- pre-deploy truthfulness fixes (mock only, dummy values) -----------

def _loop(client):
    r = client.post("/v1/mercury/integration-loop/run-once", headers=KEY)
    assert r.status_code == 200, r.text
    return r.json()


def _plaid_env(monkeypatch):
    for n, v in (("PLAID_READONLY_ENABLED", "true"),
                 ("PLAID_READONLY_ENV", "production"),
                 ("PLAID_READONLY_CLIENT_ID", "mock-client"),
                 ("PLAID_READONLY_SECRET", "mock-secret"),
                 ("PLAID_READONLY_ACCESS_TOKEN", "mock-token")):
        monkeypatch.setenv(n, v)


def test_loop_unconfigured_disabled_skipped_never_clean(client, feed, monkeypatch):
    prod(monkeypatch)
    out = _loop(client)  # nothing confirmed: Mercury not polled
    assert out["clean_cycle"] is False and out["cycle_state"] == "not_polled"
    assert "still $0" not in out["plain"]
    confirm(client)
    monkeypatch.setenv("INJECTOR_ENABLED", "false")
    out = _loop(client)
    assert out["clean_cycle"] is False and out["cycle_state"] == "not_polled"
    recv = out["mirror"]["receiving_mercury"]
    assert recv["state"] == "not_polled"
    assert all(a["mercury_available_cents"] is None for a in recv["accounts"])
    monkeypatch.delenv("INJECTOR_ENABLED")
    monkeypatch.setattr(injector, "_acquire_cycle_lock", lambda *a, **k: None)
    out = _loop(client)
    assert out["clean_cycle"] is False and out["cycle_state"] == "skipped"


def test_loop_drift_offsetting_missing_balance_and_failure(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    feed.fake.balance, feed.fake.dst_balance = 1.00, -1.00  # offsetting
    out = _loop(client)
    assert out["drift_cents"] == 0  # consolidated hides it; accounts do not
    assert out["clean_cycle"] is False and out["cycle_state"] == "drift"
    assert sorted(a["drift_cents"] for a in
                  out["mirror"]["receiving_mercury"]["accounts"]) == [-100, 100]
    feed.fake.balance = feed.fake.dst_balance = 0.0
    def no_balance():
        rows = [dict(r) for r in feed.fake.accounts()]
        rows[0].pop("availableBalance"); return rows
    monkeypatch.setattr(mercury, "get_accounts", no_balance)
    out = _loop(client)  # missing balance is unknown, never $0
    assert out["clean_cycle"] is False and out["cycle_state"] == "unknown"
    assert out["mirror"]["receiving_mercury"]["state"] == "unknown"
    monkeypatch.setattr(mercury, "get_accounts", feed.fake.accounts)
    def boom(*a, **k):
        raise mercury.MercuryRejected("Mercury HTTP 403 (mock)")
    monkeypatch.setattr(mercury, "list_transactions", boom)
    out = _loop(client)  # structured unknown, not a 500
    assert out["clean_cycle"] is False
    assert out["cycle_state"] == "failed_unknown"
    assert "repeat-safe" in out["injector"]["detail"]


def test_strict_parsing_and_envelopes():
    for bad in (0.999, True, None, "x", float("inf"), 10**30):
        with pytest.raises(mercury.MercuryUnknown):
            mercury.dollars_to_cents(bad)
    assert mercury.dollars_to_cents(2.50) == 250
    assert mercury._list_field({"accounts": []}, "accounts") == []
    for bad in ({}, {"accounts": None}, {"accounts": [1]}, []):
        with pytest.raises(mercury.MercuryUnknown):
            mercury._list_field(bad, "accounts")
    assert mercury.public_account({"id": "x-1234"})[
        "available_balance_cents"] is None


def test_malformed_and_unknown_status_not_clean(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    feed.txns = [dep("txn-subcent-1", 0.999),
                 dep("txn-weird-1", 1.00, status="mystery"),
                 dep("txn-zero-1", 0.00)]
    out = _loop(client)
    assert out["injector"]["outcomes"]["malformed_transaction"] == 1
    assert out["injector"]["outcomes"]["unknown_status"] == 1
    assert out["injector"]["outcomes"]["zero_amount"] == 1
    assert out["clean_cycle"] is False and entries() == []


def test_truncated_cycle_verifies_no_notices_count_uncapped(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client); mercury.init_mercury_db()
    conn = db.get_conn()
    conn.cursor().executemany(
        "INSERT INTO injector_verification_requests VALUES "
        "(?, 'transaction.updated', '...9999', 'PENDING', "
        "'2026-01-01T00:00:00+00:00', NULL)",
        [(f"evt-{i}",) for i in range(501)])
    conn.commit(); conn.close()
    status = client.get("/v1/mercury/integration-loop/status",
                        headers=KEY).json()
    assert status["pending_notices"] == 501  # SQL COUNT, not a 500 cap
    monkeypatch.setenv("INJECTOR_PAGE_SIZE", "1")
    monkeypatch.setenv("INJECTOR_MAX_PAGES", "1")
    feed.txns = [dep("deposit-trunc-1", 2.50)]; feed.fake.balance = 2.50
    out = _loop(client)
    assert out["clean_cycle"] is False and out["cycle_state"] == "incomplete"
    assert out["injector"]["truncated"] is True
    assert out["notices"]["verified_this_cycle"] == 0
    assert out["notices"]["pending_after"] == 501
    monkeypatch.setenv("INJECTOR_MAX_PAGES", "5")
    out = _loop(client)
    assert out["notices"]["verified_this_cycle"] == 501
    assert out["clean_cycle"] is True


def test_mirror_gate_off_no_check_stale_future_fresh_read(client, feed, monkeypatch):
    from datetime import datetime, timedelta, timezone
    prod(monkeypatch); confirm(client)
    st = client.get("/v1/mercury/integration-loop/status", headers=KEY).json()
    src = st["mirror"]["source_plaid"]
    assert src["state"] == "off" and src["last_source_check"] is None
    assert src["current_balance_known"] is False
    assert src["credits_ledger"] is src["external_hold"] is False
    assert st["mirror"]["receiving_mercury"]["state"] == "not_polled"
    assert st["mirror"]["complete"] is False and st["provider_calls"] == 0
    clean = _loop(client)  # Plaid off can be clean Mercury, mirror incomplete
    assert clean["clean_cycle"] is True
    assert clean["mirror"]["complete"] is False
    _plaid_env(monkeypatch)
    st = client.get("/v1/mercury/integration-loop/status", headers=KEY).json()
    assert st["mirror"]["source_plaid"]["state"] == "no_check"
    mercury.init_mercury_db(); conn = db.get_conn()
    def put(cid, env, when):
        conn.cursor().execute(db.q(
            "INSERT OR REPLACE INTO plaid_readonly_source_checks VALUES "
            "(?, ?, 'ref1', '...6789', 5000, 7525, 'USD', 'enough', '', ?)"),
            (cid, env, when)); conn.commit()
    now = datetime.now(timezone.utc)
    put("c1", "production", (now - timedelta(hours=2)).isoformat())
    put("c2", "sandbox", now.isoformat())  # dummy money never mirrors
    st = client.get("/v1/mercury/integration-loop/status", headers=KEY).json()
    assert st["mirror"]["source_plaid"]["state"] == "stale"
    put("c1", "production", (now + timedelta(hours=2)).isoformat())
    src = client.get("/v1/mercury/integration-loop/status",
                     headers=KEY).json()["mirror"]["source_plaid"]
    assert src["state"] == "stale"
    assert src["last_source_check"]["time_valid"] is False
    with pytest.raises(plaid_readonly.PlaidReadOnlyError):
        plaid_readonly.require_invoice_check("c1", 100)
    put("c1", "production", now.isoformat()); conn.close()
    st = client.get("/v1/mercury/integration-loop/status", headers=KEY).json()
    assert st["mirror"]["source_plaid"]["state"] == "fresh"
    assert st["mirror"]["complete"] is False  # status never polls Mercury
    monkeypatch.setattr(plaid_readonly.urllib.request, "urlopen", PlaidHTTP())
    out = _loop(client)
    assert out["mirror"]["source_plaid"]["state"] == "read"
    assert out["mirror"]["source_plaid"]["fresh_read"][
        "enough_result"] == "not_evaluated"
    assert out["mirror"]["receiving_mercury"]["state"] == "matched"
    assert out["mirror"]["complete"] is True and entries() == []


def test_plaid_subcent_bad_duplicate_nonusd_and_strict_amount(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client); _plaid_env(monkeypatch)
    payload = {"accounts": [
        {"account_id": "a-1", "mask": "6789", "name": "Chk 123456789",
         "type": "depository", "balances": {
             "available": 0.999, "current": 80.00,
             "iso_currency_code": "USD"}},
        {"account_id": "a-1", "balances": {}}, {},  # duplicate + bad
        {"account_id": "a-2", "mask": "1111", "balances": {
            "available": 50.00, "iso_currency_code": "EUR"}}]}
    class HTTP:
        def __call__(self, req, timeout=None):
            body = json.dumps(payload).encode()
            class R:
                def __enter__(self): return self
                def __exit__(self, *a): return False
                def read(self): return body
            return R()
    monkeypatch.setattr(plaid_readonly.urllib.request, "urlopen", HTTP())
    out = client.get("/v1/mercury/plaid-readonly/balances", headers=KEY).json()
    assert out["refused_rows"] == 2 and len(out["accounts"]) == 2
    assert out["accounts"][0]["available_cents"] is None  # not rounded 100
    assert "123456789" not in json.dumps(out)
    assert out["accounts"][1]["available_cents"] is None  # EUR is not USD cents
    payload["accounts"] = []
    assert client.get("/v1/mercury/plaid-readonly/balances",
                      headers=KEY).status_code == 502  # unknown, not empty read
    for bad in (1.5, "100", True, 10**30):
        assert client.post("/v1/mercury/plaid-readonly/source-check",
                           headers=KEY,
                           json={"amount_cents": bad}).status_code == 422


def test_journal_all_entry_totals_and_masked_references(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    feed.txns = [dep("deposit-journal-0001", 2.50),
                 dep("deposit-journal-0002", 1.50)]
    feed.fake.balance = 4.00; injector.run_once()
    r = client.get("/v1/mercury/journal?limit=1", headers=KEY)
    out = r.json()
    assert out["truncated"] is True and out["entries_total"] == 2
    assert out["total_debit_cents"] == 400  # all entries, not the slice
    assert out["slice_debit_cents"] == 250
    assert out["matches_bank"] is None
    assert "deposit-journal" not in r.text
    assert "deposit-journal" not in client.get(
        "/v1/mercury/journal.csv", headers=KEY).text
    assert out["entries"][0]["reference"] == "injection:...0001"


def test_invoice_link_mismatch_cancelled_and_bad_intent(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    deposit_intents.create_intent("order-fix-0001", 250)
    monkeypatch.setenv("INVOICES_ENABLED", "true")
    url = "/v1/mercury/invoices/inv-9/link-deposit-intent"
    body = {"deposit_intent_key": "order-fix-0001"}
    feed.request.handler = lambda m, p, b: {"id": "other", "status": "Unpaid"}
    assert client.post(url, headers=KEY, json=body).status_code == 409
    feed.request.handler = lambda m, p, b: {"id": "inv-9", "status": "Cancelled"}
    assert client.post(url, headers=KEY, json=body).status_code == 409
    feed.request.handler = lambda m, p, b: {"id": "inv-9", "status": ""}
    assert client.post(url, headers=KEY, json=body).status_code == 409
    conn = db.get_conn()
    conn.cursor().execute("UPDATE deposit_intents SET status='CANCELLED'")
    conn.commit(); conn.close()
    feed.request.handler = lambda m, p, b: {
        "id": "inv-9", "status": "Unpaid", "invoiceNumber": "INV-9"}
    assert client.post(url, headers=KEY, json=body).status_code == 409
    assert entries() == []


def test_migration_14_idempotent(client, feed, monkeypatch):
    prod(monkeypatch)
    mercury.init_mercury_db(); mercury.init_mercury_db()
    conn = db.get_conn(); cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM schema_migrations WHERE version = 14")
    assert cur.fetchone()[0] == 1
    cur.execute("SELECT name FROM sqlite_master WHERE type='table'")
    tables = {r[0] for r in cur.fetchall()}; conn.close()
    assert {"injector_verification_requests", "plaid_readonly_source_checks",
            "mercury_invoice_deposit_links",
            "mercury_invoice_plaid_checks"} <= tables
