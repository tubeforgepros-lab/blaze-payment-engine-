"""Mock-only Movement layer tests. No network, no real Mercury call,
no recipients/invoices/webhooks created anywhere, no real money."""
import hashlib, hmac, json, os, sys, time
import pytest
from fastapi.testclient import TestClient
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import db, injector, mercury, mercury_services, mercury_worker, movements, server
from test_mercury import KEY, SRC
from test_injector import Feed, confirm, dep, entries, prod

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

class Calls:
    """Recording mercury._request mock; handler decides the reply."""
    def __init__(self): self.calls, self.handler = [], None
    def __call__(self, method, path, body=None):
        self.calls.append((method, path, body))
        return self.handler(method, path, body)

@pytest.fixture
def feed(monkeypatch):
    f = Feed(); f.request = Calls()
    monkeypatch.setattr(mercury, "get_accounts", f.fake.accounts)
    monkeypatch.setattr(mercury, "create_transfer", f.fake.transfer)
    monkeypatch.setattr(mercury, "get_transaction", f.fake.transaction)
    monkeypatch.setattr(mercury, "list_transactions", f.transactions)
    monkeypatch.setattr(mercury, "_request", f.request)
    return f

def funded(client, feed, monkeypatch, dollars=1.00):
    prod(monkeypatch); confirm(client)
    feed.txns = [dep("deposit-mov-0001", dollars)]; feed.fake.balance = dollars
    assert injector.run_once()["injected_net_cents"] == round(dollars*100)

def order(client, key="movement-test-1", rail="ach", cents=100, **kw):
    body = {"idempotency_key": key, "rail": rail, "amount_cents": cents,
            "recipient_id": "recipient-123", **kw}
    if kw.pop("no_recipient", False): body.pop("recipient_id")
    return client.post("/v1/mercury/movements", headers=KEY, json=body)

def approve(client, key="movement-test-1"):
    r = client.post(f"/v1/mercury/movements/{key}/approve", headers=KEY,
                    json={"confirm": True})
    assert r.status_code == 200, r.text; return r.json()

def enable(monkeypatch, *gates):
    for g in ("MOVEMENTS_EXTERNAL_ENABLED",) + gates:
        monkeypatch.setenv(g, "true")

def test_capabilities_restriction_and_gates_off_zero_calls(client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    cap = client.get("/v1/mercury/movements/capabilities", headers=KEY).json()
    assert "money transmission" in cap["restriction"] and "api@mercury.com" in cap["restriction"]
    rails = {r["rail"]: r for r in cap["rails"]}
    assert rails["ach"]["current_token_has_it"] == "yes"
    assert rails["ach_approval"]["current_token_has_it"] == "no"
    assert rails["internal_transfer_approval"]["current_token_has_it"] == "unknown"
    assert not any(cap["gates"].values()) and cap["max_cents"] == 100
    assert {"internal_transfer", "international_wire_approval", "check",
            "real_time_payment", "recipients", "invoices", "webhooks"} <= set(rails)
    assert order(client).status_code == 200  # local order while disabled
    assert injector.pool_balance()["reserved_cents"] == 0  # no hold yet
    assert client.post("/v1/mercury/movements/movement-test-1/execute",
                       headers=KEY).status_code == 409  # local approval first
    approve(client)
    assert injector.pool_balance()["reserved_cents"] == 100
    assert client.post("/v1/mercury/movements/movement-test-1/execute",
                       headers=KEY).status_code == 403
    out = client.post("/v1/mercury/movements/run-once", headers=KEY).json()
    assert out["processed"] is None and feed.request.calls == []  # zero calls
    assert client.get("/v1/mercury/movements/capabilities").status_code == 401

def test_validation_purpose_caps_idempotency_collisions(client, feed, monkeypatch):
    funded(client, feed, monkeypatch, 1000.00)
    assert order(client, rail="international_wire").status_code == 409  # approval only
    assert order(client, rail="domestic_wire").status_code == 409  # purpose required
    assert order(client, rail="domestic_wire", purpose_category="vendor").status_code == 409
    assert order(client, rail="domestic_wire", purpose_category="travel",
                 purpose_additional_info="x").status_code == 409  # not accepted
    assert order(client, rail="ach", no_recipient=True).status_code == 409
    monkeypatch.setenv("MOVEMENT_MAX_CENTS", "2000000000")
    monkeypatch.setenv("MOVEMENT_DAILY_MAX_CENTS", "2000000000")
    assert order(client, rail="real_time_payment",
                 cents=movements.RTP_MAX_CENTS+1).status_code == 422
    monkeypatch.setenv("MOVEMENT_MAX_CENTS", "100")
    monkeypatch.setenv("MOVEMENT_DAILY_MAX_CENTS", "150")
    assert order(client, cents=101).status_code == 422  # per-movement $1-ish cap
    assert order(client).status_code == 200
    again = order(client); assert again.json()["created"] is False  # replay
    assert order(client, cents=50).status_code == 409  # different hash
    assert order(client, key="movement-test-2", cents=51).status_code == 422  # daily
    # Key collisions both ways are clean conflicts, never PK crashes.
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    with pytest.raises(db.IdempotencyConflict):
        mercury.create_job("movement-test-1", 100)
    mercury.create_job("transfer-key-1", 100)
    assert order(client, key="transfer-key-1", cents=10).status_code == 409

@pytest.mark.parametrize("rail,gate,method,kw", [
    ("ach", "MOVEMENT_ACH_ENABLED", "ach", {}),
    ("check", "MOVEMENT_CHECK_ENABLED", "check", {}),
    ("domestic_wire", "MOVEMENT_DOMESTIC_WIRE_ENABLED", "domesticWire",
     {"purpose_category": "vendor", "purpose_additional_info": "invoice 7"}),
    ("real_time_payment", "MOVEMENT_REAL_TIME_PAYMENT_ENABLED",
     "realTimePayment", {})])
def test_direct_rail_bodies(client, feed, monkeypatch, rail, gate, method, kw):
    funded(client, feed, monkeypatch)
    if rail == "real_time_payment":
        base = feed.fake.accounts
        monkeypatch.setattr(mercury, "get_accounts", lambda: [
            {**a, "canSendRealTimePayments": True} for a in base()])
    assert order(client, rail=rail, note="own bill", **kw).status_code == 200
    approve(client); enable(monkeypatch, gate)
    feed.request.handler = lambda m, p, b: {"id": "txn-mov-0001", "status": "pending",
                                            "amount": -1.00}
    out = client.post("/v1/mercury/movements/run-once", headers=KEY).json()
    assert out["processed"]["status"] == "SUBMITTED"
    assert out["processed"]["provider_transaction_id"] == "...0001"  # masked
    (m, path, body), = feed.request.calls
    assert (m, path) == ("POST", f"/account/{SRC}/transactions")
    assert body["paymentMethod"] == method and body["amount"] == 1.00
    assert body["recipientId"] == "recipient-123"
    assert body["idempotencyKey"] == "movement-test-1"
    assert "duplicateCheckOverride" not in body  # never exposed/sent
    if kw:
        assert body["purpose"] == {"simple": {"category": "vendor",
                                              "additionalInfo": "invoice 7"}}

def test_rtp_account_check_and_insufficient_injected(client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    assert order(client, rail="real_time_payment").status_code == 200
    approve(client); enable(monkeypatch, "MOVEMENT_REAL_TIME_PAYMENT_ENABLED")
    out = movements.execute_order("movement-test-1")  # no canSendRealTimePayments
    assert out["status"] == "FAILED" and "real-time" in out["failure_reason"]
    assert feed.request.calls == [] and injector.pool_balance()["available_cents"] == 100

def test_international_approval_fee_hold_and_caps(client, feed, monkeypatch):
    funded(client, feed, monkeypatch, 100.00)
    kw = {"rail": "international_wire_approval", "purpose_category": "travel"}
    assert order(client, **kw).status_code == 422  # $1 cap covers $15 fee too
    monkeypatch.setenv("MOVEMENT_MAX_CENTS", "10000")
    monkeypatch.setenv("MOVEMENT_DAILY_MAX_CENTS", "10000")
    r = order(client, **kw).json()
    assert (r["fee_cents"], r["total_cents"], r["charge_type"]) == (1500, 1600, "ours")
    approve(client)
    assert injector.pool_balance()["reserved_cents"] == 1600  # amount+fee held
    enable(monkeypatch, "MOVEMENT_INTERNATIONAL_WIRE_ENABLED")  # no approval gate
    with pytest.raises(movements.MovementDisabled):
        movements.execute_order("movement-test-1")
    monkeypatch.setenv("MOVEMENT_APPROVAL_ENABLED", "true")
    feed.request.handler = lambda m, p, b: {"requestId": "req-intl-0001",
                                            "status": "pendingApproval"}
    assert movements.execute_order("movement-test-1")["status"] == "PENDING_APPROVAL"
    (m, path, body), = feed.request.calls
    assert path.endswith("/request-send-money")
    assert body["paymentMethod"] == "internationalWire" and body["chargeType"] == "ours"

def test_approval_poll_awaiting_requestid_match_late_own_leg(client, feed, monkeypatch):
    funded(client, feed, monkeypatch, 10.00)
    assert order(client, rail="ach_approval").status_code == 200
    approve(client); enable(monkeypatch, "MOVEMENT_ACH_ENABLED", "MOVEMENT_APPROVAL_ENABLED")
    replies = iter([{"requestId": "req-ach-0001", "status": "pendingApproval"},
                    {"requestId": "req-ach-0001", "status": "approved"}])
    feed.request.handler = lambda m, p, b: next(replies)
    assert movements.execute_order("movement-test-1")["status"] == "PENDING_APPROVAL"
    out = movements.sync_order("movement-test-1")
    assert out["status"] == "AWAITING_TRANSACTION" and "human" in out["manual_review"]
    assert injector.pool_balance()["spent_cents"] == 100  # approved counts spent
    # Injector sees the debit before its ID is known, then sync matches by
    # requestId and the next cycle corrects the own leg exactly once.
    feed.txns.append(dep("txn-ach-0002", -1.00, requestId="req-ach-0001"))
    feed.fake.balance = 9.00
    assert injector.run_once()["injected_net_cents"] == 900
    assert movements.sync_order("movement-test-1")["status"] == "SETTLED"
    out = injector.run_once()
    assert out["outcomes"]["own_leg_corrected"] == 1
    assert (out["injected_net_cents"], out["spent_cents"], out["drift"]) == (1000, 100, False)

def test_internal_approval_rejected_releases(client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    assert order(client, rail="internal_transfer_approval",
                 no_recipient=True).status_code == 200
    approve(client)
    monkeypatch.setenv("MOVEMENT_INTERNAL_TRANSFER_APPROVAL_ENABLED", "true")
    monkeypatch.setenv("MOVEMENT_APPROVAL_ENABLED", "true")  # no external master needed
    replies = iter([{"requestId": "req-int-0001", "status": "pendingApproval"},
                    {"requestId": "req-int-0001", "status": "rejected"}])
    feed.request.handler = lambda m, p, b: next(replies)
    assert movements.execute_order("movement-test-1")["status"] == "PENDING_APPROVAL"
    assert feed.request.calls[0][1] == "/request-transfer"
    assert feed.request.calls[0][2]["sourceAccountId"] == SRC
    assert movements.sync_order("movement-test-1")["status"] == "REJECTED"
    assert feed.request.calls[1][1] == "/request-transfer/req-int-0001"
    assert injector.pool_balance()["available_cents"] == 100
    assert all(e[0] <= 0 or e[1] == "MERCURY_INJECTION" for e in entries())

def test_double_spend_movement_blocks_transfer(client, feed, monkeypatch):
    funded(client, feed, monkeypatch)  # exactly $1 injected
    assert order(client).status_code == 200; approve(client)
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    mercury.create_job("transfer-key-1", 100)
    out = mercury_worker.run_once()
    # Pool fully held by the movement: transient, so the transfer
    # stays QUEUED with its hold active and nothing is written.
    assert out["processed"]["status"] == "QUEUED" and feed.fake.calls == []
    assert out["blocked_reasons"] == ["insufficient_injector_pool"]

def test_double_spend_transfer_blocks_movement(client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    mercury.create_job("transfer-key-1", 100)  # queued hold reserves the $1
    assert order(client).status_code == 200; approve(client)
    enable(monkeypatch, "MOVEMENT_ACH_ENABLED")
    out = movements.execute_order("movement-test-1")
    assert out["status"] == "FAILED" and "injected" in out["failure_reason"]
    assert feed.request.calls == []  # no write attempted

def _sent_ach(client, feed, monkeypatch, status="pending"):
    funded(client, feed, monkeypatch, 10.00)
    assert order(client).status_code == 200; approve(client)
    enable(monkeypatch, "MOVEMENT_ACH_ENABLED")
    feed.request.handler = lambda m, p, b: {"id": "txn-ach-0001",
                                            "status": status, "amount": -1.00}
    return movements.execute_order("movement-test-1")

def test_own_leg_not_double_counted_sync_sent_then_reversed(client, feed, monkeypatch):
    assert _sent_ach(client, feed, monkeypatch)["status"] == "SUBMITTED"
    feed.txns.append(dep("txn-ach-0001", -1.00)); feed.fake.balance = 9.00
    out = injector.run_once()  # own ACH: not also an external outflow
    assert (out["injected_net_cents"], out["spent_cents"], out["drift"]) == (1000, 100, False)
    feed.fake.legs["txn-ach-0001"] = {"id": "txn-ach-0001", "amount": -1.00, "status": "sent"}
    assert movements.sync_order("movement-test-1")["status"] == "SETTLED"
    feed.fake.legs["txn-ach-0001"]["status"] = "reversed"  # same txn flips
    assert movements.sync_order("movement-test-1")["status"] == "REVERSED"
    feed.fake.balance = 10.00
    pool = injector.pool_balance()
    assert (pool["held_cents"], pool["spent_cents"]) == (1000, 0)  # released once
    assert injector.reconciliation(1000)["drift"] is False

def test_separate_refund_is_deposit_not_double_credit(client, feed, monkeypatch):
    assert _sent_ach(client, feed, monkeypatch, "sent")["status"] == "SETTLED"
    feed.txns += [dep("txn-ach-0001", -1.00), dep("refund-sep-0002", 1.00)]
    feed.fake.balance = 10.00
    out = injector.run_once()  # original spent + separate credit = net correct
    assert (out["injected_net_cents"], out["spent_cents"], out["drift"]) == (1100, 100, False)

def test_unknown_never_retried_and_rejected_releases(client, feed, monkeypatch):
    funded(client, feed, monkeypatch, 10.00)
    monkeypatch.setenv("MOVEMENT_DAILY_MAX_CENTS", "1000")
    assert order(client).status_code == 200; approve(client)
    enable(monkeypatch, "MOVEMENT_ACH_ENABLED")
    def unknown(m, p, b): raise mercury.MercuryUnknown("Mercury HTTP 409")
    feed.request.handler = unknown
    assert movements.execute_order("movement-test-1")["status"] == "UNKNOWN"
    assert injector.pool_balance()["spent_cents"] == 100  # spent until proven
    with pytest.raises(movements.MovementError):
        movements.execute_order("movement-test-1")
    assert len(feed.request.calls) == 1  # one write attempt, ever
    assert order(client, key="movement-test-2").status_code == 200
    approve(client, "movement-test-2")
    def rejected(m, p, b): raise mercury.MercuryRejected("Mercury HTTP 422")
    feed.request.handler = rejected
    assert movements.execute_order("movement-test-2")["status"] == "FAILED"
    assert injector.pool_balance()["reserved_cents"] == 0
    assert [e for e in entries() if e[0] > 0 and e[1] != "MERCURY_INJECTION"] == []

def test_sync_failed_and_cancel(client, feed, monkeypatch):
    assert _sent_ach(client, feed, monkeypatch)["status"] == "SUBMITTED"
    feed.fake.legs["txn-ach-0001"] = {"id": "txn-ach-0001", "amount": -1.00,
                                      "status": "failed", "reasonForFailure": "closed"}
    assert movements.sync_order("movement-test-1")["status"] == "FAILED"
    assert injector.pool_balance()["available_cents"] == 1000
    monkeypatch.setenv("MOVEMENT_DAILY_MAX_CENTS", "1000")
    assert order(client, key="movement-test-2").status_code == 200
    approve(client, "movement-test-2")
    r = client.post("/v1/mercury/movements/movement-test-2/cancel", headers=KEY)
    assert r.json()["status"] == "CANCELLED"
    assert injector.pool_balance()["reserved_cents"] == 0

def test_internal_delegation_no_double_hold(client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    body = {"idempotency_key": "movement-test-1", "rail": "internal_transfer",
            "amount_cents": 100}
    assert client.post("/v1/mercury/movements", headers=KEY, json=body).status_code == 403
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    r = client.post("/v1/mercury/movements", headers=KEY, json=body).json()
    assert r["delegated"] is True and r["status"] == "QUEUED"
    assert movements.get_order("movement-test-1") is None  # no movement row
    assert len(mercury.list_holds()) == 1  # exactly one hold
    assert injector.pool_balance()["reserved_cents"] == 100

def test_recipients_gate_and_pii_masking(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    body = {"name": "Vendor", "emails": ["v@example.com"],
            "electronicRoutingInfo": {"accountNumber": "123456789012",
                "routingNumber": "021000021",
                "electronicAccountType": "businessChecking",
                "address": {"address1": "1 Secret St", "city": "X",
                            "region": "CA", "postalCode": "90001",
                            "country": "US"}}}
    assert client.post("/v1/mercury/recipients", headers=KEY, json=body).status_code == 403
    assert feed.request.calls == []
    monkeypatch.setenv("RECIPIENTS_ENABLED", "true")
    feed.request.handler = lambda m, p, b: {"id": "recipient-123", **b}
    r = client.post("/v1/mercury/recipients", headers=KEY, json=body)
    assert r.status_code == 200 and r.json()["id"] == "recipient-123"
    assert r.json()["routing"]["electronicRoutingInfo"]["account_last4"] == "...9012"
    for pii in ("123456789012", "021000021", "Secret", "v@example.com", "Vendor"):
        assert pii not in r.text
    conn = db.get_conn()
    assert conn.cursor().execute("SELECT COUNT(*) FROM movement_orders").fetchone()[0] == 0
    conn.close()  # nothing stored at all

def test_invoice_dontsend_no_credit(client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    body = {"dueDate": "2027-01-01", "invoiceDate": "2026-12-11",
            "customerId": "cust-1", "ccEmails": [], "creditCardEnabled": False,
            "achDebitEnabled": True, "useRealAccountNumber": False,
            "invoiceNumber": "INV-1",
            "lineItems": [{"name": "Work", "unitPrice": 50.0, "quantity": 1}]}
    assert client.post("/v1/mercury/invoices", headers=KEY, json=body).status_code == 403
    monkeypatch.setenv("INVOICES_ENABLED", "true")
    feed.request.handler = lambda m, p, b: {"id": "inv-1", "status": "Unpaid",
                                            "invoiceNumber": "INV-1"}
    before = entries()
    r = client.post("/v1/mercury/invoices", headers=KEY, json=body)
    assert r.status_code == 200 and "none" in r.json()["ledger_credit"]
    sent = feed.request.calls[0][2]
    assert sent["sendEmailOption"] == "DontSend"  # omitted would send now
    assert sent["destinationAccountId"] == SRC and entries() == before
    assert injector.injected_net_cents() == 100  # invoice is not money

def test_webhook_disabled_signature_stale_dedupe(client, feed, monkeypatch):
    prod(monkeypatch)
    raw = json.dumps({"id": "evt-1", "type": "transaction.updated",
                      "resourceId": "txn-secret-9999"}).encode()
    assert client.post("/v1/mercury/webhooks/receiver", content=raw).status_code == 404
    monkeypatch.setenv("WEBHOOKS_ENABLED", "true")
    monkeypatch.setenv("MERCURY_WEBHOOK_SECRET", "test-webhook-secret")
    def signed(ts):
        sig = hmac.new(b"test-webhook-secret", f"{ts}.".encode()+raw,
                       hashlib.sha256).hexdigest()
        return {"Mercury-Signature": f"t={ts},v1={sig}"}
    now = int(time.time())
    bad = client.post("/v1/mercury/webhooks/receiver", content=raw,
                      headers={"Mercury-Signature": f"t={now},v1={'0'*64}"})
    assert bad.status_code == 401
    assert client.post("/v1/mercury/webhooks/receiver", content=raw,
                       headers=signed(now-301)).status_code == 401  # stale
    r = client.post("/v1/mercury/webhooks/receiver", content=raw, headers=signed(now))
    assert r.status_code == 200 and r.json()["duplicate"] is False
    r = client.post("/v1/mercury/webhooks/receiver", content=raw, headers=signed(now))
    assert r.json()["duplicate"] is True  # at-least-once deduped
    conn = db.get_conn(); cur = conn.cursor()
    rows = cur.execute("SELECT event_id, event_type, resource_id_masked "
                       "FROM mercury_webhook_events").fetchall(); conn.close()
    assert rows == [("evt-1", "transaction.updated", "...9999")]
    assert entries() == [] and feed.request.calls == []  # no credit, no call


INVITE = {"id": "invite-123", "recipientId": "recipient-123",
          "status": "created", "contactEmail": "ap@vendor.example",
          "onboardingUrl": "https://app.mercury.com/invite/SECRET-LINK",
          "paymentMethods": ["ach", "internationalWire"],
          "requireTaxDocument": True, "expiresAt": "2027-01-01T00:00:00Z"}

def test_recipient_invites_gated_masked_mock_only(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    body = {"name": "Vendor", "contactEmail": "ap@vendor.example",
            "paymentMethods": ["ach", "internationalWire", "ach"],
            "requireTaxDocument": True, "sendEmail": True,
            "notes": "Add your payout details.", "bogus": "dropped"}
    # Gate off: every invite route refuses, zero Mercury calls.
    assert client.post("/v1/mercury/recipients/invites", headers=KEY,
                       json=body).status_code == 403
    assert client.get("/v1/mercury/recipients/invites", headers=KEY).status_code == 403
    assert client.get("/v1/mercury/recipients/invites/invite-123",
                      headers=KEY).status_code == 403
    assert client.delete("/v1/mercury/recipients/invites/invite-123",
                         headers=KEY).status_code == 403
    assert feed.request.calls == []
    monkeypatch.setenv("RECIPIENTS_ENABLED", "true")
    assert client.post("/v1/mercury/recipients/invites",
                       json=body).status_code == 401  # operator only
    def handler(method, path, sent):
        if method == "GET" and path.startswith("/recipients/invites?"):
            return {"invites": [INVITE], "page": {"nextPage": "invite-123"}}
        return {} if method == "DELETE" else dict(INVITE)
    feed.request.handler = handler
    r = client.post("/v1/mercury/recipients/invites", headers=KEY, json=body)
    assert r.status_code == 200, r.text
    method, path, sent = feed.request.calls[-1]
    assert (method, path) == ("POST", "/recipients/invites")
    assert sent == {"name": "Vendor", "contactEmail": "ap@vendor.example",
                    "paymentMethods": ["ach", "internationalWire"],
                    "requireTaxDocument": True, "sendEmail": True,
                    "notes": "Add your payout details."}  # deduped, extras dropped
    assert r.json()["id"] == "invite-123" and r.json()["status"] == "created"
    for secret in ("SECRET-LINK", "ap@vendor.example", "onboardingUrl"):
        assert secret not in r.text  # link and email never returned
    r = client.get("/v1/mercury/recipients/invites?status=created&limit=10",
                   headers=KEY)
    assert r.status_code == 200 and r.json()["invites"][0]["id"] == "invite-123"
    assert r.json()["page"] == {"nextPage": "invite-123"}
    assert "SECRET-LINK" not in r.text and "ap@vendor.example" not in r.text
    assert feed.request.calls[-1][1] == "/recipients/invites?status=created&limit=10"
    r = client.get("/v1/mercury/recipients/invites/invite-123", headers=KEY)
    assert r.json()["recipientId"] == "recipient-123"
    assert feed.request.calls[-1][:2] == ("GET", "/recipients/invites/invite-123")
    r = client.delete("/v1/mercury/recipients/invites/invite-123", headers=KEY)
    assert r.json() == {"id": "invite-123", "deleted": True}
    assert feed.request.calls[-1][:2] == ("DELETE", "/recipients/invites/invite-123")
    assert entries() == []  # an invite moves no money, credits nothing

def test_recipient_invite_validation_no_call(client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    monkeypatch.setenv("RECIPIENTS_ENABLED", "true")
    feed.request.handler = lambda m, p, b: dict(INVITE)
    good = {"name": "V", "contactEmail": "a@b.example",
            "paymentMethods": ["ach"], "requireTaxDocument": False,
            "sendEmail": True}
    bad = [{k: v for k, v in good.items() if k != "contactEmail"},
           {**good, "contactEmail": "not-an-email"},
           {**good, "paymentMethods": []},
           {**good, "paymentMethods": ["crypto"]},
           {**good, "sendEmail": "yes"},
           {k: v for k, v in good.items() if k != "requireTaxDocument"},
           {k: v for k, v in good.items() if k != "name"}]  # no recipientId
    for body in bad:
        assert client.post("/v1/mercury/recipients/invites", headers=KEY,
                           json=body).status_code == 409, body
    assert client.get("/v1/mercury/recipients/invites?status=nope",
                      headers=KEY).status_code == 409
    assert client.get("/v1/mercury/recipients/invites?limit=1001",
                      headers=KEY).status_code == 409
    assert client.get("/v1/mercury/recipients/invites"
                      "?start_after=a&end_before=b",
                      headers=KEY).status_code == 409
    assert feed.request.calls == []  # refused locally, Mercury untouched
    # Existing recipient: name optional when recipientId is present.
    body = {k: v for k, v in good.items() if k != "name"}
    r = client.post("/v1/mercury/recipients/invites", headers=KEY,
                    json={**body, "recipientId": "recipient-123"})
    assert r.status_code == 200
    assert feed.request.calls[-1][2]["recipientId"] == "recipient-123"
