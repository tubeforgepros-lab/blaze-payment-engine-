"""Mercury RTP payer module: mocks, socket guard, isolated DB only."""
import os
import sys
import urllib.request

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import db, mercury, mercury_rtp, movements, server  # noqa: E402
import payer_injector as payer  # noqa: E402
from test_injector import Feed  # noqa: E402
from test_mercury import SRC  # noqa: E402
from test_payer_injector import EXPIRY, cycle, funded, sql  # noqa: E402

RECIPIENT = "fake-rtp-recipient"


@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    monkeypatch.setattr(urllib.request, "urlopen",
                        lambda *a, **k: (_ for _ in ()).throw(
                            AssertionError("real network call attempted")))
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path / "b.db"))
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_API_KEY", "test-operator-key")
    for name in list(os.environ):
        if name.startswith(("MERCURY_", "PLAID_", "INJECTOR_", "PAYER_",
                            "ACH_", "WORKER_", "MOVEMENT", "WISE_",
                            "RECIPIENTS_")):
            monkeypatch.delenv(name, raising=False)
    server.reset_rate_limits()
    db.init_db()
    return tmp_path


@pytest.fixture
def client():
    return TestClient(server.app)


class Calls:
    def __init__(self):
        self.calls, self.handler = [], None
        self.rtp_routing = True

    def __call__(self, method, path, body=None):
        self.calls.append((method, path, body))
        if method == "GET" and path.startswith("/recipient/"):
            out = {"id": RECIPIENT, "electronicRoutingInfo": {
                "accountNumber": "0001", "routingNumber": "0002"}}
            if self.rtp_routing:
                out["realTimePaymentRoutingInfo"] = {
                    "accountNumber": "0001", "routingNumber": "0002"}
            return out
        return self.handler(method, path, body)


@pytest.fixture
def feed(monkeypatch):
    f = Feed()
    f.request = Calls()
    base = f.fake.accounts
    monkeypatch.setattr(mercury, "get_accounts", lambda: [
        {**a, "canSendRealTimePayments": True} for a in base()])
    monkeypatch.setattr(mercury, "create_transfer", f.fake.transfer)
    monkeypatch.setattr(mercury, "get_transaction", f.fake.transaction)
    monkeypatch.setattr(mercury, "list_transactions", f.transactions)
    monkeypatch.setattr(mercury, "_request", f.request)
    return f


def enable(monkeypatch, approval=False, fallback=False):
    for name in mercury_rtp.GATES:
        monkeypatch.setenv(name, "true")
    monkeypatch.setenv("MERCURY_RTP_RECIPIENT_ID", RECIPIENT)
    if approval:
        monkeypatch.setenv("MOVEMENT_APPROVAL_ENABLED", "true")
    if fallback:
        monkeypatch.setenv("MOVEMENT_ACH_ENABLED", "true")


def auth_payout(mode="direct", fallback=False):
    payer.record_authorization(
        "fake-rtp-auth", rail=payer.RTP,
        source_account_ref=mercury.account_ref(SRC),
        rtp_recipient_ref=RECIPIENT, rtp_mode=mode,
        rtp_ach_fallback=fallback,
        token_secret_ref="MERCURY_PRODUCTION_TOKEN",
        max_cents_authorized=100, expires_at=EXPIRY,
        consent_confirmed=True)
    return payer.create_payout("fake-rtp-payout", "fake-rtp-auth",
                               amount_cents=100, confirm=True)


def writes(feed):
    return [c for c in feed.request.calls if c[0] == "POST"]


def test_default_off_clientless_caps_unchanged():
    assert mercury_rtp.client_if_enabled() is None
    s = payer.status()
    assert s["rtp_enabled"] is s["rtp_approved"] is False
    assert s["max_cents"] == s["daily_max_cents"] == 100
    assert mercury_rtp.status()["duplicate_check_override_sent"] is False


def test_direct_rtp_one_write_hold_replay_no_second_write(
        client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    auth_payout()
    enable(monkeypatch)
    feed.request.handler = lambda m, p, b: {
        "id": "fake-rtp-txn", "status": "pending", "amount": -1.00}
    adapter = mercury_rtp.client_if_enabled()
    out = cycle(rtp_client=adapter)
    assert out["status"] == "ok" and out["provider_writes"] == 1
    assert payer.get_payout("fake-rtp-payout")["status"] == "SUBMITTED"
    (method, path, body), = writes(feed)
    assert body["paymentMethod"] == "realTimePayment"
    assert body["recipientId"] == RECIPIENT and body["amount"] == 1.00
    assert "duplicateCheckOverride" not in body
    assert sql("SELECT status, amount_cents FROM mercury_holds") == [
        ("SPENT", 100)]
    cycle(rtp_client=adapter)  # poll read only; never a second write
    assert len(writes(feed)) == 1


def test_approval_mode_pending_approval_active_hold(
        client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    auth_payout(mode="approval")
    enable(monkeypatch, approval=True)
    feed.request.handler = lambda m, p, b: {
        "requestId": "fake-request", "status": "pendingApproval"}
    out = cycle(rtp_client=mercury_rtp.client_if_enabled())
    assert out["status"] == "ok"
    assert writes(feed)[0][1].endswith("/request-send-money")
    assert payer.get_payout("fake-rtp-payout")["status"] == "SUBMITTED"
    assert sql("SELECT status FROM mercury_holds") == [("ACTIVE",)]


def test_unknown_never_ach_fallback_or_resend(client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    auth_payout(fallback=True)
    enable(monkeypatch, fallback=True)

    def boom(m, p, b):
        raise RuntimeError("ambiguous fake network")
    feed.request.handler = boom
    adapter = mercury_rtp.client_if_enabled()
    out = cycle(rtp_client=adapter)
    assert out["status"] == "blocked" and out["unknown"] == 1
    assert len(writes(feed)) == 1
    cycle(rtp_client=adapter)
    assert len(writes(feed)) == 1
    assert sql("SELECT COUNT(*) FROM movement_orders") == [(1,)]


def test_pre_write_ineligible_explicit_ach_fallback(
        client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    auth_payout(fallback=True)
    enable(monkeypatch, fallback=True)
    feed.request.rtp_routing = False
    feed.request.handler = lambda m, p, b: {
        "id": "fake-ach-txn", "status": "pending", "amount": -1.00}
    out = cycle(rtp_client=mercury_rtp.client_if_enabled())
    assert out["status"] == "ok"
    assert writes(feed)[0][2]["paymentMethod"] == "ach"


def test_definite_failed_fallback_and_reconciliation_leg(
        client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    auth_payout(fallback=True)
    enable(monkeypatch, fallback=True)

    def handler(m, p, b):
        if b["paymentMethod"] == "realTimePayment":
            raise mercury.MercuryRejected("definite fake rejection")
        return {"id": "fake-ach-txn", "status": "pending", "amount": -1.00}
    feed.request.handler = handler
    out = cycle(rtp_client=mercury_rtp.client_if_enabled())
    assert out["status"] == "ok" and out["provider_writes"] == 2
    assert [c[2]["paymentMethod"] for c in writes(feed)] == [
        "realTimePayment", "ach"]
    assert sql("SELECT rail, status FROM movement_orders ORDER BY created_at") == [
        ("real_time_payment", "FAILED"), ("ach", "SUBMITTED")]
    assert payer.get_payout("fake-rtp-payout")["status"] == "SUBMITTED"
