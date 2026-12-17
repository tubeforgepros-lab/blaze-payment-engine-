"""Plaid Transfer sandbox client: mock transport only, zero network.

The mock honours Plaid's documented idempotency (same authorization
key -> same authorization; same authorization_id -> same transfer) so
replay tests prove our keys, not Plaid. Real Sandbox proof still needs
Meg's sandbox credentials entered securely on the host.
"""
import json
import os
import urllib.request

import pytest

import db
import plaid_auth_funding as paf
import plaid_transfer_sandbox as pts
import worker_aggregator as wa
from payer_injector import PayerProviderRejected

ACCOUNT = "sandbox-account-1"
SENTINELS = ("FAKE-ROUTING", "FAKE-ACCOUNT-NUMBER", "fake-sandbox-secret")


@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    def no_socket(*a, **kw):
        raise AssertionError("real network call attempted")
    monkeypatch.setattr(urllib.request, "urlopen", no_socket)
    for name in list(os.environ):
        if name.startswith(("PLAID_", "ACH_", "MERCURY_", "WORKER_",
                            "PAYER_")):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path / "b.db"))
    monkeypatch.setenv("MERCURY_ENV", "production")
    monkeypatch.setenv("MERCURY_PRODUCTION_ENABLED", "true")
    monkeypatch.setenv(pts.GATE, "true")
    monkeypatch.setenv("PLAID_TRANSFER_SANDBOX_CLIENT_ID", "fake-client")
    monkeypatch.setenv("PLAID_TRANSFER_SANDBOX_SECRET", SENTINELS[2])
    monkeypatch.setenv("PLAID_TRANSFER_SANDBOX_ACCOUNT_ID", ACCOUNT)
    monkeypatch.setenv("PLAID_TRANSFER_SANDBOX_LEGAL_NAME", "Sandbox Tester")
    monkeypatch.setenv("PLAID_TRANSFER_SANDBOX_DEBIT_ACH_CLASS", "web")
    monkeypatch.setenv("PLAID_TRANSFER_SANDBOX_CREDIT_ACH_CLASS", "ppd")
    monkeypatch.setenv("PLAID_TRANSFER_SANDBOX_ACCESS_TOKEN",
                       "access-sandbox-fake-token")
    return tmp_path


class MockPlaidTransport:
    def __init__(self, decision="approved"):
        self.decision, self.status = decision, "pending"
        self.calls, self.authorizations, self.transfers = [], {}, {}
        self.fail = {}          # path -> exception or (status, body)
        self.return_code = None

    def __call__(self, method, url, headers, payload, timeout):
        assert url.startswith("https://sandbox.plaid.com/")
        path = url.removeprefix("https://sandbox.plaid.com")
        self.calls.append((path, payload))
        if path in self.fail:
            failure = self.fail.pop(path)
            if isinstance(failure, Exception):
                raise failure
            return failure
        if path == "/auth/get":
            return 200, {"accounts": [{
                "account_id": ACCOUNT,
                "verification_status": "automatically_verified"}],
                "numbers": {"ach": [{"routing": SENTINELS[0],
                                     "account": SENTINELS[1]}]}}
        if path == "/accounts/balance/get":
            return 200, {"accounts": [{"account_id": ACCOUNT, "balances": {
                "available": 25.00, "iso_currency_code": "USD"}}]}
        if path == "/transfer/authorization/create":
            key = payload["idempotency_key"]
            self.authorizations.setdefault(key, {
                "id": f"auth-{len(self.authorizations) + 1}",
                "decision": self.decision, "request": payload})
            auth = self.authorizations[key]
            return 200, {"authorization": {"id": auth["id"],
                                           "decision": auth["decision"]}}
        if path == "/transfer/create":
            auth_id = payload["authorization_id"]
            if auth_id not in self.transfers:
                request = next(a["request"] for a in
                               self.authorizations.values()
                               if a["id"] == auth_id)
                self.transfers[auth_id] = {
                    "id": f"transfer-{len(self.transfers) + 1}",
                    "type": request["type"], "network": "ach",
                    "amount": payload["amount"]}
            return 200, {"transfer": self._transfer(
                self.transfers[auth_id])}
        if path == "/transfer/get":
            transfer = next(t for t in self.transfers.values()
                            if t["id"] == payload["transfer_id"])
            return 200, {"transfer": self._transfer(transfer)}
        if path == "/transfer/event/sync":
            return 200, {"has_more": False, "transfer_events": [
                {"event_id": i + 1, "event_type": self.status,
                 "transfer_id": t["id"], "transfer_type": t["type"],
                 "transfer_amount": t["amount"],
                 "failure_reason": ({"ach_return_code": self.return_code}
                                    if self.return_code else None)}
                for i, t in enumerate(self.transfers.values())
                if i + 1 > payload["after_id"]]}
        raise AssertionError(path)

    def _transfer(self, transfer):
        return {**transfer, "status": self.status,
                "failure_reason": ({"ach_return_code": self.return_code}
                                   if self.return_code else None)}


def refs(kind="account", value=ACCOUNT):
    return pts._adapter_refs(kind, value)


def authorize(client, key="event-1", cents=100):
    return client.authorize(
        idempotency_key=key, amount_cents=cents,
        direction=client._DIRECTION, account_ref=refs()[0],
        token_secret_ref="PLAID_TRANSFER_SANDBOX_ACCESS_TOKEN")


def create(client, auth, cents=100):
    return client.create_transfer(
        amount_cents=cents, direction=client._DIRECTION,
        provider_authorization_ref=refs(
            "provider-authorization", auth["authorization_id"])[0],
        account_ref=refs()[0],
        token_secret_ref="PLAID_TRANSFER_SANDBOX_ACCESS_TOKEN")


def test_off_by_default_and_production_hard_refused(monkeypatch):
    monkeypatch.delenv(pts.GATE)
    with pytest.raises(pts.PlaidSandboxError):
        pts.SandboxAchDebitClient(transport=MockPlaidTransport())
    assert pts.status()["enabled"] is False
    assert pts.status()["aggregator_wired"] is False
    monkeypatch.setenv(pts.GATE, "true")
    monkeypatch.setenv("PLAID_ENV", "production")
    with pytest.raises(pts.PlaidSandboxError):
        pts.SandboxAchDebitClient(transport=MockPlaidTransport())
    monkeypatch.setenv("PLAID_ENV", "sandbox")
    monkeypatch.setenv("PLAID_TRANSFER_SANDBOX_ACCESS_TOKEN", "access-production-x")
    client = pts.SandboxAchDebitClient(transport=MockPlaidTransport())
    with pytest.raises(pts.PlaidSandboxError):
        authorize(client)
    # Production aggregator never imports the sandbox proof client.
    assert "plaid_transfer_sandbox" not in open(
        wa.__file__, encoding="utf-8").read()


def test_directions_are_separate_hard_coded_ach_classes(monkeypatch):
    debit_t, credit_t = MockPlaidTransport(), MockPlaidTransport()
    debit = pts.SandboxAchDebitClient(transport=debit_t)
    credit = pts.SandboxAchCreditClient(transport=credit_t)
    authorize(debit)
    authorize(credit)
    d = debit_t.calls[-1][1]
    c = credit_t.calls[-1][1]
    assert (d["type"], d["network"], d["ach_class"]) == ("debit", "ach", "web")
    assert (c["type"], c["network"], c["ach_class"]) == ("credit", "ach", "ppd")
    with pytest.raises(pts.PlaidSandboxError):
        debit.authorize(idempotency_key="x", amount_cents=100,
                        direction="ach_credit", account_ref=refs()[0],
                        token_secret_ref="PLAID_TRANSFER_SANDBOX_ACCESS_TOKEN")
    monkeypatch.setenv("PLAID_TRANSFER_SANDBOX_CREDIT_ACH_CLASS", "web")
    with pytest.raises(pts.PlaidSandboxError):
        pts.SandboxAchCreditClient(transport=MockPlaidTransport())


def test_auth_numbers_discarded_and_balance_normalized():
    client = pts.SandboxAchDebitClient(transport=MockPlaidTransport())
    args = {"account_ref": refs()[0],
            "token_secret_ref": "PLAID_TRANSFER_SANDBOX_ACCESS_TOKEN"}
    assert client.auth_get(**args) == {
        "verification_status": "automatically_verified"}
    assert client.balance_get(**args) == {
        "available_cents": 2500, "currency": "USD"}
    assert not any(s in json.dumps(pts.status()) for s in SENTINELS)


def test_idempotency_replay_one_authorization_one_transfer():
    transport = MockPlaidTransport()
    client = pts.SandboxAchCreditClient(transport=transport)
    first, replay = authorize(client), authorize(client)
    assert first == replay and len(transport.authorizations) == 1
    assert create(client, first)["transfer_id"] == \
        create(client, replay)["transfer_id"]
    assert len(transport.transfers) == 1
    key = transport.calls[0][1]["idempotency_key"]
    assert len(key) <= 50


def test_declined_rejected_and_unknown_are_distinct():
    declined = pts.SandboxAchDebitClient(
        transport=MockPlaidTransport(decision="declined"))
    assert authorize(declined)["decision"] == "declined"

    transport = MockPlaidTransport()
    client = pts.SandboxAchCreditClient(transport=transport)
    auth = authorize(client)
    transport.fail["/transfer/create"] = TimeoutError("slow")
    with pytest.raises(pts.PlaidSandboxUnknown):
        create(client, auth)          # adapters block / UNKNOWN this
    transport.fail["/transfer/create"] = (500, {"error_code": "INTERNAL"})
    with pytest.raises(pts.PlaidSandboxUnknown):
        create(client, auth)
    transport.fail["/transfer/create"] = (400, {"error_code": "INVALID_FIELD"})
    with pytest.raises(PayerProviderRejected):
        create(client, auth)


def test_restart_poll_by_event_sync_and_return_code():
    transport = MockPlaidTransport()
    client = pts.SandboxAchCreditClient(transport=transport)
    transfer = create(client, authorize(client))
    transport.status, transport.return_code = "returned", "R01"
    fresh = pts.SandboxAchCreditClient(transport=transport)  # restart
    evidence = fresh.get_transfer(
        transfer_ref=refs("transfer", transfer["transfer_id"])[1])
    assert evidence["status"] == "returned"
    assert evidence["return_code"] == "R01"
    assert evidence["amount_cents"] == 100


def test_funding_adapter_pending_settled_never_seeds_return_blocks(
        monkeypatch):
    for name, value in {
            "PLAID_AUTH_FUNDING_ENABLED": "true",
            "PLAID_TRANSFER_ENABLED": "true",
            "ACH_ORIGINATOR_APPROVED": "true",
            "ACH_ORIGINATOR_KIND": "plaid_transfer",
            "ACH_ORIGINATOR_REF": "sandbox-proof",
            "PLAID_AUTH_FUNDING_ENROLLMENT_REF": "sandbox-enrollment",
            "PLAID_AUTH_FUNDING_ITEM_REF": "sandbox-item",
            "PLAID_AUTH_FUNDING_ACCOUNT_REF": ACCOUNT,
            "PLAID_AUTH_FUNDING_TOKEN_SECRET_REF":
                "PLAID_TRANSFER_SANDBOX_ACCESS_TOKEN"}.items():
        monkeypatch.setenv(name, value)
    paf.record_ach_authorization("sandbox-user-auth",
                                 max_cents_authorized=100,
                                 consent_confirmed=True)
    transport = MockPlaidTransport()
    client = pts.SandboxAchDebitClient(transport=transport)
    request = {"event_id": "sandbox-event-1", "amount_cents": 100,
               "ach_authorization_id": "sandbox-user-auth"}

    out = paf.run_cycle(client=client, originator=client, request=request)
    assert out["status"] == "ok" and out["seeds"] == 0
    assert paf.get_event("sandbox-event-1")["status"] == "PENDING"

    transport.status = "settled"
    out = paf.run_cycle(client=client, originator=client)
    assert out["status"] == "ok" and out["seeds"] == 0
    assert paf.get_event("sandbox-event-1")["status"] == "SETTLED"

    conn = db.get_conn()
    try:
        counts = [conn.cursor().execute(
            f"SELECT COUNT(*) FROM {t}").fetchone()[0]
            for t in ("ledger_entries", "mercury_injections")]
        dump = json.dumps(conn.cursor().execute(
            "SELECT * FROM plaid_auth_funding_events").fetchall(),
            default=str)
    finally:
        conn.close()
    assert counts == [0, 0]            # Injector only, and it never ran
    assert not any(s in dump for s in (*SENTINELS, ACCOUNT,
                                       "access-sandbox-fake-token"))

    transport.status, transport.return_code = "returned", "R01"
    out = paf.run_cycle(client=client, originator=client)
    assert (out["status"], out["reason"]) == ("blocked", "ach_returned")
    event = paf.get_event("sandbox-event-1")
    assert event["status"] == "RETURNED" and event["return_code"] == "R01"
