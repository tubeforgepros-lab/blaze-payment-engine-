"""Wise payout rail + sandbox client: mocks and isolated DB only.

No Wise/Mercury/Plaid network call (a socket guard would catch one),
no real identifier or token. The mock Wise transport honours Wise's
documented customerTransactionId idempotency so replay tests prove
our deterministic UUID, not Wise; real Sandbox proof still needs a
business sandbox profile and Meg's token entered securely on the host.
"""
import json
import os
import sys
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import db, mercury, server, worker_aggregator  # noqa: E402
import payer_injector as payer  # noqa: E402
import wise_payout_sandbox as wps  # noqa: E402
from test_injector import Feed  # noqa: E402
from test_mercury import SRC  # noqa: E402
from test_payer_injector import EXPIRY, cycle, funded, sql  # noqa: E402

PROFILE, RECIPIENT = "918273645", "564738291"
TOKEN_NAME = "WISE_SANDBOX_TOKEN_FOR_TESTS"


@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    def no_socket(*a, **kw):
        raise AssertionError("real network call attempted")
    monkeypatch.setattr(urllib.request, "urlopen", no_socket)
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path / "b.db"))
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_API_KEY", "test-operator-key")
    for n in list(os.environ):
        if n.startswith(("MERCURY_", "PLAID_", "INJECTOR_", "PAYER_",
                         "ACH_", "WORKER_", "MOVEMENT", "WISE_")) or n in (
                "PAYOUTS_ENABLED", "DOCS_ENABLED"):
            monkeypatch.delenv(n, raising=False)
    server.reset_rate_limits()
    db.init_db()
    return tmp_path


@pytest.fixture
def client():
    return TestClient(server.app)


@pytest.fixture
def feed(monkeypatch):
    f = Feed()
    monkeypatch.setattr(mercury, "get_accounts", f.fake.accounts)
    monkeypatch.setattr(mercury, "create_transfer", f.fake.transfer)
    monkeypatch.setattr(mercury, "get_transaction", f.fake.transaction)
    monkeypatch.setattr(mercury, "list_transactions", f.transactions)
    return f


class MockWise:
    """Generic injectable Wise client (may say settled; Wise cannot)."""

    def __init__(self, fee=40, total=None, target=None,
                 create_status="pending", poll_status="pending",
                 behavior=None):
        self.fee, self.total, self.target = fee, total, target
        self.create_status, self.poll_status = create_status, poll_status
        self.behavior, self.evidence = behavior, {}
        self.authorize_calls = self.create_calls = self.poll_calls = 0
        self.write_args = []

    def authorize(self, **kw):
        self.authorize_calls += 1
        self.write_args.append(kw)
        amount = kw["amount_cents"]
        return {"decision": "approved", "authorization_id": "fake-quote",
                "currency": "USD",
                "total_cents": amount if self.total is None else self.total,
                "fee_cents": self.fee,
                "target_cents": (amount - self.fee if self.target is None
                                 else self.target)}

    def create_transfer(self, **kw):
        self.create_calls += 1
        self.write_args.append(kw)
        if self.behavior == "boom":
            raise RuntimeError("fake network ambiguity")
        if self.behavior == "rejected":
            raise payer.PayerProviderRejected("funding REJECTED")
        if self.behavior == "sca":
            raise payer.PayerApprovalRequired(
                "403 x-2fa-approval", transfer_id="fake-wise-transfer")
        return {"transfer_id": "fake-wise-transfer",
                "status": self.create_status,
                "amount_cents": kw["amount_cents"]}

    def get_transfer(self, **kw):
        self.poll_calls += 1
        return {"status": self.poll_status, "amount_cents": 100,
                "transfer_id": "fake-wise-transfer", **self.evidence}


def wise_auth(auth_id="fake-wise-auth", **kw):
    args = dict(rail=payer.WISE, source_account_ref=mercury.account_ref(SRC),
                wise_profile_ref=PROFILE, wise_recipient_ref=RECIPIENT,
                token_secret_ref=TOKEN_NAME, max_cents_authorized=100,
                expires_at=EXPIRY, consent_confirmed=True)
    args.update(kw)
    return payer.record_authorization(auth_id, **args)


def enable_wise(monkeypatch, approved=True):
    monkeypatch.setenv("PAYER_INJECTOR_ENABLED", "true")
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    monkeypatch.setenv("PAYER_WISE_ENABLED", "true")
    if approved:
        monkeypatch.setenv("PAYER_WISE_APPROVED", "true")


def setup(client, feed, monkeypatch, payout="w1", **kw):
    funded(client, feed, monkeypatch)
    wise_auth()
    payer.create_payout(payout, "fake-wise-auth", amount_cents=100,
                        confirm=True)
    enable_wise(monkeypatch, **kw)


# -- payer rail -------------------------------------------------------------

def test_defaults_off_no_touch_and_aggregator_client_less(env, monkeypatch):
    monkeypatch.setenv("BLAZE_DB_PATH", str(env / "never.db"))
    mock = MockWise()
    assert payer.run_cycle(wise_client=mock)["status"] == "skipped"
    assert mock.authorize_calls == mock.create_calls == 0
    assert not (env / "never.db").exists()
    s = payer.status()
    assert s["wise_enabled"] is s["wise_approved"] is False
    assert s["live_client_wired"] is False
    assert s["rails"]["wise_payout"]["live_client_wired"] is False
    assert s["rails"]["wise_payout"][
        "amount_is_total_source_debit_incl_fee"] is True
    assert s["max_cents"] == s["daily_max_cents"] == 100
    assert not (env / "never.db").exists()
    # Production aggregator never imports the sandbox proof client,
    # and passes the payer no Wise client at all.
    text = open(worker_aggregator.__file__, encoding="utf-8").read()
    assert "wise_payout_sandbox" not in text
    assert "wise_client" not in text


def test_authorization_binding_and_client_less_blocks(
        client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    with pytest.raises(payer.PayerInjectorError):   # never a Plaid Link
        wise_auth("x1", method="plaid_link")
    with pytest.raises(payer.PayerInjectorError):   # no ACH fields
        wise_auth("x2", enrollment_ref="fake-enrollment")
    with pytest.raises(payer.PayerInjectorError):   # token NAME only
        wise_auth("x3", token_secret_ref="not a name!")
    auth = wise_auth()
    assert PROFILE not in json.dumps(auth) and RECIPIENT not in json.dumps(auth)
    assert auth["wise_profile_ref"] and auth["wise_recipient_ref"]
    payer.create_payout("w1", "fake-wise-auth", amount_cents=100,
                        confirm=True)
    enable_wise(monkeypatch, approved=False)
    assert cycle(wise_client=MockWise())["reason"] == "wise_not_approved"
    monkeypatch.setenv("PAYER_WISE_APPROVED", "true")
    out = cycle()          # approved in env, but no client exists here
    assert (out["status"], out["reason"]) == ("blocked", "wise_client_missing")
    assert sql("SELECT COUNT(*) FROM mercury_holds") == [(0,)]


def test_inexact_quote_and_fee_eating_cap_refuse_untouched(
        client, feed, monkeypatch):
    setup(client, feed, monkeypatch)
    for mock in (MockWise(total=101),               # total != amount
                 MockWise(fee=150, target=-50),     # fee exceeds the $1
                 MockWise(fee=40, target=59)):      # fee+target != total
        out = cycle(wise_client=mock)
        assert out["reason"] == "wise_quote_mismatch", out
        assert mock.create_calls == 0
        assert payer.get_payout("w1")["status"] == "CREATED"
        assert sql("SELECT COUNT(*) FROM mercury_holds") == [(0,)]


def test_mock_never_immediate_settled_then_polls_settled(
        client, feed, monkeypatch):
    setup(client, feed, monkeypatch)
    mock = MockWise(create_status="settled")
    out = cycle(wise_client=mock)
    assert out["status"] == "ok" and out["new_actions"] == 1
    assert payer.get_payout("w1")["status"] == "SUBMITTED"  # not settled
    assert mock.write_args[0]["idempotency_key"].endswith(":authorize")
    assert mock.write_args[1]["idempotency_key"].endswith(":create")
    assert mock.write_args[1]["direction"] == "wise_payout"
    assert (mock.write_args[1]["fee_cents"],
            mock.write_args[1]["target_cents"]) == (40, 60)
    assert sql("SELECT kind, amount_cents FROM ledger_entries "
               "WHERE kind = 'MERCURY_PAYER_WISE_QUEUED'") == \
        [("MERCURY_PAYER_WISE_QUEUED", -100)]
    dump = json.dumps({t: sql(f"SELECT * FROM {t}") for t in
                       ("payer_authorizations", "payer_payouts")},
                      default=str)
    assert PROFILE not in dump and RECIPIENT not in dump
    assert "fake-wise-transfer" not in dump          # hashed ref only
    cycle(wise_client=mock)                          # pending: no resend
    assert mock.create_calls == 1
    assert payer.get_payout("w1")["status"] == "SUBMITTED"
    mock.poll_status = "settled"     # beneficiary-side proof, via mock
    assert cycle(wise_client=mock)["settled"] == 1
    assert payer.get_payout("w1")["status"] == "SETTLED"
    assert mock.create_calls == 1


def test_definite_rejection_releases(client, feed, monkeypatch):
    setup(client, feed, monkeypatch)
    out = cycle(wise_client=MockWise(behavior="rejected"))
    assert out["outcome"] == "provider_rejected"
    assert payer.get_payout("w1")["status"] == "FAILED"
    assert sql("SELECT status FROM mercury_holds") == [("RELEASED",)]


def test_timeout_unknown_and_sca_block_never_resent(
        client, feed, monkeypatch):
    setup(client, feed, monkeypatch)
    mock = MockWise(behavior="boom")
    out = cycle(wise_client=mock)
    assert out["status"] == "blocked" and out["unknown"] == 1
    assert sql("SELECT status FROM mercury_holds") == [("SPENT",)]
    cycle(wise_client=mock)
    assert mock.create_calls == 1 and mock.poll_calls == 0
    for n in ("PAYER_INJECTOR_ENABLED", "PAYER_WISE_ENABLED",
              "MERCURY_TRANSFERS_ENABLED"):
        monkeypatch.setenv(n, "false")
    payer.resolve_ambiguous("w1", "not_executed", confirm=True)
    assert sql("SELECT status FROM mercury_holds") == [("RELEASED",)]

    payer.create_payout("w2", "fake-wise-auth", amount_cents=100,
                        confirm=True)
    enable_wise(monkeypatch)
    sca = MockWise(behavior="sca")
    out = cycle(wise_client=sca)
    assert out["status"] == "blocked" and out["unknown"] == 1
    payout = payer.get_payout("w2")
    assert payout["status"] == "UNKNOWN"             # never success
    assert payout["failure_reason"] == "approval_required"
    assert payout["transfer_ref"]                    # hashed evidence
    cycle(wise_client=sca)
    assert sca.create_calls == 1 and sca.poll_calls == 0  # no blind retry


def test_return_blocks_until_ack_and_queued_resume(
        client, feed, monkeypatch):
    setup(client, feed, monkeypatch)
    # Crash after the atomic reserve: QUEUED resume must reuse the hold.
    row = payer._rows()[0]
    assert payer._reserve_external(row, "MERCURY_PAYER_WISE_QUEUED")
    mock = MockWise()
    assert cycle(wise_client=mock)["new_actions"] == 1
    assert sql("SELECT COUNT(*) FROM mercury_holds") == [(1,)]
    mock.poll_status = "returned"
    mock.evidence = {"return_transaction_id": "fake-wise-return-leg"}
    out = cycle(wise_client=mock)
    assert out["status"] == "blocked" and out["blocking_returns"] == 1
    assert payer.get_payout("w1")["status"] == "RETURNED"
    ack = payer.acknowledge_return("w1", confirm=True)
    assert ack["acknowledged"] and ack["hold_released"]


def test_wise_counts_against_aggregate_mercury_daily_cap(
        client, feed, monkeypatch):
    setup(client, feed, monkeypatch)
    monkeypatch.setenv("MERCURY_DAILY_MAX_CENTS", "100")  # payer cap high
    assert cycle(wise_client=MockWise())["new_actions"] == 1
    payer.create_payout("w2", "fake-wise-auth", amount_cents=100,
                        confirm=True)
    mock = MockWise()
    out = cycle(wise_client=mock)
    assert out["outcome"] == "daily_cap_exceeded"
    assert mock.create_calls == 0


# -- sandbox client ----------------------------------------------------------

class MockWiseTransport:
    def __init__(self):
        self.calls, self.transfers, self.fail = [], {}, {}
        self.fee, self.target, self.total = "0.40", "0.60", "1.00"
        self.disabled, self.requirements = False, []
        self.funding, self.status = "COMPLETED", "processing"
        self.expiry = (datetime.now(timezone.utc)
                       + timedelta(minutes=30)).isoformat()

    def __call__(self, method, url, headers, payload, timeout):
        assert url.startswith("https://api.wise-sandbox.com/2026Q4/")
        assert headers["Authorization"] == "Bearer fake-wise-token"
        path = url.removeprefix("https://api.wise-sandbox.com/2026Q4")
        self.calls.append((method, path, payload))
        for needle, failure in list(self.fail.items()):
            if needle in path:
                del self.fail[needle]
                if isinstance(failure, Exception):
                    raise failure
                return failure
        if path.endswith("/quotes"):
            return 200, {"id": "fake-quote-uuid", "sourceCurrency": "USD",
                         "targetCurrency": "USD", "rate": 1,
                         "expirationTime": self.expiry, "paymentOptions": [{
                             "payIn": "BALANCE", "payOut": "BANK_TRANSFER",
                             "disabled": self.disabled,
                             "fee": {"total": self.fee},
                             "sourceAmount": self.total,
                             "targetAmount": self.target}]}, {}
        if path == "/transfer-requirements":
            return 200, self.requirements, {}
        if path == "/transfers" and method == "POST":
            key = payload["customerTransactionId"]
            self.transfers.setdefault(key, {
                "id": 900000 + len(self.transfers), "sourceValue": "1.00",
                "sourceCurrency": "USD", "status": "incoming_payment_waiting"})
            return 200, dict(self.transfers[key]), {}
        if path.endswith("/payments"):
            return 200, {"type": "BALANCE", "status": self.funding}, {}
        if path.startswith("/transfers?"):
            return 200, [dict(t) for t in self.transfers.values()], {}
        if path.startswith("/transfers/"):
            transfer = next(t for t in self.transfers.values()
                            if str(t["id"]) == path.rsplit("/", 1)[1])
            return 200, {**transfer, "status": self.status}, {}
        raise AssertionError(path)

    def writes(self):
        return [c for c in self.calls if c[0] == "POST"
                and not c[1].endswith(("/quotes", "/transfer-requirements"))]


def sandbox(monkeypatch, transport=None):
    monkeypatch.setenv(wps.GATE, "true")
    monkeypatch.setenv("WISE_SANDBOX_PROFILE_ID", PROFILE)
    monkeypatch.setenv("WISE_SANDBOX_RECIPIENT_ID", RECIPIENT)
    monkeypatch.setenv(TOKEN_NAME, "fake-wise-token")
    return wps.SandboxWisePayoutClient(
        transport=transport or MockWiseTransport())


def refs():
    return {"wise_profile_ref": wps._ref("wise-profile", PROFILE),
            "wise_recipient_ref": wps._ref("wise-recipient", RECIPIENT),
            "token_secret_ref": TOKEN_NAME, "direction": "wise_payout",
            "currency": "USD"}


def quote(client, key="payer-abc:authorize"):
    return client.authorize(idempotency_key=key, amount_cents=100, **refs())


def create(client, quoted, key="payer-abc:create"):
    return client.create_transfer(
        idempotency_key=key, amount_cents=100,
        provider_authorization_ref=wps._ref(
            "provider-authorization", quoted["authorization_id"]),
        fee_cents=40, target_cents=60, **refs())


def test_sandbox_off_production_and_ref_mismatch_refused(monkeypatch):
    with pytest.raises(wps.WiseSandboxError):
        wps.SandboxWisePayoutClient(transport=MockWiseTransport())
    assert wps.status()["enabled"] is False
    assert wps.status()["aggregator_wired"] is False
    monkeypatch.setenv("WISE_ENV", "production")
    with pytest.raises(wps.WiseSandboxError):
        sandbox(monkeypatch)
    monkeypatch.setenv("WISE_ENV", "sandbox")
    client = sandbox(monkeypatch)
    with pytest.raises(wps.WiseSandboxError):
        client.authorize(idempotency_key="k", amount_cents=100,
                         **{**refs(), "wise_profile_ref": "0" * 32})
    assert "fake-wise-token" not in json.dumps(wps.status())


def test_sandbox_quote_decimal_disabled_expired_fee(monkeypatch):
    transport = MockWiseTransport()
    client = sandbox(monkeypatch, transport)
    quoted = quote(client)
    assert (quoted["total_cents"], quoted["fee_cents"],
            quoted["target_cents"]) == (100, 40, 60)
    sent = transport.calls[-1][2]["sourceAmount"]
    assert isinstance(sent, Decimal) and sent == 1
    assert wps._json_dumps({"a": Decimal("1.00")}) == '{"a":1.00}'
    for change, error in (
            ({"disabled": True}, wps.WiseSandboxRejected),
            ({"fee": "1.50", "target": "-0.50"}, wps.WiseSandboxRejected),
            ({"total": "1.01", "target": "0.61"}, wps.WiseSandboxRejected),
            ({"fee": 0.40}, wps.WiseSandboxUnknown),       # float refused
            ({"expiry": "2000-01-01T00:00:00+00:00"},
             wps.WiseSandboxRejected)):
        fresh = MockWiseTransport()
        for name, value in change.items():
            setattr(fresh, name, value)
        with pytest.raises(error):
            quote(sandbox(monkeypatch, fresh))


def test_sandbox_uuid_replay_funding_and_sca(monkeypatch):
    transport = MockWiseTransport()
    client = sandbox(monkeypatch, transport)
    first = create(client, quote(client))
    assert first["status"] == "pending" and first["amount_cents"] == 100
    payload = next(c[2] for c in transport.calls if c[1] == "/transfers")
    txn = payload["customerTransactionId"]
    assert uuid.UUID(txn).version == 5
    assert txn == wps.customer_transaction_id("payer-abc:create")
    writes = len(transport.writes())
    assert create(client, quote(client)) == first   # in-process replay
    assert len(transport.writes()) == writes        # zero second writes
    fresh = sandbox(monkeypatch, transport)         # restart, same UUID
    assert create(fresh, quote(fresh))["transfer_id"] == first["transfer_id"]
    assert len(transport.transfers) == 1

    for change, error in (
            ({"funding": "REJECTED"}, payer.PayerProviderRejected),
            ({"funding": "CREATED"}, wps.WiseSandboxUnknown),
            ({"requirements": [{"type": "transfer", "fields": [
                {"name": "sourceOfFunds", "required": True}]}]},
             payer.PayerProviderRejected)):
        t = MockWiseTransport()
        for name, value in change.items():
            setattr(t, name, value)
        c = sandbox(monkeypatch, t)
        with pytest.raises(error):
            create(c, quote(c))
    t = MockWiseTransport()
    t.fail["/payments"] = (403, {}, {"x-2fa-approval": "fake-challenge"})
    c = sandbox(monkeypatch, t)
    with pytest.raises(payer.PayerApprovalRequired) as exc:
        create(c, quote(c))
    assert exc.value.transfer_id                     # drill evidence
    t = MockWiseTransport()
    t.fail["/payments"] = TimeoutError("slow")
    c = sandbox(monkeypatch, t)
    with pytest.raises(wps.WiseSandboxUnknown):
        create(c, quote(c))


def test_sandbox_status_honesty_and_restart_poll(monkeypatch):
    transport = MockWiseTransport()
    client = sandbox(monkeypatch, transport)
    transfer = create(client, quote(client))
    fresh = sandbox(monkeypatch, transport)         # bounded list scan
    args = {"transfer_ref": wps._ref("transfer", transfer["transfer_id"]),
            **{k: v for k, v in refs().items()
               if k not in ("direction", "currency")}}
    for wise_status, expected in (
            ("outgoing_payment_sent", "pending"),   # NOT settled
            ("cancelled", "pending"),               # not proven failed
            ("bounced_back", "pending"),
            ("funds_refunded", "returned")):
        transport.status = wise_status
        evidence = fresh.get_transfer(**args)
        assert evidence["status"] == expected, wise_status
        assert evidence["amount_cents"] == 100


def test_payer_with_sandbox_client_pending_not_settled(
        client, feed, monkeypatch):
    setup(client, feed, monkeypatch)
    transport = MockWiseTransport()
    wise = sandbox(monkeypatch, transport)
    assert cycle(wise_client=wise)["new_actions"] == 1
    assert payer.get_payout("w1")["status"] == "SUBMITTED"
    transport.status = "outgoing_payment_sent"
    out = cycle(wise_client=wise)
    assert out["settled"] == 0
    assert payer.get_payout("w1")["status"] == "SUBMITTED"
    assert len(transport.transfers) == 1             # replay wrote none
    transport.status = "funds_refunded"
    assert cycle(wise_client=wise)["blocking_returns"] == 1
