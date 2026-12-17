"""Live Plaid ACH debit + No Funding Rule: mock transport, no network.

The mock honours Plaid's documented idempotency (same authorization
key -> same authorization; same authorization_id -> same transfer), so
replay tests prove our keys and checks, not Plaid. A CREDITED
``mercury_injections`` row stands for the existing Injector having
seen a real settled Mercury deposit after an operator sweep.
"""
import json
import os
import urllib.request

import pytest

import db
import injector
import mercury
import no_funding_rule as nfr
import plaid_auth_funding as paf
import plaid_transfer_live as ptl
import worker_aggregator as wa

ACCOUNT = "live-account-1"
TOKEN_ENV = "PLAID_LIVE_ACCESS_TOKEN"
SENTINELS = ("FAKE-ROUTING", "FAKE-ACCOUNT-NUMBER", "fake-live-secret")


@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    def no_socket(*a, **kw):
        raise AssertionError("real network call attempted")
    monkeypatch.setattr(urllib.request, "urlopen", no_socket)
    for name in list(os.environ):
        if name.startswith(("PLAID_", "ACH_", "MERCURY_", "WORKER_",
                            "PAYER_", "NO_FUNDING_")):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path / "b.db"))
    monkeypatch.setenv("MERCURY_ENV", "production")
    monkeypatch.setenv("MERCURY_PRODUCTION_ENABLED", "true")
    return tmp_path


class MockPlaidTransport:
    def __init__(self, decision="approved"):
        self.decision, self.status = decision, "pending"
        self.calls, self.authorizations, self.transfers = [], {}, {}
        self.fail, self.return_code = {}, None

    @property
    def writes(self):
        return [p for p, _ in self.calls if p in (
            "/transfer/authorization/create", "/transfer/create")]

    def __call__(self, method, url, headers, payload, timeout):
        assert url.startswith("https://production.plaid.com/")
        path = url.removeprefix("https://production.plaid.com")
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
            assert (payload["type"], payload["network"]) == ("debit", "ach")
            assert len(payload["idempotency_key"]) <= 50
            self.authorizations.setdefault(payload["idempotency_key"], {
                "id": f"auth-{len(self.authorizations) + 1}",
                "decision": self.decision, "request": payload})
            auth = self.authorizations[payload["idempotency_key"]]
            return 200, {"authorization": {"id": auth["id"],
                                           "decision": auth["decision"]}}
        if path == "/transfer/create":
            self.transfers.setdefault(payload["authorization_id"], {
                "id": f"transfer-{len(self.transfers) + 1}",
                "type": "debit", "network": "ach",
                "amount": payload["amount"]})
            return 200, {"transfer": self._t(
                self.transfers[payload["authorization_id"]])}
        if path == "/transfer/get":
            return 200, {"transfer": self._t(next(
                t for t in self.transfers.values()
                if t["id"] == payload["transfer_id"]))}
        if path == "/transfer/event/sync":
            return 200, {"has_more": False, "transfer_events": [
                {"event_id": i + 1, "event_type": self.status,
                 "transfer_id": t["id"], "transfer_type": "debit",
                 "transfer_amount": t["amount"],
                 "failure_reason": ({"ach_return_code": self.return_code}
                                    if self.return_code else None)}
                for i, t in enumerate(self.transfers.values())
                if i + 1 > payload["after_id"]]}
        raise AssertionError(path)

    def _t(self, transfer):
        return {**transfer, "status": self.status,
                "failure_reason": ({"ach_return_code": self.return_code}
                                   if self.return_code else None)}


def configure(monkeypatch, transport=None, *, consent=True):
    for name, value in {
            "PLAID_TRANSFER_LIVE_ENABLED": "true",
            "PLAID_AUTH_FUNDING_ENABLED": "true",
            "PLAID_TRANSFER_ENABLED": "true",
            "ACH_ORIGINATOR_APPROVED": "true",
            "PLAID_ENV": "production",
            "ACH_ORIGINATOR_KIND": "plaid_transfer",
            "ACH_ORIGINATOR_REF": "plaid-live",
            "PLAID_AUTH_FUNDING_ENROLLMENT_REF": "enrollment-1",
            "PLAID_AUTH_FUNDING_ITEM_REF": "item-1",
            "PLAID_AUTH_FUNDING_ACCOUNT_REF": ACCOUNT,
            "PLAID_AUTH_FUNDING_TOKEN_SECRET_REF": TOKEN_ENV,
            "PLAID_TRANSFER_LIVE_CLIENT_ID": "fake-client",
            "PLAID_TRANSFER_LIVE_SECRET": SENTINELS[2],
            "PLAID_TRANSFER_LIVE_ACCOUNT_ID": ACCOUNT,
            "PLAID_TRANSFER_LIVE_LEGAL_NAME": "Live Tester",
            "PLAID_TRANSFER_LIVE_DEBIT_ACH_CLASS": "web",
            TOKEN_ENV: "access-production-fake-token"}.items():
        monkeypatch.setenv(name, value)
    paf.init_db()
    conn = db.get_conn()  # one enrolled Mercury account, as in prod
    try:
        conn.cursor().execute(
            "INSERT INTO mercury_enrolled_accounts (environment, "
            "account_id, role, status, enrolled_at, updated_at) VALUES "
            "('production', 'fake-mercury-account', 'primary_source', "
            "'ENROLLED', ?, ?) ON CONFLICT DO NOTHING",
            (db._now(), db._now()))
        conn.commit()
    finally:
        conn.close()
    if consent:
        paf.record_ach_authorization("user-auth-1",
                                     max_cents_authorized=100,
                                     consent_confirmed=True)
    transport = transport or MockPlaidTransport()
    return ptl.LiveAchDebitClient(transport=transport), transport


def one_shot(monkeypatch, event="pull-1", cents="100"):
    monkeypatch.setenv("PLAID_ACH_PULL_EVENT_ID", event)
    monkeypatch.setenv("PLAID_ACH_PULL_AMOUNT_CENTS", cents)
    monkeypatch.setenv("PLAID_ACH_PULL_ACH_AUTHORIZATION_ID", "user-auth-1")


def rule(monkeypatch, target="100"):
    monkeypatch.setenv("NO_FUNDING_RULE_ENABLED", "true")
    monkeypatch.setenv("NO_FUNDING_RULE_TARGET_CENTS", target)
    monkeypatch.setenv("NO_FUNDING_RULE_ACH_AUTHORIZATION_ID", "user-auth-1")


def injection(txn="sweep-txn", cents=100, status="CREDITED"):
    paf.init_db()
    account = mercury.enrolled_accounts()[0]["account_id"]
    conn = db.get_conn()
    try:
        conn.cursor().execute(db.q(
            "INSERT INTO mercury_injections (transaction_id, environment, "
            "source_account_id, amount_cents, status, mercury_status, "
            "first_seen_at, updated_at, credited_at) VALUES "
            "(?, 'production', ?, ?, ?, 'sent', ?, ?, ?)"),
            (txn, account, cents, status, db._now(), db._now(), db._now()))
        conn.commit()
    finally:
        conn.close()


def counts():
    conn = db.get_conn()
    try:
        return [conn.cursor().execute(
            f"SELECT COUNT(*) FROM {t}").fetchone()[0]
            for t in ("ledger_entries", "mercury_injections")]
    finally:
        conn.close()


def test_disabled_none_and_every_gate_required(monkeypatch):
    assert ptl.client_if_enabled() is None
    assert ptl.status()["all_gates_on"] is False
    assert ptl.status()["mercury_funded"] is False
    assert nfr.evaluate()["status"] == "disabled"
    configure(monkeypatch, consent=False)
    for gate in ptl.GATES:
        monkeypatch.setenv(gate, "false")
        assert ptl.client_if_enabled() is None
        with pytest.raises(ptl.PlaidLiveError):
            ptl.LiveAchDebitClient(transport=MockPlaidTransport())
        monkeypatch.setenv(gate, "true")
    # Aggregator wires the live module, never the sandbox proof client.
    text = open(wa.__file__, encoding="utf-8").read()
    assert "plaid_transfer_live" in text and "plaid_transfer_sandbox" not in text


def test_host_token_sec_class_and_account_refusals(monkeypatch):
    client, transport = configure(monkeypatch)
    args = {"account_ref": ptl._ref("account", ACCOUNT),
            "token_secret_ref": TOKEN_ENV}
    assert client.auth_get(**args) == {
        "verification_status": "automatically_verified"}
    assert client.balance_get(**args) == {
        "available_cents": 2500, "currency": "USD"}
    assert not any(s in json.dumps(ptl.status()) for s in SENTINELS)
    with pytest.raises(ptl.PlaidLiveError):
        client.auth_get(account_ref=ptl._ref("account", "other"),
                        token_secret_ref=TOKEN_ENV)
    monkeypatch.setenv(TOKEN_ENV, "access-sandbox-x")
    with pytest.raises(ptl.PlaidLiveError):
        client.auth_get(**args)
    monkeypatch.setenv(TOKEN_ENV, "access-production-fake-token")
    with pytest.raises(ptl.PlaidLiveError):  # credit is not this client
        client.authorize(idempotency_key="k", amount_cents=100,
                         direction="ach_credit", **args)
    monkeypatch.delenv("PLAID_TRANSFER_LIVE_DEBIT_ACH_CLASS")
    with pytest.raises(ptl.PlaidLiveError):  # no SEC-class default
        ptl.LiveAchDebitClient(transport=transport)
    monkeypatch.setenv("PLAID_TRANSFER_LIVE_DEBIT_ACH_CLASS", "web")
    monkeypatch.setenv("PLAID_ENV", "sandbox")
    with pytest.raises(ptl.PlaidLiveError):
        ptl.LiveAchDebitClient(transport=transport)


def test_one_shot_approved_once_replay_no_second_write(monkeypatch):
    client, transport = configure(monkeypatch)
    one_shot(monkeypatch)
    out = wa._plaid_ach_stage(client=client)
    assert out["status"] == "ok" and out["ach_initiated"] == 1
    assert out["request_source"] == "operator_one_shot"
    assert out["seeds"] == 0 and counts() == [0, 0]
    writes = list(transport.writes)
    again = wa._plaid_ach_stage(client=client)  # same env replay
    assert again["ach_initiated"] == 0 and transport.writes == writes
    assert len(transport.authorizations) == len(transport.transfers) == 1
    # $1 cap and partial requests block before any write.
    monkeypatch.setenv("PLAID_ACH_PULL_EVENT_ID", "pull-2")
    monkeypatch.setenv("PLAID_ACH_PULL_AMOUNT_CENTS", "101")
    assert wa._plaid_ach_stage(client=client)["reason"] == "cap_exceeded"
    monkeypatch.delenv("PLAID_ACH_PULL_AMOUNT_CENTS")
    out = wa._plaid_ach_stage(client=client)
    assert out["reason"] == "ach_pull_request_incomplete"
    assert transport.writes == writes


def test_declined_rejected_unknown_and_no_resend(monkeypatch):
    client, transport = configure(
        monkeypatch, MockPlaidTransport(decision="declined"))
    one_shot(monkeypatch)
    out = wa._plaid_ach_stage(client=client)
    assert out["reason"] == "originator_declined"
    assert "/transfer/create" not in transport.writes and counts() == [0, 0]

    args = {"account_ref": ptl._ref("account", ACCOUNT),
            "token_secret_ref": TOKEN_ENV,
            "direction": "ach_debit_to_mercury"}
    transport.fail["/transfer/authorization/create"] = (
        400, {"error_code": "INVALID_FIELD"})
    with pytest.raises(ptl.PlaidLiveRejected):
        client.authorize(idempotency_key="r", amount_cents=100, **args)
    for failure in ((429, {}), (500, {}), (200, {"bad": True})):
        transport.fail["/transfer/authorization/create"] = failure
        with pytest.raises(ptl.PlaidLiveUnknown):
            client.authorize(idempotency_key="u", amount_cents=100, **args)


def test_unknown_create_blocks_and_cycle_never_resends(monkeypatch):
    client, transport = configure(monkeypatch)
    one_shot(monkeypatch)
    transport.fail["/transfer/create"] = TimeoutError("slow")
    out = wa._plaid_ach_stage(client=client)
    assert (out["status"], out["reason"]) == ("blocked", "originator_unknown")
    writes = list(transport.writes)
    again = wa._plaid_ach_stage(client=client)
    assert again["reason"] == "ach_unknown_manual"
    assert transport.writes == writes and counts() == [0, 0]


def test_settled_ledger_is_not_mercury_until_sweep_evidence(monkeypatch):
    client, transport = configure(monkeypatch)
    one_shot(monkeypatch)
    wa._plaid_ach_stage(client=client)
    transport.status = "funds_available"
    monkeypatch.delenv("PLAID_ACH_PULL_EVENT_ID")
    monkeypatch.delenv("PLAID_ACH_PULL_AMOUNT_CENTS")
    monkeypatch.delenv("PLAID_ACH_PULL_ACH_AUTHORIZATION_ID")
    out = wa._plaid_ach_stage(client=client)
    assert out["status"] == "ok" and out["seeds"] == 0
    assert paf.get_event("pull-1")["status"] == "SETTLED"
    # Settled-but-unlinked: no ledger, no injection, payer sees $0.
    assert counts() == [0, 0]
    assert injector.pool_balance()["available_cents"] == 0
    assert paf.reconcile_sweep_evidence(
        "pull-1", "sweep-txn", amount_cents=99)["reason"] == \
        "sweep_amount_mismatch"
    assert paf.reconcile_sweep_evidence(
        "pull-1", "sweep-txn", amount_cents=100)["reason"] == \
        "mercury_not_credited"
    injection()  # operator sweep landed; Injector credited it once
    out = paf.reconcile_sweep_evidence("pull-1", "sweep-txn",
                                       amount_cents=100)
    assert out["status"] == "ok" and out["seeds"] == 0
    assert paf.get_event("pull-1")["status"] == "LINKED_TO_INJECTOR"
    assert injector.pool_balance()["available_cents"] == 100
    assert counts()[0] == 0  # adapter still wrote no credit


def test_return_blocks_stage_and_rule(monkeypatch):
    client, transport = configure(monkeypatch)
    one_shot(monkeypatch)
    wa._plaid_ach_stage(client=client)
    for name in list(os.environ):
        if name.startswith("PLAID_ACH_PULL_"):
            monkeypatch.delenv(name)
    transport.status, transport.return_code = "returned", "R01"
    out = wa._plaid_ach_stage(client=client)
    assert (out["status"], out["reason"]) == ("blocked", "ach_returned")
    rule(monkeypatch)
    assert nfr.evaluate()["reason"] == "ach_returned"
    assert counts() == [0, 0]


def test_no_funding_zero_triggers_one_pending_no_second(monkeypatch):
    client, transport = configure(monkeypatch)
    injection(txn="pending-deposit", cents=10_000, status="PENDING")
    rule(monkeypatch)  # pending is not funding; settled pool is $0
    out = wa._plaid_ach_stage(client=client)
    assert out["status"] == "ok" and out["ach_initiated"] == 1
    assert out["request_source"] == "no_funding_rule"
    writes = list(transport.writes)
    again = wa._plaid_ach_stage(client=client)
    assert again["ach_initiated"] == 0
    assert again["no_funding_reason"] == "ach_in_flight"
    assert transport.writes == writes and len(transport.transfers) == 1
    # Settled-unlinked still stacks no second debit.
    transport.status = "settled"
    wa._plaid_ach_stage(client=client)
    out = wa._plaid_ach_stage(client=client)
    assert out["no_funding_reason"] == "settled_unlinked"
    assert transport.writes == writes


def test_no_funding_sufficient_cap_cooldown_and_unavailable(monkeypatch):
    configure(monkeypatch)
    rule(monkeypatch, target="500")
    out = nfr.evaluate()
    assert out["status"] == "request" and out["amount_cents"] == 100
    assert out["shortfall_cents"] == 500  # exact shortfall, $1 cap wins
    assert nfr.evaluate()["request"] == out["request"]  # deterministic
    injection(cents=500)
    assert nfr.evaluate()["reason"] == "sufficient_settled_funding"

    real = nfr.injector.pool_balance
    monkeypatch.setattr(nfr.injector, "pool_balance",
                        lambda: (_ for _ in ()).throw(RuntimeError()))
    assert nfr.evaluate()["reason"] == "settled_balance_unavailable"
    monkeypatch.setattr(nfr.injector, "pool_balance", real)
    # Cooldown: a declined (failed) pull is not chased.
    client, transport = configure(
        monkeypatch, MockPlaidTransport(decision="declined"))
    rule(monkeypatch, target="600")  # pool 500 < 600, pull declines
    assert wa._plaid_ach_stage(client=client)["reason"] == \
        "originator_declined"
    assert nfr.evaluate()["reason"] == "cooldown"
    assert len(transport.transfers) == 0
