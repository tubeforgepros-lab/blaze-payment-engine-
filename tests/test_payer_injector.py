"""Payer injector: mocks and isolated DB only.

No live Plaid/Mercury/ACH call, no real identifier, no bank number:
mock Auth carries sentinels where numbers would be and tests prove
they are discarded. Deposits are mock Injector credits, exactly the
settled-held money the payer may push -- and nothing else.
"""
import json
import os
import sys
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import db, injector, liveliness, mercury, mercury_worker  # noqa: E402
import payer_injector as payer  # noqa: E402
import pool_reconciliation, server  # noqa: E402
from test_injector import Feed, confirm, dep, prod  # noqa: E402
from test_mercury import DST, SRC  # noqa: E402

CLEAN = {"findings": [], "clean": True, "truncated": False}
SYNCED = {"injector_enabled": True, "configured": True, "skipped": False,
          "truncated": False, "outcomes": {"unchanged": 1}}
EXPIRY = (datetime.now(timezone.utc) + timedelta(days=30)).isoformat()
SENTINELS = ("FAKE-ROUTING-SENTINEL", "FAKE-ACCOUNT-SENTINEL",
             "FAKE-TOKEN-SENTINEL")


@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path / "b.db"))
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_API_KEY", "test-operator-key")
    for n in list(os.environ):
        if n.startswith(("MERCURY_", "PLAID_", "INJECTOR_", "PAYER_",
                         "ACH_", "WORKER_", "MOVEMENT")) or n in (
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


class MockPlaid:
    def __init__(self, verification="automatically_verified"):
        self.verification, self.calls = verification, []

    def auth_get(self, **kw):
        self.calls.append(kw)
        return {"verification_status": self.verification,
                "numbers": {"routing": SENTINELS[0], "account": SENTINELS[1]},
                "access_token": SENTINELS[2]}


class MockOriginator:
    def __init__(self, create_status="pending", poll_status="pending",
                 decision="approved", boom=False):
        self.create_status, self.poll_status = create_status, poll_status
        self.decision, self.boom, self.evidence = decision, boom, {}
        self.authorize_calls = self.create_calls = self.poll_calls = 0
        self.write_args = []

    def authorize(self, **kw):
        self.authorize_calls += 1
        self.write_args.append(kw)
        return {"decision": self.decision,
                "authorization_id": "fake-provider-authorization"}

    def create_transfer(self, **kw):
        self.create_calls += 1
        self.write_args.append(kw)
        if self.boom:
            raise RuntimeError("fake network ambiguity")
        return {"transfer_id": "fake-ach-transfer",
                "status": self.create_status,
                "amount_cents": kw["amount_cents"],
                "mercury_transaction_id": "fake-mercury-ach-leg"}

    def get_transfer(self, **kw):
        self.poll_calls += 1
        return {"status": self.poll_status, "amount_cents": 100,
                "transfer_id": "fake-ach-transfer", **self.evidence}


def sql(statement, args=()):
    conn = db.get_conn()
    cur = conn.cursor()
    cur.execute(db.q(statement), args)
    rows = cur.fetchall()
    conn.commit()
    conn.close()
    return rows


def funded(client, feed, monkeypatch, dollars=10.00):
    prod(monkeypatch)
    confirm(client)
    monkeypatch.setenv("MERCURY_MAX_TRANSFER_CENTS", "10000")
    monkeypatch.setenv("MERCURY_DAILY_MAX_CENTS", "10000")
    monkeypatch.setenv("PAYER_INJECTOR_DAILY_MAX_CENTS", "10000")
    if dollars:
        feed.txns = [dep("fake-deposit-payer-1", dollars)]
        feed.fake.balance = dollars
        injector.run_once()


def enable(monkeypatch, ach=False):
    monkeypatch.setenv("PAYER_INJECTOR_ENABLED", "true")
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")
    if ach:
        monkeypatch.setenv("PAYER_ACH_CREDIT_ENABLED", "true")
        monkeypatch.setenv("PAYER_ACH_ORIGINATOR_APPROVED", "true")
        monkeypatch.setenv("ACH_ORIGINATOR_KIND", "plaid_transfer")
        monkeypatch.setenv("ACH_ORIGINATOR_REF", "fake-originator")
        monkeypatch.setenv("PLAID_TRANSFER_ENABLED", "true")


def internal_auth(auth_id="fake-internal-auth", **kw):
    return payer.record_authorization(
        auth_id, rail=payer.INTERNAL,
        source_account_ref=mercury.account_ref(SRC),
        destination_account_ref=mercury.account_ref(DST),
        max_cents_authorized=100, expires_at=EXPIRY,
        consent_confirmed=True, **kw)


def ach_auth(auth_id="fake-ach-auth"):
    return payer.record_authorization(
        auth_id, rail=payer.ACH_CREDIT,
        source_account_ref=mercury.account_ref(SRC),
        enrollment_ref="fake-enrollment", item_ref="fake-item",
        account_ref="fake-external-account",
        token_secret_ref="PAYER_PLAID_TOKEN_SECRET",
        max_cents_authorized=100, expires_at=EXPIRY, consent_confirmed=True)


def cycle(**kw):
    return payer.run_cycle(reconciliation_report=dict(CLEAN),
                           injector_summary=dict(SYNCED), **kw)


def test_defaults_off_no_db_or_provider_touch(env, monkeypatch):
    monkeypatch.setenv("BLAZE_DB_PATH", str(env / "never.db"))
    out = payer.run_cycle(client=MockPlaid(), originator=MockOriginator())
    assert (out["status"], out["reason"]) == ("skipped", "disabled")
    assert not (env / "never.db").exists()
    s = payer.status()
    assert s["enabled"] is s["ach_credit_enabled"] is False
    assert s["ach_originator_approved"] is s["live_client_wired"] is False
    assert s["max_cents"] == s["daily_max_cents"] == 100
    assert not (env / "never.db").exists()


def test_authorization_and_payout_immutable_idempotent_capped(
        client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    with pytest.raises(payer.PayerInjectorError):
        payer.record_authorization(
            "x", rail=payer.INTERNAL,
            source_account_ref=mercury.account_ref(SRC),
            destination_account_ref=mercury.account_ref(DST),
            max_cents_authorized=100, expires_at=EXPIRY)
    auth = internal_auth()
    assert internal_auth() == auth  # same request, no widening
    assert SRC not in json.dumps(auth) and DST not in json.dumps(auth)
    with pytest.raises(payer.PayerInjectorError):
        payer.record_authorization(
            "fake-internal-auth", rail=payer.INTERNAL,
            source_account_ref=mercury.account_ref(SRC),
            destination_account_ref=mercury.account_ref(DST),
            max_cents_authorized=99, expires_at=EXPIRY,
            consent_confirmed=True)
    with pytest.raises(payer.PayerInjectorError):  # confirm required
        payer.create_payout("p1", "fake-internal-auth", amount_cents=100)
    with pytest.raises(payer.PayerInjectorError):  # direction hard-coded
        payer.create_payout("p1", "fake-internal-auth", amount_cents=100,
                            confirm=True, direction="ach_debit")
    with pytest.raises(payer.PayerInjectorError):  # $1 payer cap
        payer.create_payout("p1", "fake-internal-auth", amount_cents=101,
                            confirm=True)
    p = payer.create_payout("p1", "fake-internal-auth", amount_cents=100,
                            confirm=True)
    assert p["status"] == "CREATED"
    assert payer.create_payout("p1", "fake-internal-auth", amount_cents=100,
                               confirm=True) == p
    with pytest.raises(payer.PayerInjectorError):
        payer.create_payout("p1", "fake-internal-auth", amount_cents=99,
                            confirm=True)
    assert sql("SELECT COUNT(*) FROM mercury_holds") == [(0,)]  # local only
    payer.revoke_authorization("fake-internal-auth", confirm=True)
    with pytest.raises(payer.PayerInjectorError):
        payer.create_payout("p2", "fake-internal-auth", amount_cents=100,
                            confirm=True)
    enable(monkeypatch)
    assert cycle()["new_actions"] == 0  # revoked work never executes
    assert payer.get_payout("p1")["status"] == "FAILED"
    assert sql("SELECT COUNT(*) FROM mercury_transfer_jobs") == [(0,)]


def test_pending_and_other_account_money_cannot_push(
        client, feed, monkeypatch):
    funded(client, feed, monkeypatch, dollars=0)
    feed.txns = [dep("fake-pending-1", 10.00, "pending")]
    feed.by_account = {DST: [dep("fake-dst-deposit", 10.00)]}
    feed.fake.balance, feed.fake.dst_balance = 10.00, 10.00
    injector.run_once()
    assert injector.available_cents(SRC) == 0
    assert injector.available_cents(DST) == 1000
    internal_auth()
    payer.create_payout("p1", "fake-internal-auth", amount_cents=100,
                        confirm=True)
    enable(monkeypatch)
    out = cycle()
    assert out["outcome"] == "insufficient_settled_held"
    assert out["new_actions"] == 0
    assert sql("SELECT COUNT(*) FROM mercury_transfer_jobs") == [(0,)]


def test_blocked_evidence_syncs_only_and_daily_cap(
        client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    internal_auth()
    payer.create_payout("p1", "fake-internal-auth", amount_cents=100,
                        confirm=True)
    enable(monkeypatch)
    out = payer.run_cycle(
        reconciliation_report={"findings": [{"type": "unknown_transfer"}],
                               "clean": False},
        injector_summary=dict(SYNCED))
    assert out["status"] == "blocked" and out["sync_only"] is True
    assert sql("SELECT COUNT(*) FROM mercury_transfer_jobs") == [(0,)]
    assert payer.run_cycle()["reason"] == "missing_same_cycle_evidence"
    monkeypatch.setenv("PAYER_INJECTOR_DAILY_MAX_CENTS", "100")
    assert cycle()["new_actions"] == 1
    payer.create_payout("p2", "fake-internal-auth", amount_cents=100,
                        confirm=True)
    assert cycle()["outcome"] == "daily_cap_exceeded"


def test_internal_one_job_hold_scoped_claim_direct_excluded(
        client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    internal_auth()
    for name in ("p1", "p2"):
        payer.create_payout(name, "fake-internal-auth", amount_cents=100,
                            confirm=True)
    enable(monkeypatch)
    first = cycle()
    assert first["new_actions"] == 1  # one new action per cycle
    assert sql("SELECT COUNT(*) FROM mercury_transfer_jobs") == [(1,)]
    assert sql("SELECT status, amount_cents FROM mercury_holds") == \
        [("ACTIVE", 100)]
    keys = first["_eligible_action_keys"]
    assert len(keys) == 1
    assert mercury.claim_next_queued() is None  # direct worker excluded
    out = mercury_worker.run_once(
        injector_summary=dict(SYNCED), reconciliation_report=dict(CLEAN),
        rule_id="mercury-pool-internal-v1", payer_action_keys=keys)
    assert out["processed"]["status"] == "SUBMITTED"
    assert len(feed.fake.calls) == 1  # one total, mock Mercury only
    statuses = {payer.get_payout(n)["status"] for n in ("p1", "p2")}
    assert statuses == {"SUBMITTED", "CREATED"}
    assert cycle()["new_actions"] == 1  # next cycle, next payout
    assert sql("SELECT COUNT(*) FROM mercury_transfer_jobs") == [(2,)]
    assert cycle()["new_actions"] == 0  # replay queues nothing twice


def test_ach_missing_originator_and_unknown_balance(
        client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    ach_auth()
    payer.create_payout("a1", "fake-ach-auth", amount_cents=100, confirm=True)
    enable(monkeypatch, ach=True)
    out = cycle()  # configured in env, but no live client exists here
    assert (out["status"], out["reason"]) == ("blocked", "originator_missing")
    assert sql("SELECT COUNT(*) FROM mercury_holds") == [(0,)]
    feed.fake.balance = None
    out = cycle(client=MockPlaid(), originator=MockOriginator())
    assert out["reason"] == "unknown_mercury_balance"
    assert sql("SELECT COUNT(*) FROM mercury_holds") == [(0,)]


def test_ach_credit_mock_never_immediate_settled_then_polls(
        client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    ach_auth()
    payer.create_payout("a1", "fake-ach-auth", amount_cents=100, confirm=True)
    enable(monkeypatch, ach=True)
    plaid, originator = MockPlaid(), MockOriginator(create_status="settled")
    out = cycle(client=plaid, originator=originator)
    assert out["status"] == "ok" and out["new_actions"] == 1
    assert payer.get_payout("a1")["status"] == "SUBMITTED"  # not settled
    for args in originator.write_args:
        assert (args["type"], args["network"], args["direction"]) == \
            ("credit", "ach", "ach_credit")
        assert args["token_secret_ref"] == "PAYER_PLAID_TOKEN_SECRET"
    assert originator.write_args[0]["idempotency_key"].endswith(":authorize")
    assert originator.write_args[1]["idempotency_key"].endswith(":create")
    dump = json.dumps({t: sql(f"SELECT * FROM {t}") for t in
                       ("payer_authorizations", "payer_payouts",
                        "mercury_holds", "ledger_entries")}, default=str)
    assert all(s not in dump for s in SENTINELS)
    assert sql("SELECT kind, amount_cents FROM ledger_entries "
               "WHERE kind = 'MERCURY_PAYER_ACH_QUEUED'") == \
        [("MERCURY_PAYER_ACH_QUEUED", -100)]
    originator.poll_status = "settled"
    out = cycle(client=plaid, originator=originator)
    assert out["settled"] == 1 and originator.create_calls == 1  # no resend
    assert payer.get_payout("a1")["status"] == "SETTLED"
    originator.poll_status = "pending"  # never backwards
    cycle(client=plaid, originator=originator)
    assert payer.get_payout("a1")["status"] == "SETTLED"


def test_ach_hold_prevents_double_spend_and_counts_for_jobs(
        client, feed, monkeypatch):
    funded(client, feed, monkeypatch, dollars=1.00)
    ach_auth()
    payer.create_payout("a1", "fake-ach-auth", amount_cents=100, confirm=True)
    enable(monkeypatch, ach=True)
    assert cycle(client=MockPlaid(),
                 originator=MockOriginator())["new_actions"] == 1
    payer.create_payout("a2", "fake-ach-auth", amount_cents=100, confirm=True)
    out = cycle(client=MockPlaid(), originator=MockOriginator())
    assert out["outcome"] == "insufficient_settled_held"
    job, _ = mercury.create_job("fake-manual-job", 100)
    # Non-job payer hold reserves against a Mercury job too.
    assert injector.available_for_job(job) == 0


def test_ambiguous_unknown_no_resend_manual_resolve(
        client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    ach_auth()
    payer.create_payout("a1", "fake-ach-auth", amount_cents=100, confirm=True)
    enable(monkeypatch, ach=True)
    originator = MockOriginator(boom=True)
    out = cycle(client=MockPlaid(), originator=originator)
    assert out["status"] == "blocked" and out["unknown"] == 1
    assert payer.get_payout("a1")["status"] == "UNKNOWN"
    assert sql("SELECT status FROM mercury_holds") == [("SPENT",)]
    cycle(client=MockPlaid(), originator=originator)
    assert originator.create_calls == 1 and originator.poll_calls == 0
    with pytest.raises(payer.PayerInjectorError):  # gates still on
        payer.resolve_ambiguous("a1", "not_executed", confirm=True)
    for n in ("PAYER_INJECTOR_ENABLED", "PAYER_ACH_CREDIT_ENABLED",
              "MERCURY_TRANSFERS_ENABLED"):
        monkeypatch.setenv(n, "false")
    with pytest.raises(payer.PayerInjectorError):  # no requeue exists
        payer.resolve_ambiguous("a1", "requeue", confirm=True)
    out = payer.resolve_ambiguous("a1", "not_executed", confirm=True)
    assert out["payout"]["status"] == "FAILED"
    assert sql("SELECT status FROM mercury_holds") == [("RELEASED",)]


def test_declined_releases_and_return_blocks_until_ack(
        client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    ach_auth()
    payer.create_payout("a1", "fake-ach-auth", amount_cents=100, confirm=True)
    enable(monkeypatch, ach=True)
    out = cycle(client=MockPlaid(),
                originator=MockOriginator(decision="declined"))
    assert out["outcome"] == "originator_declined"
    assert sql("SELECT status FROM mercury_holds") == [("RELEASED",)]

    payer.create_payout("a2", "fake-ach-auth", amount_cents=100, confirm=True)
    originator = MockOriginator()
    cycle(client=MockPlaid(), originator=originator)
    originator.poll_status = "returned"
    originator.evidence = {"return_code": "R01",
                           "return_transaction_id": "fake-return-leg"}
    out = cycle(client=MockPlaid(), originator=originator)
    assert out["status"] == "blocked" and out["blocking_returns"] == 1
    assert payer.get_payout("a2")["status"] == "RETURNED"
    assert injector.available_cents(SRC) == 900  # spent until ack
    with pytest.raises(payer.PayerInjectorError):
        payer.acknowledge_return("a2")
    ack = payer.acknowledge_return("a2", confirm=True)
    assert ack["acknowledged"] and ack["hold_released"]  # return leg known
    assert injector.available_cents(SRC) == 1000


def test_expiry_reconciliation_and_liveliness(client, feed, monkeypatch):
    funded(client, feed, monkeypatch)
    ach_auth()
    payer.create_payout("a1", "fake-ach-auth", amount_cents=100, confirm=True)
    enable(monkeypatch, ach=True)
    cycle(client=MockPlaid(), originator=MockOriginator(boom=True))
    report = pool_reconciliation.reconcile_pool()
    assert "payer_unknown" in {f["type"] for f in report["findings"]}
    live = liveliness.report()
    assert live["blocking_row_counts"]["payer_payouts"] == \
        {"SUBMITTING": 0, "UNKNOWN": 1}
    assert live["gates"]["PAYER_INJECTOR_ENABLED"] is True
    assert live["caps_cents"]["PAYER_INJECTOR_MAX_CENTS"] == 100
    assert SRC not in json.dumps(live)
    assert "_eligible_action_keys" not in liveliness._AUDIT_FIELDS

    internal_auth("fake-expiring-auth")
    payer.create_payout("p9", "fake-expiring-auth", amount_cents=100,
                        confirm=True)
    future = datetime.now(timezone.utc) + timedelta(days=31)
    monkeypatch.setattr(payer, "_now_dt", lambda: future)
    # UNKNOWN still blocks execution, so expiry cleanup waits for a
    # human; resolve it (gates off) and the next cycle expires p9.
    for n in ("PAYER_INJECTOR_ENABLED", "PAYER_ACH_CREDIT_ENABLED",
              "MERCURY_TRANSFERS_ENABLED"):
        monkeypatch.setenv(n, "false")
    payer.resolve_ambiguous("a1", "failed", confirm=True)
    enable(monkeypatch)
    assert cycle()["expired_or_revoked"] >= 1
    assert payer.get_payout("p9")["status"] == "FAILED"
