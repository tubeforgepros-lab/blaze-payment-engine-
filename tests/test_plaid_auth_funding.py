"""Plaid Auth/Balance + ACH aggregator adapter: mocks only.

No live Plaid, Mercury or ACH call, no credential, and no bank
number anywhere: the mock Auth response carries sentinel strings
where numbers/tokens would be, and the tests prove even those are
discarded. The adapter must never seed or credit; a credited
``mercury_injections`` row inserted by a test stands for the
existing Injector having seen a real settled Mercury deposit.
"""
import json
import logging
import os

import pytest

import db
import plaid_auth_funding as paf
import worker_aggregator as wa

SENTINELS = ("FAKE-ROUTING-SENTINEL", "FAKE-ACCOUNT-SENTINEL",
             "FAKE-TOKEN-SENTINEL")
REQUEST = {"event_id": "fake-ach-event-1", "amount_cents": 100,
           "ach_authorization_id": "fake-user-authorization"}


@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    for name in list(os.environ):
        if name.startswith(("PLAID_", "ACH_", "MERCURY_", "WORKER_")):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path / "b.db"))
    monkeypatch.setenv("MERCURY_ENV", "production")
    monkeypatch.setenv("MERCURY_PRODUCTION_ENABLED", "true")
    return tmp_path


class MockPlaid:
    def __init__(self, verification="automatically_verified",
                 available_cents=100):
        self.verification, self.available = verification, available_cents
        self.calls = []

    def auth_get(self, **kw):
        self.calls.append(("auth", kw))
        # Numbers/token fields exist only to prove they are dropped.
        return {"verification_status": self.verification,
                "numbers": {"routing": SENTINELS[0],
                            "account": SENTINELS[1]},
                "access_token": SENTINELS[2]}

    def balance_get(self, **kw):
        self.calls.append(("balance", kw))
        return {"available_cents": self.available, "currency": "USD"}


class MockOriginator:
    """Approved-originator stand-in; honours the idempotency key."""

    def __init__(self, status="pending"):
        self.status, self.evidence = status, {}
        self.authorize_calls = self.create_calls = self.poll_calls = 0

    def authorize(self, **kw):
        self.authorize_calls += 1
        assert kw["token_secret_ref"] == "PLAID_AUTH_TOKEN_SECRET"
        return {"decision": "approved",
                "authorization_id": "fake-provider-authorization"}

    def create_transfer(self, **kw):
        self.create_calls += 1
        return {"transfer_id": "fake-ach-transfer", "status": "pending",
                "amount_cents": kw["amount_cents"]}

    def get_transfer(self, **kw):
        self.poll_calls += 1
        return {"status": self.status, "amount_cents": 100,
                **self.evidence}


def configure(monkeypatch, *, clients=True):
    monkeypatch.setenv("PLAID_AUTH_FUNDING_ENABLED", "true")
    monkeypatch.setenv("PLAID_TRANSFER_ENABLED", "true")
    monkeypatch.setenv("ACH_ORIGINATOR_APPROVED", "true")
    monkeypatch.setenv("ACH_ORIGINATOR_KIND", "plaid_transfer")
    monkeypatch.setenv("ACH_ORIGINATOR_REF", "fake-originator")
    monkeypatch.setenv("PLAID_AUTH_FUNDING_ENROLLMENT_REF", "fake-enrollment")
    monkeypatch.setenv("PLAID_AUTH_FUNDING_ITEM_REF", "fake-item")
    monkeypatch.setenv("PLAID_AUTH_FUNDING_ACCOUNT_REF", "fake-account")
    # A secret-store NAME only; the adapter never reads its value.
    monkeypatch.setenv("PLAID_AUTH_FUNDING_TOKEN_SECRET_REF",
                       "PLAID_AUTH_TOKEN_SECRET")
    return (MockPlaid(), MockOriginator()) if clients else (None, None)


def authorize(max_cents=100):
    return paf.record_ach_authorization(
        "fake-user-authorization", max_cents_authorized=max_cents,
        consent_confirmed=True)


def counts():
    paf.init_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        out = {}
        for table in ("ledger_entries", "mercury_injections",
                      "plaid_auth_funding_events"):
            cur.execute(f"SELECT COUNT(*) FROM {table}")
            out[table] = int(cur.fetchone()[0])
        return out
    finally:
        conn.close()


def db_dump():
    paf.init_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute("SELECT name FROM sqlite_master WHERE type='table'")
        tables = [r[0] for r in cur.fetchall()]
        return json.dumps({t: conn.cursor().execute(
            f"SELECT * FROM {t}").fetchall() for t in tables},
            default=str)
    finally:
        conn.close()


def test_ach_aggregator_is_top_and_stage_order():
    assert wa._STAGES == ("plaid_auth_funding", "reconciliation",
                          "injector", "payer_injector", "automation",
                          "transfer_worker")
    assert "top of the" in wa.__doc__ and "bypasses nothing" in wa.__doc__


def test_disabled_noop_defaults_off_dollar_caps(env):
    out = paf.run_cycle(client=MockPlaid(), originator=MockOriginator(),
                        request=REQUEST)
    assert out["status"] == "skipped" and out["reason"] == "disabled"
    assert out["provider_calls"] == 0 and out["seeds"] == 0
    assert not (env / "b.db").exists()  # no database touch at all
    status = paf.status()
    assert status["enabled"] is False
    assert status["plaid_transfer_enabled"] is False
    assert status["originator_configured"] is False
    assert status["live_client_wired"] is False
    assert status["nacha_files"] is False
    assert status["max_cents"] == status["daily_max_cents"] == 100


def test_originator_missing_blocks_and_seeds_nothing(monkeypatch):
    monkeypatch.setenv("PLAID_AUTH_FUNDING_ENABLED", "true")
    out = paf.run_cycle(request=REQUEST)
    assert (out["status"], out["reason"]) == ("blocked",
                                              "originator_missing")
    # Even fully named in env, no reviewed live client is wired here.
    configure(monkeypatch, clients=False)
    out = paf.run_cycle(request=REQUEST)
    assert out["reason"] == "originator_missing"
    assert counts() == {"ledger_entries": 0, "mercury_injections": 0,
                        "plaid_auth_funding_events": 0}
    # Plaid Transfer gate off alone also makes the originator absent.
    monkeypatch.setenv("PLAID_TRANSFER_ENABLED", "false")
    client, originator = MockPlaid(), MockOriginator()
    assert paf.run_cycle(client, originator)["reason"] == \
        "originator_missing"
    assert client.calls == [] and originator.create_calls == 0


def test_auth_and_balance_alone_never_seed(monkeypatch, caplog):
    client, originator = configure(monkeypatch)
    with caplog.at_level(logging.DEBUG):
        check = paf.recheck(client, 100)
    assert check["auth_status"] == "AUTH_VERIFIED"
    assert check["balance_result"] == "enough"
    assert check["money_moved"] is False
    assert counts()["plaid_auth_funding_events"] == 0
    assert counts()["ledger_entries"] == 0
    text = json.dumps(check) + db_dump() + caplog.text
    assert all(s not in text for s in SENTINELS)

    authorize()
    client.verification = "pending_manual_verification"
    out = paf.run_cycle(client, originator, request=REQUEST)
    assert out["reason"] == "auth_unverified"
    client.verification, client.available = "verified", 99
    out = paf.run_cycle(client, originator, request=REQUEST)
    assert out["reason"] == "balance_not_enough"
    assert originator.create_calls == 0
    assert counts()["ledger_entries"] == 0
    assert counts()["plaid_auth_funding_events"] == 0


def test_user_ach_authorization_caps_and_revocation(monkeypatch):
    client, originator = configure(monkeypatch)
    assert paf.run_cycle(client, originator,
                         request=REQUEST)["reason"] == \
        "ach_authorization_missing"
    with pytest.raises(paf.PlaidAuthFundingError):
        paf.record_ach_authorization("x", max_cents_authorized=100)
    authorize(max_cents=50)
    assert paf.run_cycle(client, originator,
                         request=REQUEST)["reason"] == \
        "ach_authorization_cap"
    assert paf.run_cycle(
        client, originator,
        request={**REQUEST, "amount_cents": 101})["reason"] == \
        "cap_exceeded"  # $1 default cap, top of stack or not
    paf.revoke_ach_authorization("fake-user-authorization")
    assert paf.run_cycle(
        client, originator,
        request={**REQUEST, "amount_cents": 50})["reason"] == \
        "ach_authorization_missing"
    assert originator.create_calls == 0


def test_pending_posted_never_seed_and_request_is_idempotent(monkeypatch):
    client, originator = configure(monkeypatch)
    authorize()
    first = paf.run_cycle(client, originator, request=REQUEST)
    assert first["status"] == "ok" and first["ach_initiated"] == 1
    assert paf.get_event(REQUEST["event_id"])["status"] == "PENDING"
    again = paf.run_cycle(client, originator, request=REQUEST)
    assert again["ach_initiated"] == 0 and originator.create_calls == 1
    originator.status = "posted"  # ACH network, still not settled
    paf.run_cycle(client, originator)
    event = paf.get_event(REQUEST["event_id"])
    assert event["status"] == "POSTED"
    assert event["settled_evidence"] is False
    assert counts() == {"ledger_entries": 0, "mercury_injections": 0,
                        "plaid_auth_funding_events": 1}
    # A second $1 the same day hits the $1 daily cap.
    out = paf.run_cycle(client, originator, request={
        **REQUEST, "event_id": "fake-ach-event-2"})
    assert out["reason"] == "daily_cap_exceeded"


def test_settled_idempotent_injector_only_seeds_then_links(
        monkeypatch, caplog):
    client, originator = configure(monkeypatch)
    authorize()
    paf.run_cycle(client, originator, request=REQUEST)
    originator.status = "settled"
    originator.evidence = {"mercury_transaction_id": "fake-mercury-txn"}
    with caplog.at_level(logging.DEBUG):
        out = paf.run_cycle(client, originator)
        repeat = paf.run_cycle(client, originator)  # poll replay
    assert out["settled"] == 1 and repeat["settled"] == 0
    assert out["seeds"] == 0 and out["linked"] == 0
    # Settled ACH evidence alone credited nothing.
    assert counts()["ledger_entries"] == 0
    assert counts()["mercury_injections"] == 0

    # The existing Injector sees the real settled Mercury deposit
    # and credits once by transaction ID (its row, stood in here).
    conn = db.get_conn()
    try:
        conn.cursor().execute(
            "INSERT INTO mercury_injections (transaction_id, "
            "environment, source_account_id, amount_cents, status, "
            "mercury_status, first_seen_at, updated_at, credited_at) "
            "VALUES ('fake-mercury-txn', 'production', 'fake-source', "
            "100, 'CREDITED', 'sent', ?, ?, ?)",
            (db._now(), db._now(), db._now()))
        conn.commit()
    finally:
        conn.close()
    linked = paf.run_cycle(client, originator)
    assert linked["linked"] == 1
    assert paf.run_cycle(client, originator)["linked"] == 0
    event = paf.get_event(REQUEST["event_id"])
    assert event["status"] == "LINKED_TO_INJECTOR"
    assert event["pool_seeded_by_adapter"] is False
    assert counts()["ledger_entries"] == 0  # adapter wrote no credit
    text = json.dumps(linked) + db_dump() + caplog.text
    assert all(s not in text for s in SENTINELS)
    assert "fake-mercury-txn" not in json.dumps(event)  # hashed ref only


def test_returned_nsf_blocks_never_seeds_or_compensates(monkeypatch):
    client, originator = configure(monkeypatch)
    authorize()
    paf.run_cycle(client, originator, request=REQUEST)
    originator.status = "returned"
    originator.evidence = {"return_code": "R01"}
    out = paf.run_cycle(client, originator)
    assert (out["status"], out["reason"]) == ("blocked", "ach_returned")
    event = paf.get_event(REQUEST["event_id"])
    assert event["status"] == "RETURNED" and event["return_code"] == "R01"
    assert event["blocking"] is True
    assert counts()["ledger_entries"] == 0  # no seed, no compensation
    # Still blocked on the next cycle, until a human acknowledges.
    assert paf.run_cycle(client, originator)["reason"] == "ach_returned"
    with pytest.raises(paf.PlaidAuthFundingError):
        paf.acknowledge_return(REQUEST["event_id"])
    assert paf.acknowledge_return(REQUEST["event_id"],
                                  confirm=True)["acknowledged"]
    assert paf.run_cycle(client, originator)["status"] == "ok"
    assert counts()["ledger_entries"] == 0


def test_late_return_after_settlement_blocks(monkeypatch):
    client, originator = configure(monkeypatch)
    authorize()
    paf.run_cycle(client, originator, request=REQUEST)
    originator.status = "settled"
    paf.run_cycle(client, originator)
    originator.status = "reversed"
    out = paf.run_cycle(client, originator)  # settled stays pollable
    assert out["reason"] == "ach_returned"
    assert counts()["ledger_entries"] == 0


def test_webhook_verified_deduped_and_anomalies_block(monkeypatch):
    client, originator = configure(monkeypatch)
    authorize()
    paf.run_cycle(client, originator, request=REQUEST)
    assert paf.record_webhook("w1", REQUEST["event_id"],
                              "settled")["reason"] == "webhook_unverified"
    out = paf.record_webhook("w1", REQUEST["event_id"], "posted",
                             signature_verified=True, amount_cents=100)
    assert out["outcome"] == "posted"
    dup = paf.record_webhook("w1", REQUEST["event_id"], "settled",
                             signature_verified=True)
    assert dup["outcome"] == "duplicate_webhook"
    assert paf.get_event(REQUEST["event_id"])["status"] == "POSTED"
    bad = paf.apply_provider_status(REQUEST["event_id"], "settled",
                                    amount_cents=99)
    assert bad["outcome"] == "anomaly"
    assert paf.get_event(REQUEST["event_id"])["status"] == "POSTED"
    originator.status = "some_future_status"
    assert paf.run_cycle(client, originator)["reason"] == "ach_anomaly"
    assert counts()["ledger_entries"] == 0
