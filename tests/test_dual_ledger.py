"""Mock-only dual-layer ledger tests. No network, no real money."""
import json, os, sys
import pytest
from fastapi.testclient import TestClient
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import db, injector, mercury, server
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


def sql(query, args=()):
    conn = db.get_conn(); cur = conn.cursor()
    cur.execute(query, args); rows = cur.fetchall()
    conn.commit(); conn.close(); return rows


def test_persisted_journal_same_transaction_and_sub_account(
        client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    feed.txns = [dep("deposit-dual-0001", 2.50)]; feed.fake.balance = 2.50
    injector.run_once()
    lines = sql("SELECT account_code, mercury_account_ref, debit_cents, "
                "credit_cents FROM journal_lines ORDER BY line_no")
    assert [(c, d, cr) for c, _, d, cr in lines] == [
        ("1010", 250, 0), ("4000", 0, 250)]  # debit = credit, persisted
    assert lines[0][1] == mercury.account_ref(SRC) and SRC not in str(lines)
    out = client.get("/v1/mercury/journal", headers=KEY).json()
    assert out["entries"][0]["lines"][0]["sub_account"] == \
        f"1010:{mercury.account_ref(SRC)}"
    # Rollback removes entry and lines together; unknown kind writes none.
    conn = db.get_conn(); db._begin(conn)
    db.insert_ledger_entry(conn.cursor(), "mercury_production", -100,
                           "MERCURY_PRODUCTION_QUEUED", "mercury:rolled-back")
    conn.rollback(); conn.close()
    with pytest.raises(db.LedgerCreditRefused):
        conn = db.get_conn()
        db.insert_ledger_entry(conn.cursor(), "mercury_production", -100,
                               "MADE_UP_KIND", "x:1")
    conn.close()
    assert len(entries()) == 1
    assert sql("SELECT COUNT(*) FROM journal_lines")[0][0] == 2
    # Sandbox dummy writers journal too, in dummy codes only.
    monkeypatch.delenv("MERCURY_ENV"); monkeypatch.delenv("MERCURY_PRODUCTION_ENABLED")
    db.fund_pool(500, "sandbox-dual-1")
    assert {r[0] for r in sql(
        "SELECT account_code FROM journal_lines "
        "WHERE ledger_account_id = 'pool_01'")} == {"9010", "9040"}


def test_backfill_zero_idempotent_and_unknown_reported(
        client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    assert db.backfill_journal_lines()["lines_inserted"] == 0  # $0 stays $0
    assert client.get("/v1/mercury/dual-ledger", headers=KEY).json()[
        "layer_1_native_balance"]["held_cents"] == 0
    # A pre-journal entry plus its tracking row, and an unknown kind.
    sql("INSERT INTO mercury_injections (transaction_id, environment, "
        "source_account_id, amount_cents, status, mercury_status, "
        "first_seen_at, updated_at) VALUES ('old-deposit-0001', "
        "'production', ?, 300, 'CREDITED', 'sent', 't', 't')", (SRC,))
    sql("INSERT INTO ledger_entries VALUES ('e1', 'mercury_production', "
        "300, 'MERCURY_INJECTION', 'injection:old-deposit-0001', 't1')")
    first = db.backfill_journal_lines()
    assert (first["entries_backfilled"], first["lines_inserted"]) == (1, 2)
    assert db.backfill_journal_lines()["lines_inserted"] == 0  # idempotent
    assert sql("SELECT mercury_account_ref FROM journal_lines "
               "WHERE line_no = 1")[0][0] == mercury.account_ref(SRC)
    sql("INSERT INTO ledger_entries VALUES ('e2', 'mercury_production', "
        "-7, 'LEGACY_UNKNOWN', 'legacy:1', 't2')")
    report = db.backfill_journal_lines()
    assert report["unknown_kinds"] == {"LEGACY_UNKNOWN": 1}
    out = client.get("/v1/mercury/journal", headers=KEY).json()
    assert out["balanced"] is False and out["entries_missing_lines"] == 1
    assert out["entries"][1]["lines"] == []  # never guessed
    assert out["entries"][1]["unknown_kind"] is True


def test_journal_pagination_sql_totals_loop_not_truncated(
        client, feed, monkeypatch):
    prod(monkeypatch); confirm(client)
    conn = db.get_conn(); cur = conn.cursor(); db._begin(conn)
    cur.executemany(
        "INSERT INTO ledger_entries VALUES (?, 'mercury_production', -1, "
        "'MERCURY_PRODUCTION_QUEUED', ?, ?)",
        [(f"e{i:05d}", f"bulk:{i:05d}", f"t{i:05d}") for i in range(2005)])
    conn.commit(); conn.close()
    page = client.get("/v1/mercury/journal?limit=2000", headers=KEY).json()
    assert page["entries_total"] == 2005 and page["next_offset"] == 2000
    assert page["total_debit_cents"] == page["total_credit_cents"] == 2005
    rest = client.get("/v1/mercury/journal?limit=2000&offset=2000",
                      headers=KEY).json()
    assert rest["entries_returned"] == 5 and rest["next_offset"] is None
    assert rest["balanced"] is True
    out = client.post("/v1/mercury/integration-loop/run-once",
                      headers=KEY).json()  # Mercury $0, drift $0
    assert out["journal"]["truncated"] is False
    assert out["journal"]["entries_total"] == 2005
    assert out["clean_cycle"] is True and out["money_moved"] is False
    assert out["dual_layers"]["layer_1_native_balance"]["held_cents"] == 0


def test_dual_status_tracking_masking_auth_and_migration(
        client, feed, monkeypatch):
    assert client.get("/v1/mercury/dual-ledger").status_code == 401
    assert client.get("/v1/mercury/dual-ledger/tracking").status_code == 401
    assert client.get("/v1/mercury/dual-ledger",
                      headers=KEY).status_code == 403  # sandbox
    prod(monkeypatch); confirm(client)
    feed.txns = [dep("deposit-track-0001", 2.50)]; feed.fake.balance = 2.50
    injector.run_once()
    mercury.create_job("dual-job-0001", 100)  # queued hold, moves nothing
    r = client.get("/v1/mercury/dual-ledger", headers=KEY)
    out = r.json()
    assert out["provider_calls"] == 0 and out["drift_cents"] is None
    layer1 = out["layer_1_native_balance"]
    assert layer1["held_cents"] == 250 and layer1["reserved_cents"] == 100
    assert layer1["journal"]["balanced"] is True
    assert layer1["journal"]["total_debit_cents"] == 350
    counts = out["layer_2_track_tracking"]["counts_by_source_and_status"]
    assert counts["mercury_injections"] == {"CREDITED": 1}
    assert counts["mercury_transfer_jobs"] == {"QUEUED": 1}
    assert out["orchestration"]["third_money_store"] is False
    t = client.get("/v1/mercury/dual-ledger/tracking?limit=1", headers=KEY)
    assert t.json()["records_total"] == 2 and t.json()["next_offset"] == 1
    everything = r.text + t.text + client.get(
        "/v1/mercury/dual-ledger/tracking", headers=KEY).text
    assert SRC not in everything and "deposit-track" not in everything
    assert "dual-job" not in everything  # masked IDs only
    mercury.init_mercury_db(); mercury.init_mercury_db()
    assert sql("SELECT COUNT(*) FROM schema_migrations "
               "WHERE version = 15")[0][0] == 1
    assert feed.request.calls == []
