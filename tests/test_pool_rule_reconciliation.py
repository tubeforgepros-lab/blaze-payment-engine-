"""Mock-only disabled pool rule + reconciliation. No network/live money."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import db, injector, injector_automation as automation, mercury
import pool_reconciliation
from test_mercury import SRC, DST
from test_injector import dep, entries
from test_injector_automation import env, client, feed, setup, deposit, rows, ref  # noqa: F401


def caps(monkeypatch, cents="2000000"):
    for n in ("MERCURY_MAX_TRANSFER_CENTS", "MERCURY_DAILY_MAX_CENTS",
              "INJECTOR_AUTOMATION_MAX_CENTS",
              "INJECTOR_AUTOMATION_DAILY_MAX_CENTS"):
        monkeypatch.setenv(n, cents)


def configure(client, monkeypatch):
    setup(client, monkeypatch); caps(monkeypatch)
    monkeypatch.setenv(automation.POOL_RULE_SOURCE_REF_ENV, ref(SRC))
    monkeypatch.setenv(automation.POOL_RULE_DESTINATION_REF_ENV, ref(DST))


def arm(client, monkeypatch):
    configure(client, monkeypatch)
    assert automation.bootstrap_pool_rule()["created"] is True
    automation.enable_rule(automation.POOL_RULE_ID, confirm=True)
    monkeypatch.setenv("INJECTOR_AUTOMATION_ENABLED", "true")
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "true")


def test_missing_env_noop_and_bootstrap_disabled_idempotent(client, feed, monkeypatch):
    setup(client, monkeypatch)
    assert automation.bootstrap_pool_rule() == {
        "configured": False, "created": False, "enabled": False}
    assert automation.list_rules() == []
    monkeypatch.setenv(automation.POOL_RULE_SOURCE_REF_ENV, ref(SRC))
    monkeypatch.setenv(automation.POOL_RULE_DESTINATION_REF_ENV, ref(DST))
    first = automation.bootstrap_pool_rule()
    second = automation.bootstrap_pool_rule()
    assert first["created"] is True and second["created"] is False
    r = first["rule"]
    assert r["enabled"] is False and r["exact_trigger_amount"] is True
    assert (r["min_trigger_cents"], r["max_trigger_cents"],
            r["rule_daily_max_cents"]) == (10_000, 1_000_000, 1_000_000)
    assert automation.automation_enabled() is False
    assert mercury.transfers_enabled() is False
    deposit(feed, "pool-disabled-1", 100.00)
    injector.run_once()
    assert automation.list_events() == [] and rows("mercury_transfer_jobs") == 0


def test_boundaries_exact_once_and_over_max_refused_not_clipped(client, feed, monkeypatch):
    arm(client, monkeypatch)
    deposit(feed, "pool-a-small", 99.99)
    deposit(feed, "pool-b-over", 10000.01)
    deposit(feed, "pool-c-exact", 100.00)
    injector.run_once()
    e = automation.list_events()
    assert len(e) == 1 and e[0]["amount_cents"] == 10_000
    assert rows("mercury_transfer_jobs") == 1
    for _ in range(3):
        injector.run_once(); automation.evaluate()
    assert len(automation.list_events()) == 1
    assert rows("mercury_injections") == 3 and len(entries()) == 4  # 3 seeds + queue


def test_ten_thousand_exact(client, feed, monkeypatch):
    arm(client, monkeypatch)
    deposit(feed, "pool-max-1", 10000.00)
    injector.run_once()
    assert automation.list_events()[0]["amount_cents"] == 1_000_000


def test_rule_daily_cap(client, feed, monkeypatch):
    arm(client, monkeypatch)
    deposit(feed, "pool-a-day", 6000.00)
    deposit(feed, "pool-b-day", 5000.00)
    injector.run_once()
    out = automation.evaluate()
    assert len(automation.list_events()) == 1
    assert out["results"][0]["outcome"] == "blocked"
    assert "daily cap" in out["results"][0]["detail"]


def test_insufficient_pool_and_manual_seed_never_triggers(client, feed, monkeypatch):
    arm(client, monkeypatch)
    conn = db.get_conn()
    conn.cursor().execute(db.q(
        "INSERT INTO ledger_entries (entry_id, account_id, amount_cents, "
        "kind, reference, created_at) VALUES (?, ?, ?, ?, ?, ?)"),
        ("manual-test-entry", "mercury_production", 999_999,
         "MANUAL_SEED", "manual:test", db._now()))
    conn.commit(); conn.close()
    assert automation.evaluate()["results"] == []
    deposit(feed, "pool-short-1", 100.00)
    feed.txns.append(dep("pool-out-1", -50.00))
    feed.fake.balance = round(feed.fake.balance - 50.00, 2)
    injector.run_once()
    assert automation.list_events() == [] and rows("mercury_transfer_jobs") == 0
    report = pool_reconciliation.reconcile_pool()
    assert "manual_seed_ignored" in {f["type"] for f in report["findings"]}


def test_reconciliation_backfill_rerun_mismatch_missing_unknown_stuck(client, feed, monkeypatch):
    arm(client, monkeypatch)
    deposit(feed, "pool-recon-1", 100.00)
    report = pool_reconciliation.reconcile_pool()
    assert report["backfilled_pool_seeds"] == 1 and report["clean"] is True
    assert pool_reconciliation.reconcile_pool()["backfilled_pool_seeds"] == 0
    assert rows("mercury_injections") == 1
    # Rule was armed before the seed; queue it, then make outcome UNKNOWN.
    assert automation.evaluate()["results"][0]["outcome"] == "queued"
    conn = db.get_conn()
    conn.cursor().execute("UPDATE mercury_transfer_jobs SET status='UNKNOWN'")
    conn.commit(); conn.close()
    feed.txns = [dep("pool-recon-1", 101.00), dep("pool-recon-1", 101.00)]
    types = {f["type"] for f in pool_reconciliation.reconcile_pool()["findings"]}
    assert {"amount_mismatch", "duplicate_in_feed", "unknown_transfer"} <= types
    feed.txns = []
    report = pool_reconciliation.reconcile_pool()
    assert "missing_at_mercury" in {f["type"] for f in report["findings"]}
    assert report["transfers_sent"] == 0 and report["rules_enabled"] == 0
    conn = db.get_conn()
    conn.cursor().execute(
        "UPDATE mercury_transfer_jobs SET status='QUEUED', "
        "updated_at='2020-01-01T00:00:00+00:00'")
    conn.commit(); conn.close()
    assert "stuck_transfer" in {
        f["type"] for f in pool_reconciliation.reconcile_pool()["findings"]}
    assert feed.fake.calls == []  # reconciliation never sends
