"""liveliness.py: local audit/DB read only, stale-cycle detection.

Mock/local only: a tmp SQLite file with hand-written audit rows, no
provider module imported by liveliness, no network, no cycle run.
"""
import json
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

import liveliness

NOW = datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc)
_ENV = ("DATABASE_URL", "MERCURY_ENV", "ENVIRONMENT", "INJECTOR_ENABLED",
        "LIVELINESS_STALE_AFTER_SECONDS",
        "WORKER_AGGREGATOR_INTERVAL_SECONDS",
        *liveliness._GATES,
        "MERCURY_MAX_TRANSFER_CENTS", "MERCURY_DAILY_MAX_CENTS",
        "INJECTOR_AUTOMATION_MAX_CENTS",
        "INJECTOR_AUTOMATION_DAILY_MAX_CENTS", "MOVEMENT_MAX_CENTS",
        "MOVEMENT_DAILY_MAX_CENTS")


@pytest.fixture()
def local_db(tmp_path, monkeypatch):
    for name in _ENV:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("MERCURY_ENV", "production")
    monkeypatch.setenv("WORKER_AGGREGATOR_ENABLED", "true")
    path = tmp_path / "liveliness.db"
    monkeypatch.setenv("BLAZE_DB_PATH", str(path))
    conn = sqlite3.connect(path)
    conn.executescript(
        "CREATE TABLE mercury_audit_log (audit_id TEXT PRIMARY KEY,"
        " environment TEXT NOT NULL, event TEXT NOT NULL,"
        " detail TEXT NOT NULL, created_at TEXT NOT NULL);"
        "CREATE TABLE mercury_transfer_jobs (idempotency_key TEXT"
        " PRIMARY KEY, status TEXT NOT NULL);"
        "CREATE TABLE movement_orders (idempotency_key TEXT"
        " PRIMARY KEY, status TEXT NOT NULL);")
    conn.commit()
    conn.close()
    return path


def _cycle(path, *, age_seconds=60, status="ok", extra=None):
    detail = {"run_ref": "abc123", "status": status,
               "stage_order": ["reconciliation", "injector",
                               "automation", "transfer_worker"],
               "stage_statuses": {"reconciliation": "ok"},
               "block_reasons": [], "transfers_enabled": False,
               **(extra or {})}
    conn = sqlite3.connect(path)
    conn.execute(
        "INSERT INTO mercury_audit_log VALUES (?, ?, ?, ?, ?)",
        (f"audit-{age_seconds}-{status}", "production",
         "worker_aggregator_cycle", json.dumps(detail),
         (NOW - timedelta(seconds=age_seconds)).isoformat()))
    conn.commit()
    conn.close()


def _row(path, table, key, status):
    conn = sqlite3.connect(path)
    conn.execute(f"INSERT INTO {table} VALUES (?, ?)", (key, status))
    conn.commit()
    conn.close()


def test_recent_ok_cycle_is_live_with_money_gates_off(local_db):
    _cycle(local_db)
    out = liveliness.report(now=NOW)
    assert out["status"] == "live" and out["live"] is True
    assert out["reasons"] == []
    assert out["gates"]["MERCURY_TRANSFERS_ENABLED"] is False
    assert out["gates"]["INJECTOR_AUTOMATION_ENABLED"] is False
    assert out["gates"]["INJECTOR_ENABLED"] is True  # read-only default
    assert set(out["caps_cents"].values()) == {100}  # $1 production
    assert out["database"] == {"configured": False, "kind": "sqlite"}
    assert out["last_worker_aggregator_cycle"]["age_seconds"] == 60
    assert out["stale_after_seconds"] == 900


def test_never_ran_disabled_and_not_ok_are_blocked(local_db, monkeypatch):
    out = liveliness.report(now=NOW)
    assert out["status"] == "blocked" and out["reasons"] == ["never_ran"]
    _cycle(local_db, status="blocked")
    monkeypatch.setenv("WORKER_AGGREGATOR_ENABLED", "false")
    out = liveliness.report(now=NOW)
    assert out["status"] == "blocked"
    assert out["reasons"] == ["worker_aggregator_disabled",
                              "last_cycle_not_ok"]


def test_stale_threshold_default_env_and_override(local_db, monkeypatch):
    _cycle(local_db, age_seconds=901)
    out = liveliness.report(now=NOW)
    assert out["status"] == "stale" and out["reasons"] == ["stale_cycle"]
    monkeypatch.setenv("LIVELINESS_STALE_AFTER_SECONDS", "3600")
    assert liveliness.report(now=NOW)["status"] == "live"
    assert liveliness.report(now=NOW, stale_after=60)["status"] == "stale"
    with pytest.raises(liveliness.LivelinessError):
        liveliness.report(now=NOW, stale_after=0)


def test_submitting_and_unknown_counts_block_without_identifiers(local_db):
    _cycle(local_db)
    _row(local_db, "mercury_transfer_jobs", "job-secret-key", "UNKNOWN")
    _row(local_db, "mercury_transfer_jobs", "job-2", "SETTLED")
    _row(local_db, "movement_orders", "order-1", "SUBMITTING")
    out = liveliness.report(now=NOW)
    assert out["status"] == "blocked"
    assert out["blocking_row_counts"] == {
        "mercury_transfer_jobs": {"SUBMITTING": 0, "UNKNOWN": 1},
        "movement_orders": {"SUBMITTING": 1, "UNKNOWN": 0},
        "payer_payouts": None}
    assert "job-secret-key" not in json.dumps(out)


def test_audit_whitelist_and_no_secrets_in_report(local_db, monkeypatch):
    monkeypatch.setenv("MERCURY_PRODUCTION_TOKEN", "token-must-not-appear")
    _cycle(local_db, extra={"account_id": "acct-must-not-appear",
                            "detail": "free text must not appear"})
    text = json.dumps(liveliness.report(now=NOW))
    assert "must-not-appear" not in text
    assert "free text" not in text


def test_read_only_no_rows_written(local_db):
    _cycle(local_db)
    before = local_db.read_bytes()
    liveliness.report(now=NOW)
    assert local_db.read_bytes() == before


def test_cli_exit_codes(local_db, monkeypatch, capsys):
    # Real clock in the CLI: write a cycle that is fresh right now.
    conn = sqlite3.connect(local_db)
    conn.execute(
        "INSERT INTO mercury_audit_log VALUES (?, ?, ?, ?, ?)",
        ("a1", "production", "worker_aggregator_cycle",
         json.dumps({"status": "ok"}),
         datetime.now(timezone.utc).isoformat()))
    conn.commit(); conn.close()
    assert liveliness.main([]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "live"
    monkeypatch.setenv("WORKER_AGGREGATOR_ENABLED", "false")
    assert liveliness.main([]) == 1
    capsys.readouterr()
    monkeypatch.setenv("LIVELINESS_STALE_AFTER_SECONDS", "not-a-number")
    assert liveliness.main([]) == 2
    assert json.loads(capsys.readouterr().out)["status"] == "error"


def test_missing_database_and_production_without_url_are_errors(
        tmp_path, monkeypatch):
    for name in _ENV:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path / "absent.db"))
    with pytest.raises(liveliness.LivelinessError):
        liveliness.report(now=NOW)
    assert not (tmp_path / "absent.db").exists()  # creates nothing
    monkeypatch.setenv("MERCURY_ENV", "production")
    monkeypatch.delenv("BLAZE_ALLOW_SQLITE_IN_PRODUCTION", raising=False)
    assert liveliness.main([]) == 2
