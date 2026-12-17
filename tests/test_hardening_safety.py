"""Hardening slice A, mock/unit only: no network, live Mercury,
Render, DigitalOcean, deployment, enabling or money anywhere here.

Fresh SUBMITTING and a page-cap-truncated reconciliation block at
once, money_safety is the one shared classification, production
without DATABASE_URL refuses SQLite, and the aggregator CLI says
0/1/2 in both its JSON and its exit code. Providers, stages and
Postgres are mocks; SQLite is tmp_path under the test-only escape
in conftest.py.
"""
import json
import os
import sys
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import db
import injector_automation as automation
import mercury
import money_safety
import pool_reconciliation
import worker_aggregator as wa
from test_injector_automation import client, deposit, env, feed, setup  # noqa: F401
from test_pool_rule_reconciliation import arm
from test_worker_aggregator import CLEAN, Harness


# --- pool reconciliation: fresh SUBMITTING, truncation --------------

def test_fresh_submitting_blocks_immediately_not_after_a_day(
        client, feed, monkeypatch):
    arm(client, monkeypatch)
    deposit(feed, "pool-fresh-submitting-1", 100.00)
    first = pool_reconciliation.reconcile_pool()
    assert first["clean"] is True and first["truncated"] is False
    assert automation.evaluate()["results"][0]["outcome"] == "queued"

    now = datetime.now(timezone.utc)
    conn = db.get_conn()
    conn.cursor().execute(
        "UPDATE mercury_transfer_jobs SET status = 'SUBMITTING', "
        "updated_at = ?", (now.isoformat(),))
    conn.commit(); conn.close()

    report = pool_reconciliation.reconcile_pool(now=now)  # age: zero
    submitting = [f for f in report["findings"]
                  if f["type"] == "submitting_transfer"]
    assert len(submitting) == 1
    assert submitting[0]["status"] == "SUBMITTING"
    assert submitting[0]["amount_cents"] == 10_000
    assert "stuck_transfer" not in {f["type"] for f in report["findings"]}
    assert report["clean"] is False and report["truncated"] is False
    assert money_safety.blocking_findings(report) == submitting
    assert feed.fake.calls == []  # flagged, never resent

    # QUEUED keeps its old behaviour: fresh is silent, old is stuck
    # (and nonblocking, because the worker is its remedy).
    conn = db.get_conn()
    conn.cursor().execute(
        "UPDATE mercury_transfer_jobs SET status = 'QUEUED', "
        "updated_at = ?", (now.isoformat(),))
    conn.commit(); conn.close()
    assert pool_reconciliation.reconcile_pool(now=now)["clean"] is True
    conn = db.get_conn()
    conn.cursor().execute(
        "UPDATE mercury_transfer_jobs SET "
        "updated_at = '2020-01-01T00:00:00+00:00'")
    conn.commit(); conn.close()
    old = pool_reconciliation.reconcile_pool(now=now)
    assert [f["type"] for f in old["findings"]] == ["stuck_transfer"]
    assert money_safety.blocking_findings(old) == []


def test_full_final_page_is_truncated_and_blocking(client, feed,
                                                    monkeypatch):
    setup(client, monkeypatch)
    audits = []
    monkeypatch.setattr(mercury, "audit",
                        lambda event, detail=None:
                        audits.append((event, detail)))
    monkeypatch.setenv("INJECTOR_PAGE_SIZE", "2")
    monkeypatch.setenv("INJECTOR_MAX_PAGES", "1")
    deposit(feed, "pool-truncated-a", 100.00)
    deposit(feed, "pool-truncated-b", 100.00)
    deposit(feed, "pool-truncated-c", 100.00)  # beyond the one page

    report = pool_reconciliation.reconcile_pool()
    assert report["truncated"] is True and report["clean"] is False
    truncated = [f for f in report["findings"]
                 if f["type"] == "reconciliation_truncated"]
    assert len(truncated) == 1  # the full account, not the empty one
    assert truncated[0]["pages_read"] == 1
    assert truncated[0]["page_size"] == 2
    assert truncated[0] in money_safety.blocking_findings(report)
    assert audits[-1][0] == "pool_reconciliation"
    assert audits[-1][1]["truncated"] is True
    assert "reconciliation_truncated" in audits[-1][1]["types"]
    # Hashed ref only, as everywhere else in the report.
    assert len(truncated[0]["ref"]) == 12

    # Room to finish: a full page then a partial one is complete.
    monkeypatch.setenv("INJECTOR_MAX_PAGES", "2")
    complete = pool_reconciliation.reconcile_pool()
    assert complete["truncated"] is False
    assert complete["clean"] is True and complete["findings"] == []
    assert audits[-1][1]["truncated"] is False
    assert feed.fake.calls == []


# --- money_safety ----------------------------------------------------

@pytest.mark.parametrize("finding", [
    {"type": "manual_seed_ignored"},
    {"type": "stuck_claim", "status": "CLAIMED"},
    {"type": "stuck_transfer", "status": "QUEUED"},
    {"type": "stuck_transfer", "status": "SUBMITTED"},
])
def test_only_the_known_exceptions_do_not_block(finding):
    assert money_safety.is_blocking(finding) is False
    assert money_safety.blocking_findings([finding]) == []
    assert money_safety.nonblocking_findings([finding]) == [finding]


@pytest.mark.parametrize("finding", [
    {"type": kind} for kind in sorted(money_safety.BLOCKING_FINDINGS)
] + [
    {"type": "submitting_transfer", "status": "SUBMITTING"},
    {"type": "stuck_transfer", "status": "SUBMITTING"},
    {"type": "stuck_transfer", "status": "UNKNOWN"},
    {"type": "stuck_transfer"},
    {"type": "some_future_finding"},
    {}, {"type": None}, "not-a-finding", None, 42,
])
def test_everything_else_and_the_unknown_block(finding):
    assert money_safety.is_blocking(finding) is True
    assert money_safety.blocking_findings([finding]) == [finding]


def test_report_shape_fails_closed():
    # Truncated blocks even if the findings list forgot to say so,
    # and is not duplicated when it did say so.
    assert money_safety.blocking_findings(
        {"findings": [], "clean": True, "truncated": True}) == \
        [{"type": "reconciliation_truncated"}]
    carried = {"type": "reconciliation_truncated", "ref": "a" * 12}
    assert money_safety.blocking_findings(
        {"findings": [carried], "clean": False, "truncated": True}) == \
        [carried]
    for bad in (None, "report", {}, {"findings": "none"},
                {"findings": [], "clean": False, "truncated": False}):
        assert money_safety.blocking_findings(bad) == \
            [{"type": "malformed_reconciliation"}]
    # Not clean only because of a known-safe finding: still safe.
    safe = {"findings": [{"type": "manual_seed_ignored"}],
            "clean": False, "truncated": False}
    assert money_safety.blocking_findings(safe) == []
    assert money_safety.nonblocking_findings(safe) == safe["findings"]
    assert money_safety.blocking_findings(
        {"findings": [], "clean": True, "truncated": False}) == []


def test_check_supplied_or_fresh_and_ensure(monkeypatch):
    supplied = {"findings": [{"type": "unknown_transfer"}],
                "clean": False, "truncated": False}
    report, blockers = money_safety.check_reconciliation(supplied)
    assert report is supplied and blockers == supplied["findings"]
    with pytest.raises(TypeError):
        money_safety.check_reconciliation(supplied, provider=object())
    with pytest.raises(money_safety.ReconciliationBlocked) as exc:
        money_safety.ensure_reconciliation_clear(supplied)
    assert exc.value.report is supplied
    assert exc.value.blockers == exc.value.blocking_findings == blockers
    assert exc.value.types == ["unknown_transfer"]

    # No report: the real reconcile_pool, imported lazily, with the
    # caller's kwargs. Mocked here, so nothing is read or credited.
    calls = []
    clean = {"findings": [], "clean": True, "truncated": False}
    monkeypatch.setattr(pool_reconciliation, "reconcile_pool",
                        lambda **kw: calls.append(kw) or clean)
    assert money_safety.check_reconciliation(provider="fake") == \
        (clean, [])
    assert calls == [{"provider": "fake"}]
    assert money_safety.ensure_reconciliation_clear(
        reconcile=lambda **kw: clean) is clean

    report, blockers = money_safety.check_reconciliation(
        reconcile=lambda **kw: "not-a-report")
    assert report["clean"] is False
    assert blockers == [{"type": "malformed_reconciliation"}]


def test_aggregator_uses_the_shared_classification():
    assert wa.BLOCKING_FINDINGS is money_safety.BLOCKING_FINDINGS
    assert wa.NONBLOCKING_FINDINGS is money_safety.NONBLOCKING_FINDINGS
    assert wa._is_blocking is money_safety.is_blocking
    assert {"submitting_transfer", "reconciliation_truncated"} <= \
        wa.BLOCKING_FINDINGS


# --- db: production without DATABASE_URL fails closed ---------------

def _production(monkeypatch, name, value):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.delenv("MERCURY_ENV", raising=False)
    monkeypatch.delenv("ENVIRONMENT", raising=False)
    monkeypatch.delenv("BLAZE_ALLOW_SQLITE_IN_PRODUCTION", raising=False)
    monkeypatch.setenv(name, value)


@pytest.mark.parametrize("name,value", [
    ("MERCURY_ENV", "production"), ("MERCURY_ENV", "Production"),
    ("ENVIRONMENT", "production"), ("ENVIRONMENT", " PRODUCTION "),
])
def test_production_missing_database_url_refuses_sqlite(monkeypatch,
                                                         name, value):
    _production(monkeypatch, name, value)
    assert db.production_deployment() is True
    with pytest.raises(db.DatabaseConfigError, match="DATABASE_URL"):
        db.get_conn()
    with pytest.raises(db.DatabaseConfigError):
        db.init_db()  # the one connection path, so init stops too
    monkeypatch.setenv("DATABASE_URL", "   ")  # blank is missing
    with pytest.raises(db.DatabaseConfigError):
        db.get_conn()
    for escape in ("1", "yes", "false", ""):  # only exactly true
        monkeypatch.delenv("DATABASE_URL", raising=False)
        monkeypatch.setenv("BLAZE_ALLOW_SQLITE_IN_PRODUCTION", escape)
        with pytest.raises(db.DatabaseConfigError):
            db.get_conn()


def test_test_only_escape_and_sandbox_still_use_sqlite(monkeypatch):
    _production(monkeypatch, "MERCURY_ENV", "production")
    monkeypatch.setenv("BLAZE_ALLOW_SQLITE_IN_PRODUCTION", "true")
    db.get_conn().close()
    monkeypatch.delenv("BLAZE_ALLOW_SQLITE_IN_PRODUCTION")
    monkeypatch.setenv("MERCURY_ENV", "sandbox")
    monkeypatch.delenv("ENVIRONMENT", raising=False)
    assert db.production_deployment() is False
    db.get_conn().close()


def test_production_with_database_url_uses_postgres(monkeypatch):
    _production(monkeypatch, "ENVIRONMENT", "production")
    monkeypatch.setenv("DATABASE_URL", "postgresql://mock-only/test")
    calls = []
    monkeypatch.setitem(sys.modules, "psycopg", SimpleNamespace(
        connect=lambda url, **kw: calls.append((url, kw)) or "mock-conn"))
    assert db.get_conn() == "mock-conn"  # mocked: no connection made
    assert calls == [("postgresql://mock-only/test",
                      {"connect_timeout": 10})]


# --- worker aggregator: truncated, exit codes, CLI JSON --------------

@pytest.mark.parametrize("report,code", [
    ({"status": "ok"}, 0), ({"status": "disabled"}, 0),
    ({"status": "ok", "audit": "recorded"}, 0),
    ({"status": "blocked"}, 1), ({"status": "skipped"}, 1),
    ({"status": "error"}, 2), ({"status": "some_future_status"}, 2),
    ({}, 2), (None, 2), ("ok", 2),
    ({"status": "ok", "audit": "error:RuntimeError"}, 2),
    ({"status": "blocked", "audit": "error:RuntimeError"}, 2),
    ({"status": "disabled", "audit": "error:RuntimeError"}, 2),
])
def test_exit_code_for(report, code):
    assert wa.exit_code_for(report) == code


def test_truncated_or_fresh_submitting_stops_the_money_stages(monkeypatch):
    h = Harness(monkeypatch)
    h.behaviour["reconciliation"] = {
        **CLEAN, "clean": False, "truncated": True,
        "findings": [{"type": "reconciliation_truncated",
                      "ref": "a" * 12, "pages_read": 1, "page_size": 2}]}
    report = wa.run_once()
    assert (report["status"], report["exit_code"]) == ("blocked", 1)
    assert report["stages"]["reconciliation"]["truncated"] is True
    assert report["blocking_findings"][0]["type"] == \
        "reconciliation_truncated"
    assert h.audits[-1][1]["reconciliation_truncated"] is True
    assert h.calls == ["plaid_auth_funding", "reconciliation",
                       "injector", "payer_injector"]

    # Truncated with an empty findings list blocks just the same.
    h.calls.clear()
    h.behaviour["reconciliation"] = {**CLEAN, "truncated": True}
    report = wa.run_once()
    assert (report["status"], report["exit_code"]) == ("blocked", 1)
    assert [f["type"] for f in report["blocking_findings"]] == \
        ["reconciliation_truncated"]
    assert h.calls == ["plaid_auth_funding", "reconciliation",
                       "injector", "payer_injector"]

    h.calls.clear()
    h.findings({"type": "submitting_transfer", "ref": "b" * 12,
                "status": "SUBMITTING", "amount_cents": 10_000})
    report = wa.run_once()
    assert (report["status"], report["exit_code"]) == ("blocked", 1)
    assert report["stages"]["reconciliation"]["truncated"] is False
    assert h.calls == ["plaid_auth_funding", "reconciliation",
                       "injector", "payer_injector"]


def test_run_once_exit_codes_and_audit_error(monkeypatch):
    h = Harness(monkeypatch)
    assert wa.run_once()["exit_code"] == 0  # ok, gates under it off

    def audit_fails(event, detail=None):
        raise RuntimeError("fake audit failure")

    monkeypatch.setattr(wa.mercury, "audit", audit_fails)
    report = wa.run_once()
    assert report["status"] == "ok"  # the cycle ran...
    assert report["audit"] == "error:RuntimeError"
    assert report["exit_code"] == 2  # ...but nobody can prove it

    monkeypatch.setattr(wa.mercury, "audit",
                        lambda event, detail=None: None)
    h.lock_available = False
    assert wa.run_once()["exit_code"] == 1  # skipped
    h.lock_available = True
    h.environment = "sandbox"
    assert wa.run_once()["exit_code"] == 1  # blocked
    monkeypatch.delenv("WORKER_AGGREGATOR_ENABLED")
    assert wa.run_once()["exit_code"] == 0  # disabled: a clean no-op


@pytest.mark.parametrize("report,code", [
    ({"status": "ok"}, 0), ({"status": "disabled"}, 0),
    ({"status": "blocked"}, 1), ({"status": "skipped"}, 1),
    ({"status": "error", "error_class": "RuntimeError"}, 2),
    ({"status": "ok", "audit": "error:RuntimeError"}, 2),
])
def test_cli_once_prints_json_with_exit_code(monkeypatch, capsys,
                                             report, code):
    monkeypatch.setattr(wa, "run_once", lambda: dict(report))
    assert wa.main(["--once"]) == code
    printed = json.loads(capsys.readouterr().out)
    assert printed["status"] == report["status"]
    assert printed["exit_code"] == code


def test_cli_once_unexpected_failure_is_json_and_two(monkeypatch, capsys):
    def boom():
        raise RuntimeError("fake failure with detail that stays out")

    monkeypatch.setattr(wa, "run_once", boom)
    assert wa.main(["--once"]) == 2
    out = capsys.readouterr().out
    printed = json.loads(out)
    assert printed == {"status": "error", "error_class": "RuntimeError",
                       "exit_code": 2}
    assert "stays out" not in out


def test_run_forever_reports_carry_exit_codes(capsys):
    statuses = iter([{"status": "disabled"}, {"status": "blocked"},
                     {"status": "ok", "audit": "error:RuntimeError"}])
    reports = wa.run_forever(60, max_cycles=3, sleep=lambda s: None,
                             cycle=lambda: next(statuses))
    assert [r["exit_code"] for r in reports] == [0, 1, 2]
    printed = [json.loads(line)
               for line in capsys.readouterr().out.splitlines()]
    assert [r["exit_code"] for r in printed] == [0, 1, 2]

    def boom():
        raise RuntimeError("fake cycle failure")

    reports = wa.run_forever(60, max_cycles=1, sleep=lambda s: None,
                             cycle=boom)
    assert reports[0]["status"] == "error"
    assert reports[0]["exit_code"] == 2
