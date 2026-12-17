"""Worker aggregator: orchestration only, every stage mocked.

No live call, database or real identifier anywhere here. The stages'
own exactly-once credits, claims, holds, gates and caps are covered
by their own suites; these tests prove the aggregator calls them in
order, at most once each per cycle, only while enabled and holding
the lock, and stops the money stage fail-closed.
"""
import json

import pytest

import mercury
import mercury_worker
import worker_aggregator as wa

CLEAN = {"backfilled_pool_seeds": 0, "settled_deposits_seen": 1,
         "findings": [], "clean": True, "transfers_sent": 0,
         "rules_enabled": 0}
SYNCED = {"injector_enabled": True, "configured": True,
          "enrolled_accounts": 2, "transactions_seen": 1,
          "intents_settled": 0, "drift_cents": 0, "truncated": False,
          "outcomes": {"unchanged": 1}, "transfers_enabled": False}
AUTOMATION_OFF = {"enabled": False, "evaluated": 0, "results": []}
TRANSFERS_OFF = {"transfers_enabled": False, "synced": [],
                 "processed": None, "reconciliation": {"items": 0}}
ACH_OFF = {"status": "skipped", "reason": "disabled", "enabled": False,
           "provider_calls": 0, "seeds": 0,
           "pool_seeded_by_adapter": False}
PAYER_OFF = {"status": "skipped", "reason": "disabled", "enabled": False,
             "new_actions": 0, "eligible_count": 0,
             "_eligible_action_keys": ()}


class Lock:
    def __init__(self):
        self.released = 0

    def release(self):
        self.released += 1


class Harness:
    """Mock stages; a behaviour may be a dict, an exception or a
    callable returning either, so a test can fail one cycle only."""

    def __init__(self, monkeypatch):
        self.calls = []
        self.kwargs = {}
        self.audits = []
        self.lock = Lock()
        self.lock_calls = 0
        self.lock_available = True
        self.environment = "production"
        self.behaviour = {"plaid_auth_funding": dict(ACH_OFF),
                          "reconciliation": dict(CLEAN),
                          "injector": dict(SYNCED),
                          "payer_injector": dict(PAYER_OFF),
                          "automation": dict(AUTOMATION_OFF),
                          "transfer_worker": dict(TRANSFERS_OFF)}
        monkeypatch.setenv("WORKER_AGGREGATOR_ENABLED", "true")
        monkeypatch.setattr(wa.mercury, "validate_environment",
                            lambda: self.environment)
        monkeypatch.setattr(wa.mercury, "audit",
                            lambda event, detail=None:
                            self.audits.append((event, detail)))
        monkeypatch.setattr(wa.injector, "_acquire_cycle_lock",
                            self._acquire)
        monkeypatch.setattr(wa.plaid_auth_funding, "run_cycle",
                            lambda **kw: self._stage(
                                "plaid_auth_funding", kw))
        monkeypatch.setattr(wa.pool_reconciliation, "reconcile_pool",
                            lambda **kw: self._stage("reconciliation", kw))
        monkeypatch.setattr(wa.injector, "run_once",
                            lambda **kw: self._stage("injector", kw))
        monkeypatch.setattr(wa.payer_injector, "run_cycle",
                            lambda **kw: self._stage("payer_injector", kw))
        monkeypatch.setattr(wa.injector_automation, "evaluate",
                            lambda **kw: self._stage("automation", kw))
        monkeypatch.setattr(wa.mercury_worker, "run_once",
                            lambda **kw: self._stage("transfer_worker", kw))

    def _acquire(self, key, name):
        self.lock_calls += 1
        assert (key, name) == (wa._LOCK, "worker-aggregator")
        return self.lock if self.lock_available else None

    def _stage(self, name, kwargs):
        self.calls.append(name)
        self.kwargs[name] = kwargs
        behaviour = self.behaviour[name]
        if callable(behaviour):
            behaviour = behaviour()
        if isinstance(behaviour, Exception):
            raise behaviour
        return behaviour

    def findings(self, *findings):
        self.behaviour["reconciliation"] = {
            **CLEAN, "findings": list(findings), "clean": not findings}


@pytest.fixture
def h(monkeypatch):
    return Harness(monkeypatch)


def test_off_by_default_runs_no_stage_lock_or_audit(h, monkeypatch):
    monkeypatch.delenv("WORKER_AGGREGATOR_ENABLED")
    assert wa.aggregator_enabled() is False
    for value in (None, "false", "1", "yes", ""):
        if value is not None:
            monkeypatch.setenv("WORKER_AGGREGATOR_ENABLED", value)
        report = wa.run_once()
        assert report["status"] == "disabled"
        assert report["stage_order"] == []
    assert h.calls == [] and h.lock_calls == 0 and h.audits == []


def test_sandbox_and_lock_contention_run_nothing(h):
    h.environment = "sandbox"
    report = wa.run_once()
    assert report["status"] == "blocked"
    assert report["block_reasons"] == ["production_only"]
    assert h.calls == [] and h.lock_calls == 0

    h.environment = "production"
    h.lock_available = False
    report = wa.run_once()
    assert report["status"] == "skipped"
    assert h.calls == [] and h.audits == [] and h.lock.released == 0


def test_stage_order_one_automation_and_handed_over_sync(h):
    report = wa.run_once()
    assert report["status"] == "ok"
    assert h.calls == ["plaid_auth_funding", "reconciliation",
                       "injector", "payer_injector", "automation",
                       "transfer_worker"]
    assert report["stages"]["plaid_auth_funding"]["status"] == "skipped"
    assert report["stage_order"] == h.calls
    # Automation is evaluated once, as its own stage, never inside
    # the Injector; the worker gets that sync instead of rerunning it.
    assert h.kwargs["injector"] == {"evaluate_automation": False}
    # Money stages are scoped to the pool rule and handed this
    # cycle's reconciliation report, never a second recon read.
    pool_rule = wa.injector_automation.POOL_RULE_ID
    assert h.kwargs["automation"] == {
        "rule_ids": (pool_rule,),
        "reconciliation_report": h.behaviour["reconciliation"]}
    assert h.kwargs["automation"]["reconciliation_report"] is \
        h.behaviour["reconciliation"]
    assert h.kwargs["transfer_worker"]["injector_summary"] is \
        h.behaviour["injector"]
    assert h.kwargs["transfer_worker"]["reconciliation_report"] is \
        h.behaviour["reconciliation"]
    assert h.kwargs["transfer_worker"]["rule_id"] == pool_rule
    assert h.kwargs["payer_injector"]["reconciliation_report"] is \
        h.behaviour["reconciliation"]
    assert h.kwargs["payer_injector"]["injector_summary"] is \
        h.behaviour["injector"]
    assert h.kwargs["transfer_worker"]["payer_action_keys"] == ()
    assert set(h.kwargs["transfer_worker"]) == {
        "injector_summary", "reconciliation_report", "rule_id",
        "payer_action_keys"}
    assert [event for event, _ in h.audits] == ["worker_aggregator_cycle"]
    assert report["audit"] == "recorded" and h.lock.released == 1


@pytest.mark.parametrize("finding", [
    {"type": kind, "ref": "abc123abc123"}
    for kind in sorted(wa.BLOCKING_FINDINGS)
] + [
    {"type": "stuck_transfer", "ref": "abc123abc123",
     "status": "SUBMITTING"},
    {"type": "stuck_transfer", "ref": "abc123abc123"},
    {"type": "some_future_finding", "ref": "abc123abc123"},
])
def test_blocking_findings_stop_automation_and_transfer(h, finding):
    h.findings(finding)
    report = wa.run_once()
    assert report["status"] == "blocked"
    assert report["money_stage_blocked"] is True
    assert report["block_reasons"] == ["reconciliation_blocking_findings"]
    # The read/credit sync still runs; no queueing, no transfer.
    assert h.calls == ["plaid_auth_funding", "reconciliation",
                       "injector", "payer_injector"]
    assert report["blocking_findings"][0]["type"] == finding["type"]
    assert h.lock.released == 1


def test_mismatch_and_unknown_are_blocking_by_name(h):
    h.findings({"type": "amount_mismatch", "ref": "a" * 12,
                "mercury_amount_cents": 100, "pool_amount_cents": 99},
               {"type": "unknown_transfer", "ref": "b" * 12,
                "amount_cents": 100})
    report = wa.run_once()
    assert {f["type"] for f in report["blocking_findings"]} == \
        {"amount_mismatch", "unknown_transfer"}
    assert "transfer_worker" not in h.calls


def test_nonblocking_findings_do_not_deadlock_the_cycle(h):
    # A manual seed never funds; a stuck claim is resumed by
    # automation; a stuck QUEUED/SUBMITTED job is the worker's job.
    h.findings({"type": "manual_seed_ignored", "ref": "a" * 12},
               {"type": "stuck_claim", "ref": "b" * 12,
                "rule_id": "fake-rule-id", "status": "CLAIMED"},
               {"type": "stuck_transfer", "ref": "c" * 12,
                "status": "QUEUED"},
               {"type": "stuck_transfer", "ref": "d" * 12,
                "status": "SUBMITTED"})
    report = wa.run_once()
    assert report["status"] == "ok"
    assert len(report["nonblocking_findings"]) == 4
    assert h.calls == list(wa._STAGES)


def test_duplicate_rerun_credits_queues_and_sends_nothing_twice(h):
    """Stateful exactly-once stage mocks: the second cycle sees the
    same deposit, claim and job, and every counter stays put."""
    state = {"seeds": 0, "claims": 0, "jobs": 0, "sends": 0}

    def reconcile():
        new = state["seeds"] == 0
        state["seeds"] = 1
        return {**CLEAN, "backfilled_pool_seeds": int(new)}

    def automation():
        new = state["claims"] == 0
        state["claims"] = state["jobs"] = 1
        return {"enabled": True, "evaluated": 1,
                "results": [{"rule_id": "fake-rule-id",
                             "outcome": "queued"}] if new else []}

    def worker():
        new = state["sends"] == 0
        state["sends"] = 1
        return {"transfers_enabled": True, "synced": [],
                 "processed": ({"idempotency_key": "fake-job-key",
                                "status": "SETTLED",
                                "amount_cents": 100} if new else None),
                 "reconciliation": {"items": 0}}

    h.behaviour.update(reconciliation=reconcile, automation=automation,
                       transfer_worker=worker)
    first, second = wa.run_once(), wa.run_once()
    assert state == {"seeds": 1, "claims": 1, "jobs": 1, "sends": 1}
    assert first["stages"]["reconciliation"]["backfilled_pool_seeds"] == 1
    assert second["stages"]["reconciliation"]["backfilled_pool_seeds"] == 0
    assert second["stages"]["automation"]["results"] == []
    assert second["stages"]["transfer_worker"]["processed"] is None
    # Each stage once per cycle, never twice inside one.
    assert h.calls == list(wa._STAGES) * 2
    assert h.lock.released == 2 and len(h.audits) == 2


def test_stage_failure_is_isolated_and_next_cycle_recovers(h):
    attempts = {"injector": 0}

    def flaky():
        attempts["injector"] += 1
        return (RuntimeError("fake read failure")
                if attempts["injector"] == 1 else dict(SYNCED))

    h.behaviour["injector"] = flaky
    failed = wa.run_once()
    assert failed["status"] == "error"
    assert failed["stages"]["injector"] == {
        "status": "error", "error_class": "RuntimeError"}
    assert failed["block_reasons"] == ["injector_error"]
    assert h.calls == ["plaid_auth_funding", "reconciliation", "injector"]  # no money stage
    assert h.lock.released == 1  # released, so recovery can run

    recovered = wa.run_once()
    assert recovered["status"] == "ok"
    assert h.calls[3:] == list(wa._STAGES)


@pytest.mark.parametrize("stage", ["reconciliation", "automation",
                                   "transfer_worker"])
def test_any_stage_exception_is_reported_not_raised(h, stage):
    h.behaviour[stage] = RuntimeError("fake failure")
    report = wa.run_once()
    assert report["status"] == "error"
    assert report["stages"][stage]["error_class"] == "RuntimeError"
    assert h.calls == list(wa._STAGES[:wa._STAGES.index(stage) + 1])
    assert h.lock.released == 1 and len(h.audits) == 1


@pytest.mark.parametrize("sync,reasons", [
    ({"skipped": True}, ["injector_skipped"]),
    ({"injector_enabled": False}, ["injector_disabled"]),
    ({"configured": False}, ["injector_unconfigured"]),
    ({"truncated": True}, ["injector_truncated"]),
    ({"outcomes": {"amount_mismatch": 1}},
     ["injector_blocking_outcomes"]),
    ({"outcomes": {"unknown_status": 1}},
     ["injector_blocking_outcomes"]),
])
def test_incomplete_or_mismatched_sync_blocks_money(h, sync, reasons):
    h.behaviour["injector"] = {**SYNCED, **sync}
    report = wa.run_once()
    assert report["status"] == "blocked"
    assert report["block_reasons"] == reasons
    assert h.calls == ["plaid_auth_funding", "reconciliation",
                       "injector", "payer_injector"]


@pytest.mark.parametrize("automation,reasons", [
    ({"enabled": True, "skipped": True, "evaluated": 0, "results": []},
     ["automation_skipped"]),
    ({"enabled": True, "evaluated": 1,
      "results": [{"rule_id": "fake-rule-id", "outcome": "error",
                   "error_class": "RuntimeError"}]},
     ["automation_rule_error"]),
])
def test_unfinished_automation_blocks_the_worker(h, automation, reasons):
    h.behaviour["automation"] = automation
    report = wa.run_once()
    assert report["status"] == "blocked"
    assert report["block_reasons"] == reasons
    assert "transfer_worker" not in h.calls


def test_existing_gates_off_are_respected(h, monkeypatch):
    # Aggregator on, everything under it off: the stages themselves
    # refuse, nothing queues or sends, and no gate is flipped here.
    monkeypatch.setenv("INJECTOR_AUTOMATION_ENABLED", "false")
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED", "false")
    report = wa.run_once()
    assert report["status"] == "ok"
    assert report["stages"]["automation"]["enabled"] is False
    assert report["stages"]["automation"]["results"] == []
    assert report["stages"]["transfer_worker"]["transfers_enabled"] is False
    assert report["stages"]["transfer_worker"]["processed"] is None
    import os
    assert os.environ["INJECTOR_AUTOMATION_ENABLED"] == "false"
    assert os.environ["MERCURY_TRANSFERS_ENABLED"] == "false"


def test_report_and_audit_carry_hashed_refs_only(h):
    h.findings({"type": "stuck_claim", "ref": "a" * 12,
                "rule_id": "fake-rule-full-id", "status": "CLAIMED"})
    h.behaviour["injector"] = {**SYNCED,
                               "source_account": "fake-account-full-id"}
    h.behaviour["transfer_worker"] = {
        "transfers_enabled": True, "synced": ["fake-job-full-key"],
        "processed": {"idempotency_key": "fake-job-full-key",
                      "status": "SETTLED", "amount_cents": 100,
                      "debit_transaction_id": "fake-debit-full-id",
                      "credit_transaction_id": "fake-credit-full-id"},
        "reconciliation": {"items": 1, "unknown_manual": 0}}
    report = wa.run_once()
    text = json.dumps(report) + json.dumps(h.audits)
    for full in ("fake-rule-full-id", "fake-account-full-id",
                 "fake-job-full-key", "fake-debit-full-id",
                 "fake-credit-full-id"):
        assert full not in text
    assert report["stages"]["transfer_worker"]["processed"]["status"] \
        == "SETTLED"


def test_worker_handed_a_summary_reruns_no_injector(monkeypatch):
    monkeypatch.setattr(mercury, "validate_environment",
                        lambda: "production")
    monkeypatch.setattr(mercury, "transfers_enabled", lambda: False)
    monkeypatch.setattr(mercury_worker, "_sweep_internal",
                        lambda: {"jobs": [], "metrics": {"items": 0}})
    monkeypatch.setattr(
        mercury_worker.injector, "run_once",
        lambda **kw: (_ for _ in ()).throw(AssertionError("rerun")))
    summary = dict(SYNCED)
    out = mercury_worker.run_once(injector_summary=summary)
    assert out["injector"] is summary and out["processed"] is None


def test_worker_default_still_injects_first(monkeypatch):
    monkeypatch.setattr(mercury, "validate_environment",
                        lambda: "production")
    monkeypatch.setattr(mercury, "is_production", lambda: True)
    monkeypatch.setattr(mercury, "transfers_enabled", lambda: False)
    monkeypatch.setattr(mercury_worker, "_sweep_internal",
                        lambda: {"jobs": [], "metrics": {"items": 0}})
    calls = []
    monkeypatch.setattr(mercury_worker.injector, "run_once",
                        lambda **kw: calls.append(kw) or dict(SYNCED))
    mercury_worker.run_once()
    assert calls == [{}]


@pytest.mark.parametrize("reason", ["originator_missing", "ach_returned",
                                    "ach_anomaly"])
def test_enabled_ach_without_originator_or_return_blocks_money(h, reason):
    # Plaid Auth/Balance alone move no money: enabled ACH funding
    # with no approved originator (or a returned ACH) stops the
    # money stages, while the read/credit sync still runs.
    h.behaviour["plaid_auth_funding"] = {
        "status": "blocked", "reason": reason, "enabled": True,
        "originator_configured": False, "seeds": 0,
        "pool_seeded_by_adapter": False,
        "event": {"event_ref": "fake-event-full-ref"}}
    report = wa.run_once()
    assert report["status"] == "blocked"
    assert report["block_reasons"] == ["plaid_auth_funding_" + reason]
    assert report["money_stage_blocked"] is True
    assert h.calls == ["plaid_auth_funding", "reconciliation",
                       "injector", "payer_injector"]
    assert "fake-event-full-ref" not in json.dumps(report)


def test_interval_default_floor_and_loop(monkeypatch):
    monkeypatch.delenv("WORKER_AGGREGATOR_INTERVAL_SECONDS",
                       raising=False)
    assert wa.interval_seconds() == 300
    monkeypatch.setenv("WORKER_AGGREGATOR_INTERVAL_SECONDS", "5")
    assert wa.interval_seconds() == 30
    sleeps = []
    reports = wa.run_forever(60, max_cycles=2, sleep=sleeps.append,
                             cycle=lambda: {"status": "disabled"})
    assert [r["status"] for r in reports] == ["disabled", "disabled"]
    assert sleeps == [60]


def test_payer_block_stops_money_and_raw_keys_never_leave(h):
    h.behaviour["payer_injector"] = {
        "status": "ok", "enabled": True, "new_actions": 1, "queued": 1,
        "eligible_count": 1, "_eligible_action_keys": ("payer-raw-key",)}
    report = wa.run_once()
    assert report["status"] == "ok"
    assert h.kwargs["transfer_worker"]["payer_action_keys"] == \
        ("payer-raw-key",)
    assert "payer-raw-key" not in json.dumps(report) + json.dumps(h.audits)

    h.calls.clear()
    h.behaviour["payer_injector"] = {
        "status": "blocked", "enabled": True, "unknown": 1,
        "block_reasons": ["payer_unknown"], "_eligible_action_keys": ()}
    report = wa.run_once()
    assert report["status"] == "blocked"
    assert report["block_reasons"] == ["payer_injector_payer_unknown"]
    assert "automation" not in h.calls
    assert "transfer_worker" not in h.calls
