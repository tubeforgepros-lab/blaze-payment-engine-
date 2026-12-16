"""One default-off worker cycle over Blaze's existing Mercury pieces.

This module is an orchestrator, not a money rail. It creates no
ledger entry, rule, job or transfer of its own, calls no provider
directly, enables no gate, and changes no cap. One enabled cycle is,
in this exact order:

1. ``pool_reconciliation.reconcile_pool`` -- Mercury evidence vs the
   pool; a missing settled seed is backfilled only through the
   Injector's existing once-only credit authority, everything else
   is flagged. Manual/simulated seeds are reported and never fund.
2. ``injector.run_once(evaluate_automation=False)`` -- the existing
   read/credit sync, with automation deliberately NOT evaluated
   inside it, so step 3 is the one automation evaluation.
3. ``injector_automation.evaluate`` -- bootstraps the pool rule
   DISABLED if its opaque refs are configured, then honours
   INJECTOR_AUTOMATION_ENABLED (false by default), each rule's own
   enabled flag, rail gates and caps exactly as it already does.
4. ``mercury_worker.run_once(injector_summary=...)`` -- the existing
   internal-transfer worker, handed step 2's summary so it does not
   run a second Injector/automation cycle inside itself. It still
   sweeps open jobs, honours MERCURY_TRANSFERS_ENABLED and every
   cap/enrollment/real-balance/pool check, and sends at most the
   one job it would have sent anyway.
5. One aggregated audit row and status report: counts, statuses and
   hashed refs only -- never a full account, transaction, job or
   rule identifier, and never a stage's free-text detail.

Kill switch: WORKER_AGGREGATOR_ENABLED, false by default. While it
is not exactly "true", no lock is taken, no stage runs and nothing
is audited. Production only, because every stage under it is.
One cycle at a time across processes, reusing the Injector's cycle
lock primitive (Postgres session advisory lock, SQLite flock) under
its own key; a losing caller skips, and the stages' own locks,
idempotency keys and exactly-once claims make a rerun safe.

Fail-closed stage isolation. Money stages are automation queueing
and the transfer worker; both are skipped for the whole cycle when
reconciliation reports a blocking finding, and the transfer worker
is also skipped when a stage before it fails or cannot prove a
current, complete sync. Blocking reconciliation findings are every
mismatch (amount/account/direction/status, claim and job amounts),
unknown_transfer (UNKNOWN is manual-only, never resent or worked
around), malformed_transaction, duplicate_in_feed,
duplicate_pool_seed, missing_at_mercury, claim_missing_pool_seed,
queued_claim_missing_job, a stuck SUBMITTING transfer (an ambiguous
in-flight write), a stuck transfer with no recognised status, and
any finding type this module does not recognise. Exactly three
things do not block, because blocking them would deadlock the very
cycle that remedies them or punish money that was never counted:
manual_seed_ignored (never funding, by construction), stuck_claim
(automation resumes the same exactly-once claim) and a stuck QUEUED
or SUBMITTED transfer (the worker claims or polls it, under every
existing gate and check). Injector mismatch/malformed/unknown-status
outcomes, a skipped, disabled, unconfigured or truncated Injector
cycle, a skipped automation evaluation and any automation rule
error likewise stop the money stage for that cycle. A stage
exception is reported by class only, downstream money does not run,
the lock is released, and the next cycle is the recovery path --
nothing here retries a write blindly.

CLI only, deliberately: no server endpoint, so this adds no new
HTTP surface. ``python worker_aggregator.py --once`` for cron, or
``--interval`` seconds (default WORKER_AGGREGATOR_INTERVAL_SECONDS,
300, minimum 30) for a worker. Both are no-ops while disabled.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import time
import uuid
from datetime import datetime, timezone

import injector
import injector_automation
import mercury
import mercury_worker
import pool_reconciliation

logger = logging.getLogger("blaze.worker_aggregator")

_LOCK = 727278  # Postgres advisory lock key, one aggregator cycle
_STAGES = ("reconciliation", "injector", "automation",
           "transfer_worker")

# Reconciliation finding types that stop the money stages. Anything
# unrecognised blocks too; see _is_blocking for the three exceptions.
BLOCKING_FINDINGS = frozenset({
    "amount_mismatch", "account_mismatch", "direction_mismatch",
    "status_mismatch", "claim_amount_mismatch", "job_amount_mismatch",
    "unknown_transfer", "malformed_transaction", "duplicate_in_feed",
    "duplicate_pool_seed", "missing_at_mercury",
    "claim_missing_pool_seed", "queued_claim_missing_job",
})
NONBLOCKING_FINDINGS = frozenset({"manual_seed_ignored", "stuck_claim"})
# The same integrity signals, if the Injector sync sees them first.
BLOCKING_INJECTOR_OUTCOMES = frozenset({
    "amount_mismatch", "account_mismatch", "direction_mismatch",
    "status_mismatch", "malformed_transaction", "unknown_status",
})


def aggregator_enabled() -> bool:
    return ((os.getenv("WORKER_AGGREGATOR_ENABLED") or "")
            .strip().lower() == "true")


def interval_seconds() -> int:
    return max(30, mercury._positive_env(
        "WORKER_AGGREGATOR_INTERVAL_SECONDS", 300))


def _ref(value) -> str:
    return hashlib.sha256(
        f"blaze-worker-aggregator:{value}".encode()).hexdigest()[:12]


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _is_blocking(finding) -> bool:
    if not isinstance(finding, dict):
        return True
    kind = finding.get("type")
    if kind in NONBLOCKING_FINDINGS:
        return False
    if kind == "stuck_transfer":
        # QUEUED/SUBMITTED are what the worker is for; SUBMITTING is
        # an ambiguous in-flight write, and no status proves nothing.
        return finding.get("status") not in (mercury.QUEUED,
                                             mercury.SUBMITTED)
    return True  # BLOCKING_FINDINGS, and anything unrecognised


def _finding_summary(finding) -> dict:
    if not isinstance(finding, dict):
        return {"type": "malformed_finding"}
    allowed = ("type", "ref", "status", "count", "amount_cents",
                "mercury_amount_cents", "pool_amount_cents",
                "claim_amount_cents", "job_amount_cents")
    out = {k: finding[k] for k in allowed if k in finding}
    if finding.get("rule_id"):
        out["rule_ref"] = _ref(finding["rule_id"])
    return out


def _counts(values) -> dict:
    out = {}
    for value in values:
        out[value] = out.get(value, 0) + 1
    return out


def _injector_summary(report: dict) -> dict:
    outcomes = report.get("outcomes")
    return {
        "injector_enabled": report.get("injector_enabled"),
        "configured": report.get("configured"),
        "skipped": bool(report.get("skipped")),
        "truncated": bool(report.get("truncated")),
        "enrolled_accounts": report.get("enrolled_accounts"),
        "transactions_seen": report.get("transactions_seen"),
        "intents_settled": report.get("intents_settled"),
        "drift_cents": report.get("drift_cents"),
        "outcomes": ({str(k): int(v) for k, v in outcomes.items()}
                     if isinstance(outcomes, dict) else {}),
        "transfers_enabled": report.get("transfers_enabled"),
    }


def _automation_summary(report: dict) -> dict:
    results = report.get("results") or []
    rows = []
    for row in results:
        if not isinstance(row, dict):
            continue
        item = {"outcome": row.get("outcome")}
        if row.get("rule_id"):
            item["rule_ref"] = _ref(row["rule_id"])
        if row.get("error_class"):
            item["error_class"] = row["error_class"]
        rows.append(item)
    return {"enabled": report.get("enabled"),
            "evaluated": report.get("evaluated", 0),
            "skipped": bool(report.get("skipped")),
            "results": rows,
            "outcomes": _counts(r["outcome"] for r in rows),
            "transfers_enabled": report.get("transfers_enabled")}


def _worker_summary(report: dict) -> dict:
    synced = report.get("synced") or []
    processed = report.get("processed")
    recon = report.get("reconciliation")
    return {
        "transfers_enabled": report.get("transfers_enabled"),
        "synced": len(synced),
        "synced_refs": [_ref(key) for key in synced],
        # The job dict carries full leg IDs; none of it leaves here.
        "processed": ({"ref": _ref(processed.get("idempotency_key")),
                       "status": processed.get("status"),
                       "amount_cents": processed.get("amount_cents")}
                      if isinstance(processed, dict) else None),
        "reconciliation_counts": (
            {k: v for k, v in recon.items()
             if isinstance(v, (int, float)) and not isinstance(v, bool)}
            if isinstance(recon, dict) else {}),
    }


def run_once() -> dict:
    """One aggregator cycle. Disabled, sandbox and lock-losing calls
    run zero stages; see the module docstring for the blocking rules."""
    base = {"enabled": aggregator_enabled(), "run_ref": _ref(uuid.uuid4()),
            "started_at": _now(), "stage_order": [],
            "stages": {name: {"status": "skipped"} for name in _STAGES},
            "blocking_findings": [], "nonblocking_findings": [],
            "block_reasons": [], "money_stage_blocked": False}
    if not base["enabled"]:
        return {**base, "status": "disabled", "finished_at": _now(),
                "detail": "WORKER_AGGREGATOR_ENABLED is not true; no "
                          "lock, no stage, no audit, nothing moved."}
    try:
        environment = mercury.validate_environment()
    except Exception as exc:
        return {**base, "status": "error", "finished_at": _now(),
                "error_class": type(exc).__name__,
                "detail": "Environment refused; no stage ran."}
    if environment != "production":
        return {**base, "status": "blocked", "finished_at": _now(),
                "block_reasons": ["production_only"],
                "money_stage_blocked": True,
                "detail": "Production only; sandbox dummy money never "
                          "enters this cycle. No stage ran."}
    lock = injector._acquire_cycle_lock(_LOCK, "worker-aggregator")
    if lock is None:
        return {**base, "status": "skipped", "finished_at": _now(),
                "detail": "Another aggregator cycle holds the lock; "
                          "skipped, no stage ran twice."}

    report = {**base, "status": "ok"}
    stages, reasons = report["stages"], report["block_reasons"]

    def run(name, call, summarise):
        """One stage, isolated: (raw report or None, ok). An exception
        or a non-dict report is an error by class, never a crash."""
        report["stage_order"].append(name)
        started = time.monotonic()
        try:
            raw = call()
            if not isinstance(raw, dict):
                raise TypeError(f"{name} returned no report dict")
            summary = summarise(raw)
        except Exception as exc:
            logger.exception("Worker aggregator stage %s failed", name)
            stages[name] = {"status": "error",
                            "error_class": type(exc).__name__}
            reasons.append(f"{name}_error")
            report["status"] = "error"
            return None
        stages[name] = {"status": "ok",
                        "elapsed_seconds": round(
                            time.monotonic() - started, 3),
                        **summary}
        return raw

    try:
        recon = run("reconciliation", pool_reconciliation.reconcile_pool,
                    lambda r: {
                        "backfilled_pool_seeds": r.get("backfilled_pool_seeds"),
                        "settled_deposits_seen": r.get("settled_deposits_seen"),
                        "clean": r.get("clean"),
                        "findings": len(r.get("findings") or []),
                        "finding_types": _counts(
                            f.get("type") if isinstance(f, dict)
                            else "malformed_finding"
                            for f in r.get("findings") or [])})
        if recon is not None:
            findings = recon.get("findings")
            if not isinstance(findings, list):
                stages["reconciliation"]["status"] = "error"
                reasons.append("reconciliation_error")
                report["status"] = "error"
                recon = None
            else:
                report["blocking_findings"] = [
                    _finding_summary(f) for f in findings if _is_blocking(f)]
                report["nonblocking_findings"] = [
                    _finding_summary(f) for f in findings
                    if not _is_blocking(f)]
                if report["blocking_findings"]:
                    reasons.append("reconciliation_blocking_findings")

        injected = None
        if recon is not None:
            # Read/credit sync runs even on blocking findings -- it
            # moves no money out and credits only settled evidence --
            # but automation is not evaluated inside it.
            injected = run(
                "injector",
                lambda: injector.run_once(evaluate_automation=False),
                _injector_summary)
            if injected is not None:
                outcomes = injected.get("outcomes") or {}
                if injected.get("skipped"):
                    reasons.append("injector_skipped")
                if injected.get("injector_enabled") is False:
                    reasons.append("injector_disabled")
                if injected.get("configured") is False:
                    reasons.append("injector_unconfigured")
                if injected.get("truncated"):
                    reasons.append("injector_truncated")
                if any(isinstance(outcomes, dict)
                       and outcomes.get(kind) for kind in
                       BLOCKING_INJECTOR_OUTCOMES):
                    reasons.append("injector_blocking_outcomes")

        if injected is not None and not reasons:
            automation = run("automation", injector_automation.evaluate,
                             _automation_summary)
            if automation is not None:
                if automation.get("skipped"):
                    stages["automation"]["status"] = "skipped"
                    reasons.append("automation_skipped")
                elif any(isinstance(r, dict) and r.get("outcome") == "error"
                         for r in automation.get("results") or []):
                    reasons.append("automation_rule_error")
            if not reasons:
                run("transfer_worker",
                    lambda: mercury_worker.run_once(
                        injector_summary=injected),
                    _worker_summary)

        report["money_stage_blocked"] = (
            stages["transfer_worker"]["status"] == "skipped")
        if reasons and report["status"] == "ok":
            report["status"] = "blocked"
        report["finished_at"] = _now()
        report["detail"] = (
            "Existing stages only, in order, under every existing "
            "gate and cap; blocking findings or a stage failure stop "
            "the money stage for this cycle and the next cycle is the "
            "recovery path. UNKNOWN stays manual-only.")
        try:
            mercury.audit("worker_aggregator_cycle", {
                "run_ref": report["run_ref"], "status": report["status"],
                "stage_order": report["stage_order"],
                "stage_statuses": {n: stages[n]["status"] for n in _STAGES},
                "block_reasons": reasons,
                "blocking_types": sorted({
                    str(f.get("type")) for f in report["blocking_findings"]}),
                "nonblocking_types": sorted({
                    str(f.get("type"))
                    for f in report["nonblocking_findings"]}),
                "backfilled_pool_seeds": stages["reconciliation"].get(
                    "backfilled_pool_seeds"),
                "automation_outcomes": stages["automation"].get(
                    "outcomes", {}),
                "transfers_enabled": stages["transfer_worker"].get(
                    "transfers_enabled"),
                "processed_status": (stages["transfer_worker"].get(
                    "processed") or {}).get("status")})
            report["audit"] = "recorded"
        except Exception as exc:  # audit must never mask the cycle
            logger.exception("Worker aggregator audit failed")
            report["audit"] = f"error:{type(exc).__name__}"
        logger.info("worker_aggregator_cycle %s", json.dumps({
            "run_ref": report["run_ref"], "status": report["status"],
            "stage_order": report["stage_order"],
            "block_reasons": reasons,
            "blocking_refs": [f.get("ref")
                              for f in report["blocking_findings"]]},
            sort_keys=True))
        return report
    finally:
        lock.release()


def run_forever(interval=None, *, max_cycles=None, sleep=time.sleep,
                cycle=None) -> list[dict]:
    """Interval loop that survives a cycle error. Disabled cycles are
    cheap no-ops, so a worker left running stays off until its env
    is changed and it restarts."""
    interval = interval_seconds() if interval is None else max(30, interval)
    cycle = run_once if cycle is None else cycle
    reports = []
    while max_cycles is None or len(reports) < max_cycles:
        try:
            report = cycle()
        except Exception as exc:
            logger.exception("Worker aggregator cycle failed")
            report = {"status": "error", "error_class": type(exc).__name__}
        reports.append(report)
        print(json.dumps(report, default=str, sort_keys=True))
        if max_cycles is not None and len(reports) >= max_cycles:
            break
        sleep(interval)
    return reports


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true",
                        help="one aggregator cycle, then exit (cron)")
    parser.add_argument("--interval", type=int, default=None,
                        help="seconds between cycles (default "
                             "WORKER_AGGREGATOR_INTERVAL_SECONDS or 300, "
                             "minimum 30)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    if args.once:
        print(json.dumps(run_once(), default=str, sort_keys=True))
        return
    run_forever(args.interval)


if __name__ == "__main__":
    main()
