"""The ACH aggregator: Blaze's top entry point, default off.

Hierarchy (files keep their names; this module is the top of the
stack, and the only scheduled entry point):

    cron / systemd timer (one scheduler, disabled templates)
      -> ACH aggregator (this module, one cross-process lock)
        -> Plaid Auth/Balance + approved ACH pull and settlement
           reconciliation (plaid_auth_funding.py, off; the live
           Plaid debit client exists only when every gate is true)
        -> pool reconciliation (blocking findings stop money)
        -> Injector pool seeding (the sole credit authority, once
           per settled Mercury transaction)
        -> payer injector (default-off outbound authority: settled
           held money only, sync-only when blocked)
        -> scoped rules
        -> internal transfer worker
        -> one audit row; liveliness.py reads it afterwards

Being on top bypasses nothing: every gate, $1 default cap,
idempotency key and reconciliation block is enforced inside the
stage that owns it, exactly as if called directly, and no stage
may be scheduled independently beside this cycle. This module
itself creates no ledger entry, rule, job or transfer, calls no
provider directly, enables no gate, and changes no cap. One
enabled cycle is, in this exact order:

1. ``plaid_auth_funding.run_cycle`` -- the external-bank ACH funding
   adapter, OFF by default (PLAID_AUTH_FUNDING_ENABLED=false: no
   provider call, no database touch). Plaid Auth/Balance verify and
   read only; the one ACH pull path is an approved ACH originator.
   plaid_transfer_live.py is production-capable but constructed
   only when PLAID_TRANSFER_LIVE_ENABLED and every adapter gate
   are true, so enabled-but-unwired is blocked/originator_missing
   and an unacknowledged returned ACH blocks too. A new debit
   needs an explicit source: the operator one-shot env request,
   or the default-off No Funding Rule (no_funding_rule.py) when
   settled Injector funding is short of its authorized target --
   never both, never an invented amount, never a second debit
   while one is in flight, UNKNOWN or returned. A settled debit
   is Plaid Ledger evidence only; this stage records and links
   refs, never seeds or credits -- step 3's Injector does that,
   once, from the real settled Mercury deposit after the
   operator's sweep.
2. ``pool_reconciliation.reconcile_pool`` -- Mercury evidence vs the
   pool; a missing settled seed is backfilled only through the
   Injector's existing once-only credit authority, everything else
   is flagged. Manual/simulated seeds are reported and never fund.
3. ``injector.run_once(evaluate_automation=False)`` -- the existing
   read/credit sync, with automation deliberately NOT evaluated
   inside it, so step 5 is the one automation evaluation.
4. ``payer_injector.run_cycle`` -- the default-off outbound
   authority, handed this cycle's reconciliation and Injector
   evidence and rechecking both itself. Disabled is a skipped no-op
   touching no database; blocked execution only syncs existing
   payouts. At most one new payer action, and its SUBMITTING/UNKNOWN,
   anomalies or unacknowledged returns stop the money stages below.
   No live ACH client is wired here, so its ACH rail can only block
   as originator_missing. Exact validated internal action keys are
   handed to the worker in memory only -- never summarised or audited.
5. ``injector_automation.evaluate`` -- bootstraps the pool rule
   DISABLED if its opaque refs are configured, then honours
   INJECTOR_AUTOMATION_ENABLED (false by default), each rule's own
   enabled flag, rail gates and caps exactly as it already does.
6. ``mercury_worker.run_once(injector_summary=...)`` -- the existing
   internal-transfer worker, handed step 3's summary so it does not
   run a second Injector/automation cycle inside itself. It still
   sweeps open jobs, honours MERCURY_TRANSFERS_ENABLED and every
   cap/enrollment/real-balance/pool check, and sends at most the
   one job it would have sent anyway.
7. One aggregated audit row and status report: counts, statuses and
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
queued_claim_missing_job, a SUBMITTING transfer of any age (an
ambiguous in-flight write), a reconciliation truncated by the page
cap, a stuck transfer with no recognised status, and any finding
type this module does not recognise. The classification itself is
money_safety's, shared with every other money stage. Exactly three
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
Every report carries ``exit_code``, and ``--once`` exits with it,
so cron can tell the outcomes apart without parsing prose: 0 only
for ok or disabled, 1 for blocked or skipped (fail-closed, nothing
moved, a human or the next cycle must clear it), 2 for an error, an
audit error, or a status this module does not recognise.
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
import mercury_rtp
import mercury_worker
import money_safety
import no_funding_rule
import payer_injector
import plaid_auth_funding
import plaid_transfer_live
import pool_reconciliation
import wise_payout_live

logger = logging.getLogger("blaze.worker_aggregator")

_LOCK = 727278  # Postgres advisory lock key, one aggregator cycle
_STAGES = ("plaid_auth_funding", "reconciliation", "injector",
           "payer_injector", "automation", "transfer_worker")

# Reconciliation finding types that stop the money stages: the one
# shared classification in money_safety, re-exported here. Anything
# unrecognised blocks too; see money_safety for the three exceptions.
BLOCKING_FINDINGS = money_safety.BLOCKING_FINDINGS
NONBLOCKING_FINDINGS = money_safety.NONBLOCKING_FINDINGS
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


_is_blocking = money_safety.is_blocking


def exit_code_for(report) -> int:
    """0 ok/disabled, 1 blocked/skipped, 2 error of any kind.

    An audit error is 2 whatever the cycle status was -- a cycle
    nobody can prove happened is not a success -- and a missing or
    unrecognised status is 2 rather than a guess.
    """
    if not isinstance(report, dict):
        return 2
    audit = report.get("audit")
    if isinstance(audit, str) and audit.startswith("error"):
        return 2
    status = report.get("status")
    if status in ("ok", "disabled"):
        return 0
    if status in ("blocked", "skipped"):
        return 1
    return 2  # "error", and anything unrecognised


def _with_exit_code(report: dict) -> dict:
    report["exit_code"] = exit_code_for(report)
    return report


def _finding_summary(finding) -> dict:
    if not isinstance(finding, dict):
        return {"type": "malformed_finding"}
    allowed = ("type", "ref", "status", "count", "amount_cents",
                "mercury_amount_cents", "pool_amount_cents",
                "claim_amount_cents", "job_amount_cents",
                "pages_read", "page_size")
    out = {k: finding[k] for k in allowed if k in finding}
    if finding.get("rule_id"):
        out["rule_ref"] = _ref(finding["rule_id"])
    return out


def _counts(values) -> dict:
    out = {}
    for value in values:
        out[value] = out.get(value, 0) + 1
    return out


def _plaid_auth_summary(report: dict) -> dict:
    # Counts, gates and a reason code only: no event, enrollment,
    # account or transaction reference, and no free-text detail.
    return {k: report.get(k) for k in (
        "enabled", "reason", "originator_kind", "originator_configured",
        "ach_initiated", "polled", "settled", "returned", "linked",
        "anomalies", "blocking_returns", "seeds",
        "pool_seeded_by_adapter", "request_source",
        "no_funding_status", "no_funding_reason")}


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


def _payer_summary(report: dict) -> dict:
    # Counts and reason codes only: the raw eligible action keys in
    # the internal hand-off never leave this module's cycle.
    return {k: report.get(k) for k in (
        "enabled", "reason", "outcome", "sync_only", "new_actions",
        "queued", "submitted", "polled", "settled", "returned",
        "anomalies", "blocking_returns", "submitting", "unknown",
        "eligible_count", "provider_writes")}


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


_UNSET = object()


def _plaid_ach_stage(client=_UNSET) -> dict:
    """First stage: live Plaid debit only when every gate is true.

    No client (the default) is the adapter exactly as before:
    skipped while disabled, blocked/originator_missing while
    enabled-but-unwired. A client is wired only for a configured
    ``plaid_transfer`` originator, with at most one explicit request
    source -- the No Funding Rule or the operator one-shot env,
    never both. Existing events poll either way; a rule/request
    block then stops the money stages if the adapter itself was ok.
    An AUTHORIZATION_REQUIRED (UNKNOWN) event is never resent by
    this cycle: it is a human drill with the same keys.
    """
    if client is _UNSET:
        client = plaid_transfer_live.client_if_enabled()
    if client is None or not plaid_auth_funding.originator_configured() \
            or plaid_auth_funding.status()["originator_kind"] \
            != "plaid_transfer":
        return plaid_auth_funding.run_cycle()
    rule = no_funding_rule.evaluate()
    one_shot = plaid_transfer_live.one_shot_request()
    request = block = source = None
    if rule["status"] != "disabled":
        source = "no_funding_rule"
        if one_shot["request"] or one_shot["reason"]:
            block = "ach_request_source_conflict"
        elif rule["status"] == "request":
            request = rule["request"]
        elif rule["status"] == "blocked":
            block = rule["reason"]
    elif one_shot["reason"]:
        block = one_shot["reason"]
    elif one_shot["request"]:
        source, request = "operator_one_shot", one_shot["request"]
        existing = plaid_auth_funding.get_event(request["event_id"])
        if existing and existing["status"] == \
                plaid_auth_funding.AUTHORIZATION_REQUIRED:
            request, block = None, "ach_unknown_manual"
    report = plaid_auth_funding.run_cycle(
        client=client, originator=client, request=request)
    report = {**report, "request_source": source,
              "no_funding_status": rule["status"],
              "no_funding_reason": rule["reason"]}
    if block and report.get("status") == "ok":
        report = {**report, "status": "blocked", "reason": block}
    return report


def run_once() -> dict:
    """One aggregator cycle. Disabled, sandbox and lock-losing calls
    run zero stages; see the module docstring for the blocking rules."""
    base = {"enabled": aggregator_enabled(), "run_ref": _ref(uuid.uuid4()),
            "started_at": _now(), "stage_order": [],
            "stages": {name: {"status": "skipped"} for name in _STAGES},
            "blocking_findings": [], "nonblocking_findings": [],
            "block_reasons": [], "money_stage_blocked": False}
    if not base["enabled"]:
        return _with_exit_code(
            {**base, "status": "disabled", "finished_at": _now(),
             "detail": "WORKER_AGGREGATOR_ENABLED is not true; no "
                       "lock, no stage, no audit, nothing moved."})
    try:
        environment = mercury.validate_environment()
    except Exception as exc:
        return _with_exit_code(
            {**base, "status": "error", "finished_at": _now(),
             "error_class": type(exc).__name__,
             "detail": "Environment refused; no stage ran."})
    if environment != "production":
        return _with_exit_code(
            {**base, "status": "blocked", "finished_at": _now(),
             "block_reasons": ["production_only"],
             "money_stage_blocked": True,
             "detail": "Production only; sandbox dummy money never "
                       "enters this cycle. No stage ran."})
    lock = injector._acquire_cycle_lock(_LOCK, "worker-aggregator")
    if lock is None:
        return _with_exit_code(
            {**base, "status": "skipped", "finished_at": _now(),
             "detail": "Another aggregator cycle holds the lock; "
                       "skipped, no stage ran twice."})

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
        # ACH funding evidence first, so a settled deposit the
        # Injector is about to see is already on record. Disabled
        # (the default) is a skipped no-op; enabled without an
        # approved originator, or with a returned ACH or anomaly,
        # blocks the money stages below while the read/credit sync
        # still runs. This stage never seeds: the Injector does.
        plaid_ach = run("plaid_auth_funding", _plaid_ach_stage,
                        _plaid_auth_summary)
        if plaid_ach is not None:
            if plaid_ach.get("status") == "skipped":
                stages["plaid_auth_funding"]["status"] = "skipped"
            elif plaid_ach.get("status") != "ok":
                stages["plaid_auth_funding"]["status"] = "blocked"
                reason = plaid_ach.get("reason")
                reasons.append("plaid_auth_funding_" + (
                    reason if isinstance(reason, str) and reason
                    else "blocked"))
        recon = run("reconciliation", pool_reconciliation.reconcile_pool,
                    lambda r: {
                        "backfilled_pool_seeds": r.get("backfilled_pool_seeds"),
                        "settled_deposits_seen": r.get("settled_deposits_seen"),
                        "clean": r.get("clean"),
                        "truncated": bool(r.get("truncated")),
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
                # The whole report, not just its findings: a
                # truncated reconciliation blocks even if its
                # findings list forgot to say so.
                report["blocking_findings"] = [
                    _finding_summary(f)
                    for f in money_safety.blocking_findings(recon)]
                report["nonblocking_findings"] = [
                    _finding_summary(f)
                    for f in money_safety.nonblocking_findings(recon)]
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

        payer_keys = ()
        if injected is not None:
            # Runs even when execution is already blocked: the payer
            # stage then syncs only (mirror/poll existing, queue and
            # submit nothing), so a return or UNKNOWN is seen, not
            # hidden behind the earlier block. Disabled is a no-op.
            payer = run("payer_injector",
                        lambda: payer_injector.run_cycle(
                            reconciliation_report=recon,
                            injector_summary=injected,
                            wise_client=wise_payout_live.client_if_enabled(),
                            rtp_client=mercury_rtp.client_if_enabled()),
                        _payer_summary)
            if payer is not None:
                if payer.get("status") == "skipped":
                    stages["payer_injector"]["status"] = "skipped"
                elif payer.get("status") != "ok":
                    stages["payer_injector"]["status"] = "blocked"
                    for reason in payer.get("block_reasons") or []:
                        tag = "payer_injector_" + str(reason)
                        if tag not in reasons:
                            reasons.append(tag)
                    if not payer.get("block_reasons"):
                        reasons.append("payer_injector_blocked")
                else:
                    keys = payer.get("_eligible_action_keys") or ()
                    payer_keys = tuple(k for k in keys
                                       if isinstance(k, str) and k)

        if injected is not None and not reasons:
            # Scoped to the pool rule, on this cycle's reconciliation:
            # no other rule queues here and no second recon read runs.
            automation = run(
                "automation",
                lambda: injector_automation.evaluate(
                    rule_ids=(injector_automation.POOL_RULE_ID,),
                    reconciliation_report=recon),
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
                        injector_summary=injected,
                        reconciliation_report=recon,
                        rule_id=injector_automation.POOL_RULE_ID,
                        payer_action_keys=payer_keys),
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
                "reconciliation_truncated": stages[
                    "reconciliation"].get("truncated"),
                "automation_outcomes": stages["automation"].get(
                    "outcomes", {}),
                "payer_new_actions": stages["payer_injector"].get(
                    "new_actions"),
                "payer_blocking_returns": stages["payer_injector"].get(
                    "blocking_returns"),
                "payer_unknown": stages["payer_injector"].get("unknown"),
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
        return _with_exit_code(report)  # after audit: its error is 2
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
            if not isinstance(report, dict):
                raise TypeError("aggregator cycle returned no report dict")
        except Exception as exc:
            logger.exception("Worker aggregator cycle failed")
            report = {"status": "error", "error_class": type(exc).__name__}
        reports.append(_with_exit_code(report))
        print(json.dumps(report, default=str, sort_keys=True))
        if max_cycles is not None and len(reports) >= max_cycles:
            break
        sleep(interval)
    return reports


def main(argv=None) -> int:
    """CLI. ``--once`` prints one JSON report, ``exit_code``
    included, and returns that code (see exit_code_for); an
    unexpected failure is a JSON error report and 2, never a
    traceback-only exit cron could read as success. The interval
    loop prints each cycle's report with its own ``exit_code`` and
    returns 0 only if it is ever asked to stop."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true",
                        help="one aggregator cycle, then exit (cron): "
                             "0 ok/disabled, 1 blocked/skipped, "
                             "2 error or audit error")
    parser.add_argument("--interval", type=int, default=None,
                        help="seconds between cycles (default "
                             "WORKER_AGGREGATOR_INTERVAL_SECONDS or 300, "
                             "minimum 30)")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO)
    if args.once:
        try:
            report = run_once()
            if not isinstance(report, dict):
                raise TypeError("aggregator cycle returned no report dict")
        except Exception as exc:
            logger.exception("Worker aggregator cycle failed")
            report = {"status": "error", "error_class": type(exc).__name__}
        report = _with_exit_code(report)
        print(json.dumps(report, default=str, sort_keys=True))
        return report["exit_code"]
    run_forever(args.interval)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
