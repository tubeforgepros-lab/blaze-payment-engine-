"""Blaze background worker: Mercury internal transfers.

One cycle: reconcile open jobs, then claim at most one QUEUED job,
check the Mercury balance and cap, call POST /transfer
exactly once with the job's idempotency key, and record both legs.
Reconciliation is a bounded READ loop (reconciliation_loop.py): after
that one gated write, and for already-open SUBMITTED jobs, the worker
goes back to Mercury and polls both legs with backoff+jitter inside
hard attempt/elapsed bounds. SETTLED is recorded ONLY when Mercury
says both legs are "sent" -- never before the transaction finishes,
never because time passed, never on a read error or an unrecognised
status. Still pending when the bounds run out stays SUBMITTED for the
next cycle; failed/cancelled/blocked -> FAILED and reversed ->
REVERSED release the hold exactly once (mercury.transition).
Ambiguous write outcomes become UNKNOWN and are never retried or even
polled automatically: a human checks Mercury, and resolve_unknown
either fails it or returns it to SUBMITTED with both leg IDs, after
which this loop may settle it on provider evidence. No code here
creates dollars, seeds a balance, or pre-settles anything; the
Injector stays the sole credit authority.

Run one cycle:   python mercury_worker.py --once
Run forever:     python mercury_worker.py [--interval 30]

A separate Render background worker has no free plan (smallest listed
about $7/month, recheck before buying); until Gelgem approves that,
POST /v1/mercury/worker/run-once runs the same cycle from Swagger.
Sandbox by default; production needs every gate in mercury.py.
MERCURY_TRANSFERS_ENABLED=false stops all transfers.
"""

from __future__ import annotations

import argparse
import json
import logging
import time

import injector
import mercury
import reconciliation_loop

logger = logging.getLogger("blaze.mercury_worker")

_BAD = {"failed": mercury.FAILED, "cancelled": mercury.FAILED,
        "blocked": mercury.FAILED, "reversed": mercury.REVERSED}


def _status_from_legs(statuses: list[str]) -> str | None:
    # Any unrecognised leg, or sent contradicted by a dead leg, is
    # ambiguity, not evidence: never settle or release on it.
    if not statuses or any(s not in _BAD and s not in ("sent", "pending")
                           for s in statuses):
        return None
    if any(s in _BAD for s in statuses) and "sent" in statuses:
        return None
    for s in statuses:
        if s in _BAD:
            return _BAD[s]
    if all(s == "sent" for s in statuses):
        return mercury.SETTLED
    return mercury.SUBMITTED


def _legs_evidence(legs, amount_cents) -> bool:
    """Both legs are objects with non-empty string IDs and the exact
    job amount (sign convention is undocumented)."""
    for leg in legs:
        if not isinstance(leg, dict):
            return False
        if not isinstance(leg.get("id"), str) or not leg["id"]:
            return False
        cents = mercury._cents_or_none(leg.get("amount"))
        if cents is None or abs(cents) != amount_cents:
            return False
    return True


def _sync_job_once(key: str):
    """One read-only poll. Returns (job, outcome); creates nothing.

    UNKNOWN is returned untouched, without even a read: its write may
    or may not have happened, so only the human drill may move it.
    """
    job = mercury.get_job(key)
    if job is None:
        return None, "not_found"
    if job["status"] == mercury.UNKNOWN:
        return job, "manual_unknown"
    if job["status"] not in (mercury.SUBMITTED, mercury.SETTLED):
        return job, "not_reconcilable"
    config = mercury.configured_accounts()
    if not config or not (job.get("debit_transaction_id")
                          and job.get("credit_transaction_id")):
        return job, "no_evidence"  # nothing to poll; manual review
    # The job's own recorded accounts, never today's defaults.
    src, dst = mercury.job_accounts(key)
    src = src or config["source_account_id"]
    dst = dst or config["destination_account_id"]
    try:
        debit = mercury.get_transaction(src, job["debit_transaction_id"])
        credit = mercury.get_transaction(dst, job["credit_transaction_id"])
    except Exception:
        # Transient or not, a failed READ is no evidence about money.
        logger.exception("Mercury sync failed for %s; leaving untouched", key)
        return job, "read_error"
    # Evidence must be both recorded legs, for this exact amount.
    if (not _legs_evidence((debit, credit), job["amount_cents"])
            or debit["id"] != job["debit_transaction_id"]
            or credit["id"] != job["credit_transaction_id"]):
        logger.warning("Mercury leg mismatch for %s; untouched", key)
        return job, "amount_mismatch"
    target = _status_from_legs([debit.get("status"), credit.get("status")])
    if target is None:
        return job, "unrecognised_status"  # never guess, never settle
    if target == job["status"]:
        return job, "unchanged"
    if job["status"] == mercury.SETTLED and target != mercury.REVERSED:
        return job, "unchanged"  # never backwards; only a reversal follows
    out = mercury.transition(
        key, (job["status"],), target,
        failure_reason=(debit.get("reasonForFailure")
                        or credit.get("reasonForFailure")
                        or (f"Mercury status {debit.get('status')}/"
                            f"{credit.get('status')}"
                            if target in (mercury.FAILED, mercury.REVERSED)
                            else None)))
    if mercury.is_production():
        # Settled: held moves to the destination pool now, by the
        # Injector's once-only credit. Reversed: compensating entry.
        injector.settle_internal_transfers()
    return out, "transitioned"


def sync_job(key: str) -> dict | None:
    """One poll of Mercury legs and reconcile. Never creates a transfer.

    The bounded multi-poll loop is poll_job(); this stays a single
    read so the operator's per-job sync endpoint is quick.
    """
    return _sync_job_once(key)[0]


def poll_job(key: str, *, cfg=None, deadline=None, sleep=None, clock=None,
             random_fn=None):
    """Bounded backoff polling of one SUBMITTED job. Reads only.

    Anything else is not polled at all: UNKNOWN needs a human, QUEUED
    has no provider transaction yet, and terminal/SETTLED jobs are not
    re-swept here (a settled reversal is caught by the per-job sync
    or flagged as Injector drift, not by scanning all history).
    """
    job = mercury.get_job(key)
    if job is None or job["status"] != mercury.SUBMITTED:
        reason = ("manual_unknown" if job and job["status"] == mercury.UNKNOWN
                  else "not_pending")
        return job, reconciliation_loop.skipped(
            (job or {}).get("status"), reason)
    return reconciliation_loop.poll_pending(
        lambda: _sync_job_once(key), (mercury.SUBMITTED,), cfg=cfg,
        deadline=deadline, sleep=sleep, clock=clock, random_fn=random_fn)

_INJECTOR_UNSET = object()


def run_once(*, injector_summary=_INJECTOR_UNSET) -> dict:
    """One worker cycle. Returns a summary with no secrets.

    injector_summary is for worker_aggregator.py only: it has just
    run the Injector (automation not evaluated inside it) and the one
    automation evaluation itself, so it hands that same-cycle summary
    over instead of this cycle running a second Injector/automation
    pass. Default behaviour is unchanged, and a handed-over summary
    waives nothing below: a skipped cycle still claims nothing, and
    the gates, caps, enrollment, real Mercury balance and Injector
    pool are all still checked against the database and Mercury.
    """
    mercury.validate_environment()
    # Behind the scenes, production only: inject any real deposit that
    # landed before checking whether Blaze may spend. Read-only, and it
    # runs even while transfers are off. Sandbox is untouched.
    injected = None
    if injector_summary is not _INJECTOR_UNSET:
        injected = injector_summary
    elif mercury.is_production():
        try:
            injected = injector.run_once()
        except Exception as exc:
            # Stale ledger + real money is a bad pair: claim nothing,
            # fail nothing, let the next cycle retry the read.
            logger.exception("Injector cycle failed; no transfer claimed")
            return {"transfers_enabled": mercury.transfers_enabled(),
                    "synced": [], "processed": None, "injector": None,
                    "detail": f"Injector read failed ({str(exc)[:200]}); "
                              "no transfer claimed."}
    if injected and injected.get("skipped"):
        # Another cycle holds the lock; the ledger may be mid-update.
        return {"transfers_enabled": mercury.transfers_enabled(),
                "synced": [], "processed": None, "injector": injected,
                "detail": "Injector cycle already in progress; "
                          "no transfer claimed."}
    # Already-open jobs: bounded read loop under one cycle deadline.
    # UNKNOWN jobs are counted for a human, never read or retried.
    open_sweep = _sweep_internal()
    synced = [j["idempotency_key"] for j in open_sweep["jobs"]]
    open_reconciliation = open_sweep["metrics"]
    if not mercury.transfers_enabled():
        return {"transfers_enabled": False, "synced": synced, "reconciliation": open_reconciliation,
                "injector": injected,
                "processed": None, "detail": "Mercury transfers are disabled."}
    config = mercury.configured_accounts()
    if config is None:
        raise mercury.MercuryConfigError(
            "Mercury accounts are not configured for this environment.")
    job = mercury.claim_next_queued()
    if job is None:
        return {"transfers_enabled": True, "synced": synced, "reconciliation": open_reconciliation, "injector": injected, "processed": None}
    key = job["idempotency_key"]
    src, dst = mercury.job_accounts(key)
    src = src or config["source_account_id"]
    dst = dst or config["destination_account_id"]

    def fail(reason):
        return mercury.transition(key, (mercury.SUBMITTING,), mercury.FAILED,
                                  failure_reason=reason)

    if job["amount_cents"] > mercury.max_transfer_cents():
        return {"transfers_enabled": True, "synced": synced, "reconciliation": open_reconciliation, "injector": injected,
                "processed": fail("Amount exceeds MERCURY_MAX_TRANSFER_CENTS.")}
    try:
        accounts = {a["id"]: a for a in mercury.get_accounts()}
    except mercury.MercuryRejected as exc:
        return {"transfers_enabled": True, "synced": synced, "reconciliation": open_reconciliation, "injector": injected,
                "processed": fail(str(exc))}
    except Exception:
        # No transfer was attempted yet, so failing is safe and definite.
        return {"transfers_enabled": True, "synced": synced, "reconciliation": open_reconciliation, "injector": injected,
                "processed": fail("Could not check Mercury balance; "
                                  "no transfer attempted.")}
    if mercury.is_production() and not {src, dst} <= {
            r["account_id"] for r in mercury.enrolled_accounts()}:
        return {"transfers_enabled": True, "synced": synced, "reconciliation": open_reconciliation, "injector": injected,
                "processed": fail("Job account is no longer enrolled; "
                                  "no transfer attempted.")}
    source = accounts.get(src)
    if source is None or dst not in accounts:
        return {"transfers_enabled": True, "synced": synced, "reconciliation": open_reconciliation, "injector": injected,
                "processed": fail("Configured Mercury account not found.")}
    balance = mercury._cents_or_none(source.get("availableBalance"))
    if balance is None or balance < job["amount_cents"]:  # unknown fails closed
        return {"transfers_enabled": True, "synced": synced, "reconciliation": open_reconciliation, "injector": injected,
                "processed": fail("Insufficient Mercury balance.")}
    if mercury.is_production() and injector.available_for_job(job) < job["amount_cents"]:
        # Real balance is not enough: Blaze spends only money the
        # Injector saw arrive and credited. Sandbox keeps dummy rules.
        return {"transfers_enabled": True, "synced": synced, "reconciliation": open_reconciliation, "injector": injected,
                "processed": fail("Insufficient Injector pool source (injected ledger) balance: "
                                  "no credited Mercury deposit in THIS "
                                  "account covers this transfer; other "
                                  "enrolled balances do not fund it.")}
    try:
        result = mercury.create_transfer(src, dst,
                                         job["amount_cents"], key)
    except mercury.MercuryRejected as exc:
        return {"transfers_enabled": True, "synced": synced, "reconciliation": open_reconciliation, "injector": injected,
                "processed": fail(str(exc))}
    except Exception:
        logger.exception("Mercury transfer %s outcome unknown", key)
        return {"transfers_enabled": True, "synced": synced, "reconciliation": open_reconciliation, "injector": injected, "processed":
                mercury.transition(key, (mercury.SUBMITTING,), mercury.UNKNOWN,
                                   failure_reason="Provider outcome unknown; "
                                                  "reconciliation required.")}
    debit = result.get("debitTransaction") if isinstance(result, dict) else None
    credit = result.get("creditTransaction") if isinstance(result, dict) else None
    target = (_status_from_legs([debit.get("status"), credit.get("status")])
              if _legs_evidence((debit, credit), job["amount_cents"])
              else None)
    if target is None:
        # A 2xx without both leg IDs, exact amounts and recognised,
        # uncontradicted statuses proves neither execution nor
        # non-execution: UNKNOWN with the hold spent, never retried.
        return {"transfers_enabled": True, "synced": synced, "reconciliation": open_reconciliation, "injector": injected, "processed":
                mercury.transition(key, (mercury.SUBMITTING,), mercury.UNKNOWN,
                                  failure_reason="Mercury transfer response "
                                                 "not recognised; manual "
                                                 "reconciliation required.")}
    processed = mercury.transition(key, (mercury.SUBMITTING,), target,
                                   debit_id=debit.get("id"),
                                   credit_id=credit.get("id"))
    if mercury.is_production():
        injector.settle_internal_transfers()  # already sent? credit dst
    # Go back to Mercury in this same cycle: bounded reads only. The
    # write above was the one and only write attempt; if Mercury still
    # says pending when the bounds run out, SUBMITTED is the truth.
    processed, poll = poll_job(key)
    mercury.audit("reconciliation_poll", {
        "kind": "internal_transfer", "idempotency_key": key,
        "attempts": poll["attempts"], "read_errors": poll["read_errors"],
        "stopped": poll["stopped"], "status": poll["status"]})
    return {"transfers_enabled": True, "synced": synced,
            "reconciliation": {**open_reconciliation,
                               "processed_poll": poll},
            "injector": injected, "processed": processed}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true", help="one cycle, then exit")
    parser.add_argument("--interval", type=int, default=30)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    while True:
        print(json.dumps(run_once(), default=str))
        if args.once:
            return
        time.sleep(max(args.interval, 5))


if __name__ == "__main__":
    main()



def _classify(metrics, before, after):
    if after == "SETTLED" and before != "SETTLED":
        metrics["settled_now"] += 1
    elif after in ("FAILED", "REVERSED", "CANCELLED", "REJECTED") \
            and before != after:
        metrics["released_now"] += 1
    elif after in ("SUBMITTED", "PENDING_APPROVAL", "AWAITING_TRANSACTION"):
        metrics["still_pending"] += 1


def _new_metrics(cfg):
    return {"config": cfg, "items": 0, "attempts": 0, "read_errors": 0,
            "settled_now": 0, "released_now": 0, "still_pending": 0,
            "unknown_manual": 0, "skipped_deadline_or_cap": 0,
            "writes": 0}


def _tally(metrics, before, item, poll):
    metrics["items"] += 1
    metrics["attempts"] += poll["attempts"]
    metrics["read_errors"] += poll["read_errors"]
    _classify(metrics, before, (item or {}).get("status"))


def _sweep_internal(*, cfg=None, deadline=None, budget=None, sleep=None,
                    clock=None, random_fn=None):
    """Poll open internal jobs; UNKNOWN counted, never touched."""
    cfg = cfg or reconciliation_loop.config()
    clock = time.monotonic if clock is None else clock
    if deadline is None:
        deadline = clock() + cfg["cycle_max_elapsed_seconds"]
    budget = cfg["cycle_max_items"] if budget is None else budget
    metrics = _new_metrics(cfg)
    metrics["unknown_manual"] = len(mercury.list_jobs((mercury.UNKNOWN,), 500))
    jobs, polls = [], {}
    open_jobs = mercury.list_jobs((mercury.SUBMITTED,), 500)
    for job in open_jobs:
        if len(jobs) >= budget or clock() > deadline:
            metrics["skipped_deadline_or_cap"] += 1
            continue
        out, poll = poll_job(job["idempotency_key"], cfg=cfg,
                             deadline=deadline, sleep=sleep, clock=clock,
                             random_fn=random_fn)
        jobs.append(out)
        polls[job["idempotency_key"]] = poll
        _tally(metrics, job["status"], out, poll)
    return {"jobs": jobs, "polls": polls, "metrics": metrics,
            "deadline": deadline}


def reconcile(*, sleep=None, clock=None, random_fn=None) -> dict:
    """One bounded reconciliation cycle. Reads only, zero writes.

    Safe with every gate off, which is the point: a submitted
    transaction must always be reconcilable. Internal SUBMITTED jobs
    and (production) direct movement orders with a known Mercury
    transaction ID get the backoff loop; approval-rail orders
    (PENDING_APPROVAL / AWAITING_TRANSACTION) get exactly one sync per
    cycle, because a human approver and a 1000-row transaction search
    do not resolve in seconds. UNKNOWN is counted and left for a
    human. One shared item cap and deadline bound the whole sweep;
    whatever is skipped or still pending waits for the next cycle.
    """
    mercury.validate_environment()
    cfg = reconciliation_loop.config()
    clock = time.monotonic if clock is None else clock
    start = clock()
    deadline = start + cfg["cycle_max_elapsed_seconds"]
    internal = _sweep_internal(cfg=cfg, deadline=deadline, sleep=sleep,
                               clock=clock, random_fn=random_fn)
    metrics = internal["metrics"]
    movement_orders, movement_polls = [], {}
    if mercury.is_production():
        import movements  # lazy: movements imports the Injector, not us
        sweep = movements.sweep_open_orders(
            cfg=cfg, deadline=deadline,
            budget=max(0, cfg["cycle_max_items"] - metrics["items"]),
            sleep=sleep, clock=clock, random_fn=random_fn)
        movement_orders, movement_polls = sweep["orders"], sweep["polls"]
        for name in ("items", "attempts", "read_errors", "settled_now",
                     "released_now", "still_pending", "unknown_manual",
                     "skipped_deadline_or_cap"):
            metrics[name] += sweep["metrics"][name]
    metrics["elapsed_seconds"] = round(clock() - start, 3)
    mercury.audit("reconciliation_loop_cycle", {
        k: metrics[k] for k in ("items", "attempts", "read_errors",
                                "settled_now", "released_now",
                                "still_pending", "unknown_manual",
                                "skipped_deadline_or_cap", "writes",
                                "elapsed_seconds")})
    return {"synced": internal["jobs"], "polls": internal["polls"],
            "movements": movement_orders,
            "movement_polls": movement_polls, "metrics": metrics,
            "summary": mercury.reconciliation_summary(),
            "status": reconciliation_status()}


def reconciliation_status() -> dict:
    """Counts, bounds and the last cycle. No provider call, masked.

    Open = SUBMITTED (plus approval-rail states for movements);
    UNKNOWN is manual-only and is never auto-retried or auto-polled.
    Last-cycle metrics come from the append-only audit log, so they
    survive restarts without a new table or migration.
    """
    mercury.validate_environment()
    summary = mercury.reconciliation_summary()
    by = summary["by_status"]
    count = lambda rows, *names: sum(  # noqa: E731
        rows.get(n, {}).get("jobs", rows.get(n, {}).get("orders", 0))
        for n in names)
    internal = {"by_status": by,
                "open": count(by, mercury.SUBMITTED),
                "pending": count(by, mercury.SUBMITTED),
                "queued": count(by, mercury.QUEUED),
                "unknown_manual": count(by, mercury.UNKNOWN),
                "settled": count(by, mercury.SETTLED)}
    movement_counts = None
    if mercury.is_production():
        import movements
        movement_counts = movements.reconciliation_counts()
    last = next((a for a in mercury.list_audit(200)
                 if a["event"] == "reconciliation_loop_cycle"
                 and a["environment"] == mercury.mercury_env()), None)
    return {"environment": mercury.mercury_env(),
            "transfers_enabled": mercury.transfers_enabled(),
            "config": reconciliation_loop.config(),
            "internal_transfers": internal,
            "movements": movement_counts,
            "last_cycle": ({"at": last["created_at"], **last["detail"]}
                           if last else None),
            "daily_total_cents": summary["daily_total_cents"],
            "daily_max_cents": summary["daily_max_cents"],
            "by_status": by,
            "needs_attention": summary["needs_attention"],
            "settlement_rule": (
                "SETTLED only when Mercury says sent (both legs for an "
                "internal transfer). Polling never pre-settles, a read "
                "error changes nothing, UNKNOWN is manual-only, and "
                "writes are attempted at most once.")}
