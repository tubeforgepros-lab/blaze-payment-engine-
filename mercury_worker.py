"""Blaze background worker: Mercury internal transfers.

One cycle: reconcile open jobs, then claim at most one QUEUED job,
check the Mercury balance and cap, call POST /transfer
exactly once with the job's idempotency key, and record both legs.
Ambiguous outcomes become UNKNOWN and are never retried automatically;
only provider evidence (sync) or a human may resolve them.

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

logger = logging.getLogger("blaze.mercury_worker")

_BAD = {"failed": mercury.FAILED, "cancelled": mercury.FAILED,
        "blocked": mercury.FAILED, "reversed": mercury.REVERSED}


def _status_from_legs(statuses: list[str]) -> str | None:
    for s in statuses:
        if s in _BAD:
            return _BAD[s]
    if statuses and all(s == "sent" for s in statuses):
        return mercury.SETTLED
    if any(s == "pending" for s in statuses):
        return mercury.SUBMITTED
    return None  # unrecognised: never guess


def sync_job(key: str) -> dict | None:
    """Poll Mercury legs and reconcile. Never creates a transfer."""
    job = mercury.get_job(key)
    if job is None or job["status"] not in (mercury.SUBMITTED, mercury.SETTLED,
                                            mercury.UNKNOWN):
        return job
    config = mercury.configured_accounts()
    if not config or not (job.get("debit_transaction_id")
                          and job.get("credit_transaction_id")):
        return job  # no provider evidence to poll; manual review
    # The job's own recorded accounts, never today's defaults.
    src, dst = mercury.job_accounts(key)
    src = src or config["source_account_id"]
    dst = dst or config["destination_account_id"]
    try:
        debit = mercury.get_transaction(src, job["debit_transaction_id"])
        credit = mercury.get_transaction(dst, job["credit_transaction_id"])
    except Exception:
        logger.exception("Mercury sync failed for %s; leaving untouched", key)
        return job
    # Evidence must match this amount (sign convention is undocumented).
    for leg in (debit, credit):
        if abs(mercury.dollars_to_cents(leg.get("amount", 0))) != job["amount_cents"]:
            logger.warning("Mercury amount mismatch for %s; untouched", key)
            return job
    target = _status_from_legs([debit.get("status"), credit.get("status")])
    if target is None or target == job["status"]:
        return job
    if job["status"] == mercury.SETTLED and target != mercury.REVERSED:
        return job  # never backwards; only a reversal may follow settled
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
    return out


def run_once() -> dict:
    """One worker cycle. Returns a summary with no secrets."""
    mercury.validate_environment()
    # Behind the scenes, production only: inject any real deposit that
    # landed before checking whether Blaze may spend. Read-only, and it
    # runs even while transfers are off. Sandbox is untouched.
    injected = None
    if mercury.is_production():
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
    synced = [sync_job(j["idempotency_key"])["idempotency_key"]
              for j in mercury.list_jobs((mercury.SUBMITTED, mercury.UNKNOWN))]
    if not mercury.transfers_enabled():
        return {"transfers_enabled": False, "synced": synced,
                "injector": injected,
                "processed": None, "detail": "Mercury transfers are disabled."}
    config = mercury.configured_accounts()
    if config is None:
        raise mercury.MercuryConfigError(
            "Mercury accounts are not configured for this environment.")
    job = mercury.claim_next_queued()
    if job is None:
        return {"transfers_enabled": True, "synced": synced, "injector": injected, "processed": None}
    key = job["idempotency_key"]
    src, dst = mercury.job_accounts(key)
    src = src or config["source_account_id"]
    dst = dst or config["destination_account_id"]

    def fail(reason):
        return mercury.transition(key, (mercury.SUBMITTING,), mercury.FAILED,
                                  failure_reason=reason)

    if job["amount_cents"] > mercury.max_transfer_cents():
        return {"transfers_enabled": True, "synced": synced, "injector": injected,
                "processed": fail("Amount exceeds MERCURY_MAX_TRANSFER_CENTS.")}
    try:
        accounts = {a["id"]: a for a in mercury.get_accounts()}
    except mercury.MercuryRejected as exc:
        return {"transfers_enabled": True, "synced": synced, "injector": injected,
                "processed": fail(str(exc))}
    except Exception:
        # No transfer was attempted yet, so failing is safe and definite.
        return {"transfers_enabled": True, "synced": synced, "injector": injected,
                "processed": fail("Could not check Mercury balance; "
                                  "no transfer attempted.")}
    if mercury.is_production() and not {src, dst} <= {
            r["account_id"] for r in mercury.enrolled_accounts()}:
        return {"transfers_enabled": True, "synced": synced, "injector": injected,
                "processed": fail("Job account is no longer enrolled; "
                                  "no transfer attempted.")}
    source = accounts.get(src)
    if source is None or dst not in accounts:
        return {"transfers_enabled": True, "synced": synced, "injector": injected,
                "processed": fail("Configured Mercury account not found.")}
    if mercury.dollars_to_cents(source.get("availableBalance", 0)) < job["amount_cents"]:
        return {"transfers_enabled": True, "synced": synced, "injector": injected,
                "processed": fail("Insufficient Mercury balance.")}
    if mercury.is_production() and injector.available_for_job(job) < job["amount_cents"]:
        # Real balance is not enough: Blaze spends only money the
        # Injector saw arrive and credited. Sandbox keeps dummy rules.
        return {"transfers_enabled": True, "synced": synced, "injector": injected,
                "processed": fail("Insufficient Injector pool source (injected ledger) balance: "
                                  "no credited Mercury deposit in THIS "
                                  "account covers this transfer; other "
                                  "enrolled balances do not fund it.")}
    try:
        result = mercury.create_transfer(src, dst,
                                         job["amount_cents"], key)
    except mercury.MercuryRejected as exc:
        return {"transfers_enabled": True, "synced": synced, "injector": injected,
                "processed": fail(str(exc))}
    except Exception:
        logger.exception("Mercury transfer %s outcome unknown", key)
        return {"transfers_enabled": True, "synced": synced, "injector": injected, "processed":
                mercury.transition(key, (mercury.SUBMITTING,), mercury.UNKNOWN,
                                   failure_reason="Provider outcome unknown; "
                                                  "reconciliation required.")}
    debit = result.get("debitTransaction") or {}
    credit = result.get("creditTransaction") or {}
    target = _status_from_legs([debit.get("status"), credit.get("status")]) \
        or mercury.SUBMITTED
    processed = mercury.transition(key, (mercury.SUBMITTING,), target,
                                   debit_id=debit.get("id"),
                                   credit_id=credit.get("id"))
    if mercury.is_production():
        injector.settle_internal_transfers()  # already sent? credit dst
    return {"transfers_enabled": True, "synced": synced, "injector": injected, "processed": processed}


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


def reconcile() -> dict:
    """Sync open jobs only; creates no transfer, safe with transfers off."""
    mercury.validate_environment()
    synced = [sync_job(j["idempotency_key"]) for j in
              mercury.list_jobs((mercury.SUBMITTED, mercury.UNKNOWN))]
    mercury.audit("reconciliation_run", {"jobs": len(synced)})
    return {"synced": synced, "summary": mercury.reconciliation_summary()}
