"""Plaid Transfer status sync and reconciliation (sandbox tranche).

Plaid transfer statuses: pending, posted, settled, funds_available,
cancelled, failed, returned. Rules enforced here:

- Never move a job backwards; repeated sync is a no-op.
- Release a reservation only on the winning transition to FAILED or
  RETURNED, so replays cannot credit the pool twice (db.transition_job).
- A settled credit can still be returned, so SETTLED -> RETURNED is allowed.
- UNKNOWN is resolved only from provider evidence (transfer found by
  transfer or authorization ID). No evidence, a provider error, or an
  amount/ID mismatch leaves the job untouched for manual review.
- Sync never creates a transfer, so it cannot double-pay.
"""

from __future__ import annotations

import logging

import db
import tasks

logger = logging.getLogger("blaze.reconciliation")

# Indirection so tests can substitute a mock; never a live provider.
transfer_fetcher = tasks.fetch_plaid_transfer

_PROVIDER_STATUS = {
    "pending": db.SUBMITTED,
    "posted": db.POSTED,
    "settled": db.SETTLED,
    "funds_available": db.SETTLED,
    "failed": db.FAILED,
    "cancelled": db.FAILED,
    "returned": db.RETURNED,
}

# Allowed targets per current state. Absence means: leave the job alone.
_ALLOWED = {
    db.SUBMITTED: {db.POSTED, db.SETTLED, db.FAILED, db.RETURNED},
    db.POSTED: {db.SETTLED, db.FAILED, db.RETURNED},
    db.SETTLED: {db.RETURNED},
    db.UNKNOWN: {db.SUBMITTED, db.POSTED, db.SETTLED, db.FAILED, db.RETURNED},
}
_RELEASES = {db.FAILED, db.RETURNED}


def sync_job(key: str) -> dict | None:
    job = db.get_job(key)
    if job is None or job["status"] not in _ALLOWED:
        return job
    try:
        transfer = transfer_fetcher(job)
    except Exception:
        logger.exception("Status sync failed for %s; leaving job untouched", key)
        return job
    if not isinstance(transfer, dict) or not transfer:
        return job  # no provider evidence; never guess

    # Evidence must name a transfer, be about this job, and carry
    # this exact amount; missing fields are not evidence.
    known_id = job.get("provider_transfer_id")
    if not isinstance(transfer.get("id"), str) or not transfer["id"]:
        logger.warning("Transfer evidence without an ID for %s", key)
        return job
    if known_id and transfer["id"] != known_id:
        logger.warning("Transfer ID mismatch for %s; manual review", key)
        return job
    known_auth = job.get("provider_authorization_id")
    if (transfer.get("authorization_id") is not None
            and (not isinstance(transfer["authorization_id"], str)
                 or known_auth and transfer["authorization_id"] != known_auth)):
        logger.warning("Authorization ID mismatch for %s; manual review", key)
        return job
    if str(transfer.get("amount")) != tasks.cents_to_amount(job["amount_cents"]):
        logger.warning("Transfer amount mismatch for %s; manual review", key)
        return job

    target = _PROVIDER_STATUS.get(str(transfer.get("status", "")).lower())
    if target is None or target == job["status"]:
        # Still record a newly discovered transfer ID (UNKNOWN resolution).
        if transfer.get("id") and not known_id:
            return db.record_provider_ids(key, transfer_id=transfer["id"])
        return job
    if target not in _ALLOWED[job["status"]]:
        logger.warning("Refusing %s -> %s for %s", job["status"], target, key)
        return job

    failure = transfer.get("failure_reason")
    failure = failure if isinstance(failure, dict) else {}
    reason = None
    if target in _RELEASES:
        code = failure.get("ach_return_code") or failure.get("description") or ""
        reason = f"Plaid transfer {transfer.get('status')}" + (f": {code}" if code else "")
    return db.transition_job(
        key, (job["status"],), target,
        transfer_id=transfer.get("id"),
        authorization_id=transfer.get("authorization_id"),
        failure_reason=reason,
        release_reservation=target in _RELEASES,
    )


def sync_open_jobs(limit: int = 200) -> dict:
    jobs = db.list_jobs(db.RECONCILABLE, limit=limit)
    results, changed = [], 0
    for job in jobs:
        after = sync_job(job["idempotency_key"])
        changed += bool(after and after["status"] != job["status"])
        results.append({"idempotency_key": job["idempotency_key"],
                        "from": job["status"],
                        "to": after["status"] if after else job["status"]})
    return {"checked": len(jobs), "changed": changed, "jobs": results}
