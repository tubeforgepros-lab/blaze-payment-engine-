"""Funding-pool reconciliation: Mercury evidence vs Blaze records.

Reads settled Mercury transactions through the existing read-only
Injector provider, backfills a missing pool seed only through
injector._apply (the sole production credit authority, keyed by the
Mercury transaction ID, so reruns credit at most once), and reports
duplicates, missing records, amount mismatches, UNKNOWN and stuck
claims/jobs, any SUBMITTING job however fresh (an ambiguous
in-flight write, not something to wait 24 hours to notice), and a
feed truncated by the page cap (an incomplete read proves nothing).
It never sends or resends a transfer, never approves or
enables a rule or gate, and never treats a manual/simulated ledger
seed as Mercury money. Report and audit output carry only hashed
transaction refs, never full provider or account IDs.
"""

from __future__ import annotations

import hashlib
from datetime import datetime, timedelta, timezone

import db
import deposit_providers
import injector
import mercury


def _ref(value) -> str:
    return hashlib.sha256(f"blaze-pool-recon:{value}".encode()).hexdigest()[:12]


def _old(stamp, seconds, now) -> bool:
    try:
        then = datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))
        if then.tzinfo is None:
            then = then.replace(tzinfo=timezone.utc)
        return (now - then).total_seconds() >= seconds
    except (TypeError, ValueError):
        return True


def reconcile_pool(provider=None, *, stuck_after_seconds=86_400,
                   now=None) -> dict:
    if mercury.validate_environment() != "production":
        raise mercury.MercuryConfigError(
            "Pool reconciliation is production only; sandbox seeds are "
            "dummy money and never fund a real transfer.")
    mercury.init_mercury_db()
    provider = provider or deposit_providers.MercuryDetectionProvider()
    now = now or datetime.now(timezone.utc)
    today = now.date()
    start = (today - timedelta(days=injector.lookback_days())).isoformat()
    end = (today + timedelta(days=1)).isoformat()
    findings, seen, backfilled, truncated = [], {}, 0, False

    def flag(kind, ref, **kw):
        findings.append({"type": kind, "ref": _ref(ref), **kw})

    conn = db.get_conn()
    try:
        own = injector._own_leg_ids(conn.cursor())
    finally:
        conn.close()

    for account in mercury.enrolled_accounts():
        account_id = account["account_id"]
        size, pages = injector.page_size(), injector.max_pages()
        for page in range(pages):
            batch = provider.list_settlement_page(
                account_id=account_id, start=start, end=end,
                limit=size, offset=page * size)
            for txn in batch:
                if not isinstance(txn, dict) or not isinstance(txn.get("id"), str):
                    flag("malformed_transaction", "malformed")
                    continue
                txn_id = txn["id"]
                cents = mercury._cents_or_none(txn.get("amount"))
                if cents is None or cents <= 0 or txn.get("status") != "sent":
                    continue  # only settled deposits seed the pool
                if txn_id in seen:
                    flag("duplicate_in_feed", txn_id, amount_cents=cents)
                    continue
                seen[txn_id] = (account_id, cents)
                if txn_id in own:
                    continue  # Blaze's own leg, never a new pool seed
                conn = db.get_conn()
                try:
                    cur = conn.cursor()
                    cur.execute(db.q(
                        "SELECT amount_cents, status FROM mercury_injections "
                        "WHERE transaction_id = ?"), (txn_id,))
                    before = cur.fetchone()
                finally:
                    conn.close()
                outcome, _ = injector._apply(txn, account_id)
                if before is None and outcome == "credited":
                    backfilled += 1
                elif outcome in ("amount_mismatch", "account_mismatch",
                                 "direction_mismatch", "status_mismatch"):
                    flag(outcome, txn_id, mercury_amount_cents=cents,
                         pool_amount_cents=int(before[0]) if before else None)
            if len(batch) < size:
                break
            if page == pages - 1:
                # Full final page: more may exist beyond the cap, so
                # this account was not fully read. Conservative in
                # the same way as the Injector -- an exactly-full
                # last page blocks until the cap or window changes,
                # rather than passing as a complete reconciliation.
                truncated = True
                flag("reconciliation_truncated", account_id,
                     pages_read=pages, page_size=size)

    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            "SELECT transaction_id, amount_cents FROM mercury_injections "
            "WHERE environment = 'production' AND status = 'CREDITED' "
            "AND credited_at >= ?"), (start,))
        seeds = {r[0]: int(r[1]) for r in cur.fetchall()}
        for txn_id, cents in seeds.items():
            if txn_id not in seen and txn_id not in own:
                flag("missing_at_mercury", txn_id, pool_amount_cents=cents)
        cur.execute(
            "SELECT reference, COUNT(*) FROM ledger_entries "
            "WHERE reference LIKE 'injection:%' GROUP BY reference "
            "HAVING COUNT(*) > 1")
        for reference, count in cur.fetchall():
            flag("duplicate_pool_seed", reference, count=int(count))
        # Manual/simulated seeds are reported, never counted as funding.
        cur.execute(
            "SELECT reference FROM ledger_entries WHERE kind IN "
            "('SANDBOX_FUNDING', 'MANUAL_SEED', 'OPERATOR_SEED')")
        for (reference,) in cur.fetchall():
            flag("manual_seed_ignored", reference)

        cur.execute(
            "SELECT e.rule_id, e.trigger_key, e.status, e.amount_cents, "
            "e.action_key, e.updated_at, r.exact_trigger_amount "
            "FROM injector_automation_events e "
            "JOIN injector_automation_rules r ON r.rule_id = e.rule_id")
        events = cur.fetchall()
        cur.execute("SELECT idempotency_key, amount_cents, status, "
                    "updated_at, debit_transaction_id, "
                    "credit_transaction_id FROM mercury_transfer_jobs")
        jobs = {r[0]: (int(r[1]), r[2], r[3], r[4], r[5])
                for r in cur.fetchall()}
        cur.execute("SELECT payout_ref, rail, amount_cents, status, "
                    "action_key, transfer_ref, blocking FROM payer_payouts")
        payouts = cur.fetchall()
        cur.execute("SELECT idempotency_key, amount_cents, status "
                    "FROM mercury_holds")
        holds = {r[0]: (int(r[1]), r[2]) for r in cur.fetchall()}
        cur.execute("SELECT idempotency_key, amount_cents, status, rail "
                    "FROM movement_orders")
        movement_orders = {r[0]: (int(r[1]), r[2], r[3])
                           for r in cur.fetchall()}
    finally:
        conn.close()

    for rule_id, trigger, status, amount, action, updated, exact in events:
        if trigger.startswith("injection:"):
            seed = seeds.get(trigger.split(":", 1)[1])
            if seed is None:
                # Seed may predate the window; check existence, not window.
                conn = db.get_conn()
                try:
                    cur = conn.cursor()
                    cur.execute(db.q(
                        "SELECT amount_cents FROM mercury_injections WHERE "
                        "transaction_id = ? AND status = 'CREDITED'"),
                        (trigger.split(":", 1)[1],))
                    row = cur.fetchone()
                    seed = int(row[0]) if row else None
                finally:
                    conn.close()
            if seed is None:
                flag("claim_missing_pool_seed", trigger, rule_id=rule_id)
            elif exact and seed != int(amount):
                flag("claim_amount_mismatch", trigger, rule_id=rule_id,
                     pool_amount_cents=seed, claim_amount_cents=int(amount))
        if status == "QUEUED" and action not in jobs:
            flag("queued_claim_missing_job", action, rule_id=rule_id)
        if action in jobs and jobs[action][0] != int(amount):
            flag("job_amount_mismatch", action, rule_id=rule_id,
                 claim_amount_cents=int(amount),
                 job_amount_cents=jobs[action][0])
        if status == "CLAIMED" and _old(updated, stuck_after_seconds, now):
            flag("stuck_claim", action, rule_id=rule_id, status=status)

    for key, (amount, status, updated, _d, _c) in jobs.items():
        if status == mercury.UNKNOWN:
            flag("unknown_transfer", key, amount_cents=amount,
                 detail="Manual review only; never blindly resent.")
        elif status == mercury.SUBMITTING:
            # Any age, including seconds old: a write may or may not
            # have reached Mercury, so no other money stage may run
            # on top of it. Only QUEUED/SUBMITTED wait out the stuck
            # threshold, because the worker is their remedy.
            flag("submitting_transfer", key, amount_cents=amount,
                 status=status,
                 detail="Ambiguous in-flight write; manual review "
                        "only, never blindly resent.")
        elif status in (mercury.QUEUED, mercury.SUBMITTED) and _old(
                updated, stuck_after_seconds, now):
            flag("stuck_transfer", key, amount_cents=amount, status=status)

    # Payer payouts (payer_injector.py): ambiguous, returned or
    # accounting-inconsistent outbound work blocks every money stage.
    _HOLD_OK = {"QUEUED": {"ACTIVE"}, "SUBMITTING": {"ACTIVE"},
                "SUBMITTED": {"SPENT"}, "SETTLED": {"SPENT"},
                "UNKNOWN": {"SPENT"}, "FAILED": {"RELEASED", None},
                "RETURNED": {"SPENT", "RELEASED"},
                "REVERSED": {"SPENT", "RELEASED"}}
    for ref, rail, amount, status, action, transfer, blocking in payouts:
        amount = int(amount)
        if status == "SUBMITTING":
            flag("payer_submitting", ref, amount_cents=amount, status=status)
        elif status == "UNKNOWN":
            flag("payer_unknown", ref, amount_cents=amount, status=status)
        if blocking:
            flag("payer_returned_unacknowledged", ref,
                 amount_cents=amount, status=status)
        # RTP ACH fallback is a second movement leg after definite
        # FAILED; when present it is the current hold/evidence.
        leg = action + ":ach-fallback" if rail == "mercury_rtp" and \
            action + ":ach-fallback" in movement_orders else action
        hold = holds.get(leg)
        hold_ok = dict(_HOLD_OK)
        if rail == "mercury_rtp":
            # PENDING_APPROVAL mirrors as SUBMITTED with an ACTIVE hold.
            hold_ok["SUBMITTED"] = {"ACTIVE", "SPENT"}
            hold_ok["REVERSED"] = {"SPENT", "RELEASED"}
        if status in hold_ok and (hold[1] if hold else None) \
                not in hold_ok[status] or (hold and hold[0] != amount
                                            and status != "CREATED"):
            flag("payer_hold_mismatch", ref, amount_cents=amount,
                 status=status)
        if rail == "mercury_internal" and status in (
                "QUEUED", "SUBMITTING", "SUBMITTED", "SETTLED", "UNKNOWN"):
            job = jobs.get(action)
            if job is None:
                flag("payer_missing_leg", ref, amount_cents=amount,
                     status=status)
            elif job[0] != amount:
                flag("payer_amount_mismatch", ref, amount_cents=amount,
                     job_amount_cents=job[0])
            elif status in ("SUBMITTED", "SETTLED") and not (job[3] and job[4]):
                flag("payer_missing_leg", ref, amount_cents=amount,
                     status=status)
        if rail in ("ach_credit", "wise_payout") and status in (
                "SUBMITTED", "SETTLED") and not transfer:
            flag("payer_missing_leg", ref, amount_cents=amount, status=status)
        if rail == "mercury_rtp" and status != "CREATED":
            order = movement_orders.get(leg)
            if order is None:
                flag("payer_missing_leg", ref, amount_cents=amount,
                     status=status)
            elif order[0] != amount:
                flag("payer_amount_mismatch", ref, amount_cents=amount,
                     movement_amount_cents=order[0])
        if rail not in ("mercury_internal", "ach_credit", "wise_payout",
                        "mercury_rtp"):
            flag("payer_unknown_rail", ref, amount_cents=amount,
                 status=status)

    report = {"backfilled_pool_seeds": backfilled,
              "settled_deposits_seen": len(seen),
              "findings": findings,
              "truncated": truncated,
              "clean": not findings,
              "transfers_sent": 0, "rules_enabled": 0,
              "detail": "Missing settled seeds backfilled once by "
                        "Mercury transaction ID; everything else is "
                        "flagged for review, never resent or enabled."}
    mercury.audit("pool_reconciliation",
                  {"backfilled": backfilled, "seen": len(seen),
                   "truncated": truncated,
                   "findings": len(findings),
                   "types": sorted({f["type"] for f in findings})})
    return report
