"""Gelgem's dual-layer ledger, named and read in one place.

Layer 1 -- native / balance: ``ledger_accounts`` + ``ledger_entries``
(integer cents, Injector the sole production credit) plus persisted
double-entry ``journal_lines`` written in the same transaction as each
entry (db.py, journal_chart.py).

Layer 2 -- track / tracking: the records that say what each job or
deposit is doing -- ``payout_jobs`` (sandbox Plaid), 
``mercury_transfer_jobs``, ``movement_orders``, ``mercury_injections``,
``mercury_external_outflows`` and ``injector_internal_credits`` --
read here as one bounded, masked view. Tracking rows are status, never
money: a queued job or a pending deposit credits nothing.

Orchestration: the integration loop (verification and bookkeeping) and
the existing worker, under the existing gates, caps and approvals.
This module is read-only apart from the idempotent journal backfill
ryan_structure.journal_totals already performs; it makes no provider
call, enables nothing, evaluates no rule and moves no money. Drift is
null here because drift needs a Mercury read, which only the loop's
run-once makes.
"""

from __future__ import annotations

import db
import injector
import mercury
import ryan_structure

# One tracking read model. Table/column names are fixed code constants.
_TRACKING_SQL = """
SELECT 'payout_jobs' AS source, idempotency_key AS record_id, status,
       amount_cents, CAST(NULL AS TEXT) AS account_id,
       CAST(NULL AS TEXT) AS detail, created_at, updated_at
  FROM payout_jobs
UNION ALL
SELECT 'mercury_transfer_jobs', idempotency_key, status, amount_cents,
       source_account_id, CAST(NULL AS TEXT), created_at, updated_at
  FROM mercury_transfer_jobs
UNION ALL
SELECT 'movement_orders', idempotency_key, status, amount_cents,
       source_account_id, rail, created_at, updated_at
  FROM movement_orders WHERE environment = 'production'
UNION ALL
SELECT 'mercury_injections', transaction_id, status, amount_cents,
       source_account_id, kind, first_seen_at, updated_at
  FROM mercury_injections WHERE environment = 'production'
UNION ALL
SELECT 'mercury_external_outflows', transaction_id, status,
       amount_cents, source_account_id, kind, first_seen_at, updated_at
  FROM mercury_external_outflows WHERE environment = 'production'
UNION ALL
SELECT 'injector_internal_credits', idempotency_key, status,
       amount_cents, destination_account_id, CAST(NULL AS TEXT),
       created_at, updated_at
  FROM injector_internal_credits WHERE environment = 'production'
"""


def _require_production() -> None:
    if mercury.validate_environment() != "production":
        raise mercury.MercuryConfigError(
            "The dual-layer view is Mercury production only: sandbox "
            "balances are dummy money.")
    mercury.init_mercury_db()


def tracking_counts() -> dict:
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(f"SELECT source, status, COUNT(*) FROM "
                    f"({_TRACKING_SQL}) t GROUP BY source, status")
        counts = {}
        for source, status_, n in cur.fetchall():
            counts.setdefault(source, {})[status_] = int(n)
        return counts
    finally:
        conn.close()


def tracking(limit: int = 100, offset: int = 0) -> dict:
    """Layer 2, one bounded page, masked IDs, opaque account refs."""
    _require_production()
    limit = max(1, min(int(limit), 500))
    offset = max(0, min(int(offset), 2**63 - 1))
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(f"SELECT COUNT(*) FROM ({_TRACKING_SQL}) t")
        total = int(cur.fetchone()[0])
        cur.execute(db.q(
            f"SELECT source, record_id, status, amount_cents, "
            f"account_id, detail, created_at, updated_at FROM "
            f"({_TRACKING_SQL}) t ORDER BY created_at DESC, source, "
            f"record_id LIMIT ? OFFSET ?"), (limit, offset))
        rows = cur.fetchall()
    finally:
        conn.close()
    return {"layer": "track", "read_only": True, "money_moved": False,
            "provider_calls": 0, "records_total": total,
            "limit": limit, "offset": offset,
            "next_offset": (offset + len(rows)
                            if offset + len(rows) < total else None),
            "records": [{
                "source": source, "record_id": mercury.mask(record_id),
                "status": status_, "amount_cents": int(amount),
                "currency": db.CURRENCY,
                "mercury_account_ref": (mercury.account_ref(account_id)
                                        if account_id else None),
                "detail": detail, "created_at": created,
                "updated_at": updated}
                for (source, record_id, status_, amount, account_id,
                     detail, created, updated) in rows],
            "note": "Status records, never money: payout_jobs is the "
                    "sandbox Plaid table, mercury_transfer_jobs has no "
                    "environment column, the rest are production."}


def summary(pool: dict, journal: dict) -> dict:
    """Both layers plainly, from figures the caller already read."""
    return {
        "layer_1_native_balance": {
            "tables": ["ledger_accounts", "ledger_entries",
                       "journal_lines"],
            "sole_production_credit": "Injector (settled Mercury "
                                      "deposits only)",
            "held_cents": pool["held_cents"],
            "available_cents": pool["available_cents"],
            "reserved_cents": pool["reserved_cents"],
            "pending_deposits_cents": pool["pending_deposits_cents"],
            "accounts": pool["accounts"],
            "journal": {k: journal[k] for k in (
                "entries_total", "entries_journaled",
                "entries_missing_lines", "lines_total",
                "total_debit_cents", "total_credit_cents",
                "unbalanced_entries", "unknown_kinds", "balanced",
                "matches_bank")}},
        "layer_2_track_tracking": {
            "tables": ["payout_jobs", "mercury_transfer_jobs",
                       "movement_orders", "mercury_injections",
                       "mercury_external_outflows",
                       "injector_internal_credits"],
            "counts_by_source_and_status": tracking_counts(),
            "endpoint": "/v1/mercury/dual-ledger/tracking",
            "credits_ledger": False},
        "orchestration": {
            "integration_loop": "verification and bookkeeping; "
                                "moves no money, evaluates no rule",
            "worker": "existing worker, existing gates/caps/approvals",
            "third_money_store": False}}


def status() -> dict:
    """Dual layers, local state only. Zero provider calls."""
    _require_production()
    pool, journal = injector.pool_balance(), ryan_structure.journal_totals()
    return {"dual_ledger": "native_balance_plus_track_tracking",
            "environment": "production", "read_only": True,
            "money_moved": False, "provider_calls": 0,
            "drift_cents": None,
            "drift_detail": "Unknown here: drift needs a Mercury "
                            "read, which only integration-loop "
                            "run-once makes.",
            "journal_backfill": journal["backfill"],
            **summary(pool, journal),
            "plain": ("Layer 1 is the balance and its persisted "
                      "double-entry journal; layer 2 is tracking "
                      "status; the loop only looks and checks. "
                      f"Held is {pool['held_cents']} cents and the "
                      "journal is "
                      + ("balanced." if journal["balanced"]
                         else "NOT balanced -- see missing/unknown/"
                              "unbalanced counts."))}
