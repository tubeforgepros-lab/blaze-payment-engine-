"""Read-only liveliness/readiness for the worker aggregator cycle.

This module answers one question from LOCAL database/audit state only:
did ``worker_aggregator.py`` complete a cycle recently, and is
anything visibly blocking the next one? It imports no provider,
Injector, automation, worker or movement code, makes no network call
of its own (the only connection it opens is the configured database,
read-only), writes no row, creates no table, seeds/queues/moves
nothing, and enables no gate. A stale or blocked answer is a signal
for a human or an alert; nothing here "fixes" it by running a cycle.

What it reads:

- the latest ``worker_aggregator_cycle`` row in ``mercury_audit_log``
  (audit_id, environment, event, detail, created_at -- see
  mercury.init_mercury_db migration 3), reduced to a whitelist of
  the count/status fields the aggregator audits;
- SUBMITTING / UNKNOWN counts in ``mercury_transfer_jobs`` and, when
  present, ``movement_orders`` (counts only, never an identifier);
- gate and cap ENVIRONMENT NAMES reduced to booleans / integer cents.
  No token, secret, account reference or database URL is ever read
  into the report; the database is reported as configured yes/no.

"Live" is deliberately narrow: the aggregator kill switch is on, the
last audited cycle finished with status ``ok`` within the stale
threshold (``LIVELINESS_STALE_AFTER_SECONDS``, default 900), and no
SUBMITTING or UNKNOWN row exists. Money gates under the aggregator
(transfers, automation, external rails) are reported but NOT required:
a read-only cycle with every money gate off is live, because proving
the Injector keeps looking is the point. Never ran, a blocked/error
last cycle, a disabled aggregator, a future timestamp, or any
SUBMITTING/UNKNOWN row is ``blocked``; an old last cycle is ``stale``.

CLI: ``python liveliness.py [--stale-after-seconds N]`` prints one
JSON object. Exit 0 = live, 1 = stale/blocked, 2 = error (bad
configuration, unreachable/missing database, unparsable audit row).
CLI only, like the aggregator: no HTTP endpoint is added here.
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

import db

DEFAULT_STALE_AFTER_SECONDS = 900  # 15 minutes
_EVENT = "worker_aggregator_cycle"
# Only these aggregator audit fields may leave this module. The
# aggregator already audits counts/statuses/hashed refs only; the
# whitelist keeps a future or foreign audit row from widening that.
_AUDIT_FIELDS = ("run_ref", "status", "stage_order", "stage_statuses",
                 "block_reasons", "blocking_types", "nonblocking_types",
                 "backfilled_pool_seeds", "automation_outcomes",
                 "payer_new_actions", "payer_blocking_returns",
                 "payer_unknown",
                 "transfers_enabled", "processed_status")
# Exact-"true" kill switches, mirroring the owning modules. INJECTOR
# is handled separately because its code default is on (it only reads).
_GATES = ("WORKER_AGGREGATOR_ENABLED", "INJECTOR_AUTOMATION_ENABLED",
          "MERCURY_TRANSFERS_ENABLED", "MERCURY_PRODUCTION_ENABLED",
          "MOVEMENTS_EXTERNAL_ENABLED", "MOVEMENT_APPROVAL_ENABLED",
          "RECIPIENTS_ENABLED", "INVOICES_ENABLED", "WEBHOOKS_ENABLED",
          "STRIPE_DEPOSITOR_ENABLED", "STRIPE_MANUAL_PAYOUTS_ENABLED",
          "PLAID_READONLY_ENABLED", "PAYOUTS_ENABLED",
          "PAYER_INJECTOR_ENABLED", "PAYER_ACH_CREDIT_ENABLED",
          "PAYER_ACH_ORIGINATOR_APPROVED", "PLAID_TRANSFER_ENABLED",
          "PAYER_WISE_ENABLED", "PAYER_WISE_APPROVED",
          "PAYER_WISE_LIVE_ENABLED", "PAYER_RTP_ENABLED",
          "PAYER_RTP_APPROVED", "MOVEMENT_REAL_TIME_PAYMENT_ENABLED",
          "WISE_PAYOUT_SANDBOX_CLIENT_ENABLED",
          "PLAID_AUTH_FUNDING_ENABLED", "ACH_ORIGINATOR_APPROVED",
          "PLAID_TRANSFER_LIVE_ENABLED", "NO_FUNDING_RULE_ENABLED")


class LivelinessError(RuntimeError):
    """Configuration or database error: liveliness is unknown, not $0."""


def _on(name: str) -> bool:
    return (os.getenv(name) or "").strip().lower() == "true"


def _injector_on() -> bool:
    # injector.injector_enabled: default true (read-only), explicit
    # false/0/no off, anything else unrecognised is treated as off
    # here rather than guessed on.
    raw = (os.getenv("INJECTOR_ENABLED") or "true").strip().lower()
    return raw in ("true", "1", "yes")


def _positive_env(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = int(raw)
    except ValueError:
        raise LivelinessError(f"{name} is not an integer.") from None
    if value <= 0 or value > 2**63 - 1:
        raise LivelinessError(f"{name} must be a positive integer.")
    return value


def stale_after_seconds(override=None) -> int:
    if override is not None:
        value = int(override)
        if value <= 0:
            raise LivelinessError(
                "--stale-after-seconds must be a positive integer.")
        return value
    return _positive_env("LIVELINESS_STALE_AFTER_SECONDS",
                         DEFAULT_STALE_AFTER_SECONDS)


def gates_and_caps() -> dict:
    """Booleans and integer cents only -- never a secret or a URL.

    Cap defaults mirror mercury.py / injector_automation.py /
    movements.py: $1 in production (and $1 for automation/movements
    everywhere); the sandbox transfer defaults are larger and are
    reported as the code would apply them, not wished smaller.
    """
    production = (os.getenv("MERCURY_ENV") or "sandbox").strip().lower() \
        == "production"
    return {
        "mercury_env": "production" if production else "sandbox",
        "gates": {"INJECTOR_ENABLED": _injector_on(),
                  **{name: _on(name) for name in _GATES}},
        "caps_cents": {
            "MERCURY_MAX_TRANSFER_CENTS": _positive_env(
                "MERCURY_MAX_TRANSFER_CENTS", 100 if production else 1000),
            "MERCURY_DAILY_MAX_CENTS": _positive_env(
                "MERCURY_DAILY_MAX_CENTS", 100 if production else 10_000),
            "INJECTOR_AUTOMATION_MAX_CENTS": _positive_env(
                "INJECTOR_AUTOMATION_MAX_CENTS", 100),
            "INJECTOR_AUTOMATION_DAILY_MAX_CENTS": _positive_env(
                "INJECTOR_AUTOMATION_DAILY_MAX_CENTS", 100),
            "MOVEMENT_MAX_CENTS": _positive_env("MOVEMENT_MAX_CENTS", 100),
            "MOVEMENT_DAILY_MAX_CENTS": _positive_env(
                "MOVEMENT_DAILY_MAX_CENTS", 100),
            "PAYER_INJECTOR_MAX_CENTS": _positive_env(
                "PAYER_INJECTOR_MAX_CENTS", 100),
            "PAYER_INJECTOR_DAILY_MAX_CENTS": _positive_env(
                "PAYER_INJECTOR_DAILY_MAX_CENTS", 100),
            "PLAID_AUTH_FUNDING_MAX_CENTS": _positive_env(
                "PLAID_AUTH_FUNDING_MAX_CENTS", 100),
            "PLAID_AUTH_FUNDING_DAILY_MAX_CENTS": _positive_env(
                "PLAID_AUTH_FUNDING_DAILY_MAX_CENTS", 100),
        },
        "worker_aggregator_interval_seconds": max(30, _positive_env(
            "WORKER_AGGREGATOR_INTERVAL_SECONDS", 300)),
    }


def _connect_read_only():
    """The configured database, read-only, or a plain error.

    Postgres: db.get_conn (the one connection path), then a read-only
    transaction. SQLite: ``mode=ro`` URI, so a missing file is an
    error instead of a freshly created empty ledger, and the
    production fail-closed rule in db.get_conn is honoured first.
    """
    if db.database_url():
        conn = db.get_conn()
        conn.cursor().execute("SET TRANSACTION READ ONLY")
        return conn, "postgres"
    if db.production_deployment() and not db.sqlite_in_production_allowed():
        raise LivelinessError(
            "DATABASE_URL is required in production; refusing to "
            "fall back to SQLite (same fail-closed rule as db.get_conn).")
    path = Path(db.sqlite_path())
    if not path.is_file():
        raise LivelinessError(
            "Local SQLite database file does not exist; liveliness "
            "creates nothing, so there is nothing to read.")
    conn = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro",
                           uri=True, timeout=30)
    return conn, "sqlite"


def _tables(cur, kind: str) -> set:
    if kind == "postgres":
        cur.execute("SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema = current_schema()")
    else:
        cur.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
    return {r[0] for r in cur.fetchall()}


def _status_counts(cur, table: str) -> dict:
    # Table names are this module's own constants, never caller input.
    cur.execute(db.q(f"SELECT status, COUNT(*) FROM {table} "
                     "WHERE status IN (?, ?) GROUP BY status"),
                ("SUBMITTING", "UNKNOWN"))
    found = {r[0]: int(r[1]) for r in cur.fetchall()}
    return {"SUBMITTING": found.get("SUBMITTING", 0),
            "UNKNOWN": found.get("UNKNOWN", 0)}


def _parse_time(raw) -> datetime:
    try:
        parsed = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    except ValueError:
        raise LivelinessError(
            "Latest worker_aggregator_cycle audit timestamp is "
            "unparsable; liveliness is unknown.") from None
    return parsed if parsed.tzinfo else parsed.replace(
        tzinfo=timezone.utc)


def report(*, stale_after=None, now=None) -> dict:
    """One read-only liveliness report. Raises LivelinessError (or a
    database exception) when the answer is genuinely unknown."""
    threshold = stale_after_seconds(stale_after)
    now = now or datetime.now(timezone.utc)
    summary = gates_and_caps()
    conn, kind = _connect_read_only()
    try:
        cur = conn.cursor()
        tables = _tables(cur, kind)
        last = None
        if "mercury_audit_log" in tables:
            cur.execute(db.q(
                "SELECT environment, detail, created_at FROM "
                "mercury_audit_log WHERE event = ? "
                "ORDER BY created_at DESC LIMIT 1"), (_EVENT,))
            row = cur.fetchone()
            if row is not None:
                try:
                    detail = json.loads(row[1])
                except (TypeError, ValueError):
                    raise LivelinessError(
                        "Latest worker_aggregator_cycle audit detail "
                        "is not JSON; liveliness is unknown.") from None
                if not isinstance(detail, dict):
                    raise LivelinessError(
                        "Latest worker_aggregator_cycle audit detail "
                        "is not an object; liveliness is unknown.")
                created = _parse_time(row[2])
                last = {"environment": row[0], "created_at": str(row[2]),
                        "age_seconds": round(
                            (now - created).total_seconds(), 3),
                        **{k: detail[k] for k in _AUDIT_FIELDS
                           if k in detail}}
        counts = {
            "mercury_transfer_jobs": (
                _status_counts(cur, "mercury_transfer_jobs")
                if "mercury_transfer_jobs" in tables else None),
            "movement_orders": (
                _status_counts(cur, "movement_orders")
                if "movement_orders" in tables else None),
            "payer_payouts": (
                _status_counts(cur, "payer_payouts")
                if "payer_payouts" in tables else None),
        }
    finally:
        conn.close()

    reasons = []
    if not summary["gates"]["WORKER_AGGREGATOR_ENABLED"]:
        reasons.append("worker_aggregator_disabled")
    if last is None:
        reasons.append("never_ran")
    else:
        if last["age_seconds"] < -60:
            reasons.append("last_cycle_timestamp_in_future")
        elif last["age_seconds"] > threshold:
            reasons.append("stale_cycle")
        if last.get("status") != "ok":
            reasons.append("last_cycle_not_ok")
    for table, table_counts in counts.items():
        for status, count in (table_counts or {}).items():
            if count:
                reasons.append(f"{status.lower()}_rows_in_{table}")

    status = ("live" if not reasons else
              "stale" if reasons == ["stale_cycle"] else "blocked")
    return {
        "status": status,
        "live": status == "live",
        "reasons": reasons,
        "checked_at": now.isoformat(),
        "stale_after_seconds": threshold,
        "database": {"configured": bool(db.database_url()),
                     "kind": kind},
        "last_worker_aggregator_cycle": last,
        "blocking_row_counts": counts,
        **summary,
        "detail": ("Local database/audit read only: no provider call, "
                   "no cycle run, nothing seeded, queued, moved or "
                   "enabled. Money gates are reported, not required; "
                   "a read-only ok cycle is live."),
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stale-after-seconds", type=int, default=None,
                        help="stale threshold (default "
                             "LIVELINESS_STALE_AFTER_SECONDS or 900)")
    args = parser.parse_args(argv)
    try:
        out = report(stale_after=args.stale_after_seconds)
    except Exception as exc:  # unknown is exit 2, never "live"
        print(json.dumps({
            "status": "error", "live": False,
            "error_class": type(exc).__name__,
            # Our own errors carry no secret; a database driver's
            # message might echo a connection string, so it is dropped.
            "detail": (str(exc) if isinstance(exc, LivelinessError)
                       else "Database read failed; liveliness is "
                            "unknown. No provider call was made."),
            "database": {"configured": bool(db.database_url())},
        }, sort_keys=True))
        return 2
    print(json.dumps(out, default=str, sort_keys=True))
    return 0 if out["live"] else 1


if __name__ == "__main__":
    sys.exit(main())
