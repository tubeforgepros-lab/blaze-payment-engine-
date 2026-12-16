"""Injector Automation: Blaze's own self-contained background engine.

Self-contained, plainly: the rules, trigger claims, queueing and
background cycle all live inside Blaze. No external deposit service,
scheduler or provider is needed to RUN the engine -- the Injector
cycle (cron, worker loop, or the free run-once endpoints) evaluates
automation behind the scenes after every credit. What no code can
self-contain is dollars: production sending still requires a real
Mercury balance AND real injected available money in that one
account. There is no seed, no fake credit, no simulation endpoint,
and no ledger write in this module at all; the Injector remains the
sole credit authority (db.insert_ledger_entry). At $0 every rule
simply does nothing. Dry-run records what a rule WOULD do with real
credited money and queues/moves nothing; it invents no balance.

This module makes NO provider write, ever. An enabled evaluation
first checks pool reconciliation (a supplied same-cycle report, or a
fresh read-only Mercury check via money_safety) and queues nothing on
a blocking finding. A live firing only queues
through the existing local paths, with their holds and gates:

- internal_transfer -> mercury.create_job (durable job + pool hold;
  mercury_worker sends it later, checking the real Mercury balance
  and injector.available_for_job again). Queueing requires
  MERCURY_TRANSFERS_ENABLED=true, exactly like the operator endpoint.
- every other rail (ACH, wires, RTP, check, all approval rails) ->
  movements.create_order only, and only while that rail's existing
  master/rail/approval gates are all on. The order lands CREATED: no
  hold, no Mercury call, and automation NEVER approves or executes
  it. A human still gives local confirm=true approval (the hold) and
  execution still re-checks every gate, cap, the real balance and the
  Injector pool. Automation cannot bypass a gate or an approval.

Safety shape:

- Kill switch INJECTOR_AUTOMATION_ENABLED, false by default. While
  false, evaluation returns immediately: zero queueing, zero events,
  zero provider writes (there are none to make). Rules are also
  created DISABLED; create, enable and disable each need operator
  confirm=true. Rules are immutable -- change means a new rule, so a
  dry-run rule can never quietly become a live one and audit history
  always means what it said.
- Production only (the pool is production only; sandbox is dummy
  money and is refused). Source and internal destination must be
  enrolled accounts, re-checked at firing time.
- Triggers. "injection": one newly CREDITED settled deposit in the
  source account, credited after the rule was last enabled (enabling
  never fires on history, or on deposits that landed while disabled).
  "threshold": available (held - reserved, that account only) at or
  above threshold_cents, with durable hysteresis -- firing disarms
  the rule, and it rearms (new epoch) only after available is seen
  below the threshold, so a balance parked above it cannot loop.
  A threshold rule may fire on the current balance when enabled;
  that is what a threshold means, and it is said in the README.
- Loop prevention: Blaze's own settled internal credits
  (injector_internal_credits) and manual internalTransfer credits
  never trigger an injection rule unless the rule explicitly sets
  allow_internal_credits=true.
- Exactly once: a claim row (UNIQUE(rule_id, trigger_key), stored
  amount, deterministic action idempotency key) commits BEFORE
  queueing. A crash in between leaves CLAIMED, and the next cycle
  resumes that same claim through the idempotent job/order create --
  never a second amount, never a second action. Transient blocks
  (gate off, cooldown, cap, keep-balance, unenrolled) claim nothing
  and consume nothing; the trigger is reconsidered next cycle.
- Amounts are integer cents. Fixed is never silently changed: above
  the effective cap or the spendable balance it blocks. Percent
  (basis points of the injection, or of available for a threshold)
  is clamped to the effective cap and the spendable balance.
  Spendable is available - min_keep_cents, that account only, holds
  already reserved -- so two rules (or a rule and a manual job) can
  never spend the same injected dollar. Effective caps are the
  MINIMUM of the automation caps (default $1 per action, $1/UTC day)
  and the existing transfer/movement caps; the existing daily caps
  are still enforced again by create_job / create_order.
- One firing per rule per evaluation, cooldown_seconds between
  firings (a cooldown defers a trigger, never drops it), one
  cross-process automation lock, and an error in one rule is reported
  by class and never stops the others -- or the Injector crediting
  that ran before it. Every rule change, firing and block is audited
  (mercury_audit_log, masked).

Run one cycle:  python injector_automation.py --once
That is the full flow above (real Mercury reads, rules, worker), not
a dead wrapper. The normal background path needs no extra service:
injector.run_once() already evaluates after each read cycle, and
mercury_worker injects first, so a queued internal job can be sent
by the same worker cycle when transfers are on.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import re
import time
from datetime import datetime, timezone

import db
import injector
import mercury
import mercury_worker
import movements

logger = logging.getLogger("blaze.injector_automation")

CLAIMED = "CLAIMED"            # durable claim; queueing pending/resumable
QUEUED = "QUEUED"              # internal job + hold exist; worker sends
ORDER_CREATED = "ORDER_CREATED"  # external CREATED order; human approves
DRY_RUN = "DRY_RUN"            # would-do record; nothing queued or moved
_LOCK = 727276  # Postgres advisory lock key, one evaluation at a time
_RULE_RE = re.compile(r"^[A-Za-z0-9._-]{8,64}\Z")

_RULE_COLS = ("rule_id, request_hash, environment, enabled, dry_run, "
              "trigger_type, source_account_id, action_rail, "
              "destination_account_id, recipient_id, purpose_category, "
              "purpose_additional_info, charge_type, fixed_amount_cents, "
              "percent_basis_points, min_keep_cents, threshold_cents, "
              "threshold_armed, threshold_epoch, cooldown_seconds, "
              "allow_internal_credits, armed_at, last_fired_at, "
              "created_at, updated_at, min_trigger_cents, "
              "max_trigger_cents, rule_daily_max_cents, "
              "exact_trigger_amount")
_EVENT_COLS = ("event_id, rule_id, trigger_key, trigger_type, status, "
               "amount_cents, available_cents, action_key, detail, "
               "created_at, updated_at")


class AutomationError(Exception):
    pass


def automation_enabled() -> bool:
    return ((os.getenv("INJECTOR_AUTOMATION_ENABLED") or "")
            .strip().lower() == "true")


def max_cents() -> int:
    return mercury._positive_env("INJECTOR_AUTOMATION_MAX_CENTS", 100)


def daily_max_cents() -> int:
    return mercury._positive_env("INJECTOR_AUTOMATION_DAILY_MAX_CENTS", 100)


def _production_only() -> None:
    if mercury.validate_environment() != "production":
        raise mercury.MercuryConfigError(
            "Injector automation is production only: the Injector pool "
            "is real injected money, and sandbox balances are dummy. "
            "No simulation or fake production money exists here.")


def _dict(cols, row) -> dict:
    return dict(zip([c.strip() for c in cols.split(",")], row))


def _public_rule(r: dict) -> dict:
    """Masked: opaque refs, no full IDs, no free text, no hash."""
    out = {k: v for k, v in r.items()
           if k not in ("request_hash", "purpose_additional_info",
                        "source_account_id", "destination_account_id")}
    for k in ("enabled", "dry_run", "threshold_armed",
              "allow_internal_credits", "exact_trigger_amount"):
        out[k] = bool(out[k])
    for label in ("source", "destination"):
        account_id = r.get(f"{label}_account_id")
        out[f"{label}_account"] = mercury.mask(account_id)
        out[f"{label}_account_ref"] = (mercury.account_ref(account_id)
                                       if account_id else None)
    return out


def _public_event(e: dict) -> dict:
    out = {k: v for k, v in e.items() if k != "trigger_key"}
    kind, _, rest = e["trigger_key"].partition(":")
    out["trigger"] = (e["trigger_key"] if kind == "threshold"
                      else f"{kind}:{mercury.mask(rest)}")
    return out


def _fetch_rule(cur, rule_id):
    cur.execute(db.q(f"SELECT {_RULE_COLS} FROM injector_automation_rules "
                     "WHERE rule_id = ?"), (rule_id,))
    row = cur.fetchone()
    return _dict(_RULE_COLS, row) if row else None


def get_rule(rule_id: str) -> dict | None:
    _production_only()
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        rule = _fetch_rule(conn.cursor(), rule_id)
        return _public_rule(rule) if rule else None
    finally:
        conn.close()


def list_rules() -> list[dict]:
    _production_only()
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(f"SELECT {_RULE_COLS} FROM injector_automation_rules "
                    "WHERE environment = 'production' "
                    "ORDER BY created_at, rule_id")
        return [_public_rule(_dict(_RULE_COLS, r)) for r in cur.fetchall()]
    finally:
        conn.close()


def list_events(limit=100, rule_id=None) -> list[dict]:
    _production_only()
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        sql = f"SELECT {_EVENT_COLS} FROM injector_automation_events "
        args = []
        if rule_id:
            sql += "WHERE rule_id = ? "
            args.append(rule_id)
        cur.execute(db.q(sql + "ORDER BY created_at DESC, event_id DESC "
                         "LIMIT ?"), (*args, min(int(limit), 500)))
        return [_public_event(_dict(_EVENT_COLS, r))
                for r in cur.fetchall()]
    finally:
        conn.close()


def status() -> dict:
    _production_only()
    rules = list_rules()
    return {"automation_enabled": automation_enabled(),
            "environment": "production",
            "self_contained": True,
            "provider_calls": "cycle: direct Mercury reads (GET "
                              "transactions/accounts) via the Injector, "
                              "then rules, then the existing worker "
                              "(POST /transfer only when every gate, "
                              "cap and balance check passes); "
                              "evaluation queues nothing until pool "
                              "reconciliation passes (supplied report "
                              "or fresh read-only Mercury reads), and "
                              "itself writes to no provider",
            "real_money_required": True,
            "detail": "The engine runs by itself inside Blaze; dollars "
                      "must be real. No seed, fake credit or simulation "
                      "exists -- a rule can only act on real injected "
                      "available money, and sending re-checks the real "
                      "Mercury balance.",
            "max_cents": max_cents(),
            "daily_max_cents": daily_max_cents(),
            "transfers_enabled": mercury.transfers_enabled(),
            "movement_gates": movements.gates(),
            "rules": len(rules),
            "enabled_rules": sum(r["enabled"] for r in rules),
            "funding_source": injector.SOURCE}


def create_rule(rule_id, *, trigger_type, source_account_ref,
                action_rail="internal_transfer",
                destination_account_ref=None, recipient_id=None,
                purpose_category=None, purpose_additional_info=None,
                charge_type=None, fixed_amount_cents=None,
                percent_basis_points=None, min_keep_cents=0,
                threshold_cents=None, cooldown_seconds=0,
                allow_internal_credits=False, dry_run=False,
                min_trigger_cents=None, max_trigger_cents=None,
                rule_daily_max_cents=None, exact_trigger_amount=False,
                confirm=False) -> tuple[dict, bool]:
    """Create one DISABLED, immutable rule. Credits/queues/moves
    nothing, calls no provider. Same rule_id + same config replays;
    same rule_id + different config is a conflict."""
    _production_only()
    if confirm is not True:
        raise AutomationError("Explicit confirm=true is required.")
    if not _RULE_RE.match(rule_id or ""):
        raise AutomationError("rule_id must be 8-64 letters, digits, "
                              "dot, underscore or hyphen.")
    if trigger_type not in ("injection", "threshold"):
        raise AutomationError("trigger_type must be injection or threshold.")
    if (fixed_amount_cents is None) == (percent_basis_points is None):
        raise AutomationError("Give exactly one of fixed_amount_cents "
                              "or percent_basis_points.")
    if fixed_amount_cents is not None and int(fixed_amount_cents) < 1:
        raise AutomationError("fixed_amount_cents must be at least 1.")
    if percent_basis_points is not None and not (
            1 <= int(percent_basis_points) <= 10_000):
        raise AutomationError("percent_basis_points must be 1-10000 "
                              "(5000 = 50%).")
    if int(min_keep_cents) < 0 or int(cooldown_seconds) < 0:
        raise AutomationError("min_keep_cents and cooldown_seconds "
                              "must not be negative.")
    if any(v is not None and abs(int(v)) > 2**63 - 1 for v in (
            fixed_amount_cents, min_keep_cents, threshold_cents,
            cooldown_seconds)):
        raise AutomationError("Rule amounts and cooldown must fit BIGINT.")
    if trigger_type == "threshold":
        if threshold_cents is None or int(threshold_cents) < 1:
            raise AutomationError("A threshold rule needs "
                                  "threshold_cents >= 1.")
    elif threshold_cents is not None:
        raise AutomationError("threshold_cents is threshold rules only.")
    if (min_trigger_cents is not None or max_trigger_cents is not None
            or exact_trigger_amount) and trigger_type != "injection":
        raise AutomationError("Trigger bounds/exact amount are injection rules only.")
    for v in (min_trigger_cents, max_trigger_cents, rule_daily_max_cents):
        if v is not None and not (1 <= int(v) <= 2**63 - 1):
            raise AutomationError("Trigger/daily bounds must be positive BIGINT cents.")
    if (min_trigger_cents is not None and max_trigger_cents is not None
            and int(min_trigger_cents) > int(max_trigger_cents)):
        raise AutomationError("min_trigger_cents must not exceed max_trigger_cents.")
    if exact_trigger_amount and int(percent_basis_points or 0) != 10_000:
        raise AutomationError("exact_trigger_amount requires percent_basis_points=10000.")
    internal = action_rail in ("internal_transfer",
                               "internal_transfer_approval")
    if action_rail != "internal_transfer" and action_rail not in movements.RAILS:
        raise AutomationError(
            f"Unknown action_rail; use internal_transfer or one of "
            f"{sorted(movements.RAILS)}.")
    try:
        src = mercury.resolve_enrolled(source_account_ref)
        dst = None
        if internal:
            if not destination_account_ref:
                raise AutomationError("Internal rules need an enrolled "
                                      "destination_account_ref.")
            dst = mercury.resolve_enrolled(destination_account_ref)
            if src["account_id"] == dst["account_id"]:
                raise AutomationError("Source and destination must differ.")
            if (src.get("routing_ref") and dst.get("routing_ref")
                    and src["routing_ref"] != dst["routing_ref"]):
                raise AutomationError("Internal transfers need two "
                                      "enrolled accounts at the same "
                                      "underlying bank.")
        elif destination_account_ref:
            raise AutomationError("Only internal rails take a destination "
                                  "account; external rails pay a recipient.")
    except mercury.MercuryConfigError as exc:
        raise AutomationError(str(exc))
    if action_rail == "internal_transfer":
        if recipient_id or purpose_category or purpose_additional_info \
                or charge_type:
            raise AutomationError("internal_transfer takes no recipient, "
                                  "purpose or charge_type.")
    else:
        # The existing movement validation, unchanged: recipient,
        # documented purpose rules, international charge type/fee.
        charge_type, _fee = movements._validate(
            action_rail, int(fixed_amount_cents or 100), recipient_id,
            purpose_category, purpose_additional_info, charge_type,
            None, None)
    request = {"trigger_type": trigger_type,
               "source": src["account_id"], "action_rail": action_rail,
               "destination": dst["account_id"] if dst else None,
               "recipient_id": recipient_id,
               "purpose_category": purpose_category,
               "purpose_additional_info": purpose_additional_info,
               "charge_type": charge_type,
               "fixed_amount_cents": fixed_amount_cents,
               "percent_basis_points": percent_basis_points,
               "min_keep_cents": int(min_keep_cents),
               "threshold_cents": threshold_cents,
               "cooldown_seconds": int(cooldown_seconds),
               "allow_internal_credits": bool(allow_internal_credits),
               "dry_run": bool(dry_run)}
    # Only non-defaults join the hash, so pre-existing rules replay.
    request.update({k: v for k, v in {
        "min_trigger_cents": min_trigger_cents,
        "max_trigger_cents": max_trigger_cents,
        "rule_daily_max_cents": rule_daily_max_cents,
        "exact_trigger_amount": bool(exact_trigger_amount) or None}.items()
        if v is not None})
    request_hash = hashlib.sha256(json.dumps(
        request, sort_keys=True).encode()).hexdigest()
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        db._begin(conn)
        existing = _fetch_rule(cur, rule_id)
        if existing is not None:
            conn.commit()
            if existing["request_hash"] != request_hash:
                raise db.IdempotencyConflict(rule_id)
            return _public_rule(existing), False
        now = db._now()
        cur.execute(db.q(
            f"INSERT INTO injector_automation_rules ({_RULE_COLS}) VALUES "
            "(?, ?, 'production', 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, "
            "?, 1, 0, ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?)"),
            (rule_id, request_hash, int(bool(dry_run)), trigger_type,
             src["account_id"], action_rail,
             dst["account_id"] if dst else None, recipient_id,
             purpose_category, purpose_additional_info, charge_type,
             fixed_amount_cents, percent_basis_points,
             int(min_keep_cents), threshold_cents,
             int(cooldown_seconds), int(bool(allow_internal_credits)),
             now, now, now, min_trigger_cents, max_trigger_cents,
             rule_daily_max_cents, int(bool(exact_trigger_amount))))
        rule = _fetch_rule(cur, rule_id)
        conn.commit()
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()
    mercury.audit("injector_automation_rule_created",
                  {"rule_id": rule_id, "trigger_type": trigger_type,
                   "action_rail": action_rail, "dry_run": bool(dry_run),
                   "enabled": False,
                   "source": mercury.mask(src["account_id"])})
    return _public_rule(rule), True


def _set_enabled(rule_id, enabled, confirm) -> dict | None:
    _production_only()
    if confirm is not True:
        raise AutomationError("Explicit confirm=true is required.")
    mercury.init_mercury_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        db._begin(conn)
        rule = _fetch_rule(cur, rule_id)
        if rule is None:
            conn.commit()
            return None
        now = db._now()
        if enabled and not rule["enabled"]:
            # Re-arm from now: an injection rule never fires on history
            # or on deposits that landed while it was disabled.
            cur.execute(db.q(
                "UPDATE injector_automation_rules SET enabled = 1, "
                "armed_at = ?, updated_at = ? WHERE rule_id = ?"),
                (now, now, rule_id))
        elif not enabled:
            cur.execute(db.q(
                "UPDATE injector_automation_rules SET enabled = 0, "
                "updated_at = ? WHERE rule_id = ?"), (now, rule_id))
        rule = _fetch_rule(cur, rule_id)
        conn.commit()
    finally:
        conn.close()
    mercury.audit("injector_automation_rule_"
                  + ("enabled" if enabled else "disabled"),
                  {"rule_id": rule_id, "dry_run": bool(rule["dry_run"]),
                   "automation_enabled": automation_enabled()})
    return _public_rule(rule)


def enable_rule(rule_id, confirm=False):
    """Enable one rule. Still moves nothing: the kill switch, the
    rail's own gates, caps and real injected money all still apply."""
    return _set_enabled(rule_id, True, confirm)


def disable_rule(rule_id, confirm=False):
    return _set_enabled(rule_id, False, confirm)


# --- evaluation -----------------------------------------------------------

def _fee(rule) -> int:
    if rule["action_rail"] == "internal_transfer":
        return 0
    return movements._validate(
        rule["action_rail"], 100, rule["recipient_id"],
        rule["purpose_category"], rule["purpose_additional_info"],
        rule["charge_type"], None, None)[1]


def _effective_cap(rule) -> int:
    """Per-action amount cap: automation AND the rail's existing cap
    (movement caps cover amount+fee, so the fee comes off first)."""
    if rule["action_rail"] == "internal_transfer":
        return min(max_cents(), mercury.max_transfer_cents())
    return min(max_cents(), movements.max_cents() - _fee(rule))


def _gate_block(rule) -> str | None:
    if rule["dry_run"]:
        return None  # would-do only; rail gates may stay off
    if rule["action_rail"] == "internal_transfer":
        return (None if mercury.transfers_enabled() else
                "MERCURY_TRANSFERS_ENABLED is false; nothing queued.")
    return (None if movements.rail_enabled(rule["action_rail"]) else
            f"Rail {rule['action_rail']} gates are off (master, rail "
            "and any approval gate must all be true); no order created, "
            "no gate bypassed.")


def _daily_fired_cents(rule_id=None) -> int:
    today = datetime.now(timezone.utc).date().isoformat()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(
            "SELECT COALESCE(SUM(amount_cents),0) FROM "
            "injector_automation_events WHERE substr(created_at,1,10) = ? "
            "AND status != ?" + (" AND rule_id = ?" if rule_id else "")),
            (today, DRY_RUN, *((rule_id,) if rule_id else ())))
        return int(cur.fetchone()[0])
    finally:
        conn.close()


def _blocked(rule, reason) -> dict:
    mercury.audit("injector_automation_blocked",
                  {"rule_id": rule["rule_id"], "reason": reason[:200]})
    return {"rule_id": rule["rule_id"], "outcome": "blocked",
            "detail": reason}


def _next_injection(rule) -> tuple[str, int] | None:
    """Oldest unclaimed CREDITED credit after armed_at, that account.

    Internal credits are excluded unless the rule explicitly allows
    them: manual internalTransfer injections by kind, and Blaze's own
    settled internal credits from injector_internal_credits.
    """
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        kind = ("" if rule["allow_internal_credits"] else
                "AND COALESCE(kind,'') != 'internalTransfer' ")
        bounds, bound_args = "", []
        if rule.get("min_trigger_cents") is not None:
            bounds += "AND amount_cents >= ? "; bound_args.append(int(rule["min_trigger_cents"]))
        if rule.get("max_trigger_cents") is not None:
            bounds += "AND amount_cents <= ? "; bound_args.append(int(rule["max_trigger_cents"]))
        cur.execute(db.q(
            "SELECT transaction_id, amount_cents, credited_at FROM "
            "mercury_injections WHERE environment = 'production' AND "
            "status = 'CREDITED' AND source_account_id = ? AND "
            f"credited_at > ? {kind}{bounds}AND ('injection:' || transaction_id) "
            "NOT IN (SELECT trigger_key FROM injector_automation_events "
            "WHERE rule_id = ?) ORDER BY credited_at, transaction_id"),
            (rule["source_account_id"], rule["armed_at"], *bound_args, rule["rule_id"]))
        rows = [(r[2], f"injection:{r[0]}", int(r[1]))
                for r in cur.fetchall()]
        if rule["allow_internal_credits"]:
            cur.execute(db.q(
                "SELECT idempotency_key, amount_cents, created_at FROM "
                "injector_internal_credits WHERE environment = "
                "'production' AND status = 'CREDITED' AND "
                "destination_account_id = ? AND created_at > ? " + bounds + "AND "
                "('internal:' || idempotency_key) NOT IN (SELECT "
                "trigger_key FROM injector_automation_events WHERE "
                "rule_id = ?) ORDER BY created_at, idempotency_key"),
                (rule["source_account_id"], rule["armed_at"], *bound_args,
                 rule["rule_id"]))
            rows += [(r[2], f"internal:{r[0]}", int(r[1]))
                     for r in cur.fetchall()]
            rows.sort()
        return (rows[0][1], rows[0][2]) if rows else None
    finally:
        conn.close()


def _claim(rule, trigger_key, amount, available, *, dry) -> dict | None:
    """The exactly-once claim, before any queueing. Threshold disarm
    and last_fired_at commit in the same transaction."""
    digest = hashlib.sha256(
        f"blaze-automation:{rule['rule_id']}:{trigger_key}".encode()
    ).hexdigest()
    now = db._now()
    detail = ("Dry run: would queue this action; nothing was queued, "
              "held or moved." if dry else
              "Claimed exactly once; queueing through the existing "
              "local job/order path.")
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        db._begin(conn)
        if db.database_url():
            cur.execute("SELECT pg_advisory_xact_lock(727277)")
        cur.execute(db.q(
            f"INSERT INTO injector_automation_events ({_EVENT_COLS}) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT (rule_id, trigger_key) DO NOTHING"),
            (digest, rule["rule_id"], trigger_key, rule["trigger_type"],
             DRY_RUN if dry else CLAIMED, int(amount), int(available),
             f"inj-auto-{digest[:32]}", detail, now, now))
        won = cur.rowcount == 1
        if won:
            cur.execute(db.q(
                "UPDATE injector_automation_rules SET last_fired_at = ?, "
                "threshold_armed = CASE WHEN trigger_type = 'threshold' "
                "THEN 0 ELSE threshold_armed END, updated_at = ? "
                "WHERE rule_id = ?"), (now, now, rule["rule_id"]))
        cur.execute(db.q(f"SELECT {_EVENT_COLS} FROM "
                         "injector_automation_events WHERE rule_id = ? "
                         "AND trigger_key = ?"),
                    (rule["rule_id"], trigger_key))
        event = _dict(_EVENT_COLS, cur.fetchone())
        conn.commit()
        return event if won else None
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()


def _finish(event, status, detail) -> dict:
    conn = db.get_conn()
    try:
        conn.cursor().execute(db.q(
            "UPDATE injector_automation_events SET status = ?, "
            "detail = ?, updated_at = ? WHERE event_id = ?"),
            (status, detail, db._now(), event["event_id"]))
        conn.commit()
    finally:
        conn.close()
    return {**event, "status": status, "detail": detail}


def _queue(rule, event) -> dict:
    """Queue/resume one CLAIMED event through existing paths only."""
    key, amount = event["action_key"], int(event["amount_cents"])
    block = _gate_block(rule)
    if block:
        return _blocked(rule, block + " Claim kept for a later cycle.")
    internal = rule["action_rail"] == "internal_transfer"
    existing = (mercury.get_job(key) if internal
                else movements.get_order(key))
    if existing is None:
        available = injector.available_cents(rule["source_account_id"])
        if available is None or (rule["destination_account_id"] and
                                 injector.available_cents(
                                     rule["destination_account_id"]) is None):
            return _blocked(rule, "An account is no longer enrolled; "
                                  "nothing queued, claim kept.")
        if amount + _fee(rule) > available - int(rule["min_keep_cents"]):
            return _blocked(rule, "Injected available money (minus "
                                  "min_keep_cents and every hold) no "
                                  "longer covers the claim; nothing "
                                  "queued, claim kept.")
        try:
            if internal:
                mercury.create_job(
                    key, amount,
                    source_account_ref=mercury.account_ref(
                        rule["source_account_id"]),
                    destination_account_ref=mercury.account_ref(
                        rule["destination_account_id"]))
            else:
                movements.create_order(
                    key, rule["action_rail"], amount,
                    recipient_id=rule["recipient_id"],
                    purpose_category=rule["purpose_category"],
                    purpose_additional_info=rule["purpose_additional_info"],
                    charge_type=rule["charge_type"],
                    source_account_ref=mercury.account_ref(
                        rule["source_account_id"]),
                    destination_account_ref=(
                        mercury.account_ref(rule["destination_account_id"])
                        if rule["destination_account_id"] else None))
        except (mercury.DailyCapExceeded,
                movements.MovementCapExceeded) as exc:
            return _blocked(rule, f"Existing cap refused it ({exc}); "
                                  "claim kept for a later cycle.")
    if internal:
        event = _finish(event, QUEUED,
                        "Internal job queued with its pool hold; the "
                        "existing worker sends it only after re-checking "
                        "the real Mercury balance and Injector pool.")
    else:
        event = _finish(event, ORDER_CREATED,
                        "CREATED movement order only: no hold, no Mercury "
                        "call. A human must still approve (confirm=true) "
                        "and execute through the existing gates.")
    mercury.audit("injector_automation_fired",
                  {"rule_id": rule["rule_id"], "status": event["status"],
                   "amount_cents": amount, "action_key": key,
                   "action_rail": rule["action_rail"]})
    return {"rule_id": rule["rule_id"], "outcome": event["status"].lower(),
            "event": _public_event(event)}


def _evaluate_rule(rule) -> dict | None:
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q(f"SELECT {_EVENT_COLS} FROM "
                         "injector_automation_events WHERE rule_id = ? "
                         "AND status = ? ORDER BY created_at"),
                    (rule["rule_id"], CLAIMED))
        pending = cur.fetchone()
    finally:
        conn.close()
    if pending is not None:  # crash/cap/gate recovery before anything new
        return _queue(rule, _dict(_EVENT_COLS, pending))
    available = injector.available_cents(rule["source_account_id"])
    if available is None or (rule["destination_account_id"] and
                             injector.available_cents(
                                 rule["destination_account_id"]) is None):
        return _blocked(rule, "An account is no longer enrolled; "
                              "nothing queued.")
    if rule["trigger_type"] == "threshold":
        if available < int(rule["threshold_cents"]):
            if not rule["threshold_armed"]:  # hysteresis: rearm, new epoch
                conn = db.get_conn()
                try:
                    conn.cursor().execute(db.q(
                        "UPDATE injector_automation_rules SET "
                        "threshold_armed = 1, threshold_epoch = "
                        "threshold_epoch + 1, updated_at = ? WHERE "
                        "rule_id = ? AND threshold_armed = 0"),
                        (db._now(), rule["rule_id"]))
                    conn.commit()
                finally:
                    conn.close()
            return None
        if not rule["threshold_armed"]:
            return None  # parked above the threshold: never a loop
        trigger_key, basis = (f"threshold:{int(rule['threshold_epoch'])}",
                              available)
    else:
        found = _next_injection(rule)
        if found is None:
            return None
        trigger_key, basis = found
    if rule["last_fired_at"] and int(rule["cooldown_seconds"]):
        last = datetime.fromisoformat(rule["last_fired_at"])
        if (datetime.now(timezone.utc) - last).total_seconds() \
                < int(rule["cooldown_seconds"]):
            return _blocked(rule, "Cooldown: trigger deferred, not dropped.")
    block = _gate_block(rule)
    if block:
        return _blocked(rule, block)
    spendable = available - int(rule["min_keep_cents"]) - _fee(rule)
    cap = _effective_cap(rule)
    if rule.get("exact_trigger_amount"):
        amount = int(basis)
        if amount > cap:
            return _blocked(rule, f"Exact deposit exceeds the effective cap ({cap} cents); refused, never clipped, nothing queued.")
        if amount > spendable:
            return _blocked(rule, "Injected pool minus min_keep_cents, fee and every hold does not cover the exact deposit; nothing queued.")
    elif rule["fixed_amount_cents"] is not None:
        amount = int(rule["fixed_amount_cents"])
        if amount > cap:
            return _blocked(rule, f"Fixed amount exceeds the effective "
                                  f"cap ({cap} cents: automation and "
                                  "existing rail caps); never silently "
                                  "changed, nothing queued.")
        if amount > spendable:
            return _blocked(rule, "Injected available money minus "
                                  "min_keep_cents, fee and every hold "
                                  "does not cover the fixed amount; "
                                  "nothing queued.")
    else:
        amount = min(basis * int(rule["percent_basis_points"]) // 10_000,
                     cap, spendable)
        if amount < 1:
            return _blocked(rule, "Percent amount is zero after caps, "
                                  "min_keep_cents and holds; nothing queued.")
    if (not rule["dry_run"] and rule.get("rule_daily_max_cents") is not None
            and _daily_fired_cents(rule["rule_id"]) + amount
            > int(rule["rule_daily_max_cents"])):
        return _blocked(rule, "Rule daily cap reached for today (UTC); nothing queued.")
    if not rule["dry_run"] and _daily_fired_cents() + amount \
            > daily_max_cents():
        return _blocked(rule, "INJECTOR_AUTOMATION_DAILY_MAX_CENTS "
                              "reached for today (UTC); nothing queued.")
    event = _claim(rule, trigger_key, amount, available,
                   dry=bool(rule["dry_run"]))
    if event is None:
        return None  # another evaluator claimed it; exactly once holds
    if rule["dry_run"]:
        mercury.audit("injector_automation_dry_run",
                      {"rule_id": rule["rule_id"], "amount_cents": amount,
                       "action_rail": rule["action_rail"]})
        return {"rule_id": rule["rule_id"], "outcome": "dry_run",
                "event": _public_event(event)}
    return _queue(rule, event)


POOL_RULE_ID = "mercury-pool-internal-v1"
POOL_RULE_SOURCE_REF_ENV = "INJECTOR_POOL_RULE_SOURCE_ACCOUNT_REF"
POOL_RULE_DESTINATION_REF_ENV = "INJECTOR_POOL_RULE_DESTINATION_ACCOUNT_REF"


def bootstrap_pool_rule() -> dict:
    """Idempotently create the bounded pool rule, DISABLED.

    Accounts are selected only by opaque enrolled-account refs from
    the environment (production code refuses raw env account IDs).
    Missing either ref is a no-op. Setting both refs is the operator
    instruction to create this disabled rule; it enables no gate,
    calls no provider, and moves nothing.
    """
    src = (os.getenv(POOL_RULE_SOURCE_REF_ENV) or "").strip()
    dst = (os.getenv(POOL_RULE_DESTINATION_REF_ENV) or "").strip()
    if not src or not dst:
        return {"configured": False, "created": False, "enabled": False}
    rule, created = create_rule(
        POOL_RULE_ID, trigger_type="injection", source_account_ref=src,
        destination_account_ref=dst, action_rail="internal_transfer",
        percent_basis_points=10_000, exact_trigger_amount=True,
        min_trigger_cents=10_000, max_trigger_cents=1_000_000,
        rule_daily_max_cents=1_000_000, min_keep_cents=0,
        allow_internal_credits=False, confirm=True)
    return {"configured": True, "created": created,
            "enabled": bool(rule["enabled"]), "rule": rule}


def _blocking_finding_summary(finding) -> dict:
    """Type/ref/status only: reconciliation refs are already hashed,
    and no rule, account or transaction identifier leaves here."""
    if isinstance(finding, str):
        return {"type": finding}
    if not isinstance(finding, dict):
        return {"type": "malformed_finding"}
    out = {"type": str(finding.get("type") or "malformed_finding")}
    for key in ("ref", "status"):
        if finding.get(key) is not None:
            out[key] = finding[key]
    return out


def evaluate(rule_ids=None, reconciliation_report=None) -> dict:
    """One evaluation of the enabled rules, reconciliation first.

    Kill switch off is a hard stop before any rule is even read and
    before any reconciliation read (the disabled pool-rule bootstrap
    above it is unchanged). While enabled in production, pool
    reconciliation is checked under the automation lock, before any
    rule is evaluated or queued: ``reconciliation_report`` when the
    caller ran it this same cycle (worker_aggregator), otherwise a
    fresh read-only check. That fresh check is safe inside
    injector.run_once -- pool reconciliation credits only through
    injector._apply and never re-enters the Injector or automation
    cycle -- and a check that raises queues nothing. Any blocking
    finding stops the whole evaluation: no rule evaluated, no claim,
    hold, job or order created, UNKNOWN still manual-only.

    ``rule_ids`` scopes the evaluation to those enabled rules only
    (an empty scope evaluates none); None keeps every enabled rule.
    No provider write either way.
    """
    bootstrap_pool_rule()
    if not automation_enabled():
        return {"enabled": False, "evaluated": 0, "results": [],
                "detail": "INJECTOR_AUTOMATION_ENABLED is false; zero "
                          "queueing, zero events, zero provider writes."}
    _production_only()
    mercury.init_mercury_db()
    lock = injector._acquire_cycle_lock(_LOCK, "automation")
    if lock is None:
        return {"enabled": True, "skipped": True, "evaluated": 0,
                "results": [], "detail": "Another automation evaluation "
                                         "is in progress; skipped."}
    try:
        # Lazy: money_safety reads the pool/Injector, so importing it
        # at module top would risk a cycle back into this module.
        import money_safety
        _report, blockers = money_safety.check_reconciliation(
            reconciliation_report)
        if blockers:
            findings = [_blocking_finding_summary(f) for f in blockers]
            types = sorted({f["type"] for f in findings})
            mercury.audit("injector_automation_reconciliation_blocked",
                          {"blocking_finding_types": types,
                           "blocking_findings": len(findings)})
            return {"enabled": True, "evaluated": 0, "results": [],
                    "blocked": True,
                    "block_reasons": ["reconciliation_blocking_findings"],
                    "blocking_finding_types": types,
                    "blocking_findings": findings,
                    "transfers_enabled": mercury.transfers_enabled(),
                    "detail": "Pool reconciliation reported blocking "
                              "findings; no rule evaluated and nothing "
                              "claimed, held or queued. Resolve them "
                              "(UNKNOWN is manual-only) and the next "
                              "cycle reconsiders the same triggers."}
        scope = None
        if rule_ids is not None:
            scope = ((rule_ids,) if isinstance(rule_ids, str)
                     else tuple(rule_ids))
        rules = []
        if scope is None or scope:
            conn = db.get_conn()
            try:
                cur = conn.cursor()
                sql = (f"SELECT {_RULE_COLS} FROM "
                       "injector_automation_rules WHERE environment = "
                       "'production' AND enabled = 1")
                args = ()
                if scope is not None:
                    sql += (" AND rule_id IN ("
                            + ", ".join("?" * len(scope)) + ")")
                    args = scope
                cur.execute(db.q(sql + " ORDER BY created_at, rule_id"),
                            args)
                rules = [_dict(_RULE_COLS, r) for r in cur.fetchall()]
            finally:
                conn.close()
        results = []
        for rule in rules:  # sequential: each hold is seen by the next
            try:
                result = _evaluate_rule(rule)
            except Exception as exc:
                logger.exception("Automation rule %s failed",
                                 rule["rule_id"])
                result = {"rule_id": rule["rule_id"], "outcome": "error",
                          "error_class": type(exc).__name__,
                          "detail": "Rule failed; other rules and "
                                    "Injector credits are unaffected."}
            if result is not None:
                results.append(result)
        return {"enabled": True, "evaluated": len(rules),
                "results": results,
                "transfers_enabled": mercury.transfers_enabled()}
    finally:
        lock.release()


def cycle() -> dict:
    """One full automation cycle, direct Mercury API end to end.

    1. Real Injector reads (mercury_worker runs injector.run_once
       first): GET /account/{id}/transactions per enrolled account and
       GET /accounts, no Plaid/provider in between; settled deposits
       credited, automation evaluated behind the scenes.
    2. Rules queue through the existing holds (internal job, or a
       CREATED external order a human must still approve).
    3. The existing worker syncs open jobs (reads) and sends at most
       one queued internal job (POST /transfer), then polls Mercury
       back with bounded backoff reads in the same cycle (SETTLED only
       if Mercury says both legs sent; pending stays pending), ONLY when
       MERCURY_TRANSFERS_ENABLED, caps, enrollment, the real Mercury
       balance and the Injector pool all pass; an automation job only
       exists if the kill switch, rule and gates already passed.
    Gates off: step 1 reads run per existing Injector behaviour, zero
    writes. External execution stays its own approved, gated path.
    Note the worker sends the oldest queued internal job, automation
    or manual, exactly like POST /v1/mercury/worker/run-once.
    """
    _production_only()
    out = mercury_worker.run_once()
    injected = out.get("injector") or {}
    return {"automation_enabled": automation_enabled(),
            "transfers_enabled": out.get("transfers_enabled"),
            "injector": out.get("injector"),
            "automation": injected.get("automation"),
            "synced": out.get("synced", []),
            "reconciliation": out.get("reconciliation"),
            "processed": out.get("processed"),
            "detail": out.get("detail"),
            "api_flow": "Mercury reads (transactions/accounts) -> "
                        "Injector credits -> automation rules/holds -> "
                        "worker sync/send (write only if every gate, "
                        "cap and real/injected balance check passes)"}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true",
                        help="one full cycle (Mercury reads, rules, worker), then exit")
    parser.add_argument("--interval", type=int, default=300,
                        help="evaluate the durable pool on this interval "
                             "(the Injector cycle is the normal trigger)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    while True:
        print(json.dumps(cycle(), default=str))
        if args.once:
            return
        time.sleep(max(args.interval, 30))


if __name__ == "__main__":
    main()
