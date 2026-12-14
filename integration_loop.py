"""The integration loop: Blaze keeps looking by itself.

Gelgem's correction, 2026-12-12: an integration should not sit waiting
for Gelgem to deposit money or press buttons. One cycle, in order:

1. Plaid read-only eyes, if that gate is on (masked balance only);
2. pending signed webhook notices, treated as "look now" only;
3. the existing Injector verification against Mercury itself --
   settled deposits only, no new credit authority, automation rules
   deliberately not evaluated;
4. persisted double-entry journal checked by SQL totals (no slice,
   so no entry count can truncate it), with Injector drift and
   Gelgem's dual layers reported plainly (dual_ledger.py);
5. receipts available for records that newly settled;
6. every door on/off, what changed, and the next missing piece.

The loop creates or enables no automation rule, sends no invoice,
queues no hold, calls no worker, and moves no money. Plaid, email,
invoices, notices and the journal credit nothing. A cycle is CLEAN
only when Mercury was actually polled, every enrolled balance came
back, drift is zero on every account, nothing was truncated, and no
malformed/unknown/mismatch record appeared; disabled, skipped,
truncated or failed is said plainly and is never "verified" or $0.
Parsing is reading correctly; mirroring is the copy matching. Plaid
is the bridge that reads the source side, Mercury is the receiving
side, and the two-sided mirror shows both without crediting anything.
Dollars enter only when a bank or payer actually pays Mercury and
Mercury shows the deposit settled.

Repeat-safe: a second cycle over the same Mercury records adds no
ledger entry, credit, notice change or receipt (the Injector's own
cycle metrics still record that a look happened). Free Render has no
always-on process, so a scheduled loop needs an external trigger or
cron calling the run-once endpoint; no schedule or paid service is
created here.
"""

from __future__ import annotations

import db
import dual_ledger
import injector
import injector_automation
import mercury
import movements
import plaid_readonly
import ryan_structure

STEPS = ("plaid_readonly_eyes", "webhook_notices_look_now",
         "injector_mercury_verification", "journal_ledger_check",
         "receipts_for_newly_settled", "doors_and_next_missing_piece")


def _require_production() -> None:
    if mercury.validate_environment() != "production":
        raise mercury.MercuryConfigError(
            "The integration loop is Mercury production only.")
    mercury.init_mercury_db()


def _settled_ids() -> set[str]:
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT transaction_id FROM mercury_injections "
            "WHERE environment = 'production' AND status = 'CREDITED' "
            "AND mercury_status = 'sent'")
        return {r[0] for r in cur.fetchall()}
    finally:
        conn.close()


def _ledger_count() -> int:
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(db.q("SELECT COUNT(*) FROM ledger_entries "
                         "WHERE account_id = ?"), ("mercury_production",))
        return int(cur.fetchone()[0])
    finally:
        conn.close()


def _doors() -> dict:
    gates = movements.gates()
    rules = injector_automation.status()
    return {
        "plaid_readonly": plaid_readonly.enabled(),
        "mercury_invoices": gates["INVOICES_ENABLED"],
        "signed_webhooks": gates["WEBHOOKS_ENABLED"],
        "injector": injector.injector_enabled(),
        "journal_and_ledger": True, "receipts": True,
        "automation_rules_total": rules["rules"],
        "automation_rules_enabled": rules["enabled_rules"],
        "loop_evaluates_rules": False, "loop_sends_invoices": False,
        "loop_moves_money": False,
        "mercury_transfers_gate": mercury.transfers_enabled()}


def _missing(doors: dict, held_cents: int, injector_result=None) -> list[str]:
    missing = []
    if injector_result is not None and injector_result.get("configured") is False:
        missing.append("a confirmed Mercury source account")
    if not doors["injector"]:
        missing.append("INJECTOR_ENABLED turned back on")
    if held_cents == 0:
        missing.append("a bank or payer actually pays Mercury; the "
                       "loop will see the settled deposit by itself")
    if not doors["plaid_readonly"]:
        missing.append("optional: Gelgem's Plaid read-only credentials "
                       "and Link item, then specific approval to turn "
                       "PLAID_READONLY_ENABLED on")
    if not doors["mercury_invoices"]:
        missing.append("optional: a real payer and Gelgem's specific "
                       "approval before invoices are enabled or sent")
    missing.append("free Render needs an external trigger or cron for "
                   "scheduled cycles; none is created here")
    return missing



BAD_OUTCOMES = ("malformed_transaction", "unknown_status",
                "direction_mismatch", "account_mismatch",
                "amount_mismatch", "status_mismatch")


def _source_plaid(fresh_read=None) -> dict:
    """Source side of the mirror. Plaid reads; it never credits, holds
    or settles. Off/no-check balances are null, never $0."""
    gate = plaid_readonly.enabled()
    cfg = plaid_readonly.status()
    latest = plaid_readonly.latest_source_check()
    last = None
    if latest is not None:
        last = {"account_mask": latest["account_mask"],
                "account_ref": latest["account_ref"],
                "amount_checked_cents": latest["amount_cents"],
                "available_cents": latest["available_cents"],
                "currency": latest["currency"],
                "result": latest["result"],
                "checked_at": latest["checked_at"],
                "age_seconds": latest["age_seconds"],
                "stale": latest["stale"],
                "time_valid": latest["time_valid"]}
    if not gate:
        state = "off"
    elif not cfg["configured"]:
        state = "not_configured"
    elif fresh_read is not None:
        state = "read" if fresh_read.get("result") == "read" else "unknown"
    elif latest is None:
        state = "no_check"
    elif latest["stale"]:
        state = "stale"
    elif latest["result"] == "unknown" or latest["available_cents"] is None:
        state = "unknown"
    else:
        state = "fresh"
    # Sandbox dummy money can be read, but never completes or proves
    # the production mirror.
    known = bool(cfg["plaid_environment"] == "production" and (
        (state == "read" and fresh_read and any(
            a.get("available_cents") is not None
            for a in fresh_read.get("accounts", [])))
        or (state == "fresh" and last
            and last["available_cents"] is not None)))
    return {"state": state, "gate_enabled": gate,
            "configured": cfg["configured"],
            "environment": cfg["plaid_environment"],
            "dummy_money": cfg["plaid_environment"] == "sandbox",
            "current_balance_known": known,
            "fresh_read": fresh_read, "last_source_check": last,
            "information_only": True, "credits_ledger": False,
            "external_hold": False, "paid_or_settled": False}


def _account_mirror(a: dict, polled: bool) -> dict:
    mercury_cents = a.get("mercury_available_cents") if polled else None
    drift = a.get("drift_cents") if polled else None
    return {"account_ref": a.get("account_ref"),
            "account_last4": a.get("account_last4") or a.get("account"),
            "role": a.get("role"),
            "blaze_held_cents": a.get("held_cents"),
            "blaze_available_cents": a.get("available_cents"),
            "mercury_available_cents": mercury_cents,
            "drift_cents": drift,
            "matched": None if drift is None else drift == 0,
            "truncated": a.get("truncated") if polled else None,
            "outcomes": a.get("outcomes", {}) if polled else {}}


def _receiving(pool: dict, result=None) -> dict:
    """Receiving side. Status makes no Mercury call: not_polled, with
    Mercury fields null -- local Blaze figures are not bank proof."""
    if result is None or result.get("accounts") is None:
        if result is not None and result.get("failed_unknown"):
            state = "failed_unknown"
        elif result is not None and result.get("skipped"):
            state = "skipped"
        else:
            state = "not_polled"
        accounts = [_account_mirror(a, False) for a in pool["accounts"]]
        return {"state": state, "truncated": None, "outcomes": {},
                "accounts": accounts,
                "consolidated": {
                    "blaze_held_cents": pool["held_cents"],
                    "blaze_available_cents": pool["available_cents"],
                    "mercury_available_cents": None, "drift_cents": None},
                "detail": (result or {}).get("detail")}
    accounts = [_account_mirror(a, True) for a in result["accounts"]]
    outcomes = result.get("outcomes", {})
    if not accounts or any(a["mercury_available_cents"] is None
                           for a in accounts):
        state = "unknown"
    elif any(a["drift_cents"] for a in accounts):
        state = "drift"
    elif result.get("truncated") or any(outcomes.get(k) for k in BAD_OUTCOMES):
        state = "unknown"
    else:
        state = "matched"
    return {"state": state, "truncated": bool(result.get("truncated")),
            "outcomes": outcomes, "accounts": accounts,
            "consolidated": {
                "blaze_held_cents": pool["held_cents"],
                "blaze_available_cents": pool["available_cents"],
                "mercury_available_cents": result.get("mercury_available_cents"),
                "drift_cents": result.get("drift_cents")},
            "detail": result.get("detail")}


def _mirror(pool, result=None, fresh_read=None) -> dict:
    source, receiving = _source_plaid(fresh_read), _receiving(pool, result)
    complete = bool(source["state"] in ("fresh", "read")
                    and source["current_balance_known"]
                    and receiving["state"] == "matched"
                    and not receiving["truncated"])
    return {"source_plaid": source, "receiving_mercury": receiving,
            "complete": complete,
            "plain": ("Both sides read and the receiving copy matches "
                      "Mercury. Plaid information credited nothing."
                      if complete else
                      f"Mirror incomplete: Plaid source is "
                      f"{source['state']}, Mercury receiving is "
                      f"{receiving['state']}. Nothing was credited by "
                      "the mirror.")}


def _cycle_state(result, journal) -> tuple[bool, str, list[str]]:
    reasons = []
    if result.get("failed_unknown"):
        return False, "failed_unknown", ["Mercury read failed; outcome unknown"]
    if result.get("skipped"):
        return False, "skipped", ["another Injector cycle was in progress"]
    if result.get("accounts") is None:
        return False, "not_polled", [result.get("detail")
                                     or "Mercury was not polled"]
    accounts, outcomes = result["accounts"], result.get("outcomes", {})
    if not accounts:
        reasons.append("no enrolled account was polled")
    if any(a.get("mercury_available_cents") is None for a in accounts):
        reasons.append("a Mercury balance is missing/unknown")
    if result.get("truncated"):
        reasons.append("Mercury transaction window truncated")
    if not journal["balanced"]:
        reasons.append("journal not balanced (missing lines, unknown "
                       "kind or unbalanced entry)")
    bad = [k for k in BAD_OUTCOMES if outcomes.get(k)]
    if bad:
        reasons.append("unresolved records: " + ", ".join(bad))
    drift = bool(result.get("drift")) or any(
        a.get("drift_cents") for a in accounts)
    if result.get("drift_cents") is None and accounts:
        reasons.append("drift unknown")
    if drift:
        return False, "drift", reasons + ["Mercury and Blaze differ"]
    if reasons:
        state = ("incomplete" if result.get("truncated")
                 or not journal["balanced"] else "unknown")
        return False, state, reasons
    return True, "clean", []


def status() -> dict:
    """Local state only; zero Plaid or Mercury calls."""
    _require_production()
    doors, pool = _doors(), injector.pool_balance()
    journal = ryan_structure.journal_totals()
    missing = _missing(doors, pool["held_cents"])
    return {"integration_loop": "verification_and_bookkeeping",
            "environment": "production", "steps": list(STEPS),
            "doors": doors,
            "pending_notices": ryan_structure.pending_notice_count(),
            "held_cents": pool["held_cents"],
            "available_cents": pool["available_cents"],
            "journal_balanced": journal["balanced"],
            "journal_balanced_by_construction": True,
            "journal_truncated": False,
            "dual_layers": dual_ledger.summary(pool, journal),
            "journal_entries": journal["entries_total"],
            "drift_cents": None, "clean_cycle": False,
            "cycle_state": "not_polled",
            "mirror": _mirror(pool),
            "drift_detail": "Unknown in status: drift needs a Mercury "
                            "read, which only run-once makes.",
            "provider_calls": 0, "money_moved": False,
            "next_missing_piece": missing[0],
            "next_missing_pieces": missing,
            "run_once_endpoint": "/v1/mercury/integration-loop/run-once"}


def run_once() -> dict:
    _require_production()
    started = db._now()
    # 1. Eyes only. A Plaid failure is unknown and never stops the
    # Mercury verification or becomes $0/enough.
    if plaid_readonly.enabled():
        try:
            read = plaid_readonly.balances()
            plaid = {"on": True, "result": "read",
                     "accounts": read["accounts"],
                     "refused_rows": read.get("refused_rows", 0),
                     "plaid_environment": read["plaid_environment"],
                     "dummy_money": read.get("dummy_money", False),
                     "checked_at": read["checked_at"],
                     "enough_result": "not_evaluated",
                     "ledger_credit": "none"}
        except (plaid_readonly.PlaidReadOnlyError,
                plaid_readonly.PlaidReadFailed) as exc:
            plaid = {"on": True, "result": "unknown", "accounts": [],
                     "detail": str(exc),
                     "enough_result": "not_evaluated",
                     "ledger_credit": "none"}
    else:
        plaid = {"on": False, "result": "off", "accounts": [],
                 "detail": "PLAID_READONLY_ENABLED is false; no Plaid "
                           "call was made.",
                 "enough_result": "not_evaluated", "ledger_credit": "none"}
    # 2. Notices say look now; they are never money.
    notices_before = ryan_structure.pending_notice_count()
    settled_before, ledger_before = _settled_ids(), _ledger_count()
    pool_before = injector.pool_balance()
    # 3. Existing Injector path, verification only: no rule evaluation,
    # no queue, no worker, no transfer. A Mercury read failure is a
    # structured unknown, never a 500 and never clean: records seen
    # before the failure may have been applied, and a rerun is
    # repeat-safe (idempotent credits), so rerun to learn the truth.
    try:
        result = injector.run_once(evaluate_automation=False)
    except (mercury.MercuryRejected, mercury.MercuryUnknown) as exc:
        result = {"injector_enabled": injector.injector_enabled(),
                  "configured": True, "skipped": False,
                  "failed_unknown": True, "outcomes": {},
                  "detail": f"Mercury read failed ({exc}); outcome "
                            "unknown, some records may have been "
                            "applied before the failure. Rerun is "
                            "repeat-safe."}
    notices_after = ryan_structure.pending_notice_count()
    notices_verified = int(result.get("notices_verified") or 0)
    # 4. Journal from the ledger as it now stands.
    journal = ryan_structure.journal_totals()
    pool = injector.pool_balance()
    clean, cycle_state, reasons = _cycle_state(result, journal)
    # 5. Receipts only for records this cycle newly saw settled.
    # Opaque ref in the URL; full Mercury IDs never leave here.
    newly = sorted(_settled_ids() - settled_before)
    receipts = []
    for txn in newly:
        found = ryan_structure.receipt(txn)
        if found is not None:
            receipts.append({
                "transaction_id": mercury.mask(txn),
                "receipt_ref": found["receipt_ref"],
                "amount_cents": found["amount_cents"],
                "account": found["account"],
                "receipt_endpoint":
                    f"/v1/mercury/receipts/{found['receipt_ref']}"})
    # 6. Doors, changes, next piece.
    doors = _doors()
    ledger_added = _ledger_count() - ledger_before
    changed = bool(ledger_added or newly or notices_verified or
                   pool["held_cents"] != pool_before["held_cents"])
    missing = _missing(doors, pool["held_cents"], result)
    if clean and pool["held_cents"] == 0:
        plain = ("The loop polled Mercury itself and Mercury is still "
                 "$0. That is the loop working, not money created.")
    elif clean:
        plain = ("Mercury balances match what Blaze holds on every "
                 "account; the journal is balanced by construction.")
    else:
        plain = (f"Cycle {cycle_state}, not clean: "
                 + "; ".join(reasons)
                 + ". Local Blaze figures alone are not bank proof.")
    return {
        "integration_loop": "verification_and_bookkeeping",
        "environment": "production", "started_at": started,
        "finished_at": db._now(), "steps": list(STEPS),
        "plaid_readonly": plaid,
        "mirror": _mirror(pool, result,
                          plaid if plaid["on"] else None),
        "notices": {"pending_before": notices_before,
                    "pending_after": notices_after,
                    "verified_this_cycle": notices_verified,
                    "verification": result.get("notices_verification"),
                    "notice_credits_ledger": False},
        "injector": {
            "enabled": result.get("injector_enabled"),
            "configured": result.get("configured"),
            "skipped": result.get("skipped", False),
            "failed_unknown": bool(result.get("failed_unknown")),
            "transactions_seen": result.get("transactions_seen"),
            "truncated": result.get("truncated"),
            "outcomes": result.get("outcomes", {}),
            "accounts": result.get("accounts", []),
            "intents_settled": result.get("intents_settled"),
            "automation_evaluated": False,
            "detail": result.get("detail")},
        "journal": {"balanced": journal["balanced"],
                    "balanced_by_construction": True,
                    "matches_bank": None,
                    "entries_total": journal["entries_total"],
                    "entries_journaled": journal["entries_journaled"],
                    "entries_missing_lines":
                        journal["entries_missing_lines"],
                    "unknown_kinds": journal["unknown_kinds"],
                    "totals_source": journal["totals_source"],
                    "truncated": False,
                    "total_debit_cents": journal["total_debit_cents"],
                    "total_credit_cents": journal["total_credit_cents"]},
        "dual_layers": dual_ledger.summary(pool, journal),
        "drift_cents": result.get("drift_cents"),
        "drift": result.get("drift"),
        "held_cents": pool["held_cents"],
        "available_cents": pool["available_cents"],
        "reserved_cents": pool["reserved_cents"],
        "pending_deposits_cents": pool["pending_deposits_cents"],
        "newly_settled_receipts": receipts,
        "changed": changed,
        "changes": {"ledger_entries_added": ledger_added,
                    "newly_settled": len(newly),
                    "notices_verified": notices_verified,
                    "held_cents_before": pool_before["held_cents"],
                    "held_cents_after": pool["held_cents"]},
        "doors": doors, "rules_created_or_enabled": 0,
        "invoices_sent": 0, "transfers_made": 0, "money_moved": False,
        "clean_cycle": clean, "cycle_state": cycle_state,
        "clean_reasons": reasons, "plain": plain,
        "next_missing_piece": missing[0],
        "next_missing_pieces": missing}
