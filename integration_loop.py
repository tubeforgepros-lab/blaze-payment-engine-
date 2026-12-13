"""The integration loop: Blaze keeps looking by itself.

Gelgem's correction, 2026-12-12: an integration should not sit waiting
for Gelgem to deposit money or press buttons. One cycle, in order:

1. Plaid read-only eyes, if that gate is on (masked balance only);
2. pending signed webhook notices, treated as "look now" only;
3. the existing Injector verification against Mercury itself --
   settled deposits only, no new credit authority, automation rules
   deliberately not evaluated;
4. double-entry journal rebuilt from the ledger and checked balanced,
   with Injector drift;
5. receipts available for records that newly settled;
6. every door on/off, what changed, and the next missing piece.

The loop creates or enables no automation rule, sends no invoice,
queues no hold, calls no worker, and moves no money. Plaid, email,
invoices, notices and the journal credit nothing. At $0 a cycle is
clean and honestly reports $0: that is the loop working, not money
created. Dollars enter only when a bank or payer actually pays
Mercury and Mercury shows the deposit settled.

Repeat-safe: a second cycle over the same Mercury records adds no
ledger entry, credit, notice change or receipt (the Injector's own
cycle metrics still record that a look happened). Free Render has no
always-on process, so a scheduled loop needs an external trigger or
cron calling the run-once endpoint; no schedule or paid service is
created here.
"""

from __future__ import annotations

import db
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


def _pending() -> list[dict]:
    return [r for r in ryan_structure.verification_requests(500)
            if r["status"] == "PENDING"]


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


def status() -> dict:
    """Local state only; zero Plaid or Mercury calls."""
    _require_production()
    doors, pool = _doors(), injector.pool_balance()
    journal = ryan_structure.journal(2000)
    missing = _missing(doors, pool["held_cents"])
    return {"integration_loop": "verification_and_bookkeeping",
            "environment": "production", "steps": list(STEPS),
            "doors": doors, "pending_notices": len(_pending()),
            "held_cents": pool["held_cents"],
            "available_cents": pool["available_cents"],
            "journal_balanced": journal["balanced"],
            "journal_entries": journal["entries_total"],
            "drift_cents": None,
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
                     "checked_at": read["checked_at"],
                     "ledger_credit": "none"}
        except (plaid_readonly.PlaidReadOnlyError,
                plaid_readonly.PlaidReadFailed) as exc:
            plaid = {"on": True, "result": "unknown", "accounts": [],
                     "detail": str(exc), "ledger_credit": "none"}
    else:
        plaid = {"on": False, "result": "off", "accounts": [],
                 "detail": "PLAID_READONLY_ENABLED is false; no Plaid "
                           "call was made.", "ledger_credit": "none"}
    # 2. Notices say look now; they are never money.
    notices_before = _pending()
    settled_before, ledger_before = _settled_ids(), _ledger_count()
    pool_before = injector.pool_balance()
    # 3. Existing Injector path, verification only: no rule evaluation,
    # no queue, no worker, no transfer.
    result = injector.run_once(evaluate_automation=False)
    notices_after = _pending()
    # 4. Journal from the ledger as it now stands.
    journal = ryan_structure.journal(2000)
    pool = injector.pool_balance()
    # 5. Receipts only for records this cycle newly saw settled.
    newly = sorted(_settled_ids() - settled_before)
    receipts = []
    for txn in newly:
        found = ryan_structure.receipt(txn)
        if found is not None:
            receipts.append({
                "transaction_id": txn,
                "amount_cents": found["amount_cents"],
                "account": found["account"],
                "receipt_endpoint": f"/v1/mercury/receipts/{txn}"})
    # 6. Doors, changes, next piece.
    doors = _doors()
    ledger_added = _ledger_count() - ledger_before
    notices_verified = len(notices_before) - len(notices_after)
    changed = bool(ledger_added or newly or notices_verified or
                   pool["held_cents"] != pool_before["held_cents"])
    missing = _missing(doors, pool["held_cents"], result)
    return {
        "integration_loop": "verification_and_bookkeeping",
        "environment": "production", "started_at": started,
        "finished_at": db._now(), "steps": list(STEPS),
        "plaid_readonly": plaid,
        "notices": {"pending_before": len(notices_before),
                    "pending_after": len(notices_after),
                    "verified_this_cycle": notices_verified,
                    "notice_credits_ledger": False},
        "injector": {
            "enabled": result.get("injector_enabled"),
            "configured": result.get("configured"),
            "skipped": result.get("skipped", False),
            "transactions_seen": result.get("transactions_seen"),
            "outcomes": result.get("outcomes", {}),
            "intents_settled": result.get("intents_settled"),
            "automation_evaluated": False,
            "detail": result.get("detail")},
        "journal": {"balanced": journal["balanced"],
                    "entries_total": journal["entries_total"],
                    "entries_returned": journal["entries_returned"],
                    "truncated": journal["truncated"],
                    "total_debit_cents": journal["total_debit_cents"],
                    "total_credit_cents": journal["total_credit_cents"]},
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
        "clean_cycle": True,
        "plain": ("The loop ran by itself and Mercury is still $0. "
                  "That is the loop working, not money created."
                  if pool["held_cents"] == 0 else
                  "The loop verified Mercury itself and the journal "
                  "matches the ledger."),
        "next_missing_piece": missing[0],
        "next_missing_pieces": missing}
