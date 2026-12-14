"""Read-only Mercury fiat proof report.

One GET-shaped answer to "what is ready, and what is exactly missing?",
built only from state Blaze already owns: one read-only Mercury accounts
call (GET /accounts), the Injector pool/reconciliation, the movement
gates and caps, and the automation rule count.

Hard limits, by construction: this module makes no Mercury write,
enables no rail, creates no rule, changes no cap, gate or environment
variable, and moves no money. Only settled Mercury dollars recorded by
the Injector are fiat here; tokens (private-chain USDS, Base Sepolia
BTEST) are never read and never counted. If the Mercury read fails the
report says so and balances/drift are null -- a failed read is never
reported as $0.

Accounts are masked (last4 + opaque ref, never a full account/routing
number or full Mercury account ID) and no token, secret or recipient
PII appears anywhere. The reconciliation record does carry the full
Mercury transaction IDs the Injector already stored, because matching
a cent to Mercury's own record is the point of the report; the route
is operator-authenticated. Per-account movement capability is only
what Mercury itself returns (canReceiveTransactions /
canSendRealTimePayments); Mercury does not report ACH/wire/check per
account, so those are not guessed.
"""

from __future__ import annotations

import os
from datetime import datetime, timezone

import db
import injector
import injector_automation
import mercury
import movements

_RECORD_LIMIT = 100  # bounded: newest injections + outflows combined


def _dollars(cents: int | None) -> str:
    if cents is None:
        return "unknown"
    sign = "-" if cents < 0 else ""
    cents = abs(cents)
    return f"{sign}${cents // 100:,}.{cents % 100:02d}"


def _reconciliation_record(limit: int = _RECORD_LIMIT) -> list[dict]:
    """Bounded Injector record with Mercury transaction IDs.

    Deposits and external outflows the Injector already stored, newest
    first. Account IDs are masked; no counterparty is stored, so none
    can appear.
    """
    mercury.init_mercury_db()
    rows = []
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        for table, cols, direction in (
                ("mercury_injections", injector._COLS, "deposit"),
                ("mercury_external_outflows", injector._OUT_COLS, "outflow")):
            cur.execute(db.q(
                f"SELECT {cols} FROM {table} WHERE environment = ? "
                "ORDER BY first_seen_at DESC LIMIT ?"),
                (mercury.mercury_env(), min(int(limit), 500)))
            keys = [c.strip() for c in cols.split(",")]
            for row in cur.fetchall():
                d = dict(zip(keys, row))
                d.pop("environment", None)
                d["account"] = mercury.mask(d.pop("source_account_id"))
                d["direction"] = direction
                rows.append(d)
    finally:
        conn.close()
    rows.sort(key=lambda d: d.get("first_seen_at") or "", reverse=True)
    return rows[:limit]


def _gate_missing(name: str) -> list[str]:
    """Exact gates that are off for one rail, from actual environment."""
    gates = movements.gates()
    if name == "internal_transfer":
        return ([] if mercury.transfers_enabled()
                else ["gate off: MERCURY_TRANSFERS_ENABLED is not true"])
    rail = movements.RAILS.get(name)
    if rail is None:  # recipients / invoices / webhooks services
        gate = {"recipients": "RECIPIENTS_ENABLED",
                "invoices": "INVOICES_ENABLED",
                "webhooks": "WEBHOOKS_ENABLED"}[name]
        return [] if gates[gate] else [f"gate off: {gate} is not true"]
    missing = []
    if rail["external"] and not gates["MOVEMENTS_EXTERNAL_ENABLED"]:
        missing.append("gate off: MOVEMENTS_EXTERNAL_ENABLED is not true")
    if not gates[rail["gate"]]:
        missing.append(f"gate off: {rail['gate']} is not true")
    if rail["approval"] and not gates["MOVEMENT_APPROVAL_ENABLED"]:
        missing.append("gate off: MOVEMENT_APPROVAL_ENABLED is not true")
    return missing


def _rails(*, mercury_ok: bool, funded: bool, drift, rtp_accounts: int,
           pair_configured: bool) -> list[dict]:
    rows = []
    for row in movements.capabilities()["rails"]:
        name = row["rail"]
        rail = movements.RAILS.get(name)
        moves_money = name == "internal_transfer" or rail is not None
        missing = _gate_missing(name)
        if not mercury_ok:
            missing.append("Mercury accounts read failed; balances and "
                           "capabilities are unknown, not $0")
        if row["current_token_has_it"] == "no":
            missing.append(
                f"token scope: current token lacks {row['required_scope']}"
                "; a new Mercury token would be needed")
        elif row["current_token_has_it"] == "unknown":
            missing.append(
                f"token scope unknown: {row['required_scope']} is not "
                "documented, so the first real use may be refused")
        if name == "internal_transfer" and not pair_configured:
            missing.append("no confirmed production account pair")
        if moves_money and mercury_ok and not funded:
            missing.append("funded settled Mercury balance: Injector "
                           "available money is not above $0")
        if moves_money and drift:
            missing.append("Injector/Mercury drift is not zero; a human "
                           "must explain it before sending")
        if (rail and rail["method"] == "realTimePayment" and mercury_ok
                and rtp_accounts == 0):
            missing.append("no enrolled account where Mercury reports "
                           "canSendRealTimePayments=true")
        per_transfer = []
        if moves_money:
            per_transfer.append(
                "Gelgem's approval of the specific amount and destination "
                "for that transfer")
            if rail and rail["recipient"]:
                per_transfer.append(
                    "a recipient already in Mercury (recipient_id); bank "
                    "details are entered in Mercury, never stored in Blaze")
            if rail and rail["method"] in ("domesticWire",
                                           "internationalWire"):
                per_transfer.append("a wire purpose category")
            if rail and rail["approval"] and rail["method"] is not None:
                per_transfer.append(
                    "a Mercury approver different from the token creator")
        rows.append({**row,
                     "infrastructure_ready": not missing,
                     "missing_pieces": missing,
                     "per_transfer_requirements": per_transfer})
    return rows


def report() -> dict:
    """The full proof report. Production only: sandbox is dummy money."""
    if mercury.validate_environment() != "production":
        raise mercury.MercuryConfigError(
            "The fiat proof report is production only: sandbox balances "
            "are dummy money, not fiat.")

    enrolled = mercury.enrolled_accounts()
    enrolled_by_id = {r["account_id"]: r for r in enrolled}

    mercury_ok, mercury_error, live = True, None, []
    try:
        live = mercury.get_accounts()  # the only provider call: a GET
    except (mercury.MercuryRejected, mercury.MercuryUnknown,
            mercury.MercuryConfigError) as exc:
        mercury_ok, mercury_error = False, str(exc)[:350]

    accounts, balances, rtp_accounts = [], {}, 0
    for a in live:
        public = mercury.public_account(a)
        row = enrolled_by_id.get(a.get("id"))
        public["enrolled"] = row is not None
        public["role"] = row["role"] if row else None
        public["mercury_reported_capabilities"] = {
            "can_receive_transactions": public["can_receive_transactions"],
            "can_send_real_time_payments":
                public["can_send_real_time_payments"],
            "note": "Only what Mercury returns per account; ACH, wire "
                    "and check are not reported per account."}
        accounts.append(public)
        if row is not None:
            balances[a["id"]] = public["available_balance_cents"]
            if public["can_send_real_time_payments"] is True:
                rtp_accounts += 1
    missing_enrolled = [mercury.public_enrolled(r) for r in enrolled
                        if mercury_ok and r["account_id"] not in balances]

    pool = injector.pool_balance()
    recon = injector.reconciliation(balances=balances if mercury_ok else None)
    automation = injector_automation.status()
    config = mercury.configured_accounts()
    funded = pool["available_cents"] > 0
    rails = _rails(mercury_ok=mercury_ok, funded=funded,
                   drift=recon["drift"], rtp_accounts=rtp_accounts,
                   pair_configured=config is not None)

    if not mercury_ok:
        headline = ("Mercury could not be read, so real balances are "
                    "unknown -- not $0. Nothing was changed.")
    elif funded:
        headline = (f"Mercury is connected and the Injector has "
                    f"{_dollars(pool['available_cents'])} available. "
                    "No money was moved by this report.")
    else:
        headline = ("Mercury is connected, but there is no available "
                    "settled money to move yet. No money was moved by "
                    "this report.")
    summary = {
        "headline": headline,
        "mercury_connected": mercury_ok,
        "accounts_seen": len(accounts) if mercury_ok else None,
        "enrolled_accounts": len(enrolled),
        "available": _dollars(pool["available_cents"]),
        "held": _dollars(pool["held_cents"]),
        "reserved": _dollars(pool["reserved_cents"]),
        "pending_deposits": _dollars(pool["pending_deposits_cents"]),
        "drift": ("unknown (Mercury read failed)" if not mercury_ok else
                  "none -- Blaze and Mercury match to the cent"
                  if recon["drift"] is False else
                  f"{_dollars(recon['drift_cents'])} -- a human must "
                  "explain this" if recon["drift_cents"] is not None
                  else "unknown (an enrolled account was not returned "
                       "by Mercury)"),
        "automation_rules_on": automation["enabled_rules"],
        "rails_ready": [r["rail"] for r in rails
                        if r["infrastructure_ready"]],
        "what_this_is": "Read-only proof. Only settled Mercury dollars "
                        "count as fiat; USDS and BTEST tokens are never "
                        "counted. A real transfer still needs money "
                        "present and Gelgem's specific amount and "
                        "destination.",
    }

    return {
        "report": "mercury_fiat_proof",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "environment": "production", "currency": db.CURRENCY,
        "read_only": True, "money_moved": False,
        "mercury_read_ok": mercury_ok, "mercury_read_error": mercury_error,
        "summary": summary,
        "accounts": accounts,
        "enrolled_accounts_not_returned_by_mercury": missing_enrolled,
        "pool": {k: pool[k] for k in (
            "held_cents", "available_cents", "reserved_cents",
            "pending_deposits_cents", "pending_outflows_cents",
            "pending_spendable", "spent_cents",
            "internal_in_transit_cents", "enrolled_accounts", "accounts")},
        "reconciliation": recon,
        "caps": {
            "internal_max_transfer_cents": mercury.max_transfer_cents(),
            "internal_daily_max_cents": mercury.daily_max_cents(),
            "movement_max_cents": movements.max_cents(),
            "movement_daily_max_cents": movements.daily_max_cents(),
            "automation_max_cents": injector_automation.max_cents(),
            "automation_daily_max_cents":
                injector_automation.daily_max_cents()},
        "gates": {
            "mercury_transfers_enabled": mercury.transfers_enabled(),
            "plaid_payouts_enabled":
                (os.getenv("PAYOUTS_ENABLED") or "").strip().lower() == "true",
            "injector_enabled": injector.injector_enabled(),
            "automation_enabled": automation["automation_enabled"],
            **movements.gates()},
        "automation": {"rules": automation["rules"],
                       "enabled_rules": automation["enabled_rules"],
                       "automation_enabled": automation["automation_enabled"]},
        "confirmed_pair": config is not None,
        "rails": rails,
        "reconciliation_record": _reconciliation_record(),
        "reconciliation_record_limit": _RECORD_LIMIT,
    }
