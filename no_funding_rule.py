"""The No Funding Rule: no settled funding, exactly one ACH pull.

Default off (``NO_FUNDING_RULE_ENABLED=false``), and only ever a
*request source* for the aggregator's first stage -- it calls no
provider, writes no row, seeds and credits nothing. When Meg has
turned on every Plaid live gate and this rule, one aggregator cycle
may initiate one ACH debit through ``plaid_auth_funding.py`` if, and
only if, the settled pool is short of an explicit authorized target:

- **Settled funding means the Injector's authority only.**
  ``injector.pool_balance()`` available cents are credited Mercury
  deposits plus settled internal credits, minus outflows, reserved
  and spent holds. Manual/simulated seeds, pending deposits and
  settled-but-unlinked Plaid Ledger money are never in it. If that
  read fails, no account is enrolled, or the figure is not an
  integer, the rule blocks -- unavailable is never guessed as $0.
- **Hysteresis, not a pump.** Pool at or above
  ``NO_FUNDING_RULE_TARGET_CENTS`` (explicit host env, no default
  amount): no pull. Short: pull the exact shortfall, capped by the
  adapter's $1 default per-event and daily caps, under the recorded
  user consent named by ``NO_FUNDING_RULE_ACH_AUTHORIZATION_ID``.
  The adapter still rechecks consent, caps, Auth and Balance.
- **One debit in flight, ever.** Any existing funding event that is
  AUTHORIZATION_REQUIRED (an ambiguous/UNKNOWN write: manual-only,
  never resent by automation), PENDING, POSTED, SETTLED but not yet
  linked to a credited Mercury deposit, or a blocking RETURNED
  means no new pull. A linked, failed or acknowledged-returned
  event starts a cooldown (``NO_FUNDING_RULE_COOLDOWN_SECONDS``,
  default 86400) before the rule may trigger again, so settlement
  is waited for, never chased.
- **Deterministic event ID** from the rule, target and cooldown
  window, so every replay inside a window names the same debit and
  the adapter's idempotency (event ref as the Plaid authorization
  key, authorization_id as the create identifier) makes a second
  write impossible even if the checks above were raced.

After the pull the ordinary cycle takes over unchanged: bounded
poll, operator Ledger sweep outside this code, Injector credits the
real settled Mercury deposit once, sweep evidence links it, and only
then can the payer see the money. The rule removes the need to
pre-fund Mercury by hand; it removes no gate, cap or consent.
"""

from __future__ import annotations

import os
from datetime import datetime, timezone

import db
import injector
import plaid_auth_funding as paf

GATE = "NO_FUNDING_RULE_ENABLED"
RULE_ID = "no-funding-v1"
DEFAULT_COOLDOWN_SECONDS = 86_400
# An event in any of these states is money possibly in flight or a
# human's decision; the rule never stacks a second debit on it.
_OPEN = (paf.AUTHORIZATION_REQUIRED, paf.PENDING, paf.POSTED, paf.SETTLED)
_TERMINAL = (paf.FAILED, paf.RETURNED, paf.LINKED)


def enabled() -> bool:
    return (os.getenv(GATE) or "").strip().lower() == "true"


def _positive(name, default=None):
    raw = (os.getenv(name) or "").strip()
    if not raw:
        return default
    return int(raw) if raw.isdigit() and 0 < int(raw) <= 2**63 - 1 else None


def _out(status, reason=None, request=None, **kw) -> dict:
    return {"status": status, "reason": reason, "request": request,
            "rule": RULE_ID, "provider_calls": 0, "seeds": 0, **kw}


def _events() -> list[dict]:
    paf.init_db()
    conn = db.get_conn()
    try:
        cur = conn.cursor()
        cur.execute("SELECT event_ref, status, blocking, updated_at "
                    "FROM plaid_auth_funding_events "
                    "ORDER BY updated_at, event_ref")
        return [{"event_ref": r[0], "status": r[1],
                 "blocking": bool(r[2]), "updated_at": r[3]}
                for r in cur.fetchall()]
    finally:
        conn.close()


def evaluate(now=None) -> dict:
    """One rule evaluation: a request, no pull, or a block.

    Disabled touches no database. ``now`` is injectable for tests;
    production uses UTC. The caller (the aggregator) runs the
    adapter cycle either way, so existing events still poll and a
    returned ACH still blocks there with its own reason.
    """
    if not enabled():
        return _out("disabled", "disabled")
    now = now or datetime.now(timezone.utc)
    target = _positive("NO_FUNDING_RULE_TARGET_CENTS")
    cooldown = _positive("NO_FUNDING_RULE_COOLDOWN_SECONDS",
                         DEFAULT_COOLDOWN_SECONDS)
    authorization_id = (os.getenv("NO_FUNDING_RULE_ACH_AUTHORIZATION_ID")
                        or "").strip()
    if target is None or cooldown is None or not authorization_id:
        return _out("blocked", "no_funding_rule_unconfigured")
    try:
        events = _events()
    except Exception:
        return _out("blocked", "no_funding_evidence_unavailable")
    by_status = {e["status"] for e in events}
    if paf.AUTHORIZATION_REQUIRED in by_status:
        # The write may have executed. UNKNOWN is a human drill with
        # the same keys; automation neither resends nor replaces it.
        return _out("blocked", "ach_unknown_manual", target_cents=target)
    if any(e["status"] == paf.RETURNED and e["blocking"] for e in events):
        return _out("blocked", "ach_returned", target_cents=target)
    open_status = next((s for s in _OPEN if s in by_status), None)
    if open_status:
        return _out("no_pull",
                    "settled_unlinked" if open_status == paf.SETTLED
                    else "ach_in_flight",
                    target_cents=target, event_status=open_status)
    try:
        pool = injector.pool_balance()
        available = pool["available_cents"]
        if not pool["enrolled_accounts"] or isinstance(available, bool) \
                or not isinstance(available, int):
            raise ValueError("pool unavailable")
    except Exception:
        return _out("blocked", "settled_balance_unavailable",
                    target_cents=target)
    if available >= target:
        return _out("no_pull", "sufficient_settled_funding",
                    target_cents=target, available_cents=available)
    terminal = [e for e in events if e["status"] in _TERMINAL]
    if terminal:
        try:
            latest = max(datetime.fromisoformat(
                str(e["updated_at"]).replace("Z", "+00:00"))
                for e in terminal)
            if latest.tzinfo is None:
                latest = latest.replace(tzinfo=timezone.utc)
        except (ValueError, TypeError):
            return _out("blocked", "no_funding_evidence_unavailable",
                        target_cents=target)
        if (now - latest).total_seconds() < cooldown:
            return _out("no_pull", "cooldown", target_cents=target,
                        available_cents=available,
                        cooldown_seconds=cooldown)
    window = int(now.timestamp()) // cooldown
    event_id = f"{RULE_ID}:{target}:{cooldown}:{window}"
    if any(e["event_ref"] == paf._ref("event", event_id) for e in events):
        return _out("no_pull", "window_used", target_cents=target,
                    available_cents=available)
    shortfall = target - available
    amount = min(shortfall, paf.max_cents(), paf.daily_max_cents())
    return _out("request", "insufficient_settled_funding",
                request={"event_id": event_id, "amount_cents": amount,
                         "ach_authorization_id": authorization_id},
                target_cents=target, available_cents=available,
                shortfall_cents=shortfall, amount_cents=amount,
                cooldown_seconds=cooldown)


def status() -> dict:
    """Configuration only; no database touch, zero provider calls."""
    return {"no_funding_rule": RULE_ID, "enabled": enabled(),
            "target_configured":
                _positive("NO_FUNDING_RULE_TARGET_CENTS") is not None,
            "consent_record_configured": bool(
                (os.getenv("NO_FUNDING_RULE_ACH_AUTHORIZATION_ID")
                 or "").strip()),
            "cooldown_seconds": _positive(
                "NO_FUNDING_RULE_COOLDOWN_SECONDS",
                DEFAULT_COOLDOWN_SECONDS),
            "max_cents": paf.max_cents(),
            "daily_max_cents": paf.daily_max_cents(),
            "seeds_pool": False, "provider_calls": 0}
