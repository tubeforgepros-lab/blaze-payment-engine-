"""Bounded, read-only reconciliation polling. No writes, ever.

This module knows nothing about Mercury or money. It only repeats a
caller-supplied READ (one status sync) while the caller says the item
is still pending, with exponential backoff, jitter, and hard bounds
on attempts, per-item elapsed time, and (optionally) a shared cycle
deadline. It can therefore never settle anything by itself: only the
caller's sync, acting on provider evidence, may change a state.

Deliberate non-features, because the request behind this module could
be misread as asking for them:

- No pre-settlement. Polling a pending transaction more often does
  not finish it sooner, and nothing here marks an item settled before
  the provider says so. If the bounds run out while it is pending, it
  stays pending for the next cycle.
- No write retry. The sync callable must be read-only; a write is
  attempted at most once by the worker/movement code, outside here.
- No guessing. A read error, an unrecognised status, or an UNKNOWN
  outcome is reported, never converted into a state change.

Env (all optional, clamped, invalid values fall back to defaults):
  RECONCILIATION_POLL_ATTEMPTS=5            (1..10, reads per item)
  RECONCILIATION_POLL_INITIAL_SECONDS=1     (0..30)
  RECONCILIATION_POLL_MAX_INTERVAL_SECONDS=5 (0..60)
  RECONCILIATION_POLL_MAX_ELAPSED_SECONDS=15 (0..120, per item)
  RECONCILIATION_POLL_BACKOFF_MULTIPLIER=2  (1..4)
  RECONCILIATION_POLL_JITTER=0.2            (0..0.5, +/- fraction)
  RECONCILIATION_CYCLE_MAX_ITEMS=20         (1..100)
  RECONCILIATION_CYCLE_MAX_ELAPSED_SECONDS=20 (0..180, whole sweep)

Defaults are sized for the free HTTP run-once triggers: at most about
1+2+4+5 = 12s of sleeping after one write, and a sweep stops starting
new sleeps after 20s. ACH/checks take days, so for those the loop is
only a quick re-check; later cycles do the real waiting. Lower the
elapsed bounds if an HTTP timeout in front of the app is tighter.

Clock, sleep and randomness are injectable so tests never really
sleep and can assert the exact bounds.
"""

from __future__ import annotations

import os
import random
import time


def _num(name, default, low, high, cast=float):
    try:
        value = cast(os.getenv(name) or default)
    except (TypeError, ValueError):
        value = cast(default)
    return max(low, min(high, value))


def config() -> dict:
    return {
        "attempts": _num("RECONCILIATION_POLL_ATTEMPTS", 5, 1, 10, int),
        "initial_seconds": _num(
            "RECONCILIATION_POLL_INITIAL_SECONDS", 1, 0, 30),
        "max_interval_seconds": _num(
            "RECONCILIATION_POLL_MAX_INTERVAL_SECONDS", 5, 0, 60),
        "max_elapsed_seconds": _num(
            "RECONCILIATION_POLL_MAX_ELAPSED_SECONDS", 15, 0, 120),
        "backoff_multiplier": _num(
            "RECONCILIATION_POLL_BACKOFF_MULTIPLIER", 2, 1, 4),
        "jitter": _num("RECONCILIATION_POLL_JITTER", 0.2, 0, 0.5),
        "cycle_max_items": _num(
            "RECONCILIATION_CYCLE_MAX_ITEMS", 20, 1, 100, int),
        "cycle_max_elapsed_seconds": _num(
            "RECONCILIATION_CYCLE_MAX_ELAPSED_SECONDS", 20, 0, 180),
    }


def poll_pending(sync_once, pending_statuses, *, cfg=None, deadline=None,
                 sleep=None, clock=None, random_fn=None,
                 stop_outcomes=("no_evidence", "amount_mismatch")):
    """Repeat ``sync_once()`` -> (item, outcome) while item is pending.

    The first read is immediate. Between reads: exponential backoff
    from initial_seconds, jittered by +/- the jitter fraction, then
    clamped to max_interval_seconds. A sleep is never started if it
    would cross the per-item elapsed bound or the cycle deadline, so
    sleeping alone cannot exceed either. (One provider read already
    in flight can still take its own HTTP time; that is the read
    timeout's bound, not this loop's.)

    Returns (item, metrics). ``outcome`` strings come from the caller;
    "read_error" is counted and otherwise treated like any other
    still-pending read: no state change is made here.
    """
    cfg = cfg or config()
    sleep = time.sleep if sleep is None else sleep
    clock = time.monotonic if clock is None else clock
    random_fn = random.random if random_fn is None else random_fn
    start = clock()
    item, outcome, attempts, read_errors, delays = None, None, 0, 0, []
    stopped = "attempts_exhausted"
    while attempts < cfg["attempts"]:
        item, outcome = sync_once()
        attempts += 1
        read_errors += outcome == "read_error"
        if item is None or item.get("status") not in pending_statuses:
            stopped = "not_pending"
            break
        if outcome in stop_outcomes:
            # No transaction ID to read, or evidence that does not match
            # this item: re-reading seconds later cannot fix either.
            stopped = outcome
            break
        if attempts >= cfg["attempts"]:
            break
        delay = cfg["initial_seconds"] * (
            cfg["backoff_multiplier"] ** (attempts - 1))
        delay *= 1 + cfg["jitter"] * (2 * random_fn() - 1)
        delay = max(0.0, min(cfg["max_interval_seconds"], delay))
        now = clock()
        if now - start + delay > cfg["max_elapsed_seconds"]:
            stopped = "max_elapsed"
            break
        if deadline is not None and now + delay > deadline:
            stopped = "cycle_deadline"
            break
        delays.append(round(delay, 3))
        sleep(delay)
    return item, {"attempts": attempts, "read_errors": read_errors,
                  "delays_seconds": delays, "last_outcome": outcome,
                  "stopped": stopped,
                  "elapsed_seconds": round(clock() - start, 3),
                  "status": (item or {}).get("status")}


def skipped(status, reason) -> dict:
    """Metrics for an item deliberately not polled (UNKNOWN, deadline)."""
    return {"attempts": 0, "read_errors": 0, "delays_seconds": [],
            "last_outcome": reason, "stopped": reason,
            "elapsed_seconds": 0.0, "status": status}
