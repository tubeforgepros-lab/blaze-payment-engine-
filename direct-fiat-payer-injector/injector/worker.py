"""Background worker: the AUTHORITATIVE, justified seeder.

Assumption (also in the README): "justified" means every seed is
justified by settled provider evidence and carries an audit
justification record; no manual or unbacked seeding.

Only this worker creates seed records -- there is no seed API endpoint
and Injector.seed() refuses. A seed is created exactly once per master
idempotency key (the seeds table's primary key) and only when ALL of
these are true at the same time:

  1. the authorized ACH pull is SETTLED by provider evidence
     (a returned/failed pull never seeds),
  2. a Plaid Ledger -> Mercury sweep reference is recorded, and
  3. Mercury shows a real available balance covering the amount,
     with the bound Chase ••9804 destination rechecked.

The justification record carries the master and derived keys, provider
transfer id, amount, settled status and timestamp (provider's if it
exposes one, otherwise when settlement was observed), sweep reference,
balance evidence, reason code and a hash of all of it. Seeding records
that real, settled money is present; it does not create money.

Gates: WORKER_ENABLED and SEEDER_ENABLED both default OFF, separate
from the injector/pull/push gates. Worker on + seeder off = it only
polls settlement read-only. The push after a seed still requires the
existing master + push gates.

Mechanics: one locked cycle at a time (Postgres advisory lock),
durable leased claims, exponential backoff, UNKNOWN blocks the whole
worker, replay/restart can never duplicate a seed, pull or push
(stable keys + primary keys + states), graceful stop.
"""
import hashlib
import json
import os
import threading
from datetime import datetime, timedelta, timezone

from .errors import Refusal
from .mercury import balance_cents

REASON = "SETTLED_ACH_PULL_SWEEP_AND_BALANCE_CONFIRMED"


def justification_hash(seed):
    raw = json.dumps({k: v for k, v in seed.items()
                      if k not in ("justification_hash", "created_at")},
                     sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(raw).hexdigest()


class SeederWorker:
    def __init__(self, injector, owner=None, clock=None):
        self.inj = injector
        self.cfg = injector.cfg
        self.store = injector.store
        self.owner = owner or f"worker-{os.getpid()}"
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.stop_event = threading.Event()
        self._status = {"cycles": 0, "last_cycle_at": None, "last_result": None}

    def status(self):
        return {"worker_enabled": self.cfg.worker_enabled,
                "seeder_enabled": self.cfg.seeder_enabled,
                "owner": self.owner, "stopped": self.stop_event.is_set(),
                **self._status}

    def stop(self):
        self.stop_event.set()

    def _backoff(self, r, now):
        attempts = int(r.get("attempts") or 0) + 1
        delay = min(self.cfg.worker_backoff_max_seconds,
                    self.cfg.worker_backoff_base_seconds * 2 ** min(attempts - 1, 10))
        self.store.release_claim(r["idempotency_key"], self.owner,
                                 next_attempt_at=(now + timedelta(seconds=delay)).isoformat(),
                                 attempts=attempts)

    def _seed(self, r, now):
        """Create the justified seed, or hold. Returns the record."""
        if not self.cfg.seeder_enabled or not r.get("sweep_reference"):
            return r  # seeder gate off, or Ledger money not swept yet
        account = self.inj._check_destination()  # bound Chase ••9804, again
        available = balance_cents(account)
        if available < r["amount_cents"]:
            return r  # sweep not really in Mercury; an unbacked seed is refused
        seed = {"master_key": r["idempotency_key"],
                "pull_idempotency_key": r["pull_idempotency_key"],
                "push_idempotency_key": r["push_idempotency_key"],
                "pull_transaction_id": r["pull_transaction_id"],
                "amount_cents": r["amount_cents"],
                "settled_status": r["pull_status"],
                "settled_observed_at": r.get("settled_observed_at"),
                "sweep_reference": r["sweep_reference"],
                "mercury_available_cents": available,
                "balance_observed_at": now.isoformat(),
                "reason_code": REASON,
                "created_at": now.isoformat()}
        seed["justification_hash"] = justification_hash(seed)
        seed, created = self.store.insert_seed(seed)
        if created:
            self.store.audit("seed_justified", r["idempotency_key"],
                             f"{REASON} {seed['justification_hash']}")
        return self.store.update(r["idempotency_key"], state="SEEDED", error=None)

    def _process(self, r, now):
        if r["state"] == "PULL_PENDING":
            r = self.inj.poll_settlement(r)  # read-only provider evidence
        if r["state"] == "PULL_SETTLED":
            r = self._seed(r, now)
        if r["state"] == "SEEDED":
            r = self.inj.push_seeded(r["idempotency_key"])  # gates decide
        return r

    def run_cycle(self):
        if not self.cfg.worker_enabled:
            self._status["last_result"] = "worker_disabled"
            return {"result": "worker_disabled", "claimed": 0}
        with self.store.worker_cycle_lock() as got:
            if not got:
                self._status["last_result"] = "cycle_lock_held_elsewhere"
                return {"result": "cycle_lock_held_elsewhere", "claimed": 0}
            now = self.clock()
            claimed = self.store.claim_due(
                self.owner, now.isoformat(),
                (now + timedelta(seconds=self.cfg.worker_lease_seconds)).isoformat())
            outcomes = {}
            for r in claimed:
                if self.stop_event.is_set():
                    self.store.release_claim(r["idempotency_key"], self.owner)
                    continue
                try:
                    out = self._process(r, now)
                except Refusal as e:  # provider read failed etc: back off, no write
                    self.store.audit("worker_hold", r["idempotency_key"], e.code)
                    self._backoff(r, now)
                    outcomes[r["idempotency_key"]] = f"hold:{e.code}"
                    continue
                outcomes[r["idempotency_key"]] = out["state"]
                if out["state"] in ("PULL_PENDING", "PULL_SETTLED", "SEEDED"):
                    self._backoff(out, now)  # still waiting on bank/gates/sweep
                else:
                    self.store.release_claim(r["idempotency_key"], self.owner)
            self._status.update(cycles=self._status["cycles"] + 1,
                                last_cycle_at=now.isoformat(), last_result="ok")
            return {"result": "ok", "claimed": len(claimed), "outcomes": outcomes}

    def run_forever(self):
        while not self.stop_event.is_set():
            self.run_cycle()
            self.stop_event.wait(max(1, self.cfg.worker_interval_seconds))
