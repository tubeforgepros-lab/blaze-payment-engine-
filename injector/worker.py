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

LEDGER ORCHESTRATION (default OFF, gates LEDGER_ORCHESTRATION_ENABLED
and LEDGER_SWEEP_ENABLED): when orchestration is on, step 2 is driven
by this worker through injector/ledger.py instead of the manual
advance() sweep reference. Per master key, after pull settlement:

  -> Ledger balance read (/transfer/ledger/get): the settled amount
     must show in the Ledger's AVAILABLE balance (pending never counts)
  -> if the sweep gate is also on, ONE Ledger withdrawal
     (/transfer/ledger/withdraw, sweep key derived from the master key)
     to the Ledger's Dashboard-configured funding account; with the
     sweep gate off the stage is read-only tracking and never writes
  -> sweep status tracked read-only (/transfer/sweep/get) until
     settled; a returned/failed sweep never seeds or pushes
  -> only then the justified seed, whose record now also carries the
     Ledger balance evidence and the sweep id/status, and whose
     sweep_reference is the completed sweep id.

An ambiguous withdrawal outcome blocks the whole worker in UNKNOWN
(stage "ledger_sweep"), exactly like the pull/push legs, and is never
blindly resent; a definite 4xx rejection is recorded REJECTED. With
orchestration off, behavior is exactly the manual sweep-reference path
above.

DWOLLA RAIL (pull provider "dwolla", gates DWOLLA_ENABLED and
DWOLLA_PULL_ENABLED, both default OFF): for a record pulled through
Dwolla, the sweep stage above is replaced by the Dwolla credit stage
(injector/dwolla.py): the processed debit sits in Meg's Dwolla
balance, so the worker reads that balance, makes ONE Dwolla transfer
from the balance to the external funding source holding her Mercury
account details (credit key derived from the master key), tracks it
read-only to "processed", and uses the credit transfer id as the
seed's sweep reference -- then the same real-Mercury-balance recheck
gates the seed, exactly as on every rail. A failed/cancelled credit
never seeds or pushes; an ambiguous credit outcome blocks the worker
in UNKNOWN (stage "dwolla_credit") and is never blindly resent.

DWOLLA SANDBOX MODE (DWOLLA_SANDBOX_MODE, default OFF, sandbox env
only): for a Dwolla record in sandbox mode, the seed's destination
recheck and balance evidence resolve against the Dwolla sandbox
stand-ins instead of production Mercury (the processed credit
transfer's amount at the verified stand-in destination is the
evidence), and the push leg runs as a Dwolla transfer between the
stand-ins (Injector.push_seeded). Production Mercury is never read
or called. With the flag off, or in the production environment,
behavior is exactly the Mercury path above.

STRADDLE RAIL (pull provider "straddle", gates STRADDLE_ENABLED and
STRADDLE_PULL_ENABLED, both default OFF): for a record pulled through
Straddle, the sweep stage is the Straddle funding-event stage
(injector/straddle.py) -- read-only, because Straddle generates the
funding event itself: the paid charge settles to Meg's Mercury
account (Straddle's linked funding account) through a charge_deposit
funding event, so the worker reads that event (reconciled: the charge
must be inside the event's payment list), tracks it to "paid", and
uses the funding event id as the seed's sweep reference -- then the
same real-Mercury-balance recheck gates the seed, exactly as on every
rail. A failed/reversed funding event, or a charge reversed before
funding, never seeds or pushes.

STRADDLE SANDBOX MODE (STRADDLE_SANDBOX_MODE, default OFF,
non-production env only): for a Straddle record in sandbox mode, the
seed's destination recheck and balance evidence resolve against the
Straddle sandbox stand-ins instead of production Mercury (the paid
funding event's amount for the record's charge is the evidence), and
the push leg runs as ONE Straddle payout to the configured paykey
(Injector.push_seeded). Production Mercury is never read or called.
With the flag off, or in the production environment, behavior is
exactly the Mercury path above.

MOOV RAIL (pull provider "moov", gates MOOV_ENABLED and
MOOV_PULL_ENABLED, both default OFF): for a record pulled through
Moov, the sweep stage is the Moov wallet stage (injector/moov.py) --
read-only, because the settled ACH debit rests in Meg's Moov wallet:
the worker reads that wallet's available balance, and once it covers
the amount it records the settled pull transfer id as the seed's
sweep reference. The funds evidence for the seed is the wallet
balance itself (Moov money never moves through Mercury; in
production the destination binding is still rechecked against the
bound Mercury recipient, reads only). A failed/reversed debit never
seeds or pushes (poll_settlement ends it PULL_RETURNED first). The
push leg is a Moov transfer out of the wallet -- in sandbox mode a
test-account transfer (Injector.push_seeded), in production ONLY
through the assigned-account executor; there is no Mercury fallback
push on this rail.

MOOV SANDBOX MODE (MOOV_SANDBOX_MODE, default ON for this rail):
for a Moov record in sandbox mode, the seed's destination recheck
and balance evidence resolve against the Moov test account's
stand-ins (the account read and the wallet balance) instead of
production Mercury, and the push leg runs as ONE Moov transfer
inside the test account (Injector.push_seeded). Production Mercury
is never read or called. Moov has one API host for test and
production, so the flag alone governs; with it off, behavior is
exactly the production Moov path above.

PUSH-ONLY MODE (PUSH_ONLY_MODE, default OFF): with the mode on, the
worker executes ONLY the push leg. It never polls a pull and never
seeds: a claimed record is pushed only if it already carries a
justified seed (SEEDED, created before the mode was enabled), and
every other record is held untouched. New operations cannot be
created in this mode at all (Injector.one_push_and_go refuses), and
the balance-gated push itself runs through the double-entry ledger
orchestrator (execute_settled_push). With the flag off, behavior is
exactly as before.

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

from .core import derive_key
from .dwolla import CREDIT_DONE, CREDIT_FAILED
from .push_router import push_rail_readiness
from .errors import ProviderAmbiguous, ProviderDefinite, Refusal
from .ledger import SWEEP_DONE, SWEEP_FAILED
from .mercury import balance_cents
from .straddle import FUNDING_DONE, FUNDING_FAILED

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
                "push_only_mode": self.cfg.push_only_mode,
                "push_router_enabled": self.cfg.push_router_enabled,
                "push_rails": push_rail_readiness(
                    self.cfg, assigned=getattr(self.inj, "assigned", None)),
                "ledger_orchestration_enabled": self.cfg.ledger_orchestration_enabled,
                "ledger_sweep_enabled": self.cfg.ledger_sweep_enabled,
                "pull_provider": self.cfg.pull_provider,
                "dwolla_enabled": self.cfg.dwolla_enabled,
                "dwolla_pull_enabled": self.cfg.dwolla_pull_enabled,
                "straddle_enabled": self.cfg.straddle_enabled,
                "straddle_pull_enabled": self.cfg.straddle_pull_enabled,
                "moov_enabled": self.cfg.moov_enabled,
                "moov_pull_enabled": self.cfg.moov_pull_enabled,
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

    def _ledger_stage(self, r, now):
        """Ledger orchestration for one PULL_SETTLED record. Returns the
        record; seeding is allowed only when this leaves a completed
        sweep (ledger_sweep_id + settled status) on it. Read failures
        raise Refusal (the cycle holds and backs off, no write)."""
        ledger = self.inj.ledger
        key = r["idempotency_key"]
        if ledger is None:
            return r  # orchestration on but no Ledger client configured: hold
        bal = ledger.balance()  # read-only tracking, always first
        r = self.store.update(key, ledger_available_cents=bal["available_cents"],
                              ledger_observed_at=now.isoformat())
        if bal["available_cents"] < r["amount_cents"]:
            self.store.audit("ledger_waiting_available", key,
                             f"available={bal['available_cents']}")
            return r  # settled amount not yet available in the Ledger
        if r.get("ledger_sweep_id"):
            ev = ledger.sweep_status(r["ledger_sweep_id"])  # read-only
            r = self.store.update(key, ledger_sweep_status=ev["sweep_status"])
            if ev["sweep_status"] in SWEEP_FAILED:
                self.store.audit("ledger_sweep_failed", key, ev["sweep_status"])
                r = self.store.update(
                    key, error=f"Ledger sweep {ev['sweep_status']}; never seeded or pushed")
            elif ev["sweep_status"] in SWEEP_DONE and not r.get("sweep_reference"):
                r = self.store.update(key, sweep_reference=r["ledger_sweep_id"])
                self.store.audit("ledger_sweep_settled", key, r["ledger_sweep_id"])
            return r
        if not self.cfg.ledger_sweep_enabled:
            return r  # read-only tracking only; the write has its own gate
        sweep_key = derive_key(key, "sweep")
        r = self.store.update(key, ledger_sweep_idempotency_key=sweep_key)
        self.store.audit("ledger_sweep_submitting", key, sweep_key)
        try:
            res = ledger.withdraw(amount_cents=r["amount_cents"],
                                  idempotency_key=sweep_key)
        except ProviderDefinite as e:
            r = self.store.update(key, state="REJECTED", error=str(e)[:300])
            self.store.audit("ledger_sweep_rejected", key, str(e)[:200]); return r
        except ProviderAmbiguous as e:
            r = self.store.update(key, state="UNKNOWN", unknown_stage="ledger_sweep",
                                  error=str(e)[:300])
            self.store.audit("unknown", key, f"ledger_sweep: {str(e)[:200]}"); return r
        fields = {"ledger_sweep_id": res["sweep_id"],
                  "ledger_sweep_status": res["sweep_status"]}
        if res["sweep_status"] in SWEEP_DONE:
            fields["sweep_reference"] = res["sweep_id"]
        r = self.store.update(key, **fields)
        self.store.audit("ledger_sweep_initiated", key, res["sweep_id"])
        return r

    def _dwolla_stage(self, r, now):
        """Dwolla credit stage for one PULL_SETTLED Dwolla record: the
        debit is processed and the money sits in Meg's Dwolla balance.
        Returns the record; seeding is allowed only when this leaves a
        completed credit (dwolla_credit_id + processed status, its id
        recorded as the sweep reference) on it. The credit write is
        gated by DWOLLA_PULL_ENABLED (the Dwolla rail's write gate);
        with it off the stage is read-only tracking. Read failures
        raise Refusal (the cycle holds and backs off, no write)."""
        dwolla = self.inj.dwolla
        key = r["idempotency_key"]
        if dwolla is None:
            return r  # Dwolla rail selected but no client configured: hold
        bal = dwolla.balance()  # read-only tracking, always first
        r = self.store.update(key, dwolla_balance_cents=bal["available_cents"],
                              dwolla_observed_at=now.isoformat())
        if bal["available_cents"] < r["amount_cents"]:
            self.store.audit("dwolla_waiting_available", key,
                             f"available={bal['available_cents']}")
            return r  # settled amount not yet in the Dwolla balance
        if r.get("dwolla_credit_id"):
            ev = dwolla.credit_status(r["dwolla_credit_id"])  # read-only
            r = self.store.update(key, dwolla_credit_status=ev["credit_status"])
            if ev["credit_status"] in CREDIT_FAILED:
                self.store.audit("dwolla_credit_failed", key, ev["credit_status"])
                r = self.store.update(
                    key, error=f"Dwolla credit to Mercury {ev['credit_status']}; never seeded or pushed")
            elif ev["credit_status"] in CREDIT_DONE and not r.get("sweep_reference"):
                r = self.store.update(key, sweep_reference=r["dwolla_credit_id"])
                self.store.audit("dwolla_credit_processed", key, r["dwolla_credit_id"])
            return r
        if not self.cfg.dwolla_pull_enabled:
            return r  # read-only tracking only; the write has its gate
        credit_key = derive_key(key, "credit")
        r = self.store.update(key, dwolla_credit_idempotency_key=credit_key)
        self.store.audit("dwolla_credit_submitting", key, credit_key)
        try:
            res = dwolla.credit_to_mercury(amount_cents=r["amount_cents"],
                                           idempotency_key=credit_key)
        except ProviderDefinite as e:
            r = self.store.update(key, state="REJECTED", error=str(e)[:300])
            self.store.audit("dwolla_credit_rejected", key, str(e)[:200]); return r
        except ProviderAmbiguous as e:
            r = self.store.update(key, state="UNKNOWN", unknown_stage="dwolla_credit",
                                  error=str(e)[:300])
            self.store.audit("unknown", key, f"dwolla_credit: {str(e)[:200]}"); return r
        fields = {"dwolla_credit_id": res["credit_id"],
                  "dwolla_credit_status": res["credit_status"]}
        if res["credit_status"] in CREDIT_DONE:
            fields["sweep_reference"] = res["credit_id"]
        r = self.store.update(key, **fields)
        self.store.audit("dwolla_credit_initiated", key, res["credit_id"])
        return r

    def _straddle_stage(self, r, now):
        """Straddle funding-event stage for one PULL_SETTLED Straddle
        record: the charge is paid, and Straddle settles it to Meg's
        Mercury account through a charge_deposit funding event.
        Read-only -- Straddle generates the funding event itself, so
        there is no stage write and no stage gate beyond the rail's.
        Returns the record; seeding is allowed only when this leaves a
        completed funding event (straddle_funding_event_id + paid
        status, its id recorded as the sweep reference) on it. Read
        failures raise Refusal (the cycle holds and backs off)."""
        straddle = self.inj.straddle
        key = r["idempotency_key"]
        if straddle is None:
            return r  # Straddle rail selected but no client configured: hold
        ev = straddle.funding_evidence(r["pull_transaction_id"])  # read-only
        fields = {"straddle_funding_observed_at": now.isoformat()}
        if ev.get("funding_event_id"):
            fields["straddle_funding_event_id"] = ev["funding_event_id"]
            fields["straddle_funding_status"] = ev["funding_status"]
        r = self.store.update(key, **fields)
        status = ev.get("funding_status")
        if status in FUNDING_FAILED:
            self.store.audit("straddle_funding_failed", key, status)
            r = self.store.update(
                key, error=f"Straddle funding event {status}; never seeded or pushed")
        elif status in FUNDING_DONE and not r.get("sweep_reference"):
            r = self.store.update(key, sweep_reference=r["straddle_funding_event_id"])
            self.store.audit("straddle_funding_paid", key,
                             r["straddle_funding_event_id"])
        elif (not ev.get("funding_event_id")
                and ev.get("charge_status") in FUNDING_FAILED):
            self.store.audit("straddle_charge_unfunded_failed", key,
                             ev["charge_status"])
            r = self.store.update(
                key, error=f"Straddle charge {ev['charge_status']} before funding; never seeded or pushed")
        return r

    def _moov_stage(self, r, now):
        """Moov wallet stage for one PULL_SETTLED Moov record: the
        ACH debit completed and the funds rest in Meg's Moov wallet.
        Read-only -- the push leg (Injector.push_seeded) is the only
        Moov stage write. Returns the record; seeding is allowed only
        once the wallet's available balance covers the amount, at
        which point the settled pull transfer id is recorded as the
        sweep reference (this rail's settled-evidence anchor). Read
        failures raise Refusal (the cycle holds and backs off)."""
        moov = self.inj.moov
        key = r["idempotency_key"]
        if moov is None:
            return r  # Moov rail selected but no client configured: hold
        bal = moov.balance()  # read-only tracking, always first
        r = self.store.update(key, moov_balance_cents=bal["available_cents"],
                              moov_observed_at=now.isoformat())
        if bal["available_cents"] < r["amount_cents"]:
            self.store.audit("moov_waiting_available", key,
                             f"available={bal['available_cents']}")
            return r  # settled amount not yet available in the wallet
        if not r.get("sweep_reference"):
            r = self.store.update(key, sweep_reference=r["pull_transaction_id"])
            self.store.audit("moov_pull_settled_in_wallet", key,
                             r["pull_transaction_id"])
        return r

    def _seed(self, r, now):
        """Create the justified seed, or hold. Returns the record."""
        if not self.cfg.seeder_enabled:
            return r  # seeder gate off
        if r.get("pull_provider") == "moov":
            r = self._moov_stage(r, now)
            if r["state"] != "PULL_SETTLED":
                return r  # (the stage itself never changes state)
            if not r.get("sweep_reference"):
                return r  # wallet balance does not cover yet: no seed
        elif r.get("pull_provider") == "straddle":
            r = self._straddle_stage(r, now)
            if r["state"] != "PULL_SETTLED":
                return r  # (the stage itself never changes state)
            if not (r.get("straddle_funding_event_id")
                    and r.get("straddle_funding_status") in FUNDING_DONE
                    and r.get("sweep_reference")):
                return r  # funding event still in flight: no seed yet
        elif r.get("pull_provider") == "dwolla":
            r = self._dwolla_stage(r, now)
            if r["state"] != "PULL_SETTLED":
                return r  # UNKNOWN / REJECTED decided inside the stage
            if not (r.get("dwolla_credit_id")
                    and r.get("dwolla_credit_status") in CREDIT_DONE
                    and r.get("sweep_reference")):
                return r  # Dwolla credit still in flight: no seed yet
        elif self.cfg.ledger_orchestration_enabled:
            r = self._ledger_stage(r, now)
            if r["state"] != "PULL_SETTLED":
                return r  # UNKNOWN / REJECTED decided inside the stage
            if not (r.get("ledger_sweep_id")
                    and r.get("ledger_sweep_status") in SWEEP_DONE
                    and r.get("sweep_reference")):
                return r  # Ledger stage still in progress: no seed yet
        elif not r.get("sweep_reference"):
            return r  # Ledger money not swept yet (manual reference path)
        if r.get("pull_provider") == "dwolla" and self.inj.dwolla_sandbox_mode():
            # Sandbox mode: the destination recheck and the balance
            # evidence resolve against the Dwolla sandbox stand-ins
            # (the processed credit transfer's amount at the verified
            # stand-in destination); production Mercury is never read.
            self.inj._check_destination_sandbox()
            available = self.inj.sandbox_destination_evidence(r)
            if available is None or available < r["amount_cents"]:
                return r  # credit not confirmed at the destination yet
        elif r.get("pull_provider") == "straddle" and self.inj.straddle_sandbox_mode():
            # Sandbox mode: the destination recheck and the balance
            # evidence resolve against the Straddle sandbox stand-ins
            # (the paid funding event's amount for this charge);
            # production Mercury is never read. The seed's
            # justification still rests on the funding-event evidence
            # gathered by _straddle_stage above.
            self.inj._check_destination_straddle_sandbox()
            available = self.inj.straddle_sandbox_evidence(r)
            if available is None or available < r["amount_cents"]:
                return r  # funding amount not confirmed for this charge yet
        elif r.get("pull_provider") == "moov" and self.inj.moov_sandbox_mode():
            # Sandbox mode: the destination recheck and the balance
            # evidence resolve against the Moov test account's
            # stand-ins (the account read and the wallet balance once
            # the pull reads settled); production Mercury is never
            # read. The seed's justification still rests on the
            # wallet evidence gathered by _moov_stage above.
            self.inj._check_destination_moov_sandbox()
            available = self.inj.moov_sandbox_evidence(r)
            if available is None or available < r["amount_cents"]:
                return r  # wallet balance not confirmed for this pull yet
        elif r.get("pull_provider") == "moov":
            # Production Moov: the destination binding is rechecked
            # (Mercury reads only -- Moov money never moves through
            # Mercury); the funds evidence is the Moov wallet balance
            # itself, re-read at seed time.
            self.inj._check_destination()  # bound Chase ••9804, again
            available = self.inj.moov_wallet_balance(r)
            if available is None or available < r["amount_cents"]:
                return r  # settled funds not confirmed in the wallet
        else:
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
                "ledger_available_cents": r.get("ledger_available_cents"),
                "ledger_observed_at": r.get("ledger_observed_at"),
                "ledger_sweep_id": r.get("ledger_sweep_id"),
                "ledger_sweep_status": r.get("ledger_sweep_status"),
                "dwolla_balance_cents": r.get("dwolla_balance_cents"),
                "dwolla_observed_at": r.get("dwolla_observed_at"),
                "dwolla_credit_id": r.get("dwolla_credit_id"),
                "dwolla_credit_status": r.get("dwolla_credit_status"),
                "straddle_funding_event_id": r.get("straddle_funding_event_id"),
                "straddle_funding_status": r.get("straddle_funding_status"),
                "straddle_funding_observed_at": r.get("straddle_funding_observed_at"),
                "moov_balance_cents": r.get("moov_balance_cents"),
                "moov_observed_at": r.get("moov_observed_at"),
                "created_at": now.isoformat()}
        seed["justification_hash"] = justification_hash(seed)
        seed, created = self.store.insert_seed(seed)
        if created:
            self.store.audit("seed_justified", r["idempotency_key"],
                             f"{REASON} {seed['justification_hash']}")
        return self.store.update(r["idempotency_key"], state="SEEDED", error=None)

    def _process(self, r, now):
        if self.cfg.push_only_mode:
            # Push-only mode (PUSH_ONLY_MODE): the worker never polls
            # a pull and never seeds -- its only action is the push
            # leg, for a record that already carries a justified seed
            # (created before the mode was enabled). Everything else
            # is held untouched.
            if r["state"] == "SEEDED":
                r = self.inj.push_seeded(r["idempotency_key"])  # gates decide
            return r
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
