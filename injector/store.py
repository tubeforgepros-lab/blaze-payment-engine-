"""Durable store: injections, audit, justified seeds, worker claims.

Seeds are a separate table whose primary key is the master idempotency
key, so a seed can exist exactly once per operation. insert_seed() is
called from injector/worker.py only -- there is no API or manual seed
path (Injector.seed() refuses). Worker claims are durable leases on the
injection row; one worker cycle at a time is enforced by a cycle lock
(Postgres advisory lock, or a process lock for the in-memory store).
"""
import threading
from contextlib import contextmanager
from copy import deepcopy

from .errors import Refusal

COUNTED = ("PULL_SUBMITTING", "PULL_PENDING", "PULL_SETTLED", "SEEDED",
           "PUSH_SUBMITTING", "SUBMITTED", "UNKNOWN")
WORKER_STATES = ("PULL_PENDING", "PULL_SETTLED", "SEEDED")
FIELDS = ("idempotency_key", "request_hash", "amount_cents", "method", "state",
          "destination_last4", "pull_idempotency_key", "push_idempotency_key",
          "pull_transaction_id", "pull_status", "sweep_reference", "unknown_stage",
          "provider_transaction_id", "provider_status", "error", "created_date",
          "settled_observed_at", "claim_owner", "claim_expires_at",
          "next_attempt_at", "attempts",
          "ledger_available_cents", "ledger_observed_at",
          "ledger_sweep_id", "ledger_sweep_status",
          "ledger_sweep_idempotency_key",
          "pull_provider",
          "dwolla_balance_cents", "dwolla_observed_at",
          "dwolla_credit_id", "dwolla_credit_status",
          "dwolla_credit_idempotency_key",
          "straddle_funding_event_id", "straddle_funding_status",
          "straddle_funding_observed_at",
          "moov_balance_cents", "moov_observed_at")
ASSIGNED_FIELDS = ("provider", "provider_customer_id", "funding_source_id",
                   "status", "created_at", "updated_at")
JOURNAL_FIELDS = ("entry_id", "master_key", "posting_type", "memo",
                  "postings", "prev_hash", "entry_hash", "created_at")
SEED_FIELDS = ("master_key", "pull_idempotency_key", "push_idempotency_key",
               "pull_transaction_id", "amount_cents", "settled_status",
               "settled_observed_at", "sweep_reference",
               "mercury_available_cents", "balance_observed_at",
               "reason_code", "justification_hash", "created_at",
               "ledger_available_cents", "ledger_observed_at",
               "ledger_sweep_id", "ledger_sweep_status",
               "dwolla_balance_cents", "dwolla_observed_at",
               "dwolla_credit_id", "dwolla_credit_status",
               "straddle_funding_event_id", "straddle_funding_status",
               "straddle_funding_observed_at",
               "moov_balance_cents", "moov_observed_at")


def _check_insert(records, record, daily_cap):
    if any(r["state"] == "UNKNOWN" for r in records):
        raise Refusal("unknown_blocking",
                      "An UNKNOWN operation blocks new commands until manual recovery", 409)
    total = sum(r["amount_cents"] for r in records
                if r["created_date"] == record["created_date"] and r["state"] in COUNTED)
    if total + record["amount_cents"] > daily_cap:
        raise Refusal("daily_cap_exceeded", "Daily cap exceeded", 400)


def _due(r, now):
    return (r["state"] in WORKER_STATES
            and (not r.get("next_attempt_at") or r["next_attempt_at"] <= now)
            and (not r.get("claim_expires_at") or r["claim_expires_at"] <= now))


class InMemoryStore:
    def __init__(self):
        self.records = {}; self.seeds = {}; self.audits = []
        self.assigned_accounts = {}; self.webhook_events = {}
        self.journal = []
        self.lock = threading.Lock(); self._cycle = threading.Lock()

    @contextmanager
    def worker_cycle_lock(self):
        got = self._cycle.acquire(blocking=False)
        try:
            yield got
        finally:
            if got:
                self._cycle.release()

    def get(self, key):
        r = self.records.get(key)
        return deepcopy(r) if r else None

    def insert(self, record, daily_cap):
        with self.lock:
            if record["idempotency_key"] in self.records:
                return deepcopy(self.records[record["idempotency_key"]]), False
            _check_insert(list(self.records.values()), record, daily_cap)
            self.records[record["idempotency_key"]] = deepcopy(record)
            return deepcopy(record), True

    def update(self, key, **fields):
        with self.lock:
            self.records[key].update(fields)
            return deepcopy(self.records[key])

    def audit(self, event, key, detail=""):
        self.audits.append({"event": event, "idempotency_key": key, "detail": detail})

    # Double-entry journal (injector/double_entry/): append-only,
    # exactly once per entry_id, hash-chained by the journal itself.
    def append_journal_entry(self, entry):
        with self.lock:
            for e in self.journal:
                if e["entry_id"] == entry["entry_id"]:
                    return deepcopy(e), False
            self.journal.append(deepcopy(entry))
            return deepcopy(entry), True

    def list_journal_entries(self, master_key=None):
        with self.lock:
            return [deepcopy(e) for e in self.journal
                    if master_key is None or e["master_key"] == master_key]

    def last_journal_entry(self):
        with self.lock:
            return deepcopy(self.journal[-1]) if self.journal else None

    def claim_due(self, owner, now, lease_until, limit=20):
        with self.lock:
            if any(r["state"] == "UNKNOWN" for r in self.records.values()):
                return []  # UNKNOWN blocks the worker too; manual recovery first
            due = [r for r in self.records.values() if _due(r, now)][:limit]
            for r in due:
                r.update(claim_owner=owner, claim_expires_at=lease_until)
            return deepcopy(due)

    def release_claim(self, key, owner, next_attempt_at=None, attempts=None):
        with self.lock:
            r = self.records.get(key)
            if r and r.get("claim_owner") == owner:
                r.update(claim_owner=None, claim_expires_at=None,
                         next_attempt_at=next_attempt_at)
                if attempts is not None:
                    r["attempts"] = attempts

    def insert_seed(self, seed):
        """Worker-only by construction (see module docstring). Exactly once."""
        with self.lock:
            if seed["master_key"] in self.seeds:
                return deepcopy(self.seeds[seed["master_key"]]), False
            self.seeds[seed["master_key"]] = deepcopy(seed)
            return deepcopy(seed), True

    def get_seed(self, key):
        s = self.seeds.get(key)
        return deepcopy(s) if s else None

    def put_assigned_account(self, record):
        """One assigned account per provider (Meg's design: one assigned
        account per rail). Upserts by provider; identifiers only, the
        rail token itself never enters the store."""
        with self.lock:
            self.assigned_accounts[record["provider"]] = deepcopy(record)
            return deepcopy(record)

    def get_assigned_account(self, provider):
        r = self.assigned_accounts.get(provider)
        return deepcopy(r) if r else None

    def record_webhook(self, provider, webhook_id, event_type, entity_id):
        """Record a verified webhook exactly once per webhook-id.
        Returns True when newly recorded, False for a redelivery.
        Notification only: this never advances money state."""
        with self.lock:
            key = (provider, webhook_id)
            if key in self.webhook_events:
                return False
            self.webhook_events[key] = {"event_type": event_type,
                                        "entity_id": entity_id}
            return True


class PostgresStore:
    def __init__(self, url):
        import psycopg
        from psycopg.rows import dict_row
        self.psycopg = psycopg; self.dict_row = dict_row; self.url = url
        self._init()

    def _conn(self):
        return self.psycopg.connect(self.url, row_factory=self.dict_row)

    @contextmanager
    def worker_cycle_lock(self):
        # Session advisory lock: one worker cycle across every process.
        conn = self._conn()
        try:
            got = conn.execute(
                "SELECT pg_try_advisory_lock(9804002) AS got").fetchone()["got"]
            yield bool(got)
        finally:
            conn.close()  # closing the session releases the lock

    def _init(self):
        with self._conn() as c:
            c.execute("""CREATE TABLE IF NOT EXISTS injections(
              idempotency_key TEXT PRIMARY KEY, request_hash TEXT NOT NULL,
              amount_cents BIGINT NOT NULL, method TEXT NOT NULL, state TEXT NOT NULL,
              destination_last4 TEXT NOT NULL, provider_transaction_id TEXT,
              provider_status TEXT, error TEXT, created_date DATE NOT NULL,
              created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
              updated_at TIMESTAMPTZ NOT NULL DEFAULT now())""")
            for col in ("pull_idempotency_key", "push_idempotency_key",
                        "pull_transaction_id", "pull_status", "sweep_reference",
                        "unknown_stage", "settled_observed_at", "claim_owner",
                        "claim_expires_at", "next_attempt_at",
                        "ledger_observed_at", "ledger_sweep_id",
                        "ledger_sweep_status", "ledger_sweep_idempotency_key",
                        "pull_provider", "dwolla_observed_at",
                        "dwolla_credit_id", "dwolla_credit_status",
                        "dwolla_credit_idempotency_key",
                        "straddle_funding_event_id", "straddle_funding_status",
                        "straddle_funding_observed_at", "moov_observed_at"):
                c.execute(f"ALTER TABLE injections ADD COLUMN IF NOT EXISTS {col} TEXT")
            c.execute("ALTER TABLE injections ADD COLUMN IF NOT EXISTS attempts BIGINT NOT NULL DEFAULT 0")
            c.execute("ALTER TABLE injections ADD COLUMN IF NOT EXISTS ledger_available_cents BIGINT")
            c.execute("ALTER TABLE injections ADD COLUMN IF NOT EXISTS dwolla_balance_cents BIGINT")
            c.execute("ALTER TABLE injections ADD COLUMN IF NOT EXISTS moov_balance_cents BIGINT")
            c.execute("""CREATE TABLE IF NOT EXISTS injection_audit(
              id BIGSERIAL PRIMARY KEY, event TEXT NOT NULL, idempotency_key TEXT,
              detail TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now())""")
            c.execute("""CREATE TABLE IF NOT EXISTS assigned_accounts(
              provider TEXT PRIMARY KEY, provider_customer_id TEXT,
              funding_source_id TEXT, status TEXT,
              created_at TEXT, updated_at TEXT)""")
            c.execute("""CREATE TABLE IF NOT EXISTS journal_entries(
              seq BIGSERIAL PRIMARY KEY, entry_id TEXT UNIQUE NOT NULL,
              master_key TEXT, posting_type TEXT, memo TEXT,
              postings_json TEXT NOT NULL, prev_hash TEXT, entry_hash TEXT,
              created_at TEXT)""")
            c.execute("""CREATE TABLE IF NOT EXISTS webhook_events(
              provider TEXT NOT NULL, webhook_id TEXT NOT NULL,
              event_type TEXT, entity_id TEXT,
              received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
              PRIMARY KEY (provider, webhook_id))""")
            c.execute("""CREATE TABLE IF NOT EXISTS justified_seeds(
              master_key TEXT PRIMARY KEY REFERENCES injections(idempotency_key),
              pull_idempotency_key TEXT NOT NULL, push_idempotency_key TEXT NOT NULL,
              pull_transaction_id TEXT NOT NULL, amount_cents BIGINT NOT NULL,
              settled_status TEXT NOT NULL, settled_observed_at TEXT,
              sweep_reference TEXT NOT NULL, mercury_available_cents BIGINT NOT NULL,
              balance_observed_at TEXT NOT NULL, reason_code TEXT NOT NULL,
              justification_hash TEXT NOT NULL, created_at TEXT NOT NULL)""")
            for col, typ in (("ledger_available_cents", "BIGINT"),
                             ("ledger_observed_at", "TEXT"),
                             ("ledger_sweep_id", "TEXT"),
                             ("ledger_sweep_status", "TEXT"),
                             ("dwolla_balance_cents", "BIGINT"),
                             ("dwolla_observed_at", "TEXT"),
                             ("dwolla_credit_id", "TEXT"),
                             ("dwolla_credit_status", "TEXT"),
                             ("straddle_funding_event_id", "TEXT"),
                             ("straddle_funding_status", "TEXT"),
                             ("straddle_funding_observed_at", "TEXT"),
                             ("moov_balance_cents", "BIGINT"),
                             ("moov_observed_at", "TEXT")):
                c.execute(f"ALTER TABLE justified_seeds ADD COLUMN IF NOT EXISTS {col} {typ}")

    @staticmethod
    def _norm(r):
        if not r:
            return None
        r = dict(r); r["created_date"] = str(r["created_date"])
        r.pop("created_at", None); r.pop("updated_at", None)
        return r

    def get(self, key):
        with self._conn() as c:
            return self._norm(c.execute(
                "SELECT * FROM injections WHERE idempotency_key=%s", (key,)).fetchone())

    def insert(self, record, daily_cap):
        with self._conn() as c:
            c.execute("SELECT pg_advisory_xact_lock(9804001)")
            existing = c.execute("SELECT * FROM injections WHERE idempotency_key=%s",
                                 (record["idempotency_key"],)).fetchone()
            if existing:
                return self._norm(existing), False
            rows = [self._norm(r) for r in c.execute(
                "SELECT * FROM injections WHERE state='UNKNOWN' OR created_date=%s",
                (record["created_date"],)).fetchall()]
            _check_insert(rows, record, daily_cap)
            c.execute(f"INSERT INTO injections({','.join(FIELDS)}) "
                      f"VALUES ({','.join(['%s'] * len(FIELDS))})",
                      tuple(record.get(f) for f in FIELDS))
            return dict(record), True

    def update(self, key, **fields):
        allowed = set(FIELDS) - {"idempotency_key", "request_hash",
                                 "amount_cents", "created_date"}
        fields = {k: v for k, v in fields.items() if k in allowed}
        sets = ", ".join(f"{k}=%s" for k in fields)
        with self._conn() as c:
            return self._norm(c.execute(
                f"UPDATE injections SET {sets},updated_at=now() "
                "WHERE idempotency_key=%s RETURNING *",
                (*fields.values(), key)).fetchone())

    def audit(self, event, key, detail=""):
        with self._conn() as c:
            c.execute("INSERT INTO injection_audit(event,idempotency_key,detail) "
                      "VALUES (%s,%s,%s)", (event, key, detail[:500]))

    # Double-entry journal (injector/double_entry/): append-only,
    # exactly once per entry_id (UNIQUE), ordered by seq.
    @staticmethod
    def _journal_norm(r):
        if not r:
            return None
        import json as _json
        return {"entry_id": r["entry_id"], "master_key": r["master_key"],
                "posting_type": r["posting_type"], "memo": r["memo"],
                "postings": _json.loads(r["postings_json"]),
                "prev_hash": r["prev_hash"], "entry_hash": r["entry_hash"],
                "created_at": r["created_at"]}

    def append_journal_entry(self, entry):
        import json as _json
        with self._conn() as c:
            row = c.execute(
                "INSERT INTO journal_entries(entry_id,master_key,posting_type,"
                "memo,postings_json,prev_hash,entry_hash,created_at) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s) "
                "ON CONFLICT (entry_id) DO NOTHING RETURNING *",
                (entry["entry_id"], entry["master_key"], entry["posting_type"],
                 entry["memo"], _json.dumps(entry["postings"]), entry["prev_hash"],
                 entry["entry_hash"], entry["created_at"])).fetchone()
            if row:
                return self._journal_norm(row), True
            return self._journal_norm(c.execute(
                "SELECT * FROM journal_entries WHERE entry_id=%s",
                (entry["entry_id"],)).fetchone()), False

    def list_journal_entries(self, master_key=None):
        with self._conn() as c:
            if master_key is None:
                rows = c.execute(
                    "SELECT * FROM journal_entries ORDER BY seq").fetchall()
            else:
                rows = c.execute(
                    "SELECT * FROM journal_entries WHERE master_key=%s "
                    "ORDER BY seq", (master_key,)).fetchall()
            return [self._journal_norm(r) for r in rows]

    def last_journal_entry(self):
        with self._conn() as c:
            return self._journal_norm(c.execute(
                "SELECT * FROM journal_entries ORDER BY seq DESC LIMIT 1"
            ).fetchone())

    def claim_due(self, owner, now, lease_until, limit=20):
        with self._conn() as c:
            if c.execute("SELECT 1 FROM injections WHERE state='UNKNOWN' LIMIT 1").fetchone():
                return []  # UNKNOWN blocks the worker too
            rows = c.execute(
                """UPDATE injections SET claim_owner=%s, claim_expires_at=%s,
                     updated_at=now()
                   WHERE idempotency_key IN (
                     SELECT idempotency_key FROM injections
                     WHERE state = ANY(%s)
                       AND (next_attempt_at IS NULL OR next_attempt_at <= %s)
                       AND (claim_expires_at IS NULL OR claim_expires_at <= %s)
                     ORDER BY created_at LIMIT %s FOR UPDATE SKIP LOCKED)
                   RETURNING *""",
                (owner, lease_until, list(WORKER_STATES), now, now, limit)).fetchall()
            return [self._norm(r) for r in rows]

    def release_claim(self, key, owner, next_attempt_at=None, attempts=None):
        with self._conn() as c:
            c.execute("""UPDATE injections SET claim_owner=NULL, claim_expires_at=NULL,
                           next_attempt_at=%s, attempts=COALESCE(%s, attempts),
                           updated_at=now()
                         WHERE idempotency_key=%s AND claim_owner=%s""",
                      (next_attempt_at, attempts, key, owner))

    def insert_seed(self, seed):
        """Worker-only by construction (see module docstring). Exactly once:
        the master-key primary key makes a second seed impossible."""
        with self._conn() as c:
            row = c.execute(
                f"INSERT INTO justified_seeds({','.join(SEED_FIELDS)}) "
                f"VALUES ({','.join(['%s'] * len(SEED_FIELDS))}) "
                "ON CONFLICT (master_key) DO NOTHING RETURNING *",
                tuple(seed.get(f) for f in SEED_FIELDS)).fetchone()
            if row:
                return dict(row), True
            return dict(c.execute("SELECT * FROM justified_seeds WHERE master_key=%s",
                                  (seed["master_key"],)).fetchone()), False

    def get_seed(self, key):
        with self._conn() as c:
            r = c.execute("SELECT * FROM justified_seeds WHERE master_key=%s",
                          (key,)).fetchone()
            return dict(r) if r else None

    def put_assigned_account(self, record):
        """One assigned account per provider (Meg's design: one assigned
        account per rail). Upserts by provider; identifiers only, the
        rail token itself never enters the store."""
        with self._conn() as c:
            row = c.execute(
                f"INSERT INTO assigned_accounts({','.join(ASSIGNED_FIELDS)}) "
                f"VALUES ({','.join(['%s'] * len(ASSIGNED_FIELDS))}) "
                "ON CONFLICT (provider) DO UPDATE SET "
                "provider_customer_id=EXCLUDED.provider_customer_id, "
                "funding_source_id=EXCLUDED.funding_source_id, "
                "status=EXCLUDED.status, updated_at=EXCLUDED.updated_at "
                "RETURNING *",
                tuple(record.get(f) for f in ASSIGNED_FIELDS)).fetchone()
            return dict(row)

    def get_assigned_account(self, provider):
        with self._conn() as c:
            r = c.execute("SELECT * FROM assigned_accounts WHERE provider=%s",
                          (provider,)).fetchone()
            return dict(r) if r else None

    def record_webhook(self, provider, webhook_id, event_type, entity_id):
        """Record a verified webhook exactly once per webhook-id.
        Returns True when newly recorded, False for a redelivery.
        Notification only: this never advances money state."""
        with self._conn() as c:
            row = c.execute(
                "INSERT INTO webhook_events(provider,webhook_id,event_type,entity_id) "
                "VALUES (%s,%s,%s,%s) ON CONFLICT (provider,webhook_id) "
                "DO NOTHING RETURNING webhook_id",
                (provider, webhook_id, event_type, entity_id)).fetchone()
            return row is not None
