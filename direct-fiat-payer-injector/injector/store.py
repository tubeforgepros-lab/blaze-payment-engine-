import json, threading
from copy import deepcopy
from .errors import Refusal
COUNTED=("SUBMITTING","SUBMITTED","UNKNOWN")
def _check_insert(records, record, daily_cap):
    if any(r["state"]=="UNKNOWN" for r in records):
        raise Refusal("unknown_blocking","An UNKNOWN injection blocks new commands until manual recovery",409)
    total=sum(r["amount_cents"] for r in records if r["created_date"]==record["created_date"] and r["state"] in COUNTED)
    if total+record["amount_cents"]>daily_cap:
        raise Refusal("daily_cap_exceeded","Daily cap exceeded",400)
class InMemoryStore:
    def __init__(self): self.records={}; self.audits=[]; self.lock=threading.Lock()
    def get(self,key):
        r=self.records.get(key); return deepcopy(r) if r else None
    def insert(self,record,daily_cap):
        with self.lock:
            if record["idempotency_key"] in self.records: return deepcopy(self.records[record["idempotency_key"]]),False
            _check_insert(list(self.records.values()),record,daily_cap)
            self.records[record["idempotency_key"]]=deepcopy(record); return deepcopy(record),True
    def update(self,key,**fields):
        with self.lock: self.records[key].update(fields); return deepcopy(self.records[key])
    def audit(self,event,key,detail=""): self.audits.append({"event":event,"idempotency_key":key,"detail":detail})
class PostgresStore:
    def __init__(self,url):
        import psycopg
        from psycopg.rows import dict_row
        self.psycopg=psycopg; self.dict_row=dict_row; self.url=url; self._init()
    def _conn(self): return self.psycopg.connect(self.url,row_factory=self.dict_row)
    def _init(self):
        with self._conn() as c:
            c.execute("""CREATE TABLE IF NOT EXISTS injections(
              idempotency_key TEXT PRIMARY KEY, request_hash TEXT NOT NULL, amount_cents BIGINT NOT NULL,
              method TEXT NOT NULL, state TEXT NOT NULL, destination_last4 TEXT NOT NULL,
              provider_transaction_id TEXT, provider_status TEXT, error TEXT, created_date DATE NOT NULL,
              created_at TIMESTAMPTZ NOT NULL DEFAULT now(), updated_at TIMESTAMPTZ NOT NULL DEFAULT now())""")
            c.execute("""CREATE TABLE IF NOT EXISTS injection_audit(id BIGSERIAL PRIMARY KEY,event TEXT NOT NULL,
              idempotency_key TEXT,detail TEXT,created_at TIMESTAMPTZ NOT NULL DEFAULT now())""")
    @staticmethod
    def _norm(r):
        if not r: return None
        r=dict(r); r["created_date"]=str(r["created_date"]); r.pop("created_at",None); r.pop("updated_at",None); return r
    def get(self,key):
        with self._conn() as c: return self._norm(c.execute("SELECT * FROM injections WHERE idempotency_key=%s",(key,)).fetchone())
    def insert(self,record,daily_cap):
        with self._conn() as c:
            c.execute("SELECT pg_advisory_xact_lock(9804001)")
            existing=c.execute("SELECT * FROM injections WHERE idempotency_key=%s",(record["idempotency_key"],)).fetchone()
            if existing: return self._norm(existing),False
            rows=[self._norm(r) for r in c.execute("SELECT * FROM injections WHERE state='UNKNOWN' OR created_date=%s",(record["created_date"],)).fetchall()]
            _check_insert(rows,record,daily_cap)
            c.execute("""INSERT INTO injections(idempotency_key,request_hash,amount_cents,method,state,destination_last4,
              provider_transaction_id,provider_status,error,created_date) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
              (record["idempotency_key"],record["request_hash"],record["amount_cents"],record["method"],record["state"],
               record["destination_last4"],record.get("provider_transaction_id"),record.get("provider_status"),record.get("error"),record["created_date"]))
            return dict(record),True
    def update(self,key,**fields):
        allowed={"state","provider_transaction_id","provider_status","error"}
        fields={k:v for k,v in fields.items() if k in allowed}
        sets=", ".join(f"{k}=%s" for k in fields)
        with self._conn() as c:
            return self._norm(c.execute(f"UPDATE injections SET {sets},updated_at=now() WHERE idempotency_key=%s RETURNING *",(*fields.values(),key)).fetchone())
    def audit(self,event,key,detail=""):
        with self._conn() as c: c.execute("INSERT INTO injection_audit(event,idempotency_key,detail) VALUES (%s,%s,%s)",(event,key,detail[:500]))
