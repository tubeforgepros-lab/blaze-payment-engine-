"""Mock-only production-gate tests. No network, no real token/money."""
import os,sys
import pytest
from fastapi.testclient import TestClient
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import db, mercury, mercury_worker, server
from test_mercury import FakeMercury, KEY, SRC, DST, _acct

@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("BLAZE_DB_PATH", str(tmp_path/"b.db"))
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("BLAZE_API_KEY","test-operator-key")
    for n in list(os.environ):
        if n.startswith(("MERCURY_","PLAID_")) or n in ("PAYOUTS_ENABLED","DOCS_ENABLED","BLAZE_RATE_LIMIT_PER_MINUTE"):
            monkeypatch.delenv(n, raising=False)
    server.reset_rate_limits(); db.init_db()

@pytest.fixture
def client(): return TestClient(server.app)
@pytest.fixture
def fake(monkeypatch):
    f=FakeMercury(); monkeypatch.setattr(mercury,"get_accounts",f.accounts)
    monkeypatch.setattr(mercury,"create_transfer",f.transfer)
    monkeypatch.setattr(mercury,"get_transaction",f.transaction)
    # Injector: one credited real deposit matching the fake $500 balance,
    # in the SOURCE account only -- the same transaction on both enrolled
    # accounts is a duplicate_in_feed pool-reconciliation blocker, and the
    # worker now gates on that before claiming. Mock only, no network.
    monkeypatch.setattr(mercury,"list_transactions",lambda *a,**k:[
        {"id":"deposit-prod-0001","amount":500.00,"status":"sent",
         "kind":"externalTransfer"}] if a and a[0]==SRC and k.get("offset",0)==0 else [])
    return f

def prod(monkeypatch, token="secret-token:mercury_production_TESTONLY"):
    monkeypatch.setenv("MERCURY_ENV","production")
    monkeypatch.setenv("MERCURY_PRODUCTION_ENABLED","true")
    monkeypatch.setenv("MERCURY_PRODUCTION_TOKEN",token)

def confirm(client):
    a=client.get("/v1/mercury/accounts",headers=KEY).json()["accounts"]
    return client.post("/v1/mercury/production/confirm-accounts",headers=KEY,json={
        "source_account_ref":a[0]["account_ref"],"destination_account_ref":a[1]["account_ref"],"confirm":True})

def test_missing_gates_and_wrong_token(client,fake,monkeypatch):
    monkeypatch.setenv("MERCURY_ENV","production")
    assert client.get("/v1/mercury/accounts",headers=KEY).status_code==403
    prod(monkeypatch,"secret-token:mercury_sandbox_TESTONLY")
    with pytest.raises(mercury.MercuryConfigError): mercury._token()
    prod(monkeypatch); monkeypatch.setenv("MERCURY_SANDBOX_TOKEN","x")
    assert client.get("/v1/mercury/accounts",headers=KEY).status_code==403
    monkeypatch.delenv("MERCURY_SANDBOX_TOKEN"); monkeypatch.setenv("PLAID_SECRET","x")
    assert client.get("/v1/mercury/accounts",headers=KEY).status_code==403
    assert fake.calls==[]

def test_base_urls_and_defaults(monkeypatch):
    assert mercury.base_url()==mercury.SANDBOX_BASE and mercury.max_transfer_cents()==1000
    prod(monkeypatch)
    assert mercury.base_url()=="https://api.mercury.com/api/v1"
    assert mercury.max_transfer_cents()==100 and mercury.daily_max_cents()==100

def test_prod_routes_disabled_docs(client,fake,monkeypatch):
    prod(monkeypatch)
    for r in [client.post("/v1/sandbox/setup",headers=KEY),
              client.post("/v1/payouts",headers=KEY,json={"idempotency_key":"payout-123","amount_cents":1}),
              client.post("/v1/mercury/sandbox/setup",headers=KEY)]:
        assert r.status_code==403
    assert client.get("/docs").status_code==404
    assert client.get("/openapi.json").status_code==404
    monkeypatch.setenv("DOCS_ENABLED","true"); assert client.get("/docs").status_code==200

def test_confirm_frozen_masked(client,fake,monkeypatch):
    prod(monkeypatch)
    assert mercury.configured_accounts() is None  # never auto-picks
    a=client.get("/v1/mercury/accounts",headers=KEY)
    assert "999888777" not in a.text and "021000021" not in a.text and SRC not in a.text
    refs=[x["account_ref"] for x in a.json()["accounts"]]
    bad=client.post("/v1/mercury/production/confirm-accounts",headers=KEY,json={
        "source_account_ref":refs[0],"destination_account_ref":refs[1],"confirm":False})
    assert bad.status_code==503
    r=confirm(client); assert r.status_code==200 and r.json()["same_underlying_bank"]
    assert "TESTONLY" not in r.text and SRC not in r.text
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED","true")
    assert confirm(client).status_code==503  # frozen while on

def test_confirm_cross_bank(client,fake,monkeypatch):
    prod(monkeypatch)
    monkeypatch.setattr(mercury,"get_accounts",lambda:[_acct("a"*12,"A","091311229"),_acct("b"*12,"B","021000021","savings")])
    assert confirm(client).status_code==503

def test_caps_daily_audit_no_double(client,fake,monkeypatch):
    prod(monkeypatch); assert confirm(client).status_code==200
    monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED","true")
    q=lambda k,c=100: client.post("/v1/mercury/transfers",headers=KEY,json={"idempotency_key":k,"amount_cents":c})
    assert q("mercury-prod-big",101).status_code==422
    assert q("mercury-prod-1").status_code==200
    assert q("mercury-prod-1").status_code==200  # replay not daily double count
    assert q("mercury-prod-2",1).status_code==422  # $1/day default
    out=client.post("/v1/mercury/worker/run-once",headers=KEY).json()
    assert out["processed"]["status"]=="SUBMITTED" and len(fake.calls)==1
    events=[x["event"] for x in client.get("/v1/mercury/audit",headers=KEY).json()["audit"]]
    assert "production_accounts_confirmed" in events and "transfer_queued" in events
    assert client.get("/v1/mercury/reconciliation",headers=KEY).json()["daily_total_cents"]==100

def test_unknown_drill(client,fake,monkeypatch):
    prod(monkeypatch); confirm(client); monkeypatch.setenv("MERCURY_TRANSFERS_ENABLED","true")
    client.post("/v1/mercury/transfers",headers=KEY,json={"idempotency_key":"mercury-prod-1","amount_cents":100})
    monkeypatch.setattr(mercury,"create_transfer",lambda *a:(_ for _ in ()).throw(mercury.MercuryUnknown("500")))
    assert mercury_worker.run_once()["processed"]["status"]=="UNKNOWN"
    url="/v1/mercury/transfers/mercury-prod-1/resolve-unknown"
    assert client.post(url,headers=KEY,json={"resolution":"not_executed","confirm":True}).status_code==409
    monkeypatch.delenv("MERCURY_TRANSFERS_ENABLED")
    assert client.post(url,headers=KEY,json={"resolution":"executed","confirm":True}).status_code==409
    r=client.post(url,headers=KEY,json={"resolution":"not_executed","confirm":True,"note":"dashboard checked"})
    assert r.json()["status"]=="FAILED"

def test_rate_limit(client,monkeypatch):
    monkeypatch.setenv("BLAZE_RATE_LIMIT_PER_MINUTE","2"); server.reset_rate_limits()
    assert client.get("/v1/mercury/status",headers=KEY).status_code==200
    assert client.get("/v1/mercury/status",headers=KEY).status_code==200
    assert client.get("/v1/mercury/status",headers=KEY).status_code==429
    assert client.get("/health").status_code==200

def test_migrations_idempotent():
    mercury.init_mercury_db(); mercury.init_mercury_db()
    conn=db.get_conn(); cur=conn.cursor(); cur.execute("SELECT version FROM schema_migrations ORDER BY version")
    assert [r[0] for r in cur.fetchall()]==[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17]; conn.close()
