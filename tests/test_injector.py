import socket, unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch
from injector.config import Config
from injector.core import Injector, derive_key
from injector.errors import ProviderAmbiguous, ProviderDefinite, Refusal
from injector.mercury import MercuryClient
from injector.plaid import PlaidAchPullClient
from injector.store import InMemoryStore
from injector.worker import SeederWorker

class FakeMercury:
    def __init__(self,balance=500.00,recipient=None,send_error=None):
        self.writes=0; self.send_error=send_error; self.calls=[]; self.balance=balance
        self._recipient=recipient or {"id":"own","status":"active",
            "realTimePaymentRoutingInfo":{"accountNumberLast4":"9804"},
            "electronicRoutingInfo":{"accountNumberLast4":"9804"}}
    def source_account(self): return {"id":"src","availableBalance":self.balance,"canSendRealTimePayments":True}
    def recipient(self): return self._recipient
    def transaction_status(self,txn): return "sent"
    def send(self,**kw):
        self.writes+=1; self.calls.append(kw)
        if self.send_error: raise self.send_error
        return {"provider_transaction_id":"txn-1","provider_status":"pending"}

class FakePlaid:
    def __init__(self,available=50000,status="pending",pull_error=None):
        self.writes=0; self.calls=[]; self.available=available
        self.status=status; self.pull_error=pull_error
    def available_cents(self): return self.available
    def pull(self,**kw):
        self.writes+=1; self.calls.append(kw)
        if self.pull_error: raise self.pull_error
        return {"pull_transaction_id":"pull-1","pull_status":"pending"}
    def pull_status(self,txn): return self.status

def make(mercury=None,plaid=None,**over):
    base=dict(enabled=True,ach_pull_enabled=True,push_enabled=True,worker_enabled=True,seeder_enabled=True,
              per_transfer_cap_cents=100,daily_cap_cents=100,mercury_api_token="x",
              mercury_source_account_id="src",mercury_own_recipient_id="own",
              plaid_client_id="c",plaid_secret="s",plaid_access_token="a",
              plaid_account_id="acct",plaid_legal_name="Meg",plaid_debit_ach_class="ppd",
              ach_authorization_ref="consent-1")
    base.update(over); mercury=mercury or FakeMercury(); plaid=plaid or FakePlaid()
    return Injector(Config(**base),InMemoryStore(),mercury,plaid),mercury,plaid

_day=[0]
def cycle(i):
    _day[0]+=1  # each test cycle is a day later, past any backoff/lease
    when=datetime.now(timezone.utc)+timedelta(days=_day[0])
    return SeederWorker(i,clock=lambda:when).run_cycle()

class Tests(unittest.TestCase):
    def setUp(self):
        self.guard=patch.object(socket,"socket",side_effect=AssertionError("network escaped"))
        self.guard.start()
    def tearDown(self): self.guard.stop()
    def code(self,fn):
        with self.assertRaises(Refusal) as c: fn()
        return c.exception.code
    def test_all_gates_default_off(self):
        cfg=Config()
        self.assertFalse(cfg.enabled or cfg.ach_pull_enabled or cfg.push_enabled
                         or cfg.worker_enabled or cfg.seeder_enabled)
        self.assertEqual((cfg.per_transfer_cap_cents,cfg.daily_cap_cents),(100,100))
        for over,code in [(dict(enabled=False),"disabled"),(dict(ach_pull_enabled=False),"pull_disabled")]:
            i,m,p=make(**over)
            self.assertEqual(self.code(lambda:i.one_push_and_go(amount_cents=100,idempotency_key="key-0001")),code)
            self.assertEqual((m.writes,p.writes),(0,0))
    def test_end_to_end_replay_at_each_stage(self):
        i,m,p=make(); key="1-push-and-go-0001"
        r=i.one_push_and_go(amount_cents=100,idempotency_key=key)
        self.assertEqual((r["structure"],r["account"],r["state"]),("1 Push and Go","Chase ••9804","PULL_PENDING"))
        self.assertEqual((p.writes,m.writes),(1,0))
        self.assertEqual(p.calls[0]["idempotency_key"],derive_key(key,"pull"))
        self.assertEqual(r["push_idempotency_key"],derive_key(key,"push"))
        self.assertNotEqual(r["pull_idempotency_key"],r["push_idempotency_key"])
        # replay while pending: original, no second debit
        self.assertEqual(i.one_push_and_go(amount_cents=100,idempotency_key=key),r)
        self.assertEqual(i.advance(key)["state"],"PULL_PENDING"); self.assertEqual((p.writes,m.writes),(1,0))
        # settled but no sweep reference: Ledger is not Mercury money, no push
        p.status="settled"
        self.assertEqual(i.advance(key)["state"],"PULL_SETTLED"); self.assertEqual(m.writes,0)
        self.assertEqual(i.one_push_and_go(amount_cents=100,idempotency_key=key)["state"],"PULL_SETTLED")
        self.assertEqual((p.writes,m.writes),(1,0))
        # API records the sweep only: it never seeds or pushes
        r=i.advance(key,sweep_reference="mercury-deposit-1")
        self.assertEqual((r["state"],r["seed"]),( "PULL_SETTLED",None)); self.assertEqual(m.writes,0)
        # worker seeds from settled evidence, then exactly one push, stable push key
        cycle(i); r=i.get(key)
        self.assertEqual(r["state"],"SUBMITTED"); self.assertEqual((p.writes,m.writes),(1,1))
        self.assertEqual(r["seed"]["reason_code"],"SETTLED_ACH_PULL_SWEEP_AND_BALANCE_CONFIRMED")
        self.assertEqual(m.calls[0]["idempotency_key"],derive_key(key,"push"))
        # replay + advance after submission: never a second write either leg
        self.assertEqual(i.one_push_and_go(amount_cents=100,idempotency_key=key)["state"],"SUBMITTED")
        self.assertEqual(i.advance(key)["provider_status"],"sent")
        self.assertEqual((p.writes,m.writes),(1,1))
        self.assertEqual(self.code(lambda:i.one_push_and_go(amount_cents=99,idempotency_key=key)),"idempotency_hash_mismatch")
    def test_insufficient_authorized_account_nothing_pulled_or_pushed(self):
        i,m,p=make(plaid=FakePlaid(available=50))
        self.assertEqual(self.code(lambda:i.one_push_and_go(amount_cents=100,idempotency_key="key-0002")),"insufficient_balance")
        self.assertEqual((p.writes,m.writes),(0,0))
        p.available=50000  # same key works once Meg's account has the money
        self.assertEqual(i.one_push_and_go(amount_cents=100,idempotency_key="key-0002")["state"],"PULL_PENDING")
    def test_returned_pull_never_pushes(self):
        i,m,p=make(plaid=FakePlaid(status="returned"))
        i.one_push_and_go(amount_cents=100,idempotency_key="key-0003")
        self.assertEqual(i.advance("key-0003",sweep_reference="x")["state"],"PULL_RETURNED")
        self.assertEqual(i.advance("key-0003",sweep_reference="x")["state"],"PULL_RETURNED")
        self.assertEqual((p.writes,m.writes),(1,0))
    def test_settled_but_mercury_short_or_push_gate_off_holds(self):
        i,m,p=make(mercury=FakeMercury(balance=0.00),plaid=FakePlaid(status="settled"))
        i.one_push_and_go(amount_cents=100,idempotency_key="key-0004")
        self.assertEqual(i.advance("key-0004",sweep_reference="sweep-1")["state"],"PULL_SETTLED")
        cycle(i)  # short Mercury: unbacked seed refused
        self.assertEqual((i.get("key-0004")["state"],i.get("key-0004")["seed"],m.writes),("PULL_SETTLED",None,0))
        m.balance=500.00; cycle(i)
        self.assertEqual(i.get("key-0004")["state"],"SUBMITTED"); self.assertEqual(m.writes,1)
        i,m,p=make(plaid=FakePlaid(status="settled"),push_enabled=False)
        i.one_push_and_go(amount_cents=100,idempotency_key="key-0005")
        i.advance("key-0005",sweep_reference="sweep-1"); cycle(i)
        self.assertEqual(i.get("key-0005")["state"],"SEEDED")  # justified, push gate holds it
        self.assertEqual(m.writes,0)
    def test_wrong_recipient_and_caps_before_any_pull(self):
        bad={"id":"own","status":"active","electronicRoutingInfo":{"accountNumberLast4":"1111"}}
        i,m,p=make(mercury=FakeMercury(recipient=bad))
        self.assertEqual(self.code(lambda:i.one_push_and_go(amount_cents=100,idempotency_key="key-0006")),"wrong_recipient")
        self.assertEqual((p.writes,m.writes),(0,0))
        i,m,p=make()
        self.assertEqual(self.code(lambda:i.one_push_and_go(amount_cents=101,idempotency_key="key-0007")),"per_transfer_cap_exceeded")
        i.one_push_and_go(amount_cents=100,idempotency_key="key-0008")
        self.assertEqual(self.code(lambda:i.one_push_and_go(amount_cents=1,idempotency_key="key-0009")),"daily_cap_exceeded")
        self.assertEqual(p.writes,1)
    def test_unknown_pull_blocks_and_recovers(self):
        i,m,p=make(plaid=FakePlaid(pull_error=ProviderAmbiguous("timeout")),daily_cap_cents=1000)
        r=i.one_push_and_go(amount_cents=100,idempotency_key="key-0010")
        self.assertEqual((r["state"],r["unknown_stage"]),("UNKNOWN","pull"))
        self.assertEqual(self.code(lambda:i.one_push_and_go(amount_cents=50,idempotency_key="key-0011")),"unknown_blocking")
        self.assertEqual(i.advance("key-0010")["state"],"UNKNOWN"); self.assertEqual((p.writes,m.writes),(1,0))
        r=i.recover("key-0010",outcome="pull_pending",evidence="Plaid dashboard shows the debit pending",
                    pull_transaction_id="pull-9")
        self.assertEqual(r["state"],"PULL_PENDING")
    def test_unknown_push_never_resends(self):
        i,m,p=make(mercury=FakeMercury(send_error=ProviderAmbiguous("timeout")),
                   plaid=FakePlaid(status="settled"),daily_cap_cents=1000)
        i.one_push_and_go(amount_cents=100,idempotency_key="key-0012")
        i.advance("key-0012",sweep_reference="sweep-1"); cycle(i); r=i.get("key-0012")
        self.assertEqual((r["state"],r["unknown_stage"]),("UNKNOWN","push"))
        self.assertEqual(i.advance("key-0012")["state"],"UNKNOWN"); self.assertEqual(m.writes,1)
        r=i.recover("key-0012",outcome="submitted",evidence="Mercury dashboard shows the payment",
                    provider_transaction_id="txn-9")
        self.assertEqual(r["state"],"SUBMITTED"); self.assertEqual(m.writes,1)
    def test_definite_rejections(self):
        i,m,p=make(plaid=FakePlaid(pull_error=ProviderDefinite("Plaid rejected with 400",400)))
        self.assertEqual(i.one_push_and_go(amount_cents=100,idempotency_key="key-0013")["state"],"REJECTED")
        self.assertEqual(m.writes,0)
    def test_leg_keys_in_provider_calls(self):
        cfg=Config(mercury_api_token="x",mercury_source_account_id="src",mercury_own_recipient_id="own",
                   plaid_client_id="c",plaid_secret="s",plaid_access_token="a",plaid_account_id="acct",
                   plaid_legal_name="Meg",plaid_debit_ach_class="ppd")
        plaid=PlaidAchPullClient(cfg); calls=[]
        def fake_plaid(path,body):
            calls.append((path,body))
            if path.endswith("authorization/create"):
                return 200,'{"authorization":{"id":"auth-1","decision":"approved"}}'
            return 200,'{"transfer":{"id":"pull-1","status":"pending","type":"debit","network":"ach","amount":"1.00"}}'
        plaid._request=fake_plaid
        plaid.pull(amount_cents=100,idempotency_key=derive_key("master-0001","pull"))
        self.assertEqual(calls[0][1]["idempotency_key"],derive_key("master-0001","pull"))
        self.assertEqual((calls[0][1]["type"],calls[0][1]["network"],calls[0][1]["amount"]),("debit","ach","1.00"))
        mercury=MercuryClient(cfg); mcalls=[]
        mercury._request=lambda method,path,body=None:(mcalls.append((method,path,body)),
            (200,'{"id":"txn-1","status":"pending"}'))[1]
        mercury.send(amount_cents=100,method="ach",idempotency_key=derive_key("master-0001","push"))
        self.assertEqual(mcalls[0][2]["idempotencyKey"],derive_key("master-0001","push"))
if __name__=="__main__": unittest.main()
