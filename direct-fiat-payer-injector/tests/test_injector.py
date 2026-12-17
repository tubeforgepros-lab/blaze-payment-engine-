import socket, unittest
from unittest.mock import patch
from injector.config import Config
from injector.core import Injector
from injector.errors import ProviderAmbiguous, ProviderDefinite, Refusal
from injector.mercury import MercuryClient
from injector.store import InMemoryStore

class FakeMercury:
    def __init__(self,balance=500.00,recipient=None,account=None,send_error=None):
        self.writes=0; self.send_error=send_error; self.calls=[]
        self._account=account or {"id":"src","availableBalance":balance,"canSendRealTimePayments":True}
        self._recipient=recipient or {"id":"own","status":"active",
            "realTimePaymentRoutingInfo":{"accountNumberLast4":"9804"},
            "electronicRoutingInfo":{"accountNumberLast4":"9804"}}
    def source_account(self): return self._account
    def recipient(self): return self._recipient
    def transaction_status(self,txn): return "sent"
    def send(self,**kw):
        self.writes+=1; self.calls.append(kw)
        if self.send_error: raise self.send_error
        return {"provider_transaction_id":"txn-1","provider_status":"pending"}

def make(fake=None,**over):
    base=dict(enabled=True,per_transfer_cap_cents=100,daily_cap_cents=100,mercury_api_token="x",
              mercury_source_account_id="src",mercury_own_recipient_id="own")
    base.update(over); fake=fake or FakeMercury()
    return Injector(Config(**base),InMemoryStore(),fake),fake

class Tests(unittest.TestCase):
    def setUp(self):
        self.guard=patch.object(socket,"socket",side_effect=AssertionError("network escaped"))
        self.guard.start()
    def tearDown(self): self.guard.stop()
    def code(self,fn):
        with self.assertRaises(Refusal) as c: fn()
        return c.exception.code
    def test_disabled(self):
        i,f=make(enabled=False)
        self.assertEqual(self.code(lambda:i.inject(amount_cents=100,method="rtp",idempotency_key="key-0001")),"disabled"); self.assertEqual(f.writes,0)
    def test_insufficient(self):
        i,f=make(FakeMercury(balance=0.50))
        self.assertEqual(self.code(lambda:i.inject(amount_cents=100,method="rtp",idempotency_key="key-0002")),"insufficient_balance"); self.assertEqual(f.writes,0)
    def test_wrong_recipient(self):
        bad={"id":"own","status":"active","realTimePaymentRoutingInfo":{"accountNumberLast4":"1111"}}
        i,f=make(FakeMercury(recipient=bad))
        self.assertEqual(self.code(lambda:i.inject(amount_cents=100,method="rtp",idempotency_key="key-0003")),"wrong_recipient"); self.assertEqual(f.writes,0)
    def test_caps(self):
        i,f=make()
        self.assertEqual(self.code(lambda:i.inject(amount_cents=101,method="rtp",idempotency_key="key-0004")),"per_transfer_cap_exceeded")
        i.inject(amount_cents=100,method="rtp",idempotency_key="key-0005")
        self.assertEqual(self.code(lambda:i.inject(amount_cents=1,method="rtp",idempotency_key="key-0006")),"daily_cap_exceeded"); self.assertEqual(f.writes,1)
    def test_success_replay_hash(self):
        i,f=make()
        r=i.inject(amount_cents=100,method="rtp",idempotency_key="key-0007")
        self.assertEqual((r["state"],f.writes),("SUBMITTED",1))
        self.assertEqual(f.calls[0]["idempotency_key"],"key-0007")
        self.assertEqual(i.inject(amount_cents=100,method="rtp",idempotency_key="key-0007"),r); self.assertEqual(f.writes,1)
        self.assertEqual(self.code(lambda:i.inject(amount_cents=99,method="rtp",idempotency_key="key-0007")),"idempotency_hash_mismatch")
        self.assertEqual(i.refresh("key-0007")["provider_status"],"sent")
    def test_ach_explicit_and_rtp_ineligible_no_fallback(self):
        rec={"id":"own","status":"active","electronicRoutingInfo":{"accountNumberLast4":"9804"}}
        i,f=make(FakeMercury(recipient=rec))
        self.assertEqual(self.code(lambda:i.inject(amount_cents=100,method="rtp",idempotency_key="key-0008")),"rtp_ineligible"); self.assertEqual(f.writes,0)
        self.assertEqual(i.inject(amount_cents=100,method="ach",idempotency_key="key-0009")["state"],"SUBMITTED")
    def test_unknown_blocks_and_recovery(self):
        i,f=make(FakeMercury(send_error=ProviderAmbiguous("timeout")),daily_cap_cents=1000,per_transfer_cap_cents=100)
        self.assertEqual(i.inject(amount_cents=100,method="rtp",idempotency_key="key-0010")["state"],"UNKNOWN")
        self.assertEqual(self.code(lambda:i.inject(amount_cents=50,method="rtp",idempotency_key="key-0011")),"unknown_blocking"); self.assertEqual(f.writes,1)
        # replay of UNKNOWN also never resends
        self.assertEqual(i.inject(amount_cents=100,method="rtp",idempotency_key="key-0010")["state"],"UNKNOWN"); self.assertEqual(f.writes,1)
        r=i.recover("key-0010",outcome="rejected",evidence="Mercury dashboard shows no such transaction")
        self.assertEqual(r["state"],"REJECTED")
    def test_idempotency_key_in_mercury_call(self):
        cfg=Config(mercury_api_token="x",mercury_source_account_id="src",mercury_own_recipient_id="own")
        client=MercuryClient(cfg); calls=[]
        def fake_request(method,path,body=None):
            calls.append((method,path,body))
            return 200,'{"id":"txn-1","status":"pending"}'
        client._request=fake_request
        result=client.send(amount_cents=100,method="rtp",idempotency_key="direct-call-0001")
        self.assertEqual(result["provider_transaction_id"],"txn-1")
        self.assertEqual(calls,[("POST","/account/src/transactions",
            {"recipientId":"own","amount":1.0,"paymentMethod":"realTimePayment",
             "idempotencyKey":"direct-call-0001"})])
    def test_one_push_and_go(self):
        i,f=make()
        r=i.one_push_and_go(amount_cents=100,idempotency_key="1-push-and-go-0001")
        self.assertEqual((r["structure"],r["account"],r["state"],f.writes),("1 Push and Go","Chase ••9804","SUBMITTED",1))
        self.assertNotIn("method",r); self.assertNotIn("source",r)
        self.assertEqual(f.calls[0]["idempotency_key"],"1-push-and-go-0001")
        self.assertEqual(i.one_push_and_go(amount_cents=100,idempotency_key="1-push-and-go-0001"),r)
        self.assertEqual(f.writes,1)
    def test_definite_rejection(self):
        i,f=make(FakeMercury(send_error=ProviderDefinite("Mercury rejected with 400",400)))
        self.assertEqual(i.inject(amount_cents=100,method="rtp",idempotency_key="key-0012")["state"],"REJECTED"); self.assertEqual(f.writes,1)
if __name__=="__main__": unittest.main()
