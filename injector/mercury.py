import json, re, socket, urllib.error, urllib.request
from decimal import Decimal, InvalidOperation
from .errors import ProviderAmbiguous, ProviderDefinite, Refusal
class MercuryClient:
    """Mercury API v1. Direct send: POST /account/{accountId}/transactions
    (Send Money scope, IP whitelist), body recipientId/amount/paymentMethod/
    idempotencyKey; paymentMethod realTimePayment|ach. 409 = same idempotency
    key already created. Accounts expose availableBalance and
    canSendRealTimePayments; recipients come from /recipients."""
    def __init__(self,cfg,timeout=15): self.cfg=cfg; self.timeout=timeout
    def _request(self,method,path,body=None):
        req=urllib.request.Request(self.cfg.mercury_base_url+path,method=method,
            data=json.dumps(body).encode() if body is not None else None,
            headers={"Authorization":f"Bearer {self.cfg.mercury_api_token}","Content-Type":"application/json","Accept":"application/json"})
        try:
            with urllib.request.urlopen(req,timeout=self.timeout) as r: return r.status,r.read().decode()
        except urllib.error.HTTPError as e: return e.code,e.read().decode(errors="replace")
    def _read_json(self,path):
        try: status,text=self._request("GET",path)
        except Exception: raise Refusal("provider_read_failed","Mercury read failed before any write",502)
        if status<200 or status>=300: raise Refusal("provider_read_failed",f"Mercury read returned {status} before any write",502)
        try: return json.loads(text)
        except Exception: raise Refusal("provider_read_failed","Malformed Mercury read before any write",502)
    def source_account(self):
        data=self._read_json("/accounts"); accounts=data.get("accounts",data) if isinstance(data,dict) else data
        for a in accounts or []:
            if a.get("id")==self.cfg.mercury_source_account_id: return a
        raise Refusal("source_not_found","Configured Mercury source account not found",400)
    def recipient(self):
        data=self._read_json("/recipients"); items=data.get("recipients",data) if isinstance(data,dict) else data
        for r in items or []:
            if r.get("id")==self.cfg.mercury_own_recipient_id: return r
        raise Refusal("recipient_not_found","Configured own-account recipient not found",400)
    def transaction_status(self,txn_id):
        data=self._read_json(f"/transaction/{txn_id}")
        return str(data.get("status") or data.get("state") or "unknown")
    def send(self,*,amount_cents,method,idempotency_key):
        body={"recipientId":self.cfg.mercury_own_recipient_id,
              "amount":float(Decimal(amount_cents)/Decimal(100)),
              "paymentMethod":"realTimePayment" if method=="rtp" else "ach",
              "idempotencyKey":idempotency_key}
        try: status,text=self._request("POST",f"/account/{self.cfg.mercury_source_account_id}/transactions",body)
        except (TimeoutError,socket.timeout,urllib.error.URLError,OSError) as e:
            raise ProviderAmbiguous(f"network/timeout during write: {type(e).__name__}")
        if status==429 or status>=500: raise ProviderAmbiguous(f"Mercury {status} during write")
        try: data=json.loads(text) if text else {}
        except Exception:
            if 200<=status<300 or status==409: raise ProviderAmbiguous("Malformed success response")
            raise ProviderDefinite(f"Mercury rejected with {status}",status)
        if 200<=status<300 or status==409:
            txn=data.get("id") or data.get("transactionId")
            if not txn: raise ProviderAmbiguous("Success response without transaction id")
            return {"provider_transaction_id":str(txn),"provider_status":str(data.get("status") or "submitted")}
        raise ProviderDefinite(f"Mercury rejected with {status}",status)
def balance_cents(account):
    try: return int((Decimal(str(account["availableBalance"]))*100).to_integral_value())
    except (KeyError,InvalidOperation,ValueError): raise Refusal("balance_unavailable","Mercury availableBalance unavailable",502)
def exposed_last4(obj):
    if isinstance(obj,dict):
        for k,v in obj.items():
            if k.lower() in {"accountnumberlast4","last4","maskedaccountnumber","accountnumber"} and isinstance(v,(str,int)):
                d=re.sub(r"\D","",str(v))
                if len(d)>=4: return d[-4:]
            found=exposed_last4(v)
            if found: return found
    if isinstance(obj,list):
        for v in obj:
            found=exposed_last4(v)
            if found: return found
    return None
