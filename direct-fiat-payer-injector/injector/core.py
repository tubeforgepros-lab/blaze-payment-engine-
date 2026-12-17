import hashlib, json
from datetime import datetime, timezone
from .errors import ProviderAmbiguous, ProviderDefinite, Refusal
from .mercury import balance_cents, exposed_last4

class Injector:
    def __init__(self,cfg,store,mercury): self.cfg=cfg; self.store=store; self.mercury=mercury
    def _hash(self,amount_cents,method):
        raw=json.dumps({"amount_cents":amount_cents,"method":method,
          "source":self.cfg.mercury_source_account_id,"recipient":self.cfg.mercury_own_recipient_id},
          sort_keys=True,separators=(",",":")).encode()
        return hashlib.sha256(raw).hexdigest()
    @staticmethod
    def public(r):
        return {k:r.get(k) for k in ("idempotency_key","amount_cents","method","state","destination_last4",
                "provider_transaction_id","provider_status","error","created_date")}
    def _replay(self,existing,request_hash):
        if existing["request_hash"]!=request_hash:
            raise Refusal("idempotency_hash_mismatch","Idempotency key was used with a different request",409)
        return self.public(existing)
    def inject(self,*,amount_cents,method,idempotency_key):
        if not isinstance(amount_cents,int) or isinstance(amount_cents,bool) or amount_cents<=0:
            raise Refusal("invalid_amount","amount_cents must be a positive integer")
        if method not in {"rtp","ach"}: raise Refusal("invalid_method","method must be explicitly 'rtp' or 'ach'; no fallback")
        if not idempotency_key or len(str(idempotency_key))<8 or len(str(idempotency_key))>200:
            raise Refusal("invalid_idempotency_key","Explicit idempotency_key (8-200 chars) required")
        key=str(idempotency_key); request_hash=self._hash(amount_cents,method)
        existing=self.store.get(key)
        if existing: return self._replay(existing,request_hash)
        if not self.cfg.enabled: raise Refusal("disabled","Direct injector gate is OFF",403)
        if self.cfg.per_transfer_cap_cents<=0 or self.cfg.daily_cap_cents<=0: raise Refusal("caps_invalid","Caps must be positive",500)
        if amount_cents>self.cfg.per_transfer_cap_cents: raise Refusal("per_transfer_cap_exceeded","Per-transfer cap exceeded")
        if amount_cents>self.cfg.daily_cap_cents: raise Refusal("daily_cap_exceeded","Daily cap exceeded")
        if not (self.cfg.mercury_api_token and self.cfg.mercury_source_account_id and self.cfg.mercury_own_recipient_id):
            raise Refusal("binding_missing","Host Mercury source/own-recipient binding is not configured",500)
        # Real pre-write reads. Any failure here refuses before a write.
        account=self.mercury.source_account(); recipient=self.mercury.recipient()
        if recipient.get("id")!=self.cfg.mercury_own_recipient_id:
            raise Refusal("wrong_recipient","Recipient does not match the bound own account",403)
        status=str(recipient.get("status") or "active").lower()
        if status not in {"active","enabled"}: raise Refusal("recipient_inactive","Bound recipient is not active")
        last4=exposed_last4(recipient)
        if last4 and last4!=self.cfg.expected_destination_last4:
            raise Refusal("wrong_recipient","Recipient last4 does not match the bound own account",403)
        if method=="rtp":
            if account.get("canSendRealTimePayments") is not True:
                raise Refusal("rtp_ineligible","Source account cannot send real-time payments")
            if not recipient.get("realTimePaymentRoutingInfo"):
                raise Refusal("rtp_ineligible","Recipient has no realTimePaymentRoutingInfo on file; no ACH fallback")
        else:
            if not (recipient.get("electronicRoutingInfo") or recipient.get("achRoutingInfo")):
                raise Refusal("ach_ineligible","Recipient has no ACH routing info on file; no RTP fallback")
        if balance_cents(account)<amount_cents:
            raise Refusal("insufficient_balance","Real Mercury available balance is below the command amount")
        record={"idempotency_key":key,"request_hash":request_hash,"amount_cents":amount_cents,"method":method,
          "state":"SUBMITTING","destination_last4":self.cfg.expected_destination_last4,
          "provider_transaction_id":None,"provider_status":None,"error":None,
          "created_date":datetime.now(timezone.utc).date().isoformat()}
        record,created=self.store.insert(record,self.cfg.daily_cap_cents)
        if not created: return self._replay(record,request_hash)
        self.store.audit("submitting",key,method)
        try:
            result=self.mercury.send(amount_cents=amount_cents,method=method,idempotency_key=key)
        except ProviderDefinite as e:
            r=self.store.update(key,state="REJECTED",error=str(e)[:300]); self.store.audit("rejected",key,str(e)[:200]); return self.public(r)
        except ProviderAmbiguous as e:
            r=self.store.update(key,state="UNKNOWN",error=str(e)[:300]); self.store.audit("unknown",key,str(e)[:200]); return self.public(r)
        r=self.store.update(key,state="SUBMITTED",provider_transaction_id=result["provider_transaction_id"],
                            provider_status=result["provider_status"],error=None)
        self.store.audit("submitted",key,method); return self.public(r)
    def one_push_and_go(self,*,amount_cents,idempotency_key):
        """1 Push and Go: one account in the command, funded source private.

        The operator sends only an amount and Idempotency-Key. The account
        shown is Chase ••9804. The funded source, recipient binding and
        delivery method stay in host-only configuration and are never
        accepted from or returned to the command. Repeating the same key
        and amount returns the original result, never a second write.
        """
        r=self.inject(amount_cents=amount_cents,method=self.cfg.private_push_method,
                      idempotency_key=idempotency_key)
        return {"structure":"1 Push and Go","account":"Chase ••9804",
                **{k:r.get(k) for k in ("idempotency_key","amount_cents","state",
                   "provider_transaction_id","provider_status","error","created_date")}}
    def get(self,key):
        r=self.store.get(key)
        if not r: raise Refusal("not_found","Injection not found",404)
        return self.public(r)
    def refresh(self,key):
        r=self.store.get(key)
        if not r: raise Refusal("not_found","Injection not found",404)
        if not r.get("provider_transaction_id"): return self.public(r)  # never resends
        return self.public(self.store.update(key,provider_status=self.mercury.transaction_status(r["provider_transaction_id"])))
    def recover(self,key,*,outcome,evidence,provider_transaction_id=None):
        """Manual UNKNOWN recovery only, from Mercury dashboard/support evidence. Never resends."""
        r=self.store.get(key)
        if not r: raise Refusal("not_found","Injection not found",404)
        if r["state"]!="UNKNOWN": raise Refusal("not_unknown","Only UNKNOWN injections can be manually recovered",409)
        if outcome not in {"submitted","rejected"} or not evidence or len(str(evidence))<10:
            raise Refusal("evidence_required","outcome submitted|rejected and evidence (>=10 chars) required")
        if outcome=="submitted" and not provider_transaction_id:
            raise Refusal("evidence_required","provider_transaction_id required when outcome=submitted")
        fields=({"state":"SUBMITTED","provider_transaction_id":str(provider_transaction_id),"provider_status":"manual_recovery","error":None}
                if outcome=="submitted" else {"state":"REJECTED","error":"manual_recovery: confirmed not created"})
        out=self.store.update(key,**fields); self.store.audit("manual_recovery",key,f"{outcome}: {str(evidence)[:200]}")
        return self.public(out)
