import hmac, importlib.util, json, pathlib, threading, time, uuid
from collections import defaultdict, deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlparse
from injector.config import Config
from injector.core import Injector
from injector.dwolla import DwollaPullClient
from injector.errors import ProviderAmbiguous, ProviderDefinite, ProviderStepError, Refusal
from injector.ledger import PlaidLedgerClient
from injector.mercury import MercuryClient
from injector.moov import MoovClient
from injector.hyperswitch import hyperswitch_configured
from injector.lithic import lithic_configured
from injector.nacha import nacha_configured
from injector.plaid import PlaidAchPullClient
from injector.push_router import parse_rail_order, push_rail_readiness
from injector.sequence import sequence_configured
from injector.store import InMemoryStore, PostgresStore
from injector.straddle import StraddleClient
from injector.webhooks import event_summary, verify_straddle_signature
from injector.worker import SeederWorker

cfg=Config.from_env()
if cfg.database_url: store=PostgresStore(cfg.database_url)
elif cfg.allow_inmemory_store: store=InMemoryStore()
else: raise SystemExit("DATABASE_URL required (or ALLOW_INMEMORY_STORE=true for local dev only)")
injector=Injector(cfg,store,MercuryClient(cfg),PlaidAchPullClient(cfg),PlaidLedgerClient(cfg),dwolla=DwollaPullClient(cfg),straddle=StraddleClient(cfg),moov=MoovClient(cfg))
worker=SeederWorker(injector)  # authoritative seeder; gates default OFF
_enroll_fn=None
def _enroll_gate(config,nonce_header):
    """The temporary Dwolla sandbox-enrollment door. Returns None when
    a call may proceed, else (status, error_code). ALL must hold: the
    Dwolla env is sandbox (never production), the door is enabled
    (DWOLLA_ENROLL_ENABLED=true), a nonce is configured
    (DWOLLA_ENROLL_NONCE; empty can never open), and the X-Enroll-Nonce
    header matches it in constant time. The nonce is the credential --
    this door exists only while OPERATOR_API_TOKEN is not yet set."""
    if config.dwolla_env=="production" or not config.dwolla_enroll_enabled \
            or not config.dwolla_enroll_nonce:
        return (403,"enroll_unavailable")
    if not nonce_header or not hmac.compare_digest(nonce_header,config.dwolla_enroll_nonce):
        return (401,"invalid_enroll_nonce")
    return None
def _run_dwolla_enroll():
    """Run the enrollment tool's logic in-process (temporary route
    only), reusing tools/dwolla_sandbox_enroll.py. The Dwolla client
    reads DWOLLA_KEY/DWOLLA_SECRET from the service env; neither they
    nor the OAuth token are returned or logged -- the result carries
    non-secret resource IDs only."""
    global _enroll_fn
    if _enroll_fn is None:
        spec=importlib.util.spec_from_file_location(
            "dwolla_sandbox_enroll",
            pathlib.Path(__file__).resolve().parent/"tools"/"dwolla_sandbox_enroll.py")
        mod=importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
        _enroll_fn=mod.enroll
    return _enroll_fn(DwollaPullClient(cfg),uuid.uuid4().hex[:12])
_fresh_test_mod=None
def _fresh_test_module():
    """Load (once) the fresh-identity test tool module. Kept as a
    module global so tests can patch its _sleep instead of really
    waiting out the delayed-status check."""
    global _fresh_test_mod
    if _fresh_test_mod is None:
        spec=importlib.util.spec_from_file_location(
            "dwolla_sandbox_fresh_test",
            pathlib.Path(__file__).resolve().parent/"tools"/"dwolla_sandbox_fresh_test.py")
        _fresh_test_mod=importlib.util.module_from_spec(spec)
        spec.loader.exec_module(_fresh_test_mod)
    return _fresh_test_mod
def _run_dwolla_fresh_test():
    """FRESH-IDENTITY sandbox probe (temporary route only): creates
    TWO sandbox Customers with fully unique test identities (one
    unverified-type, one personal Verified with firstName `verified`
    but a unique SSN/DOB/address/account number), attempts the bank
    funding-source create on each, and reads each Customer's status
    immediately and again after a wait -- testing whether Dwolla
    suspends EVERY API-created Customer under this account or only
    the repeated enrollment-fixture identity. The ONLY Dwolla writes
    are those two Customer creates and two funding-source creates;
    the result carries ids/types/statuses and Dwolla's exact errors
    only -- never the generated identity values or any secret."""
    return _fresh_test_module().fresh_test(DwollaPullClient(cfg),uuid.uuid4().hex[:12])
def _run_dwolla_inspect():
    """READ-ONLY Dwolla sandbox inspection (temporary route only):
    GETs only -- root link relations, the Account resource, the
    Account's funding sources, the most recent Customers. Returns
    ids, names, types, statuses and link relation names ONLY --
    never emails, account/routing numbers, credentials or tokens.
    Exists to diagnose why funding-source creation is refused at
    the application/account level; it performs ZERO Dwolla writes."""
    client=DwollaPullClient(cfg)
    root=client.root_links()
    report={"root_links":root["links"],"account_id":root["account_id"],
            "account":None,"account_funding_sources":[],
            "recent_customers":client.recent_customers(limit=5)}
    if root["account_id"]:
        report["account"]=client.account(root["account_id"])
        report["account_funding_sources"]=client.account_funding_sources(root["account_id"])
    return report
def _run_moov_payment_methods():
    """READ-ONLY Moov payment-method listing (operator route only):
    builds a client from the CURRENT host config and returns the
    account's payment methods as paymentMethodID + paymentMethodType
    only (plus the wallet id on the moov-wallet method) -- the client
    method itself limits the fields, so no bank details, keys or
    tokens can appear. Performs ZERO Moov writes (GETs only, apart
    from the OAuth token fetch). Exists because the Moov dashboard
    shows payment method IDs only in truncated form."""
    return MoovClient(cfg).payment_methods()
def _run_moov_transfer(transfer_id):
    """READ-ONLY Moov transfer lookup (operator route only): builds
    a client from the CURRENT host config and returns the transfer's
    parsed evidence -- id, normalized + raw status, amount, and the
    source/destination payment method IDs (identifiers only; the
    client method itself limits the fields, so no bank details, keys
    or tokens can appear). Performs ZERO Moov writes (GETs only,
    apart from the OAuth token fetch). Exists so a transfer created
    by an ambiguous write can be verified against its record before
    a manual recovery attaches it."""
    return MoovClient(cfg).transfer_evidence(transfer_id)
_hits=defaultdict(deque)
def rate_ok(ip,limit=10,window=60):
    now=time.time(); q=_hits[ip]
    while q and q[0]<now-window: q.popleft()
    if len(q)>=limit: return False
    q.append(now); return True
class Handler(BaseHTTPRequestHandler):
    def log_message(self,*a): pass
    def _send(self,status,obj):
        b=json.dumps(obj).encode(); self.send_response(status)
        self.send_header("Content-Type","application/json"); self.send_header("Content-Length",str(len(b))); self.end_headers(); self.wfile.write(b)
    def _auth(self):
        token=self.headers.get("Authorization","")
        return bool(cfg.operator_api_token) and hmac.compare_digest(token,f"Bearer {cfg.operator_api_token}")
    def _body(self):
        n=int(self.headers.get("Content-Length") or 0)
        if n>65536: raise Refusal("too_large","Body too large",413)
        return json.loads(self.rfile.read(n) or b"{}")
    def _raw_body(self):
        n=int(self.headers.get("Content-Length") or 0)
        if n>262144: raise Refusal("too_large","Body too large",413)
        return self.rfile.read(n)
    def do_GET(self):
        path=urlparse(self.path).path
        try:
            if path=="/health":
                return self._send(200,{"ok":True,"structure":"1 Push and Go","account":"Chase ••9804","enabled":cfg.enabled,"ach_pull_enabled":cfg.ach_pull_enabled,"push_enabled":cfg.push_enabled,"worker_enabled":cfg.worker_enabled,"seeder_enabled":cfg.seeder_enabled,
                  "ledger_orchestration_enabled":cfg.ledger_orchestration_enabled,"ledger_sweep_enabled":cfg.ledger_sweep_enabled,
                  "push_only_mode":cfg.push_only_mode,
                  "pull_provider":cfg.pull_provider,"dwolla_enabled":cfg.dwolla_enabled,"dwolla_pull_enabled":cfg.dwolla_pull_enabled,
                  "dwolla_sandbox_mode":cfg.dwolla_sandbox_mode and cfg.dwolla_env!="production",
                  "straddle_enabled":cfg.straddle_enabled,"straddle_pull_enabled":cfg.straddle_pull_enabled,"straddle_configured":injector.straddle_configured(),
                  "straddle_sandbox_mode":cfg.straddle_sandbox_mode and cfg.straddle_env!="production",
                  "straddle_webhook_enabled":cfg.straddle_webhook_enabled,"straddle_webhook_configured":bool(cfg.straddle_webhook_secret),
                  "moov_enabled":cfg.moov_enabled,"moov_pull_enabled":cfg.moov_pull_enabled,"moov_configured":injector.moov_configured(),
                  "moov_sandbox_mode":cfg.moov_sandbox_mode,"moov_push_method":cfg.moov_push_method,
                  "nacha_enabled":cfg.nacha_enabled,"nacha_configured":nacha_configured(cfg),
                  "hyperswitch_enabled":cfg.hyperswitch_enabled,"hyperswitch_push_enabled":cfg.hyperswitch_push_enabled,"hyperswitch_configured":hyperswitch_configured(cfg),
                  "sequence_enabled":cfg.sequence_enabled,"sequence_push_enabled":cfg.sequence_push_enabled,"sequence_configured":sequence_configured(cfg),"sequence_mirror_enabled":cfg.sequence_mirror_enabled,"sequence_simulation":cfg.sequence_simulation,"sequence_money_account":"Money Account",
                  "lithic_enabled":cfg.lithic_enabled,"lithic_push_enabled":cfg.lithic_push_enabled,"lithic_configured":lithic_configured(cfg),"lithic_mirror_enabled":cfg.lithic_mirror_enabled,
                  "push_router_enabled":cfg.push_router_enabled,"push_rail_order":parse_rail_order(cfg),"push_preferred_method":cfg.push_preferred_method,"push_rails":push_rail_readiness(cfg,assigned=injector.assigned),
                  "assigned_account_configured":injector.assigned_account_configured(),"assigned_account_enabled":cfg.assigned_account_enabled,
                  "per_transfer_cap_cents":cfg.per_transfer_cap_cents,"daily_cap_cents":cfg.daily_cap_cents})
            if not self._auth(): return self._send(401,{"error":"unauthorized"})
            if path=="/v1/worker/status": return self._send(200,worker.status())
            if path=="/v1/moov/payment-methods":
                # READ-ONLY operator route: the configured Moov
                # account's payment methods (IDs + types only; see
                # _run_moov_payment_methods). No writes, no gates.
                if not (cfg.moov_api_key_id and cfg.moov_api_secret):
                    return self._send(503,{"error":"moov_not_configured"})
                return self._send(200,{"payment_methods":_run_moov_payment_methods()})
            if path.startswith("/v1/moov/transfers/"):
                # READ-ONLY operator route: one Moov transfer's
                # evidence (IDs, status, amount only; see
                # _run_moov_transfer). No writes, no gates.
                if not (cfg.moov_api_key_id and cfg.moov_api_secret):
                    return self._send(503,{"error":"moov_not_configured"})
                return self._send(200,{"transfer":_run_moov_transfer(unquote(path.split("/")[4]))})
            if path.startswith("/v1/injections/"): return self._send(200,injector.get(unquote(path.split("/")[3])))
            return self._send(404,{"error":"not_found"})
        except Refusal as e: return self._send(e.status,{"error":e.code,"message":e.message})
    def do_POST(self):
        path=urlparse(self.path).path
        try:
            if path=="/v1/webhooks/straddle":
                # Straddle deliveries carry no operator token; the
                # HMAC signature over the raw body is the credential.
                # Notification only: record once, audit, never seed,
                # push, or advance money state from a webhook.
                if not rate_ok(self.client_address[0],limit=120): return self._send(429,{"error":"rate_limited"})
                raw=self._raw_body()
                if not cfg.straddle_webhook_enabled or not cfg.straddle_webhook_secret:
                    return self._send(503,{"error":"webhook_not_configured"})
                webhook_id=self.headers.get("webhook-id","")
                if not verify_straddle_signature(cfg.straddle_webhook_secret,webhook_id,
                        self.headers.get("webhook-timestamp",""),raw,
                        self.headers.get("webhook-signature","")):
                    return self._send(401,{"error":"invalid_signature"})
                try: payload=json.loads(raw or b"{}")
                except json.JSONDecodeError: return self._send(400,{"error":"invalid_json"})
                event_type,entity_id=event_summary(payload)
                fresh=store.record_webhook("straddle",webhook_id,event_type,entity_id)
                if fresh: store.audit("straddle_webhook",entity_id or webhook_id,event_type)
                return self._send(200,{"received":True,"duplicate":not fresh})
            if path=="/v1/dwolla/enroll-sandbox":
                # TEMPORARY sandbox-enrollment door: carries no operator
                # token (not yet set); the one-shot nonce is the
                # credential, and the door exists only in the sandbox
                # env while DWOLLA_ENROLL_ENABLED=true. Creates Dwolla
                # sandbox test objects ONLY (no transfers, no gates);
                # the result is resource IDs, never secrets.
                if not rate_ok("enroll:"+self.client_address[0],limit=5,window=300):
                    return self._send(429,{"error":"rate_limited"})
                gate=_enroll_gate(cfg,self.headers.get("X-Enroll-Nonce",""))
                if gate: return self._send(gate[0],{"error":gate[1]})
                if not (cfg.dwolla_key and cfg.dwolla_secret):
                    return self._send(503,{"error":"dwolla_not_configured"})
                try:
                    return self._send(200,_run_dwolla_enroll())
                except ProviderStepError as e:
                    # Pinpoints WHICH enroll step/call Dwolla rejected:
                    # step name + HTTP method + path only (no bodies,
                    # no secrets), plus Dwolla's parsed code/message
                    # and the fixture Customer's status when the enroll
                    # flow had already read it.
                    failure={"error":"dwolla_step_failed","step":e.step,"method":e.method,"path":e.path,"message":str(e)}
                    if getattr(e,"customer_status",None): failure["customer_status"]=e.customer_status
                    if getattr(e,"diagnostic_unverified_funding_source",None): failure["diagnostic_unverified_funding_source"]=e.diagnostic_unverified_funding_source
                    return self._send(e.status or 502,failure)
                except ProviderDefinite as e:
                    return self._send(e.status or 502,{"error":"dwolla_rejected","message":str(e)})
                except ProviderAmbiguous as e:
                    return self._send(502,{"error":"dwolla_ambiguous","message":str(e)})
            if path=="/v1/dwolla/inspect-sandbox":
                # TEMPORARY sandbox-inspection door: READ-ONLY sibling
                # of the enrollment door, with the SAME gating (sandbox
                # env + DWOLLA_ENROLL_ENABLED + one-shot nonce). It
                # performs ZERO Dwolla writes (GETs only) and returns
                # ids/names/types/statuses/link relation names only --
                # never emails, account/routing numbers or secrets.
                if not rate_ok("inspect:"+self.client_address[0],limit=5,window=300):
                    return self._send(429,{"error":"rate_limited"})
                gate=_enroll_gate(cfg,self.headers.get("X-Enroll-Nonce",""))
                if gate: return self._send(gate[0],{"error":gate[1]})
                if not (cfg.dwolla_key and cfg.dwolla_secret):
                    return self._send(503,{"error":"dwolla_not_configured"})
                return self._send(200,_run_dwolla_inspect())
            if path=="/v1/dwolla/fresh-test-sandbox":
                # TEMPORARY fresh-identity probe door: SAME gating as
                # the enroll/inspect doors (sandbox env +
                # DWOLLA_ENROLL_ENABLED + one-shot nonce). Creates
                # TWO sandbox Customers with fully unique test
                # identities and ONE bank funding source on each
                # (the only writes it is allowed), then reads their
                # statuses immediately and after a wait. The result
                # is ids/types/statuses and Dwolla's exact errors
                # only -- never identity values or secrets.
                if not rate_ok("fresh-test:"+self.client_address[0],limit=5,window=300):
                    return self._send(429,{"error":"rate_limited"})
                gate=_enroll_gate(cfg,self.headers.get("X-Enroll-Nonce",""))
                if gate: return self._send(gate[0],{"error":gate[1]})
                if not (cfg.dwolla_key and cfg.dwolla_secret):
                    return self._send(503,{"error":"dwolla_not_configured"})
                try:
                    return self._send(200,_run_dwolla_fresh_test())
                except ProviderDefinite as e:
                    return self._send(e.status or 502,{"error":"dwolla_rejected","message":str(e)})
                except ProviderAmbiguous as e:
                    return self._send(502,{"error":"dwolla_ambiguous","message":str(e)})
            if not self._auth(): return self._send(401,{"error":"unauthorized"})
            if not rate_ok(self.client_address[0]): return self._send(429,{"error":"rate_limited"})
            body=self._body(); parts=path.split("/")
            if path=="/v1/1-push-and-go":
                if set(body)-{"amount_cents"}:
                    raise Refusal("unexpected_fields","Only amount_cents is accepted; send Idempotency-Key header")
                key=self.headers.get("Idempotency-Key")
                if not key: raise Refusal("idempotency_key_required","Idempotency-Key header required")
                return self._send(200,injector.one_push_and_go(amount_cents=body.get("amount_cents"),idempotency_key=key))
            if len(parts)==5 and parts[1:3]==["v1","injections"] and parts[4] in ("advance","refresh"):
                if set(body)-{"sweep_reference"}:
                    raise Refusal("unexpected_fields","Only sweep_reference is accepted")
                return self._send(200,injector.advance(unquote(parts[3]),sweep_reference=body.get("sweep_reference")))
            if len(parts)==5 and parts[1:3]==["v1","injections"] and parts[4]=="recover":
                return self._send(200,injector.recover(unquote(parts[3]),outcome=body.get("outcome"),evidence=body.get("evidence"),provider_transaction_id=body.get("provider_transaction_id"),pull_transaction_id=body.get("pull_transaction_id")))
            return self._send(404,{"error":"not_found"})
        except Refusal as e: return self._send(e.status,{"error":e.code,"message":e.message})
        except (ValueError,json.JSONDecodeError): return self._send(400,{"error":"invalid_json"})
if __name__=="__main__":
    # Same-process optional worker (default OFF): no extra paid service.
    # worker_main.py is the separate-process entrypoint if ever wanted.
    if cfg.worker_enabled:
        threading.Thread(target=worker.run_forever,daemon=True,name="seeder-worker").start()
    try:
        ThreadingHTTPServer(("0.0.0.0",cfg.port),Handler).serve_forever()
    finally:
        worker.stop()
