import hmac, json, time
from collections import defaultdict, deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlparse
from injector.config import Config
from injector.core import Injector
from injector.errors import Refusal
from injector.mercury import MercuryClient
from injector.store import InMemoryStore, PostgresStore

cfg=Config.from_env()
if cfg.database_url: store=PostgresStore(cfg.database_url)
elif cfg.allow_inmemory_store: store=InMemoryStore()
else: raise SystemExit("DATABASE_URL required (or ALLOW_INMEMORY_STORE=true for local dev only)")
injector=Injector(cfg,store,MercuryClient(cfg))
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
    def do_GET(self):
        path=urlparse(self.path).path
        try:
            if path=="/health":
                return self._send(200,{"ok":True,"structure":"1 Push and Go","account":"Chase ••9804","enabled":cfg.enabled,
                  "per_transfer_cap_cents":cfg.per_transfer_cap_cents,"daily_cap_cents":cfg.daily_cap_cents})
            if not self._auth(): return self._send(401,{"error":"unauthorized"})
            if path.startswith("/v1/injections/"): return self._send(200,injector.get(unquote(path.split("/")[3])))
            return self._send(404,{"error":"not_found"})
        except Refusal as e: return self._send(e.status,{"error":e.code,"message":e.message})
    def do_POST(self):
        path=urlparse(self.path).path
        try:
            if not self._auth(): return self._send(401,{"error":"unauthorized"})
            if not rate_ok(self.client_address[0]): return self._send(429,{"error":"rate_limited"})
            body=self._body(); parts=path.split("/")
            if path=="/v1/1-push-and-go":
                if set(body)-{"amount_cents"}:
                    raise Refusal("unexpected_fields","Only amount_cents is accepted; send Idempotency-Key header")
                key=self.headers.get("Idempotency-Key")
                if not key: raise Refusal("idempotency_key_required","Idempotency-Key header required")
                return self._send(200,injector.one_push_and_go(amount_cents=body.get("amount_cents"),idempotency_key=key))
            if len(parts)==5 and parts[1:3]==["v1","injections"] and parts[4]=="refresh":
                return self._send(200,injector.refresh(unquote(parts[3])))
            if len(parts)==5 and parts[1:3]==["v1","injections"] and parts[4]=="recover":
                return self._send(200,injector.recover(unquote(parts[3]),outcome=body.get("outcome"),evidence=body.get("evidence"),provider_transaction_id=body.get("provider_transaction_id")))
            return self._send(404,{"error":"not_found"})
        except Refusal as e: return self._send(e.status,{"error":e.code,"message":e.message})
        except (ValueError,json.JSONDecodeError): return self._send(400,{"error":"invalid_json"})
if __name__=="__main__":
    ThreadingHTTPServer(("0.0.0.0",cfg.port),Handler).serve_forever()
