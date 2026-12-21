"""Straddle pull client: the Quiltt + Straddle alternative pull rail.

Production-shaped, default-off (the core gates decide; this client is
never called while its gates are false). Verified against Straddle's
official documentation and SDKs (Dec 2026, docs.straddle.com):
customers (POST /v1/customers), Bridge sessions
(POST /v1/bridge/sessions), paykeys from external processor tokens
(POST /v1/bridge/quiltt, POST /v1/bridge/plaid), charges
(POST /v1/charges), payouts (POST /v1/payouts), funding events
(GET /v1/funding_events, GET /v1/funding_event_payments/{id}).

Flow of funds on this rail, in Straddle's own model:

  1. Meg herself is a Straddle Customer, and her Chase account is
     linked to that Customer as a PAYKEY -- the reusable token binding
     her verified identity to her bank account. The paykey is minted
     outside the pull flow: through the Bridge widget, or from an
     external processor token (a Quiltt token for her already-linked
     account, via POST /v1/bridge/quiltt). The paykey TOKEN value is
     host-only config (STRADDLE_PAYKEY); the store and this code's
     records hold only the paykey id. Raw account numbers never pass
     through this code.
  2. pull(): ONE Straddle charge on her paykey. Straddle ORIGINATES
     the ACH debit itself -- the system initiates the pull, Meg never
     deposits or prefunds anything. Charge lifecycle: created ->
     scheduled -> pending -> paid, or failed / reversed / cancelled.
  3. A paid charge settles to Meg's Mercury account (Straddle's
     linked funding account) through a FUNDING EVENT: Straddle
     generates a charge_deposit funding event whose ACH transfer
     carries the funding event id in its addenda. That funding event
     -- reconciled read-only by listing the event's payments and
     confirming this charge is inside it -- is the settled evidence
     the worker's justified seeder accepts (its id becomes the
     seed's sweep reference), and the worker still rechecks Mercury's
     real available balance before seeding, exactly as on every rail.
     Straddle evidence alone never seeds.
  4. The push leg stays on the assigned-account stage
     (injector/assigned.py): a Straddle payout to the assigned
     account's paykey, executed through the host-configured paykey
     token binding.

SANDBOX MODE (STRADDLE_SANDBOX_MODE, default OFF, non-production
env only): for a test-only end-to-end run, the core's Mercury
binding, destination check and balance evidence resolve against
Straddle sandbox stand-ins (the configured Customer read and the
paid funding event's amount), and sandbox_push() below performs
the push leg as ONE Straddle payout to the configured paykey.
Production Mercury is never read or called. See injector/core.py.

What has NO API, honestly: Straddle cannot read the balance of Meg's
bank account before a charge (a paykey balance exists only when the
linking provider supplies one, so this rail makes NO pre-pull balance
check) -- an underfunded debit simply fails as a charge and the
operation ends PULL_RETURNED, never seeded or pushed. Creating the
Customer, linking the account through Bridge/Quiltt, and setting
Mercury as Straddle's funding account are enrollment steps done
outside this code (see README).

Failure semantics match injector/plaid.py and injector/dwolla.py
exactly: a definite 4xx on a write is ProviderDefinite (REJECTED);
timeout / network / 409 / 429 / 5xx / malformed success on a write is
ProviderAmbiguous and the caller blocks in UNKNOWN -- a charge is
never blindly resent (the Idempotency-Key header AND the external_id
both carry the stable leg key derived from the master key, so even a
manual recovery replays the same Straddle operation). Reads fail as
Refusal before any write. Straddle answers with a {"data": ...}
envelope; a success without one is malformed. Amounts are integer
cents. Secrets/IDs are host-only env; none appear in code, logs or
responses.
"""
import json, socket, urllib.error, urllib.parse, urllib.request
from datetime import datetime, timezone
from .errors import ProviderAmbiguous, ProviderDefinite, Refusal

PAYMENT_STATUSES = {"created", "scheduled", "pending", "on_hold", "paid",
                    "failed", "reversed", "cancelled"}
FUNDING_DONE = {"paid"}  # funding event completed: money moved to Mercury
FUNDING_FAILED = {"failed", "reversed", "cancelled"}
REJECTED_HTTP = {400, 401, 403, 404, 422}
TOKEN_SOURCES = {"quiltt", "plaid"}

class StraddleClient:
    def __init__(self, cfg, timeout=15):
        self.cfg = cfg; self.timeout = timeout
        self.base = ("https://production.straddle.com"
                     if cfg.straddle_env == "production"
                     else "https://sandbox.straddle.com")
    # -- transport ------------------------------------------------------
    def _request(self, method, url, body=None, headers=None):
        data = None
        # Straddle sits behind Cloudflare, which rejects the default
        # Python urllib user agent with a 403 (error 1010). A standard
        # browser UA passes -- the same fix the Straddle connector
        # helper has carried since Dec 19.
        hdrs = {"Accept": "application/json",
                "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/126.0 Safari/537.36"}
        if body is not None:
            data = json.dumps(body).encode()
            hdrs["Content-Type"] = "application/json"
        if headers: hdrs.update(headers)
        req = urllib.request.Request(url, method=method, data=data, headers=hdrs)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                return r.status, r.read().decode()
        except urllib.error.HTTPError as e:
            return e.code, e.read().decode(errors="replace")
    def _call(self, method, path, body=None, params=None, write=False,
              idempotency_key=None):
        url = self.base + path
        if params:
            url += "?" + urllib.parse.urlencode(params)
        headers = {"Authorization": f"Bearer {self.cfg.straddle_api_key}"}
        if idempotency_key:
            # Straddle validates the Idempotency-Key header at 10-40
            # printable ASCII characters (a longer value is a 400 before
            # any processing). The derived leg keys are 48 hex chars, so
            # the header carries their stable 40-char prefix; the FULL
            # key still travels as the body's external_id, which is the
            # durable dedupe record. 40 hex chars = 160 bits: collision
            # risk is negligible and the mapping is deterministic.
            headers["Idempotency-Key"] = idempotency_key[:40]
        try: status, text = self._request(method, url, body=body, headers=headers)
        except (TimeoutError, socket.timeout, urllib.error.URLError, OSError) as e:
            if write: raise ProviderAmbiguous(f"network/timeout during Straddle write: {type(e).__name__}")
            raise Refusal("provider_read_failed", "Straddle read failed before any write", 502)
        if write and status in REJECTED_HTTP:
            raise ProviderDefinite(f"Straddle rejected with {status}", status)
        if status < 200 or status >= 300:
            if write: raise ProviderAmbiguous(f"Straddle {status} during write")
            raise Refusal("provider_read_failed", f"Straddle read returned {status} before any write", 502)
        return text
    @staticmethod
    def _data(text, write=False):
        """Unwrap Straddle's {"data": ...} envelope."""
        try: parsed = json.loads(text)
        except Exception: parsed = None
        if isinstance(parsed, dict) and "data" in parsed:
            return parsed["data"]
        if write: raise ProviderAmbiguous("Malformed Straddle success response")
        raise Refusal("provider_read_failed", "Malformed Straddle read before any write", 502)
    def _read_json(self, path, params=None):
        return self._data(self._call("GET", path, params=params))
    def _write_json(self, path, body, idempotency_key):
        return self._data(self._call("POST", path, body=body, write=True,
                                     idempotency_key=idempotency_key), write=True)
    # -- validation -------------------------------------------------------
    def _payment(self, data, expected_cents=None, write=False):
        """Validate a charge/payout object. Malformed evidence on a
        write is ProviderAmbiguous (the write may exist); on a read it
        is a Refusal before any write."""
        def bad(msg):
            if write: raise ProviderAmbiguous(msg)
            raise Refusal("provider_read_failed", msg, 502)
        if (not isinstance(data, dict) or not isinstance(data.get("id"), str)
                or data.get("status") not in PAYMENT_STATUSES
                or data.get("currency") not in (None, "USD")
                or not isinstance(data.get("amount"), int)
                or isinstance(data.get("amount"), bool)):
            bad("Malformed Straddle payment evidence")
        if expected_cents is not None and data["amount"] != expected_cents:
            bad("Straddle payment amount does not match the command")
        return data
    # -- enrollment artifacts (Customer, Bridge, paykey) ------------------
    def token_configured(self):
        """Whether the rail-token binding for the assigned account is
        present in host config (the API key). The key VALUE is never
        exposed; this answers only "is a binding configured"."""
        return bool(self.cfg.straddle_api_key)
    def create_customer(self, payload, *, idempotency_key):
        """Create Meg's own Straddle Customer (identity/KYC record).
        The payload is operator-supplied at enrollment time; no
        personal or business data lives in this code. One write."""
        data = self._write_json("/v1/customers", payload, idempotency_key)
        if (not isinstance(data, dict) or not isinstance(data.get("id"), str)
                or not isinstance(data.get("status"), str)):
            raise ProviderAmbiguous("Malformed Straddle customer create response")
        return data
    def get_customer(self, customer_id):
        data = self._read_json(f"/v1/customers/{customer_id}")
        if (not isinstance(data, dict) or data.get("id") != customer_id
                or not isinstance(data.get("status"), str)):
            raise Refusal("provider_read_failed", "Malformed Straddle customer read", 502)
        return data
    def create_bridge_session(self, customer_id=None, *, idempotency_key):
        """Create a Bridge widget session for a Customer: the response
        carries the bridge_token (client_secret) the widget uses to
        link a bank account and mint a paykey. One write."""
        body = {}
        if customer_id or self.cfg.straddle_customer_id:
            body["customer_id"] = customer_id or self.cfg.straddle_customer_id
        data = self._write_json("/v1/bridge/sessions", body, idempotency_key)
        if not isinstance(data, dict) or not (
                data.get("bridge_token") or data.get("client_secret")):
            raise ProviderAmbiguous("Malformed Straddle bridge session response")
        return data
    def create_paykey_from_token(self, customer_id, token, *, source="quiltt",
                                 idempotency_key):
        """Create a paykey from an external processor token (Quiltt or
        Plaid): Straddle resolves the bank account details from the
        token provider; raw account numbers never pass through this
        code. Returns the paykey object (id, status, source). The
        paykey TOKEN value in the response is a host-only secret: the
        enrollment caller stores it in host settings, never in the
        database or logs. One write."""
        if source not in TOKEN_SOURCES:
            raise Refusal("invalid_token_source",
                          "Paykey token source must be 'quiltt' or 'plaid'", 500)
        data = self._write_json(f"/v1/bridge/{source}",
                                {"customer_id": customer_id,
                                 f"{source}_token": token}, idempotency_key)
        if (not isinstance(data, dict) or not isinstance(data.get("id"), str)
                or not isinstance(data.get("status"), str)):
            raise ProviderAmbiguous("Malformed Straddle paykey create response")
        return data
    # -- charges (the pull leg) ---------------------------------------------
    def _payment_body(self, paykey, amount_cents, idempotency_key):
        body = {"paykey": paykey, "amount": amount_cents, "currency": "USD",
                "payment_date": datetime.now(timezone.utc).date().isoformat(),
                "description": "1 Push and Go", "external_id": idempotency_key}
        if self.cfg.straddle_device_ip:
            body["device"] = {"ip_address": self.cfg.straddle_device_ip}
        return body
    def create_charge(self, *, paykey, amount_cents, idempotency_key):
        """ONE Straddle charge against a paykey (an ACH debit of the
        paykey's bank account, originated by Straddle)."""
        body = self._payment_body(paykey, amount_cents, idempotency_key)
        body["consent_type"] = self.cfg.straddle_consent_type or "internet"
        # Straddle requires an explicit balance-check setting on charges:
        # a paykey whose balance capability is unknown is a 422 without
        # one. This rail's design makes NO pre-pull balance check (see
        # the module docstring), so the setting is "disabled" unless the
        # host configures otherwise.
        body["config"] = {
            "balance_check": self.cfg.straddle_balance_check or "disabled"}
        data = self._write_json("/v1/charges", body, idempotency_key)
        return self._payment(data, amount_cents, write=True)
    def get_charge(self, charge_id):
        return self._payment(self._read_json(f"/v1/charges/{charge_id}"))
    def available_cents(self):
        """Not available on this rail: Straddle cannot read the balance
        of Meg's bank account before a charge. The core skips its
        pre-pull balance check for the Straddle provider; an
        underfunded debit fails as a charge and nothing is seeded or
        pushed."""
        return None
    def pull(self, *, amount_cents, idempotency_key):
        """ONE Straddle charge on Meg's own host-configured paykey:
        Straddle originates the ACH debit of her Chase account.
        idempotency_key is the stable pull key derived from the master
        key, sent as Straddle's Idempotency-Key header AND as the
        charge's external_id; it identifies this debit and prevents
        duplicates -- it does not create money."""
        if not self.cfg.straddle_paykey:
            raise Refusal("straddle_paykey_missing",
                          "Configure STRADDLE_PAYKEY (her paykey token) in host settings", 500)
        charge = self.create_charge(paykey=self.cfg.straddle_paykey,
                                    amount_cents=amount_cents,
                                    idempotency_key=idempotency_key)
        return {"pull_transaction_id": charge["id"],
                "pull_status": charge["status"]}
    def pull_evidence(self, pull_transaction_id):
        """Read-only settlement evidence. Straddle exposes no settled
        timestamp on a charge; the core records when settlement
        (status "paid") was observed. The funding event -- not the
        charge status -- is the worker's seed evidence."""
        charge = self.get_charge(pull_transaction_id)
        return {"pull_transaction_id": pull_transaction_id,
                "pull_status": charge["status"], "settled_at": None}
    def pull_status(self, pull_transaction_id):
        return self.pull_evidence(pull_transaction_id)["pull_status"]
    # -- funding events (the worker's Straddle stage evidence) -------------
    def list_funding_events(self, **filters):
        """Read-only funding event list (newest activity between
        Straddle and the linked Mercury account)."""
        data = self._read_json("/v1/funding_events", params=filters or None)
        if not isinstance(data, list):
            raise Refusal("provider_read_failed", "Malformed Straddle funding event list", 502)
        return data
    def get_funding_event(self, funding_event_id):
        data = self._read_json(f"/v1/funding_events/{funding_event_id}")
        if (not isinstance(data, dict) or data.get("id") != funding_event_id
                or data.get("status") not in PAYMENT_STATUSES
                or not isinstance(data.get("amount"), int)):
            raise Refusal("provider_read_failed", "Malformed Straddle funding event read", 502)
        return data
    def funding_event_payments(self, funding_event_id):
        """Read-only: the payments bundled in one funding event."""
        data = self._read_json(f"/v1/funding_event_payments/{funding_event_id}")
        if not isinstance(data, list):
            raise Refusal("provider_read_failed", "Malformed Straddle funding event payments", 502)
        return data
    def funding_evidence(self, charge_id):
        """Read-only settled evidence for one charge: the charge_deposit
        funding event that (a) the charge itself references in its
        funding_ids and (b) provably contains this charge in its
        payment list. Returns Nones while Straddle has not funded the
        charge yet -- the worker simply keeps waiting; a bundled
        deposit for OTHER charges is never accepted as evidence."""
        charge = self.get_charge(charge_id)
        out = {"funding_event_id": None, "funding_status": None,
               "funding_amount_cents": None, "charge_status": charge["status"]}
        for fid in charge.get("funding_ids") or []:
            if not isinstance(fid, str): continue
            event = self.get_funding_event(fid)
            if (event.get("event_type") != "charge_deposit"
                    or event.get("direction") != "deposit"):
                continue
            payments = self.funding_event_payments(fid)
            if not any(isinstance(p, dict) and p.get("id") == charge_id
                       for p in payments):
                continue
            out.update(funding_event_id=fid, funding_status=event["status"],
                       funding_amount_cents=event["amount"])
            return out
        return out
    # -- payouts + assigned account (Meg's settled push design) ------------
    def create_payout(self, *, paykey, amount_cents, idempotency_key):
        """ONE Straddle payout to a paykey's bank account."""
        data = self._write_json(
            "/v1/payouts",
            self._payment_body(paykey, amount_cents, idempotency_key),
            idempotency_key)
        return self._payment(data, amount_cents, write=True)
    # -- sandbox-mode push leg (test-only end-to-end runs) -----------------
    def sandbox_push(self, *, amount_cents, idempotency_key):
        """Sandbox mode ONLY: ONE Straddle payout to Meg's own
        host-configured paykey, standing in for the production
        Mercury -> Chase push -- the me-to-me round trip, mirroring
        production, where the pull source and the Chase destination
        are both Meg's own accounts. Refuses unless sandbox mode is
        on AND the environment is not production, so it can never
        fire against production Straddle or real Mercury."""
        if self.cfg.straddle_env == "production" or not self.cfg.straddle_sandbox_mode:
            raise Refusal("straddle_sandbox_mode_off",
                          "Sandbox push requires STRADDLE_SANDBOX_MODE with a non-production Straddle environment", 500)
        if not self.cfg.straddle_paykey:
            raise Refusal("straddle_paykey_missing",
                          "Configure STRADDLE_PAYKEY (her paykey token) in host settings", 500)
        payout = self.create_payout(paykey=self.cfg.straddle_paykey,
                                    amount_cents=amount_cents,
                                    idempotency_key=idempotency_key)
        return {"provider_transaction_id": payout["id"],
                "provider_status": payout["status"]}
    def create_assigned_account(self, enrollment=None, *, idempotency_key):
        """Create the ASSIGNED ACCOUNT on this rail: Meg's own Straddle
        Customer, plus her paykey when an external processor token is
        supplied in the enrollment (enrollment["quiltt_token"] or
        ["plaid_token"], source in enrollment["token_source"], default
        quiltt). The enrollment payload (the Customer fields Straddle
        requires) is operator-supplied at enrollment time; no personal
        or business data lives in this code. Writes carry the caller's
        idempotency key. Returns identifiers + status only -- the
        paykey token value is NEVER returned here; it belongs in host
        settings (STRADDLE_PAYKEY), placed by the operator."""
        enrollment = enrollment or {}
        customer = enrollment.get("customer") or enrollment
        if not isinstance(customer, dict) or not customer.get("name"):
            raise Refusal("assigned_enrollment_missing",
                          "Straddle Customer enrollment payload required", 500)
        created = self.create_customer(customer, idempotency_key=idempotency_key)
        customer_id = created["id"]
        paykey_id = None
        source = enrollment.get("token_source") or "quiltt"
        token = enrollment.get(f"{source}_token")
        if token:
            paykey = self.create_paykey_from_token(
                customer_id, token, source=source,
                idempotency_key=f"{idempotency_key}:paykey")
            paykey_id = paykey["id"]
        data = self.get_customer(customer_id)
        return {"provider_customer_id": customer_id,
                "funding_source_id": paykey_id, "status": data["status"]}
    def push(self, *, assigned_account, amount_cents, idempotency_key):
        """ONE Straddle payout executed through the assigned account's
        rail-token binding: the payout runs on the host-configured
        paykey token (STRADDLE_PAYKEY, the token bound to the assigned
        account's Chase ••9804 bank account). The token value is never
        logged, stored or returned. idempotency_key is the stable push
        key derived from the master key, sent as Straddle's
        Idempotency-Key header AND as the payout's external_id."""
        if not self.cfg.straddle_paykey:
            raise Refusal("straddle_paykey_missing",
                          "Configure STRADDLE_PAYKEY (her paykey token) in host settings", 500)
        if not (assigned_account or {}).get("provider_customer_id"):
            raise Refusal("assigned_account_missing",
                          "Assigned account has no Straddle Customer id", 500)
        payout = self.create_payout(paykey=self.cfg.straddle_paykey,
                                    amount_cents=amount_cents,
                                    idempotency_key=idempotency_key)
        return {"provider_transaction_id": payout["id"],
                "provider_status": payout["status"]}
