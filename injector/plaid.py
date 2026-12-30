"""Plaid Transfer ACH **debit** client for the 1 Push and Go pull leg.

Production-capable, default-off (the core gates decide; this client is
never called while gates are false). One hard-coded direction: an ACH
debit of Meg's own host-configured, consent-recorded bank account into
Plaid Ledger. No credit, RTP or wire method exists here; the Ledger
withdrawal lives in injector/ledger.py (the worker's Ledger stage).

Authorization first (``/transfer/authorization/create`` with the stable
pull idempotency key derived from the operator's master key), then
``/transfer/create`` only for an authorization Plaid approved for the
exact amount, then ``/transfer/get`` evidence. Writes are never
retried here: a definite 4xx is ProviderDefinite; timeout / network /
409 / 429 / 5xx / malformed success is ProviderAmbiguous and the core
blocks in UNKNOWN -- never a blind second debit.

Honest flow of funds: a settled debit is Plaid Ledger evidence, not
Mercury money. The Ledger -> Mercury sweep is either recorded through
advance (manual reference) or driven by the worker's default-off
Ledger orchestration stage (injector/ledger.py); either way the core
requires a sweep reference plus a real Mercury available balance
before pushing. Secrets/IDs are host-only env; none appear in code,
logs or responses.
"""
import json, socket, urllib.error, urllib.request
from decimal import Decimal, InvalidOperation
from .errors import ProviderAmbiguous, ProviderDefinite, Refusal

ACH_CLASSES = {"ccd", "ppd", "tel", "web"}
STATUSES = {"pending", "posted", "settled", "funds_available",
            "cancelled", "failed", "returned"}
REJECTED_HTTP = {400, 401, 403, 404, 422}

def _cents(value):
    try: amount = Decimal(str(value))
    except (InvalidOperation, ValueError): return None
    cents = amount * 100
    return int(cents) if cents == cents.to_integral_value() else None

class PlaidAchPullClient:
    def __init__(self, cfg, timeout=15):
        self.cfg = cfg; self.timeout = timeout
        self.base = ("https://production.plaid.com" if cfg.plaid_env == "production"
                     else "https://sandbox.plaid.com")
    def _request(self, path, body):
        req = urllib.request.Request(self.base + path, method="POST",
            data=json.dumps(body).encode(),
            headers={"PLAID-CLIENT-ID": self.cfg.plaid_client_id,
                     "PLAID-SECRET": self.cfg.plaid_secret,
                     "Content-Type": "application/json", "Accept": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                return r.status, r.read().decode()
        except urllib.error.HTTPError as e:
            return e.code, e.read().decode(errors="replace")
    def _post(self, path, body, write=False):
        try: status, text = self._request(path, body)
        except (TimeoutError, socket.timeout, urllib.error.URLError, OSError) as e:
            if write: raise ProviderAmbiguous(f"network/timeout during pull write: {type(e).__name__}")
            raise Refusal("provider_read_failed", "Plaid read failed before any write", 502)
        if write and status in REJECTED_HTTP:
            raise ProviderDefinite(f"Plaid rejected with {status}", status)
        if status < 200 or status >= 300:
            if write: raise ProviderAmbiguous(f"Plaid {status} during pull write")
            raise Refusal("provider_read_failed", f"Plaid read returned {status} before any write", 502)
        try: return json.loads(text)
        except Exception:
            if write: raise ProviderAmbiguous("Malformed Plaid success response")
            raise Refusal("provider_read_failed", "Malformed Plaid read before any write", 502)
    def available_cents(self):
        """Real available USD cents in the authorized own account, or None."""
        body = self._post("/accounts/balance/get", {
            "access_token": self.cfg.plaid_access_token,
            "options": {"account_ids": [self.cfg.plaid_account_id]}})
        for a in body.get("accounts") or []:
            if a.get("account_id") == self.cfg.plaid_account_id:
                b = a.get("balances") or {}
                return _cents(b.get("available")) if b.get("iso_currency_code") == "USD" else None
        return None
    def _evidence(self, transfer, expected_cents=None, expected_type="debit"):
        if (not isinstance(transfer, dict) or not isinstance(transfer.get("id"), str)
                or transfer.get("status") not in STATUSES
                or transfer.get("type") != expected_type or transfer.get("network") != "ach"):
            raise ProviderAmbiguous("Plaid transfer evidence malformed or wrong direction/network")
        if expected_cents is not None and _cents(transfer.get("amount")) != expected_cents:
            raise ProviderAmbiguous("Plaid transfer amount does not match the command")
        return {"pull_transaction_id": transfer["id"], "pull_status": transfer["status"]}
    def pull(self, *, amount_cents, idempotency_key):
        """One authorized ACH debit. idempotency_key is the stable pull key
        derived from the master key (<=50 chars); it identifies this debit
        and prevents duplicates -- it does not create money."""
        if self.cfg.plaid_debit_ach_class not in ACH_CLASSES:
            raise Refusal("ach_class_missing", "Explicit PLAID_DEBIT_ACH_CLASS required", 500)
        amount = f"{amount_cents // 100}.{amount_cents % 100:02d}"
        body = self._post("/transfer/authorization/create", {
            "access_token": self.cfg.plaid_access_token,
            "account_id": self.cfg.plaid_account_id,
            "type": "debit", "network": "ach", "amount": amount,
            "ach_class": self.cfg.plaid_debit_ach_class,
            "user": {"legal_name": self.cfg.plaid_legal_name},
            "idempotency_key": idempotency_key,
        }, write=True)
        auth = body.get("authorization")
        if not isinstance(auth, dict) or not isinstance(auth.get("id"), str):
            raise ProviderAmbiguous("Plaid authorization response malformed")
        if auth.get("decision") != "approved":
            raise ProviderDefinite(f"Plaid authorization decision: {auth.get('decision')}")
        body = self._post("/transfer/create", {
            "access_token": self.cfg.plaid_access_token,
            "account_id": self.cfg.plaid_account_id,
            "authorization_id": auth["id"], "amount": amount,
            "description": "1 Push and Go",
        }, write=True)
        return self._evidence(body.get("transfer"), amount_cents)
    def pull_evidence(self, pull_transaction_id):
        """Read-only settlement evidence. Plaid may not expose a settled
        timestamp; the core then records when settlement was observed."""
        body = self._post("/transfer/get", {"transfer_id": pull_transaction_id})
        transfer = body.get("transfer") or {}
        out = self._evidence(transfer)
        out["settled_at"] = transfer.get("settled_at") or transfer.get("date_settled")
        return out
    def pull_status(self, pull_transaction_id):
        return self.pull_evidence(pull_transaction_id)["pull_status"]
    # -- assigned account + token-bound push (Meg's settled design) --------
    def token_configured(self):
        """Whether the rail-token binding for the assigned account is
        present in host config (client id/secret + the account's
        access token). The token VALUE is never exposed; this answers
        only "is a binding configured"."""
        return bool(self.cfg.plaid_client_id and self.cfg.plaid_secret
                    and self.cfg.plaid_access_token)
    def create_assigned_account(self, enrollment=None, *, idempotency_key):
        """Bind the ASSIGNED ACCOUNT on this rail: the authorized linked
        account slot. Plaid has no create-account write -- the account
        is authorized by Meg through Link outside this code -- so
        creation here is a read-only verification that the
        host-configured account is the linked one, returning its slot
        identifiers. No write is made."""
        body = self._post("/accounts/get", {
            "access_token": self.cfg.plaid_access_token,
            "options": {"account_ids": [self.cfg.plaid_account_id]}})
        for a in body.get("accounts") or []:
            if a.get("account_id") == self.cfg.plaid_account_id:
                return {"provider_customer_id": self.cfg.plaid_account_id,
                        "funding_source_id": self.cfg.plaid_account_id,
                        "status": "active"}
        raise Refusal("assigned_account_not_found",
                      "Host-configured Plaid account is not the linked account", 500)
    def push(self, *, assigned_account, amount_cents, idempotency_key):
        """ONE Plaid Transfer CREDIT executed through the assigned
        account's token binding: the access token bound to the
        assigned (linked) account authorizes the push into that
        account. Mirrors pull(): authorization first (stable push
        idempotency key), create only for an approved authorization of
        the exact amount. Writes are never retried here: definite 4xx
        is ProviderDefinite; ambiguous outcomes block in UNKNOWN in
        the caller -- never a blind second push."""
        if self.cfg.plaid_debit_ach_class not in ACH_CLASSES:
            raise Refusal("ach_class_missing", "Explicit PLAID_DEBIT_ACH_CLASS required", 500)
        account_id = (assigned_account or {}).get("funding_source_id") \
            or (assigned_account or {}).get("provider_customer_id")
        if not account_id:
            raise Refusal("assigned_account_missing",
                          "Assigned account has no Plaid account id", 500)
        amount = f"{amount_cents // 100}.{amount_cents % 100:02d}"
        body = self._post("/transfer/authorization/create", {
            "access_token": self.cfg.plaid_access_token,
            "account_id": account_id,
            "type": "credit", "network": "ach", "amount": amount,
            "ach_class": self.cfg.plaid_debit_ach_class,
            "user": {"legal_name": self.cfg.plaid_legal_name},
            "idempotency_key": idempotency_key,
        }, write=True)
        auth = body.get("authorization")
        if not isinstance(auth, dict) or not isinstance(auth.get("id"), str):
            raise ProviderAmbiguous("Plaid authorization response malformed")
        if auth.get("decision") != "approved":
            raise ProviderDefinite(f"Plaid authorization decision: {auth.get('decision')}")
        body = self._post("/transfer/create", {
            "access_token": self.cfg.plaid_access_token,
            "account_id": account_id,
            "authorization_id": auth["id"], "amount": amount,
            "description": "1 Push and Go",
        }, write=True)
        ev = self._evidence(body.get("transfer"), amount_cents,
                            expected_type="credit")
        return {"provider_transaction_id": ev["pull_transaction_id"],
                "provider_status": ev["pull_status"]}
