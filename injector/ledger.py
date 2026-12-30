"""Plaid Ledger client: the orchestrated settlement stage of 1 Push and Go.

Verified against Plaid's official API reference (Dec 2026):
  - "API - Plaid Ledger", plaid.com/docs/api/products/transfer/ledger/
  - "API - Reading Transfers", plaid.com/docs/api/products/transfer/
    reading-transfers/ (sweep object + /transfer/sweep/get)

Documented endpoints used here, and only these:
  - POST /transfer/ledger/get     -> {ledger_id, balance:{available,
    pending}}; request takes an optional ledger_id (blank = the default
    ledger). Read-only.
  - POST /transfer/ledger/withdraw -> the one Ledger WRITE: required
    amount, network ("ach" or "same-day-ach") and idempotency_key
    (max 50 chars); optional funding_account_id, ledger_id and
    description (max 10 chars). Returns a sweep object. The withdrawal
    lands in the funding account associated with the Ledger.
  - POST /transfer/sweep/get      -> sweep status read: pending, posted,
    settled (terminal success for a withdrawal), funds_available
    (deposits only), returned, failed.

What has NO API, honestly: the sweep destination itself. Funding
accounts are created and linked in the Plaid Dashboard (Accounts page,
"Account ID" column) and associated with the Ledger there; this code
can only select an existing funding_account_id (host-only env) or omit
it so Plaid uses the Ledger's associated funding account. Requesting
Plaid Ledger access itself is also a Dashboard / account-manager step.

Failure semantics match injector/plaid.py exactly: a definite 4xx on
the write is ProviderDefinite (REJECTED); timeout / network / 409 /
429 / 5xx / malformed success on the write is ProviderAmbiguous and
the caller blocks in UNKNOWN -- a withdrawal is never blindly resent
(its idempotency key is derived from the master key, so even a manual
recovery replays the same Plaid operation). Reads fail as Refusal
before any write. Secrets/IDs are host-only env; none in code.
"""
import json, socket, urllib.error, urllib.request
from decimal import Decimal, InvalidOperation
from .errors import ProviderAmbiguous, ProviderDefinite, Refusal

SWEEP_STATUSES = {"pending", "posted", "settled", "funds_available",
                  "returned", "failed"}
SWEEP_DONE = {"settled"}  # terminal success for a Ledger withdrawal sweep
SWEEP_FAILED = {"returned", "failed"}
WITHDRAW_NETWORKS = {"ach", "same-day-ach"}
REJECTED_HTTP = {400, 401, 403, 404, 422}

def _cents(value):
    try: amount = Decimal(str(value))
    except (InvalidOperation, ValueError): return None
    cents = amount * 100
    return int(cents) if cents == cents.to_integral_value() else None

class PlaidLedgerClient:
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
            if write: raise ProviderAmbiguous(f"network/timeout during ledger write: {type(e).__name__}")
            raise Refusal("provider_read_failed", "Plaid Ledger read failed before any write", 502)
        if write and status in REJECTED_HTTP:
            raise ProviderDefinite(f"Plaid Ledger rejected with {status}", status)
        if status < 200 or status >= 300:
            if write: raise ProviderAmbiguous(f"Plaid Ledger {status} during ledger write")
            raise Refusal("provider_read_failed", f"Plaid Ledger read returned {status} before any write", 502)
        try: return json.loads(text)
        except Exception:
            if write: raise ProviderAmbiguous("Malformed Plaid Ledger success response")
            raise Refusal("provider_read_failed", "Malformed Plaid Ledger read before any write", 502)
    def balance(self):
        """Ledger balance read: available/pending USD cents, or Refusal.
        Available is the only figure a withdrawal can draw on; pending
        (settled but still on hold) never counts."""
        body = {}
        if self.cfg.plaid_ledger_id: body["ledger_id"] = self.cfg.plaid_ledger_id
        data = self._post("/transfer/ledger/get", body)
        bal = data.get("balance") if isinstance(data, dict) else None
        available = _cents(bal.get("available")) if isinstance(bal, dict) else None
        pending = _cents(bal.get("pending")) if isinstance(bal, dict) else None
        ledger_id = data.get("ledger_id") if isinstance(data, dict) else None
        if available is None or pending is None or not isinstance(ledger_id, str):
            raise Refusal("provider_read_failed", "Malformed Plaid Ledger balance read", 502)
        if self.cfg.plaid_ledger_id and ledger_id != self.cfg.plaid_ledger_id:
            raise Refusal("ledger_mismatch", "Plaid returned a different Ledger than configured", 502)
        return {"ledger_id": ledger_id, "available_cents": available,
                "pending_cents": pending}
    def _sweep(self, sweep, expected_cents=None):
        if (not isinstance(sweep, dict) or not isinstance(sweep.get("id"), str)
                or sweep.get("iso_currency_code") not in (None, "USD")):
            raise ProviderAmbiguous("Plaid sweep evidence malformed")
        status = sweep.get("status")
        if status is not None and status not in SWEEP_STATUSES:
            raise ProviderAmbiguous("Plaid sweep status unrecognized")
        amount = _cents(sweep.get("amount")) if sweep.get("amount") is not None else None
        if expected_cents is not None and (amount is None or abs(amount) != expected_cents):
            raise ProviderAmbiguous("Plaid sweep amount does not match the command")
        return {"sweep_id": sweep["id"], "sweep_status": status or "pending",
                "sweep_amount_cents": amount,
                "sweep_settled_date": sweep.get("settled")}
    def withdraw(self, *, amount_cents, idempotency_key):
        """ONE Ledger withdrawal to the Ledger's funding account (the
        sweep destination configured in the Plaid Dashboard; Mercury is
        the intended funding account, verified at go-live). The
        idempotency_key is the stable sweep key derived from the master
        key (<=50 chars); it identifies this withdrawal and prevents
        duplicates -- it does not create money."""
        if self.cfg.plaid_ledger_withdraw_network not in WITHDRAW_NETWORKS:
            raise Refusal("ledger_network_invalid",
                          "PLAID_LEDGER_WITHDRAW_NETWORK must be 'ach' or 'same-day-ach'", 500)
        body = {"amount": f"{amount_cents // 100}.{amount_cents % 100:02d}",
                "network": self.cfg.plaid_ledger_withdraw_network,
                "idempotency_key": idempotency_key,
                "description": "1PushAndGo"}
        if self.cfg.plaid_ledger_id: body["ledger_id"] = self.cfg.plaid_ledger_id
        if self.cfg.plaid_sweep_funding_account_id:
            body["funding_account_id"] = self.cfg.plaid_sweep_funding_account_id
        data = self._post("/transfer/ledger/withdraw", body, write=True)
        return self._sweep(data.get("sweep") if isinstance(data, dict) else None,
                           amount_cents)
    def sweep_status(self, sweep_id):
        """Read-only sweep evidence for a withdrawal already initiated."""
        data = self._post("/transfer/sweep/get", {"sweep_id": sweep_id})
        sweep = data.get("sweep") if isinstance(data, dict) else None
        if not isinstance(sweep, dict) or sweep.get("id") != sweep_id:
            raise Refusal("provider_read_failed", "Malformed Plaid sweep read", 502)
        try: out = self._sweep(sweep)
        except ProviderAmbiguous as e:
            raise Refusal("provider_read_failed", str(e), 502)
        return out
