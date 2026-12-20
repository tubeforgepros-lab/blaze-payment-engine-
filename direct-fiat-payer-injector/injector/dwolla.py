"""Dwolla pull client: the Plaid Auth + Dwolla alternative pull rail.

Production-shaped, default-off (the core gates decide; this client is
never called while its gates are false). Verified against Dwolla's
official developer documentation (Dec 2026, developers.dwolla.com):
"Secure Exchange / Plaid" (processor-token funding sources),
"Create a transfer", "Retrieve a transfer", "Balance Funding Source".

Flow of funds on this rail, in Dwolla's own model:

  1. Meg's own bank account exists in Dwolla as a funding source on her
     Business Verified Customer, created from a Plaid Auth processor
     token (Dwolla fetches the account/routing numbers via Plaid; this
     code never handles raw account numbers). The funding source is an
     enrollment artifact: host-configured by ID
     (DWOLLA_FUNDING_SOURCE_ID), or created in-line from a
     host-configured Plaid processor token
     (DWOLLA_PLAID_PROCESSOR_TOKEN) the first time a pull needs it.
  2. pull(): ONE Dwolla transfer, source = Meg's bank funding source,
     destination = her Dwolla balance funding source. Dwolla
     ORIGINATES the ACH debit itself -- the system initiates the pull,
     Meg never deposits or prefunds anything. The Dwolla balance is
     only a pass-through settlement stage funded by the pull itself.
     Transfer status: pending -> processed (Dwolla waits out the
     common return window, ~3-4 business days on standard ACH) or
     failed/cancelled with an ACH return code.
  3. credit_to_mercury(): ONE Dwolla transfer, source = the Dwolla
     balance funding source, destination = the external funding source
     holding Meg's Mercury account details (ACH credit, ~1-2 business
     days). Its transfer id becomes the seed's sweep reference.
  4. Only when the credit reads "processed" AND the worker rechecks
     Mercury's real available balance does the justified seed happen
     (worker, unchanged). Dwolla evidence alone never seeds.

What has NO API, honestly: Dwolla cannot read the balance of Meg's
external bank account, so this rail has NO pre-pull balance check --
an underfunded debit simply returns as a failed transfer and the
operation ends PULL_RETURNED, never seeded or pushed. Creating the
Dwolla Customer, verifying it, linking the Mercury account as an
external funding source, and minting the Plaid processor token via
Link are enrollment steps done outside this code (see README).

Failure semantics match injector/plaid.py and injector/ledger.py
exactly: a definite 4xx on a write is ProviderDefinite (REJECTED);
timeout / network / 409 / 429 / 5xx / malformed success on a write is
ProviderAmbiguous and the caller blocks in UNKNOWN -- a transfer is
never blindly resent (its Idempotency-Key header is the stable leg
key derived from the master key, so even a manual recovery replays
the same Dwolla operation). Reads fail as Refusal before any write.
Dwolla creates answer 201 with an empty body and the new resource URL
in the Location header; a 201 without one is malformed success.
Every failed call -- token fetch, read, or write -- carries Dwolla's
parsed error code/message in the raised error (see _error_detail), so
a rejection is diagnosable from the recorded message alone.
Secrets/IDs are host-only env; none appear in code, logs or responses.

SANDBOX MODE (DWOLLA_SANDBOX_MODE, default OFF, sandbox env only):
for a test-only end-to-end run, a second sandbox Customer and its bank
funding source stand in for the external Mercury account (wired into
DWOLLA_MERCURY_FUNDING_SOURCE_ID by the enrollment tool,
tools/dwolla_sandbox_enroll.py). The destination check and the seed's
balance evidence then resolve against these Dwolla sandbox objects,
and sandbox_push() performs the push leg as a Dwolla transfer between
them -- production Mercury is never called. With the flag off, or in
the production environment, none of this exists and the Mercury
binding requirements apply exactly as before.
"""
import base64, json, socket, time, urllib.error, urllib.parse, urllib.request
from decimal import Decimal, InvalidOperation
from .errors import ProviderAmbiguous, ProviderDefinite, Refusal

TRANSFER_STATUSES = {"pending", "processed", "failed", "cancelled"}
CREDIT_DONE = {"processed"}  # terminal success for the balance -> Mercury credit
CREDIT_FAILED = {"failed", "cancelled"}
REJECTED_HTTP = {400, 401, 403, 404, 422}

def _cents(value):
    try: amount = Decimal(str(value))
    except (InvalidOperation, ValueError): return None
    cents = amount * 100
    return int(cents) if cents == cents.to_integral_value() else None

def _resource_id(url):
    return str(url).rstrip("/").rsplit("/", 1)[-1] if url else None

def _error_detail(text):
    """Dwolla's own error code/message from a failed call's response
    body, formatted as a parenthesized suffix ("" when the body
    carries nothing parseable). API-style bodies use {"code",
    "message"} and validation failures add {"_embedded": {"errors":
    [{"code", "message", "path"}]}}; the OAuth token endpoint uses
    {"error", "error_description"}. Only these parsed fields are
    surfaced -- never the raw body, and never credentials or tokens
    (Dwolla error bodies contain neither) -- so a rejection recorded
    in a run or an enrollment result is diagnosable as-is."""
    try: data = json.loads(text)
    except Exception: return ""
    if not isinstance(data, dict): return ""
    parts = []
    code = data.get("code") or data.get("error")
    message = data.get("message") or data.get("error_description")
    if code and message: parts.append(f"{code}: {message}")
    elif code or message: parts.append(str(code or message))
    errors = (data.get("_embedded") or {}).get("errors") or []
    for err in errors:
        if not isinstance(err, dict): continue
        ecode, emsg, epath = err.get("code"), err.get("message"), err.get("path")
        if ecode and emsg: part = f"{ecode}: {emsg}"
        elif ecode or emsg: part = str(ecode or emsg)
        else: continue
        if epath: part += f" [path: {epath}]"
        parts.append(part)
    if not parts: return ""
    return " (" + "; ".join(parts)[:400] + ")"

class DwollaPullClient:
    def __init__(self, cfg, timeout=15):
        self.cfg = cfg; self.timeout = timeout
        sandbox = cfg.dwolla_env != "production"
        self.base = ("https://api-sandbox.dwolla.com" if sandbox
                     else "https://api.dwolla.com")
        self.accounts = ("https://accounts-sandbox.dwolla.com" if sandbox
                         else "https://accounts.dwolla.com")
        self._token = None
        self._token_expires_at = 0.0  # monotonic clock; refetch at expiry
    # -- transport ------------------------------------------------------
    def _request(self, method, url, body=None, form=None, headers=None):
        data = None
        hdrs = {"Accept": "application/vnd.dwolla.v1.hal+json"}
        if form is not None:
            data = urllib.parse.urlencode(form).encode()
            hdrs["Content-Type"] = "application/x-www-form-urlencoded"
        elif body is not None:
            data = json.dumps(body).encode()
            hdrs["Content-Type"] = "application/vnd.dwolla.v1.hal+json"
        if headers: hdrs.update(headers)
        req = urllib.request.Request(url, method=method, data=data, headers=hdrs)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                return r.status, r.read().decode(), dict(r.headers.items())
        except urllib.error.HTTPError as e:
            return e.code, e.read().decode(errors="replace"), dict(e.headers.items())
    def token_configured(self):
        """Whether the rail-token binding for the assigned account is
        present in host config (key/secret). The token VALUE is never
        exposed; this answers only "is a binding configured"."""
        return bool(self.cfg.dwolla_key and self.cfg.dwolla_secret)
    def _token_value(self):
        """OAuth2 client-credentials token: the rail token bound to the
        assigned account's application. Cached in memory only and
        refreshed at expiry; never logged, stored or returned. Fetched
        before any write in every public method, so a token failure is
        a pre-write Refusal, never an UNKNOWN."""
        if self._token and time.monotonic() < self._token_expires_at:
            return self._token
        basic = base64.b64encode(
            f"{self.cfg.dwolla_key}:{self.cfg.dwolla_secret}".encode()).decode()
        try:
            # The OAuth token endpoint is NOT a HAL API resource: it
            # answers only application/json and rejects the HAL Accept
            # header with 406, so this request overrides Accept (the
            # transport merges caller headers over its HAL default).
            # Content-Type is the form type, set by the transport for
            # form bodies. API resource calls keep the HAL Accept.
            status, text, _ = self._request(
                "POST", self.accounts + "/token",
                form={"grant_type": "client_credentials"},
                headers={"Authorization": f"Basic {basic}",
                         "Accept": "application/json"})
        except (TimeoutError, socket.timeout, urllib.error.URLError, OSError) as e:
            raise Refusal("provider_read_failed",
                          f"Dwolla token fetch failed before any write: {type(e).__name__}", 502)
        try: data = json.loads(text)
        except Exception: data = None
        if status != 200 or not isinstance(data, dict) or not data.get("access_token"):
            # Surface Dwolla's own error code/message (never the
            # credentials) so a rejection is diagnosable.
            raise Refusal("provider_read_failed",
                          f"Dwolla token fetch returned {status} before any write{_error_detail(text)}", 502)
        self._token = data["access_token"]
        try: expires_in = int(data.get("expires_in") or 3600)
        except (TypeError, ValueError): expires_in = 3600
        self._token_expires_at = time.monotonic() + max(0, expires_in - 30)
        return self._token
    def _call(self, method, url, body=None, write=False, idempotency_key=None):
        headers = {"Authorization": f"Bearer {self._token_value()}"}
        if idempotency_key: headers["Idempotency-Key"] = idempotency_key
        try: status, text, resp_headers = self._request(method, url, body=body,
                                                        headers=headers)
        except (TimeoutError, socket.timeout, urllib.error.URLError, OSError) as e:
            if write: raise ProviderAmbiguous(f"network/timeout during Dwolla write: {type(e).__name__}")
            raise Refusal("provider_read_failed", "Dwolla read failed before any write", 502)
        if write and status in REJECTED_HTTP:
            raise ProviderDefinite(
                f"Dwolla rejected with {status}{_error_detail(text)}", status)
        if status < 200 or status >= 300:
            if write: raise ProviderAmbiguous(
                f"Dwolla {status} during write{_error_detail(text)}")
            raise Refusal("provider_read_failed",
                          f"Dwolla read returned {status} before any write{_error_detail(text)}", 502)
        return status, text, resp_headers
    def _read_json(self, url):
        _, text, _ = self._call("GET", url)
        try: return json.loads(text)
        except Exception:
            raise Refusal("provider_read_failed", "Malformed Dwolla read before any write", 502)
    def _created_id(self, url, body, idempotency_key):
        """One Dwolla create write: 201 + Location header, or the shared
        failure semantics. Returns the new resource id."""
        _, _, headers = self._call("POST", url, body=body, write=True,
                                   idempotency_key=idempotency_key)
        location = headers.get("Location") or headers.get("location")
        rid = _resource_id(location)
        if not rid: raise ProviderAmbiguous("Dwolla create success without a Location header")
        return rid
    # -- URL helpers ------------------------------------------------------
    def _fs_url(self, value):
        return value if str(value).startswith("http") else f"{self.base}/funding-sources/{value}"
    def _customer_url(self):
        v = self.cfg.dwolla_customer_id
        return v if str(v).startswith("http") else f"{self.base}/customers/{v}"
    def _balance_fs_id_for(self, customer_url, configured_id=""):
        """A Customer's Dwolla balance funding source: the configured
        id when one applies, else resolved read-only from that
        Customer's funding sources."""
        if configured_id:
            return _resource_id(configured_id) \
                if str(configured_id).startswith("http") else configured_id
        data = self._read_json(customer_url + "/funding-sources")
        items = (data.get("_embedded") or {}).get("funding-sources") or []
        for fs in items:
            if fs.get("type") == "balance" and fs.get("status") == "verified":
                return _resource_id((fs.get("_links") or {}).get("self", {}).get("href")
                                    or fs.get("id"))
        raise Refusal("dwolla_balance_source_missing",
                      "No verified Dwolla balance funding source on the Customer", 500)
    def _balance_fs_id(self):
        """The Dwolla balance funding source: host-configured, else
        resolved read-only from the Customer's funding sources."""
        return self._balance_fs_id_for(
            self._customer_url(), self.cfg.dwolla_balance_funding_source_id)
    # -- funding source (enrollment artifact) -----------------------------
    def _create_funding_source_on(self, customer_url, processor_token, *,
                                  idempotency_key, name="1 Push and Go"):
        """Create a bank funding source on a Customer from a Plaid Auth
        processor token (Dwolla fetches the account/routing numbers
        via Plaid; raw numbers never pass through this code). One write."""
        return self._created_id(
            customer_url + "/funding-sources",
            {"plaidToken": processor_token, "name": name}, idempotency_key)
    def create_funding_source(self, processor_token, *, idempotency_key, name="1 Push and Go"):
        """Create Meg's bank funding source from a Plaid Auth processor
        token (Dwolla fetches the account/routing numbers via Plaid;
        raw numbers never pass through this code). One write."""
        return self._create_funding_source_on(
            self._customer_url(), processor_token,
            idempotency_key=idempotency_key, name=name)
    def _source_fs_id(self, pull_key):
        if self.cfg.dwolla_funding_source_id:
            v = self.cfg.dwolla_funding_source_id
            return _resource_id(v) if str(v).startswith("http") else v
        if self.cfg.dwolla_plaid_processor_token:
            return self.create_funding_source(
                self.cfg.dwolla_plaid_processor_token,
                idempotency_key=f"{pull_key}:src")
        raise Refusal("dwolla_source_missing",
                      "Configure DWOLLA_FUNDING_SOURCE_ID or DWOLLA_PLAID_PROCESSOR_TOKEN", 500)
    # -- pull leg -----------------------------------------------------------
    def available_cents(self):
        """Not available on this rail: Dwolla cannot read the balance of
        Meg's external bank account. The core skips its pre-pull balance
        check for the Dwolla provider; an underfunded debit returns as a
        failed transfer and nothing is seeded or pushed."""
        return None
    def pull(self, *, amount_cents, idempotency_key):
        """ONE Dwolla transfer: Meg's bank funding source -> her Dwolla
        balance. Dwolla originates the ACH debit. idempotency_key is
        the stable pull key derived from the master key, sent as
        Dwolla's Idempotency-Key header; it identifies this debit and
        prevents duplicates -- it does not create money."""
        source_id = self._source_fs_id(idempotency_key)
        balance_id = self._balance_fs_id()
        tid = self._created_id(self.base + "/transfers", {
            "_links": {"source": {"href": self._fs_url(source_id)},
                       "destination": {"href": self._fs_url(balance_id)}},
            "amount": {"currency": "USD",
                       "value": f"{amount_cents // 100}.{amount_cents % 100:02d}"}},
            idempotency_key)
        return {"pull_transaction_id": tid, "pull_status": "pending"}
    def _transfer(self, transfer_id):
        data = self._read_json(f"{self.base}/transfers/{transfer_id}")
        if (not isinstance(data, dict) or data.get("status") not in TRANSFER_STATUSES
                or _resource_id((data.get("_links") or {}).get("self", {}).get("href")
                                 or transfer_id) != transfer_id
                or (data.get("amount") or {}).get("currency") not in (None, "USD")):
            raise Refusal("provider_read_failed", "Malformed Dwolla transfer read", 502)
        return data
    def pull_evidence(self, pull_transaction_id):
        """Read-only settlement evidence. Dwolla exposes no settled
        timestamp on a transfer; the core records when settlement
        (status "processed") was observed."""
        data = self._transfer(pull_transaction_id)
        return {"pull_transaction_id": pull_transaction_id,
                "pull_status": data["status"], "settled_at": None}
    def pull_status(self, pull_transaction_id):
        return self.pull_evidence(pull_transaction_id)["pull_status"]
    # -- Dwolla balance + credit leg (the worker's Dwolla stage) ------------
    def balance(self):
        """Dwolla balance read: available USD cents currently held in the
        Dwolla balance funding source (settled pull money only; a debit
        still pending is not in the balance). Read-only."""
        fs = self._read_json(self._fs_url(self._balance_fs_id()))
        bal = fs.get("balance") if isinstance(fs, dict) else None
        available = _cents(bal.get("value")) if isinstance(bal, dict) else None
        if available is None or bal.get("currency") not in (None, "USD"):
            raise Refusal("provider_read_failed", "Malformed Dwolla balance read", 502)
        return {"available_cents": available}
    def credit_to_mercury(self, *, amount_cents, idempotency_key):
        """ONE Dwolla transfer: Dwolla balance -> the external funding
        source holding Meg's Mercury account details (ACH credit).
        idempotency_key is the stable credit key derived from the
        master key, sent as Dwolla's Idempotency-Key header."""
        if not self.cfg.dwolla_mercury_funding_source_id:
            raise Refusal("dwolla_mercury_source_missing",
                          "Configure DWOLLA_MERCURY_FUNDING_SOURCE_ID", 500)
        balance_id = self._balance_fs_id()
        tid = self._created_id(self.base + "/transfers", {
            "_links": {"source": {"href": self._fs_url(balance_id)},
                       "destination": {"href": self._fs_url(
                           self.cfg.dwolla_mercury_funding_source_id)}},
            "amount": {"currency": "USD",
                       "value": f"{amount_cents // 100}.{amount_cents % 100:02d}"}},
            idempotency_key)
        return {"credit_id": tid, "credit_status": "pending"}
    def credit_status(self, credit_id):
        """Read-only credit evidence for a balance -> Mercury transfer."""
        data = self._transfer(credit_id)
        return {"credit_id": credit_id, "credit_status": data["status"]}
    def credit_evidence(self, credit_id):
        """Read-only credit evidence including the amount: status plus
        the transfer's USD amount in cents (None if unparseable)."""
        data = self._transfer(credit_id)
        return {"credit_id": credit_id, "credit_status": data["status"],
                "amount_cents": _cents((data.get("amount") or {}).get("value"))}
    # -- read-only resource lookups (enrollment + sandbox mode) -----------
    def customer(self, customer_id):
        """Read-only Customer lookup: identifiers + status only."""
        v = str(customer_id)
        url = v if v.startswith("http") else f"{self.base}/customers/{v}"
        data = self._read_json(url)
        if not isinstance(data, dict) or not data.get("status"):
            raise Refusal("provider_read_failed",
                          "Malformed Dwolla customer read", 502)
        return {"id": _resource_id(
                    (data.get("_links") or {}).get("self", {}).get("href") or v),
                "status": data.get("status"), "type": data.get("type")}
    def funding_source(self, fs_id):
        """Read-only funding-source lookup: id, status, type, name."""
        data = self._read_json(self._fs_url(fs_id))
        if (not isinstance(data, dict) or not data.get("status")
                or not data.get("type")):
            raise Refusal("provider_read_failed",
                          "Malformed Dwolla funding source read", 502)
        return {"id": _resource_id(
                    (data.get("_links") or {}).get("self", {}).get("href")
                    or str(fs_id)),
                "status": data.get("status"), "type": data.get("type"),
                "name": data.get("name")}
    def funding_sources(self, customer_id):
        """Read-only list of a Customer's funding sources (id/status/
        type/name only)."""
        v = str(customer_id)
        url = v if v.startswith("http") else f"{self.base}/customers/{v}"
        data = self._read_json(url + "/funding-sources")
        items = (data.get("_embedded") or {}).get("funding-sources") or []
        out = []
        for fs in items:
            if isinstance(fs, dict):
                out.append({"id": _resource_id(
                                (fs.get("_links") or {}).get("self", {}).get("href")
                                or fs.get("id")),
                            "status": fs.get("status"), "type": fs.get("type"),
                            "name": fs.get("name")})
        return out
    def search_customers(self, search):
        """Read-only Customer list search (GET /customers?search=):
        identifiers, email, name and status only. Used by the sandbox
        enrollment tool to REUSE fixture Customers a previous run
        already created instead of duplicating them."""
        url = self.base + "/customers?search=" + urllib.parse.quote(str(search))
        data = self._read_json(url)
        items = (data.get("_embedded") or {}).get("customers") or []
        out = []
        for c in items:
            if isinstance(c, dict):
                out.append({"id": _resource_id(
                                (c.get("_links") or {}).get("self", {}).get("href")
                                or c.get("id")),
                            "email": c.get("email"),
                            "first_name": c.get("firstName"),
                            "last_name": c.get("lastName"),
                            "status": c.get("status"), "type": c.get("type")})
        return out
    def balance_funding_source_id(self, customer_id):
        """The verified balance funding source id of any Customer
        (read-only resolution; see _balance_fs_id_for)."""
        v = str(customer_id)
        url = v if v.startswith("http") else f"{self.base}/customers/{v}"
        return self._balance_fs_id_for(url, "")
    # -- account inspection (read-only; sandbox diagnosis) ----------------
    def root_links(self):
        """Read-only API root (GET /): the link RELATION NAMES present
        and the account id from the `account` link. Relation names
        only -- no hrefs beyond the account id are returned, so the
        shape of the account/application is visible without exposing
        anything else."""
        data = self._read_json(self.base + "/")
        links = data.get("_links") if isinstance(data, dict) else None
        if not isinstance(links, dict) or not links:
            raise Refusal("provider_read_failed",
                          "Malformed Dwolla root read", 502)
        account_href = (links.get("account") or {}).get("href")
        return {"links": sorted(links.keys()),
                "account_id": _resource_id(account_href)}
    def account(self, account_id):
        """Read-only Account resource: id, display name, any
        status/type fields present, and its link relation names.
        Nothing else on the resource is surfaced."""
        v = str(account_id)
        url = v if v.startswith("http") else f"{self.base}/accounts/{v}"
        data = self._read_json(url)
        if not isinstance(data, dict):
            raise Refusal("provider_read_failed",
                          "Malformed Dwolla account read", 502)
        out = {"id": _resource_id(
                   (data.get("_links") or {}).get("self", {}).get("href")
                   or data.get("id") or v),
               "name": data.get("name"),
               "links": sorted((data.get("_links") or {}).keys())}
        for field in ("status", "type"):
            if data.get(field) is not None: out[field] = data.get(field)
        return out
    def account_funding_sources(self, account_id):
        """Read-only list of the Account's own funding sources:
        id/name/type/status plus is_balance (type == "balance").
        Account/routing numbers are never read or returned."""
        v = str(account_id)
        url = v if v.startswith("http") else f"{self.base}/accounts/{v}"
        data = self._read_json(url + "/funding-sources")
        items = (data.get("_embedded") or {}).get("funding-sources") or []
        out = []
        for fs in items:
            if isinstance(fs, dict):
                out.append({"id": _resource_id(
                                (fs.get("_links") or {}).get("self", {}).get("href")
                                or fs.get("id")),
                            "name": fs.get("name"), "type": fs.get("type"),
                            "status": fs.get("status"),
                            "is_balance": fs.get("type") == "balance"})
        return out
    def recent_customers(self, limit=5):
        """Read-only most-recent Customers (GET /customers?limit=N):
        id/type/status ONLY -- no emails, names or other personal
        data (unlike search_customers, which the enrollment tool uses
        to match its own fixtures)."""
        data = self._read_json(f"{self.base}/customers?limit={int(limit)}")
        items = (data.get("_embedded") or {}).get("customers") or []
        out = []
        for c in items:
            if isinstance(c, dict):
                out.append({"id": _resource_id(
                                (c.get("_links") or {}).get("self", {}).get("href")
                                or c.get("id")),
                            "type": c.get("type"), "status": c.get("status")})
        return out
    # -- enrollment creates (used by tools/dwolla_sandbox_enroll.py) ------
    def create_customer(self, payload, *, idempotency_key):
        """ONE Customer create write. The payload is caller-supplied
        (enrollment data lives with the operator / the enrollment
        tool, never in this client). Returns the new Customer id."""
        return self._created_id(self.base + "/customers", payload,
                                idempotency_key)
    def create_bank_funding_source(self, customer_id, *, routing_number,
                                   account_number, name,
                                   bank_account_type="checking",
                                   idempotency_key):
        """ONE bank funding-source create write on a Customer from raw
        routing/account numbers. Used ONLY by the sandbox enrollment
        tool with Dwolla's published sandbox test numbers; the
        production path creates sources from Plaid processor tokens
        (create_funding_source) so raw numbers never pass through the
        service. Returns the new funding source id."""
        v = str(customer_id)
        url = v if v.startswith("http") else f"{self.base}/customers/{v}"
        return self._created_id(url + "/funding-sources", {
            "routingNumber": routing_number, "accountNumber": account_number,
            "bankAccountType": bank_account_type, "name": name},
            idempotency_key)
    # -- sandbox-mode push leg (test-only end-to-end runs) -----------------
    def sandbox_push(self, *, amount_cents, idempotency_key):
        """Sandbox mode ONLY: ONE Dwolla transfer that stands in for
        the production Mercury -> Chase push. Source = the stand-in
        external funding source (DWOLLA_MERCURY_FUNDING_SOURCE_ID,
        which holds the credited funds after the credit leg),
        destination = Meg's bank funding source
        (DWOLLA_FUNDING_SOURCE_ID) -- the me-to-me round trip,
        mirroring production, where the pull source and the Chase
        destination are both Meg's own accounts. Refuses unless
        sandbox mode is on AND the environment is sandbox, so it can
        never fire against production Dwolla or real Mercury."""
        if self.cfg.dwolla_env == "production" or not self.cfg.dwolla_sandbox_mode:
            raise Refusal("dwolla_sandbox_mode_off",
                          "Sandbox push requires DWOLLA_SANDBOX_MODE with a sandbox Dwolla environment", 500)
        if not self.cfg.dwolla_mercury_funding_source_id:
            raise Refusal("dwolla_mercury_source_missing",
                          "Configure DWOLLA_MERCURY_FUNDING_SOURCE_ID", 500)
        if not self.cfg.dwolla_funding_source_id:
            raise Refusal("dwolla_source_missing",
                          "Configure DWOLLA_FUNDING_SOURCE_ID", 500)
        tid = self._created_id(self.base + "/transfers", {
            "_links": {"source": {"href": self._fs_url(
                           self.cfg.dwolla_mercury_funding_source_id)},
                       "destination": {"href": self._fs_url(
                           self.cfg.dwolla_funding_source_id)}},
            "amount": {"currency": "USD",
                       "value": f"{amount_cents // 100}.{amount_cents % 100:02d}"}},
            idempotency_key)
        return {"provider_transaction_id": tid, "provider_status": "pending"}
    # -- assigned account + token-bound push (Meg's settled design) --------
    def create_assigned_account(self, enrollment, *, idempotency_key):
        """Create the ASSIGNED ACCOUNT on this rail: the TubeForge
        Digital Verified Customer, plus its bank funding source when a
        Plaid processor token is supplied in the enrollment. The
        enrollment payload (business/owner fields Dwolla requires for
        a Verified Customer) is operator-supplied at enrollment time;
        no business or personal data lives in this code. Writes carry
        the caller's idempotency key, so an enrollment replay returns
        the same Dwolla resources. Returns identifiers + status only."""
        enrollment = enrollment or {}
        customer = enrollment.get("customer") or enrollment
        if not isinstance(customer, dict) or not customer:
            raise Refusal("assigned_enrollment_missing",
                          "Verified Customer enrollment payload required", 500)
        customer_id = self._created_id(self.base + "/customers", customer,
                                       idempotency_key)
        customer_url = f"{self.base}/customers/{customer_id}"
        fs_id = None
        processor_token = enrollment.get("plaid_processor_token")
        if processor_token:
            fs_id = self._create_funding_source_on(
                customer_url, processor_token,
                idempotency_key=f"{idempotency_key}:fs",
                name=enrollment.get("funding_source_name") or "1 Push and Go")
        data = self._read_json(customer_url)
        status = data.get("status") if isinstance(data, dict) else None
        if not status:
            raise Refusal("provider_read_failed",
                          "Malformed Dwolla customer read after create", 502)
        return {"provider_customer_id": customer_id,
                "funding_source_id": fs_id, "status": status}
    def push(self, *, assigned_account, amount_cents, idempotency_key):
        """ONE Dwolla transfer executed through the assigned account's
        rail-token binding: source = the assigned Customer's Dwolla
        balance funding source (settled pool funds on this rail),
        destination = the host-configured push destination funding
        source (Chase ••9804). The OAuth token is the binding's
        credential -- fetched and cached by this client, never logged
        or returned. idempotency_key is the stable push key derived
        from the master key, sent as Dwolla's Idempotency-Key header."""
        if not self.cfg.dwolla_push_destination_funding_source_id:
            raise Refusal("dwolla_push_destination_missing",
                          "Configure DWOLLA_PUSH_DESTINATION_FUNDING_SOURCE_ID", 500)
        customer_id = (assigned_account or {}).get("provider_customer_id")
        if not customer_id:
            raise Refusal("assigned_account_missing",
                          "Assigned account has no Dwolla Customer id", 500)
        configured = (self.cfg.dwolla_balance_funding_source_id
                      if customer_id == self.cfg.dwolla_customer_id else "")
        balance_id = self._balance_fs_id_for(
            f"{self.base}/customers/{customer_id}", configured)
        tid = self._created_id(self.base + "/transfers", {
            "_links": {"source": {"href": self._fs_url(balance_id)},
                       "destination": {"href": self._fs_url(
                           self.cfg.dwolla_push_destination_funding_source_id)}},
            "amount": {"currency": "USD",
                       "value": f"{amount_cents // 100}.{amount_cents % 100:02d}"}},
            idempotency_key)
        return {"provider_transaction_id": tid, "provider_status": "pending"}
