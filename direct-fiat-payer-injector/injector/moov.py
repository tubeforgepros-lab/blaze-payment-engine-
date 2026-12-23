"""Moov pull client: the Moov money-movement alternative pull rail.

Production-shaped, default-off (the core gates decide; this client is
never called while its gates are false). Verified against Moov's
official documentation (Dec 2026, docs.moov.io): OAuth2 access tokens
(POST /oauth2/token, client-credentials grant), transfers
(POST /accounts/{accountID}/transfers, GET the same path with the
transfer id), payment methods (GET /accounts/{accountID}/payment-
methods), wallets (GET /accounts/{accountID}/wallets).

Flow of funds on this rail, in Moov's own model:

  1. Meg's Chase account is linked to her own Moov account (TubeForge
     Digital) as a bank account, which gives it payment methods: an
     ACH debit method (ach-debit-collect / ach-debit-fund; the bank
     account must be VERIFIED before a debit method exists) and ACH
     credit methods (ach-credit-standard / ach-credit-same-day). Her
     Moov wallet has a moov-wallet payment method. Payment method IDs
     are enrollment artifacts: host-only config
     (MOOV_SOURCE_PAYMENT_METHOD_ID, MOOV_DESTINATION_PAYMENT_METHOD_ID,
     MOOV_RTP_DESTINATION_PAYMENT_METHOD_ID); the wallet payment
     method is resolved read-only from the payment-methods list. Raw
     account numbers never pass through this code.
  2. pull(): ONE Moov transfer, source = her bank's ACH debit payment
     method, destination = her moov-wallet payment method. Moov
     ORIGINATES the ACH debit itself (capability collect-funds.ach) --
     the system initiates the pull, Meg never deposits or prefunds
     anything. Transfer lifecycle: created -> pending -> completed,
     or failed / reversed / canceled. Debited funds rest in her Moov
     wallet (availableBalance counts them only once the transfer
     completes; Moov's standard hold is two banking days).
  3. The worker's Moov stage (injector/worker.py) is read-only: it
     reads the wallet balance, and once the settled pull amount is
     actually in the wallet it records the pull transfer id as the
     seed's sweep reference. Moov evidence alone never seeds -- the
     seed still requires the wallet balance to cover the amount.
  4. push(): ONE Moov transfer out of the wallet (capability
     send-funds.ach), source = her moov-wallet payment method,
     destination = the bank payment method chosen by MOOV_PUSH_METHOD:
       - "ach" (default): the ach-credit payment method
         (MOOV_DESTINATION_PAYMENT_METHOD_ID).
       - "rtp": the instant-bank-credit payment method
         (MOOV_RTP_DESTINATION_PAYMENT_METHOD_ID). Per Moov's docs
         there is NO rail field on a transfer: the destination payment
         method type IS the rail selection. instant-bank-credit moves
         over RTP or FedNow (Moov picks the network), settles in
         seconds 24/7, is FINAL once sent, and requires the account
         capability send-funds.instant-bank plus a destination bank
         Moov has found eligible (it adds the instant-bank-credit
         payment method to eligible bank accounts automatically;
         API version v2026.04.00+ required -- this client pins
         v2026.10.00). The legacy rtp-credit payment method is
         deprecated by Moov and is not used. RTP is credit-push only:
         the PULL leg is always the ACH debit above, whatever
         MOOV_PUSH_METHOD says.

SANDBOX MODE (MOOV_SANDBOX_MODE, default ON for this rail): Moov has
ONE API host (api.moov.io) for test and production -- which world the
keys act on is decided by which ACCOUNT they belong to (Meg's test
account vs her production account), not by a URL or env switch. In
sandbox mode the core's Mercury binding, destination check and
balance evidence resolve against the Moov test account's stand-ins
(the account read and the wallet balance), and sandbox_push() below
performs the push leg as ONE Moov transfer inside the test account.
With the flag off, the production binding applies: the destination is
rechecked against the bound Mercury recipient (reads only -- Moov
money never moves through Mercury) and the push runs ONLY through
the assigned-account executor (injector/assigned.py); there is no
Mercury fallback push on this rail.

What Meg still needs for a live SANDBOX proof (all in the Moov
test-account dashboard, Developers -> API keys / account pages):
  - a test-mode API key pair (public key -> MOOV_API_KEY_ID, secret
    key -> MOOV_API_SECRET) and the TEST account id (MOOV_ACCOUNT_ID);
  - the test account's payment method IDs: the ach-debit payment
    method of a verified test bank account
    (MOOV_SOURCE_PAYMENT_METHOD_ID), an ach-credit payment method
    (MOOV_DESTINATION_PAYMENT_METHOD_ID), and -- only for an RTP
    proof -- an instant-bank-credit payment method
    (MOOV_RTP_DESTINATION_PAYMENT_METHOD_ID).
PRODUCTION additionally needs Moov's signed contract first (sales-led;
the production account exists but is not under contract), production
API keys for the production account, the collect-funds.ach /
send-funds.ach / wallet.balance capabilities enabled by Moov
underwriting, her Chase bank account verified on the production
account (so its debit/credit payment methods exist), and -- for RTP
-- the send-funds.instant-bank capability enabled by Moov plus a
Chase account Moov finds RTP/FedNow-eligible.

Auth note (from Moov's docs): this client uses the OAuth2
client-credentials token flow exactly as specified for this build --
POST /oauth2/token with Basic auth (public key : secret key), the
token cached in memory only and refreshed at expiry, scopes limited
to this account's transfers/payment-methods/wallets. Moov's docs
note that tokens minted as web clients expect a registered Origin
header on token use, and recommend plain Basic auth for purely
server-side calls; if a future sandbox proof shows token calls
rejected for that reason, the transport can switch to per-request
Basic auth (also documented by Moov for server-side code) without
changing any caller. Secrets/IDs are host-only env; none appear in
code, logs or responses.

Failure semantics match injector/dwolla.py and injector/straddle.py
exactly: a definite 4xx on a write is ProviderDefinite (REJECTED);
timeout / network / 409 / 429 / 5xx / malformed success on a write is
ProviderAmbiguous and the caller blocks in UNKNOWN -- a transfer is
never blindly resent (the X-Idempotency-Key header carries the stable
leg key derived from the master key, in a deterministic UUIDv5 form:
Moov documents the header as the dedupe mechanism but requires its
value to be a valid UUID, so the leg key is mapped at this boundary
-- see idempotency_uuid -- and the same leg key always maps to the
same UUID). Reads fail
as Refusal before any write. Moov answers with the bare resource
object (no envelope); a success without the expected fields is
malformed -- with ONE documented exception: a create may return the
asynchronous response object (transferID + createdOn only, no
status/amount; the default without X-Wait-For: rail-response), which
_transfer accepts on writes as a created, still-pending transfer.
Moov transfer statuses are normalized into the core
vocabulary at this boundary: completed -> "processed", canceled ->
"cancelled", created/pending/queued -> "pending". Amounts are
integer cents (Moov's amount.value when present; responses in
v2026.10 document amount as currency + valueDecimal only, so
valueDecimal is parsed as the fallback and is what real responses
carry).
"""
import base64, json, socket, time, urllib.error, urllib.parse, urllib.request, uuid
from decimal import Decimal, InvalidOperation
from .errors import ProviderAmbiguous, ProviderDefinite, Refusal

API_VERSION = "v2026.10.00"  # docs current; >= v2026.04.00 required
                              # for instant-bank-credit transfers
TRANSFER_STATUSES = {"created", "pending", "queued", "awaiting-capture",
                     "completed", "failed", "reversed", "canceled"}
STATUS_MAP = {"created": "pending", "pending": "pending",
              "queued": "pending", "awaiting-capture": "pending",
              "completed": "processed", "failed": "failed",
              "reversed": "reversed", "canceled": "cancelled"}
REJECTED_HTTP = {400, 401, 403, 404, 422}

def _cents(value):
    try: amount = Decimal(str(value))
    except (InvalidOperation, ValueError): return None
    cents = amount * 100
    return int(cents) if cents == cents.to_integral_value() else None

def _amount_cents(amount):
    """Moov amount object -> integer cents: the integer `value` when
    present, else the `valueDecimal` string parsed exactly."""
    if not isinstance(amount, dict): return None
    v = amount.get("value")
    if isinstance(v, int) and not isinstance(v, bool): return v
    return _cents(amount.get("valueDecimal"))

def _decimal_str(cents):
    return f"{cents // 100}.{cents % 100:02d}"

# Moov requires the X-Idempotency-Key header to be a valid UUID
# (live-confirmed 2026-12-23: a transfer write carrying the system's
# derived leg key was rejected 400 "X-Idempotency-Key HTTP header
# must be a valid UUID"). The system's leg keys are not UUIDs, so at
# this boundary only, each leg key is mapped to a UUIDv5 under this
# fixed namespace. The mapping is deterministic -- the same leg key
# always yields the same UUID -- so Moov's dedupe semantics are
# exactly preserved; the core key derivation is untouched.
_IDEMPOTENCY_KEY_NAMESPACE = uuid.UUID("7c9e2a41-5b3d-4f08-9a6e-2d4c8b1f05e7")

def idempotency_uuid(leg_key):
    """Deterministic UUID form of a system leg key, for Moov's
    X-Idempotency-Key header."""
    return str(uuid.uuid5(_IDEMPOTENCY_KEY_NAMESPACE, str(leg_key)))

def _error_detail(text):
    """Moov's own error text from a failed call's response body,
    formatted as a parenthesized suffix ("" when nothing parseable).
    Only the parsed error/message/title fields are surfaced -- never
    the raw body and never credentials (Moov error bodies contain
    neither)."""
    try: data = json.loads(text)
    except Exception: return ""
    if not isinstance(data, dict): return ""
    msg = data.get("error") or data.get("message") or data.get("title")
    return f" ({str(msg)[:300]})" if msg else ""

class MoovClient:
    def __init__(self, cfg, timeout=15):
        self.cfg = cfg; self.timeout = timeout
        # Moov has ONE API host for test and production; the account
        # the keys belong to decides which world they act on.
        self.base = "https://api.moov.io"
        self._token = None
        self._token_expires_at = 0.0  # monotonic clock; refetch at expiry
        self._wallet_payment_method_id = None
        self._wallet_id = None
    # -- transport ------------------------------------------------------
    def _request(self, method, url, body=None, form=None, headers=None):
        data = None
        # Moov sits behind Cloudflare, which rejects the default
        # Python urllib user agent with a 403 (error 1010). A standard
        # browser UA passes -- the same fix injector/straddle.py has
        # carried since Dec 19 (live-confirmed against Moov on
        # 2026-12-23: token fetch 403 "Error 1010: Access denied"
        # without it).
        hdrs = {"Accept": "application/json",
                "X-Moov-Version": API_VERSION,
                "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/126.0 Safari/537.36"}
        if form is not None:
            data = urllib.parse.urlencode(form).encode()
            hdrs["Content-Type"] = "application/x-www-form-urlencoded"
        elif body is not None:
            data = json.dumps(body).encode()
            hdrs["Content-Type"] = "application/json"
        if headers: hdrs.update(headers)
        req = urllib.request.Request(url, method=method, data=data, headers=hdrs)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                return r.status, r.read().decode()
        except urllib.error.HTTPError as e:
            return e.code, e.read().decode(errors="replace")
    def token_configured(self):
        """Whether the rail-token binding for the assigned account is
        present in host config (API key id/secret). The secret VALUE
        is never exposed; this answers only "is a binding configured"."""
        return bool(self.cfg.moov_api_key_id and self.cfg.moov_api_secret)
    def _scopes(self):
        a = self.cfg.moov_account_id
        return (f"/accounts/{a}/transfers.write /accounts/{a}/transfers.read "
                f"/accounts/{a}/payment-methods.read /accounts/{a}/wallets.read "
                f"/accounts/{a}/profile.read")
    def _token_value(self):
        """OAuth2 client-credentials access token for Meg's own Moov
        account: fetched with Basic auth (public key : secret key),
        cached in memory only and refreshed at expiry; never logged,
        stored or returned. Fetched before any write in every public
        method, so a token failure is a pre-write Refusal, never an
        UNKNOWN."""
        if self._token and time.monotonic() < self._token_expires_at:
            return self._token
        if not self.cfg.moov_account_id:
            raise Refusal("moov_account_missing",
                          "Configure MOOV_ACCOUNT_ID in host settings", 500)
        basic = base64.b64encode(
            f"{self.cfg.moov_api_key_id}:{self.cfg.moov_api_secret}".encode()).decode()
        try:
            status, text = self._request(
                "POST", self.base + "/oauth2/token",
                form={"grant_type": "client_credentials",
                      "scope": self._scopes()},
                headers={"Authorization": f"Basic {basic}"})
        except (TimeoutError, socket.timeout, urllib.error.URLError, OSError) as e:
            raise Refusal("provider_read_failed",
                          f"Moov token fetch failed before any write: {type(e).__name__}", 502)
        try: data = json.loads(text)
        except Exception: data = None
        if status != 200 or not isinstance(data, dict) or not data.get("access_token"):
            raise Refusal("provider_read_failed",
                          f"Moov token fetch returned {status} before any write{_error_detail(text)}", 502)
        self._token = data["access_token"]
        try: expires_in = int(data.get("expires_in") or 3600)
        except (TypeError, ValueError): expires_in = 3600
        self._token_expires_at = time.monotonic() + max(0, expires_in - 30)
        return self._token
    def _call(self, method, path, body=None, write=False, idempotency_key=None):
        headers = {"Authorization": f"Bearer {self._token_value()}"}
        # A domain-restricted key pair is a web client in Moov's
        # model: token use must carry the registered domain as the
        # Origin header or Moov answers 401 (live-confirmed
        # 2026-12-23: token fetch OK, payment-methods read 401
        # without it). Sent only when MOOV_ORIGIN is configured.
        if self.cfg.moov_origin: headers["Origin"] = self.cfg.moov_origin
        if idempotency_key:
            # Moov accepts only a valid UUID here; send the leg key's
            # deterministic UUIDv5 form (see idempotency_uuid).
            headers["X-Idempotency-Key"] = idempotency_uuid(idempotency_key)
        try: status, text = self._request(method, self.base + path,
                                          body=body, headers=headers)
        except (TimeoutError, socket.timeout, urllib.error.URLError, OSError) as e:
            if write: raise ProviderAmbiguous(f"network/timeout during Moov write: {type(e).__name__}")
            raise Refusal("provider_read_failed", "Moov read failed before any write", 502)
        if write and status in REJECTED_HTTP:
            raise ProviderDefinite(
                f"Moov rejected with {status}{_error_detail(text)}", status)
        if status < 200 or status >= 300:
            if write: raise ProviderAmbiguous(
                f"Moov {status} during write{_error_detail(text)}")
            raise Refusal("provider_read_failed",
                          f"Moov read returned {status} before any write{_error_detail(text)}", 502)
        return text
    def _read_json(self, path):
        # A Refusal from _call/_token_value already carries Moov's
        # HTTP status and parsed error detail; pass it through so the
        # failure stays diagnosable. Only an unparseable 2xx body is
        # reported as malformed.
        try: return json.loads(self._call("GET", path))
        except Refusal: raise
        except Exception:
            raise Refusal("provider_read_failed", "Malformed Moov read before any write", 502)
    def _write_json(self, path, body, idempotency_key):
        text = self._call("POST", path, body=body, write=True,
                          idempotency_key=idempotency_key)
        try: return json.loads(text)
        except Exception:
            raise ProviderAmbiguous("Malformed Moov success response")
    # -- validation -------------------------------------------------------
    def _transfer(self, data, expected_cents=None, write=False):
        """Validate a transfer object and normalize its status into
        the core vocabulary. Malformed evidence on a write is
        ProviderAmbiguous (the write may exist); on a read it is a
        Refusal before any write.

        A create (write) may answer with Moov's asynchronous
        response object instead of the full transfer: without an
        X-Wait-For: rail-response header that object is the
        documented default (docs.moov.io, create a transfer,
        response 201), and it carries ONLY transferID + createdOn
        -- no status, no amount. That is a created transfer, not
        malformed evidence: capture its id and report it as
        "pending" (in progress, NEVER settled -- settlement still
        comes only from later transfer reads plus the wallet
        balance). Live-confirmed 2026-12-23: proof -03's $1 ACH
        debit (transfer 64e8c471) was created provider-side,
        dashboard PENDING, while this parser rejected its async
        create response as malformed. A read never takes this
        branch: the retrieve response is documented to always
        carry status and amount."""
        def bad(msg):
            if write: raise ProviderAmbiguous(msg)
            raise Refusal("provider_read_failed", msg, 502)
        if not isinstance(data, dict) \
                or not isinstance(data.get("transferID"), str) \
                or not data["transferID"]:
            bad("Malformed Moov transfer evidence")
        if write and "status" not in data and "amount" not in data:
            # The asynchronous create object: id only. The amount is
            # the commanded one (Moov created what was sent; later
            # reads verify it), the status is in progress.
            if expected_cents is None:
                bad("Malformed Moov transfer evidence")
            return {"transfer_id": data["transferID"],
                    "status": "pending", "raw_status": None,
                    "amount_cents": expected_cents,
                    "completed_on": None}
        if data.get("status") not in TRANSFER_STATUSES \
                or (data.get("amount") or {}).get("currency") not in (None, "USD"):
            bad("Malformed Moov transfer evidence")
        cents = _amount_cents(data.get("amount"))
        if cents is None: bad("Malformed Moov transfer amount")
        if expected_cents is not None and cents != expected_cents:
            bad("Moov transfer amount does not match the command")
        return {"transfer_id": data["transferID"],
                "status": STATUS_MAP[data["status"]],
                "raw_status": data["status"],
                "amount_cents": cents,
                "completed_on": data.get("completedOn")}
    def _account_path(self, suffix=""):
        return f"/accounts/{self.cfg.moov_account_id}{suffix}"
    # -- read-only account / payment-method / wallet lookups --------------
    def get_account(self, account_id=None):
        """Read-only account lookup (the sandbox-mode destination
        check): the account must read back with the configured id."""
        aid = account_id or self.cfg.moov_account_id
        if not aid:
            raise Refusal("moov_account_missing",
                          "Configure MOOV_ACCOUNT_ID in host settings", 500)
        data = self._read_json(f"/accounts/{aid}")
        if not isinstance(data, dict) or data.get("accountID") != aid:
            raise Refusal("provider_read_failed", "Malformed Moov account read", 502)
        return data
    def payment_methods(self):
        """Read-only list of Meg's account's payment methods:
        paymentMethodID + paymentMethodType only (plus the wallet id
        on the moov-wallet method). Bank details are never surfaced."""
        data = self._read_json(self._account_path("/payment-methods"))
        if not isinstance(data, list):
            raise Refusal("provider_read_failed", "Malformed Moov payment method list", 502)
        out = []
        for pm in data:
            if not isinstance(pm, dict): continue
            item = {"payment_method_id": pm.get("paymentMethodID"),
                    "payment_method_type": pm.get("paymentMethodType")}
            wallet = pm.get("wallet")
            if isinstance(wallet, dict):
                item["wallet_id"] = wallet.get("walletID")
            out.append(item)
        return out
    def _wallet_payment_method(self):
        """Resolve (and cache) Meg's moov-wallet payment method --
        the wallet leg of every transfer on this rail. Read-only."""
        if self._wallet_payment_method_id:
            return self._wallet_payment_method_id, self._wallet_id
        for pm in self.payment_methods():
            if pm.get("payment_method_type") == "moov-wallet" \
                    and pm.get("payment_method_id"):
                self._wallet_payment_method_id = pm["payment_method_id"]
                self._wallet_id = pm.get("wallet_id")
                return self._wallet_payment_method_id, self._wallet_id
        raise Refusal("moov_wallet_missing",
                      "No moov-wallet payment method on the Moov account", 500)
    def balance(self):
        """Moov wallet balance read: available USD cents in Meg's
        default wallet (settled funds only; a debit still pending is
        not in the available balance). Read-only."""
        data = self._read_json(self._account_path("/wallets"))
        if not isinstance(data, list) or not data:
            raise Refusal("provider_read_failed", "Malformed Moov wallet list", 502)
        wallet = next((w for w in data if isinstance(w, dict)
                       and w.get("walletType") == "default"), None) \
            or next((w for w in data if isinstance(w, dict)
                     and w.get("status") == "active"), None) \
            or data[0]
        bal = wallet.get("availableBalance") if isinstance(wallet, dict) else None
        cents = _amount_cents(bal)
        if cents is None or (bal or {}).get("currency") not in (None, "USD"):
            raise Refusal("provider_read_failed", "Malformed Moov wallet balance read", 502)
        return {"available_cents": cents}
    # -- transfers ----------------------------------------------------------
    def create_transfer(self, *, source_payment_method_id,
                        destination_payment_method_id, amount_cents,
                        idempotency_key, options=None):
        """ONE Moov transfer between two payment methods on Meg's
        account. idempotency_key is the stable leg key derived from
        the master key, sent as Moov's X-Idempotency-Key header in
        its deterministic UUIDv5 form (Moov's documented dedupe
        mechanism; Moov requires the value to be a valid UUID). The
        create may return the full transfer object or Moov's
        asynchronous response object (transferID + createdOn only);
        _transfer handles both (see its docstring)."""
        body = {"source": {"paymentMethodID": source_payment_method_id},
                "destination": {"paymentMethodID": destination_payment_method_id},
                "amount": {"currency": "USD", "value": amount_cents,
                           "valueDecimal": _decimal_str(amount_cents)},
                "description": "1 Push and Go"}
        if options: body["options"] = options
        data = self._write_json(self._account_path("/transfers"), body,
                                idempotency_key)
        return self._transfer(data, amount_cents, write=True)
    def get_transfer(self, transfer_id):
        data = self._read_json(self._account_path(f"/transfers/{transfer_id}"))
        return self._transfer(data)
    def transfer_evidence(self, transfer_id):
        """Read-only full evidence for one transfer: the parsed core
        fields plus the source/destination payment method
        identifiers (identifiers only -- the raw object's bank
        details are never surfaced). Exists for the operator
        transfer-read route: a manual recovery may attach a transfer
        to an UNKNOWN record only after this evidence matches the
        record (amount, debit source, wallet destination, status)."""
        data = self._read_json(self._account_path(f"/transfers/{transfer_id}"))
        t = self._transfer(data)
        return {"transfer_id": t["transfer_id"],
                "status": t["status"], "raw_status": t["raw_status"],
                "amount_cents": t["amount_cents"],
                "completed_on": t["completed_on"],
                "source_payment_method_id":
                    (data.get("source") or {}).get("paymentMethodID"),
                "destination_payment_method_id":
                    (data.get("destination") or {}).get("paymentMethodID")}
    # -- pull leg -----------------------------------------------------------
    def available_cents(self):
        """Not available on this rail: Moov cannot read the balance of
        Meg's external bank account before a debit. The core skips its
        pre-pull balance check for the Moov provider; an underfunded
        debit fails as a transfer and nothing is seeded or pushed."""
        return None
    def pull(self, *, amount_cents, idempotency_key):
        """ONE Moov transfer: her bank's ACH debit payment method ->
        her moov-wallet payment method (collect-funds.ach). Moov
        originates the ACH debit of her Chase account. idempotency_key
        is the stable pull key derived from the master key, sent as
        Moov's X-Idempotency-Key header; it identifies this debit and
        prevents duplicates -- it does not create money."""
        if not self.cfg.moov_source_payment_method_id:
            raise Refusal("moov_source_missing",
                          "Configure MOOV_SOURCE_PAYMENT_METHOD_ID (her bank's ach-debit payment method) in host settings", 500)
        wallet_pm, _ = self._wallet_payment_method()
        options = None
        if self.cfg.moov_sec_code:
            options = {"achDebit": {"secCode": self.cfg.moov_sec_code}}
        t = self.create_transfer(
            source_payment_method_id=self.cfg.moov_source_payment_method_id,
            destination_payment_method_id=wallet_pm,
            amount_cents=amount_cents, idempotency_key=idempotency_key,
            options=options)
        return {"pull_transaction_id": t["transfer_id"],
                "pull_status": t["status"]}
    def pull_evidence(self, pull_transaction_id):
        """Read-only settlement evidence. Moov exposes completedOn on
        a completed transfer; the core records it as the settled
        timestamp (falling back to observation time when absent)."""
        t = self.get_transfer(pull_transaction_id)
        return {"pull_transaction_id": pull_transaction_id,
                "pull_status": t["status"],
                "settled_at": t["completed_on"]
                if t["status"] == "processed" else None}
    def pull_status(self, pull_transaction_id):
        return self.pull_evidence(pull_transaction_id)["pull_status"]
    # -- push leg -------------------------------------------------------------
    def _push_destination_payment_method_id(self):
        """The push destination bank payment method, chosen by
        MOOV_PUSH_METHOD: "ach" -> the ach-credit payment method;
        "rtp" -> the instant-bank-credit payment method (the payment
        method type IS the rail selection; Moov picks RTP vs FedNow).
        The pull leg is unaffected: it is always the ACH debit."""
        method = (self.cfg.moov_push_method or "ach").strip().lower()
        if method == "rtp":
            if not self.cfg.moov_rtp_destination_payment_method_id:
                raise Refusal("moov_rtp_destination_missing",
                              "Configure MOOV_RTP_DESTINATION_PAYMENT_METHOD_ID (the instant-bank-credit payment method) in host settings", 500)
            return self.cfg.moov_rtp_destination_payment_method_id
        if method != "ach":
            raise Refusal("invalid_push_method",
                          "MOOV_PUSH_METHOD must be 'ach' or 'rtp'", 500)
        if not self.cfg.moov_destination_payment_method_id:
            raise Refusal("moov_destination_missing",
                          "Configure MOOV_DESTINATION_PAYMENT_METHOD_ID (the ach-credit payment method) in host settings", 500)
        return self.cfg.moov_destination_payment_method_id
    def _push_transfer(self, *, amount_cents, idempotency_key):
        wallet_pm, _ = self._wallet_payment_method()
        t = self.create_transfer(
            source_payment_method_id=wallet_pm,
            destination_payment_method_id=self._push_destination_payment_method_id(),
            amount_cents=amount_cents, idempotency_key=idempotency_key)
        return {"provider_transaction_id": t["transfer_id"],
                "provider_status": t["status"]}
    def sandbox_push(self, *, amount_cents, idempotency_key):
        """Sandbox mode ONLY: ONE Moov transfer out of the test
        account's wallet to the configured destination bank payment
        method (ACH credit or instant-bank-credit per
        MOOV_PUSH_METHOD), standing in for the production push.
        Refuses unless MOOV_SANDBOX_MODE is on, so it can never fire
        in a production-flagged deployment; the production push runs
        only through push() via the assigned-account executor."""
        if not self.cfg.moov_sandbox_mode:
            raise Refusal("moov_sandbox_mode_off",
                          "Sandbox push requires MOOV_SANDBOX_MODE on", 500)
        return self._push_transfer(amount_cents=amount_cents,
                                   idempotency_key=idempotency_key)
    def push(self, *, assigned_account, amount_cents, idempotency_key):
        """ONE Moov transfer executed through the assigned account's
        rail-token binding: source = Meg's moov-wallet payment method
        (settled pull funds resting in her Moov balance), destination
        = the bank payment method chosen by MOOV_PUSH_METHOD. The API
        key pair is the binding's credential -- the OAuth token is
        fetched and cached by this client, never logged or returned.
        idempotency_key is the stable push key derived from the master
        key, sent as Moov's X-Idempotency-Key header."""
        if not (assigned_account or {}).get("provider_customer_id"):
            raise Refusal("assigned_account_missing",
                          "Assigned account has no Moov account id", 500)
        return self._push_transfer(amount_cents=amount_cents,
                                   idempotency_key=idempotency_key)
