import os
from dataclasses import dataclass
def _bool(v): return str(v).strip().lower() in {"1","true","yes","on"}
def _clean_secret(v):
    # Dashboard copy-paste of a long key (JWT-length) can insert line
    # breaks/spaces or surrounding quotes; a real key never contains
    # whitespace, so removing it can only repair a mangled paste.
    return "".join(str(v or "").split()).strip("\"'")
@dataclass(frozen=True)
class Config:
    # Every gate defaults OFF. Preparing/deploying code never enables money.
    enabled: bool=False                 # master 1 Push and Go gate
    ach_pull_enabled: bool=False        # authorized ACH pull leg
    push_enabled: bool=False            # direct push leg
    worker_enabled: bool=False          # background worker (separate gate)
    seeder_enabled: bool=False          # worker may create justified seeds
    ledger_orchestration_enabled: bool=False  # worker runs the Ledger stage
    ledger_sweep_enabled: bool=False    # Ledger stage may initiate the withdrawal (separate gate)
    assigned_account_enabled: bool=False  # push leg runs through the assigned
                                        # account's rail-token binding (separate gate)
    worker_interval_seconds: int=60
    worker_lease_seconds: int=300
    worker_backoff_base_seconds: int=60
    worker_backoff_max_seconds: int=3600
    per_transfer_cap_cents: int=100
    daily_cap_cents: int=100
    # Push leg (Mercury), host-only
    mercury_api_token: str=""
    mercury_source_account_id: str=""
    mercury_own_recipient_id: str=""
    expected_destination_last4: str="9804"
    private_push_method: str="ach"
    # Pull leg (Plaid Transfer ACH debit of Meg's own authorized account), host-only
    plaid_client_id: str=""
    plaid_secret: str=""
    plaid_access_token: str=""
    plaid_account_id: str=""
    plaid_legal_name: str=""
    plaid_debit_ach_class: str=""       # explicit SEC class, never defaulted
    plaid_env: str="production"
    ach_authorization_ref: str=""       # recorded Nacha consent reference
    # Ledger orchestration (Plaid Ledger stage), host-only
    plaid_ledger_id: str=""             # blank = Plaid default ledger
    plaid_sweep_funding_account_id: str=""  # blank = funding account associated
                                        # with the Ledger (Dashboard-configured);
                                        # the intended destination is Mercury
    plaid_ledger_withdraw_network: str="ach"  # ach | same-day-ach (docs)
    # Pull-provider selection: "plaid" (Plaid Transfer, default),
    # "dwolla" (Plaid Auth + Dwolla), "straddle" (Quiltt + Straddle) or
    # "moov" (Moov money movement). Host-only.
    pull_provider: str="plaid"
    # Dwolla pull rail (Plaid Auth + Dwolla), host-only
    dwolla_enabled: bool=False          # Dwolla rail master gate
    dwolla_pull_enabled: bool=False     # Dwolla rail may write (debit + credit legs)
    dwolla_key: str=""
    dwolla_secret: str=""
    dwolla_env: str="sandbox"           # sandbox | production
    dwolla_customer_id: str=""          # Meg's Business Verified Customer
    dwolla_funding_source_id: str=""    # her bank funding source (enrollment)
    dwolla_plaid_processor_token: str=""  # ...or create that source from this
                                        # Plaid Auth processor token instead
    dwolla_balance_funding_source_id: str=""  # blank = resolved from the Customer
    dwolla_mercury_funding_source_id: str=""  # external source w/ Mercury details
    dwolla_push_destination_funding_source_id: str=""  # assigned-account push
                                        # destination (Chase ••9804 source)
    dwolla_sandbox_mode: bool=False     # test-only end-to-end mode: ONLY
                                        # meaningful with DWOLLA_ENV=sandbox;
                                        # the Mercury binding/destination/
                                        # balance checks and the push leg
                                        # resolve against Dwolla sandbox
                                        # stand-in objects instead of
                                        # production Mercury. Never active
                                        # in production (see core).
    dwolla_sandbox_destination_customer_id: str=""  # the sandbox stand-in
                                        # external customer (enrollment);
                                        # its bank funding source is wired
                                        # into DWOLLA_MERCURY_FUNDING_SOURCE_ID
    dwolla_enroll_enabled: bool=False   # TEMPORARY sandbox-enrollment
                                        # door (POST /v1/dwolla/enroll-
                                        # sandbox): enabled only for
                                        # minutes, only in the sandbox
                                        # env, and only together with
                                        # the one-shot nonce below.
    dwolla_enroll_nonce: str=""         # one-shot shared secret for that
                                        # door; empty = the door can
                                        # never open. Never logged or
                                        # returned.
    # Straddle pull rail (Quiltt + Straddle), host-only
    straddle_enabled: bool=False        # Straddle rail master gate
    straddle_pull_enabled: bool=False   # Straddle rail may write (charge leg)
    straddle_api_key: str=""
    straddle_env: str="sandbox"         # sandbox | production
    straddle_sandbox_mode: bool=False   # test-only end-to-end mode: ONLY
                                        # meaningful with STRADDLE_ENV !=
                                        # production; the Mercury binding/
                                        # destination/balance checks and
                                        # the push leg resolve against
                                        # Straddle sandbox stand-ins
                                        # instead of production Mercury.
                                        # Never active in production
                                        # (see core).
    straddle_customer_id: str=""        # Meg's own Straddle Customer (herself)
    straddle_paykey: str=""             # her paykey TOKEN, bound to Chase
                                        # ••9804; a host-only secret -- the
                                        # store holds only the paykey id
    straddle_consent_type: str="internet"  # recorded consent channel (Nacha)
    straddle_device_ip: str=""          # device IP recorded at consent, if any
    straddle_balance_check: str=""      # charge balance-check setting;
                                        # empty = "disabled" (this rail
                                        # makes no pre-pull balance check)
    straddle_webhook_enabled: bool=False  # webhook receiver gate (notification only)
    straddle_webhook_secret: str=""     # whsec_ signing secret from the dashboard
    # Moov pull rail (Moov money movement), host-only
    moov_enabled: bool=False            # Moov rail master gate
    moov_pull_enabled: bool=False       # Moov rail may write (debit + credit legs)
    moov_api_key_id: str=""             # Moov API public key (key id)
    moov_api_secret: str=""             # Moov API secret key
    moov_account_id: str=""             # Meg's own Moov account (TubeForge Digital)
    moov_sandbox_mode: bool=True        # test-only end-to-end mode: the
                                        # Mercury binding/destination/
                                        # balance checks and the push leg
                                        # resolve against Moov test-account
                                        # stand-ins instead of production
                                        # Mercury. Moov has ONE API host;
                                        # test vs production is which
                                        # account the keys belong to.
                                        # Default ON for this rail (the
                                        # test account is the only one
                                        # with keys today); set false for
                                        # a production deployment.
    moov_push_method: str="ach"         # ach | rtp -- PUSH leg only; the
                                        # pull leg is always an ACH debit
                                        # (RTP is credit-push only)
    moov_source_payment_method_id: str=""        # ach-debit payment method
                                        # on her linked Chase account
    moov_destination_payment_method_id: str=""   # ach-credit payment
                                        # method for Chase (ach push)
    moov_rtp_destination_payment_method_id: str=""  # instant-bank-credit
                                        # payment method for Chase (rtp push)
    moov_sec_code: str=""               # NACHA SEC code for the debit;
                                        # empty = Moov account default
    moov_origin: str=""                 # Origin header for token use:
                                        # required when the API key pair
                                        # is domain-restricted (a web
                                        # client in Moov's model) -- the
                                        # registered domain must be sent
                                        # as Origin or reads 401
    operator_api_token: str=""
    database_url: str=""
    allow_inmemory_store: bool=False
    port: int=8080
    mercury_base_url: str="https://api.mercury.com/api/v1"
    @classmethod
    def from_env(cls):
        return cls(
            enabled=_bool(os.getenv("DIRECT_INJECTOR_ENABLED","false")),
            ach_pull_enabled=_bool(os.getenv("ACH_PULL_ENABLED","false")),
            push_enabled=_bool(os.getenv("PUSH_ENABLED","false")),
            worker_enabled=_bool(os.getenv("WORKER_ENABLED","false")),
            seeder_enabled=_bool(os.getenv("SEEDER_ENABLED","false")),
            ledger_orchestration_enabled=_bool(os.getenv("LEDGER_ORCHESTRATION_ENABLED","false")),
            ledger_sweep_enabled=_bool(os.getenv("LEDGER_SWEEP_ENABLED","false")),
            assigned_account_enabled=_bool(os.getenv("ASSIGNED_ACCOUNT_ENABLED","false")),
            worker_interval_seconds=int(os.getenv("WORKER_INTERVAL_SECONDS","60")),
            worker_lease_seconds=int(os.getenv("WORKER_LEASE_SECONDS","300")),
            worker_backoff_base_seconds=int(os.getenv("WORKER_BACKOFF_BASE_SECONDS","60")),
            worker_backoff_max_seconds=int(os.getenv("WORKER_BACKOFF_MAX_SECONDS","3600")),
            per_transfer_cap_cents=int(os.getenv("PER_TRANSFER_CAP_CENTS","100")),
            daily_cap_cents=int(os.getenv("DAILY_CAP_CENTS","100")),
            mercury_api_token=_clean_secret(os.getenv("MERCURY_API_TOKEN","")),
            mercury_source_account_id=os.getenv("MERCURY_SOURCE_ACCOUNT_ID",""),
            mercury_own_recipient_id=os.getenv("MERCURY_OWN_RECIPIENT_ID",""),
            expected_destination_last4=os.getenv("EXPECTED_DESTINATION_LAST4","9804"),
            private_push_method=os.getenv("PRIVATE_PUSH_METHOD","ach").strip().lower(),
            plaid_client_id=os.getenv("PLAID_CLIENT_ID",""),
            plaid_secret=_clean_secret(os.getenv("PLAID_SECRET","")),
            plaid_access_token=_clean_secret(os.getenv("PLAID_ACCESS_TOKEN","")),
            plaid_account_id=os.getenv("PLAID_ACCOUNT_ID",""),
            plaid_legal_name=os.getenv("PLAID_LEGAL_NAME",""),
            plaid_debit_ach_class=os.getenv("PLAID_DEBIT_ACH_CLASS","").strip().lower(),
            plaid_env=os.getenv("PLAID_ENV","production").strip().lower(),
            ach_authorization_ref=os.getenv("ACH_AUTHORIZATION_REF",""),
            plaid_ledger_id=os.getenv("PLAID_LEDGER_ID",""),
            plaid_sweep_funding_account_id=os.getenv("PLAID_SWEEP_FUNDING_ACCOUNT_ID",""),
            plaid_ledger_withdraw_network=os.getenv("PLAID_LEDGER_WITHDRAW_NETWORK","ach").strip().lower(),
            pull_provider=os.getenv("PULL_PROVIDER","plaid").strip().lower(),
            dwolla_enabled=_bool(os.getenv("DWOLLA_ENABLED","false")),
            dwolla_pull_enabled=_bool(os.getenv("DWOLLA_PULL_ENABLED","false")),
            dwolla_key=_clean_secret(os.getenv("DWOLLA_KEY","")) or _clean_secret(os.getenv("DWOLA_API_KEY","")) or _clean_secret(os.getenv("DWOLA_KEY","")),
            dwolla_secret=_clean_secret(os.getenv("DWOLLA_SECRET","")) or _clean_secret(os.getenv("DWOLA_SECRET_KEY","")) or _clean_secret(os.getenv("DWOLA_SECRET","")),
            dwolla_env=os.getenv("DWOLLA_ENV","sandbox").strip().lower(),
            dwolla_customer_id=os.getenv("DWOLLA_CUSTOMER_ID",""),
            dwolla_funding_source_id=os.getenv("DWOLLA_FUNDING_SOURCE_ID",""),
            dwolla_plaid_processor_token=os.getenv("DWOLLA_PLAID_PROCESSOR_TOKEN",""),
            dwolla_balance_funding_source_id=os.getenv("DWOLLA_BALANCE_FUNDING_SOURCE_ID",""),
            dwolla_mercury_funding_source_id=os.getenv("DWOLLA_MERCURY_FUNDING_SOURCE_ID",""),
            dwolla_push_destination_funding_source_id=os.getenv("DWOLLA_PUSH_DESTINATION_FUNDING_SOURCE_ID",""),
            dwolla_sandbox_mode=_bool(os.getenv("DWOLLA_SANDBOX_MODE","false")),
            dwolla_sandbox_destination_customer_id=os.getenv("DWOLLA_SANDBOX_DESTINATION_CUSTOMER_ID",""),
            dwolla_enroll_enabled=_bool(os.getenv("DWOLLA_ENROLL_ENABLED","false")),
            dwolla_enroll_nonce=os.getenv("DWOLLA_ENROLL_NONCE",""),
            straddle_enabled=_bool(os.getenv("STRADDLE_ENABLED","false")),
            straddle_pull_enabled=_bool(os.getenv("STRADDLE_PULL_ENABLED","false")),
            straddle_api_key=_clean_secret(os.getenv("STRADDLE_API_KEY","")),
            straddle_env=os.getenv("STRADDLE_ENV","sandbox").strip().lower(),
            straddle_sandbox_mode=_bool(os.getenv("STRADDLE_SANDBOX_MODE","false")),
            straddle_customer_id=os.getenv("STRADDLE_CUSTOMER_ID",""),
            straddle_paykey=os.getenv("STRADDLE_PAYKEY",""),
            straddle_consent_type=os.getenv("STRADDLE_CONSENT_TYPE","internet").strip().lower(),
            straddle_device_ip=os.getenv("STRADDLE_DEVICE_IP",""),
            straddle_balance_check=os.getenv("STRADDLE_BALANCE_CHECK","").strip().lower(),
            straddle_webhook_enabled=_bool(os.getenv("STRADDLE_WEBHOOK_ENABLED","false")),
            straddle_webhook_secret=_clean_secret(os.getenv("STRADDLE_WEBHOOK_SECRET","")),
            moov_enabled=_bool(os.getenv("MOOV_ENABLED","false")),
            moov_pull_enabled=_bool(os.getenv("MOOV_PULL_ENABLED","false")),
            moov_api_key_id=_clean_secret(os.getenv("MOOV_API_KEY_ID","")),
            moov_api_secret=_clean_secret(os.getenv("MOOV_API_SECRET","")),
            moov_account_id=os.getenv("MOOV_ACCOUNT_ID",""),
            moov_sandbox_mode=_bool(os.getenv("MOOV_SANDBOX_MODE","true")),
            moov_push_method=os.getenv("MOOV_PUSH_METHOD","ach").strip().lower(),
            moov_source_payment_method_id=os.getenv("MOOV_SOURCE_PAYMENT_METHOD_ID",""),
            moov_destination_payment_method_id=os.getenv("MOOV_DESTINATION_PAYMENT_METHOD_ID",""),
            moov_rtp_destination_payment_method_id=os.getenv("MOOV_RTP_DESTINATION_PAYMENT_METHOD_ID",""),
            moov_sec_code=os.getenv("MOOV_SEC_CODE","").strip().upper(),
            moov_origin=os.getenv("MOOV_ORIGIN","").strip(),
            operator_api_token=_clean_secret(os.getenv("OPERATOR_API_TOKEN","")),
            database_url=os.getenv("DATABASE_URL",""),
            allow_inmemory_store=_bool(os.getenv("ALLOW_INMEMORY_STORE","false")),
            port=int(os.getenv("PORT","8080")),
            mercury_base_url=os.getenv("MERCURY_BASE_URL","https://api.mercury.com/api/v1").rstrip("/"),
        )
