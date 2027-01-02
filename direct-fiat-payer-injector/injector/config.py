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
    # Double-entry ledger (injector/double_entry/), default OFF. Note:
    # LEDGER_ORCHESTRATOR_ENABLED is distinct from the Plaid Ledger
    # stage's LEDGER_ORCHESTRATION_ENABLED above.
    ledger_enabled: bool=False          # double-entry ledger master gate
    ledger_orchestrator_enabled: bool=False  # ledger orchestrator may drive lifecycles
    # Push-only mode (Meg's settled design, 2026-12-28): the injector
    # is taga-tulak, hindi taga-hatak -- it PUSHES only and never
    # pulls. Default OFF: with it off, every behavior in this codebase
    # is exactly as before. With it ON: pull initiation is refused at
    # every entry point (core command, ledger orchestrator), the
    # worker executes only the push leg, the ledger orchestrator's
    # push runs only against the settled pool balance derived from
    # the double-entry ledger, and Nacha files compose credit-only.
    push_only_mode: bool=False          # PUSH_ONLY_MODE master switch
    ledger_allow_overdraft: bool=False  # only way a posting may take the pool negative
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
    # Nacha origination (moov-io/ach + moov-io/achgateway, open
    # source, self-hosted -- NOT the Moov platform above), host-only.
    # Builds and stages Nacha files only; submitting one still needs
    # an ODFI agreement that does not exist yet (see README).
    nacha_enabled: bool=False           # Nacha rail master gate
    nacha_test_mode: bool=False         # fixtures-only generation for
                                        # local proofs (files.FIXTURE);
                                        # can never build a live file
    moov_ach_base_url: str=""           # base URL of the self-hosted
                                        # moov-io/ach HTTP service
    nacha_company_name: str=""          # originator name (file/batch
                                        # header), host-only
    nacha_company_id: str=""            # originator company
                                        # identification (10 chars,
                                        # usually 1+EIN), host-only
    nacha_odfi_routing: str=""          # ODFI routing (immediate
                                        # destination), host-only
    nacha_odfi_name: str=""             # ODFI name (file header)
    nacha_origin_id: str=""             # immediate origin (10 chars);
                                        # blank = blank + ODFI routing
    nacha_sec_code: str=""              # SEC code for both batches;
                                        # explicit, never defaulted --
                                        # it records how the debit was
                                        # authorized
    nacha_entry_description: str="1PUSHGO"  # company entry description
    nacha_outbound_dir: str=""          # staging directory the
                                        # achgateway uploader watches
    nacha_pull_routing: str=""          # pull (debit) leg bank
                                        # routing, host-only
    nacha_pull_account: str=""          # pull leg account number,
                                        # host-only; never in code/logs
    nacha_pull_account_type: str="checking"
    nacha_pull_name: str=""             # pull leg account name
    nacha_push_routing: str=""          # push (credit) leg routing
    nacha_push_account: str=""          # push leg account number,
                                        # host-only; never in code/logs
    nacha_push_account_type: str="checking"
    nacha_push_name: str=""             # push leg account name
    nacha_gateway_sftp_host: str=""     # achgateway/ODFI SFTP surface:
                                        # blank = no upload destination
                                        # configured (staging only)
    nacha_gateway_sftp_username: str=""
    nacha_gateway_sftp_remote_dir: str=""
    # Hyperswitch payout rail (Juspay's open-source payments
    # orchestrator, Apache License 2.0,
    # https://github.com/juspay/hyperswitch), host-only. PUSH leg
    # only: Blaze drives Hyperswitch's Payouts API and Hyperswitch
    # routes the payout through whichever payout provider account
    # is connected inside Hyperswitch. The Chase ••9804 destination
    # is referenced by a payout TOKEN held in Hyperswitch's vault;
    # raw bank account/routing numbers never pass through this code.
    hyperswitch_enabled: bool=False     # Hyperswitch rail master gate
    hyperswitch_push_enabled: bool=False  # Hyperswitch rail may write (payouts)
    hyperswitch_base_url: str=""        # e.g. a self-hosted instance or
                                        # https://sandbox.hyperswitch.io
    hyperswitch_api_key: str=""         # merchant api-key (host-only secret)
    hyperswitch_profile_id: str=""      # business profile the payouts
                                        # route under, if pinned
    hyperswitch_customer_id: str=""     # Hyperswitch customer that owns
                                        # the destination payout token
    hyperswitch_destination_token: str=""  # payout_token for the Chase
                                        # ••9804 destination record (a
                                        # vault reference, NOT bank details)
    hyperswitch_destination_label: str="Chase ••9804"  # label only
    # Sequence rail + account mirror (Sequence,
    # https://www.getsequence.io -- an API for money movement built
    # for agents), host-only. Talks to the VERIFIED Platform API
    # (base https://api.getsequence.io/platform/v1, Bearer key;
    # re-pointed 2026-12-31). PUSH leg, two execution paths, chosen
    # by configuration: (a) Blaze fires a pre-configured Sequence
    # RULE with a manual trigger (POST /rules/{rule_id}/trigger
    # under the Platform base) when SEQUENCE_RULE_ID is set --
    # Sequence executes the rule's transfer over ACH and enforces
    # the rule's caps server-side; the rule -- source, destination
    # (the linked Chase ••9804 account) and caps -- lives inside
    # Sequence, and this code passes only the amount (the spec's
    # executeAmount) and the derived Idempotency-Key; or (b) a
    # DIRECT transfer (POST /transfers) from
    # SEQUENCE_SOURCE_ACCOUNT_ID to
    # SEQUENCE_DESTINATION_ACCOUNT_ID when no rule id is set.
    # Either way this code never sends bank details. MIRROR: a
    # strictly read-only feed (GET account list + per-account
    # balance detail + history only) that records observed settled
    # balances in the double-entry ledger as settlement evidence;
    # gated separately, and it can never trigger a rule.
    sequence_enabled: bool=False        # Sequence rail master gate
    sequence_push_enabled: bool=False   # Sequence rail may write (trigger rules)
    sequence_mirror_enabled: bool=False  # Sequence account mirror may read + post
    sequence_base_url: str=""           # default https://api.getsequence.io/platform/v1
                                        # (from_env); simulation or
                                        # another host may override
    sequence_api_key: str=""            # scoped API key (host-only secret)
    sequence_rule_id: str=""            # the rule the push rail triggers
    sequence_destination_label: str="Chase ••9804"  # label only
    sequence_source_account_id: str=""  # SEQUENCE_SOURCE_ACCOUNT_ID:
                                        # direct-transfer path only --
                                        # the Sequence account id the
                                        # push debits (the source pod,
                                        # e.g. the Income pod)
    sequence_destination_account_id: str=""  # SEQUENCE_DESTINATION_ACCOUNT_ID:
                                        # direct-transfer path only --
                                        # the Sequence account id the
                                        # push credits. NO default and
                                        # NO fallback: the host sets it
                                        # to the Sequence id of the
                                        # Chase ••9804 account once that
                                        # account is linked in
                                        # Sequence. Meg's other Chase
                                        # account (the one currently
                                        # linked) is a DIFFERENT
                                        # account and its id must
                                        # never be used as this value.
    sequence_simulation: bool=False     # SEQUENCE_SIMULATION: when on,
                                        # trigger and transfer calls
                                        # carry the Platform API's
                                        # simulation flag -- a dry run
                                        # in which Sequence moves no
                                        # real money. Default OFF.
    # Lithic rail + account mirror (Lithic,
    # https://www.lithic.com -- card issuing + financial accounts
    # with a double-entry ledger and ACH originations), host-only.
    # PUSH leg only: Blaze drives Lithic's Payments API
    # (POST /payments) to originate an ACH credit out of the
    # program's OPERATING financial account to the configured
    # external bank account (the Chase ••9804 destination record).
    # Both accounts travel as Lithic TOKENS held in host config;
    # the external account's raw bank details exist only inside
    # Lithic (entered at enrollment, verified by micro-deposits)
    # and never pass through this code. MIRROR: a strictly
    # read-only feed (GET financial accounts + balances only) that
    # records the OPERATING account's observed settled (available)
    # balance in the double-entry ledger as settlement evidence;
    # gated separately, and it can never create a payment.
    lithic_enabled: bool=False          # Lithic rail master gate
    lithic_push_enabled: bool=False     # Lithic rail may write (payments)
    lithic_mirror_enabled: bool=False   # Lithic account mirror may read + post
    lithic_base_url: str=""             # default https://sandbox.lithic.com/v1
                                        # (from_env); production is
                                        # https://api.lithic.com/v1
    lithic_api_key: str=""              # API key (host-only secret); sent
                                        # as the RAW Authorization header
                                        # value, no Bearer prefix
    lithic_operating_account_token: str=""  # LITHIC_OPERATING_ACCOUNT_TOKEN:
                                        # the program OPERATING financial
                                        # account the push debits and the
                                        # mirror reads. NO default.
    lithic_external_bank_account_token: str=""  # LITHIC_EXTERNAL_BANK_ACCOUNT_TOKEN:
                                        # the external bank account record
                                        # the push credits (the Chase
                                        # ••9804 destination, enrolled +
                                        # micro-deposit-verified inside
                                        # Lithic). NO default and NO
                                        # fallback.
    lithic_destination_label: str="Chase ••9804"  # label only
    # Parallel push router (injector/push_router/), default OFF.
    # Meg's design instruction (2026-12-28): make the push design
    # PARALLEL so no single blocked rail can stop the machine. When
    # PUSH_ONLY_MODE and PUSH_ROUTER_ENABLED are both on, the ledger
    # orchestrator's settled push runs through the router: every
    # push-capable rail registers with its gates/config readiness,
    # rails are tried in PUSH_RAIL_ORDER, a not-ready / amount-
    # unfit / method-less rail is SKIPPED (never blocks), a definite
    # failure falls through to the next ready rail, and an ambiguous
    # (UNKNOWN) outcome stops everything -- parallel never double-
    # sends. With the router gate OFF, the previous single-rail
    # behavior is unchanged.
    push_router_enabled: bool=False     # PUSH_ROUTER_ENABLED gate
    push_rail_order: str=""             # PUSH_RAIL_ORDER: comma-
                                        # separated rail names, first
                                        # tried first; blank = the
                                        # router's default order
    push_preferred_method: str="fastest"  # PUSH_PREFERRED_METHOD:
                                        # "fastest", or a method name
                                        # (ach | same_day_ach | rtp |
                                        # fednow) a rail must offer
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
            ledger_enabled=_bool(os.getenv("LEDGER_ENABLED","false")),
            ledger_orchestrator_enabled=_bool(os.getenv("LEDGER_ORCHESTRATOR_ENABLED","false")),
            push_only_mode=_bool(os.getenv("PUSH_ONLY_MODE","false")),
            ledger_allow_overdraft=_bool(os.getenv("LEDGER_ALLOW_OVERDRAFT","false")),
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
            nacha_enabled=_bool(os.getenv("NACHA_ENABLED","false")),
            nacha_test_mode=_bool(os.getenv("NACHA_TEST_MODE","false")),
            moov_ach_base_url=os.getenv("MOOV_ACH_BASE_URL","").rstrip("/"),
            nacha_company_name=os.getenv("NACHA_COMPANY_NAME",""),
            nacha_company_id=os.getenv("NACHA_COMPANY_ID",""),
            nacha_odfi_routing=os.getenv("NACHA_ODFI_ROUTING",""),
            nacha_odfi_name=os.getenv("NACHA_ODFI_NAME",""),
            nacha_origin_id=os.getenv("NACHA_ORIGIN_ID",""),
            nacha_sec_code=os.getenv("NACHA_SEC_CODE","").strip().upper(),
            nacha_entry_description=os.getenv("NACHA_ENTRY_DESCRIPTION","1PUSHGO"),
            nacha_outbound_dir=os.getenv("NACHA_OUTBOUND_DIR",""),
            nacha_pull_routing=os.getenv("NACHA_PULL_ROUTING",""),
            nacha_pull_account=_clean_secret(os.getenv("NACHA_PULL_ACCOUNT","")),
            nacha_pull_account_type=os.getenv("NACHA_PULL_ACCOUNT_TYPE","checking").strip().lower(),
            nacha_pull_name=os.getenv("NACHA_PULL_NAME",""),
            nacha_push_routing=os.getenv("NACHA_PUSH_ROUTING",""),
            nacha_push_account=_clean_secret(os.getenv("NACHA_PUSH_ACCOUNT","")),
            nacha_push_account_type=os.getenv("NACHA_PUSH_ACCOUNT_TYPE","checking").strip().lower(),
            nacha_push_name=os.getenv("NACHA_PUSH_NAME",""),
            nacha_gateway_sftp_host=os.getenv("NACHA_GATEWAY_SFTP_HOST",""),
            nacha_gateway_sftp_username=os.getenv("NACHA_GATEWAY_SFTP_USERNAME",""),
            nacha_gateway_sftp_remote_dir=os.getenv("NACHA_GATEWAY_SFTP_REMOTE_DIR",""),
            hyperswitch_enabled=_bool(os.getenv("HYPERSWITCH_ENABLED","false")),
            hyperswitch_push_enabled=_bool(os.getenv("HYPERSWITCH_PUSH_ENABLED","false")),
            hyperswitch_base_url=os.getenv("HYPERSWITCH_BASE_URL","").rstrip("/"),
            hyperswitch_api_key=_clean_secret(os.getenv("HYPERSWITCH_API_KEY","")),
            hyperswitch_profile_id=os.getenv("HYPERSWITCH_PROFILE_ID",""),
            hyperswitch_customer_id=os.getenv("HYPERSWITCH_CUSTOMER_ID",""),
            hyperswitch_destination_token=_clean_secret(os.getenv("HYPERSWITCH_DESTINATION_TOKEN","")),
            hyperswitch_destination_label=os.getenv("HYPERSWITCH_DESTINATION_LABEL","Chase ••9804"),
            sequence_enabled=_bool(os.getenv("SEQUENCE_ENABLED","false")),
            sequence_push_enabled=_bool(os.getenv("SEQUENCE_PUSH_ENABLED","false")),
            sequence_mirror_enabled=_bool(os.getenv("SEQUENCE_MIRROR_ENABLED","false")),
            sequence_base_url=os.getenv("SEQUENCE_BASE_URL","https://api.getsequence.io/platform/v1").rstrip("/"),
            sequence_api_key=_clean_secret(os.getenv("SEQUENCE_API_KEY","")),
            sequence_rule_id=os.getenv("SEQUENCE_RULE_ID",""),
            sequence_destination_label=os.getenv("SEQUENCE_DESTINATION_LABEL","Chase ••9804"),
            sequence_source_account_id=os.getenv("SEQUENCE_SOURCE_ACCOUNT_ID",""),
            sequence_destination_account_id=os.getenv("SEQUENCE_DESTINATION_ACCOUNT_ID",""),
            sequence_simulation=_bool(os.getenv("SEQUENCE_SIMULATION","false")),
            lithic_enabled=_bool(os.getenv("LITHIC_ENABLED","false")),
            lithic_push_enabled=_bool(os.getenv("LITHIC_PUSH_ENABLED","false")),
            lithic_mirror_enabled=_bool(os.getenv("LITHIC_MIRROR_ENABLED","false")),
            lithic_base_url=os.getenv("LITHIC_BASE_URL","https://sandbox.lithic.com/v1").rstrip("/"),
            lithic_api_key=_clean_secret(os.getenv("LITHIC_API_KEY","")),
            lithic_operating_account_token=os.getenv("LITHIC_OPERATING_ACCOUNT_TOKEN",""),
            lithic_external_bank_account_token=os.getenv("LITHIC_EXTERNAL_BANK_ACCOUNT_TOKEN",""),
            lithic_destination_label=os.getenv("LITHIC_DESTINATION_LABEL","Chase ••9804"),
            push_router_enabled=_bool(os.getenv("PUSH_ROUTER_ENABLED","false")),
            push_rail_order=os.getenv("PUSH_RAIL_ORDER",""),
            push_preferred_method=os.getenv("PUSH_PREFERRED_METHOD","fastest").strip().lower() or "fastest",
            operator_api_token=_clean_secret(os.getenv("OPERATOR_API_TOKEN","")),
            database_url=os.getenv("DATABASE_URL",""),
            allow_inmemory_store=_bool(os.getenv("ALLOW_INMEMORY_STORE","false")),
            port=int(os.getenv("PORT","8080")),
            mercury_base_url=os.getenv("MERCURY_BASE_URL","https://api.mercury.com/api/v1").rstrip("/"),
        )
