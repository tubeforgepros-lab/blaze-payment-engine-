# Mercury RTP/FedNow modular outbound — default off

Positive path: Blaze already had the Mercury `real_time_payment`
movement lifecycle. `mercury_rtp.py` now exposes it through the payer
injector as one modular adapter, keeping one ledger, one hold system,
and one locked aggregator cycle.

```text
worker aggregator single lock
  -> reconciliation -> Injector settled-funds evidence
  -> payer injector (mercury_rtp rail)
       -> MercuryRtpAdapter: capabilities / prepare / submit_once / poll
       -> existing movements real_time_payment[_approval]
  -> automation -> internal transfer worker -> audit / liveliness
```

## Modes and controls

- **Approval first:** Request Send Money, dashboard approver different
  from the token creator. **Direct:** Send Money scope plus stable
  IP-whitelisted egress. Mode and ACH fallback policy are immutable in
  the consent-confirmed payer authorization.
- Client-less unless `PAYER_INJECTOR_ENABLED`, `PAYER_RTP_ENABLED`,
  `PAYER_RTP_APPROVED`, `MERCURY_TRANSFERS_ENABLED`,
  `MOVEMENTS_EXTERNAL_ENABLED`,
  `MOVEMENT_REAL_TIME_PAYMENT_ENABLED`, and `RECIPIENTS_ENABLED` are
  all exactly true and `MERCURY_RTP_RECIPIENT_ID` exists on the host.
  Approval also needs `MOVEMENT_APPROVAL_ENABLED`; fallback also needs
  `MOVEMENT_ACH_ENABLED`. Every gate defaults false; payer, Mercury,
  and movement caps remain $1.
- Capabilities prove the enrolled source can send real-time payments,
  the host recipient matches the authorization hash and has RTP routing
  information, and the real Mercury available balance covers the exact
  amount. The payer also requires settled Injector-held funds in that
  named account and same-cycle reconciliation/Injector evidence.
- Movements writes the atomic hold and negative ledger entry, uses the
  deterministic payout action key as Mercury `idempotencyKey`, never
  sends `duplicateCheckOverride`, and makes one write attempt per leg.
  One new payer action runs per aggregator cycle.
- Definite FAILED releases the hold. Explicit ACH fallback runs only
  for pre-write RTP ineligibility or definite FAILED. UNKNOWN and
  SUBMITTING stay blocking and manual-only, with no ACH or RTP resend;
  human REJECTED/CANCELLED is never circumvented.
- Polling is read-only movement sync. Pool reconciliation checks the
  current RTP or fallback leg, amount, and hold; liveliness reports the
  RTP gates. Existing `server.py` rate limiting (60/minute except
  `/health`), Dockerfile, and Docker Render template are reused. RTP
  adds no HTTP endpoint or scheduler.

Official references:
https://docs.mercury.com/changelog/send-money-api-now-supports-real-time-payments
https://docs.mercury.com/reference/createtransaction
https://docs.mercury.com/reference/requestsendmoney
https://docs.mercury.com/reference/createrecipient

## Exact go-live inputs for Chase ••9804

1. Settled Mercury funding in the named enrolled source covering
   **$2,000 exact**, plus any fee Mercury confirms during setup, with
   Injector credit evidence.
2. Chase ••9804 enrolled as a Mercury recipient with
   `realTimePaymentRoutingInfo`, confirming RTP/FedNow eligibility;
   host-only `MERCURY_RTP_RECIPIENT_ID`.
3. Mode choice: approval first, or direct with stable egress IP
   whitelist.
4. Token scope confirmation for that mode, credentials entered securely
   on the host only.
5. Deployment target and exact cost approval, Postgres, backups, and
   disabled-first verification.
6. Explicit enable approval naming the **$2,500 cap**, source account,
   Chase ••9804, **$2,000 exact** amount, mode, fallback policy, and
   enable step. Payer, Mercury, and movement caps all need that exact
   approval before any change from $1.

Current state: code and mock tests ready, gates false, caps $1, no
provider call, deployment, or money movement in this change.
