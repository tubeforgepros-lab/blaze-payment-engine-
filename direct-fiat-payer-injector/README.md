# Direct Fiat Payer Injector (brand-new, minimal)

Assumption executed: source is Meg's host-configured Mercury account; destination is ONLY Meg's
own enrolled Chase account ending 9804, bound host-side as a Mercury recipient. The API accepts
no destination at all. Intended later transfer: $2,000 exact, $2,500 cap only by a later exact
enable approval. Defaults shipped: gate OFF, $1 (100 cents) per-transfer and daily caps.

Honest funding statement: this direct injector moves existing money; it does not create funding.
A real settled Mercury available balance at least equal to the command amount is required, and
the code refuses before any write if the real balance is short. Mercury was $0 when last checked;
Chase Bank Receiver ••9804 was an active Mercury recipient with ACH on file, RTP routing unconfirmed.

## Structure (only this — no pull, pool, seeding, aggregator, cron, worker, or rules engine)

    Authenticated operator command (amount_cents + method rtp|ach + idempotency_key)
      -> gate / per-transfer + daily caps / own-account binding checks
      -> read real Mercury availableBalance + recipient eligibility (pre-write, fail closed)
      -> durable Postgres idempotency record (one command = one provider write;
         replay returns the original; request-hash mismatch refused; advisory-lock daily cap)
      -> Mercury direct fiat move: POST /api/v1/account/{id}/transactions
         (Send Money scope + IP whitelist; paymentMethod realTimePayment or ach)
      -> status refresh (read-only, never resends) + audit table

Method is explicit with NO fallback: `rtp` requires canSendRealTimePayments on the source and
realTimePaymentRoutingInfo on the recipient; `ach` requires ACH routing info. Ineligibility is
refused before any write, so explicit ACH is safe to include.

Ambiguous write outcome (timeout/network/429/5xx/malformed success) = blocking UNKNOWN:
never blindly resent, and new commands are blocked until manual recovery
(`POST /v1/injections/{key}/recover` with dashboard/support evidence; submitted requires the
provider transaction id). Definite 4xx rejection is recorded as REJECTED. Mercury 409 for the
same idempotency key is treated as the original transaction. Note Mercury also blocks an
identical recipient/account/amount/method payment within 24h by default; this code does not
set duplicateCheckOverride.

## 1 Push and Go

One account in the command: Chase ••9804. The funded source, recipient binding
and delivery method are private host-only configuration, never accepted from or
returned to the command.

    POST /v1/1-push-and-go
    Authorization: Bearer <operator token>
    Idempotency-Key: 1-push-and-go-0001
    {"amount_cents": 100}

    Idempotency-Key -> gate/caps -> private funded-source balance + Chase ••9804 check
      -> durable Postgres record -> one direct write with the same key
         as body idempotencyKey -> SUBMITTED / REJECTED / UNKNOWN + audit

Repeating the same key and amount returns the original result, never a second write.
A different amount with the same key is refused.

## API
- `GET /health` (no auth; gate/caps only)
- `POST /v1/1-push-and-go` (Bearer OPERATOR_API_TOKEN + Idempotency-Key header, rate-limited 10/min/IP)
- `GET /v1/injections/{idempotency_key}`
- `POST /v1/injections/{key}/refresh` · `POST /v1/injections/{key}/recover`

Secrets/IDs are host-only env (see .env.example names); none in code. If Mercury does not expose
a recipient last4, the host-bound recipient ID is the binding — verify it is ••9804 in Mercury
before go-live; an exposed mismatched last4 is refused.

## Run / test
    pip install -r requirements.txt   # only psycopg; service itself is stdlib
    python -m unittest discover -s tests -v   # mock + socket guard, no network
    DATABASE_URL=... python app.py
Render: `render.yaml` = one small Docker web service + Postgres, gate off, $1 caps.

## Exact go-live inputs/approvals (separate steps, none done here)
1. Meg approval to deploy (workspace/plan/cost) + working payment method if paid.
2. Host env entered by Meg in the host: Mercury Send Money token, source account ID, own
   ••9804 recipient ID, operator token; Mercury IP whitelist for the service egress.
3. Read-only verification: real available balance, canSendRealTimePayments, recipient
   RTP routing info (or choose explicit ACH), recipient identity ••9804.
4. Real settled Mercury balance >= amount.
5. Separate exact approval to enable the gate and raise caps ($2,500) and to send $2,000 exact,
   naming method and idempotency key.
