# Blaze Payment Engine

Plaid-only ledger backend for a **single configured destination account**.

## Current status: sandbox tranche, payouts off by default

- `PAYOUTS_ENABLED` defaults to off; only the exact value `true` enables payout creation.
- `PLAID_ENV` defaults to `sandbox`, and any other value is **refused** in this tranche. This code cannot move real money; production enablement is a later, separately reviewed change.
- Money is integer cents. A fresh database starts at **zero** — there is no seeded pool.
- Every route except `GET /health` requires the operator key in `X-API-Key` (`BLAZE_API_KEY`); auth fails closed when unset.
- Payouts are claimed in the database by idempotency key in the same transaction that reserves funds. Same key + same request returns the original job; same key + different request is a conflict.
- `SUBMITTED` means Plaid accepted a transfer, **not** final ACH settlement. An ambiguous provider error becomes `UNKNOWN`, keeps its reservation, and must be reconciled — never blindly retried or refunded.
- Stripe routes, duplicate handlers, the fabricated sandbox-token shortcut, and the Plaid Link/exchange/UI routes that returned access tokens have been removed. The sandbox destination is configured by the operator via environment variables; a real encrypted-token onboarding flow is future work.
- `index.html` is an unserved demo shell with fake figures. Do not deploy or trust it.

## Run locally (sandbox)

```bash
pip install -r requirements.txt
cp .env.example .env   # fill in your own values; never commit .env
python init_ledgers.py
python fund_sandbox.py 10000 sandbox-funding-1   # explicit fake $100.00
uvicorn server:app --port 8000
```

Environment variable names are listed in `.env.example`. SQLite
(`BLAZE_DB_PATH`) is local-dev only; a shared deployment needs managed
Postgres via `DATABASE_URL`. The old float-based `native_ledger` /
`track_ledger` tables are not reused or auto-migrated.

## API

- `GET /health` — public, cheap.
- `GET /ready`, `GET /v1/ledger/balances`, `GET /v1/payouts/{idempotency_key}` — operator only.
- `POST /v1/payouts` — operator only, body `{"idempotency_key": "...", "amount_cents": 100}`. Integer cents only, capped by `MAX_PAYOUT_CENTS` (default 10000).

## Tests

```bash
pip install -r requirements-dev.txt
python -m pytest tests/
```

Tests use mocks only and make no provider calls.

## Reconciliation (tranche 2)

The authorization ID is persisted before transfer creation, so an
`UNKNOWN` outcome can be resolved by provider evidence. Status sync maps
Plaid `pending/posted/settled/failed/cancelled/returned` onto finite local
states, never moves backwards, releases a reservation exactly once on
failure/return (including a return after settlement), and leaves a job
untouched on provider errors, missing evidence, or amount/ID mismatches.
Sync never creates a transfer.

- `POST /v1/payouts/{idempotency_key}/sync` — operator only, one job.
- `POST /v1/reconciliation/sync` — operator only, sweep open jobs.
- `GET /v1/reconciliation` — operator only, balances by status + UNKNOWN list.

CI is not yet enabled in this branch: the GitHub App push including
`.github/workflows/tests.yml` was refused (403), so add that workflow
with workflows permission to run the mock-only suite on push/PR.

## Sandbox deployment test checklist (not yet performed)

No host has been deployed to. An actual sandbox deploy needs the operator
to provide, through the host's secret store (never in chat or Git):

1. A host account (e.g. Render) and managed Postgres (`DATABASE_URL`).
2. Plaid **sandbox** credentials and a sandbox destination:
   `PLAID_CLIENT_ID`, `PLAID_SECRET`, `PLAID_ACCESS_TOKEN`,
   `PLAID_ACCOUNT_ID`, `PLAID_LEGAL_NAME`, with `PLAID_ENV=sandbox`.
3. `BLAZE_API_KEY`, `MAX_PAYOUT_CENTS` (low), `PAYOUTS_ENABLED=false` first.

Then: deploy, run `init_ledgers.py`, verify `/health` and authenticated
`/ready`, explicitly fund fake sandbox liquidity (`fund_sandbox.py`),
enable payouts, submit one $1 sandbox payout, repeat it with the same
idempotency key (must return the same job), sync status to Plaid's sandbox
outcome, check `GET /v1/reconciliation` balances, test the kill switch,
and run the failure drills in the fix plan.

## Still required before a sandbox deployment is trustworthy

A durable worker if execution leaves the request path, rate limits and
audit logging, encrypted-token onboarding, managed Postgres with backups,
dependency locking, and the deployed sandbox acceptance and failure drills
above. Real fiat additionally requires the plan's hard gate,
including confirmed Plaid production Transfer access and explicit approval.
