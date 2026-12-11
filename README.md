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

## Still required before a sandbox deployment is trustworthy

Plaid status sync / ACH return handling and reconciliation, a durable
worker if execution leaves the request path, rate limits and audit
logging, encrypted-token onboarding, managed Postgres with backups,
dependency locking/CI, and the sandbox acceptance and failure drills in
the fix plan. Real fiat additionally requires the plan's hard gate,
including confirmed Plaid production Transfer access and explicit approval.
