# Deployment checklist — blaze-payment-engine-

Status: local rebuild only. Nothing is pushed, deployed, connected to
Render, or run with real credentials, and no money gate is on. This is
not a claim of production readiness. Secret **names** only below:
values go in the host secret store, entered by Meg herself, never in
chat, Git, or this file.

## A. Done locally

- Base `ryan-structure`; API-only FastAPI, integer cents, fail-closed
  operator auth, DB idempotency, reconciliation, double-entry journal.
- Edge-case/failure-mode fixes: malformed or wrong-amount provider
  responses become UNKNOWN, one write ever, never auto-retried.
- Deployment surface audited and fixed locally (2026-12-12):
  - `Dockerfile`: hash-locked `requirements.lock`, non-root user,
    `/health` healthcheck, `exec uvicorn` so the host stop signal
    reaches the app, `0.0.0.0:$PORT`, no DB seeded at build time.
  - `render.yaml` is sandbox-only and now also carries the Mercury
    sandbox names (transfers false); `render.production.yaml` is a
    separate template with automation and Plaid read-only explicitly
    false. Both use the hash lock, `/health`, and `$PORT`.
  - `.env.example` covers every env name the code reads, including the
    sandbox secret aliases; a test keeps it that way.
  - Concurrent first boot is serialized (Postgres advisory lock,
    SQLite immediate transaction) across base and Mercury migrations.
  - Postgres connect timeout; `.dockerignore`/`.gitignore` exclude
    `.env*` (except the example), databases, WAL/SHM, keys and PEMs.
  - CI (`.github/workflows/tests.yml`): mock-only suite, all money
    gates false, disposable Postgres 16, and a Docker image build.
    It runs only after an owner with workflows permission pushes it.
  - `tests/test_deployment_invariants.py`: gates default false,
    missing keys fail closed, production refuses fake funding, env
    coverage, template separation, lockfile consistency, concurrent
    first init.
- Known limits, unchanged and honest: `/health` is cheap and does not
  check the DB (authenticated `/ready` initializes/checks it); rate
  limiting is per process, so start with one web instance; logging is
  stdlib/uvicorn, not structured; DB locked/unavailable has no retry
  or structured 503; standalone worker loops other than the Injector
  exit on a cycle error (prefer cron `--once`, or a host restart
  policy); invoices must not be enabled until the Plaid source check
  is claimed atomically (README). SQLite is local-dev only.

## B. Meg's participation needed, in order

1. **Review and approve the push.** Choose the target branch (a new
   branch/PR is safest; do not overwrite `main` blindly), approve
   pushing this rebuild, and make sure the pusher has GitHub
   **workflows** permission or CI will not be accepted.
2. **Let CI run first.** The first CI run is the first real Postgres
   and Docker build. Do not deploy if it is red.
3. **Host account and sandbox resources.** Render (or equivalent)
   account; one sandbox web service from the approved branch, Python
   3.12, one instance to start; one managed Postgres for sandbox;
   choose region, plan, and whether auto-deploy is on. Repo-stated
   costs only, recheck before buying: a separate background worker
   was about $7/month when checked, and the production Postgres plan
   estimate was about $6.30/month. No worker/cron is needed for the
   sandbox proof; `run-once` endpoints exist.
4. **Provider sandbox accounts.**
   - Plaid sandbox team, with Transfer enabled (older teams may need
     Plaid support). Remove any production Plaid secret from the
     sandbox service entirely.
   - Mercury sandbox account and API token. `POST /transfer` needs
     the SendMoney scope; if Mercury asks for an IP whitelist, note
     it, do not guess (Render outbound IPs are shared ranges).
5. **Secrets Meg places in the host secret store herself** (sandbox):
   `DATABASE_URL` (the managed Postgres internal URL),
   `BLAZE_API_KEY` (a new strong operator key she generates),
   `PLAID_CLIENT_ID`, `PLAID_SECRET` (sandbox), `PLAID_LEGAL_NAME`,
   `MERCURY_SANDBOX_TOKEN`. Optional, leave unset to use the setup
   endpoints: `PLAID_ACCESS_TOKEN` + `PLAID_ACCOUNT_ID`,
   `MERCURY_SOURCE_ACCOUNT_ID` + `MERCURY_DESTINATION_ACCOUNT_ID`.
   Confirm the non-secret gates stayed `PAYOUTS_ENABLED=false`,
   `MERCURY_TRANSFERS_ENABLED=false`, `PLAID_ENV=sandbox`,
   `MERCURY_ENV=sandbox`.
6. **Approve the sandbox deploy itself**, then check `/health` and
   authenticated `/ready` (which initializes tables; or run
   `python init_ledgers.py` in a host shell if available). A custom
   domain is optional for sandbox; the host HTTPS URL is enough.
   No webhooks are needed for the sandbox drills.
7. **Backups and alerts decision:** enable managed Postgres backups,
   decide retention, and choose who gets deploy/health alerts. A
   tested restore is required before production, not just backups on.
8. **Decisions still open** (not needed to deploy sandbox, needed
   before the related feature): human resolution drills vs read-only
   evidence alerts vs pre-write requeue; encrypted-token Plaid
   onboarding design; whether extra JSON fields stay ignored.

## C. Sandbox acceptance drills, in sequence

Each gate flip is Meg's explicit approval, in the host dashboard, and
the gate goes back off at the end of its drill. Full steps in README.

1. Deploy gates-off; `/health` shows payouts/transfers false;
   authenticated `/ready`; unauthenticated request is refused.
2. Plaid: `POST /v1/sandbox/setup` once (idempotent, masked), fund
   fake liquidity once, replay the funding (no second credit).
3. Approve `PAYOUTS_ENABLED=true` for the window; one $1 payout;
   repeat the same idempotency key (same job, no second debit);
   set payouts false; sync; simulate settlement; check
   reconciliation balances; test the kill switch.
4. Mercury sandbox: setup the dummy account pair gates-off; check
   status/accounts (masked). Approve `MERCURY_TRANSFERS_ENABLED=true`
   for the window; queue one $1 transfer; worker run-once once; sync
   to settled; repeat queue/run-once (no second transfer); set
   transfers false.
5. Failure drills: wrong/missing API key, disabled-gate attempts,
   duplicate keys with different amounts, unknown-outcome handling
   by sync/evidence only (never a new key), DB backup restore into a
   disposable database. Record results before calling sandbox
   trustworthy.

## D. Production: separate, and every gate stays off

Nothing in this section is approved by deploying sandbox.

- Separate production service and paid Postgres from
  `render.production.yaml`, transfers off, no token at first, no
  sandbox or legacy Plaid secrets present (startup refuses them),
  backups plus a tested restore, alerts, and a cron/worker purchase
  decision (paid; cron `--once` or worker, not both).
- Meg creates a least-privilege Mercury production token (scopes and
  IP whitelist in Mercury's dashboard) and enters
  `MERCURY_PRODUCTION_TOKEN`, `DATABASE_URL`, and a different
  `BLAZE_API_KEY` only in that service. She confirms the source and
  destination accounts herself, gates off.
- Optional later, each with its own approval and secrets entered by
  Meg: Mercury webhooks (`MERCURY_WEBHOOK_SECRET`, created in
  Mercury, pointing at `/v1/mercury/webhooks/receiver`), Stripe test
  then live (`STRIPE_SECRET_KEY`, `STRIPE_WEBHOOK_SECRET`, checkout
  URLs, payout bank set in Stripe's dashboard), Plaid read-only
  (`PLAID_READONLY_*`, Link item, Plaid plan approval), custom domain
  and TLS for webhook URLs.
- External rails also need Mercury's own approval where the README
  says so; enabling a rail is an owner + Mercury decision, not a
  deploy. Invoices additionally need the atomic source-check fix.
- Gates that must stay off until separate explicit approvals, one by
  one: `MERCURY_TRANSFERS_ENABLED`, `MOVEMENTS_EXTERNAL_ENABLED`,
  every `MOVEMENT_*_ENABLED`, `RECIPIENTS_ENABLED`,
  `INVOICES_ENABLED`, `WEBHOOKS_ENABLED`, `STRIPE_DEPOSITOR_ENABLED`,
  `STRIPE_MANUAL_PAYOUTS_ENABLED`, `INJECTOR_AUTOMATION_ENABLED`,
  `PLAID_READONLY_ENABLED`, and `PAYOUTS_ENABLED` (always false in
  Mercury production). Caps start at $1 and are raised deliberately,
  never by default. The first real $1, if ever approved, follows the
  exact README sequence and ends with transfers off again.
