# Local rebuild notes — 2026-12-12

Base: `tubeforgepros-lab/blaze-payment-engine-` branch `ryan-structure`
(commit 54bff1d), the newest branch; it contains `sandbox-ready-tranche-1`
and `mercury-production`. `main` is the older November code and
`fix/deployment-readiness` is a divergent older PR. Nothing was pushed,
deployed, or connected to Render, and no real credentials or provider
calls were used.

## What the project is

FastAPI ledger/payment backend, integer cents, operator API-key auth
(fail-closed), DB idempotency: Plaid sandbox payouts (non-sandbox Plaid
refused, payouts off by default), reconciliation, Mercury sandbox and
gated production code (transfers/external movements/Stripe depositor/
Plaid read-only/automation all off by default, $1 default caps),
Injector as sole production ledger-credit authority, double-entry
journal/dual ledger, and an integration loop. Production money movement
stays gated exactly as specified.

## Changes in this rebuild

- `server.py`, `mercury_services.py`, `stripe_depositor.py`: encode both
  sides of `hmac.compare_digest`, so a non-ASCII API key or webhook
  signature is rejected cleanly instead of raising TypeError (500).
- `server.py`: bound rate-limiter memory by pruning expired keys.
- Removed `index.html`, the unserved demo shell with fake figures the
  README said not to trust; the service is API-only.
- Added `.github/workflows/tests.yml`: mock-only suite, no secrets, money
  gates false, plus a disposable Postgres service. It only takes effect
  if an owner with workflows permission pushes it.
- Added `tests/test_rebuild_hardening.py` (5 regressions) and
  `tests/test_postgres_ledger.py` (skipped unless
  `BLAZE_TEST_DATABASE_URL` points at a disposable test database).
- README lines for the demo shell and CI updated to match.

No routes, variable/function names, DB columns, gates, or caps were
changed. No new packages. Secret scan found no real credentials (only a
`FAKE_TOKEN` test fixture); secrets remain environment-only.

## Verification

- `python -m pytest tests/ -q` — see final report for count (mock-only).
- Local smoke (temp SQLite, throwaway local key): `/health` 200 with
  payouts/transfers false, unauthenticated balances 401, `/ready` 200,
  balances 200, payout attempt 403 "Payouts are disabled."
- Postgres was not run locally (no Postgres/Docker on this machine);
  the new CI job is the first real Postgres run.

## Still blocked — exact decisions/inputs needed

1. Encrypted-token Plaid onboarding: named future work with no spec in
   the repo (key management, token storage/rotation, Link flow, consent
   records). Not invented here; needs an owner-approved design.
2. Deployed sandbox acceptance/failure drills: need the owner's host
   account, managed Postgres, and Plaid/Mercury sandbox credentials in
   the host secret store, plus explicit approval to deploy.
3. Production: separate service/DB, least-privilege Mercury token,
   account confirmation, backup/restore drill, alerts/cron purchase,
   and explicit approval per gate, per README. Nothing enabled here.
4. Pushing this rebuild or the CI workflow: needs explicit owner
   approval (and workflows permission for CI).

## Edge cases / failure modes — 2026-12-12 (local only)

Temp SQLite, in-process FastAPI, mocked `urlopen`/provider functions.
No network or provider call, no real credential, no push/deploy/Render.
New `tests/test_edge_failure_modes.py` (67 tests): strict cents and
malformed/non-finite bodies, cap boundaries, unknown accounts/IDs,
concurrent first claims, DB locked, transport classification
(timeout/408/409/429/5xx/non-JSON/non-object), malformed 2xx write
responses, duplicate/out-of-order webhooks, reconciliation mismatch,
stranded `SUBMITTING`, huge pagination/caps, journal pair swapping.

Bugs fixed (surgical; no route/name/column/gate/cap/dependency change):

- Mercury internal transfer marked malformed 2xx definitively:
  `{}` -> SUBMITTED, "sent" without IDs/amount -> SETTLED, "failed"
  without IDs -> FAILED with hold released. Root cause: no leg
  shape/ID/amount validation and ambiguity defaulted to SUBMITTED.
  Now UNKNOWN, hold spent, one write ever; contradictory or
  unrecognised legs are not evidence in sync either.
- Movement direct write never checked response amount, so a wrong-
  amount "sent" settled and polling never ran. Now exact amount +
  string transaction ID required, else UNKNOWN.
- Plaid payout: malformed executor result 500'd in SUBMITTING or
  marked SUBMITTED without a transfer ID; reconciliation accepted
  missing ID/amount and wrong authorization. Now UNKNOWN / unchanged.
- Mercury/Stripe transport: non-object JSON was returned as a dict;
  Stripe non-JSON 2xx and list error bodies crashed, and 408/409
  were called definite rejections. Now unknown, same-key manual
  retry only. Malformed Stripe Checkout/manual-payout responses
  record no row; signed malformed webhooks are clean errors; late
  processing/failed events no longer un-succeed a deposit, and an
  unrecognised sync status changes nothing.
- Authenticated NaN/Infinity/1e400 500'd when FastAPI echoed the
  input; validation errors now report location/message only (422).
- BIGINT: amount/automation models, configured caps and pagination
  offsets are bounded; huge values no longer overflow SQLite/Postgres.
- `confirm` and other safety booleans are strict JSON booleans;
  idempotency keys/rule IDs reject a trailing newline (`\Z`).
- Invalid cap env vars are clean 503s, not 500s, on routes that did
  not map `MercuryConfigError` themselves.
- Recipient/invoice nested types and invoice line items (positive
  exact-cent price, positive quantity, real booleans) are validated
  before any provider call.
- Injector status flips (reversed/dead reappearing, applied ->
  pending) are `status_mismatch`, a bad integration outcome, never
  silently clean or re-credited.
- Journal "balanced" is per entry (2 lines, debit = credit = entry
  amount, no orphans), not only aggregates.
- Stranded `SUBMITTING` payout/Mercury jobs appear in
  `needs_attention`; they are still never auto-retried.

### Fallback routing decision

No money-movement fallback was implemented, because the repo spec
forbids it: every write is attempted at most once, ambiguous
outcomes are UNKNOWN and never auto-retried or auto-polled, and only
reads retry (bounded Injector read retries and reconciliation
polling, already present). Rerouting a failed/uncertain movement to
another provider/rail could double-pay. Safe options if the owner
wants more, in order of preference:

1. Human resolution drills for movement UNKNOWN and stale
   SUBMITTING/RESERVED, mirroring the existing internal-transfer
   drill (gates off, confirm=true, provider evidence IDs). Trade-off:
   manual, but the only option that can safely release a hold.
2. Read-only evidence sweeps/alerts for UNKNOWN/SUBMITTING (surface
   age and IDs, never transition without evidence). Trade-off: faster
   detection, still needs a human decision.
3. Pre-write requeue only where no write was attempted (e.g. a
   transient balance read after claim currently terminally FAILs the
   job). Trade-off: convenience, but changes documented terminal
   behavior and needs an explicit owner decision and new states/tests.

Exact owner decision needed before any of these: which drill states
and evidence are acceptable, and whether pre-write failures should
requeue or stay terminal.

### Still blocked (in addition to the list above)

- Movement UNKNOWN and Plaid RESERVED/SUBMITTING have no resolution
  endpoint yet (option 1 above); DB locked/unavailable has no retry,
  outbox or structured 503 for DB errors, and SQLite lock contention
  can block up to 30s (local-dev only per README).
- Ledger-to-tracking agreement, snapshot-consistent pool reads,
  concurrent first migration, and Postgres race tests need a
  disposable Postgres run; SQLite does not prove them.
- Extra JSON fields are still ignored by the typed models (design
  decision), and invoice/customer pass-through fields beyond the
  validated ones still rely on Mercury validation.
- Not production ready: deployed sandbox drills, credentials in a
  host secret store, and explicit per-gate approvals remain pending.

## Deployment-ready structure — 2026-12-12 (local only)

No push, deployment, Render connection, provider call, real credential,
or gate change. Owner checklist: `DEPLOYMENT_CHECKLIST.md` (done locally,
Meg's participation in order, sandbox drills, production gates).

- Dockerfile: hash-locked requirements.lock, non-root, /health
  healthcheck, `exec uvicorn` for host stop signals, 0.0.0.0:$PORT.
- render.yaml sandbox-only, now with Mercury sandbox names (transfers
  false) and the hash lock; production template explicitly false for
  Injector automation and Plaid read-only, rate limit set.
- .env.example covers every code-read env name (tested), including
  sandbox aliases and the forbidden production Plaid secret name.
- Concurrent first boot serialized: Postgres advisory lock / SQLite
  immediate transaction in db.init_db and mercury.init_mercury_db;
  Postgres connect timeout added.
- .dockerignore/.gitignore exclude .env* except the example, DB/WAL/SHM,
  keys, PEMs. CI adds all money gates false and a Docker image build
  (disposable Postgres already present; first CI run is still the first
  real Postgres/Docker run, Docker is unavailable on this machine).
- tests/test_deployment_invariants.py (10 tests): gates default false,
  missing secrets fail closed, production refuses fake funding, env
  coverage, template separation, lockfile consistency, concurrent init.
- Verification: 273 passed, 1 skipped (Postgres), 1 deprecation warning;
  render.yaml, render.production.yaml and CI YAML parse; local smoke
  /health 200 gates false, unauthenticated 401, /ready 200, balances
  200, payout 403. Not deployed, not production ready.
