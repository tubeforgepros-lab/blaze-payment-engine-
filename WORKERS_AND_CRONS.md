# ACH aggregator on top: one locked cycle, everything else classified

Inventory of every worker, cron/timer template, background loop, CLI
`--once`/`--interval`, and operator run-once trigger in this repo, and
the one safe way to schedule them. Nothing here is deployed, enabled,
purchased, or scheduled. Defaults stay off, production caps stay $1,
and enabling anything below needs Meg's separate explicit approval
naming the exact step.

The honest meaning of "use all workers or cronjobs to facilitate pull
seeding or Injector fiat liveliness": every relevant worker runs, but
**in one locked sequence under one scheduler**, never as independent
crons racing each other. The hierarchy is: cron/timer -> **ACH
aggregator** (`worker_aggregator.py`, the top entry point, one lock;
the file keeps its name) -> Plaid Auth/Balance + ACH pull/settlement
reconciliation (`plaid_auth_funding.py`, off and client-less) -> pool
reconciliation -> Injector pool seeding -> payer injector
(default-off outbound) -> rules -> transfer worker
-> audit, with liveliness reading the audit afterwards. On top means
orchestration only, never a bypass: every gate, $1 cap, idempotency
key and reconciliation block is enforced inside its owning stage.
Today "pull" that can actually run is still Mercury **reads** (the
Injector polling enrolled accounts): Mercury has no external-bank
ACH-debit pull here, Plaid Auth/Balance move no money, and no approved
ACH originator exists in this repo, so the ACH stage is a disabled
adapter (see PLAID_AUTH_AGGREGATOR.md) and money is pushed in by a
bank or payer. No schedule creates dollars. "Seeding" is only the Injector's idempotent
pool credit keyed by the settled Mercury transaction ID
(`mercury_injections.transaction_id` is the primary key), so re-polling
never double-counts and a manual/simulated seed never funds.

## The one sequence

`python worker_aggregator.py --once` (`WORKER_AGGREGATOR_ENABLED=false`
by default; disabled = no lock, no stage, no audit) is the only
scheduled live-money entry point. One enabled cycle, under one
cross-process lock, in this exact order:

1. **Plaid Auth/Balance + ACH funding** — `plaid_auth_funding.run_cycle`,
   OFF by default (`PLAID_AUTH_FUNDING_ENABLED=false`: skipped, no
   provider call, no database touch). Auth verifies, Balance reads,
   neither moves money; the only ACH pull path is an approved
   originator (Plaid Transfer or a contracted ACH originator), absent
   here, so enabled-but-unwired is blocked/`originator_missing`, and a
   returned/NSF ACH or anomaly blocks the money stages. It records
   settled evidence and links hashed refs only; step 3's Injector
   seeds, once, from the real settled Mercury deposit.
2. **Pool reconciliation** — `pool_reconciliation.reconcile_pool`:
   Mercury evidence vs the pool; a missing settled seed is backfilled
   only through the Injector's once-only credit authority, everything
   else is flagged. Blocking findings (mismatches, UNKNOWN, SUBMITTING
   of any age, truncation, duplicates, anything unrecognised —
   `money_safety.py`) stop the money stages for the whole cycle.
3. **Injector pull** — `injector.run_once(evaluate_automation=False)`:
   read-only Mercury polling of every enrolled account, idempotent
   pool seeding by settled Mercury transaction ID, external outflows
   and reversals recorded once, deposit intents settled only by real
   settled deposits. Automation is deliberately not evaluated inside
   it, so step 5 is the one evaluation.
4. **Payer injector** — `payer_injector.run_cycle`, OFF by default
   (skipped, no database/provider touch). Default-off outbound
   authority over settled Injector-held money only, same-cycle evidence
   rechecked, sync-only when blocked, one new action at most; no live
   ACH client is wired, so ACH credit blocks as `originator_missing`.
   See PAYER_INJECTOR.md.
5. **Scoped rule evaluation** — `injector_automation.evaluate` scoped
   to the pool rule, on this cycle's reconciliation report. Honours
   `INJECTOR_AUTOMATION_ENABLED` (false), the rule's own enabled flag,
   rail gates and $1 caps. Queues at most through the existing local
   job/hold path; makes no provider write.
6. **Internal transfer worker** — `mercury_worker.run_once` handed
   step 3's summary, the reconciliation report, the pool rule and
   the payer stage's exact validated keys (one job total), so
   no second Injector/automation pass runs inside it. Sweeps open
   internal jobs with the bounded read-only polling in
   `reconciliation_loop.py`, honours `MERCURY_TRANSFERS_ENABLED`
   (false) and every cap/enrollment/real-balance/pool check, sends at
   most the one job it would have sent anyway. UNKNOWN is manual-only.
7. **Audit, then liveliness** — one `worker_aggregator_cycle` audit row
   (counts, statuses, hashed refs only). `python liveliness.py` later
   reads that row and the local database only; it runs no cycle.

## Inventory

Classification: **In cycle** = runs inside the sequence above;
**Read-only** = diagnostic/liveliness, schedules nothing and moves
nothing; **Excluded** = deliberately never scheduled for live money,
with why. Operator endpoints all require the operator key.

| Thing | Trigger(s) | Class | Notes |
|---|---|---|---|
| ACH aggregator (`worker_aggregator.py`, top entry) | CLI `--once`, `--interval` (default `WORKER_AGGREGATOR_INTERVAL_SECONDS=300`, min 30) | In cycle (orchestrator) | Default off, production only, CLI only (no HTTP surface). `--once` is what a cron/timer calls; `--interval` is the always-on alternative — pick one scheduler, never both. |
| `plaid_auth_funding.py` | function only, no CLI/endpoint/loop | In cycle (step 1, off by default) | Plaid Auth/Balance + approved-ACH-originator adapter, mocks only, no live client or NACHA files. Enabled without an approved originator blocks money; never seeds. See PLAID_AUTH_AGGREGATOR.md. |
| `pool_reconciliation.reconcile_pool` | function; `POST /v1/mercury/injector/pool-reconciliation/run-once` | In cycle (step 2); endpoint manual only | No CLI/loop of its own. Sends, resends, approves and enables nothing. |
| `injector.py` | CLI `--once`, `--interval 300` (`run_forever`); `POST /v1/mercury/injector/run-once` | In cycle (step 3, automation off inside); direct CLI/endpoint **excluded from scheduling** | Run directly it evaluates automation by default, unscoped and without this cycle's reconciliation gate — that is exactly the independent cron the aggregator supersedes. Manual diagnostic only. |
| `payer_injector.py` | function only, no CLI/endpoint/loop | In cycle (step 4, off by default) | Settled-held outbound authority; internal jobs via the existing worker, ACH credit injectable-mock only, no live client. See PAYER_INJECTOR.md. |
| `injector_automation.py` | CLI `--once`, `--interval 300`; `POST /v1/mercury/injector/automation/run-once` | In cycle (step 5, `evaluate` scoped); direct `cycle()` **excluded from scheduling** | The direct cycle does its own Injector reads + rules + worker; scheduling it beside the aggregator would be a second, differently gated money path. |
| `mercury_worker.py` | CLI `--once`, `--interval 30`; `POST /v1/mercury/worker/run-once` | In cycle (step 6, handed the same-cycle summaries); direct loop **excluded from scheduling** | Run directly it injects first itself; still gated, but it is not the reconciled, scoped sequence, so it is a manual drill/diagnostic, not a cron. |
| `reconciliation_loop.py` | library only (`poll_pending`) | In cycle (inside step 6) | Bounded backoff **reads**; no writes, no schedule, settles nothing by itself. |
| Deposit intents (`deposit_intents.py`) | operator CRUD endpoints | In cycle (settled inside step 3) | Orders, never money; only a real settled Mercury deposit settles one, exactly once. No loop. |
| `liveliness.py` | CLI `python liveliness.py [--stale-after-seconds N]` | Read-only | Local audit/DB only, no provider call, no writes. See below. |
| `mercury_worker.reconcile` / `reconciliation_status` | `POST /v1/mercury/reconciliation/sync`, `GET /v1/mercury/reconciliation` | Read-only, excluded from the cycle | The sync sweep also polls external **movement orders**, which are out of the aggregator's internal-transfer scope. Zero writes; operator diagnostic, not a schedule. Status makes no provider call. |
| Single-item syncs | `POST /v1/mercury/transfers/{key}/sync`, `POST /v1/mercury/movements/{key}/sync` | Read-only | One bounded Mercury read poll; creates and retries nothing. UNKNOWN resolution (`resolve-unknown`) is a manual, confirm=true drill, never automated. |
| `integration_loop.py` | `GET .../integration-loop/status`, `POST .../integration-loop/run-once` | Read-only, excluded from the cycle | Verification/bookkeeping: Plaid eyes (if gated on) → notices → Injector → journal → receipts. Moves no money and evaluates no rules, but it would duplicate the Injector read and add Plaid to the money cycle, so it stays an operator check. Status is local-only. |
| Fiat proof, dual ledger, journal/receipts, pool/health/audit/status endpoints (`fiat_proof.py`, `dual_ledger.py`, `ryan_structure.py`, server GETs) | operator GETs | Read-only | Reports only (fiat proof does one Mercury GET); no loop, no gate/rule/rail change, tokens are never fiat. |
| `check_balances.py` | CLI | Read-only | Prints ledger balances from the configured DB. |
| Webhook receivers | `POST /v1/mercury/webhooks/receiver`, `POST /v1/stripe/webhooks/receiver` | Excluded (not a scheduler) | Off by default (404/gated). A signed notice is "look now" evidence only; it credits nothing and must never be wired to run a money cycle by itself. |
| `movements.py` external rails | `POST /v1/mercury/movements/run-once`, `.../{key}/execute`, approve/cancel | **Excluded** | ACH, domestic/international wire, RTP, check and approval rails: every gate false, $1 caps, owner + Mercury licensing decision. Automation never approves or executes an external order, and no cron may call run-once/execute. |
| `mercury_services.py` recipients/invoices | operator endpoints | **Excluded** | `RECIPIENTS_ENABLED`/`INVOICES_ENABLED` false. No loop; an invoice or webhook never credits the ledger. |
| `stripe_depositor.py` | deposits/sync/manual-payout/`POST /v1/stripe/depositor/reconcile` | **Excluded** | Off by default, test env. Collection/payout tracking only; the Injector seeing settled Mercury money remains the sole credit. No cron. |
| `plaid_readonly.py` | status/accounts/balances/source-check endpoints | **Excluded** from the cycle | Off by default; masked balance eyes only, credits nothing. A balance is information, not money. |
| Plaid sandbox payouts (`tasks.py`, `reconciliation.py`) | `POST /v1/payouts`, `.../sync`, `POST /v1/reconciliation/sync`, sandbox setup/fund/simulate | **Excluded** | Sandbox-only fake money, refused in production. Never scheduled anywhere near live money. |
| `fund_sandbox.py` | CLI | **Excluded** | Explicit fake sandbox funding; refuses non-sandbox. |
| `init_ledgers.py` | CLI | **Excluded** | One-time schema/zero-balance setup; seeds no money, not a worker. |
| `test_pipeline.py` | — | **Excluded** | Disabled legacy stub. |
| Web service | `uvicorn server:app` (both Render yamls, Dockerfile) | Read-only w.r.t. scheduling | No startup task, background task, thread or in-process scheduler exists in `server.py` — verified by grep; cycles happen only when an external scheduler or operator calls one. |
| Docker `HEALTHCHECK` | every 30s, `GET /health` | Read-only | Cheap public check; `/ready` is the authenticated DB check. Neither runs a cycle. |
| `render.yaml` | sandbox web service | **Excluded** | No cron/worker at all; never put production secrets in it. |
| `render.production.yaml` | web template + **commented** aggregator cron | In cycle (template, disabled) | The old independent Injector cron/worker options are removed and marked superseded. The only commented schedule is `worker_aggregator.py --once` every 15 minutes with `WORKER_AGGREGATOR_ENABLED=false`. No active cron in the file. |
| `deploy/digitalocean/` systemd service + timer | template files | In cycle (template, disabled) | `worker_aggregator.py --once` only; see below. |
| `.github/workflows/tests.yml` | push / pull request | Read-only (CI) | Mock-only suite, all gates false, no `schedule:` trigger, nothing deployed. |

No other loops exist: `while True` / `time.sleep` / `argparse` appear
only in `injector.py`, `injector_automation.py`, `mercury_worker.py`,
`reconciliation_loop.py` (bounded reads), `worker_aggregator.py`, and
`liveliness.py` (argparse only, no loop). There is no Celery,
APScheduler, thread, or `asyncio` background task in the repo.

## Liveliness check

```bash
python liveliness.py                       # JSON; 0 live, 1 stale/blocked, 2 error
python liveliness.py --stale-after-seconds 3600
```

Local database/audit only — no Mercury/Stripe/Plaid call, no cycle, no
write (Postgres read-only transaction; SQLite `mode=ro`, and production
without `DATABASE_URL` fails closed exactly like `db.get_conn`). It
reports the last `worker_aggregator_cycle` audit row (whitelisted
count/status fields, age), SUBMITTING/UNKNOWN counts in
`mercury_transfer_jobs` and `movement_orders`, gates as booleans and
caps as integer cents (no secret, account reference, or database URL;
the database is `configured: true/false` only), and stale detection:
never ran, or last cycle older than `LIVELINESS_STALE_AFTER_SECONDS`
(default 900). "Live" requires the aggregator switch on, a recent `ok`
cycle, and zero SUBMITTING/UNKNOWN rows. Money gates are reported, not
required — a read-only `ok` cycle with transfers and automation off is
live, which is the state to prove first. CLI only, deliberately no
server endpoint. An alert may run this check; an alert must never
"fix" staleness by enabling a gate or firing a money cycle on its own.

## DigitalOcean systemd timer (install disabled)

Templates: `deploy/digitalocean/blaze-worker-aggregator.service` and
`.timer`. This section is instructions for an approved future setup;
nothing here has been run on any droplet, and no droplet is created,
changed, or paid for by this repo.

Assumed layout (adjust paths in the unit if the approved setup differs):
code at `/opt/blaze`, venv at `/opt/blaze/.venv`, unprivileged `blaze`
user, operator-created `/etc/blaze/worker-aggregator.env` (root-owned,
mode `0600`; names from `.env.example`, values only on the droplet,
`WORKER_AGGREGATOR_ENABLED=false`, automation/transfers/external rails
false, $1 caps, production `DATABASE_URL` required — no SQLite).

Install **disabled** (this schedules nothing):

```bash
sudo install -m 0644 deploy/digitalocean/blaze-worker-aggregator.service /etc/systemd/system/
sudo install -m 0644 deploy/digitalocean/blaze-worker-aggregator.timer /etc/systemd/system/
sudo systemctl daemon-reload
systemctl is-enabled blaze-worker-aggregator.timer   # expect: disabled
systemctl is-active  blaze-worker-aggregator.timer   # expect: inactive
python liveliness.py; echo "exit=$?"                 # expect blocked/never_ran, exit 1
```

The timer is `OnCalendar=*:0/15`, `Persistent=false` on purpose: a
droplet that was off must not fire a catch-up money cycle at boot.
The service is `Type=oneshot`, has no `[Install]` section, and runs
only `worker_aggregator.py --once` — never an Injector, worker, or
automation stage directly, and never a second timer for one.

**Enabling is a separate, explicit approval.** Only after Meg approves
the exact step (funded, reconciled, caps and gates named): set
`WORKER_AGGREGATOR_ENABLED=true` in the droplet env file (this alone
enables no gate under it), then
`sudo systemctl enable --now blaze-worker-aggregator.timer`, then prove
it with `python liveliness.py` (exit 0 only after a recent `ok` cycle)
and `systemctl list-timers blaze-worker-aggregator.timer`. Turning on
automation, a rule, or transfers are further separate approvals, each
named. To stop scheduling at any time:
`sudo systemctl disable --now blaze-worker-aggregator.timer` and/or set
`WORKER_AGGREGATOR_ENABLED=false` — either alone stops every cycle.

Render is the alternative, not an addition: uncommenting the aggregator
cron in `render.production.yaml` and enabling the systemd timer would
be two schedulers for one cycle (the lock makes overlaps skip, but pay
for and reason about exactly one).
