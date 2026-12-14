# Short Edge AI — production handover (forward research)

**Baseline:** `main` @ `9c11ddf` (PR #28 merged).  
**Railway project:** `69561be3-b6b2-43a1-9719-c71eb4f1a3e1`  
**Operator runbook:** [`railway-multi-worker-research.md`](railway-multi-worker-research.md)  
**Infrastructure UI:** `/research/infrastructure` (APIs Bearer-gated via `DASHBOARD_TOKEN`)

## Invariants (non-negotiable)

- Forward-only paper P&amp;L — **no** historical backtesting path for scale decisions.
- **No** fabricated trades; closes drive evolution and leaderboard.
- **Live execution disabled** (`execution_enabled: false` on health).
- Shadow/live preferences **do not** mutate research ledger balances.
- **No** Railway replica spend without Cal approval.

## Merged scalability PRs (#23–#28)

| PR | Topic | Role |
| --- | --- | --- |
| #23 | Routing index, capacity states, benchmarks | Frame-scoped eval |
| #24 | Symbol-partitioned Redis streams | Horizontal ingest |
| #25 | Partition leases, fencing, idempotent claims | Safe multi-worker |
| #26 | Indicator store, open-symbol priority, incremental stats | Hot-path perf |
| #27 | Infra dashboard, evolution profiles, account advisory locks | Ops visibility |
| #28 | Pipeline wiring tests, MFE/MAE excursions, paper regression, E2E bench | Production evidence |

## Test evidence

- **CI:** `python -m pytest -q` — **175** tests (local on production-handover branch).
- **Pipeline wiring:** `test_research_pipeline_wiring.py` — partitions, leases, indicators, route→pending→fill→close→evolution.
- **Paper regression:** `test_paper_accuracy_regression.py` — intrabar stop-first, signal clock, duplicates, restart, leaderboard=closed only.
- **Concurrent limits:** `test_research_account_guard.py` — parallel opens respect `daily_max` (sqlite in-process lock; Postgres uses `pg_advisory_xact_lock`).

## E2E benchmark tables (synthetic, sqlite, isolated from leaderboard)

Source: `tests/benchmark_pipeline_scale.py` — **not** a claim of production 10k **active** forward tests.

| Registered (n) | Symbols×ticks | Routed/tick (avg) | Events/s | p50 ms | p95 ms | Note |
| ---: | --- | ---: | ---: | ---: | ---: | --- |
| 100 | 80×120 | ~34 | ~92k | 0.01 | 0.01 | Single-process route+indicator |
| 10,000 | 80×120 | ~3,334 | ~988 | 0.94 | 1.52 | ~⅓ of catalog per 60s frame change |

**Honest sustainable `active_forward_test` count:** Architecture supports **10k registered** with explicit `awaiting_*` queues. **Sustained active forward tests** on one execution shard remain **~1–3k** until multi-shard Postgres/Redis soak proves indicator warmth, queue lag &lt;3s, and advisory-lock contention at target load. **Do not** market 10k active without fleet soak metrics.

## Account limits (per strategy `account_id`)

Enforced in `universal.open` inside a DB transaction with `research_account_limits.account_risk_snapshot` + `research_account_guard.lock_strategy_account_for_entry`:

- Balance, equity estimate, open margin, max exposure  
- `daily_max`, optional `daily_loss_pct`  
- `max_positions`, `risk_pct`, fees, daily realized  
- Platform: `RESEARCH_MAX_ACTIVE_FORWARD`, `research_capacity_state`

## Evolution (forward closes only)

- `research_evolution.py` — expectancy, PF, drawdown, win rate, frequency, regimes/sessions/symbols, MFE/MAE from `research_position_excursions`, confidence gates (`insufficient_sample`, `promotion_eligible`, …).  
- Architect reads `forward_evolution` + ancestry; mutations get **new** strategy id + paper account (`strategy_mutations`, `near_duplicate` rejection).

## Activation steps

1. Set env per runbook; confirm `execution_enabled: false`.  
2. Deploy web → feed → worker-0; open `/research/infrastructure`.  
3. Watch `queue_depth`, `oldest_event_age_s`, `throughput_eps` for 30 minutes.  
4. Scale workers only after Cal approval and dashboard headroom checks.  
5. Architect/scheduler optional for continuous discovery.

## Risks & limitations

- Single-process benchmarks **overstate** eval/s vs Redis+Postgres fleet.  
- SQLite dev uses thread locks; production limit correctness requires Postgres.  
- PG batch writer for hot `dynamic_pending` / clock flushes not yet deployed.  
- No automated Railway autoscaling.

## Integrity evidence pointers

- Routing invariants: `test_research_routing_integrity.py`  
- Lease/idempotency: `test_research_leases.py`  
- Live/paper isolation: `test_paper_research_integrity.py`, `test_live_signal_guard.py`

## 2026-12-14 verified production audit and current batch

**Audited production baseline:** `main` @ `ff62cb74f5e4a627b2abda8ebf398332e7cb66ed`
(PR #143). Railway reported all 13 services deployed successfully with no staged
changes. Deployment success was not treated as runtime health.

Verified runtime findings before this batch:

- 98 open research positions: 75 fresh marks and 23 stale/invalid marks.
- Bitunix indicator readiness: 1m 9.4%, 5m 10.1%, 15m 10.1%, 30m 0%.
- Shadow observer: 237 exact-tick comparisons; 214 base fills matched, 23 were
  outside the base tick model, one used different evidence and one was unavailable.
- Native processing p95 was roughly 1.9–2.7 seconds exchange-to-process during
  sampled windows. Internal read-to-process was usually below 100 ms p95; the
  collector/Redis path dominated end-to-end latency.
- Redis retained legacy history: 500,050 rows / about 39 MB. It is an archive,
  not live queue work. The live lane had no sustained unread or pending backlog.
- PostgreSQL: 5.1 GB database, 51.1 GB cumulative temp spill, 43.06% table cache
  hit, and a pump-radar candle query averaging 7.8 seconds across 2,910 calls.
- Redis: 128 MB dataset, no evictions, 98.55% cache hit. Oversized keys included
  the legacy history stream and completed-feature hashes.

Implementation batch in progress:

- Push pump-radar symbol filtering into SQL and use bounded exact-symbol queries,
  avoiding the whole-candle-table scan and its global sort.
- Stop repeating `ALTER TABLE` statements in the pump scanner hot loop.
- Stop provisioning a duplicate historical-candle index already covered by the
  primary key. The existing production duplicate has not been dropped yet.
- Move new indicator feature snapshots from one oversized Redis hash to bounded
  per-symbol TTL keys, with a read-only fallback to the preserved legacy hash.
- Label the legacy trade stream as a retained archive by default; replay now
  requires explicit `RESEARCH_HISTORY_REPLAY_ENABLED=true`.

Local regression evidence for this batch: `444 passed, 12 skipped`; skipped tests
require external PostgreSQL/integration services. No live settings, balances,
strategies, credentials, leverage, risk, execution permissions or orders changed.
An isolated SQLite query benchmark (1,000 symbols × 168 hourly bars) reduced the
pump candidate read from 168,000 to 4,200 rows and 221.31 ms to 2.71 ms (81.8×).
This is synthetic infrastructure evidence, not forward-trade evidence or a claim
of the same production speedup.

Next production gates:

1. CI and deployment must pass for this batch.
2. Re-measure pump query time/temp spill, event latency, stale marks and readiness.
3. Diagnose and repair stale open-position feeds before increasing the universe.
4. Only after runtime verification, remove redundant production indexes using a
   concurrent, reversible migration plan and continue Phase 1 reliability work.

Post-deployment observation: the #145 rollout showed the replacement execution
worker taking about 46 seconds to prewarm after it had acquired writer ownership.
The live lane remained durable, but queued observations were committed 20–36
seconds late and several exits were processed in a burst. The follow-up moves
read-only prewarm before topology, advisory and lease ownership. Railway overlap
must be at least 90 seconds for this worker so the incumbent can keep monitoring
positions until the warmed replacement reaches the ownership fence.

The follow-up deployment verified a same-second execution-worker handover: the
incumbent released partition 0 at 06:24:09 and the prepared replacement acquired
it at 06:24:09. The next health sample reported 83/83 open positions with fresh
marks (zero stale or missing), compared with 75/98 fresh at the initial audit.

Collector locality experiment (temporary and reverted): Europe-to-SFO Redis
cursor reads were about 145 ms p50 and pipeline writes about 146 ms p50, with
sampled p95 writes commonly 300-580 ms. Running the collector in SFO reduced
those stages to roughly 0.03/2 ms p50, but Binance REST returned HTTP 451 from
that region and the entry feed correctly failed over to MEXC. The collector was
returned to Europe and Binance was verified active again at 06:28:20. This is a
hard architecture constraint: exchange ingress and the SFO data/execution tier
must be separated or bridged; moving the combined collector is unsafe.

Collector rolling deployment also showed that the incoming process claimed the
entry session before candle cleanup and exposure discovery. That fenced the
incumbent several seconds before replacement exit monitoring started. The next
batch defers the claim until read-only startup preparation has completed, while
retaining the 90-second Railway overlap and 20-second drain settings.


## Phase 1 follow-up: active Bitunix candle scheduling

The production backfill service (incredible-surprise) was still walking the entire
alphabetical market list across seven frames serially. It has only DATABASE_URL
and BACKFILL_DAYS configured; no Redis dependency is introduced. The observed
06:37 readiness sample was Bitunix 1m 0/100, 5m 1/100, 15m 3/100 and 30m 0/40.

The proposed batch changes the existing single-writer downloader to deadline-based
active-market scheduling using open paper/research positions and recent persisted
market marks. One catalogue attempt is reserved after four consecutive active
attempts; unused active capacity is available to the catalogue. Universe and
active-set discovery refresh independently. Existing HTTP pacing and retry policy
are retained; historical pagination is limited to catalogue jobs. The existing
native LAST_PRICE validator is reused to reject conflicting duplicates and
wrong-price-type rows, and pagination stops if the cursor does not advance.

These are scheduling and validation changes, not proof of readiness improvement.
The serial request budget can still be insufficient for all one-minute deadlines;
exchange-invalid candles remain rejected. Verify CI, deployment, CANDLE SCHEDULER
attempt counts, gap recovery, indicator readiness, and paper exit health before
increasing capacity. No live/account settings or historical trade records change.


### Collector rollout regression discovered during verification

The 06:37 rollout exposed an ownership ping-pong: old collector superseded at
06:37:21, primary group teardown timed out at 06:37:31 (failure exit), old
deployment restarted and reclaimed the session, and replacement was superseded
at 06:37:38. Old deployment was then removed; no publications after 06:39.
The 06:41 sample had 83/83 stale marks. An in-place restart of the current
collector at 06:42:21 restored the session; Binance entry publication age was
0.11s at 06:43:16. No forced trade closes or fabricated data were applied.

The added fix checks ownership before hard-exiting on a bounded teardown timeout:
confirmed superseded collectors exit successfully, while current/unknown ownership
still causes failure for recovery. This addresses the observed failure-restart
race but does not itself prove every possible rolling handover safe. The outgoing
production binary is still unpatched at the next rollout; verify ownership,
publication and open-position marks after the overlap/drain period. Hold further
deployments if there is any unresolved collector outage.


### Phase 1: candle quality and bounded repeat recovery

PR #148 deployed as d27a1296 with 463 tests plus 3 benchmarks passing. All 11
application deployments succeeded; the old collector was removed at 06:47:45.
Collector overlap/draining was temporarily set to 0/0 and restored to 90/20.
At 06:48:12 the scheduler reported 60 active and 14 catalogue attempts in
one minute, with 1,639 invalid row observations (not unique candles).
At 06:49:12 it reported 60 active and 15 catalogue attempts, 1,654 invalid
observations. Bitunix 1m readiness remained 0/110. Paper exit marks at 06:48:42
were 71/84 fresh; Binance entry publication age at 06:49:15 was 0.05s.

The next batch preserves the strict LAST_PRICE acceptance rules while reporting
exclusive OHLCV failure reasons (zero/negative price, inverted range, low above
body, high below body, negative volume). It skips identical immediate gap
requests and caps extra gap recovery to one attempt per series per five minutes;
the normal latest-page fetch remains unaffected. Logs expose retry counts,
skipped attempts, recovered row counts and quality reasons. Existing historical
pagination remains available. Verify that the new diagnostics identify the
actual exchange failure mode, and compare request throughput and readiness
after deployment. No raw API sample was obtainable in this session, so the
precise data defect is not yet established. Remaining Binance exit-only stale
marks and open PR #144 still require a separate coverage audit.
