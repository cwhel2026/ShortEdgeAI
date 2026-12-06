# Short Edge AI — production handover (forward research)

**Baseline:** `main` @ `7e1fcfa` + PR #28 (production readiness).  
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