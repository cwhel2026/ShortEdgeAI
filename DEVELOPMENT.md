# Short Edge AI development checkpoint

Baseline: a1d3ce57562d9b2bd8ea39d17385b207c960984c. Main CI 47528054842 successful.
Paper-only execution is mandatory. No infrastructure purchase or live trading.

## Audit findings and programme checklist
- [ ] Durable research queue, leases, retries, style fairness, restart recovery.
- [ ] Bounded historical reads and measured thread/process replay benchmark.
- [ ] Historical candle gaps, progress and verified Bitunix boundary contract.
- [ ] Execution accounting: partial exits, concurrent writes, risk limits, lifecycle.
- [ ] Validation: independent windows, holdout isolation, minimum samples, uncertainty.
- [ ] AI: budget reservation, token accounting, bounded retries and memory retrieval.
- [ ] Feature availability/units, causal tests, independent scanners.
- [ ] Real-data dashboard, filters, queue, account histories and operations.
- [ ] Telegram commands and durable generation requests.
- [ ] Regression, PostgreSQL, UI, concurrency, performance and production verification.

## Baseline audit
Repository has 29 production Python modules, 13 small test files, no migrations,
no durable research jobs and a README with only a title. Baseline CI only runs
compileall and pytest on SQLite. Existing architecture is retained.

Confirmed by source inspection: PostgreSQL ordinary cursors materialize replay
results; thread replays recompute all features per candidate; manual generation
runs in an HTTP background task; no monetary budget exists; research_memory loads
all records before slicing; only full exits exist; no strategy lifecycle exists;
backfill only extends the oldest candle and misses internal gaps; screening limits
the universe to 30 markets; dashboard leaderboard uses per-strategy queries.
Historical trade feed lacks a verified unique exchange event identifier: reconnect
duplicates cannot be reliably deduplicated by price/time without dropping real trades.

Completion will be recorded with evidence; unchecked items are not operational claims.
