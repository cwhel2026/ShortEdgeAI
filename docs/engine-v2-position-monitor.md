# Engine V2 paper position monitor

## Deployment boundary

The existing paper execution worker remains the sole ledger writer. This
service is read-only and cannot open, close or modify positions, submit
exchange orders, change accounts, or act as an automatic failover. Its
independent trigger predictions are not paper fills or backtests.

After the parent Engine V2 foundation and this change pass integrated CI:
1. Deploy the same tested commit to existing market-data producers.
2. Set `PAPER_POSITION_SHADOW_MIRROR=true` on the actual Binance/MEXC
   market-feed and Bitunix stream producer services only. This feature is off
   by default; verify the producer service start commands before applying.
3. Deploy a separate private Railway service from the same repository with
   start command `python -m paper_position_monitor`, using only existing
   DATABASE_URL and REDIS_URL references. No exchange API keys, public
   domains, or live trading variables are needed. Co-locate it with the
   current PostgreSQL and Redis region for the initial measurement.
4. Verify PAPER SHADOW HEALTH logs, fresh Redis health (45-second TTL),
   candidates and comparisons. Confirm the primary consumer has no increased
   backlog or missing evidence.

The Redis observation stream uses approximate MAXLEN 100000, and the service
starts from the current end, not from old retained ticks. The existing
Binance cursor deduplication happens before mirroring; native/MEXC coverage
does not establish globally contiguous exchange sequence IDs. Mirror errors
are counted; the original event delivery stays authoritative.

## Measurement and cutover gates

Compare same-observation counts, no-shadow-trigger counts and discrepancies
against the paper ledger. Include periods with trailing stops, breakeven,
simulated liquidation, feed reconnects, burst load, and worker restarts.
Position snapshots are sampled every 500 ms; a two-second reconciliation drain
allows delayed events up to the recorded exit timestamp. An observed match is
not independent verification of executable depth or price. A missed shadow
trigger is diagnostic, not permission to reconstruct a fill.

Before authorising an active writer, implement a fenced, atomic per-symbol
ownership handoff at a durable stream watermark, position-state transfer
including trailing stop revisions, gap reconciliation, idempotent exit
transactions, and verified failback. Benchmark under overload and crashes.
Require no unexplained discrepancies, measured latency percentiles, and
production-like concurrent-account tests. Do not enable active mode on this
release: it intentionally does not exist.

Rollback: stop the observer and unset the producer mirror flag. Primary paper
execution never transfers ownership in this release.

## Ownership fence foundation

The new research_exit_ownership table is empty in normal production. Missing rows mean research epoch zero. The close and trailing-stop paths check the fence under the same position row lock (PostgreSQL). Reserved nonzero epochs and independent owners deliberately reject the old writer; there is no production transition API and no independent write path. Do not populate this table manually: that could leave a position without a writer. Future handoff must coordinate both consumers at a verified common event watermark and atomically transfer protection state, excursion coverage and ownership. A future failback must use a new epoch rather than resetting the fence. Mixed-version deploys cannot enforce the fence until all legacy writers run fence-aware code.

## Common event watermark diagnostics

Mirrored events carry primary_stream and primary_event_id from the original XADD result. The research worker publishes the maximum event ID of its latest durably processed live batch in the ACK transaction; this can move backwards during replay and is not proof of uninterrupted coverage. The shadow monitor reports its highest linked observed ID per primary stream, unlinked and nonmonotonic counts. An ahead/equal observation does not prove that protection state, exchange sequences or all prior events are correct. No transfer API or independent writer is enabled. Before handover, require durable per-position replay/coverage verification, explicit quiescence, fencing on all state mutations and recovery tests; do not use diagnostic watermarks as authorization.

## Experimental independent consumer

The library `independent_paper_execution.consume_tick` has no runnable service or production handoff API. It operates only on an explicitly provisioned independent position and checkpoint, with matching epoch, primary stream, monotonically increasing stream ID and next contiguous Binance aggregate ID. The position row is locked while the modeled protection change or exit, excursion, ledger/balance/evidence/statistics and checkpoint commit. A failed check or transaction cannot advance the checkpoint. Native accounts, other venues and stale ticks are deliberately excluded. Disposable tests provision the fence and checkpoint manually; never do this in production. Before any actual rollout, implement verified quiescence, producer/consumer delivery continuity, epoch-aware failback, crash recovery and routing/mark state synchronization. Legacy worker remains the sole production writer and the shadow service remains read-only.
