# Railway multi-worker forward research (runbook)

**Project ID:** `69561be3-b6b2-43a1-9719-c71eb4f1a3e1`  
**Scope:** Forward paper research only. Live Bitunix execution stays disabled.  
**Spend:** Do **not** add replicas or upgrade tiers without Cal approval. Costs below are **estimates** only.

## Service roles

| Service | Process | Purpose |
| --- | --- | --- |
| `web` | `uvicorn app:app --host 0.0.0.0 --port $PORT` | Dashboard, `/research/infrastructure`, APIs |
| `market-feed` | `python market_feed.py` (or `stream.py` legacy) | Public tape → Redis |
| `event-worker-N` | `python event_worker.py` | Paper execution consumer (one shard per replica) |
| `architect` | `python scheduler.py` | Daily forward hypothesis generation + admission |
| `telegram` | `python telegram_bot.py` | Alerts (optional) |

## Event worker sharding (N replicas)

Each shard must have a **unique** `RESEARCH_WORKER_ID` in `0 .. RESEARCH_WORKER_COUNT-1`.

```bash
# Example: shard 2 of 4
RESEARCH_EXECUTION_ROLE=shard
RESEARCH_WORKER_COUNT=4
RESEARCH_WORKER_ID=2
RESEARCH_WORKER_INSTANCE_ID=event-worker-2   # optional, for leases
DATABASE_URL=...
REDIS_URL=...
```

Shared on **all** feed + worker services:

```bash
RESEARCH_WORKER_COUNT=4
```

Producers route trades to `shortedge:trades:p{partition}`; consumers read `shortedge:trades:p{RESEARCH_WORKER_ID}`.

See also [`research-worker-sharding.md`](research-worker-sharding.md).

## Required environment variables

| Variable | Services | Notes |
| --- | --- | --- |
| `DATABASE_URL` | All | Shared Postgres |
| `REDIS_URL` | Feed + workers | Streams + heartbeats |
| `DASHBOARD_TOKEN` | Web + API clients | Bearer auth for `/system/*`; `/research/infrastructure` HTML shell is public but data APIs require this token in the browser session |
| `RESEARCH_MAX_ACTIVE_FORWARD` | Workers + architect path | Default `10000`; capacity queue |
| `RESEARCH_LEASE_TTL_SECONDS` | Workers | Default `45`; partition failover |
| `RESEARCH_WORKER_COUNT` / `RESEARCH_WORKER_ID` | Feed + workers | Must match fleet size |
| `OPENAI_API_KEY` / `STRATEGY_MODEL` | Architect | Generation only |

**Not used for live trading:** `execution_enabled` remains false everywhere.

## Account limits (per strategy vs platform)

| Layer | What |
| --- | --- |
| **Per strategy account** (`account_id` = strategy id) | `balance`, `equity_estimate`, `daily_max`, optional `daily_loss_pct`, `max_positions`, `risk_pct`, margin/exposure, fees, daily realized — enforced in `universal.open` with **`pg_advisory_xact_lock` per account** (sqlite dev uses in-process locks for tests) |
| **Platform** | `RESEARCH_MAX_ACTIVE_FORWARD`, `research_capacity_state` (`active_forward_test`, `awaiting_capacity`, `awaiting_indicators`) |

## Sizing toward 10k **active** forward tests

| Milestone | Active forward (goal) | Suggested `RESEARCH_WORKER_COUNT` | Notes |
| --- | ---: | ---: | --- |
| Baseline | 500–1,500 | 1 | Current single-consumer path |
| Scale-out | 1,500–4,000 | 2–4 | Partition streams + leases |
| High | 4,000–10,000 | 4–8 | Requires soak validation; indicator store warm |

Routing evaluates ~⅓ of registered strategies per bar frame (not all 10k every tick). Measure `/system/research-infrastructure` queue lag and `throughput_eps` before adding shards.

## Resource tiers (estimates — verify in Railway dashboard)

| Service | Starter (est.) | Scale note |
| --- | ---: | --- |
| Web | ~$5–7/mo | Single replica |
| Feed | ~$7–12/mo | CPU for WS fan-in |
| Event worker ×1 | ~$7–15/mo | Bound by DB + Redis |
| Event worker ×4 extra | +~$28–60/mo | **Requires Cal approval** |
| Postgres | plan-dependent | Shared writer |
| Redis | plan-dependent | Stream memory grows with lag |

**Example mid-scale (1 web + 1 feed + 4 workers):** ~**$45–90/mo** estimated compute excluding DB/Redis plans — label as estimate only.

## Health checks

- `GET /health` — `execution_enabled: false`
- `GET /system/research-capacity` (Bearer token)
- `GET /system/research-infrastructure` (Bearer token)
- UI: `/research/infrastructure` (token in session)

## Deploy order (greenfield)

1. **Postgres + Redis** — shared `DATABASE_URL`, `REDIS_URL` on all services.  
2. **`web`** — verify `GET /health` (`execution_enabled: false`).  
3. **`market-feed`** — confirm Redis stream depth grows (`shortedge:trades:p*`).  
4. **`event-worker-0`** — single shard (`RESEARCH_WORKER_COUNT=1`, `RESEARCH_WORKER_ID=0`); soak 30m.  
5. **`architect`** — optional daily generation (`scheduler.py`).  
6. **Scale workers** — only after Cal approval; add `event-worker-1..N` with matching env.

## Single → multi-worker migration

**Engine V2 safety gate:** deploy the topology-lock-aware worker in single mode before any scale-out. The session topology lock prevents updated writers with different worker counts running concurrently, including two incompatible sharded configurations. It cannot fence legacy versions that do not acquire the count lock, nor prove matching producer routing. Do not change shard counts in a rolling deployment. Stop admission, reconcile every open position and pending intent, verify live streams and pending consumer deliveries have drained (retained history is not a live backlog), coordinate producer routing and all worker counts, then validate leases and fresh marks before resuming entries. Any outage or unobserved tick range must be recorded as a coverage gap, not reconstructed as a fill. The shadow monitor is diagnostic only; it cannot cover a writer outage.

1. Drain: stop feed, wait until all worker queues `XLEN` → 0.  
2. Bump `RESEARCH_WORKER_COUNT` on feed **and** every worker.  
3. Deploy workers `0 .. N-1` each with unique `RESEARCH_WORKER_ID`.  
4. Restart feed (partitioned routing).  
5. Verify `partition_leases` + heartbeats on `/system/research-infrastructure`.

## Drain / recover

| Scenario | Action |
| --- | --- |
| Stuck queue | Identify shard with high `queue_depth`; check lease holder + logs (`Partition lease renew failed`). |
| Worker crash | Lease TTL expires; another shard holder may acquire (`RESEARCH_LEASE_TTL_SECONDS`, default 45s). |
| Indicator cold start | Expect `awaiting_indicators` rows until `research_indicator_state` warms; open symbols prioritized in `event_worker`. |
| Rollback | Set `RESEARCH_WORKER_COUNT=1`, redeploy single worker, drain extra streams — **do not** downgrade Postgres schema. |

## Health curls (replace token)

```bash
curl -sS "$WEB_URL/health" | jq .
curl -sS -H "Authorization: Bearer $DASHBOARD_TOKEN" "$WEB_URL/system/research-capacity" | jq .
curl -sS -H "Authorization: Bearer $DASHBOARD_TOKEN" "$WEB_URL/system/research-infrastructure" | jq .
```

## Deploy checklist

1. Set `RESEARCH_WORKER_COUNT` on feed and all worker replicas.  
2. Assign unique `RESEARCH_WORKER_ID` per worker service.  
3. Single Postgres; do not run multiple writers on SQLite.  
4. Confirm partition heartbeats in infrastructure dashboard.  
5. Watch `queue_depth` and `oldest_event_age_s` for 30 minutes after deploy.

## Recommended Railway service names

| Railway service name | Start command |
| --- | --- |
| `shortedge-web` | `uvicorn app:app --host 0.0.0.0 --port $PORT` |
| `shortedge-feed` | `python market_feed.py` |
| `shortedge-event-worker-0` | `python event_worker.py` |
| `shortedge-event-worker-1` | `python event_worker.py` |
| `shortedge-architect` | `python scheduler.py` |