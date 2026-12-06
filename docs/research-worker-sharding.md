# Research execution worker sharding

Forward paper execution can run as multiple Railway services reading partitioned Redis streams.

## Environment

| Variable | Default | Meaning |
| --- | --- | --- |
| `RESEARCH_EXECUTION_ROLE` | `single` | `shard` enables multi-worker mode when `RESEARCH_WORKER_COUNT>1` |
| `RESEARCH_WORKER_ID` | `0` | This replica index `0 .. WORKER_COUNT-1` |
| `RESEARCH_WORKER_COUNT` | `1` | Number of partitions (set on **feed** and **workers**) |

## Behaviour

- Producers (`market_feed`, `stream`) publish each trade to `shortedge:trades:p{N}` where `N = crc32(symbol) % WORKER_COUNT`.
- Consumers (`event_worker`) read `shortedge:trades:p{WORKER_ID}` with consumer group `execution-p{WORKER_ID}`.
- Postgres advisory lock `734820192 + WORKER_ID` (per shard); lock `734820191` when `WORKER_COUNT=1`.
- Redis heartbeat key `shortedge:research_worker:{WORKER_ID}` (90s TTL); surfaced via execution metrics `worker_shard`.

## Railway

Deploy `WORKER_COUNT` replicas of the execution worker service with distinct `RESEARCH_WORKER_ID` values. Do not increase resources without operator approval.