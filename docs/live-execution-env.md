# Live execution environment variables

Live order placement runs only when `LIVE_EXECUTION_WORKER_ENABLED=true` on a dedicated worker process (`python -m live_execution_worker`). Connect and configure never enable trading or the worker.

| Variable | Default | Purpose |
| --- | --- | --- |
| `LIVE_EXECUTION_GLOBAL_ENABLED` | off | Environment arm for platform live execution. Must be `true` before an operator can set `live_platform_config.global_enabled` via admin API. |
| `LIVE_ACTIVATION_PHRASE` | `ENABLE LIVE TRADING` | Exact phrase for admin global enable and optional `/activatelive <phrase>` (Telegram step 2 can use the confirm button instead). |
| `LIVE_EXECUTION_INTEGRATION_TEST_PASSED` | off | Readiness check: manual integration test completed. |
| `LIVE_EMERGENCY_MANAGEMENT_READY` | off | Readiness check: emergency cancel/flatten capability verified. |
| `LIVE_EXCHANGE_POLLER_ENABLED` | off | Run `python -m live_exchange_poller` to refresh `live_exchange_snapshots` (readiness account/position/order evidence). |
| `LIVE_EXCHANGE_POLL_INTERVAL` | `2` | Seconds between poller cycles. |
| `LIVE_CREDENTIAL_KEY` | required for connect | Fernet key for encrypted Bitunix API credentials. |

**Connect and configure never enable trading.** Per-user `execution_enabled` and `live_activation_at` live in `live_activation` and are set only after readiness is green and the operator confirms activation (API or Telegram).

## Worker handoff (P0-2)

| Variable | Default | Purpose |
| --- | --- | --- |
| `LIVE_EXECUTION_WORKER_ENABLED` | off | Start `python -m live_execution_worker` (Postgres advisory lock `824612064`). |
| `LIVE_EXECUTION_WORKER_INTERVAL` | `5` | Seconds between worker cycles. |
| `DASHBOARD_BASE_URL` | — | Optional; with `DASHBOARD_TOKEN`, poll `GET /live/admin/execution/worker-candidates` instead of DB-only candidate listing. |

The worker loads accounts where `worker_should_execute` is true, consumes new `research_positions` for each user’s bound `strategy_id`, reserves `order_intents`, places via `BitunixPrivateWrite`, reconciles with `live_reconciliation`, and verifies protection with `live_protection` / pending TP-SL REST checks. Telegram delivery uses `live_execution_notices` (🧾 exchange-confirmed; never labeled as shadow). Shadow signals remain in `live_shadow_signals`.