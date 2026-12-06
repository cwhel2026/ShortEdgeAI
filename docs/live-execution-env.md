# Live execution environment variables

Live order placement is **not** wired in this repository revision. These variables gate readiness, activation, and future workers only.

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

| Variable | Purpose |
| --- | --- |
| `LIVE_EXECUTION_WORKER_ENABLED` | _(planned)_ Start the live order worker process; not implemented in this PR. |

The worker should poll `GET /live/admin/execution/worker-candidates` (Bearer `DASHBOARD_TOKEN`) for accounts where `worker_should_execute` is true, then load `strategy_id` and `risk_settings` from each profile. Shadow signals remain in `live_shadow_signals`; exchange-confirmed fills will use `order_intents` + exchange APIs once P0-2 lands.