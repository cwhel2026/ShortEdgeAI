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

## Railway deployment (prep — do not auto-enable live trading)

Use **separate services** (or one-shot workers) sharing the same `DATABASE_URL` and `LIVE_CREDENTIAL_KEY` as the web/Telegram stack. Keep trading gates **off** in Railway until an operator deliberately arms them after deploy verification.

| Service | Start command | Enable when |
| --- | --- | --- |
| Exchange poller | `python -m live_exchange_poller` | `LIVE_EXCHANGE_POLLER_ENABLED=true` (safe; read-only) |
| Live execution worker | `python -m live_execution_worker` | `LIVE_EXECUTION_WORKER_ENABLED=true` only after global + per-user activation path tested |
| Telegram (existing) | `python -m telegram_bot` | Delivers `live_execution_notices` on its 60s loop; no extra env for fills |

**Shared (all live services):**

- `DATABASE_URL` — Postgres (required for poller lock `824612063`, worker lock `824612064`, journal)
- `LIVE_CREDENTIAL_KEY` — same Fernet key as connect flow

**Poller service env (recommended before first funded session):**

| Variable | Suggested deploy value |
| --- | --- |
| `LIVE_EXCHANGE_POLLER_ENABLED` | `true` |
| `LIVE_EXCHANGE_POLL_INTERVAL` | `2` |

**Worker service env — set only when arming real orders (coordinator sign-off):**

| Variable | Notes |
| --- | --- |
| `LIVE_EXECUTION_WORKER_ENABLED` | `true` to run placement loop |
| `LIVE_EXECUTION_WORKER_INTERVAL` | default `5` |
| `DASHBOARD_BASE_URL` | optional; site base URL for HTTP worker-candidates |
| `DASHBOARD_TOKEN` | optional; Bearer for admin candidate poll |

**Platform / readiness gates (not on credential save):**

| Variable | When to set |
| --- | --- |
| `LIVE_EXECUTION_GLOBAL_ENABLED` | `true` in Railway **only** when operators may toggle platform global via admin/Telegram path |
| `LIVE_EXECUTION_INTEGRATION_TEST_PASSED` | `true` after mocked or staged integration sign-off |
| `LIVE_EMERGENCY_MANAGEMENT_READY` | `true` after emergency cancel/flatten runbook verified |
| `LIVE_ACTIVATION_PHRASE` | keep default or set explicitly |

**Do not** set `LIVE_EXECUTION_WORKER_ENABLED=true` or `LIVE_EXECUTION_GLOBAL_ENABLED=true` on Railway during merge/deploy without explicit coordinator approval. Cal enables per-user live trading in Telegram (`/activatelive` / ✅ Enable live trading) only after readiness is green; that alone does not start the worker.

### Operator sequence (Cal — first funded live session)

1. Deploy PR #18 stack; start **poller** only; confirm `/exchangestatus` in Telegram shows fresh snapshots.
2. Connect Bitunix (website/Telegram connect flow) — does **not** trade.
3. `/select` strategy + set risk — shadow runs; same `strategy_id` binds the worker later.
4. `/readiness` — all green (integration/emergency env flags + poller evidence as implemented).
5. Coordinator sets `LIVE_EXECUTION_GLOBAL_ENABLED` and platform global enable; Cal taps **Enable live trading**.
6. Coordinator sets `LIVE_EXECUTION_WORKER_ENABLED=true` on the worker service; confirm single replica.
7. Funded session: new research entries for bound strategy → worker places → 🧾 Telegram notices + `/livefills`.

### Known follow-ups (honest production readiness)

- Poller snapshots default `reconciled=false` until journal-driven reconciliation (P0-3+); tests seed `reconciled=true`. Production may need reconciliation wiring before preflight passes without manual snapshot flags.
- REST TP/SL verification is best-effort; websocket `tpsl` channel is authoritative per Bitunix docs.
- Website live strategy picker still Telegram-first (`/select`).