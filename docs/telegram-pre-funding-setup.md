# Telegram pre-funding setup (Cal)

Use this sequence **before** depositing USDT on Bitunix. Saving credentials and configuring strategy/risk **does not** enable live orders.

## Prerequisites (Railway)

- `DATABASE_URL` and `LIVE_CREDENTIAL_KEY` on web, Telegram, poller, and live execution worker services.
- **Exchange poller:** `LIVE_EXCHANGE_POLLER_ENABLED=true`, start command `python -m live_exchange_poller`.
- **Live execution worker:** start command `python -m live_execution_worker`, `LIVE_EXECUTION_WORKER_ENABLED` **unset or false** (process idles with heartbeat; Railway stays healthy).
- Do **not** set `LIVE_EXECUTION_GLOBAL_ENABLED=true` until coordinator sign-off.

## Telegram steps (private chat with the bot)

1. **Enroll** — `/join <invite>` if not already a member.
2. **Connect Bitunix** — tap **🔗 Connect account**, open the HTTPS link, paste API key/secret. Key needs futures read (and later trade) permissions; IP allowlist must include Railway egress.
3. **Verify balance** — **💳 Check balance** (auth check only; orders still disabled).
4. **Select strategy** — **🎯 Select live strategy**, tap a **Strategy ID** row, then walk the interactive wizard (capital, risk %, leverage, max positions, daily loss %). Confirm with **✅ Save strategy settings**.
5. **Shadow monitoring** — **👻 Shadow signals** shows hypothetical sizing (not exchange fills). Labels clearly separate shadow from live.
6. **Exchange poll** — **📈 Exchange status** shows Bitunix-polled balance, positions, journal reconciliation flags. Requires poller service running.
7. **Readiness** — **📊 Readiness review** aggregates auth, snapshots, journal, worker heartbeat, and env flags. Fix anything red before activation.
8. **Account status** — **👤 Account status** shows credentials, verification, global/account flags (all should show trading off pre-funding).
9. **Do not** tap **✅ Enable live trading** until funded session is approved, readiness is green, and coordinator has armed platform globals + worker.

## After deposit (coordinator-led — not in this doc)

- Coordinator sets platform `LIVE_EXECUTION_GLOBAL_ENABLED` and related env gates.
- Operator completes **✅ Enable live trading** when readiness allows.
- Coordinator sets `LIVE_EXECUTION_WORKER_ENABLED=true` on the worker service only.
- Monitor **🧾 Live fills (exchange)** and **📈 Exchange status** during the first session.

## Labels cheat sheet

| UI | Meaning |
| --- | --- |
| 👻 Shadow signals | Hypothetical research-linked previews |
| 📈 Exchange status | Bitunix REST poll (read-only) |
| 🧾 Live fills | Exchange-confirmed journal path (worker required) |
| 📊 Readiness | Gates before activation |