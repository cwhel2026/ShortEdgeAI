"""Live Bitunix execution worker. Off by default; never enabled on credential save."""
import json
import logging
import os
import time

from dry_run import execution_preview
from dry_run_worker import fetch_contracts, fetch_quote, risk_usage
from live_exchange_poller import ensure_schema as ensure_poller_schema, load_snapshot, preflight_state
from live_exchange_private import BitunixPrivateWrite
from live_execution_guard import client_order_id, preflight
from live_execution_profile import list_worker_candidates, execution_profile
from live_order_lifecycle import OrderJournal
from live_protection import verify_protection
from live_reconciliation import parse_position_quantity
from live_reconciliation import reconcile

log = logging.getLogger(__name__)

ADVISORY_LOCK = 824612064
DEFAULT_INTERVAL = 5.0
# Keep a generous handoff window. Journal reservation and the signal-id
# uniqueness constraint make this idempotent while preventing missed entries
# during worker/API/database scheduling gaps.
ENTRY_LOOKBACK = 600.0
TRIGGER_SOURCE = "bitunix_rest"


def worker_enabled():
    return os.environ.get("LIVE_EXECUTION_WORKER_ENABLED", "").strip().lower() in (
        "1",
        "true",
        "yes",
        "on",
    )


def ensure_schema(db):
    ensure_poller_schema(db)
    from db_indexes import ensure_indexes

    ensure_indexes(db)
    if hasattr(db, "conn"):
        db.execute(
            """CREATE TABLE IF NOT EXISTS live_execution_notices(
            id BIGSERIAL PRIMARY KEY,
            telegram_id TEXT NOT NULL,
            created_ts DOUBLE PRECISION NOT NULL,
            kind TEXT NOT NULL,
            body TEXT NOT NULL,
            delivered_ts DOUBLE PRECISION)"""
        )
    else:
        db.execute(
            """CREATE TABLE IF NOT EXISTS live_execution_notices(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            telegram_id TEXT NOT NULL,
            created_ts REAL NOT NULL,
            kind TEXT NOT NULL,
            body TEXT NOT NULL,
            delivered_ts REAL)"""
        )
    db.commit()


def enqueue_notice(db, owner, kind, body, now=None):
    now = time.time() if now is None else now
    with db:
        db.execute(
            "INSERT INTO live_execution_notices(telegram_id,created_ts,kind,body,delivered_ts) VALUES(?,?,?,?,NULL)",
            (str(owner), now, kind, body),
        )


def pending_notices(db, limit=20):
    return db.execute(
        "SELECT id,telegram_id,body FROM live_execution_notices WHERE delivered_ts IS NULL ORDER BY id LIMIT ?",
        (limit,),
    ).fetchall()


def mark_notice_delivered(db, notice_id, now=None):
    now = time.time() if now is None else now
    db.execute(
        "UPDATE live_execution_notices SET delivered_ts=? WHERE id=?",
        (now, notice_id),
    )


def list_fills(db, owner, limit=10):
    rows = db.execute(
        """SELECT signal,leg,state,exchange_id,updated FROM order_intents
        WHERE owner=? AND leg='entry' AND state IN ('submitted','filled','partial')
        ORDER BY updated DESC LIMIT ?""",
        (str(owner), limit),
    ).fetchall()
    return [dict(row) for row in rows]


def format_live_fills_telegram(db, owner):
    rows = list_fills(db, owner)
    if not rows:
        return (
            "🧾 LIVE FILLS (exchange-confirmed)\n"
            "No exchange-confirmed entry fills recorded yet."
        )
    lines = ["🧾 LIVE FILLS (exchange-confirmed)", "━━━━━━━━━━━━━━━━━━━━"]
    for row in rows:
        lines.append(
            f"Signal {row['signal'][:12]}… | {row['state'].upper()}\n"
            f"Exchange order: {row['exchange_id'] or 'pending'}"
        )
    lines.append("━━━━━━━━━━━━━━━━━━━━\nNot shadow — Bitunix journal path only.")
    return "\n".join(lines)


def _contract_symbol(symbol):
    return symbol.split(":")[-1].replace("_", "")


def _settings_for_preflight(profile):
    settings = dict(profile["risk_settings"])
    settings["execution_enabled"] = profile["live_trading_enabled"]
    return settings


def _preflight_state(db, owner, now):
    from live_activation import platform_global_enabled

    state = preflight_state(db, owner, now, global_enabled=platform_global_enabled(db))
    try:
        used = risk_usage(db, str(owner), now)
    except Exception:
        used = {"positions": 0, "margin": 0.0, "reserved_loss": 0.0, "daily_loss": 0.0}
    state["reserved_loss"] = used["reserved_loss"]
    state["daily_loss"] = used["daily_loss"]
    state["positions"] = int(state.get("positions", 0)) + used["positions"]
    return state


def pending_entry_signals(db, owner, strategy_id, now, *, lookback=ENTRY_LOOKBACK):
    from native_paper import is_native
    if is_native(db,strategy_id):return []
    return db.execute(
        """SELECT r.id,r.symbol,r.side,r.entry,r.stop,r.target,r.entry_ts,p.settings
        FROM research_positions r
        JOIN live_strategy_preferences p ON p.telegram_id=? AND p.strategy_id=?
        WHERE r.account_id=?
        AND r.exit_ts IS NULL
        AND NOT EXISTS(SELECT 1 FROM research_retired retired WHERE retired.id=r.account_id AND retired.reason='superseded_exact_inverse_v1')
        AND r.entry_ts>=? AND r.entry_ts<=?
        AND NOT EXISTS(SELECT 1 FROM order_intents o WHERE o.owner=? AND o.signal=r.id AND o.leg='entry')
        ORDER BY r.entry_ts,r.id LIMIT 20""",
        (str(owner), strategy_id, strategy_id, now - lookback, now, str(owner)),
    ).fetchall()


def observation_from_order(intent, data, *, observed_ts):
    if not isinstance(data, dict):
        return None
    status_raw = str(data.get("status") or data.get("orderStatus") or "").upper()
    filled = next((data[k] for k in ("tradeQty","dealVol","filledQty","filled") if data.get(k) is not None), "0")
    avg = data.get("avgPrice") or data.get("averagePrice") or data.get("price")
    exchange_id = data.get("orderId") or data.get("id")
    if status_raw in ("FILLED", "COMPLETED", "FILLED_ALL"):
        status = "filled"
    elif status_raw in ("PARTIAL", "PARTIALLY_FILLED", "PART_FILLED"):
        status = "partial"
    elif status_raw in ("NEW", "OPEN", "INIT"):
        status = "open"
    elif status_raw in ("CANCELED", "CANCELLED"):
        status = "cancelled"
    elif status_raw in ("REJECTED", "FAILED"):
        status = "rejected"
    else:
        status = "unknown"
    if status == "unknown":
        return None
    obs = {
        "client_id": intent["client_id"],
        "symbol": intent["symbol"],
        "side": intent["side"],
        "quantity": intent["quantity"],
        "exchange_id": str(exchange_id) if exchange_id else None,
        "status": status,
        "filled_quantity": str(filled),
    }
    if avg is not None and str(filled) not in ("0", "0.0"):
        obs["average_fill_price"] = str(avg)
    elif status in ("filled", "partial"):
        obs["average_fill_price"] = str(intent.get("price") or intent.get("limit_price") or intent["entry_reference"])
    return obs


def build_entry_intent(owner, signal_row, preview, client_id):
    symbol = _contract_symbol(signal_row["symbol"])
    side = signal_row["side"]
    return {
        "client_id": client_id,
        "symbol": symbol,
        "side": side,
        "quantity": preview["quantity"],
        "entry_reference": preview.get("simulated_entry", signal_row["entry"]),
        "stop": signal_row["stop"],
        "target": signal_row["target"],
        "signal_id": signal_row["id"],
    }


def place_entry_payload(intent):
    return {
        "symbol": intent["symbol"],
        "side": "BUY" if intent["side"] == "long" else "SELL",
        "orderType": "MARKET",
        "qty": intent["quantity"],
        "clientId": intent["client_id"],
        "tradeSide": "OPEN",
    }


def position_from_snapshot(raw, symbol, side):
    positions = raw.get("positions") if isinstance(raw, dict) else None
    if not isinstance(positions, list):
        return None
    want = _contract_symbol(symbol)
    for row in positions:
        if str(row.get("symbol")) != want:
            continue
        qty, qstatus = parse_position_quantity(row)
        if qstatus == "unknown" or qty is None or qty == 0:
            continue
        pos_side = str(row.get("side") or row.get("positionSide") or "").lower()
        if pos_side in ("buy", "long") and side != "long":
            continue
        if pos_side in ("sell", "short") and side != "short":
            continue
        return {
            "position_id": str(row.get("positionId") or row.get("id") or want),
            "symbol": want,
            "quantity": str(qty),
            "entry": str(row.get("avgOpenPrice") or row.get("openPrice") or row.get("entryPrice") or intent_entry_fallback(row)),
            "stop": None,
            "target": None,
            "side": side,
            "trigger_source": TRIGGER_SOURCE,
        }
    return None


def intent_entry_fallback(row):
    return row.get("avgOpenPrice") or row.get("openPrice") or "0"


def protective_orders_from_tpsl(symbol, position_id, *, stop, target, qty, side, observed_ts, matched):
    orders = []
    for leg, price, key in (("stop", stop, "sl"), ("target", target, "tp")):
        oid = matched.get(key) or matched.get(leg)
        if not oid:
            continue
        orders.append(
            {
                "position_id": str(position_id),
                "symbol": symbol,
                "status": "open",
                "reduce_only": True,
                "side": "sell" if side == "long" else "buy",
                "observed_ts": observed_ts,
                "leg": leg,
                "trigger_source": TRIGGER_SOURCE,
                "quantity": str(qty),
                "trigger_price": str(price),
                "exchange_id": str(oid),
            }
        )
    return orders


class LiveExecution:
    def __init__(self, journal, client, *, store_db=None, contracts=None, quote_provider=None, notify=None):
        self.journal = journal
        self.store_db = store_db or journal.db
        self.client = client
        self.contracts = contracts or {}
        self.quote_provider = quote_provider
        self.notify = notify or (lambda *_: None)

    def execute_entry(self, owner, profile, signal_row, state, now):
        settings = _settings_for_preflight(profile)
        symbol = _contract_symbol(signal_row["symbol"])
        contract = self.contracts.get(symbol)
        if not contract:
            raise ValueError("Contract metadata unavailable")
        quote = self.quote_provider(symbol) if self.quote_provider else None
        if quote is None:
            raise ValueError("Quote unavailable")
        from live_signal_guard import reject_live_entry

        reject = reject_live_entry(signal_row, quote, now)
        if reject:
            raise ValueError(reject)
        available = float(state["available"])
        preview = execution_preview(
            settings,
            contract,
            signal_row["entry"],
            signal_row["stop"],
            signal_row["target"],
            signal_row["side"],
            available,
            quote,
            now,
        )
        preflight(settings, state, preview, now)
        cid = self.journal.reserve(owner, signal_row["id"], "entry")
        intent = build_entry_intent(owner, signal_row, preview, cid)
        self.journal.transition(cid, "reserved", "unknown")
        place = self.client.place_order(place_entry_payload(intent))
        if place["outcome"] != "confirmed":
            self.notify(
                owner,
                "order_submitted_ambiguous",
                f"🧾 LIVE ORDER (exchange)\n{symbol} {signal_row['side']} — submit {place['outcome']}\nJournal: {cid[:12]}…",
            )
            return {"client_id": cid, "block_entries": True, "place": place}
        exchange_id = (place.get("data") or {}).get("orderId")
        if exchange_id:
            self.journal.transition(cid, "unknown", "submitted", str(exchange_id))
        detail = self.client.get_order(client_id=cid)
        if detail["outcome"] != "confirmed":
            self.notify(
                owner,
                "order_reconcile_pending",
                f"🧾 LIVE ORDER (exchange)\n{symbol} — awaiting exchange confirmation\nJournal: {cid[:12]}…",
            )
            return {"client_id": cid, "block_entries": True}
        obs = observation_from_order(intent, detail.get("data"), observed_ts=detail["observed_ts"])
        return self._finish_entry(owner, intent, signal_row, state, obs, now, cid)

    def recover_intent(self, owner, cid, state, leg, signal_id, exchange_id, now):
        if leg != "entry":
            return {"client_id": cid, "skipped": True}
        current = self.journal.db.execute(
            "SELECT state FROM order_intents WHERE client_id=?", (cid,)
        ).fetchone()
        if current and current["state"] == "reserved":
            self.journal.transition(cid, "reserved", "unknown")
        detail = self.client.get_order(client_id=cid) if not exchange_id else self.client.get_order(order_id=exchange_id)
        if detail["outcome"] != "confirmed":
            return {"client_id": cid, "block_entries": True, "recovery": "pending"}
        row = self.journal.db.execute(
            "SELECT symbol,side,entry,stop,target FROM research_positions WHERE id=?",
            (str(signal_id),),
        ).fetchone()
        if not row:
            return {"client_id": cid, "block_entries": True, "recovery": "missing_signal"}
        intent = {
            "client_id": cid,
            "symbol": _contract_symbol(row["symbol"]),
            "side": row["side"],
            "quantity": "0",
            "stop": row["stop"],
            "target": row["target"],
            "signal_id": signal_id,
            "entry_reference": row["entry"],
        }
        qty_row = detail.get("data") or {}
        intent["quantity"] = str(qty_row.get("qty") or qty_row.get("orderQty") or qty_row.get("volume") or "0")
        obs = observation_from_order(intent, qty_row, observed_ts=detail["observed_ts"])
        if obs is None:
            return {"client_id": cid, "block_entries": True, "recovery": "unknown_status"}
        return self._finish_entry(owner, intent, row, state, obs, now, cid, recovering=True)

    def _transition_journal(self, cid, new_state, exchange_id):
        for expected in ("unknown", "submitted", "partial", "open"):
            try:
                self.journal.transition(cid, expected, new_state, exchange_id)
                return
            except ValueError:
                continue
        raise ValueError("Unable to persist order state")

    def _build_position(self, owner, intent, signal_row, observation, filled_qty):
        snap = load_snapshot(self.store_db, owner)
        raw = (snap or {}).get("raw") or {}
        position = position_from_snapshot(raw, signal_row["symbol"], signal_row["side"])
        if position:
            position["stop"] = signal_row["stop"]
            position["target"] = signal_row["target"]
            position["quantity"] = filled_qty
            return position
        return {
            "position_id": intent["symbol"],
            "symbol": intent["symbol"],
            "quantity": filled_qty,
            "entry": observation.get("average_fill_price") or intent["entry_reference"],
            "stop": signal_row["stop"],
            "target": signal_row["target"],
            "side": signal_row["side"],
            "trigger_source": TRIGGER_SOURCE,
        }

    def _ensure_exchange_protection(self, owner, intent, signal_row, observation, filled_qty, now):
        """Require REST pending TP/SL evidence; journal alone never counts as protected."""
        position = self._build_position(owner, intent, signal_row, observation, filled_qty)
        place = self.client.place_position_tpsl(
            {
                "symbol": intent["symbol"],
                "positionId": position["position_id"],
                "slPrice": str(signal_row["stop"]),
                "tpPrice": str(signal_row["target"]),
            }
        )
        verify = self.client.verify_pending_tpsl(
            symbol=intent["symbol"],
            position_id=position["position_id"],
            tp_price=str(signal_row["target"]),
            sl_price=str(signal_row["stop"]),
            tp_qty=filled_qty,
            sl_qty=filled_qty,
        )
        notes = list(verify.get("notes") or [])
        if place["outcome"] != "confirmed":
            notes.append(f"place_tpsl_{place['outcome']}")
        if verify["outcome"] != "confirmed":
            return {
                "protected": False,
                "block_entries": True,
                "requires_operator_attention": True,
                "rest_outcome": verify["outcome"],
                "notes": notes,
            }
        if not verify.get("verified"):
            return {
                "protected": False,
                "block_entries": True,
                "requires_operator_attention": True,
                "rest_outcome": "pending_legs",
                "notes": notes,
            }
        orders = protective_orders_from_tpsl(
            intent["symbol"],
            position["position_id"],
            stop=signal_row["stop"],
            target=signal_row["target"],
            qty=filled_qty,
            side=signal_row["side"],
            observed_ts=float(verify["observed_ts"]),
            matched=verify.get("matched") or {},
        )
        if not orders:
            return {"protected": False, "block_entries": True, "requires_operator_attention": True, "notes": notes}
        try:
            protection = verify_protection(position, orders, now)
        except ValueError as exc:
            return {
                "protected": False,
                "block_entries": True,
                "requires_operator_attention": True,
                "rest_outcome": "verify_levels_rejected",
                "notes": notes + [str(exc)],
            }
        protection["notes"] = notes
        protection["rest_outcome"] = verify["outcome"]
        if not protection.get("protected"):
            protection["block_entries"] = True
        return protection

    def _finish_entry(self, owner, intent, signal_row, state, observation, now, cid, *, recovering=False):
        if observation is None:
            return {"client_id": cid, "block_entries": True}
        expected = dict(intent)
        result = reconcile(expected, observation)
        status = result["state"]
        if status == "unknown":
            return {"client_id": cid, "block_entries": True}
        protection = None
        if result["requires_protection"]:
            protection = self._ensure_exchange_protection(
                owner,
                intent,
                signal_row,
                observation,
                result["filled_quantity"],
                now,
            )
        protected = protection.get("protected") if protection else not result["requires_protection"]
        if status in ("open", "partial") or (result["requires_protection"] and not protected):
            journal_state = status if status in ("open", "partial") else "partial"
            self._transition_journal(cid, journal_state, result["exchange_id"])
            prot = (
                "Protection verified (REST pending TP/SL)"
                if protected
                else "Protection pending — exchange TP/SL not confirmed"
            )
            kind = "order_open" if status in ("open", "partial") else "fill"
            self.notify(
                owner,
                kind,
                f"🧾 LIVE ORDER (exchange-confirmed)\n{intent['symbol']} {intent['side']} — {status}\n"
                f"Filled: {result.get('filled_quantity','0')} | ID: {result['exchange_id']}\n{prot}",
            )
            return {
                "client_id": cid,
                "block_entries": True,
                "reconciliation": result,
                "protection": protection,
                "recovering": recovering,
            }
        if status == "filled":
            self._transition_journal(cid, "filled", result["exchange_id"])
            self.notify(
                owner,
                "fill",
                f"🧾 LIVE FILL (exchange-confirmed)\n{intent['symbol']} {intent['side']}\n"
                f"Qty: {result['filled_quantity']} @ {observation.get('average_fill_price','?')}\n"
                "Protection verified (REST pending TP/SL)",
            )
            return {
                "client_id": cid,
                "block_entries": bool(protection.get("block_entries")) if protection else False,
                "reconciliation": result,
                "protection": protection,
                "recovering": recovering,
            }
        try:
            self.journal.transition(cid, "unknown", status, result.get("exchange_id"))
        except ValueError:
            pass
        return {"client_id": cid, "block_entries": result.get("block_entries", True), "reconciliation": result}


def fetch_candidates_http(base_url, token, *, client=None):
    import httpx

    base = base_url.rstrip("/")
    http = client or httpx.Client(timeout=10.0, follow_redirects=False)
    response = http.get(
        f"{base}/live/admin/execution/worker-candidates",
        headers={"Authorization": f"Bearer {token}"},
    )
    response.raise_for_status()
    return response.json()["candidates"]


def process_owner(db, owner, profile, execution, now):
    if not profile.get("worker_should_execute"):
        return {"owner": owner, "skipped": True, "reason": "worker_not_armed"}
    try:
        state = _preflight_state(db, owner, now)
    except ValueError as exc:
        return {"owner": owner, "error": str(exc)}
    outcomes = []
    for row in execution.journal.unresolved(owner):
        cid, state_name, exchange_id = row["client_id"], row["state"], row["exchange_id"]
        signal_id = execution.journal.db.execute(
            "SELECT signal FROM order_intents WHERE client_id=?", (cid,)
        ).fetchone()["signal"]
        outcomes.append(
            execution.recover_intent(owner, cid, state, "entry", signal_id, exchange_id, now)
        )
    bindings = profile.get("strategy_bindings") or []
    if not bindings and profile.get("strategy_id"):
        bindings = [{"strategy_id": profile["strategy_id"], "risk_settings": profile.get("risk_settings") or {}}]
    audit = []
    for binding in bindings:
        strategy_id = binding["strategy_id"]
        strategy_profile = dict(profile, strategy_id=strategy_id, risk_settings=binding.get("risk_settings") or profile.get("risk_settings") or {})
        signals = pending_entry_signals(db, owner, strategy_id, now)
        audit.append({"strategy": strategy_id[:12], "pending_signals": len(signals)})
        for signal_row in signals:
            if any(o.get("block_entries") for o in outcomes):
                break
            try:
                outcomes.append(execution.execute_entry(owner, strategy_profile, signal_row, state, now))
            except ValueError as exc:
                log.info("Entry skipped for %s/%s: %s", owner, strategy_id, exc)
                outcomes.append({"owner": owner, "signal": signal_row["id"], "skipped": str(exc)})
            except Exception:
                log.exception("Entry failed for %s/%s", owner, strategy_id)
                outcomes.append({"owner": owner, "signal": signal_row["id"], "error": "execution_failed"})
    return {"owner": owner, "bindings": [x["strategy"] for x in audit], "signal_audit": audit, "outcomes": outcomes}


def run_cycle(db, *, transport=None, contracts=None, quote_provider=None, now=None, candidates=None):
    now = time.time() if now is None else now
    ensure_schema(db)
    owners = candidates if candidates is not None else list_worker_candidates(db)
    if not owners:
        return {"processed": 0}
    if hasattr(db, "conn"):
        if not db.execute("SELECT pg_try_advisory_lock(?) AS acquired", (ADVISORY_LOCK,)).fetchone()["acquired"]:
            return {"processed": 0, "skipped": "lock"}
    processed = 0
    owner_results = []
    journal = OrderJournal(db_path_for_journal(db))
    try:
        for profile in owners:
            owner = profile["owner"]
            # A removal can commit between the initial candidate read and lock acquisition.
            # Refresh under the same advisory lock used by binding removal.
            profile = execution_profile(db, owner)
            if not profile.get("worker_should_execute"):
                continue
            keys = _load_keys(db, owner)
            client = BitunixPrivateWrite(keys["key"], keys["secret"], transport=transport, clock=lambda: now)

            def notifier(telegram_id, kind, body):
                enqueue_notice(db, telegram_id, kind, body, now=now)

            execution = LiveExecution(
                journal,
                client,
                store_db=db,
                contracts=contracts,
                quote_provider=quote_provider,
                notify=notifier,
            )
            owner_results.append(process_owner(db, owner, profile, execution, now))
            processed += 1
    finally:
        journal.close()
    return {"processed": processed, "candidates": len(owners), "owners": owner_results}


def db_path_for_journal(db):
    if hasattr(db, "conn"):
        row = db.execute("SELECT current_database()").fetchone()
        url = os.environ.get("DATABASE_URL")
        if url:
            return url
        raise ValueError("DATABASE_URL required for journal on Postgres")
    row = db.execute("PRAGMA database_list").fetchone()
    return row["file"]


def _load_keys(db, owner):
    from live_exchange_poller import load_api_keys

    return load_api_keys(db, owner)


def disabled_idle_interval():
    from live_worker_health import DEFAULT_DISABLED_IDLE_SECONDS

    raw = os.environ.get("LIVE_EXECUTION_WORKER_IDLE_INTERVAL", "")
    if raw.strip():
        return float(raw)
    return DEFAULT_DISABLED_IDLE_SECONDS


def run_disabled_idle(db_path, *, interval, stop_after=None):
    """Heartbeat loop while LIVE_EXECUTION_WORKER_ENABLED is off (Railway stays running)."""
    from live_worker_health import LIVE_EXECUTION_WORKER_ID, touch_health
    from storage import connect

    cycles = 0
    backoff = interval
    while True:
        try:
            db = connect(db_path)
            try:
                # Initialise the live journal schema even while execution is
                # deliberately disabled. Readiness must be able to verify the
                # persistent order-intent store before the worker is armed.
                ensure_schema(db)
                touch_health(db, LIVE_EXECUTION_WORKER_ID, mode="disabled", increment=0)
                log.info("live execution worker disabled — idle heartbeat")
            finally:
                db.close()
            backoff = interval
        except Exception:
            log.exception("Disabled idle heartbeat failed — retrying")
            time.sleep(backoff)
            backoff = min(backoff * 2, 60.0)
            if stop_after is not None and cycles >= stop_after:
                return cycles
            continue
        cycles += 1
        if stop_after is not None and cycles >= stop_after:
            return cycles
        time.sleep(interval)


def run_enabled_loop(db_path, *, interval):
    from live_worker_health import LIVE_EXECUTION_WORKER_ID, touch_health
    from storage import connect

    contracts = {}
    refresh_at = 0.0
    while True:
        if time.monotonic() >= refresh_at:
            try:
                contracts = fetch_contracts()
                refresh_at = time.monotonic() + 60
            except Exception:
                contracts = {}
                refresh_at = time.monotonic() + 15
                log.warning("Contract metadata unavailable")
        db = connect(db_path)
        processed = 0
        try:
            base = os.environ.get("DASHBOARD_BASE_URL", "").strip()
            token = os.environ.get("DASHBOARD_TOKEN", "").strip()
            candidates = None
            if base and token:
                try:
                    candidates = fetch_candidates_http(base, token)
                except Exception:
                    log.warning("Worker-candidates HTTP poll failed; using database list")
            result = run_cycle(
                db,
                contracts=contracts,
                quote_provider=fetch_quote,
                candidates=candidates,
            )
            processed = int(result.get("processed") or 0)
            if processed:
                log.info("Live execution cycle | %s", json.dumps(result, sort_keys=True))
            touch_health(db, LIVE_EXECUTION_WORKER_ID, mode="ok", increment=processed)
        except Exception:
            log.exception("Live execution cycle failed")
            try:
                touch_health(db, LIVE_EXECUTION_WORKER_ID, mode="error", increment=0)
            except Exception:
                log.exception("Failed to record worker health after error")
        finally:
            db.close()
        time.sleep(interval)


def main():
    logging.basicConfig(level=logging.INFO)
    path = os.environ["DATABASE_URL"]
    if not worker_enabled():
        run_disabled_idle(path, interval=disabled_idle_interval())
        return
    interval = float(os.environ.get("LIVE_EXECUTION_WORKER_INTERVAL", DEFAULT_INTERVAL))
    run_enabled_loop(db_path=path, interval=interval)


if __name__ == "__main__":
    from logging_setup import configure

    configure()
    main()
