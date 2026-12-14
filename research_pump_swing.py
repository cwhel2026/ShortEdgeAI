"""Dedicated forward-only pump exhaustion and swing-short candidate scanner."""
from collections import defaultdict
import math
import time
from storage import connect

WINDOWS = (86400, 259200, 604800)
THRESHOLD_PCT = 100.0
FRAME = 3600


def ensure_schema(db):
    """Provision once without repeating ALTER TABLE on every radar scan."""
    from db_indexes import _table_exists
    changed=False
    if not _table_exists(db,"pump_swing_candidates"):
        db.execute("""CREATE TABLE pump_swing_candidates(
          symbol TEXT NOT NULL, window_seconds INTEGER NOT NULL, low REAL NOT NULL,
          peak REAL NOT NULL, last REAL NOT NULL, gain_pct REAL NOT NULL,
          retracement_pct REAL NOT NULL, reversal_confirmed INTEGER NOT NULL,
          reversal_reason TEXT NOT NULL, bars INTEGER NOT NULL, updated_ts REAL NOT NULL,
          PRIMARY KEY(symbol,window_seconds))""")
        changed=True
    if hasattr(db,"conn"):
        columns={row[0] for row in db.execute("""SELECT column_name FROM information_schema.columns
            WHERE table_schema=current_schema() AND table_name='pump_swing_candidates'""")}
    else:
        columns={row[1] for row in db.execute("PRAGMA table_info(pump_swing_candidates)")}
    additions={
        "phase":"TEXT NOT NULL DEFAULT 'pumping'",
        "limit_entry":"REAL NOT NULL DEFAULT 0",
        "limit_stop":"REAL NOT NULL DEFAULT 0",
        "target2_price":"REAL NOT NULL DEFAULT 0",
    }
    for name,definition in additions.items():
        if name not in columns:
            db.execute(f"ALTER TABLE pump_swing_candidates ADD COLUMN {name} {definition}")
            changed=True
    if changed:db.commit()


def _eligible_candle_symbols(eligible):
    """Exact persisted keys which may provide supplementary pump intelligence."""
    raw={str(s).split(":",1)[-1].replace("_","") for s in eligible}
    return sorted(raw | {venue+":"+symbol for symbol in raw for venue in ("BITUNIX","BINANCE","MEXC")})


def _candidate_candles(db,start,end,eligible):
    """Use the symbol-first candle primary key; never scan every stored market."""
    if not eligible:
        return db.execute(
            "SELECT symbol,ts,open,high,low,close,volume FROM historical_candles "
            "WHERE frame=? AND ts>=? AND ts<=? ORDER BY symbol,ts",
            (FRAME,start,end),
        ).fetchall()
    rows=[]
    symbols=_eligible_candle_symbols(eligible)
    for offset in range(0,len(symbols),200):
        chunk=symbols[offset:offset+200]
        rows.extend(db.execute(
            "SELECT symbol,ts,open,high,low,close,volume FROM historical_candles "
            f"WHERE symbol IN ({','.join(['?']*len(chunk))}) AND frame=? AND ts>=? AND ts<=? "
            "ORDER BY symbol,ts",
            (*chunk,FRAME,start,end),
        ).fetchall())
    return rows


def _reversal(bars):
    if len(bars) < 4:
        return False, "insufficient_hourly_bars"
    current, previous = bars[-1], bars[-2]
    prior_lows = [float(row["low"]) for row in bars[-4:-1]]
    volume_base = [float(row["volume"]) for row in bars[-21:-1] if float(row["volume"]) > 0]
    volume_ratio = float(current["volume"]) / (sum(volume_base) / len(volume_base)) if volume_base else 0
    close_below_structure = float(current["close"]) < min(prior_lows) and volume_ratio >= 1.2
    bearish_engulf = (float(previous["close"]) > float(previous["open"])
        and float(current["close"]) < float(current["open"])
        and float(current["open"]) >= float(previous["close"])
        and float(current["close"]) <= float(previous["open"]))
    span = float(current["high"]) - float(current["low"])
    upper_wick = (float(current["high"]) - max(float(current["open"]), float(current["close"]))) / span if span > 0 else 0
    wick_rejection = upper_wick >= .55 and float(current["close"]) < float(previous["close"]) and float(current["close"]) <= float(current["low"]) + span / 3
    if close_below_structure:
        return True, "hourly_structure_break_with_volume"
    if bearish_engulf:
        return True, "hourly_bearish_engulfing"
    if wick_rejection:
        return True, "hourly_upper_wick_rejection"
    return False, "pump_watch_waiting_for_reversal"


def scan_candidates(path, now=None, persist=True, eligible_symbols=None):
    """Scan only the current Bitunix top-gainer symbols when provided."""
    now = time.time() if now is None else float(now)
    eligible = {str(s).split(":", 1)[-1].replace("_", "") for s in (eligible_symbols or [])}
    db = connect(path)
    try:
        ensure_schema(db)
        start = now - max(WINDOWS) - FRAME
        rows = _candidate_candles(
            db,start,int(now // FRAME) * FRAME - FRAME,eligible
        )
        by_symbol = defaultdict(list)
        for row in rows:
            by_symbol[str(row["symbol"])].append(row)
        fresh_prices = {}
        try:
            price_rows = db.execute("SELECT symbol,ts,price FROM research_prices WHERE ts>=?", (now - 120,)).fetchall()
            fresh_prices = {str(row["symbol"]): float(row["price"]) for row in price_rows}
        except Exception:
            pass
        result = []
        for symbol, history in by_symbol.items():
            raw_symbol=str(symbol).split(":", 1)[-1].replace("_", "")
            if eligible and raw_symbol not in eligible:
                continue
            history = sorted(history, key=lambda row: float(row["ts"]))
            latest = float(history[-1]["close"])
            latest = fresh_prices.get(symbol, latest)
            if not math.isfinite(latest) or latest <= 0:
                continue
            reversal, reason = _reversal(history)
            for window in WINDOWS:
                bars = [row for row in history if float(row["ts"]) >= now - window]
                required = max(12, int(window / FRAME * .8))
                if len(bars) < required:
                    continue
                low_row = min(bars, key=lambda row: float(row["low"]))
                low = float(low_row["low"])
                after_low = [row for row in bars if float(row["ts"]) >= float(low_row["ts"])]
                peak = max(float(row["high"]) for row in after_low)
                gain = (latest / low - 1) * 100
                if not math.isfinite(gain) or gain < THRESHOLD_PCT:
                    continue
                run = max(peak - low, 0)
                retracement = (peak - latest) / run * 100 if run else 0
                half_retrace_price=low + run * .5
                target2_price=low + run * .25
                recent=bars[-3:]
                returns=[(float(row["close"])/float(row["open"])-1) for row in recent if float(row["open"])>0]
                upper_wick=(float(recent[-1]["high"])-max(float(recent[-1]["open"]),float(recent[-1]["close"]))) / max(float(recent[-1]["high"])-float(recent[-1]["low"]),1e-12) if recent else 0
                slowing=(not reversal and len(returns)>=2 and returns[-1] < returns[-2] and upper_wick>=.35)
                limit_entry=peak*1.005
                limit_stop=peak*1.035
                if retracement>=50:
                    phase="missed_top"
                elif reversal:
                    phase="top_confirmed"
                elif slowing:
                    phase="slowing"
                else:
                    phase="pumping"
                result.append({
                    "symbol": symbol, "window_seconds": window, "window": {86400:"24h",259200:"3d",604800:"7d"}[window],
                    "low": low, "peak": peak, "last": latest, "gain_pct": gain,
                    "retracement_pct": retracement, "half_retrace_price": half_retrace_price,
                    "target2_price": target2_price, "phase": phase, "limit_entry": limit_entry, "limit_stop": limit_stop,
                    "reversal_confirmed": reversal, "reversal_reason": reason,
                    "bars": len(bars), "updated_ts": now,
                })
        result.sort(key=lambda item: (-int(item["reversal_confirmed"]), -item["gain_pct"], item["symbol"], item["window_seconds"]))
        if persist:
            with db:
                db.execute("DELETE FROM pump_swing_candidates")
                for item in result:
                    db.execute("INSERT INTO pump_swing_candidates(symbol,window_seconds,low,peak,last,gain_pct,retracement_pct,reversal_confirmed,reversal_reason,bars,updated_ts,phase,limit_entry,limit_stop,target2_price) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT (symbol,window_seconds) DO UPDATE SET low=EXCLUDED.low, peak=EXCLUDED.peak, last=EXCLUDED.last, gain_pct=EXCLUDED.gain_pct, retracement_pct=EXCLUDED.retracement_pct, reversal_confirmed=EXCLUDED.reversal_confirmed, reversal_reason=EXCLUDED.reversal_reason, bars=EXCLUDED.bars, updated_ts=EXCLUDED.updated_ts, phase=EXCLUDED.phase, limit_entry=EXCLUDED.limit_entry, limit_stop=EXCLUDED.limit_stop, target2_price=EXCLUDED.target2_price",
                        (item["symbol"], item["window_seconds"], item["low"], item["peak"], item["last"],
                         item["gain_pct"], item["retracement_pct"], int(item["reversal_confirmed"]),
                         item["reversal_reason"], item["bars"], item["updated_ts"], item["phase"], item["limit_entry"], item["limit_stop"], item["target2_price"]))
        return result
    finally:
        db.close()


def market_payload(rows):
    """Format scanner rows for the shared execution worker's market gate."""
    confirmed = {}
    for item in rows:
        # Fresh slowing setups may arm a limit; confirmed reversals may enter
        # immediately. Fresh pumping setups remain watch-only.
        if not item["reversal_confirmed"] and item.get("phase") != "slowing":
            continue
        symbol = item["symbol"]
        previous = confirmed.get(symbol)
        if previous is None or (bool(item["reversal_confirmed"]), float(item["gain_pct"])) > (bool(previous["reversal_confirmed"]), float(previous["gain_pct"])):
            confirmed[symbol] = item
    pump_symbols=set()
    levels={}
    for symbol,row in confirmed.items():
        raw=str(symbol).split(":",1)[-1].replace("_","")
        aliases={raw, symbol, "BINANCE:"+raw, "BITUNIX:"+raw}
        pump_symbols.update(aliases)
        payload={key: row[key] for key in ("low", "peak", "last", "half_retrace_price", "target2_price", "limit_entry", "limit_stop", "phase", "gain_pct", "window_seconds", "retracement_pct", "reversal_confirmed", "reversal_reason")}
        for alias in aliases:
            levels[alias]=payload
    return {
        "pump_swings": sorted(pump_symbols),
        "pump_swing_levels": levels,
        "pump_swing_candidates": rows,
    }
