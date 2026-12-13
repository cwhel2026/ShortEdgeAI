"""Forward-only price diagnostics. Never reconstruct a missing tick as a fill."""
import math
import time

def ensure_schema(db):
    db.execute("CREATE TABLE IF NOT EXISTS research_prices(symbol TEXT PRIMARY KEY, ts REAL NOT NULL, price REAL NOT NULL)")
    db.execute("""CREATE TABLE IF NOT EXISTS research_fill_evidence(
      trade_id TEXT NOT NULL,leg TEXT NOT NULL,source_symbol TEXT NOT NULL,
      observed_ts REAL NOT NULL,observed_price REAL NOT NULL,trigger_price REAL,
      fill_price REAL NOT NULL,recorded_ts REAL NOT NULL,PRIMARY KEY(trade_id,leg))""")
    db.execute("CREATE TABLE IF NOT EXISTS research_fill_origin(trade_id TEXT NOT NULL,leg TEXT NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(trade_id,leg))")
    db.commit()

def record(db,trade_id,leg,evidence,fill_price):
    if evidence is None: return
    db.execute("INSERT INTO research_fill_evidence VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(trade_id,leg) DO NOTHING",
       (trade_id,leg,evidence["symbol"],evidence["ts"],evidence["price"],evidence.get("trigger"),fill_price,time.time()))

    if any(k in evidence for k in ("exchange_trade_id","recovered","bar_high","bar_low","liquidity","native_policy","native_contract","local_event_id","signal_symbol","native_exit_depth","primary_stream","primary_event_id","exit_owner","exit_epoch")):
        import json
        origin={k:evidence[k] for k in ("exchange_trade_id","recovered","bar_high","bar_low","liquidity","native_policy","native_contract","local_event_id","signal_symbol","native_exit_depth","primary_stream","primary_event_id","exit_owner","exit_epoch") if k in evidence}
        db.execute("INSERT INTO research_fill_origin VALUES(?,?,?) ON CONFLICT DO NOTHING",(trade_id,leg,json.dumps(origin)))

def mark_details(position,mark,now,max_age=30):
    symbol=position["symbol"]
    result={"price_source":symbol.split(":",1)[0] if ":" in symbol else "BITUNIX_LEGACY",
            "mark_status":"missing","mark_price":None,"mark_ts":None,"mark_age_seconds":None,
            "unrealized_estimate":None,"stop_distance_pct":None,"target_distance_pct":None}
    if not mark: return result
    ts,price=mark["ts"],mark["price"]
    result.update(mark_ts=ts,mark_age_seconds=now-ts)
    if not math.isfinite(price) or price<=0 or not position["entry_ts"]<=ts<=now or now-ts>max_age:
        result["mark_status"]="stale_or_invalid"
        return result
    sign=1 if position["side"]=="long" else -1
    fill=price*(1-sign*.0005)
    result.update(mark_status="fresh",mark_price=price,
        unrealized_estimate=sign*(fill-position["entry"])*position["qty"]-position["entry_fee"]-fill*position["qty"]*.0006,
        stop_distance_pct=100*sign*(price-position["stop"])/price,
        target_distance_pct=100*sign*(position["target"]-price)/price)
    return result

def open_price_audit(db,now=None,include_gap_records=False):
    now=time.time() if now is None else now
    rows=db.execute("""SELECT p.*,m.ts AS mark_ts,m.price AS mark FROM research_positions p
       LEFT JOIN research_prices m ON m.symbol=p.symbol WHERE p.exit_ts IS NULL ORDER BY p.entry_ts,p.id""").fetchall()
    counts={"fresh":0,"missing":0,"stale_or_invalid":0}
    venues={}
    problems=[]
    for p in rows:
        mark={"ts":p["mark_ts"],"price":p["mark"]} if p["mark_ts"] is not None else None
        info=mark_details(p,mark,now)
        status=info["mark_status"]; counts[status]+=1
        venue=info["price_source"]; venues[venue]=venues.get(venue,0)+1
        if status!="fresh" and len(problems)<100:
            problems.append({"id":p["id"],"strategy_id":p["account_id"],"symbol":p["symbol"],**info})
    gaps=None
    if include_gap_records:
        import os
        url=os.environ.get("REDIS_URL")
        if url:
            try:
                import redis
                bus=redis.Redis.from_url(url,decode_responses=True,socket_timeout=2,socket_connect_timeout=2)
                try:
                    keys=sorted({"shortedge:trade_cursor:"+p["symbol"] for p in rows if p["symbol"].startswith("BINANCE:")})
                    values=bus.hmget("shortedge:price_gaps",keys) if keys else []
                    gaps=[{"symbol":k.split("shortedge:trade_cursor:",1)[1],"last_detected_cursor_gap":v} for k,v in zip(keys,values) if v]
                finally: bus.close()
            except Exception: pass
    return {"recorded_binance_gaps":gaps,"observed_ts":now,"open_positions":len(rows),"status_counts":counts,"venues":venues,
            "problem_positions":problems,"problems_truncated":sum(counts.values())-counts["fresh"]>len(problems),
            "note":"Fresh marks do not prove gap-free tick coverage. Historical simulated fills are not exchange fills."}
