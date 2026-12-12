"""Forward-only price diagnostics. Never reconstruct a missing tick as a fill."""
import math
import time

def ensure_schema(db):
    db.execute("CREATE TABLE IF NOT EXISTS research_prices(symbol TEXT PRIMARY KEY, ts REAL NOT NULL, price REAL NOT NULL)")
    db.execute("""CREATE TABLE IF NOT EXISTS research_fill_evidence(
      trade_id TEXT NOT NULL,leg TEXT NOT NULL,source_symbol TEXT NOT NULL,
      observed_ts REAL NOT NULL,observed_price REAL NOT NULL,trigger_price REAL,
      fill_price REAL NOT NULL,recorded_ts REAL NOT NULL,PRIMARY KEY(trade_id,leg))""")
    db.commit()

def record(db,trade_id,leg,evidence,fill_price):
    if evidence is None: return
    db.execute("INSERT INTO research_fill_evidence VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(trade_id,leg) DO NOTHING",
       (trade_id,leg,evidence["symbol"],evidence["ts"],evidence["price"],evidence.get("trigger"),fill_price,time.time()))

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


def audit_fill_records(db,limit=100):
    """Reconcile recorded paper fills with source/leg evidence, not exchange execution."""
    rows=db.execute("""SELECT p.id,p.symbol,p.entry_ts,p.exit_ts,p.entry,p.exit_price,
        en.source_symbol AS entry_source,en.observed_ts AS entry_observed_ts,en.fill_price AS entry_recorded,
        ex.source_symbol AS exit_source,ex.observed_ts AS exit_observed_ts,ex.fill_price AS exit_recorded
        FROM research_positions p
        LEFT JOIN research_fill_evidence en ON en.trade_id=p.id AND en.leg='entry'
        LEFT JOIN research_fill_evidence ex ON ex.trade_id=p.id AND ex.leg='exit'
        ORDER BY p.entry_ts DESC,p.id LIMIT ?""",(max(1,min(500,int(limit))),)).fetchall()
    counts={"complete":0,"missing_evidence":0,"mismatch":0}
    venues={}
    problems=[]
    for p in rows:
        venue=p["symbol"].split(":",1)[0] if ":" in p["symbol"] else "BITUNIX_LEGACY"
        venues[venue]=venues.get(venue,0)+1
        missing=p["entry_recorded"] is None or (p["exit_ts"] is not None and p["exit_recorded"] is None)
        mismatch=(p["entry_recorded"] is not None and (p["entry_source"]!=p["symbol"] or
            not math.isclose(p["entry"],p["entry_recorded"],rel_tol=1e-10) or p["entry_observed_ts"]>p["entry_ts"])) or (
            p["exit_recorded"] is not None and (p["exit_ts"] is None or p["exit_source"]!=p["symbol"] or
            not math.isclose(p["exit_price"],p["exit_recorded"],rel_tol=1e-10) or p["exit_observed_ts"]!=p["exit_ts"]))
        status="mismatch" if mismatch else "missing_evidence" if missing else "complete"
        counts[status]+=1
        if status!="complete" and len(problems)<50:
            problems.append({"id":p["id"],"symbol":p["symbol"],"status":status})
    return {"sample_size":len(rows),"counts":counts,"venues":venues,"problem_sample":problems,
        "note":"Latest bounded sample of internal paper fill evidence. Does not verify external exchange trade history or gap-free coverage."}
