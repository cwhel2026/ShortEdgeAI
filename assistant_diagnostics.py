"""Bounded diagnostic reads. No order placement, credential retrieval or configuration changes."""
import json
import os
import time

def _age(ts,now):
    try: return max(0,now-float(ts)) if 0<=now-float(ts) else None
    except (TypeError,ValueError): return None

def runtime(db):
    from assistant_queries import _exists,_rows
    now=time.time()
    out={"observed_ts":now,"execution_metrics":None,"market_feed":None,"worker_heartbeats":None,"partition_leases":None}
    if _exists(db,"execution_runtime_metrics"):
        row=db.execute("SELECT collected_at,payload FROM execution_runtime_metrics WHERE id=1").fetchone()
        if row:
            age=_age(row["collected_at"],now)
            payload=json.loads(row["payload"])
            allowed=("throughput_eps","active_scanners","queue_depth","live_oldest_event_age_s","history_retained","history_pending","live_pending","entry_ticks","entry_evaluations","eligible_markets","active_venue","events_processed","last_processed","worker_id","worker_count")
            out["execution_metrics"]={"observed_ts":row["collected_at"],"age_seconds":age,"fresh":age is not None and age<=60,
                "metrics":{k:payload[k] for k in allowed if k in payload}}
    if _exists(db,"research_partition_leases"):
        rows=_rows(db,"SELECT partition_id,heartbeat_at,expires_at FROM research_partition_leases ORDER BY partition_id LIMIT 100")
        for row in rows: row["expired"]=row["expires_at"]<=now
        out["partition_leases"]=rows
    url=os.environ.get("REDIS_URL")
    if url:
        try:
            import redis
            from research_partition import list_heartbeats
            bus=redis.Redis.from_url(url,decode_responses=True,socket_timeout=2,socket_connect_timeout=2)
            try:
                venue=bus.get("shortedge:active_venue")
                symbols=bus.get("shortedge:eligible_symbols")
                ranks=bus.get("shortedge:market_ranks")
                out["market_feed"]={"active_venue":venue,"eligible_count":len(json.loads(symbols)) if symbols else None,
                    "rankings_available":bool(ranks),"eligibility_ttl_seconds":bus.ttl("shortedge:eligible_symbols")}
                entry=bus.get("shortedge:entry_feed_health")
                if entry:
                    data=json.loads(entry)
                    age=_age(data.get("published_at"),now)
                    out["market_feed"]["entry_publications"]={"venue":data.get("venue"),"age_seconds":age,"fresh":age is not None and age<=90 and data.get("venue")==venue}
                else: out["market_feed"]["entry_publications"]=None
                count=max(1,min(100,int(os.environ.get("RESEARCH_WORKER_COUNT","1"))))
                workers=list_heartbeats(bus,count)
                out["worker_heartbeats"]={"expected":count,"observed":len(workers),"workers":[
                    {"worker_id":w.get("worker_id"),"role":w.get("role"),"age_seconds":_age(w.get("ts"),now)} for w in workers]}
            finally: bus.close()
        except Exception:
            out["redis_status"]="unavailable"
    else: out["redis_status"]="not_configured"
    if _exists(db,"research_prices"):
        out["price_coverage"]=_rows(db,"SELECT COUNT(*) AS symbols, SUM(CASE WHEN ts>=? AND ts<=? THEN 1 ELSE 0 END) AS fresh_symbols,MAX(ts) AS latest_ts FROM research_prices",(now-30,now))
    out["note"]="Feed eligibility, marks and worker heartbeats are independent observations, not proof of gap-free coverage."
    return out

def scanner(db,strategy_id):
    from assistant_queries import _exists,_resolve,_rows
    sid=_resolve(db,strategy_id)
    now=time.time()
    out={"strategy_id":sid,"observed_ts":now}
    for label,table,column in (("registered","dynamic_active","id"),("paused","research_paused","id"),("retired","research_retired","id")):
        out[label]=bool(db.execute("SELECT 1 FROM "+table+" WHERE "+column+"=?",(sid,)).fetchone()) if _exists(db,table) else None
    if _exists(db,"research_capacity_state"):
        out["capacity"]=_rows(db,"SELECT state,reason,updated_ts FROM research_capacity_state WHERE strategy_id=?",(sid,))
    if _exists(db,"research_reverse_scan"):
        row=db.execute("SELECT included,reason,checked_at,activity_ts,symbol,outcome,missing FROM research_reverse_scan WHERE id=?",(sid,)).fetchone()
        if row:
            data=dict(row); age=_age(data["checked_at"],now); data["fresh"]=age is not None and age<=30
            if not data["fresh"]: data["included"]=None
            out["reverse_scanner"]=data
    if _exists(db,"dynamic_pending"):
        out["pending"]=_rows(db,"SELECT symbol,side,ts FROM dynamic_pending WHERE account_id=? ORDER BY ts DESC LIMIT 15",(sid,))
    if _exists(db,"research_positions"):
        out["trade_activity"]=dict(db.execute("SELECT COUNT(*) AS total,COUNT(*) FILTER (WHERE exit_ts IS NULL) AS open,MAX(entry_ts) AS last_entry,MAX(exit_ts) AS last_exit FROM research_positions WHERE account_id=?",(sid,)).fetchone())
    out["note"]="Absent scanner detail does not prove a strategy failed or matched its conditions. Reverse scanner status is specific to reverse strategies."
    return out

def exchange(db,owner):
    from assistant_queries import _exists
    from live_exchange_readonly import STALE_SECONDS
    now=time.time()
    out={"observed_ts":now,"exchange_snapshot":None,"activation":None}
    if _exists(db,"live_exchange_snapshots"):
        row=db.execute("SELECT polled_at,account_ts,position_ts,quote_ts,state FROM live_exchange_snapshots WHERE telegram_id=?",(str(owner),)).fetchone()
        if row:
            state=json.loads(row["state"])
            ages={k:_age(row[k],now) for k in ("account_ts","position_ts","quote_ts")}
            keys=("available","positions","reconciled","protection_verified","pending_unknown","daily_loss","reserved_loss")
            out["exchange_snapshot"]={"polled_at":row["polled_at"],"ages_seconds":ages,"fresh":all(a is not None and a<=STALE_SECONDS for a in ages.values()),
                "state":{k:state[k] for k in keys if k in state}}
    if _exists(db,"live_activation"):
        row=db.execute("SELECT execution_enabled,live_activation_at FROM live_activation WHERE telegram_id=?",(str(owner),)).fetchone()
        out["activation"]=dict(row) if row else None
    if _exists(db,"live_platform_config"):
        row=db.execute("SELECT global_enabled FROM live_platform_config WHERE id=1").fetchone()
        out["platform_db_enabled"]=bool(row["global_enabled"]) if row else None
    out["note"]="Exchange information is from the authenticated read-only poller, not a new exchange request. Never report stale balance as current; activation records do not prove executor health."
    return out

def candles(db,symbol):
    from assistant_queries import _exists,_rows
    if not _exists(db,"historical_candles"): return {"available":False}
    symbol=str(symbol or "").upper().strip()
    if not symbol or len(symbol)>40 or any(c not in "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789:_-" for c in symbol):
        raise ValueError("Provide a market symbol")
    now=time.time()
    rows=_rows(db,"SELECT symbol,frame,COUNT(*) AS candles,MIN(ts) AS first_ts,MAX(ts) AS last_ts FROM historical_candles WHERE symbol IN (?,?,?,?,?) GROUP BY symbol,frame ORDER BY symbol,frame LIMIT 40",
        (symbol,"BINANCE:"+symbol,"MEXC:"+symbol,"BITUNIX:"+symbol,symbol.replace("_","")))
    for row in rows:
        row["latest_close_age_seconds"]=_age(row["last_ts"]+row["frame"],now)
    return {"observed_ts":now,"rows":rows,"note":"Candle counts and last close do not prove continuity; venue prefixes must remain distinct."}
