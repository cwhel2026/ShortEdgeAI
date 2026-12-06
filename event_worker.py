"""Single execution consumer; do not run alongside direct execution."""
import os
import time
import logging
import redis
from recorder import Recorder
from reversal import Trade
from worker import Worker
from dynamic import DynamicWorker
from features import Features

STREAM="shortedge:trades"
GROUP="execution"

def entry_is_fresh(ts, now, max_age=5.0):
    """Backlogged ticks may update history and exits, never open new positions."""
    return 0 <= now-ts <= max_age

def candle_symbol(symbol):
    """Historical candles are stored by raw contract symbol, not venue key."""
    return symbol.split(":", 1)[-1].replace("_", "")

def candle_series(store, symbol, frame, start, end):
    """Read either venue-qualified warmup candles or legacy raw candles."""
    keys=[symbol, candle_symbol(symbol)]
    best=[]
    for key in keys:
        rows=list(store.series(key, frame, start, end))
        # Prefer the freshest series. A stale qualified cache must not win over
        # a current legacy/backfill series merely because both have 26 rows.
        if rows and (not best or float(rows[-1]["ts"])>float(best[-1]["ts"]) or
                     (float(rows[-1]["ts"])==float(best[-1]["ts"]) and len(rows)>len(best))):
            best=rows
    return best

def main():
    logging.basicConfig(level=logging.INFO)
    log=logging.getLogger(__name__)
    path=os.environ["DATABASE_URL"]
    from storage import connect
    guard=connect(path)
    if not guard.execute("SELECT pg_try_advisory_lock(734820191)").fetchone()[0]:
        log.warning("Another execution worker holds the database lock; waiting")
        guard.execute("SELECT pg_advisory_lock(734820191)")
    bus=redis.Redis.from_url(os.environ["REDIS_URL"],decode_responses=True)
    try: bus.xgroup_create(STREAM,GROUP,id="0",mkstream=True)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e): raise
    recorder=Recorder(path)
    record_ticks=os.environ.get("RECORD_HISTORICAL_TICKS","false").lower()=="true"
    log.info("Historical tick recording enabled=%s",record_ticks)
    worker=Worker(path,buffered=True)
    dynamic=DynamicWorker(path,buffered=True)
    features=Features()
    from candles import Candles
    candle_store=Candles(path)
    warmed=set()
    retry_at={}
    warm_recovered=0
    import json
    state_key="shortedge:completed_features:v2"
    dirty_symbols=set()
    legacy_enabled=os.environ.get("LEGACY_SCANNER_ENABLED","false").lower()=="true"
    legacy_exposed=set()
    refresh_at=0
    log.info("Legacy scanner enabled=%s; existing positions and pending signals remain monitored",legacy_enabled)
    count=0
    stale_entries=0
    timings=dict(record=0.,execute=0.,checkpoint=0.,redis=0.)
    last=time.monotonic()
    snapshot_at=last+10
    log.info("Redis execution worker started; single replica required")
    try:
        while True:
            pending=bus.xreadgroup(GROUP,"primary",{STREAM:"0"},count=1000)
            rows=pending[0][1] if pending else []
            if not rows:
                incoming=bus.xreadgroup(GROUP,"primary",{STREAM:">"},count=1000,block=1000)
                rows=incoming[0][1] if incoming else []
            if rows:
                batch=[(event_id,data["symbol"],data["id"],Trade(float(data["ts"]),float(data["price"]),float(data["size"]),data["aggressor"])) for event_id,data in rows]
                started=time.monotonic()
                if record_ticks:
                    recorder.import_batch((symbol,trade_id,trade) for _,symbol,trade_id,trade in batch)
                timings["record"]+=time.monotonic()-started
                started=time.monotonic()
                dynamic.refresh_catalog()
                if time.monotonic()>=refresh_at:
                    legacy_exposed={r[0] for r in worker.db.execute("SELECT symbol FROM paper_positions WHERE exit_ts IS NULL UNION SELECT symbol FROM pending_signals")}
                    refresh_at=time.monotonic()+5
                active_venue=bus.get("shortedge:active_venue") or "BITUNIX"
                eligible_raw=bus.get("shortedge:eligible_symbols")
                eligible=set(json.loads(eligible_raw)) if eligible_raw else set()
                rank_raw=bus.get("shortedge:market_ranks")
                market_ranks=json.loads(rank_raw) if rank_raw else {}
                reference_cache={}
                def reference_lookup(raw):
                    if raw not in reference_cache:
                        value=bus.get("shortedge:bitunix_reference:"+raw)
                        reference_cache[raw]=json.loads(value) if value else None
                    return reference_cache[raw]
                for event_id,symbol,trade_id,trade in batch:
                    fresh=entry_is_fresh(trade.ts,time.time())
                    if not fresh: stale_entries+=1
                    if (legacy_enabled and active_venue=="BITUNIX" and ":" not in symbol) or symbol in legacy_exposed:
                        worker.observe(symbol,trade)
                    else:
                        worker.heartbeat()
                    if dynamic.catalog and symbol not in warmed:
                        saved=bus.hget(state_key,symbol)
                        if saved:
                            for frame,bars in json.loads(saved):
                                frame=int(frame)
                                for bar in bars:
                                    if (bar[0]+1)*frame<=trade.ts:
                                        features.history[symbol,frame].append(bar)
                                        features.calculate(symbol,frame,features.history[symbol,frame])
                        for frame in (60,300,900,3600,14400,86400):
                            if features.history[symbol,frame]: continue
                            end=int(trade.ts//frame)*frame
                            retry_at[symbol,frame]=time.monotonic()+30
                            features.warm(symbol,frame,candle_series(candle_store,symbol,frame,end-256*frame,end),trade.ts)
                        warmed.add(symbol)
                        dirty_symbols.add(symbol)
                    if dynamic.catalog:
                        for frame in (60,300,900,3600,14400,86400):
                            key=(symbol,frame)
                            if time.monotonic()<retry_at.get(key,0): continue
                            retry_at[key]=time.monotonic()+30
                            end=int(trade.ts//frame)*frame
                            history=features.history[key]
                            if len(history)>=26 and history[-1][0]==int(end//frame)-1 and all(b[0]==a[0]+1 for a,b in zip(history,list(history)[1:])): continue
                            rows=candle_series(candle_store,symbol,frame,end-256*frame,end)
                            merged={int(row["ts"]//frame):[int(row["ts"]//frame),row["open"],row["close"],row["volume"],None,row["high"],row["low"]] for row in rows}
                            merged.update({bar[0]:bar for bar in history if (bar[0]+1)*frame<=end})
                            contiguous=[]
                            bucket=int(end//frame)-1
                            while bucket in merged and len(contiguous)<256:
                                contiguous.append(merged[bucket])
                                bucket-=1
                            if len(contiguous)==len(history) and all(a[0]==b[0] for a,b in zip(reversed(contiguous),history)): continue
                            if not contiguous: continue
                            history.clear()
                            features.zones.pop(key,None)
                            features.structure.pop(key,None)
                            for feature in list(features.values[symbol]):
                                if feature[1]==frame: features.values[symbol].pop(feature,None)
                            for bar in reversed(contiguous):
                                history.append(bar)
                                features.calculate(symbol,frame,history)
                            warm_recovered+=1
                    feature_values=features.observe(symbol,trade) if dynamic.catalog else {}
                    # The smallest live OHLC bucket gives exit handling a
                    # range, not just the final tick.  This catches levels
                    # touched between two stream messages.
                    live_range=None
                    if dynamic.catalog:
                        for frame in sorted(frame for (sym, frame) in features.current if sym == symbol):
                            bar=features.current.get((symbol,frame))
                            if bar is not None:
                                live_range=(bar[5],bar[6])
                                break
                    dynamic.observe(symbol,trade.ts,trade.price,feature_values,allow_entries=fresh and (symbol.split(":",1)[0] if ":" in symbol else "BITUNIX")==active_venue and (active_venue=="BITUNIX" or symbol in eligible),market_ranks=market_ranks,reference_lookup=reference_lookup,bar_high=live_range[0] if live_range else None,bar_low=live_range[1] if live_range else None)
                    if dynamic.catalog: dirty_symbols.add(symbol)
                    count+=1
                timings["execute"]+=time.monotonic()-started
                started=time.monotonic()
                worker.flush()
                dynamic.flush_prices()
                timings["checkpoint"]+=time.monotonic()-started
                started=time.monotonic()
                ids=[event_id for event_id,_,_,_ in batch]
                with bus.pipeline(transaction=True) as pipe:
                    pipe.xack(STREAM,GROUP,*ids)
                    pipe.xdel(STREAM,*ids)
                    pipe.execute()
                timings["redis"]+=time.monotonic()-started
            if time.monotonic()>=snapshot_at:
                snapshot_at=time.monotonic()+10
                if dirty_symbols:
                    by_symbol={}
                    for (sym,frame),bars in features.history.items():
                        if sym in dirty_symbols and bars: by_symbol.setdefault(sym,[]).append([frame,list(bars)])
                    with bus.pipeline(transaction=False) as pipe:
                        for symbol in dirty_symbols:
                            state=by_symbol.get(symbol,[])
                            if state: pipe.hset(state_key,symbol,json.dumps(state))
                        pipe.execute()
                    dirty_symbols.clear()
            if time.monotonic()-last>=60:
                log.info("EXECUTION | processed=%d | queue=%d | active_scanners=%d",count,bus.xlen(STREAM),len(dynamic.catalog))
                oldest=bus.xrange(STREAM,count=1)
                lag=max(0,time.time()-float(oldest[0][1]["ts"])) if oldest else 0
                log.info("PERFORMANCE | rate=%.1f/s | oldest_event_age=%.1fs | stage_seconds=%s",count/(time.monotonic()-last),lag,{k:round(v,2) for k,v in timings.items()})
                readiness={}
                now=time.time()
                for (symbol,frame),bars in features.history.items():
                    venue=symbol.split(":",1)[0] if ":" in symbol else "BITUNIX"
                    counts=readiness.setdefault(venue,{}).setdefault(frame,{"series":0,"ready":0})
                    counts["series"]+=1
                    if len(bars)>=26 and bars[-1][0]==int(now//frame)-1: counts["ready"]+=1
                log.info("INDICATOR READINESS | %s",readiness)
                log.info("ENTRY FRESHNESS | suppressed_ticks=%d",stale_entries)
                stale_entries=0
                log.info("CANDLE RECOVERY | refreshed_series=%d",warm_recovered)
                warm_recovered=0
                count=0
                timings=dict.fromkeys(timings,0.)
                last=time.monotonic()
    finally:
        candle_store.close()
        recorder.close()
        worker.paper.account.db.close()
        dynamic.db.close()
        bus.close()
        guard.close()
if __name__=="__main__":
    from logging_setup import configure
    configure()
    main()
