"""Bounded historical replay using the same paper execution logic as forward testing."""
import json
import tempfile
import os
from factory import Factory
from dynamic import DynamicWorker
from features import Features
from recorder import Recorder
from reversal import Trade

def evaluate(rows,id,spec,start,end,progress=None):
    with tempfile.TemporaryDirectory() as tmp:
        worker=DynamicWorker(os.path.join(tmp,"replay.sqlite"),buffered=True)
        features=Features()
        import time
        from collections import Counter
        from dynamic import OPS
        started=time.monotonic()
        ticks=0
        markets=set()
        clocks={}
        checks=Counter()
        passed=Counter()
        missing=Counter()
        try:
            for row in rows:
                ts=row["ts"]
                if ts>=end: break
                trade=Trade(ts,row["price"],row["size"],row["aggressor"])
                values=features.observe(row["symbol"],trade)
                if ts>=start:
                    ticks+=1
                    if progress and ticks%100000==0: progress(ts,ticks,len(markets))
                    markets.add(row["symbol"])
                    for side,rules in spec["entries"].items():
                        for i,rule in enumerate(rules):
                            frame=rule["frame"]
                            key=(rule["feature"],frame)
                            bar=values.get(("_bar_end",frame))
                            label=f"{side}:{i}:{rule['feature']}:{frame}"
                            clock=(row["symbol"],label)
                            if bar is None or not 0<=ts-bar<frame or clocks.get(clock)==bar: continue
                            clocks[clock]=bar
                            checks[label]+=1
                            if key not in values: missing[label]+=1
                            elif OPS[rule["op"]](values[key],rule["value"]): passed[label]+=1
                    if not getattr(worker,"_activated",False):
                        worker.activate(id,spec)
                        worker._activated=True
                    worker.observe(row["symbol"],ts,trade.price,values)
            worker.flush_prices()
            positions=worker.db.execute("SELECT * FROM research_positions").fetchall()
            closed=[p for p in positions if p["exit_ts"] is not None]
            pnl=sum(p["realized"] for p in closed)
            from feedback import metrics
            summary=metrics(positions)
            import math
            from collections import defaultdict
            daily=defaultdict(float)
            by_symbol=defaultdict(float)
            for p in closed:
                daily[int(p["exit_ts"]//86400)]+=p["realized"]
                by_symbol[p["symbol"]]+=p["realized"]
            days=[daily.get(d,0.) for d in range(int(start//86400),int((end-1)//86400)+1)]
            positive=sum(max(0,x) for x in by_symbol.values())
            concentration=max((max(0,x) for x in by_symbol.values()),default=0)/positive if positive else None
            summary["robustness"]={"active_days":len(daily),"profitable_days":sum(x>0 for x in days),"calendar_days":len(days),"symbols_traded":len(by_symbol),"largest_positive_symbol_share":concentration,"worst_day_usd":min(days,default=0),"daily_pnl":days}
            if len(days)>=3:
                import statistics
                sd=statistics.stdev(days)
                summary["robustness"]["daily_mean_lower_bound_approx"]=statistics.mean(days)-2*sd/math.sqrt(len(days))
            return {**summary,"diagnostics":{"ticks":ticks,"markets":len(markets),"seconds":round(time.monotonic()-started,2),"rules":{k:{"checked":n,"passed":passed[k],"missing":missing[k]} for k,n in checks.items()}},"closed":len(closed),"open":len(positions)-len(closed),"net_pnl_before_funding":pnl,
                    "expectancy_usd":pnl/len(closed) if closed else None,
                    "funding_modelled":False}
        finally:
            worker.db.close()

def candle_screen(store,spec,start,end,max_symbols=30):
    """Preliminary single-timeframe OHLCV test, never an admission decision."""
    from collections import deque
    from dynamic import direction
    frames={r["frame"] for rules in spec["entries"].values() for r in rules}
    if len(frames)!=1 or "sequence" in spec or spec.get("management") or any(r["feature"] in {"cvd_imbalance","funding_rate","book_imbalance","bull_flow_divergence","bear_flow_divergence"} for rules in spec["entries"].values() for r in rules):
        return {"status":"requires_tick_replay"}
    frame=next(iter(frames))
    symbols=store.db.execute("SELECT symbol FROM historical_candles WHERE frame=? AND ts>=? AND ts<? GROUP BY symbol HAVING count(*)>=64 ORDER BY symbol LIMIT ?",(frame,start,end,max_symbols)).fetchall()
    pnls=[]
    unresolved=0
    tested=0
    for row in symbols:
        symbol=row[0]
        features=Features()
        history=deque(maxlen=64)
        pending=None
        position=None
        previous=None
        tested+=1
        for b in store.series(symbol,frame,start,end):
            ts=b["ts"]
            if previous is not None and ts!=previous+frame:
                if position:
                    sign,entry,entered,stop,target=position
                    fill=b["open"]*(1-sign*.0005)
                    pnls.append(100*sign*(fill/entry-1)-.06-.06*fill/entry)
                history.clear()
                features.values.clear()
                features.zones.clear()
                features.structure.clear()
                pending=None
                position=None
            previous=ts
            if pending and position is None:
                sign=1 if pending=="long" else -1
                entry=b["open"]*(1+sign*.0005)
                position=(sign,entry,ts,entry*(1-sign*spec["stop_pct"]),entry*(1+sign*spec["target_pct"]))
            pending=None
            if position:
                sign,entry,entered,stop,target=position
                hit_stop=b["low"]<=stop if sign==1 else b["high"]>=stop
                hit_target=b["high"]>=target if sign==1 else b["low"]<=target
                exit_price=None
                if hit_stop: exit_price=min(stop,b["open"]) if sign==1 else max(stop,b["open"])
                elif hit_target: exit_price=target
                elif ts+frame-entered>=spec["hold_seconds"]: exit_price=b["close"]
                if exit_price is not None:
                    fill=exit_price*(1-sign*.0005)
                    pnls.append(100*sign*(fill/entry-1)-.06-.06*fill/entry)
                    position=None
            history.append([int(ts//frame),b["open"],b["close"],b["volume"],0.,b["high"],b["low"]])
            features.calculate(symbol,frame,history)
            if position is None and len(history)>=26:
                pending=direction(spec,features.values[symbol])
        if position: unresolved+=1
    return {"unresolved_positions":unresolved,"status":"preliminary" if tested else "insufficient_candles","symbols":tested,"closed":len(pnls),"net_pnl_before_funding":sum(pnls),"expectancy_usd":sum(pnls)/len(pnls) if pnls else None,"funding_modelled":False,"independent_symbol_positions":True}

def run_screens(path,max_candidates=5):
    import time
    from candles import Candles
    f=Factory(path)
    store=Candles(path)
    try:
        end=time.time()
        start=end-30*86400
        rows=f.db.execute("SELECT * FROM strategy_registry s WHERE NOT EXISTS (SELECT 1 FROM strategy_evidence e WHERE e.strategy_id=s.id AND e.phase='screen') ORDER BY created_ts,id LIMIT ?",(max_candidates,)).fetchall()
        results=[]
        for row in rows:
            result=candle_screen(store,json.loads(row["definition"]),start,end)
            if result["status"]!="insufficient_candles":
                f.evidence(row["id"],"screen",start,end,result)
            results.append({"id":row["id"],**result})
        return results
    finally:
        store.close()
        f.db.close()

def run(path,trade_path=None,max_candidates=5):
    f=Factory(path)
    recorder=Recorder(trade_path or path)
    live=DynamicWorker(path)
    try:
        bounds=recorder.db.execute("SELECT min(ts),max(ts) FROM trades").fetchone()
        if bounds[0] is None or bounds[1] is None: return {"status":"insufficient_data"}
        end=bounds[1]
        start=max(bounds[0],end-7*86400)
        def replay():
            return recorder.db.execute("SELECT * FROM trades WHERE ts>=? AND ts<? ORDER BY ts,symbol,trade_id",(start,end))
        if end-start<86400: return {"status":"insufficient_history"}
        split=start+(end-start)*.7
        candidates=f.db.execute("""SELECT * FROM strategy_registry s WHERE NOT EXISTS
          (SELECT 1 FROM strategy_evidence e WHERE e.strategy_id=s.id AND e.phase='holdout')
          ORDER BY created_ts,id LIMIT ?""",(max_candidates,)).fetchall()
        f.db.execute("CREATE TABLE IF NOT EXISTS backtest_progress(strategy_id TEXT PRIMARY KEY,phase TEXT NOT NULL,progress REAL NOT NULL,ticks INTEGER NOT NULL,markets INTEGER NOT NULL,updated_ts REAL NOT NULL)")
        f.db.commit()
        import time
        def report(id,phase,start,end,ts,ticks,markets):
            with f.db:
                f.db.execute("INSERT INTO backtest_progress VALUES(?,?,?,?,?,?) ON CONFLICT(strategy_id) DO UPDATE SET phase=excluded.phase,progress=excluded.progress,ticks=excluded.ticks,markets=excluded.markets,updated_ts=excluded.updated_ts",(id,phase,max(0.,min(1.,(ts-start)/(end-start))),ticks,markets,time.time()))
        results=[]
        import logging
        log=logging.getLogger(__name__)
        # Each replay owns its database connection and temporary execution ledger.
        from concurrent.futures import ThreadPoolExecutor
        def test_candidate(candidate):
            id=candidate["id"]
            spec=json.loads(candidate["definition"])
            source=Recorder(trade_path or path)
            try:
                def rows():
                    return source.db.execute("SELECT * FROM trades WHERE ts>=? AND ts<? ORDER BY ts,symbol,trade_id",(start,end))
                progress_db=Factory(path)
                try:
                    def update(phase,lo,hi,ts,n,m):
                        with progress_db.db:
                            progress_db.db.execute("INSERT INTO backtest_progress VALUES(?,?,?,?,?,?) ON CONFLICT(strategy_id) DO UPDATE SET phase=excluded.phase,progress=excluded.progress,ticks=excluded.ticks,markets=excluded.markets,updated_ts=excluded.updated_ts",(id,phase,max(0.,min(1.,(ts-lo)/(hi-lo))),n,m,time.time()))
                    update("train",start,split,start,0,0)
                    train=evaluate(rows(),id,spec,start,split,lambda ts,n,m:update("train",start,split,ts,n,m))
                    update("holdout",split,end,split,0,0)
                    holdout=evaluate(rows(),id,spec,split,end,lambda ts,n,m:update("holdout",split,end,ts,n,m))
                    return train,holdout
                finally:
                    progress_db.db.close()
            finally:
                source.close()
        workers=max(1,min(4,int(os.environ.get("BACKTEST_WORKERS","2"))))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            for candidate in candidates:
                report(candidate["id"],"queued",start,end,start,0,0)
            futures=[pool.submit(test_candidate,candidate) for candidate in candidates]
            evaluations=[]
            for candidate,future in zip(candidates,futures):
                try: evaluations.append(future.result())
                except Exception:
                    log.exception("Candidate replay failed: %s",candidate["id"][:12])
                    report(candidate["id"],"error",start,end,start,0,0)
                    evaluations.append(None)
        for candidate,evaluation in zip(candidates,evaluations):
            if evaluation is None: continue
            train,holdout=evaluation
            id=candidate["id"]
            spec=json.loads(candidate["definition"])
            f.evidence(id,"backtest",start,split,train)
            reasons=[]
            for label,m in (("train",train),("holdout",holdout)):
                if m["closed"]<30: reasons.append(label+":insufficient_trades")
                if m["expectancy_usd"] is None or m["expectancy_usd"]<=0: reasons.append(label+":nonpositive_expectancy")
                if m["open"]: reasons.append(label+":unresolved_positions")
                robustness=m["robustness"]
                if robustness["active_days"]<2: reasons.append(label+":insufficient_active_days")
                if robustness["symbols_traded"]<3: reasons.append(label+":insufficient_symbol_diversity")
                share=robustness["largest_positive_symbol_share"]
                if share is not None and share>.75: reasons.append(label+":concentrated_profit")
            eligible=not reasons
            holdout["admission_reasons"]=reasons
            holdout["eligible_for_paper"]=eligible
            f.evidence(id,"holdout",split,end,holdout)
            if eligible: live.activate(id,spec)
            report(id,"complete",split,end,end,holdout["diagnostics"]["ticks"],holdout["diagnostics"]["markets"])
            results.append({"id":id,"eligible_for_paper":eligible,"train":train,"holdout":holdout})
        return {"status":"complete","results":results}
    finally:
        live.db.close()
        recorder.close()
        f.db.close()
