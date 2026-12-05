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
        observed=0
        markets=set()
        clocks={}
        checks=Counter()
        passed=Counter()
        missing=Counter()
        try:
            for row in rows:
                ts=row["ts"]
                observed+=1
                if progress and observed%5000==0: progress(ts,ticks,len(markets))
                if ts>=end: break
                trade=Trade(ts,row["price"],row["size"],row["aggressor"])
                values=features.observe(row["symbol"],trade)
                if ts>=start:
                    ticks+=1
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
                    worker.observe(row["symbol"],ts,trade.price,values,trade.size)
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

def candle_screen(store,spec,start,end,max_symbols=None):
    """Preliminary single-timeframe OHLCV test, never an admission decision."""
    from collections import deque
    from dynamic import direction
    frames={r["frame"] for rules in spec["entries"].values() for r in rules}
    if len(frames)!=1 or "sequence" in spec or spec.get("management") or spec.get("execution") or spec.get("risk") or any(r["feature"] in {"cvd_imbalance","funding_rate","book_imbalance","bull_flow_divergence","bear_flow_divergence"} for rules in spec["entries"].values() for r in rules):
        return {"status":"requires_tick_replay"}
    frame=next(iter(frames))
    symbols=store.db.execute("SELECT symbol FROM historical_candles WHERE frame=? AND ts>=? AND ts<? GROUP BY symbol HAVING count(*)>=64 ORDER BY symbol",(frame,start,end)).fetchall()
    if max_symbols is not None: symbols=symbols[:max_symbols]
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
        for b in store.series(symbol,frame,start-64*frame,end):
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
            if ts+frame>=start and position is None and len(history)>=26:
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

def enqueue_research(path,trade_path=None):
    """Freeze prospective holdouts after candidate registration; never recycle final data."""
    from jobs import Jobs,style
    from lifecycle import VERSION
    f=Factory(path)
    jobs=Jobs(path)
    try:
        for candidate in f.db.execute("SELECT * FROM strategy_registry ORDER BY created_ts,id"):
            spec=json.loads(candidate['definition'])
            # The hypothesis is frozen before the final window begins. 21-day
            # exploration plus 21-day prospective holdout allows daily uncertainty.
            boundary=candidate['created_ts']+spec['hold_seconds']
            jobs.enqueue(VERSION+':'+candidate['id'],'replay',{
                'strategy_id':candidate['id'],'spec':spec,'start':candidate['created_ts']-21*86400,
                'split':boundary,'end':boundary+21*86400,'version':VERSION},style(spec))
    finally:
        f.db.close()
        jobs.db.close()


def run_candidate(path,trade_path,job):
    from storage import trade_pages
    from jobs import Jobs
    from lifecycle import Lifecycle
    from statistics_research import qualify
    source=Recorder(trade_path)
    jobs=Jobs(path)
    f=Factory(path)
    live=DynamicWorker(path)
    life=Lifecycle(path)
    payload=job['payload']
    id=payload['strategy_id']
    spec=payload['spec']
    start,split,end=(payload[k] for k in ('start','split','end'))
    try:
        bounds=source.db.execute('SELECT min(ts),max(ts) FROM trades').fetchone()
        if bounds[0] is None or bounds[0]>start or bounds[1]<end:
            with jobs.db:
                jobs.db.execute("UPDATE research_jobs SET status='queued',available=?,detail=?,owner=NULL WHERE id=? AND owner=?",(__import__('time').time()+3600,'Awaiting 21-day prospective holdout and exploratory history',job['id'],job['owner']))
                # Data unavailability is not a failed hypothesis or a failed attempt.
                jobs.db.execute('UPDATE research_jobs SET attempts=attempts-1 WHERE id=?',(job['id'],))
            return {'status':'insufficient_data'}
        life.set(id,'backtesting','Frozen exploratory and prospective windows')
        warmup=64*max(r['frame'] for rules in spec['entries'].values() for r in rules)
        def replay(lo,hi,definition=spec,phase='backtest'):
            def progress(ts,n,m):
                jobs.heartbeat(job,max(0,min(1,(ts-start)/(end-start))),phase+': '+str(n)+' ticks')
            jobs.heartbeat(job,detail=phase)
            return evaluate(trade_pages(source.db,lo-warmup,hi),id,definition,lo,hi,progress)
        train_end=split-spec['hold_seconds']
        train=replay(start,train_end)
        folds=[]
        width=(train_end-start)/3
        for i in range(3):
            folds.append(replay(start+i*width,start+(i+1)*width,phase='rolling_exploration'))
        # Final results are excluded from machine research memory; no adaptive retries.
        life.set(id,'validation','Prospective final test, definition frozen before window')
        holdout=replay(split,end,phase='final_holdout')
        trials=f.db.execute('SELECT count(*) FROM strategy_registry').fetchone()[0]
        reasons=qualify(train,holdout,folds,trials)
        stressed=json.loads(json.dumps(spec))
        execution=stressed.setdefault('execution',{})
        execution['fee_bps']=min(100,execution.get('fee_bps',6)*2)
        execution['slippage_bps']=min(100,execution.get('slippage_bps',5)*2)
        stress=replay(start,train_end,stressed,'cost_stress')
        if (stress['expectancy_usd'] or 0)<=0: reasons.append('execution_cost_stress_failed')
        train['rolling_windows']=folds
        train['cost_stress']=stress
        holdout.update(admission_reasons=reasons,eligible_for_paper=not reasons,methodology=payload['version'],prospective=True)
        jobs.heartbeat(job,1,'Committing results')
        f.evidence(id,'backtest',start,train_end,train)
        f.evidence(id,'holdout',split,end,holdout)
        if not reasons:
            live.activate(id,spec)
            life.set(id,'forward_testing','Qualified prospective validation')
        else:
            life.set(id,'rejected',','.join(reasons))
        result={'id':id,'eligible_for_paper':not reasons,'reasons':reasons}
        jobs.finish(job,result)
        return result
    except Exception as exc:
        jobs.finish(job,{'error_type':type(exc).__name__},error=True)
        return {'status':'failed','error_type':type(exc).__name__}
    finally:
        for db in (source.db,jobs.db,f.db,live.db,life.db): db.close()


def run(path,trade_path=None,max_candidates=5):
    from jobs import Jobs
    from concurrent.futures import ProcessPoolExecutor,ThreadPoolExecutor
    import multiprocessing
    enqueue_research(path,trade_path)
    jobs=Jobs(path)
    workers=max(1,min(4,int(os.environ.get('BACKTEST_WORKERS','2'))))
    try:
        claimed=[]
        for _ in range(min(max_candidates,workers)):
            job=jobs.claim('replay')
            if job: claimed.append(job)
        backend=os.environ.get('BACKTEST_EXECUTOR','process')
        executor=ProcessPoolExecutor if backend=='process' else ThreadPoolExecutor
        kwargs={'mp_context':multiprocessing.get_context('spawn')} if backend=='process' else {}
        with executor(max_workers=workers,**kwargs) as pool:
            futures=[pool.submit(run_candidate,path,trade_path or path,job) for job in claimed]
            results=[future.result() for future in futures]
        return {'status':'complete','results':results}
    finally: jobs.db.close()
