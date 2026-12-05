"""Bounded historical replay using the same paper execution logic as forward testing."""
import json
import tempfile
import os
from factory import Factory
from dynamic import DynamicWorker
from features import Features
from recorder import Recorder
from reversal import Trade

def evaluate(rows,id,spec,start,end):
    with tempfile.TemporaryDirectory() as tmp:
        worker=DynamicWorker(os.path.join(tmp,"replay.sqlite"),buffered=True)
        features=Features()
        try:
            for row in rows:
                ts=row["ts"]
                if ts>=end: break
                trade=Trade(ts,row["price"],row["size"],row["aggressor"])
                values=features.observe(row["symbol"],trade)
                if ts>=start:
                    if not getattr(worker,"_activated",False):
                        worker.activate(id,spec)
                        worker._activated=True
                    worker.observe(row["symbol"],ts,trade.price,values)
            worker.flush_prices()
            positions=worker.db.execute("SELECT * FROM research_positions").fetchall()
            closed=[p for p in positions if p["exit_ts"] is not None]
            pnl=sum(p["realized"] for p in closed)
            return {"closed":len(closed),"open":len(positions)-len(closed),"net_pnl_before_funding":pnl,
                    "expectancy_usd":pnl/len(closed) if closed else None,
                    "funding_modelled":False}
        finally:
            worker.db.close()

def run(path,trade_path=None,max_candidates=5):
    f=Factory(path)
    recorder=Recorder(trade_path or path)
    live=DynamicWorker(path)
    try:
        bounds=recorder.db.execute("SELECT min(ts),max(ts),count(*) FROM trades").fetchone()
        if bounds[2]<1000: return {"status":"insufficient_data"}
        end=bounds[1]
        start=max(bounds[0],end-7*86400)
        def replay():
            return recorder.db.execute("SELECT * FROM trades WHERE ts>=? AND ts<? ORDER BY ts,symbol,trade_id",(start,end))
        if end-start<86400: return {"status":"insufficient_history"}
        split=start+(end-start)*.7
        candidates=f.db.execute("""SELECT * FROM strategy_registry s WHERE NOT EXISTS
          (SELECT 1 FROM strategy_evidence e WHERE e.strategy_id=s.id AND e.phase='holdout')
          ORDER BY created_ts,id LIMIT ?""",(max_candidates,)).fetchall()
        results=[]
        import logging
        log=logging.getLogger(__name__)
        for candidate in candidates:
            id=candidate["id"]
            spec=json.loads(candidate["definition"])
            log.info("BACKTEST | candidate=%s | phase=train",id[:12])
            train=evaluate(replay(),id,spec,start,split)
            log.info("BACKTEST | candidate=%s | phase=holdout | train=%s",id[:12],train)
            holdout=evaluate(replay(),id,spec,split,end)
            f.evidence(id,"backtest",start,split,train)
            eligible=all(m["closed"]>=30 and m["expectancy_usd"]>0 and m["open"]==0 for m in (train,holdout))
            holdout["eligible_for_paper"]=eligible
            f.evidence(id,"holdout",split,end,holdout)
            if eligible: live.activate(id,spec)
            results.append({"id":id,"eligible_for_paper":eligible,"train":train,"holdout":holdout})
        return {"status":"complete","results":results}
    finally:
        live.db.close()
        recorder.close()
        f.db.close()
