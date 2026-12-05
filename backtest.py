"""Offline research runner; no live execution or profitability claims."""
import argparse
import json
from itertools import product
from recorder import Recorder
from research import ResearchEngine
from reversal import Trade
from strategy import StrategyLab

def metrics(rows):
    returns = [r["net_return_before_funding"] for r in rows]
    equity = peak = 1.0
    drawdown = 0.0
    for value in returns:
        equity *= max(0, 1 + value)
        peak = max(peak, equity)
        drawdown = max(drawdown, 1-equity/peak)
    return {"trades":len(returns),
            "win_rate":sum(x>0 for x in returns)/len(returns) if returns else None,
            "expectancy_before_funding":sum(returns)/len(returns) if returns else None,
            "sequential_trade_drawdown":drawdown,
            "sum_trade_returns":sum(returns)}

def run(db, symbol, start, end, params):
    engine = ResearchEngine()
    lab = StrategyLab(**params)
    rows = []
    for ts,price,size,side in db.execute(
        "SELECT ts,price,size,aggressor FROM trades WHERE symbol=? AND ts<? ORDER BY ts,rowid",
        (symbol,end)):
        trade = Trade(ts,price,size,side)
        research = engine.observe(symbol,trade)
        if ts >= start:
            rows.extend(lab.observe(symbol,trade,research))
    return {name:metrics([r for r in rows if r["strategy"]==name])
            for name in ("aggressive","balanced","conservative")}, len(lab.positions)

def experiment(db,symbol,split):
    bounds = db.execute("SELECT min(ts),max(ts) FROM trades WHERE symbol=?",(symbol,)).fetchone()
    if bounds[0] is None or not bounds[0]<split<bounds[1]:
        raise ValueError("Need data on both sides of split")
    candidates=[]
    for stop,target,hold in product((.02,.03,.05),(.04,.06,.10),(900,3600)):
        params={"stop_pct":stop,"target_pct":target,"max_hold":hold}
        stats,open_count=run(db,symbol,bounds[0],split,params)
        for name,m in stats.items():
            if m["trades"]>=30:
                candidates.append((m["expectancy_before_funding"],name,params,m,open_count))
    if not candidates:
        return {"status":"insufficient_training_trades","minimum_per_candidate":30}
    _,name,params,training,open_count=max(candidates,key=lambda x:x[0])
    validation,remaining=run(db,symbol,split,float("inf"),params)
    return {"status":"experimental","strategy":name,"parameters":params,
            "training":training,"holdout":validation[name],
            "training_open_positions_all_strategies":open_count,
            "holdout_open_positions_all_strategies":remaining,
            "limitations":["funding excluded","open positions excluded","not portfolio equity"]}

if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("database")
    p.add_argument("symbol")
    p.add_argument("split",type=float)
    a=p.parse_args()
    recorder=Recorder(a.database)
    try:
        print(json.dumps(experiment(recorder.db,a.symbol,a.split),indent=2))
    finally:
        recorder.close()
