"""Forward research snapshots. Closed-trade metrics are not marked equity."""
import math
import time
from factory import Factory
from universal import UniversalLedger

def metrics(rows):
    closed=sorted((p for p in rows if p["exit_ts"] is not None),key=lambda p:(p["exit_ts"],p["id"]))
    pnl=[p["realized"] for p in closed]
    gains=sum(x for x in pnl if x>0)
    losses=-sum(x for x in pnl if x<0)
    equity=peak=drawdown=0.
    for x in pnl:
        equity+=x
        peak=max(peak,equity)
        drawdown=max(drawdown,peak-equity)
    sides={}
    for side in ("long","short"):
        values=[p["realized"] for p in closed if p["side"]==side]
        sides[side]={"closed":len(values),"net_pnl":sum(values)}
    return {"closed":len(closed),"open":len(rows)-len(closed),"net_pnl_before_funding":sum(pnl),
            "expectancy_usd":sum(pnl)/len(pnl) if pnl else None,
            "win_rate":sum(x>0 for x in pnl)/len(pnl) if pnl else None,
            "profit_factor":gains/losses if losses else None,
            "closed_pnl_drawdown":drawdown,"sides":sides,"funding_modelled":False}

def snapshot(path,now=None):
    end=int((time.time() if now is None else now)//86400)*86400
    f=Factory(path)
    ledger=UniversalLedger(path)
    try:
        ids=f.db.execute("SELECT id,parent_id FROM strategy_registry").fetchall()
        count=0
        for row in ids:
            id=row["id"]
            positions=ledger.db.execute("SELECT * FROM research_positions WHERE account_id=? AND entry_ts<?",(id,end)).fetchall()
            if not positions: continue
            start=min(p["entry_ts"] for p in positions)
            if start>=end: continue
            visible=[]
            for p in positions:
                p=dict(p)
                if p["exit_ts"] is not None and p["exit_ts"]>=end:
                    p["exit_ts"]=None
                visible.append(p)
            m=metrics(visible)
            m["parent_id"]=row["parent_id"]
            m["sample_status"]="limited" if m["closed"]<30 else "research_sample"
            f.evidence(id,"forward",start,end,m)
            count+=1
        return {"snapshots":count,"end":end}
    finally:
        ledger.db.close()
        f.db.close()
