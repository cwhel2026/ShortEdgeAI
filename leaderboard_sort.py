"""Display-only ranking. Does not affect execution, eligibility or strategy selection."""
import math
SORTS={"return":"Return %","balance":"Balance","win":"Win rate","pf":"Profit factor","pnl":"Net P&L","expectancy":"Expectancy","closed":"Closed trades","open":"Open trades","drawdown":"Closed P&L drawdown","today":"Today's realised P&L","week":"7-day realised P&L","month":"30-day realised P&L"}
METRICS={"win":"win_rate","pf":"profit_factor","pnl":"net_pnl_before_funding","expectancy":"expectancy_usd","closed":"closed","open":"open","drawdown":"closed_pnl_drawdown","today":"pnl_today","week":"pnl_7d","month":"pnl_30d"}
SCOPES=("all","long","short","reverse","24/7","pump","scalp","swing","intraday")

def rank_rows(rows,sort="return",order="desc",minimum=0,scope="all",status="current"):
    if sort not in SORTS or order not in ("asc","desc") or minimum not in (0,10,25,50,100) or scope not in SCOPES or status not in ("current","all","legacy","retired"):
        raise ValueError("Invalid leaderboard options")
    def included(r):
        a=r.get("account") or {}; m=r.get("metrics") or {}
        if m.get("closed",0)<minimum: return False
        if status=="current" and (a.get("initial_balance")!=1000 or r.get("retirement")): return False
        if status=="legacy" and a.get("initial_balance") in (None,1000): return False
        if status=="retired" and not r.get("retirement"): return False
        if scope in ("long","short") and r.get("direction") not in (scope,"both"): return False
        if scope=="reverse" and not r.get("reverse_of"): return False
        if scope=="24/7" and not r.get("hypothesis","").startswith("24/7 top-5 clone of "): return False
        if scope=="pump" and (r.get("execution") or {}).get("market")!="pump_swings": return False
        if scope in ("scalp","swing","intraday") and r.get("style")!=scope: return False
        return True
    def value(r):
        a=r.get("account") or {}; m=r.get("metrics") or {}
        v=r.get("account_return_pct") if sort=="return" else a.get("balance") if sort=="balance" else m.get(METRICS[sort])
        return v if isinstance(v,(int,float)) and math.isfinite(v) else None
    def key(r):
        v=value(r)
        return (v is None,0 if v is None else -v if order=="desc" else v,r["id"])
    return [{**r,"display_rank":i} for i,r in enumerate(sorted((r for r in rows if included(r)),key=key),1)]

def period_metrics(rows,now):
    day=math.floor(now/86400)*86400
    closed=[p for p in rows if p["exit_ts"] is not None and p["exit_ts"]<=now]
    return {name:sum(p["realized"] for p in closed if p["exit_ts"]>=start) for name,start in
        (("pnl_today",day),("pnl_7d",now-7*86400),("pnl_30d",now-30*86400))}
