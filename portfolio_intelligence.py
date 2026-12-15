"""Bounded portfolio diagnostics from actual recorded paper entries and closes."""
import math
import time
from collections import defaultdict
from itertools import combinations

DAY=86400
ENTRY_BUCKET=300
MAX_ROWS=20000

def correlation(x,y):
    if len(x)!=len(y) or len(x)<7:return None
    if sum(v!=0 for v in x)<3 or sum(v!=0 for v in y)<3:return None
    a=sum(x)/len(x);b=sum(y)/len(y)
    dx=[v-a for v in x];dy=[v-b for v in y]
    va=sum(v*v for v in dx);vb=sum(v*v for v in dy)
    if va<=0 or vb<=0:return None
    return max(-1.,min(1.,sum(u*v for u,v in zip(dx,dy))/math.sqrt(va*vb)))

def report(db,strategy_ids,days=30,now=None):
    from assistant_queries import _resolve
    if not isinstance(strategy_ids,list) or not 2<=len(strategy_ids)<=5:raise ValueError("Choose two to five paper strategy IDs")
    if type(days) is not int or not 7<=days<=30:raise ValueError("Choose 7 to 30 days")
    now=time.time() if now is None else float(now)
    if not math.isfinite(now) or now<0:raise ValueError("Invalid observation time")
    ids=list(dict.fromkeys(_resolve(db,s) for s in strategy_ids))
    if len(ids)!=len(strategy_ids):raise ValueError("Select distinct strategies")
    placeholders=",".join("?" for _ in ids)
    accounts={r["id"]:dict(r) for r in db.execute(
        "SELECT a.id,a.initial_balance,s.created_ts FROM research_accounts a JOIN strategy_registry s ON s.id=a.id WHERE a.id IN ("+placeholders+")",tuple(ids))}
    if len(accounts)!=len(ids):raise ValueError("All strategies must have paper accounts")
    end=int(now//DAY)*DAY
    created=[]
    for a in accounts.values():
        ts=float(a["created_ts"]);balance=float(a["initial_balance"])
        if not math.isfinite(ts) or not 0<=ts<=now or not math.isfinite(balance) or balance<=0:raise ValueError("Invalid paper account metadata")
        created.append(math.ceil(ts/DAY)*DAY)
    start=max(end-days*DAY,*created)
    count=max(0,(end-start)//DAY)
    base={"strategy_ids":ids,"observed_ts":now,"start_ts":start,"end_ts":end,"complete_common_utc_days":count,
          "note":"Daily realized paper P&L divided by initial balance; zero denotes no recorded closes, not verified absence of signals. Excludes partial UTC days and days before all selected accounts existed. Same venue-qualified symbol, side and five-minute entry bucket measures recorded co-entry overlap, not exact simultaneous fills or signal correlation. No backtest, live portfolio inference or profitability claim."}
    if not count:return {**base,"status":"insufficient_common_history","pairs":[]}
    closes=db.execute("SELECT account_id,exit_ts,realized FROM research_positions WHERE account_id IN ("+placeholders+") AND exit_ts>=? AND exit_ts<? ORDER BY exit_ts,id LIMIT ?",(*ids,start,end,MAX_ROWS+1)).fetchall()
    entries=db.execute("SELECT account_id,entry_ts,symbol,side FROM research_positions WHERE account_id IN ("+placeholders+") AND entry_ts>=? AND entry_ts<? ORDER BY entry_ts,id LIMIT ?",(*ids,start,end,MAX_ROWS+1)).fetchall()
    if len(closes)>MAX_ROWS or len(entries)>MAX_ROWS:return {**base,"status":"row_limit","pairs":[]}
    series={s:[0.]*count for s in ids};events=defaultdict(set);trade_counts=defaultdict(int);excluded=defaultdict(int)
    for row in closes:
        value=float(row["realized"])
        if not math.isfinite(value):raise ValueError("Invalid realized paper P&L")
        i=int((row["exit_ts"]-start)//DAY)
        series[row["account_id"]][i]+=value/float(accounts[row["account_id"]]["initial_balance"])
    for row in entries:
        s=row["account_id"];symbol=row["symbol"];side=row["side"]
        trade_counts[s]+=1
        if not isinstance(symbol,str) or ":" not in symbol or side not in ("long","short"):
            excluded[s]+=1;continue
        events[s].add((symbol,side,int(row["entry_ts"]//ENTRY_BUCKET)))
    pairs=[]
    for a,b in combinations(ids,2):
        x,y=series[a],series[b]
        shared=len(events[a]&events[b]);union=len(events[a]|events[b])
        pairs.append({"a":a,"b":b,"daily_realized_pnl_correlation":correlation(x,y),
                      "a_nonzero_days":sum(v!=0 for v in x),"b_nonzero_days":sum(v!=0 for v in y),
                      "shared_entry_buckets":shared,"union_entry_buckets":union,
                      "entry_bucket_jaccard":shared/union if union else None,
                      "a_entry_buckets":len(events[a]),"b_entry_buckets":len(events[b])})
    return {**base,"status":"observed","closed_rows":len(closes),"entry_rows":len(entries),
            "accounts":[{"id":s,"entries":trade_counts[s],"entries_without_qualified_symbol_or_side":excluded[s]} for s in ids],
            "pairs":pairs}
