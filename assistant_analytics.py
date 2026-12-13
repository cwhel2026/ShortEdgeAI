"""Read-only forward analytics. No model arithmetic or top-N sampling bias."""
import json
import re
import time
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo

PERIODS=("today","yesterday","week","month","lifetime")
TZ=ZoneInfo("Europe/London")

def window(period,now=None):
    now=time.time() if now is None else now
    current=datetime.fromtimestamp(now,TZ)
    midnight=current.replace(hour=0,minute=0,second=0,microsecond=0)
    if period=="today":start,end=midnight.timestamp(),now
    elif period=="yesterday":start,end=(midnight-timedelta(days=1)).timestamp(),midnight.timestamp()
    elif period=="week":start,end=now-7*86400,now
    elif period=="month":start,end=now-30*86400,now
    elif period=="lifetime":start,end=0.,now
    else:raise ValueError("Invalid period")
    return start,end

def name(definition,hypothesis=""):
    spec=json.loads(definition) if isinstance(definition,str) else definition or {}
    names=list(dict.fromkeys(str(r.get("feature","")).replace("_"," ").title() for rules in spec.get("entries",{}).values() for r in rules if r.get("feature")))
    label=" + ".join(names[:3]) or "Unnamed strategy"
    if spec.get("reverse_of"):label="Reverse · "+label
    if str(hypothesis).startswith("24/7 top-5 clone of "):label="24/7 · "+label
    return label+" · "+str(spec.get("direction","unknown")).title()

def performance(db,period="today",scope="current",limit=5,now=None,side=None,symbol=None,strategy_id=None):
    """All accounts aggregated before extrema; period P&L is closed trades,
    not lifetime cash balance or marked equity."""
    from assistant_queries import _scope,_resolve
    if type(limit) is not int or not 1<=limit<=30:raise ValueError("Invalid limit")
    now=time.time() if now is None else now
    start,end=window(period,now)
    filters=[_scope(scope)];params=[start,end]
    joins=["p.account_id=a.id","p.exit_ts>=?","p.exit_ts<?"]
    if side:
        if side not in ("long","short"):raise ValueError("Invalid side")
        joins.append("p.side=?");params.append(side)
    if symbol:
        if not re.fullmatch(r"[A-Z0-9_:-]{1,40}",symbol.upper()):raise ValueError("Invalid symbol")
        joins.append("UPPER(p.symbol) IN (?,?,?,?)")
        sym=symbol.upper();params.extend([sym,"BINANCE:"+sym,"BITUNIX:"+sym,"MEXC:"+sym])
    if strategy_id:
        filters.append("a.id=?");params.append(_resolve(db,strategy_id))
    sql="""SELECT a.id,s.definition,s.hypothesis,a.initial_balance,a.balance,
        COUNT(p.id) AS closed,COALESCE(SUM(p.realized),0) AS pnl,
        COALESCE(SUM(CASE WHEN p.realized>0 THEN 1 ELSE 0 END),0) AS wins,
        COALESCE(SUM(CASE WHEN p.realized<0 THEN 1 ELSE 0 END),0) AS losses,
        COALESCE(SUM(CASE WHEN p.realized>0 THEN p.realized ELSE 0 END),0) AS gross_profit,
        COALESCE(SUM(CASE WHEN p.realized<0 THEN -p.realized ELSE 0 END),0) AS gross_loss,
        COALESCE(SUM(p.entry_fee+p.exit_fee),0) AS fees
        FROM research_accounts a JOIN strategy_registry s ON s.id=a.id
        LEFT JOIN research_positions p ON """+" AND ".join(joins)+" WHERE "+" AND ".join(filters)+""" GROUP BY a.id,s.definition,s.hypothesis,a.initial_balance,a.balance"""
    rows=[]
    for row in db.execute(sql,tuple(params)):
        r=dict(row);r["name"]=name(r.pop("definition"),r.pop("hypothesis"))
        r["lifetime_return_pct"]=100*(r["balance"]/r["initial_balance"]-1) if r["initial_balance"]>0 else None
        r["win_rate"]=r["wins"]/r["closed"] if r["closed"] else None
        r["profit_factor"]=r["gross_profit"]/r["gross_loss"] if r["gross_loss"] else None
        r["expectancy"]=r["pnl"]/r["closed"] if r["closed"] else None
        rows.append(r)
    traded=[r for r in rows if r["closed"]>0]
    top=sorted(traded,key=lambda r:(-r["pnl"],r["id"]))
    bottom=sorted(traded,key=lambda r:(r["pnl"],r["id"]))
    return {"period":period,"start_ts":start,"end_ts":end,"timezone":"Europe/London","scope":scope,
        "observed_ts":now,"accounts_scanned":len(rows),"accounts_with_closes":len(traded),
        "profitable":sum(r["pnl"]>0 for r in traded),"losing":sum(r["pnl"]<0 for r in traded),
        "break_even":sum(r["pnl"]==0 for r in traded),"closed":sum(r["closed"] for r in traded),
        "pnl":sum(r["pnl"] for r in traded),"best":top[:limit],"worst":bottom[:limit],
        "funding_modelled":False,"metric":"closed_trade_realised_pnl","includes_retired_history":True,
        "note":"All matching accounts aggregated before ranking; zero-trade accounts excluded. Fees already included in realised P&L; not marked equity or live results."}

def intent(message,prior=None):
    q=message.lower().strip()
    if re.search(r"\b(create|generate|reverse|pause|resume|enable|disable|delete|reset|change|modify|retire)\b",q):return None
    if re.search(r"\b(live|order flow|orderflow|24\s*/\s*7|top[- ]?5)\b",q):return None
    period="yesterday" if "yesterday" in q else "today" if "today" in q else "week" if re.search(r"\b(week|7 days)\b",q) else "month" if re.search(r"\b(month|30 days)\b",q) else "lifetime" if re.search(r"\b(overall|lifetime|all time)\b",q) else None
    best=bool(re.search(r"\b(best|top|highest|strongest)\b",q))
    worst=bool(re.search(r"\b(worst|bottom|lowest|losing|biggest loser)\b",q))
    if re.search(r"\b(why|compare|consistent|drawdown|win rate|profit factor|session|weekend|long|short|coin|symbol)\b",q):return None
    if (best or worst) and re.search(r"\b(strateg(?:y|ies)|performer|performing|performance|done|pnl|p&l)\b",q):
        if not period:return None
        return {"period":period,"mode":"both" if best and worst else "best" if best else "worst","scope":"legacy" if "legacy" in q else "all" if "all accounts" in q else "current"}
    if prior and period and re.fullmatch(r"(?:and |what about |how about )?(?:today|yesterday|(?:last |this )?week|(?:last |this )?month|overall|lifetime)[?. ]*",q):
        return {**prior,"period":period}
    if q in ("daily briefing","performance today","today's performance"):
        return {"period":"today","mode":"both","scope":"current"}
    return None

def format_report(report,mode="both"):
    start=datetime.fromtimestamp(report["start_ts"],TZ).strftime("%d %b %H:%M")
    end=datetime.fromtimestamp(report["end_ts"],TZ).strftime("%d %b %H:%M")
    lines=["📊 EDGE AI | PERFORMANCE",f"{report['period'].upper()} · {start} to {end} (UK time)",
        f"{report['accounts_scanned']} accounts checked · {report['accounts_with_closes']} traded",
        f"Net realised P&L: USD {report['pnl']:+,.2f} · {report['closed']} closes",
        f"Profitable {report['profitable']} · Losing {report['losing']} · Flat {report['break_even']}",""]
    for key,title in (("best","🏆 BEST PERFORMER"),("worst","📉 WORST PERFORMER")):
        if mode not in ("both",key):continue
        lines.append(title)
        if not report[key]:lines.extend(["No completed trades in this period.",""]);continue
        r=report[key][0]
        if key=="worst" and r["pnl"]>=0:lines.append("Lowest realised P&L; no negative result among traded accounts.")
        if key=="best" and r["pnl"]<=0:lines.append("Highest realised P&L; no positive result among traded accounts.")
        lines.extend([r["name"],f"ID {r['id'][:12]}",
            f"Period P&L: USD {r['pnl']:+,.2f} · Closed: {r['closed']}",
            f"Win rate: {r['win_rate']:.1%} · Fees: USD {r['fees']:,.2f}",
            "Profit factor: "+(f"{r['profit_factor']:.2f}" if r["profit_factor"] is not None else "Unavailable (no recorded losses)"),
            f"Lifetime balance: USD {r['balance']:,.2f} (separate from period P&L)",
            ("Limited period sample." if r["closed"]<50 else "Observed sample; not proof of edge."),""])
    lines.append("Paper results before funding. Includes losing accounts and retired history; excludes accounts with no closes from rankings.")
    return "\n".join(lines)

def orderflow(db):
    from assistant_queries import _exists
    now=time.time()
    if not _exists(db,"oflab_worker"):return {"available":False,"reason":"Order Flow Lab worker records missing"}
    worker=db.execute("SELECT updated_at,payload FROM oflab_worker WHERE id=1").fetchone()
    markets=[]
    for row in db.execute("SELECT updated_at,payload FROM oflab_market ORDER BY symbol,venue"):
        s=json.loads(row["payload"]);age=now-row["updated_at"];last=s.get("last_trade");b=s.get("book") or {};m=s.get("mark") or {}
        markets.append({"symbol":s["symbol"],"venue":s["venue"],"snapshot_age":age,
            "trade_fresh":last is not None and 0<=now-last<=10 and 0<=age<=15,
            "book_fresh":bool(b.get("ts") is not None and 0<=now-b["ts"]<=3 and 0<=age<=15),
            "mark_fresh":bool(m.get("observed_ts") is not None and 0<=now-m["observed_ts"]<=3 and 0<=age<=15),
            "price":(s.get("daily") or {}).get("close"),"regime":(s.get("clc") or {}).get("regime"),
            "contract":s.get("contract"),"gaps":s.get("gaps")})
    paper={}
    if _exists(db,"oflab_paper_accounts"):
        from orderflow_paper import summary
        x=summary(db,30);paper={"accounts":x["accounts"],"orders":x["orders"],"mode":x["mode"]}
    return {"available":True,"observed_ts":now,"worker_fresh":bool(worker and 0<=now-worker["updated_at"]<=20),
        "worker":json.loads(worker["payload"]) if worker else None,"markets":markets,"paper":paper,
        "note":"Provisional paper only. Sampled marks, uncertain positions excluded from resolved returns. Not live Bitunix fills."}

def format_orderflow(data):
    if not data["available"]:return "🌊 ORDER FLOW LAB\n\nUnavailable: "+data["reason"]
    w=data.get("worker") or {};rows=data["markets"];a=data.get("paper",{}).get("accounts",[])
    active=[r for r in a if r.get("entry_enabled",False)]
    degraded=not data["worker_fresh"] or sum(r["trade_fresh"] for r in rows)!=8 or sum(r["book_fresh"] for r in rows if r["venue"]=="BITUNIX")!=4 or sum(r["mark_fresh"] for r in rows if r["venue"]=="BITUNIX")!=4 or (w.get("queue_depth") or 0)>=500
    return "\n".join(["🌊 EDGE AI | ORDER FLOW LAB",
        "Status: "+("DEGRADED / data unavailable" if degraded else "Feeds fresh; execution readiness separate"),
        "Worker: "+("fresh" if data["worker_fresh"] else "STALE / unavailable"),
        f"Fresh trades {sum(r['trade_fresh'] for r in rows)}/8 · books {sum(r['book_fresh'] for r in rows if r['venue']=='BITUNIX')}/4 · marks {sum(r['mark_fresh'] for r in rows if r['venue']=='BITUNIX')}/4",
        f"Mode: {w.get('mode','unknown')} · queue: {w.get('queue_depth','unknown')}",
        f"Configured paper risk: {100*w['paper_risk_pct']:.1f}%" if isinstance(w.get("paper_risk_pct"),(int,float)) else "Configured risk: unverified",
        f"Active entry accounts {len(active)} · recorded {len(a)} · open {sum(r['open'] for r in a)} · closed {sum(r['closed'] for r in a)} · uncertain {sum(r['uncertain'] for r in a)}",""]+
        [f"{r['symbol']} · {'fresh' if r['trade_fresh'] else 'STALE'} · {r['regime'] or 'unready'}" for r in rows if r["venue"]=="BITUNIX"]+
        ["",data["note"]])


def breakdown(db,strategy_id,period="lifetime",group="side",now=None):
    """Exact bounded detailed analysis. Sessions use entry time; P&L uses close time.
    Refuse large reports rather than silently analyse an incomplete sample."""
    from assistant_queries import _resolve
    from feedback import metrics
    sid=_resolve(db,strategy_id)
    now=time.time() if now is None else now
    start,end=window(period,now)
    if group not in ("side","symbol","reason","session","weekday"):raise ValueError("Invalid breakdown group")
    rows=[dict(r) for r in db.execute("SELECT id,symbol,side,entry_ts,exit_ts,realized,entry_fee,exit_fee,reason FROM research_positions WHERE account_id=? AND exit_ts>=? AND exit_ts<? ORDER BY exit_ts,id LIMIT 20001",(sid,start,end))]
    if len(rows)>20000:return {"available":False,"reason":"More than 20,000 closes; narrow the period","strategy_id":sid}
    groups={}
    for r in rows:
        if group=="session":
            t=datetime.fromtimestamp(r["entry_ts"],ZoneInfo("UTC"))
            london=t.astimezone(TZ);ny=t.astimezone(ZoneInfo("America/New_York"));tokyo=t.astimezone(ZoneInfo("Asia/Tokyo"))
            labels=[label for label,d in (("Asia",tokyo),("London",london),("New York",ny)) if 8<=d.hour<17]
            k=" / ".join(labels) or "Outside defined sessions"
        elif group=="weekday":k=datetime.fromtimestamp(r["entry_ts"],TZ).strftime("%A")
        else:k=str(r.get(group) or "unknown")
        groups.setdefault(k,[]).append(r)
    output=[]
    for k,rs in groups.items():
        m=metrics(rs);pnl=[r["realized"] for r in rs];wins=[p for p in pnl if p>0];losses=[p for p in pnl if p<0]
        output.append({"group":k,**m,"fees":sum(r["entry_fee"]+(r["exit_fee"] or 0) for r in rs),
            "average_winner":sum(wins)/len(wins) if wins else None,"average_loser":sum(losses)/len(losses) if losses else None,
            "average_holding_seconds":sum(r["exit_ts"]-r["entry_ts"] for r in rs)/len(rs)})
    row=db.execute("SELECT definition,hypothesis FROM strategy_registry WHERE id=?",(sid,)).fetchone()
    return {"available":True,"strategy_id":sid,"name":name(row["definition"],row["hypothesis"]),"period":period,
        "start_ts":start,"end_ts":end,"group":group,"rows":sorted(output,key=lambda r:(-r["net_pnl_before_funding"],r["group"])),
        "closed":len(rows),"note":"Complete matching closed trades up to the explicit report cap. Session and weekday use entry time; period uses exit time. Drawdown is closed P&L, not marked equity."}
