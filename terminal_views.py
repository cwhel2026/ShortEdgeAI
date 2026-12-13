"""Private owner read-only Telegram views. Existing order controls remain separate."""
import json
import re
import time
from terminal_notifications import *
from assistant_queries import _exists,_resolve

def keyboard(rows=()):
    return {"inline_keyboard":[[{"text":label,"callback_data":"t4:"+action} for label,action in row] for row in rows]+[[{"text":"⌂ Home","callback_data":"t4:home"}]]}

def lookup(db,owner,id):
    if not re.fullmatch(r"[a-f0-9]{32}",id):raise ValueError("Invalid notification ID")
    row=db.execute("SELECT payload,message_id FROM terminal_outbox WHERE owner=? AND id=? AND category IN ('paper','lab')",(str(owner),id)).fetchone()
    if not row:raise ValueError("Trade notification unavailable")
    p=json.loads(row["payload"])
    if not p.get("trade"):raise ValueError("No recorded trade")
    p["reply_to"]=row["message_id"]
    return p

def trade_review(db,owner,id):
    payload=lookup(db,owner,id);p=payload["trade"];lab=payload.get("lab",False)
    kind=payload["kind"]
    if lab and _exists(db,"oflab_paper_orders"):
        row=db.execute("SELECT payload FROM oflab_paper_orders WHERE id=?",(p["id"],)).fetchone()
        if row:
            p=json.loads(row["payload"]);kind=p["state"] if p["state"] in ("closed","uncertain") else "entry"
    elif not lab:
        row=db.execute("SELECT p.*,a.balance AS account_balance,a.initial_balance FROM research_positions p JOIN research_accounts a ON a.id=p.account_id WHERE p.id=?",(p["id"],)).fetchone()
        if row:
            p={**p,**dict(row)};kind="closed" if p["exit_ts"] is not None else "entry"
            p["account_return_pct"]=100*(p["account_balance"]/p["initial_balance"]-1)
        if _exists(db,"research_position_risk"):
            r=db.execute("SELECT planned_risk,margin,leverage FROM research_position_risk WHERE id=?",(p["id"],)).fetchone()
            if r:p.update(dict(r))
    body=trade_card(p,kind,lab)
    if not lab and kind=="entry" and _exists(db,"research_prices"):
        from price_integrity import mark_details
        mark=db.execute("SELECT ts,price FROM research_prices WHERE symbol=?",(p["symbol"],)).fetchone()
        m=mark_details(p,mark,time.time())
        body+="\n\n"+title("POSITION TRACKING")+"\nMark: "+esc(m["mark_status"])+" · "+num(m["mark_price"])+"\nEstimated unrealised P&L: "+money(m["unrealized_estimate"],True)
    if not lab and _exists(db,"research_fill_evidence"):
        fills=db.execute("SELECT leg,source_symbol,observed_ts,observed_price,fill_price FROM research_fill_evidence WHERE trade_id=? ORDER BY leg",(p["id"],)).fetchall()
        if fills:body+="\n\n"+title("RECORDED FILL EVIDENCE")+"\n"+"\n".join(esc(f["leg"])+" · "+esc(f["source_symbol"])+" · "+num(f["observed_price"])+" → "+num(f["fill_price"])+" · "+stamp(f["observed_ts"]) for f in fills)
    if not lab:
        from research_integrity_audit import trade_report,execution_quality
        audits=trade_report(db,p["id"])
        body+="\n\n"+title("EXCHANGE OBSERVATION CHECK")+"\n"+("\n".join(esc(a["leg"]+" · "+a["status"].replace("_"," ")+" · "+a["payload"].get("reason","")) for a in audits) if audits else "Not independently reconciled yet.")
        q=execution_quality(db,p)
        body+="\n\n"+title("POSITION LIFETIME / LIQUIDITY")+"\nAggregate ID coverage: "+esc(q["continuity"]["status"].replace("_"," "))
        for leg,l in q["liquidity"].items():
            if leg=="exit" and kind!="closed":continue
            body+="\n"+esc(leg.title()+": "+l["status"].replace("_"," "))
            if l.get("depth_vwap") is not None:body+=" · displayed VWAP "+num(l["depth_vwap"])+" · adverse difference "+format(l["adverse_difference_bps"],".2f")+" bps"
        body+="\nSampled depth only; not guaranteed fills."
    if not lab and _exists(db,"research_entry_context"):
        r=db.execute("SELECT context FROM research_entry_context WHERE id=?",(p["id"],)).fetchone()
        if r:
            context=json.loads(r[0]);sources=context.get("indicator_source_history",{"status":"unknown"})
            body+="\n\n"+title("INDICATOR SOURCE HISTORY")+"\n"+esc(json.dumps(sources))+"\n"+title("STORED ENTRY EVIDENCE")+"\n"+esc(str(r[0])[:450])
    if lab and p.get("secondary_confirmation"):
        s=p["secondary_confirmation"];body+="\n\n"+title("BINANCE CONFIRMATION")+"\n"+esc(str(s.get("confirmation",{}))[:400])
    return body,trade_buttons(id,lab)

def profile(db,sid):
    from assistant_analytics import name,breakdown
    sid=_resolve(db,sid)
    row=db.execute("SELECT s.definition,s.hypothesis,a.balance,a.initial_balance FROM strategy_registry s LEFT JOIN research_accounts a ON a.id=s.id WHERE s.id=?",(sid,)).fetchone()
    if not row:raise ValueError("Strategy unavailable")
    x=breakdown(db,sid,"lifetime","side")
    lines=[title("STRATEGY PROFILE"),"━━━━━━━━━━━━━━━━━━━━",title(name(row["definition"],row["hypothesis"])),"ID "+sid[:12],
        "Recorded balance: "+money(row["balance"]),"",esc(str(row["hypothesis"])[:260]),""]
    for r in x.get("rows",[]):
        lines.extend([title(r["group"].upper()),f"Closed {r['closed']} · P&L {money(r['net_pnl_before_funding'],True)}",
          f"Win rate {r['win_rate']:.1%} · Profit factor {num(r['profit_factor'])}",
          "Closed P&L drawdown "+money(r["closed_pnl_drawdown"]),""])
    if not x.get("rows"):lines.append(esc(x.get("reason","No closed trades.")))
    lines.append("Paper research · funding not modelled · not a marked-equity drawdown")
    return "\n".join(lines),keyboard([[("Equity chart","equity:"+sid[:24]),("Compare / ask Edge","askprofile:"+sid[:24])],[("Rankings","performance")]])

def lab_profile(db,p):
    from orderflow_paper import summary
    a=next((r for r in summary(db,1)["accounts"] if r["id"]==p["account_id"]),None)
    if not a:return "Order Flow Lab account unavailable",keyboard()
    body="\n".join([title("ORDER FLOW LAB  /  STRATEGY"),"━━━━━━━━━━━━━━━━━━━━",title(a["name"]),f"Risk {a['risk']:.1%}",
        "Closed P&L "+money(a["net_closed_pnl"],True),f"Closed {a['closed']} · Open {a['open']} · Uncertain {a['uncertain']}",
        "Resolved balance: "+(money(a["balance"]) if not a["open"] and not a["uncertain"] else "Unresolved"),
        "Provisional model · sampled marks; not exchange reconciled."])
    return body,keyboard([[("Lab overview","lab")]])

def rankings(db,period="lifetime",outcome="profitable",minimum=0):
    if period not in ("today","yesterday","week","lifetime") or outcome not in ("profitable","losing","all") or minimum not in (0,50):raise ValueError("Invalid ranking filter")
    from assistant_analytics import name,window
    start,end=window(period)
    retired=" AND NOT EXISTS (SELECT 1 FROM research_retired r WHERE r.id=a.id)" if _exists(db,"research_retired") else ""
    # Current non-retired accounts only, explicit time window and metric.
    metric="(a.balance/a.initial_balance-1)*100" if period=="lifetime" else "COALESCE(SUM(p.realized),0)"
    query="""SELECT a.id,a.balance,s.definition,s.hypothesis,COUNT(p.id) AS closed, """+metric+""" AS score
        FROM research_accounts a JOIN strategy_registry s ON s.id=a.id
        LEFT JOIN research_positions p ON p.account_id=a.id AND p.exit_ts>=? AND p.exit_ts<?
        WHERE a.initial_balance=1000"""+retired+""" GROUP BY a.id,a.balance,a.initial_balance,s.definition,s.hypothesis HAVING COUNT(p.id)>=?"""
    rows=[dict(r) for r in db.execute(query,(start,end,max(1,minimum)))]
    if outcome=="profitable":rows=[r for r in rows if r["score"]>0]
    elif outcome=="losing":rows=[r for r in rows if r["score"]<0]
    rows.sort(key=lambda r:(r["score"] if outcome=="losing" else -r["score"],r["id"]))
    lines=[title("STRATEGY RANKINGS"),"━━━━━━━━━━━━━━━━━━━━",
        f"{period.upper()}  ·  {outcome.upper()}  ·  {minimum or 1}+ closes",
        "Account balance return" if period=="lifetime" else "Realised P&L in selected period",
        f"{len(rows)} qualifying current accounts",""]
    buttons=[]
    for i,r in enumerate(rows[:8],1):
        score=f"{r['score']:+.2f}%" if period=="lifetime" else money(r["score"],True)
        lines.extend([title(f"{i:02d}  {name(r['definition'],r['hypothesis'])}"),score+f"  ·  {r['closed']} closed",("Limited evidence" if r["closed"]<50 else "Observed 50+ closes"),""])
        buttons.append((f"{i:02d} · {name(r['definition'],r['hypothesis'])[:30]}","profile:"+r["id"][:24]))
    if not rows:lines.append("No strategies meet these filters.")
    lines.append("Recorded paper ledger, not independently verified performance. Fees included; funding not modelled.")
    filters=[[("Today","rank:today:"+outcome+":0"),("Yesterday","rank:yesterday:"+outcome+":0"),("7 days","rank:week:"+outcome+":0")],
      [("Lifetime","rank:lifetime:"+outcome+":0"),("50+ trades","rank:"+period+":"+outcome+":50")],
      [("Profitable","rank:"+period+":profitable:"+str(minimum)),("Losing","rank:"+period+":losing:"+str(minimum)),("All","rank:"+period+":all:"+str(minimum))]]
    filters.extend([buttons[i:i+2] for i in range(0,len(buttons),2)])
    return "\n".join(lines),keyboard(filters)

def health_view(db,owner):
    from assistant_diagnostics import runtime
    from assistant_analytics import orderflow,format_orderflow
    lines=[title("SYSTEM HEALTH"),"━━━━━━━━━━━━━━━━━━━━"]
    try:
        d=runtime(db);m=d.get("execution_metrics") or {};f=d.get("market_feed") or {}
        lines.extend(["Metrics: "+("fresh" if m.get("fresh") else "STALE / unknown"),"Active venue: "+esc(f.get("active_venue") or "unknown"),
            "Entry publications: "+("fresh" if (f.get("entry_publications") or {}).get("fresh") else "not verified"),
            "Eligible markets: "+esc(f.get("eligible_count","unknown"))])
        for k in ("entry_ticks","entry_evaluations","queue_depth","throughput_eps"):
            if k in m.get("metrics",{}):lines.append(k.replace("_"," ").title()+": "+esc(m["metrics"][k]))
    except Exception:lines.append("Runtime observations unavailable.")
    try:lines.extend(["",esc(format_orderflow(orderflow(db)))])
    except Exception:lines.append("Order Flow Lab observations unavailable.")
    try:
        from research_integrity_audit import summary as integrity_summary
        q=integrity_summary(db)
        if q["available"]:
            counts=q["fill_status_counts"];matched=q["both_observations_matched"]
            lines.extend(["",title("PAPER OBSERVATION INTEGRITY"),"Matched observations: "+str(counts.get("matched_observation",0))+" · Disputed: "+str(counts.get("disputed",0)),
                "Both legs matched: "+str(matched["closed"])+"/"+str(q["closed_trade_count"])+" closed trades",
                "Observation matches do not establish executable liquidity. Original results retained."])
            if q.get("quality_counts"):
                lines.append("Combined evidence: "+esc(json.dumps(q["quality_counts"])))
                lines.append("Sampled-evidence subset: "+str(q["sampled_evidence_subset"]["closed"])+" closes")
            for blocked in q.get("access_limitations",[]):lines.append(esc(blocked["venue"]+" verification unavailable: "+blocked["reason"]))
        else:lines.append("Independent paper reconciliation not yet available.")
    except Exception:lines.append("Paper integrity summary unavailable.")
    incidents=db.execute("SELECT kind,active,updated_ts FROM terminal_incidents WHERE owner=? ORDER BY active DESC,updated_ts DESC LIMIT 10",(str(owner),)).fetchall()
    if incidents:lines.extend(["",title("INCIDENT JOURNAL")]+[esc(r["kind"].replace("_"," "))+" · "+("OPEN" if r["active"] else "RECOVERY OBSERVED")+" · "+stamp(r["updated_ts"]) for r in incidents])
    return "\n".join(lines),keyboard([[("Refresh","health"),("Delivery status","queue")],[("Full Edge audit","audit")]])

def view(db,owner,action):
    if action=="home":return home_view()
    if action=="chartpro":
        return title("📈 CHART PRO")+"\n━━━━━━━━━━━━━━━━━━━━\nRecorded market charts, equity and order flow.\n\n/chart BTC 15m ema rsi\n/chart MEXC:BTC 5m\n/flow BTC\n/equity strategy-ID\n/compare ID1 ID2\n/heatmap · /gainers · /losers\n\nUnqualified market symbols default to Binance. No substitute prices.",keyboard([[("BTC 15m","pro:btc"),("ETH 15m","pro:eth")],[("SOL flow","pro:solflow"),("BTC flow","pro:btcflow")],[("Heatmap","pro:heatmap"),("Gainers","pro:gainers"),("Losers","pro:losers")],[("Chart status","chartstatus"),("Settings","settings")]])
    if action=="native":
        if not _exists(db,"native_paper_accounts"):
            return title("BITUNIX NATIVE PAPER")+"\nNot provisioned yet.",keyboard([[("Refresh","native")]])
        from native_paper import summary
        s=summary(db);lines=[title("BITUNIX NATIVE PAPER"),"Separate forward cohort · no live orders",""]
        for i,a in enumerate(s["accounts"],1):
            lines.append(str(i)+". "+a["id"][:12]+" · "+money(a["balance"])+" · "+format(100*(a["balance"]/a["initial_balance"]-1),"+.2f")+"%")
            lines.append("Parent "+a["parent_id"][:12]+" · "+str(a["closed"])+" closed · "+str(a["open"])+" open")
        lines.extend(["","Intent outcomes: "+esc(json.dumps(s["intents"])),esc(s["note"])])
        return "\n".join(lines),keyboard([[("Refresh","native"),("System","health")]])
    if action=="chartstatus":
        from chart_pro import status
        return esc(status(db,owner)),keyboard([[("Refresh","chartstatus"),("Chart Pro","chartpro")]])
    if action.startswith("pro:"):
        from chart_pro import parse_command,request
        cmds={"btc":"/chart BTC 15m ema","eth":"/chart ETH 15m ema","solflow":"/flow SOL","btcflow":"/flow BTC","heatmap":"/heatmap","gainers":"/gainers","losers":"/losers"}
        cmd=cmds.get(action[4:])
        if not cmd:raise ValueError("Unknown chart selection")
        request(db,owner,parse_command(cmd))
        return title("CHART REQUESTED")+"\n"+esc(cmd)+"\nOnly matching stored observations are used.",keyboard([[("Chart Pro","chartpro")]])
    if action=="settings":return settings_view(db,owner)
    if action=="queue":return queue_view(db,owner),keyboard([[("Refresh","queue"),("Settings","settings")]])
    if action=="performance":return rankings(db)
    if action in ("health","incident"):return health_view(db,owner)
    if action=="briefing":
        from assistant_analytics import performance,format_report
        return title("PERFORMANCE BRIEFING")+"\n"+esc(format_report(performance(db,"today"))),keyboard([[("Rankings","performance")]])
    if action.startswith("rank:"):
        parts=action.split(":")
        if len(parts)!=4:raise ValueError("Invalid ranking")
        return rankings(db,parts[1],parts[2],int(parts[3]))
    if action.startswith("profile:"):return profile(db,action.split(":",1)[1])
    if action.startswith("p:"):
        parts=action.split(":")
        if len(parts)!=3 or parts[2] not in ("0","1"):raise ValueError("Invalid preference action")
        toggle(db,owner,parts[1],parts[2]=="1");return settings_view(db,owner)
    if action=="lab":
        from assistant_analytics import orderflow,format_orderflow
        return esc(format_orderflow(orderflow(db))),keyboard([[("Refresh","lab"),("Lab controls","labmenu")]])
    if action=="research":
        return title("RESEARCH DESK")+"\n━━━━━━━━━━━━━━━━━━━━\nForward evidence, strategy rankings and recorded trades.",keyboard([[("Rankings","performance"),("Today's briefing","briefing")],[("Research controls","researchmenu"),("Edge AI","edge")]])
    if action.startswith(("trade:","strategy:","chart:","ask:")):
        act,id=action.split(":",1);p=lookup(db,owner,id)
        if act=="trade":return trade_review(db,owner,id)
        if act=="strategy":return lab_profile(db,p["trade"]) if p.get("lab") else profile(db,p["trade"]["account_id"])
        if act=="chart":
            from chart_pro import request_trade
            request_trade(db,owner,id,p)
            return title("CHART REQUESTED")+"\nThe chart will be sent below the original trade notification when matching recorded observations are available.",keyboard()
        if act=="ask":
            t=p["trade"];return {"ask":"Review this recorded "+("Order Flow Lab provisional" if p.get("lab") else "paper")+" trade, without changing any settings. Strategy "+str(t.get("strategy") if p.get("lab") else t.get("account_id"))+"; trade "+str(t["id"])+"; symbol "+str(t["symbol"])+"; side "+str(t["side"])+"; entry "+num(t.get("entry"))+"; stop "+num(t.get("stop"))+"; target "+num(t.get("target"))+"; exit "+num(t.get("exit_price"))+"; recorded reason "+str(t.get("reason","unknown"))[:160]+". Use authoritative records where available."}
    if action.startswith("equity:"):
        sid=_resolve(db,action.split(":",1)[1])
        from chart_pro import request
        request(db,owner,{"type":"equity","account":sid})
        return title("EQUITY CHART REQUESTED")+"\nOnly recorded non-stale equity snapshots are used.",keyboard()
    if action.startswith("askprofile:"):
        sid=_resolve(db,action.split(":",1)[1])
        return {"ask":"Analyse strategy "+sid+" across its actual forward trades, compare side performance and drawdown, and suggest research questions. Do not create or change strategies."}
    if action=="audit":return {"ask":"Audit the entire system"}
    # These are explicit handoffs to existing confirmation-protected menus.
    if action in ("radar","live","edge","factory","labmenu","researchmenu"):return {"handoff":action}
    raise ValueError("Unknown terminal action")
