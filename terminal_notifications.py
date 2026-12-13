"""Telegram-only durable outbox. No trading mutations or exchange access."""
import hashlib
import html
import json
import math
import time
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo

TZ=ZoneInfo("Europe/London")
PREFS={"paper":True,"lab":True,"critical":True,"briefing":True,"research":True,"setups":False,"routine":False}
LABELS={"paper":"Paper entries / exits","lab":"Order Flow Lab trades","critical":"Infrastructure incidents","briefing":"Daily performance briefing","research":"Research completion","setups":"Developing pump setups","routine":"Routine worker updates"}
DDL=(
"CREATE TABLE IF NOT EXISTS terminal_prefs(owner TEXT PRIMARY KEY,payload TEXT NOT NULL)",
"CREATE TABLE IF NOT EXISTS terminal_outbox(id TEXT PRIMARY KEY,owner TEXT NOT NULL,category TEXT NOT NULL,priority INTEGER NOT NULL,created_ts REAL NOT NULL,event_ts REAL NOT NULL,state TEXT NOT NULL,payload TEXT NOT NULL,attempts INTEGER NOT NULL,next_ts REAL NOT NULL,message_id TEXT,error TEXT)",
"CREATE INDEX IF NOT EXISTS terminal_pending ON terminal_outbox(state,priority,next_ts,created_ts)",
"CREATE TABLE IF NOT EXISTS terminal_incidents(owner TEXT NOT NULL,kind TEXT NOT NULL,generation INTEGER NOT NULL,active INTEGER NOT NULL,updated_ts REAL NOT NULL,PRIMARY KEY(owner,kind))",
"CREATE TABLE IF NOT EXISTS terminal_cursor(name TEXT PRIMARY KEY,ts REAL NOT NULL)",
"CREATE TABLE IF NOT EXISTS terminal_captured(source TEXT NOT NULL,id TEXT NOT NULL,PRIMARY KEY(source,id))",
)
def ensure(db):
    for sql in DDL:db.execute(sql)
    db.commit()
def key(*parts):return hashlib.sha256(":".join(map(str,parts)).encode()).hexdigest()[:32]
def prefs(db,owner):
    row=db.execute("SELECT payload FROM terminal_prefs WHERE owner=?",(str(owner),)).fetchone()
    saved=json.loads(row[0]) if row else {}
    return {k:bool(saved.get(k,v)) for k,v in PREFS.items()}
def toggle(db,owner,category,enabled=None):
    if category not in PREFS:raise ValueError("Unknown preference")
    with db:
        p=prefs(db,owner);p[category]=not p[category] if enabled is None else bool(enabled)
        db.execute("INSERT INTO terminal_prefs VALUES(?,?) ON CONFLICT(owner) DO UPDATE SET payload=excluded.payload",(str(owner),json.dumps(p)))
    return p
def stamp(ts):
    return datetime.fromtimestamp(float(ts),TZ).strftime("%d %b · %H:%M:%S %Z")
def money(v,sign=False):
    return ("USD "+format(float(v),"+,.2f" if sign else ",.2f")) if isinstance(v,(float,int)) and math.isfinite(v) else "Unavailable"
def num(v):
    return format(float(v),".8g") if isinstance(v,(float,int)) and math.isfinite(v) else "Unavailable"
def esc(v):return html.escape(str(v),quote=False)
def title(v):return "<b>"+esc(v)+"</b>"
def duration(seconds):
    s=max(0,int(seconds));h,s=divmod(s,3600);m,s=divmod(s,60)
    return (f"{h}h " if h else "")+f"{m}m {s}s"
def trade_card(p,kind,lab=False,now=None):
    now=time.time() if now is None else now
    closed=kind=="closed";uncertain=kind=="uncertain"
    raw=p["symbol"];venue,_,symbol=raw.partition(":")
    if not symbol:symbol,venue=venue,"BITUNIX"
    source="ORDER FLOW LAB" if lab else "BITUNIX NATIVE PAPER" if p.get("native_paper") else "PAPER RESEARCH"
    pnl=p.get("net_pnl" if lab else "realized")
    side=str(p.get("side","unknown")).upper()
    icon="⚠️" if uncertain else ("🟢" if pnl>0 else "🔴" if pnl<0 else "⚪") if closed and pnl is not None else "🟢" if side=="LONG" else "🔴"
    status="UNRESOLVED" if uncertain else "CLOSED" if closed else "ENTRY"
    ts=p.get("exit_ts") if closed else p.get("updated_at") if uncertain else p.get("entry_ts")
    ts=ts if ts is not None else now
    strategy=p.get("name") if lab else p.get("strategy_name")
    lines=[title("SHORT EDGE AI  /  "+source),"━━━━━━━━━━━━━━━━━━━━",
        title(f"{icon} {symbol}  ·  {side}  ·  {status}"),esc(venue)+"  |  "+stamp(ts),
        esc(strategy or "Unnamed strategy"),""]
    if closed:lines.extend([title("REALISED P&L  "+money(pnl,True)),""])
    if uncertain:lines.extend([title("Execution interval unresolved"),"No favourable fill or realised return assigned.",""])
    lines.extend(["Entry     <code>"+num(p.get("entry"))+"</code>",
        "Stop      <code>"+num(p.get("stop"))+"</code>",
        "Target    <code>"+num(p.get("target"))+"</code>"])
    if closed:lines.extend(["Exit       <code>"+num(p.get("exit_price"))+"</code>","Holding   "+duration(ts-p["entry_ts"])])
    if closed or uncertain:lines.append("Reason    "+esc(str(p.get("reason","unknown")).replace("_"," ")))
    entry=p.get("entry");qty=p.get("qty");stop=p.get("stop");target=p.get("target")
    notional=p.get("notional") if lab else entry*qty if entry and qty else None
    risk=p.get("risk_estimate") if lab else p.get("planned_risk")
    leverage=p.get("leverage")
    lines.extend(["","<b>EXECUTION &amp; RISK</b>",f"Notional  {money(notional)}  ·  Margin {money(p.get('margin'))}",
        f"Leverage  {num(leverage)}"+("x" if leverage is not None else "")+f"  ·  Planned risk {money(risk)}"])
    if lab and isinstance(p.get("risk_pct"),(int,float)):lines.append(f"Account risk allocation  {p['risk_pct']:.2%}")
    if entry and stop and target and entry!=stop:lines.append(f"Gross R:R  {abs(target-entry)/abs(entry-stop):.2f}R")
    fees=[p.get("entry_fee"),p.get("exit_fee")]
    if fees[0] is not None:lines.append("Recorded fees  "+money(sum(x for x in fees if x is not None)))
    if lab:
        lines.extend(["Estimated liquidation  "+num(p.get("liquidation")),"",
          "<b>CLC EVIDENCE</b>","Context  "+esc((p.get("context") or {}).get("regime","unavailable")),
          "Location  "+esc((p.get("location") or {}).get("type","unavailable")),
          "Confirmation  "+esc((p.get("confirmation") or {}).get("type","unavailable")),
          "Provisional observed-depth simulation · sampled marks"])
    else:
        lines.extend(["","<b>STRATEGY ACCOUNT</b>",
          f"Balance at alert capture {money(p.get('account_balance'))}  ·  Return {num(p.get('account_return_pct'))}%",
          "ID "+esc(str(p.get("account_id",""))[:12]),
          esc(str(p.get("hypothesis",""))[:180]),"Paper simulation · funding not modelled"])
    if closed and p.get("native_paper"):
        lines.append("Exit evidence: sampled Bitunix depth · simulated" if p.get("native_exit_depth")=="sampled" else "⚠️ Exit depth unverified · provisional paper P&L")
    lines.append("Event age "+duration(now-ts))
    return "\n".join(lines)
def enqueue(db,owner,category,event_id,body,event_ts=None,priority=10,extra=None,now=None):
    now=time.time() if now is None else now
    identifier=key(owner,category,event_id)
    payload={"text":body,**(extra or {})}
    state="suppressed" if category=="charts" else "queued" if category=="live" or prefs(db,owner).get(category,True) else "suppressed"
    db.execute("INSERT INTO terminal_outbox VALUES(?,?,?,?,?,?,?,?,?, ?,NULL,NULL) ON CONFLICT(id) DO NOTHING",
       (identifier,str(owner),category,priority,now,event_ts if event_ts is not None else now,state,json.dumps(payload),0,now))
    return identifier
def claim(db,now=None,chart_lane=False):
    now=time.time() if now is None else now
    # Expired in-flight claims are ambiguous: never automatically resend.
    with db:
        db.execute("UPDATE terminal_outbox SET state='uncertain',error='delivery outcome unknown after worker interruption' WHERE state='sending' AND next_ts<?",(now,))
        lane="category IN ('charts','manual_chart')" if chart_lane else "category NOT IN ('charts','manual_chart')"
        row=db.execute("SELECT * FROM terminal_outbox WHERE state='queued' AND next_ts<=? AND "+lane+" ORDER BY priority,created_ts,id LIMIT 1",(now,)).fetchone()
        if not row:return None
        changed=db.execute("UPDATE terminal_outbox SET state='sending',attempts=attempts+1,next_ts=? WHERE id=? AND state='queued'",(now+120,row["id"])).rowcount
        return dict(row) if changed else None
def finish(db,id,state,message_id=None,error=None,retry_after=0,now=None,live_notice_id=None):
    if state not in ("delivered","queued","uncertain","failed","suppressed"):raise ValueError("Invalid delivery state")
    now=time.time() if now is None else now
    with db:
        changed=db.execute("UPDATE terminal_outbox SET state=?,message_id=?,error=?,next_ts=? WHERE id=? AND state='sending'",
            (state,str(message_id) if message_id is not None else None,error,now+retry_after,id)).rowcount
        if changed and state=="delivered" and live_notice_id is not None:
            db.execute("UPDATE live_execution_notices SET delivered_ts=? WHERE id=?",(now,live_notice_id))
def incident(db,owner,kind,active,body,now=None):
    now=time.time() if now is None else now
    with db:
        r=db.execute("SELECT generation,active FROM terminal_incidents WHERE owner=? AND kind=?",(str(owner),kind)).fetchone()
        if not r and not active:return
        if r and bool(r["active"])==active:return
        generation=(r["generation"] if r else 0)+int(active)
        db.execute("INSERT INTO terminal_incidents VALUES(?,?,?,?,?) ON CONFLICT(owner,kind) DO UPDATE SET generation=excluded.generation,active=excluded.active,updated_ts=excluded.updated_ts",(str(owner),kind,generation,int(active),now))
        enqueue(db,owner,"critical",f"{kind}:{generation}:{active}",title("⚠ INFRASTRUCTURE INCIDENT" if active else "✓ RECOVERY OBSERVATION")+"\n━━━━━━━━━━━━━━━━━━━━\n"+esc(body)+"\n"+stamp(now),priority=0,now=now,extra={"incident":kind,"generation":generation,"active":active})
def settings_view(db,owner):
    p=prefs(db,owner)
    return "<b>NOTIFICATION CENTRE</b>\n━━━━━━━━━━━━━━━━━━━━\nChoose your alerts. All trade charts are on demand only. Press View trade chart. Live execution safety notices always remain enabled.",{"inline_keyboard":[[{"text":("✓ " if p[k] else "○ ")+LABELS[k],"callback_data":"t4:p:"+k+":"+str(int(not p[k]))}] for k in PREFS]+[[{"text":"Delivery status","callback_data":"t4:queue"},{"text":"Home","callback_data":"t4:home"}]]}
def queue_view(db,owner):
    rows=db.execute("SELECT state,COUNT(*) AS n FROM terminal_outbox WHERE owner=? GROUP BY state",(str(owner),)).fetchall()
    return "<b>DELIVERY JOURNAL</b>\n━━━━━━━━━━━━━━━━━━━━\n"+"\n".join(esc(r["state"].title())+": "+str(r["n"]) for r in rows)+"\n\nUncertain delivery is not automatically retried to avoid duplicate alerts."
def trade_buttons(id,lab=False):
    return {"inline_keyboard":[[{"text":"Trade review","callback_data":"t4:trade:"+id},{"text":"Strategy","callback_data":"t4:strategy:"+id}],[{"text":"📈 View trade chart","callback_data":"t4:chart:"+id},{"text":"Ask Edge","callback_data":"t4:ask:"+id}]]}
def home_view():
    rows=[("📊 Performance","performance","📚 Research","research"),("👀 Market radar","radar","🔴 Live trading","live"),("🌊 Order Flow Lab","lab","🧠 Edge AI","edge"),("🧪 Strategy lab","factory","🛠 System health","health"),("⚙ Notification settings","settings","📬 Delivery status","queue"),("📈 Chart Pro","chartpro","📊 Chart status","chartstatus"),("🟩 Bitunix native","native","📌 Today","briefing")]
    return "<b>SHORT EDGE AI</b>\n<i>TERMINAL 4.0  /  PRIVATE RESEARCH DESK</i>\n━━━━━━━━━━━━━━━━━━━━\nChoose a workspace. Paper results and live execution are separate.",{"inline_keyboard":[[{"text":a,"callback_data":"t4:"+b},{"text":c,"callback_data":"t4:"+d}] for a,b,c,d in rows]}
