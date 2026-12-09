"""Run one replica with python -m telegram_bot. Paper research only."""
import os
import time
import logging
import httpx

COMMANDS={"/status":"/system/worker","/leaderboard":"/research/leaderboard","/strategies":"/research/leaderboard","/pumpwatch":"/research/pump-swing/candidates","/pumpleaderboard":"/research/leaderboard?reverse_only=false","/reverseleaderboard":"/research/leaderboard?reverse_only=true","/accounts":"/research/equity","/data":"/research/data/coverage","/markets":"/market/tickers","/batches":"/research/batches","/generate":"/research/generate","/pumpgenerate":"/research/pump-swing/generate"}
HELP="Short Edge AI | Paper research\n/status - collector health\n/leaderboard - strategy rankings\n/accounts - paper accounts\n/data - data coverage\n/markets - market count\n/batches - generation history\n/generate - generate up to 20 strategies (API costs apply)"

MENU="⚡ SHORT EDGE AI\n━━━━━━━━━━━━━━━━━━━━\nYour quantitative research command centre.\n\n🧪 Paper research only · Live trading disabled\n\nChoose a section below."
BUTTONS=[["📊 System status","🏆 Leaderboard"],["📚 Named strategies","🚨 Pump swing watch"],["🧠 Generate pump shorts","💼 Paper accounts"],["🌐 Markets","🗄 Data centre"],["🧠 AI laboratory","✨ Generate strategies"],["🏠 Main menu"],["🔄 Reverse strategy","🏆 Reverse leaderboard"],["🔗 Connect account"]]
LABELS={"🏆 Reverse leaderboard":"/reverseleaderboard","📚 Named strategies":"/strategies","🚨 Pump swing watch":"/pumpwatch","🧠 Generate pump shorts":"/pumpgenerate","🔄 Reverse strategy":"/reverse","📊 System status":"/status","🏆 Leaderboard":"/leaderboard","💼 Paper accounts":"/accounts","🌐 Markets":"/markets","🗄 Data centre":"/data","🧠 AI laboratory":"/batches","✨ Generate strategies":"/confirm","🏠 Main menu":"/start","✅ Confirm generation":"/generate","❌ Cancel":"/start"}
KEYBOARD={"keyboard":[[{"text":x} for x in row] for row in BUTTONS],"resize_keyboard":True,"is_persistent":True}
LIVE_LABELS={"🔗 Connect account":"/connect","💳 Check balance":"/balance","🎯 Select live strategy":"/select","⚙️ Live strategy & risk":"/mysettings","👻 Shadow signals":"/mytrades","📈 Exchange status":"/exchangestatus","📊 Readiness review":"/readiness","✅ Enable live trading":"/activatelive","⏸ Pause":"/mypause","▶️ Resume":"/myresume","🔌 Disconnect":"/disconnect","👤 Account status":"/mylive","🧾 Live fills (exchange)":"/livefills"}
LIVE_KEYBOARD={"keyboard":[[{"text":x} for x in row] for row in [["🔗 Connect account","💳 Check balance"],["🎯 Select live strategy","⚙️ Live strategy & risk"],["👻 Shadow signals","📈 Exchange status"],["🧾 Live fills (exchange)","📊 Readiness review"],["✅ Enable live trading","👤 Account status"],["⏸ Pause","▶️ Resume"],["🔌 Disconnect","🏠 Main menu"]]],"resize_keyboard":True}
CONFIRM={"keyboard":[[{"text":"✅ Confirm generation"},{"text":"❌ Cancel"}]],"resize_keyboard":True,"one_time_keyboard":True}
HEADINGS={"/status":"📊 SYSTEM HEALTH","/leaderboard":"🏆 STRATEGY LEADERBOARD","/reverseleaderboard":"🏆 REVERSE LEADERBOARD","/accounts":"💼 PAPER ACCOUNTS","/markets":"🌐 MARKET OVERVIEW","/data":"🗄 DATA CENTRE","/batches":"🧠 AI LABORATORY","/generate":"✨ STRATEGY GENERATION"}

def format_result(cmd,d):
    if cmd=="/pumpwatch":
        rows=d.get("candidates",[])
        if not rows: return "🚨 PUMP SWING WATCH\n\nNo qualifying 100%+ pump candidates yet. Scanner may still be warming candle history."
        lines=["🚨 PUMP SWING WATCH","100%+ from rolling 24h / 3d / 7d low",""]
        for x in rows[:15]:
            flag="✅ reversal confirmed" if x.get("reversal_confirmed") else "⏳ waiting for reversal"
            lines.append(f"{x['symbol']} · {x.get('window', 'window')} · +{float(x['gain_pct']):.1f}%\nPeak {float(x['peak']):.8g} → now {float(x['last']):.8g} · retrace {float(x['retracement_pct']):.1f}%\n{flag} · {x.get('reversal_reason', '')}")
        return "\n\n".join(lines)
    if cmd=="/strategies":
        lines=["📚 NAMED STRATEGY CATALOGUE",""]
        for i,x in enumerate(d.get("strategies",[])[:20],1):
            cfg=x.get("execution") or {}; account=x.get("account") or {}; m=x.get("metrics") or {}
            lines.append(f"#{i} · {x.get('name', 'Unnamed strategy')}\n"
                         f"ID: {x['id'][:12]}\n"
                         f"Direction: {x.get('direction', '').upper()} · Leverage: {cfg.get('leverage', 10)}x\n"
                         f"Closed: {m.get('closed',0)} · Balance: ${float(account.get('balance',1000)):.2f}")
        return "\n\n".join(lines) if len(lines)>2 else "No named strategies yet."
    if cmd=="/status": return f"Collector: {d['status']}\nEvents: {d['events_processed']}\nLive trading: disabled"
    if cmd in ("/generate","/pumpgenerate"): return f"Queued up to {d['max_candidates']} candidates. Check /strategies or AI laboratory."
    if cmd=="/data": return f"Candle series: {len(d['candles'])}\nCandles: {sum(x['bars'] for x in d['candles'])}\nTrade markets: {len(d['trades'])}"
    if cmd=="/markets": return f"Bitunix markets: {d['count']}"
    if cmd in ("/leaderboard","/reverseleaderboard"):
        lines=[]
        for i,x in enumerate(d["strategies"][:10],1):
            m=x["metrics"]
            account=x.get("account")
            balance=f"${account['balance']:.2f}" if account else "Pending"
            growth=x.get("account_return_pct")
            change=f"{growth:+.2f}%" if growth is not None else "Pending"
            status = "Retired" if x.get("retirement") else "Paused" if x.get("paused") else ""
            if cmd=="/reverseleaderboard" and not status:
                status=(x.get("scanner_reason") or "awaiting worker confirmation").replace("_"," ").capitalize()
            lines.append(f"#{x.get('rank',i)} | {x['name']}\nBalance: {balance} ({change})\nClosed: {m['closed']} · Open: {m['open']}"+(f" · {status}" if status else ""))
        return "\n\n".join(lines) or ("No reversed strategies yet." if cmd=="/reverseleaderboard" else "No strategies yet.")
    if cmd=="/accounts":
        return "\n".join(f"{x['id'][:10]} | Balance: {x['balance']:.2f} | Equity: {x['equity_before_funding']} | Open: {x['open_positions']}" for x in d["accounts"][:20]) or "No paper accounts yet."
    return "\n".join(f"{x['day']}: {x['status']}" for x in d["runs"][-15:]) or "No generation runs yet."

def trade_risk_summary(p):
    entry=float(p["entry"])
    if entry<=0: return ""
    stop=abs(float(p["stop"])-entry)/entry*100
    target=abs(float(p["target"])-entry)/entry*100
    ratio=f"{target/stop:.2f}:1" if stop else "N/A"
    qty=p.get("qty")
    size=f"\nPosition: {qty:.8g} units · ${qty*entry:,.2f} notional" if qty is not None else ""
    parent=f"\nOriginal strategy: {p['reverse_of'][:12]}" if p.get("reverse_of") else ""
    return f"SL distance: {stop:.2f}% · TP distance: {target:.2f}%\nReward:risk (gross): {ratio}"+size+parent

def command(text):
    if text.strip() in LABELS: return LABELS[text.strip()]
    if text.strip()=="✅ Confirm reversal": return "/confirmreverse"
    if text.strip().startswith("Reverse ID: "): return "/reverse"
    text=text.strip().lower()
    if text.startswith("/"): return text.split()[0].split("@")[0]
    return {"status":"/status","show me the leaderboard":"/leaderboard","generate 20 strategies":"/generate","show accounts":"/accounts","data coverage":"/data"}.get(text,"/help")

RISK_FIELDS=[("capital", "Live capital in USDT (up to 100,000) — used after activation", ["100", "500", "1000"]),
             ("risk", "Risk per trade in percent (above 0, up to 5)", ["0.5", "1", "2"]),
             ("leverage", "Leverage (whole number 1–10)", ["1", "3", "5"]),
             ("positions", "Maximum open live positions (1–5)", ["1", "2", "3"]),
             ("loss", "Daily loss limit in percent (above 0, up to 10)", ["1", "3", "5"])]

def risk_dialog(store,owner,raw,now=None):
    """Persistent, owner-scoped wizard. Settings change only on confirmation."""
    import json,math
    now=time.time() if now is None else now
    db=store.db
    db.execute("CREATE TABLE IF NOT EXISTS live_risk_dialogs(telegram_id TEXT PRIMARY KEY, payload TEXT NOT NULL, expires REAL NOT NULL)")
    db.commit()
    def clear():
        with db: db.execute("DELETE FROM live_risk_dialogs WHERE telegram_id=?",(owner,))
    def save(d):
        with db: db.execute("INSERT INTO live_risk_dialogs VALUES(?,?,?) ON CONFLICT(telegram_id) DO UPDATE SET payload=excluded.payload,expires=excluded.expires",(owner,json.dumps(d),now+600))
    row=db.execute("SELECT payload,expires FROM live_risk_dialogs WHERE telegram_id=?",(owner,)).fetchone()
    if raw in ("/cancel","❌ Cancel setup","🏠 Main menu","/start","/disconnect"):
        clear()
        return ("Setup cancelled. Saved settings unchanged.",LIVE_KEYBOARD) if raw in ("/cancel","❌ Cancel setup") else None
    if not store.member(owner): return None
    if raw.startswith("Strategy ID: "):
        prefix=raw.split()[2]
        rows=db.execute("SELECT id FROM research_accounts WHERE id LIKE ? AND initial_balance=1000",(prefix+"%",)).fetchall() if len(prefix)>=12 else []
        if len(rows)!=1: return ("Strategy no longer available. Select again.",LIVE_KEYBOARD)
        d={"strategy":rows[0]["id"],"step":0}
        save(d)
    elif row and row["expires"]>now and not raw.startswith("/") and raw not in LIVE_LABELS:
        d=json.loads(row["payload"])
        if d["step"]==len(RISK_FIELDS):
            if raw!="✅ Save strategy settings": return ("Confirm with Save strategy settings or cancel.",{"keyboard":[[{"text":"✅ Save strategy settings"}],[{"text":"❌ Cancel setup"}]],"resize_keyboard":True})
            store.configure(owner,d["strategy"],d["capital"],d["risk"],int(d["leverage"]),int(d["positions"]),d["loss"])
            clear()
            return ("Strategy bound for live execution intent.\nShadow signals: 👻 Shadow signals.\nLive orders only after 📊 Readiness + ✅ Enable live trading + worker.\nTrading not enabled yet.",LIVE_KEYBOARD)
        key=RISK_FIELDS[d["step"]][0]
        try:
            value=float(raw)
            maximum={"capital":100000,"risk":5,"leverage":10,"positions":5,"loss":10}[key]
            if not math.isfinite(value) or not 0<value<=maximum or key in ("leverage","positions") and not value.is_integer(): raise ValueError()
        except ValueError:
            return ("Enter a valid number. "+RISK_FIELDS[d["step"]][1],{"keyboard":[[{"text":x} for x in RISK_FIELDS[d["step"]][2]],[{"text":"❌ Cancel setup"}]],"resize_keyboard":True})
        d[key]=value
        d["step"]+=1
        save(d)
    else:
        if row: clear()