"""Run one replica with python -m telegram_bot. Paper research only."""
import os
import time
import logging
import secrets
import httpx
from concurrent.futures import ThreadPoolExecutor
from threading import Thread

COMMANDS={"/today":"/research/leaderboard","/status":"/system/worker","/leaderboard":"/research/leaderboard?sort=return&order=desc&status=current&outcome=profitable","/strategies":"/research/leaderboard","/shorts":"/research/leaderboard","/shortleaderboard":"/research/leaderboard","/pumpwatch":"/research/pump-swing/candidates","/pumpleaderboard":"/research/leaderboard?reverse_only=false","/reverseleaderboard":"/research/leaderboard?reverse_only=true","/top5live":"/research/leaderboard/recreate-top5","/accounts":"/research/equity","/data":"/research/data/coverage","/markets":"/market/tickers","/batches":"/research/batches","/generate":"/research/generate","/pumpgenerate":"/research/pump-swing/generate","/snipergenerate":"/research/pump-swing/generate"}
HELP="Short Edge AI | Paper research\n/status - collector health\n/leaderboard - strategy rankings\n/accounts - paper accounts\n/data - data coverage\n/markets - market count\n/batches - generation history\n/generate - generate up to 20 strategies (API costs apply)"

MENU="⚡ TRADEHUB 2.0\n────────────\nSHORT EDGE AI  |  CONTROL CENTRE\n\n📊 Research — rankings, paper accounts & reversals\n🎯 Market watch — pump swing candidates\n🧠 Strategy lab — research history\n🔴 Live account — exchange & strategy controls\n📡 System — operational diagnostics\n\nChoose a section below."
BUTTONS=[["📌 Today","👀 Pump watch"],["📈 Strategies","🧪 Paper trades"],["🔄 Reverse strategy","🔄 Reverse leaderboard"],["🧠 Strategy lab","🔴 Live trading"],["🛠 System","🏠 Main menu"]]
LABELS={"📌 Today":"/today","👀 Pump watch":"/pumpwatch","📈 Strategies":"/leaderboard","🧪 Paper trades":"/accounts","🧠 Strategy lab":"/batches","🔴 Live trading":"/mylive","🛠 System":"/status","🏠 Main menu":"/start","🏆 Recreate top 5 24/7":"/top5live","🎯 Generate 5 sniper strategies":"/snipergenerate","🔄 Reverse strategy":"/reverse","🔄 Reverse leaderboard":"/reverseleaderboard","✅ Confirm generation":"/generate","❌ Cancel":"/start"}
KEYBOARD={"keyboard":[[{"text":x} for x in row] for row in BUTTONS],"resize_keyboard":True,"is_persistent":True}
LIVE_LABELS={"🔴 Live trading":"/mylive","🔗 Connect account":"/connect","💳 Check balance":"/balance","🧪 Test live connection":"/testlive","🎯 Strategies":"/select","🎯 Strategy":"/select","📋 My live strategies":"/mybindings","⚙️ Risk & leverage":"/mysettings","👻 Shadow signals":"/mytrades","📈 Exchange status":"/exchangestatus","📊 Readiness review":"/readiness","✅ Enable live trading":"/activatelive","⏸ Pause":"/mypause","▶️ Resume":"/myresume","🔌 Disconnect":"/disconnect","👤 Account status":"/mylive","🧾 Live fills (exchange)":"/livefills"}
LIVE_KEYBOARD={"keyboard":[[{"text":x} for x in row] for row in [["👤 Account status","💳 Check balance"],["📋 My live strategies","🎯 Strategies"],["📈 Exchange status","🧾 Live fills (exchange)"],["⚙️ Risk & leverage","👻 Shadow signals"],["📊 Readiness review","🧪 Test live connection"],["⏸ Pause","▶️ Resume"],["🔗 Connect account","🔌 Disconnect"],["✅ Enable live trading"],["🏠 Main menu"]]],"resize_keyboard":True}
CONFIRM={"keyboard":[[{"text":"✅ Confirm generation"},{"text":"❌ Cancel"}]],"resize_keyboard":True,"one_time_keyboard":True}
HEADINGS={"/today":"📌 TODAY","/status":"🛠 SYSTEM HEALTH","/leaderboard":"📈 STRATEGIES","/reverseleaderboard":"🔄 REVERSE STRATEGIES","/shorts":"📉 SHORT STRATEGIES","/shortleaderboard":"📉 SHORT LEADERBOARD","/accounts":"🧪 PAPER TRADES","/markets":"🌐 MARKET OVERVIEW","/data":"🗄 DATA CENTRE","/batches":"🧠 STRATEGY LAB","/generate":"✨ STRATEGY GENERATION"}

def menu_keyboard(rows):
    return {"keyboard":[[{"text":label} for label in row] for row in rows],"resize_keyboard":True}


# Keep each screen small enough to leave room for the conversation on a phone.
MENU="⚡ TRADEHUB\n\nYour trading desk\n\n📈 Research · discover and compare strategies\n👀 Pump watch · track potential reversals\n🔴 Live trading · manage your Bitunix account\n\nChoose a workspace below."
KEYBOARD=menu_keyboard([["🤖 Edge AI assistant"],["📌 Today","👀 Pump watch"],["📚 Research desk","🔴 Live trading"],["🧠 Strategy lab","🛠 System"],["🌊 Order Flow Lab"]])
LIVE_LABELS["🛑 Emergency stop entries"]="/emergencystop"
LIVE_KEYBOARD=menu_keyboard([["📋 My live strategies","🎯 Strategies"],["💳 Check balance","🧾 Live fills (exchange)"],["⚙️ Live controls","🏠 Main menu"]])
SECTION_MENUS={
    "📚 Research desk":("📚 RESEARCH DESK\n\nCompare paper performance, review swing shorts or reverse a strategy.\nReturns shown here are paper results.",menu_keyboard([["📈 Strategies","🧪 Paper trades"],["📉 Swing strategies","🏆 Swing leaderboard"],["🔄 Reverse strategy","🔄 Reverse leaderboard"],["🏆 Recreate top 5 24/7","🏠 Main menu"]])),
    "⚙️ Live controls":("⚙️ LIVE CONTROLS\n\nReview account status and settings before changing execution.\nPause stops new entries. Check existing positions and protective orders directly on Bitunix; emergency stop does not flatten them.",menu_keyboard([["👤 Account status","⚙️ Risk & leverage"],["✅ Enable live trading","📈 Exchange status"],["⏸ Pause","▶️ Resume"],["🛑 Emergency stop entries"],["🔧 Connection & diagnostics","🔴 Live trading"]])),
    "🔧 Connection & diagnostics":("🔧 CONNECTION & DIAGNOSTICS\n\nCheck your Bitunix connection or inspect execution readiness.",menu_keyboard([["🧪 Test live connection","📊 Readiness review"],["🔗 Connect account","🔌 Disconnect"],["👻 Shadow signals","🔴 Live trading"]])),
    "🧠 Strategy lab":("🧠 STRATEGY LAB\n\nCreate research strategies and follow their forward results.\nGeneration uses your configured AI service.",menu_keyboard([["🎯 Generate 5 sniper strategies"],["🧬 Strategy families","📜 Generation history"],["📊 Family intelligence"],["✨ Generate strategies"],["📉 Swing strategies","🏠 Main menu"]])),
}
EDGE_ACTIONS={
    "📊 Family intelligence":"Family intelligence",
    "📊 Today’s performance":"Performance today",
    "📅 Yesterday":"Best and worst strategy yesterday",
    "📈 Last 7 days":"Best and worst strategy over the last week",
    "🏆 Strategy intelligence":"Which strategies have the strongest evidence? Compare realised performance, sample size and drawdown.",
    "📂 Trade investigation":"Show recent paper trades and noteworthy execution issues, with evidence.",
    "🌊 Lab intelligence":"Order Flow Lab overview",
    "🛠 Full system audit":"Audit the entire system",
    "🔴 Live account analysis":"Inspect my live account snapshot, bindings and protection status. Read only.",
    "🔬 Research ideas":"Suggest research ideas based on the actual forward results. Do not create a draft.",
    "💬 Ask Edge":"Ask anything about the project; type your question."
}
EDGE_MENU=menu_keyboard([["📊 Today’s performance","📅 Yesterday"],["📈 Last 7 days","🏆 Strategy intelligence"],["📂 Trade investigation","🌊 Lab intelligence"],["🛠 Full system audit","🔴 Live account analysis"],["🔬 Research ideas","💬 Ask Edge"],["📊 Family intelligence"],["🧹 New conversation","🏠 Main menu"]])
ASSISTANT_KEYBOARD=menu_keyboard([["✅ Create suggested strategies","❌ Cancel strategy draft"],["🧹 New conversation","🏠 Main menu"]])
LABELS.update({"📉 Swing strategies":"/shorts","🏆 Swing leaderboard":"/shortleaderboard","✨ Generate strategies":"/confirm","📜 Generation history":"/batches"})
LABELS["🤖 Edge AI assistant"]="/assistant"
LABELS["🌊 Order Flow Lab"]="/oflab"
LABELS["🧬 Strategy families"]="/families"
LABELS["📊 Family intelligence"]="/familyintelligence"


def format_result(cmd,d):
    if cmd=="/today":
        rows=[x for x in d.get("strategies",[]) if x.get("account") and not x.get("retirement")]
        lines=[""]
        for x in rows[:5]:
            m=x.get("metrics") or {}; a=x.get("account") or {}
            lines.append(f"{x.get('name','Unnamed')[:32]}\n${float(a.get('balance',1000)):.2f} · {float(x.get('account_return_pct',0) or 0):+.2f}% · {m.get('closed',0)} closed / {m.get('open',0)} open")
        return "\n\n".join(lines) if len(lines)>1 else "\nNo strategy activity yet."
    if cmd=="/pumpwatch":
        rows=d.get("candidates",[])
        if not rows: return "🚨 PUMP SWING WATCH\n\nNo qualifying Bitunix candidates yet. The scanner may still be warming candle history."
        # Keep the watch Bitunix-only and collapse repeated venue/window rows.
        clean={}
        for x in rows:
            symbol=str(x.get("symbol",""))
            if symbol.upper().startswith(("BINANCE:","MEXC:")):
                continue
            key=symbol
            previous=clean.get(key)
            priority=lambda row: (bool(row.get("reversal_confirmed")), str(row.get("phase",""))=="slowing", float(row.get("gain_pct",0)))
            if previous is None or priority(x)>priority(previous):
                clean[key]=x
        rows=sorted(clean.values(), key=lambda x:(not bool(x.get("reversal_confirmed")), str(x.get("phase",""))!="slowing", -float(x.get("gain_pct",0)))) 
        if not rows: return "🚨 PUMP SWING WATCH\n\nNo Bitunix-only candidates are currently available."
        lines=["🚨 BITUNIX PUMP SWING WATCH","Any Bitunix coin · 100%+ pump over 24h / 3d / 7d","Confirmed reversals may enter immediately · slowing setups may arm limits",""]
        window_names={86400:"24h",259200:"3d",604800:"7d"}
        for x in rows[:6]:
            gain=float(x.get("gain_pct",0)); peak=float(x.get("peak",0)); last=float(x.get("last",0)); low=float(x.get("low",0))
            half=float(x.get("half_retrace_price",0)) or (low+(peak-low)*.5)
            target2=float(x.get("target2_price",0)) or (low+(peak-low)*.25)
            retrace=float(x.get("retracement_pct",0))
            limit_entry=float(x.get("limit_entry",0)) or peak*1.005
            limit_stop=float(x.get("limit_stop",0)) or peak*1.035
            phase=str(x.get("phase","pumping")).replace("_"," ").upper()
            confirmed=bool(x.get("reversal_confirmed"))
            state="✅ ENTRY CONDITION MET" if confirmed else "🎯 LIMIT ZONE ARMED" if phase=="SLOWING" else "⛔ RETRACED — NO ENTRY" if phase=="MISSED TOP" else "⏳ WATCHING — NO ENTRY YET"
            reason=str(x.get("reversal_reason","")).replace("_"," ")
            entry_text="after "+reason if confirmed else "wait for bearish rejection / structure break"
            window=window_names.get(int(x.get("window_seconds",0) or 0),str(x.get("window") or "watch"))
            lines.append(f"{x['symbol']} · {window} · +{gain:.1f}%\n{phase} · retrace {retrace:.1f}%\nEntry {limit_entry:.8g} · SL {limit_stop:.8g}\nTP1 {half:.8g} · TP2 {target2:.8g}\n{state}")
        return "\n\n".join(lines)+"\n\nShowing the six highest-priority setups. Use 👀 Pump watch to refresh."
    if cmd in ("/shorts","/shortleaderboard"):
        rows=[x for x in d.get("strategies",[]) if str(x.get("direction","")).lower()=="short" and (x.get("execution") or {}).get("market")=="pump_swings" and (x.get("execution") or {}).get("leverage")==5]
        if not rows: return "📉 SHORT STRATEGIES\n\nNo short strategies are currently available."
        lines=[""]
        for i,x in enumerate(rows[:15],1):
            m=x.get("metrics") or {}; a=x.get("account") or {}; cfg=x.get("execution") or {}
            lines.append(f"#{i} · {x.get('name','Unnamed short strategy')}\nID: {x.get('id','')[:12]}\n"
                         f"Leverage: {cfg.get('leverage',10)}x · Closed: {m.get('closed',0)} · Open: {m.get('open',0)}\n"
                         f"Balance: ${float(a.get('balance',1000)):.2f}\n"
                         f"Logic: {x.get('hypothesis','No hypothesis recorded')[:240]}")
        return "\n\n".join(lines)
    if cmd=="/strategies":
        lines=["📚 NAMED STRATEGY CATALOGUE",""]
        for i,x in enumerate(d.get("strategies",[])[:20],1):
            cfg=x.get("execution") or {}; account=x.get("account") or {}; m=x.get("metrics") or {}
            lines.append(f"{i}. {x.get('name', 'Unnamed strategy')}\nID {x['id'][:12]} · {x.get('direction', '')} · {cfg.get('leverage', 10)}x · {m.get('closed',0)} closed · ${float(account.get('balance',1000)):.2f}")
        return "\n\n".join(lines) if len(lines)>2 else "No named strategies yet."
    if cmd=="/status": return f"Collector: {d['status']}\nEvents: {d['events_processed']}\nLive trading: disabled"
    if cmd in ("/generate","/pumpgenerate","/snipergenerate"): return f"Queued up to {d['max_candidates']} dedicated pump-swing strategies. Check /shorts or /shortleaderboard."
    if cmd=="/top5live":
        rows=d.get("created",[])
        return "🏆 TOP 5 24/7 STRATEGIES\n\n"+"\n".join(("✅ " if x.get("created") else "↩️ ")+x.get("name", "24/7 Top-5 strategy")+f"\nID: {x['id'][:12]} · max open 3 · daily trades unlimited" for x in rows) if rows else "No eligible top-five strategies found."
    if cmd=="/data": return f"Candle series: {len(d['candles'])}\nCandles: {sum(x['bars'] for x in d['candles'])}\nTrade markets: {len(d['trades'])}"
    if cmd=="/markets": return f"Bitunix markets: {d['count']}"
    if cmd in ("/leaderboard","/reverseleaderboard"):
        lines=[]
        rows=d["strategies"]
        if cmd=="/leaderboard":
            from leaderboard_sort import rank_rows
            rows=rank_rows(rows,outcome="profitable")
        for i,x in enumerate(rows[:10],1):
            m=x["metrics"]
            account=x.get("account")
            balance=f"${account['balance']:.2f}" if account else "Pending"
            growth=x.get("account_return_pct")
            change=f"{growth:+.2f}%" if growth is not None else "Pending"
            status = "Retired" if x.get("retirement") else "Paused" if x.get("paused") else ""
            if cmd=="/reverseleaderboard" and not status:
                status=(x.get("scanner_reason") or "awaiting worker confirmation").replace("_"," ").capitalize()
            lines.append(f"#{i if cmd=='/leaderboard' else x.get('rank',i)} | {x['name']}\nBalance: {balance} ({change})\nClosed: {m['closed']} · Open: {m['open']}"+(f" · {status}" if status else ""))
        return "\n\n".join(lines) or ("No reversed strategies yet." if cmd=="/reverseleaderboard" else "No profitable current strategies with closed trades yet. Losing and untested strategies remain in the full results.")
    if cmd=="/accounts":
        return "\n".join(f"{x['id'][:10]} · ${x['balance']:.2f} · {x['open_positions']} open" for x in d["accounts"][:10]) or "No paper accounts yet."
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

RISK_FIELDS=[("leverage", "STEP 1 OF 3 · LEVERAGE\nChoose your leverage (1–20x).", ["1","3","5","10","15","20"]),
             ("positions", "STEP 2 OF 3 · OPEN POSITIONS\nHow many positions can this strategy hold?", ["1","2","3","5"])]

def live_picker_rows(rows, assigned=(), identities=None):
    """Show each eligible unassigned strategy ID once, in leaderboard order."""
    seen=set(assigned)
    identities=identities or {}
    seen_keys={identities[sid] for sid in seen if sid in identities}
    result=[]
    for row in sorted(rows,key=lambda x:(int(x.get("rank") or 999999),-float(x.get("account_return_pct") or 0),x["id"])):
        if row["id"] in seen or (row.get("account") or {}).get("initial_balance")!=1000 or row.get("retirement") or row.get("paused"):
            continue
        key=identities.get(row["id"])
        if key is not None and key in seen_keys: continue
        if key is not None: seen_keys.add(key)
        seen.add(row["id"])
        result.append(row)
    return result

def live_picker_view(rows, selected, token, page=0):
    """Build a paginated, inline picker; callback data contains no credentials."""
    size=6
    pages=max(1,(len(rows)+size-1)//size)
    page=max(0,min(page,pages-1))
    buttons=[]
    lines=["🎯 ADD LIVE STRATEGIES","────────────",f"{len(selected)} selected · Page {page+1}/{pages}", ""]
    for i in range(page*size,min(len(rows),(page+1)*size)):
        row=rows[i]; sid=row["id"]; name=row.get("name") or "Unnamed"
        metrics=row.get("metrics") or {}
        ret=float(row.get("account_return_pct") or 0)
        mark="✅" if sid in selected else "⬜"
        lines.append(f"{mark} #{row.get('rank') or '–'} {name[:100]}\n    {ret:+.2f}% · {metrics.get('closed',0)} closed")
        action="remove" if sid in selected else "add"
        buttons.append([{"text":f"{mark} #{row.get('rank') or '–'} {name[:32]}", "callback_data":f"lp:{token}:{action}:{i}"}])
    nav=[]
    if page>0: nav.append({"text":"‹ Previous","callback_data":f"lp:{token}:page:{page-1}"})
    if page+1<pages: nav.append({"text":"Next ›","callback_data":f"lp:{token}:page:{page+1}"})
    if nav: buttons.append(nav)
    if selected: buttons.append([{"text":f"Continue · {len(selected)} selected","callback_data":f"lp:{token}:continue:0"}])
    buttons.append([{"text":"Cancel","callback_data":f"lp:{token}:cancel:0"}])
    if not rows: lines.append("No unassigned eligible strategies.")
    lines.extend(["","Existing assignments are hidden. Paper results are not live returns."])
    return "\n".join(lines), {"inline_keyboard":buttons}, page

def live_dashboard(status, pref):
    profile=pref.get("execution_profile") or {}
    return "\n".join([
        "🔴 LIVE ACCOUNT CENTRE","────────────",
        "Account status",
        "• Credentials: "+("Saved" if status.get("credentials_saved") else "Not connected"),
        "• Exchange verification: "+("Recent" if status.get("exchange_verified") else "Not verified / expired"),
        "• Strategy assignments: "+str(len(pref.get("strategies") or [])),
        "• New entries paused: "+("Yes" if pref.get("paused") else "No"),
        "",
        "Execution controls",
        "• Account activation: "+("On" if status.get("user_execution_enabled") else "Off"),
        "• Effective live flag: "+("On" if status.get("execution_enabled") else "Off"),
        "• Worker route: "+("Armed" if profile.get("worker_should_execute") else "Not armed"),
        "",
        "Use My live strategies to review bindings; Exchange status for exchange-confirmed positions.",
    ])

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
    if raw=="/confirmremovelive":
        if not store.member(owner):return ("Invitation required.",LIVE_KEYBOARD)
        pending=json.loads(row["payload"]) if row and row["expires"]>now else {}
        if pending.get("kind")!="remove_live_bindings":
            return ("Removal confirmation expired. Open My live strategies.",LIVE_KEYBOARD)
        try:
            removed=store.remove_bindings(owner,pending["expected"])
        except ValueError as exc:
            return ("Removal blocked: "+str(exc),LIVE_KEYBOARD)
        clear()
        return (f"Removed {removed} live assignment(s). Live activation OFF; new entries paused. Credentials and trade history retained. Select a strategy, review readiness, resume and explicitly activate when ready.",LIVE_KEYBOARD)
    if raw.startswith("/removelive ") or raw in ("/clearlive","🗑 Clear live strategies"):
        if not store.member(owner):return ("Invitation required.",LIVE_KEYBOARD)
        bindings=store.strategy_preferences(owner)
        if raw.startswith("/removelive "):
            prefix=raw.split(" ",1)[1].strip()
            bindings=[b for b in bindings if len(prefix)>=12 and b["strategy_id"].startswith(prefix)]
            if len(bindings)!=1:return ("Assignment not found or ambiguous. Open My live strategies.",LIVE_KEYBOARD)
        if not bindings:return ("No live assignments to remove.",LIVE_KEYBOARD)
        save({"kind":"remove_live_bindings","expected":{b["strategy_id"]:b["updated_ts"] for b in bindings}})
        return (f"Remove {len(bindings)} live assignment(s)? This disarms and pauses the account; requires a fresh flat Bitunix snapshot and no unresolved orders. It does not close positions, cancel exchange orders, delete paper strategies or remove credentials.",menu_keyboard([["/confirmremovelive","❌ Cancel setup"]]))
    if row and json.loads(row["payload"]).get("kind")=="remove_live_bindings":
        clear()
        if raw=="❌ Cancel setup":return ("Removal cancelled; no assignments changed.",LIVE_KEYBOARD)
        row=None
    if raw in ("/cancel","❌ Cancel setup","🏠 Main menu","/start","/disconnect") or raw in LABELS or raw in LIVE_LABELS or raw in SECTION_MENUS:
        clear()
        return ("Setup cancelled. Saved settings unchanged.",LIVE_KEYBOARD) if raw in ("/cancel","❌ Cancel setup") else None
    if not store.member(owner): return None
    if raw.startswith("Edit live: "):
        prefix=raw.split("|",1)[0][len("Edit live: "):].strip()
        matches=[x for x in store.strategy_preferences(owner) if len(prefix)>=12 and x["strategy_id"].startswith(prefix)]
        if len(matches)!=1: return ("Assignment no longer available. Open My live strategies.",LIVE_KEYBOARD)
        binding=matches[0]; cfg=binding["settings"]
        d={"version":3,"strategies":[binding["strategy_id"]],"step":0,"editing":True,
           "capital":cfg["capital"],"risk":cfg["risk_pct"],"leverage":cfg["leverage"],
           "positions":cfg["max_positions"],"loss":cfg["daily_loss_pct"],
           "sizing_mode":cfg.get("sizing_mode","risk_based"),"sizing_value":cfg.get("sizing_value")}
        save(d)
    elif raw.startswith("Strategy ID: "):
        prefix=raw.split()[2]
        rows=db.execute("SELECT id FROM research_accounts WHERE id LIKE ? AND initial_balance=1000",(prefix+"%",)).fetchall() if len(prefix)>=12 else []
        if len(rows)!=1: return ("Strategy no longer available. Select again.",LIVE_KEYBOARD)
        d={"version":3,"strategies":[rows[0]["id"]],"step":0,"capital":1000,"risk":5,"loss":5}
        save(d)
    elif row and row["expires"]>now and not raw.startswith("/") and raw not in LIVE_LABELS:
        d=json.loads(row["payload"])
        if d.get("version")!=3:
            clear()
            return ("Setup was opened before a menu update. Start again; saved settings unchanged.",LIVE_KEYBOARD)
        if d["step"]==len(RISK_FIELDS):
            if d.get("sizing_pending"):
                mode=d["sizing_mode"]
                try:
                    value=float(raw)
                    maximum=100 if mode=="account_pct" else 100000
                    if not math.isfinite(value) or not 0<value<=maximum: raise ValueError()
                except ValueError:
                    unit="percent (0–100)" if mode=="account_pct" else "USDT (0–100,000)"
                    return ("Enter a valid fixed size in "+unit+".",{"keyboard":[[{"text":"❌ Cancel setup"}]],"resize_keyboard":True})
                d["sizing_value"]=value
                d.pop("sizing_pending",None)
                save(d)
                mode=d.get("sizing_mode","risk_based")
                sizing=(f"{value:g}% of available account" if mode=="account_pct" else f"${value:g} fixed USDT")
                return (f"Review live strategy settings\nStrategies selected: {len(d['strategies'])}\nIDs: {', '.join(x[:12] for x in d['strategies'])}\nPosition sizing: {sizing}\nAccount balance: fetched from Bitunix when saving\nRisk cap: {d['risk']:g}%\nDaily loss limit: {d['loss']:g}%\nLeverage: {d['leverage']:g}x\nPositions: {d['positions']:g}\n\nThese settings apply to every selected strategy. Shadow mode runs immediately (hypothetical). Live Bitunix orders require readiness + activation.",{"keyboard":[[{"text":"📊 Percentage of account"},{"text":"💵 Fixed USDT size"}],[{"text":"✅ Save strategy settings"}],[{"text":"❌ Cancel setup"}]],"resize_keyboard":True})
            elif raw=="📊 Percentage of account":
                d["sizing_mode"]="account_pct"
                d["sizing_pending"]=True
                save(d)
                return ("Percentage of available account per trade (0–100). Risk-per-trade remains a hard safety cap.",{"keyboard":[[{"text":"❌ Cancel setup"}]],"resize_keyboard":True})
            elif raw=="💵 Fixed USDT size":
                d["sizing_mode"]="fixed_usdt"
                d["sizing_pending"]=True
                save(d)
                return ("Fixed position notional in USDT (0–100,000). Risk-per-trade remains a hard safety cap.",{"keyboard":[[{"text":"❌ Cancel setup"}]],"resize_keyboard":True})
            elif raw!="✅ Save strategy settings":
                return ("Choose a sizing mode, or save the legacy risk-based setting.",{"keyboard":[[{"text":"📊 Percentage of account"},{"text":"💵 Fixed USDT size"}],[{"text":"✅ Save strategy settings"}],[{"text":"❌ Cancel setup"}]],"resize_keyboard":True})
            if raw=="✅ Save strategy settings":
                d["capital"]=float(store.balance(owner)["available_usdt"])
                if d["capital"]<=0:
                    return ("No available USDT on Bitunix. Refresh your balance after funding.",LIVE_KEYBOARD)
                store.configure_many(owner,d["strategies"],d["capital"],d["risk"],int(d["leverage"]),int(d["positions"]),d["loss"],d.get("sizing_mode","risk_based"),d.get("sizing_value"),existing_only=bool(d.get("editing")),new_only=not d.get("editing"))
            else:
                return ("Choose a sizing mode, or save the legacy risk-based setting.",{"keyboard":[[{"text":"📊 Percentage of account"},{"text":"💵 Fixed USDT size"}],[{"text":"✅ Save strategy settings"}],[{"text":"❌ Cancel setup"}]],"resize_keyboard":True})
            clear()
            return ("Strategy settings saved. Existing activation was not changed. Paper research continues independently.",LIVE_KEYBOARD)
        key=RISK_FIELDS[d["step"]][0]
        try:
            value=float(d[key]) if raw=="Keep current" and d.get("editing") else float(raw)
            maximum={"capital":100000,"risk":5,"leverage":20,"positions":5,"loss":10}[key]
            if not math.isfinite(value) or not 0<value<=maximum or key in ("leverage","positions") and not value.is_integer(): raise ValueError()
        except ValueError:
            return ("Enter a valid number. "+RISK_FIELDS[d["step"]][1],{"keyboard":[[{"text":x} for x in RISK_FIELDS[d["step"]][2]],[{"text":"❌ Cancel setup"}]],"resize_keyboard":True})
        d[key]=value
        d["step"]+=1
        save(d)
    else:
        if row: clear()
        if raw=="✅ Save strategy settings": return ("Setup expired. Select your strategy again.",LIVE_KEYBOARD)
        return None
    if d["step"]<len(RISK_FIELDS):
        key,question,choices=RISK_FIELDS[d["step"]]
        if d.get("editing"):
            question+=f"\nCurrent: {d[key]:g}"
            choices=choices+["Keep current"]
        return (question+"\nChoose a button or type a number. Setup expires after 10 minutes of inactivity.",{"keyboard":[[{"text":x} for x in choices],[{"text":"❌ Cancel setup"}]],"resize_keyboard":True})
    mode=d.get("sizing_mode","risk_based")
    sizing=("Legacy risk-based" if mode=="risk_based" else f"{float(d.get('sizing_value',0)):g}% of available account" if mode=="account_pct" else f"${float(d.get('sizing_value',0)):g} fixed USDT")
    return (f"Review live strategy settings\nStrategies selected: {len(d['strategies'])}\nIDs: {', '.join(x[:12] for x in d['strategies'])}\nPosition sizing: {sizing}\nAccount balance: fetched from Bitunix when saving\nRisk cap: {d['risk']:g}%\nDaily loss limit: {d['loss']:g}%\nLeverage: {d['leverage']:g}x\nPositions: {d['positions']:g}\n\nThese settings apply to every selected strategy. Shadow mode runs immediately (hypothetical). Live Bitunix orders require readiness + activation.",{"keyboard":[[{"text":"📊 Percentage of account"},{"text":"💵 Fixed USDT size"}],[{"text":"✅ Save strategy settings"}],[{"text":"❌ Cancel setup"}]],"resize_keyboard":True})

def polling_lock_key(token):
    # Stable signed PostgreSQL bigint, never log the token or digest.
    import hashlib
    return int.from_bytes(hashlib.sha256(("shortedge:telegram:"+token).encode()).digest()[:8],"big",signed=True)

def main():
    from storage import connect
    db=connect(os.environ["DATABASE_URL"])
    try:
        if not hasattr(db,"conn"):
            # Local development uses one process.
            poll()
            return
        key=polling_lock_key(os.environ["TELEGRAM_BOT_TOKEN"])
        waited=False
        while not db.execute("SELECT pg_try_advisory_lock(?)",(key,)).fetchone()[0]:
            if not waited:logging.info("TELEGRAM POLLER WAITING | previous deployment owns lock")
            waited=True
            time.sleep(2)
        logging.info("TELEGRAM POLLER OWNER | acquired")
        def verify():
            # A dead DB session invalidates the lock. Never keep polling.
            try:db.execute("SELECT 1").fetchone()
            except Exception:
                logging.critical("TELEGRAM POLLER FENCE LOST | exiting")
                os._exit(1)
        poll(verify)
    finally:db.close()

def poll(verify_owner=lambda:None):
    logging.getLogger("httpx").setLevel(logging.CRITICAL)
    logging.getLogger("httpcore").setLevel(logging.CRITICAL)
    token=os.environ["TELEGRAM_BOT_TOKEN"]
    chat=os.environ["TELEGRAM_CHAT_ID"]
    if not chat.isdecimal(): raise ValueError("Use your private positive Telegram chat ID")
    base=os.environ["RESEARCH_API_URL"].rstrip("/")
    auth={"Authorization":"Bearer "+os.environ["DASHBOARD_TOKEN"]}
    url="https://api.telegram.org/bot"+token+"/"
    offset=None
    with httpx.Client(timeout=40) as client:
        def tg(method,body):
            verify_owner()
            response=client.post(url+method,json=body)
            if response.status_code==409:
                logging.error("Telegram conflict: another polling instance or webhook is active. Ensure only one bot replica.")
                time.sleep(30)
                raise RuntimeError("Telegram polling conflict")
            if response.status_code!=200:
                if method=="editMessageText" and response.status_code==400 and "message is not modified" in response.text.lower():raise RuntimeError("Telegram message not modified")
                raise RuntimeError("Telegram request failed")
            d=response.json()
            if not d.get("ok"): raise RuntimeError("Telegram rejected request")
            return d["result"]
        # This bot is polling-only. Clear a stale webhook left by an older
        # deployment before checking updates; do not discard queued updates.
        tg("deleteWebhook",{"drop_pending_updates":False})
        info=tg("getWebhookInfo",{})
        if info.get("url"):
            raise RuntimeError("Webhook configured; remove it before starting polling")
        tg("setMyCommands",{"commands":[{"command":k[1:],"description":v.split(" ",1)[-1].title()} for k,v in HEADINGS.items()]+[{"command":"start","description":"Open control centre"},{"command":"terminal","description":"Open Terminal 4.0"},{"command":"notifications","description":"Notification preferences"},{"command":"chart","description":"Market chart: BTC 15m ema rsi"},{"command":"flow","description":"Order Flow Lab chart"},{"command":"equity","description":"Strategy equity chart"},{"command":"compare","description":"Compare strategy equity"},{"command":"heatmap","description":"Scanner market heatmap"},{"command":"gainers","description":"Scanner gainers"},{"command":"losers","description":"Scanner losers"},{"command":"chartstatus","description":"Chart delivery status"}]})
        logging.info("Telegram polling started")
        from terminal_delivery import run as delivery_lane
        from terminal_views import view as terminal_view,home_view
        from terminal_notifications import ensure as ensure_terminal
        from storage import connect as terminal_connect
        terminal_path=os.environ["DATABASE_URL"]
        for chart_lane in (False,True):
            Thread(target=delivery_lane,args=(terminal_path,chat,url,chart_lane),daemon=True,name="terminal-charts" if chart_lane else "terminal-delivery").start()
        def terminal_response(owner,action,message_id=None):
            db=terminal_connect(terminal_path)
            try:
                ensure_terminal(db)
                if hasattr(db,"conn"):db.execute("SET statement_timeout TO '8s'")
                result=terminal_view(db,owner,action)
            finally:db.close()
            if isinstance(result,dict):return result
            text,markup=result
            body={"chat_id":owner,"text":text,"parse_mode":"HTML","reply_markup":markup,"link_preview_options":{"is_disabled":True}}
            if message_id is None:tg("sendMessage",body)
            else:
                try:tg("editMessageText",{**body,"message_id":message_id})
                except RuntimeError as exc:
                    if str(exc)!="Telegram message not modified":tg("sendMessage",body)
            return None
        seen={}
        collector=None
        failures=0
        api_failures=0
        api_down=False
        next_check=0
        next_poll_health=0
        reverse_pending=None
        live_selection={}
        picker_sessions={}
        assistant_mode=set()
        assistant_drafts={}
        assistant_busy=set()
        assistant_pool=ThreadPoolExecutor(max_workers=2,thread_name_prefix="edge-ai")
        def assistant_request(owner,message):
            try:
                with httpx.Client(timeout=100) as assistant_client:
                    response=assistant_client.post(base+"/assistant/chat",headers=auth,json={"owner":owner,"message":message})
                    response.raise_for_status()
                    result=response.json()
                if result.get("draft_id"):
                    assistant_drafts[owner]=result["draft_id"]
                    cfg=result.get("generation_config") or {}
                    answer=result["answer"]+f"\n\n🧪 STRATEGY DRAFT\n{cfg.get('count',0)} forward-test strategies · {cfg.get('style','')} · {cfg.get('direction','')}\nFamily: {cfg.get('family') or 'mixed'}\nConfirm below to queue them."
                    markup=ASSISTANT_KEYBOARD
                else:
                    answer=result["answer"]
                    markup=EDGE_MENU
            except Exception as exc:
                status=exc.response.status_code if isinstance(exc,httpx.HTTPStatusError) else None
                logging.warning("AI assistant failed | type=%s status=%s",type(exc).__name__,status)
                assistant_drafts.pop(owner,None)
                answer=("Edge received your request but could not complete it. Try a narrower question." if status==422 else
                        "Edge authentication failed. The project assistant needs a configuration check." if status in (401,403) else
                        "Edge could not complete the request. System and trading health have not been verified.")
                markup=menu_keyboard([["🧹 New conversation","🏠 Main menu"]])
            try:
                with httpx.Client(timeout=20) as telegram_client:
                    # Telegram caps message size; retain the whole report in ordered chunks.
                    remaining=answer
                    while remaining:
                        cut=min(3500,len(remaining))
                        if cut<len(remaining):
                            boundary=remaining.rfind("\n",0,cut)
                            if boundary>100:cut=boundary
                        part=remaining[:cut];remaining=remaining[cut:].lstrip("\n")
                        payload={"chat_id":owner,"text":part}
                        if not remaining:payload["reply_markup"]=markup
                        telegram_client.post(url+"sendMessage",json=payload).raise_for_status()
            finally: assistant_busy.discard(owner)
        def check_connections():
            from live_accounts import LiveAccounts
            store=LiveAccounts(os.environ["DATABASE_URL"])
            try:
                store.db.execute("CREATE TABLE IF NOT EXISTS live_connection_notices(telegram_id TEXT PRIMARY KEY, updated_ts REAL NOT NULL)")
                rows=store.db.execute("SELECT c.telegram_id,c.updated_ts FROM live_credentials c LEFT JOIN live_connection_notices n ON n.telegram_id=c.telegram_id WHERE n.updated_ts IS NULL OR n.updated_ts<c.updated_ts ORDER BY c.updated_ts LIMIT 10").fetchall()
                for row in rows:
                    owner=row["telegram_id"]
                    try:
                        result=store.balance(owner)
                        reply="✅ BITUNIX CONNECTION VERIFIED\nAvailable USDT: "+result["available_usdt"]+"\n\nSelect live strategy to bind research signals to your account.\nConnect does not enable trading."
                    except Exception:
                        reply="🔐 API credentials saved securely. Bitunix verification unsuccessful or unavailable. Check API permissions and IP restrictions, then tap Check balance. Real orders disabled."
                    tg("sendMessage",{"chat_id":owner,"text":reply,"reply_markup":LIVE_KEYBOARD})
                    store.db.execute("INSERT INTO live_connection_notices VALUES(?,?) ON CONFLICT(telegram_id) DO UPDATE SET updated_ts=excluded.updated_ts",(owner,row["updated_ts"]))
            finally: store.close()
        # Read-only private authentication verification once per bot deployment.
        # Log aggregate outcomes only, never account IDs, balances or credentials.
        from live_accounts import LiveAccounts
        verification_store=LiveAccounts(os.environ["DATABASE_URL"])
        try:
            owners=verification_store.db.execute("SELECT telegram_id FROM live_credentials ORDER BY telegram_id LIMIT 100").fetchall()
            verified=0
            for row in owners:
                try:
                    verification_store.balance(row["telegram_id"])
                    verified+=1
                except ValueError: pass
            logging.info("PRIVATE AUTH CHECK | checked=%d verified=%d failed=%d orders_enabled=false",len(owners),verified,len(owners)-verified)
        finally: verification_store.close()
        while True:
            try:
                if time.monotonic()>=next_check:
                    next_check=time.monotonic()+60
                    try: check_connections()
                    except Exception as exc: logging.warning("Connection notice check failed | type=%s",type(exc).__name__)
                    # Durable background lanes handle trade, live and health notices.
                updates=tg("getUpdates",{"offset":offset,"timeout":25,"allowed_updates":["message","callback_query"]})
                if time.monotonic()>=next_poll_health:
                    logging.info("TELEGRAM POLL HEALTH | success=true updates=%d",len(updates))
                    next_poll_health=time.monotonic()+60
                for u in updates:
                    verify_owner()
                    offset=u["update_id"]+1
                    callback=u.get("callback_query")
                    if callback:
                        m=callback.get("message") or {}
                        owner=str(m.get("chat",{}).get("id"))
                        data=str(callback.get("data") or "")
                        if data.startswith("t4:"):
                            if owner!=chat or m.get("chat",{}).get("type")!="private" or str(callback.get("from",{}).get("id"))!=owner:
                                tg("answerCallbackQuery",{"callback_query_id":callback["id"],"text":"Private project workspace."})
                                continue
                            tg("answerCallbackQuery",{"callback_query_id":callback["id"]})
                            action=data[3:]
                            try:
                                # Preserve trade notifications and their evidence; navigation edits only menu screens.
                                separate=action=="incident" or action.startswith(("trade:","strategy:","chart:","ask:","equity:","askprofile:"))
                                result=terminal_response(owner,action,None if separate else m["message_id"])
                            except Exception as exc:
                                logging.warning("Terminal action failed | type=%s",type(exc).__name__)
                                tg("sendMessage",{"chat_id":owner,"text":"Requested terminal record is unavailable. No state change was made."})
                                continue
                            if not result:continue
                            if result.get("ask"):
                                if owner in assistant_busy:
                                    tg("sendMessage",{"chat_id":owner,"text":"Edge is already analysing a request."});continue
                                assistant_mode.add(owner);assistant_busy.add(owner)
                                tg("sendMessage",{"chat_id":owner,"text":"🧠 Analysing recorded evidence…"})
                                assistant_pool.submit(assistant_request,owner,result["ask"]);continue
                            handoff={"radar":"👀 Pump watch","live":"🔴 Live trading","edge":"🤖 Edge AI assistant","factory":"🧠 Strategy lab","labmenu":"🌊 Order Flow Lab","researchmenu":"📚 Research desk"}.get(result.get("handoff"))
                            if not handoff:continue
                            assistant_mode.discard(owner)
                            m={"chat":m["chat"],"from":callback["from"],"text":handoff}
                            callback=None
                        else:
                            session=picker_sessions.get(owner)
                            parts=str(callback.get("data") or "").split(":")
                            valid=(m.get("chat",{}).get("type")=="private" and str(callback.get("from",{}).get("id"))==owner and session and time.monotonic()<session["expires"] and len(parts)==4 and parts[0]=="lp" and parts[1]==session["token"])
                            if not valid:
                                tg("answerCallbackQuery",{"callback_query_id":callback["id"],"text":"Menu expired. Open Strategies again."})
                                continue
                            action=parts[2]
                            try: value=int(parts[3])
                            except ValueError:
                                tg("answerCallbackQuery",{"callback_query_id":callback["id"],"text":"Invalid selection."})
                                continue
                            from live_accounts import LiveAccounts
                            picker_store=LiveAccounts(os.environ["DATABASE_URL"])
                            try:
                                if not picker_store.member(owner):
                                    tg("answerCallbackQuery",{"callback_query_id":callback["id"],"text":"Account unavailable."})
                                    continue
                                assigned={x["strategy_id"] for x in picker_store.strategy_preferences(owner)}
                            finally: picker_store.close()
                            selected=live_selection.setdefault(owner,set())
                            selected.difference_update(assigned)
                            rows=session["rows"]
                            if action in ("add","remove") and 0<=value<len(rows):
                                sid=rows[value]["id"]
                                if action=="add" and sid not in assigned: selected.add(sid)
                                elif action=="remove": selected.discard(sid)
                            elif action=="page": session["page"]=value
                            elif action=="continue" and selected:
                                tg("answerCallbackQuery",{"callback_query_id":callback["id"]})
                                tg("editMessageText",{"chat_id":owner,"message_id":m["message_id"],"text":f"{len(selected)} strategies selected. Review settings in the next message."})
                                picker_sessions.pop(owner,None)
                                m={"chat":m["chat"],"from":callback["from"],"text":"✅ Continue to risk settings"}
                            elif action=="cancel":
                                picker_sessions.pop(owner,None)
                                live_selection.pop(owner,None)
                                tg("answerCallbackQuery",{"callback_query_id":callback["id"]})
                                tg("editMessageText",{"chat_id":owner,"message_id":m["message_id"],"text":"Selection cancelled. Saved settings unchanged."})
                                continue
                            else:
                                tg("answerCallbackQuery",{"callback_query_id":callback["id"],"text":"Choose a strategy first."})
                                continue
                            if action!="continue":
                                reply,markup,session["page"]=live_picker_view(rows,selected,session["token"],session["page"])
                                tg("answerCallbackQuery",{"callback_query_id":callback["id"]})
                                if reply!=m.get("text") or markup!=m.get("reply_markup"):
                                    tg("editMessageText",{"chat_id":owner,"message_id":m["message_id"],"text":reply,"reply_markup":markup})
                                continue
                    else:
                        m=u.get("message",{})
                    owner=str(m.get("chat",{}).get("id"))
                    if m.get("chat",{}).get("type")!="private" or str(m.get("from",{}).get("id"))!=owner: continue
                    raw=m.get("text","").strip()
                    from chart_pro import COMMANDS as chart_commands,parse_command as parse_chart,request as request_chart,status as chart_status
                    if raw and raw.split()[0].split("@")[0].lower() in chart_commands:
                        if owner!=chat:
                            tg("sendMessage",{"chat_id":owner,"text":"Chart Pro is restricted to the project owner."})
                            continue
                        db=None
                        try:
                            spec=parse_chart(raw)
                            db=terminal_connect(terminal_path)
                            ensure_terminal(db)
                            if spec["type"]=="status":reply=chart_status(db,owner)
                            else:
                                request_chart(db,owner,spec)
                                reply="📈 CHART PRO | Request queued. Only matching recorded observations will be rendered."
                            tg("sendMessage",{"chat_id":owner,"text":reply})
                        except ValueError as exc:tg("sendMessage",{"chat_id":owner,"text":str(exc)})
                        except Exception:tg("sendMessage",{"chat_id":owner,"text":"Chart Pro temporarily unavailable. No trading state was changed."})
                        finally:
                            if db:db.close()
                        continue
                    if owner==chat and raw.split("@")[0] in ("/start","🏠 Main menu","/terminal","/notifications","⚙ Notification settings"):
                        assistant_mode.discard(owner)
                        reverse_pending=None;picker_sessions.pop(owner,None);live_selection.pop(owner,None)
                        # Remove old reply keyboard; next screen uses native inline controls.
                        tg("sendMessage",{"chat_id":owner,"text":"SHORT EDGE AI · private terminal","reply_markup":{"remove_keyboard":True}})
                        terminal_response(owner,"settings" if raw in ("/notifications","⚙ Notification settings") else "home")
                        continue
                    if owner==chat and raw.split("@")[0] in ("/today","📌 Today","/status","🛠 System","/leaderboard","📈 Strategies"):
                        assistant_mode.discard(owner)
                        terminal_response(owner,"briefing" if raw in ("/today","📌 Today") or raw.startswith("/today@") else "health" if raw in ("/status","🛠 System") or raw.startswith("/status@") else "performance")
                        continue
                    lab_modes={"📡 OF Market radar":"radar","🔎 OF Setups":"setups","⚙️ OF Risk":"risk","🛠 OF Health":"health","/oflab":"radar","📂 OF Paper trades":"trades","🏆 OF Rankings":"rankings"}
                    if raw=="🌊 Order Flow Lab" or raw in lab_modes:
                        if owner!=chat:
                            tg("sendMessage",{"chat_id":owner,"text":"Order Flow Lab is restricted to the project owner."})
                            continue
                        assistant_mode.discard(owner)
                        lab_keyboard=menu_keyboard([["📡 OF Market radar","🔎 OF Setups"],["⚙️ OF Risk","🛠 OF Health"],["📂 OF Paper trades","🏆 OF Rankings"],["🏠 Main menu"]])
                        try:
                            from orderflow_ui import telegram_summary
                            response=client.get(base+"/research/orderflow/status",headers=auth)
                            response.raise_for_status()
                            data=response.json()
                            mode=lab_modes.get(raw,"radar")
                            if mode in ("trades","rankings"):
                                paper=client.get(base+"/research/orderflow/paper",headers=auth,params={"limit":50})
                                paper.raise_for_status()
                                data["paper"]=paper.json()
                            reply=telegram_summary(data,mode)
                        except Exception:
                            reply="Order Flow Lab data unavailable. No market or trade health claim can be made."
                        tg("sendMessage",{"chat_id":owner,"text":reply,"reply_markup":lab_keyboard})
                        continue
                    if owner!=chat and (raw in ("🤖 Edge AI assistant","🧹 New conversation","❌ Cancel strategy draft","✅ Create suggested strategies") or raw in EDGE_ACTIONS or owner in assistant_mode):
                        assistant_mode.discard(owner)
                        tg("sendMessage",{"chat_id":owner,"text":"Edge project assistant is restricted to the project owner."})
                        continue
                    if raw in ("🧬 Strategy families","/families") or raw.startswith("Design: "):
                        if owner!=chat:
                            tg("sendMessage",{"chat_id":owner,"text":"Strategy Studio is restricted to the project owner."})
                            continue
                        from strategy_design import family_menu,family_request
                        if raw in ("🧬 Strategy families","/families"):
                            assistant_mode.discard(owner)
                            assistant_drafts.pop(owner,None)
                            reply,rows=family_menu()
                            tg("sendMessage",{"chat_id":owner,"text":reply,"reply_markup":menu_keyboard(rows)})
                            continue
                        try: raw=family_request(raw.split(": ",1)[1])
                        except (ValueError,KeyError):
                            tg("sendMessage",{"chat_id":owner,"text":"Unknown research family. Use /families."})
                            continue
                        assistant_mode.add(owner)
                    if raw=="🤖 Edge AI assistant":
                        assistant_mode.add(owner)
                        tg("sendMessage",{"chat_id":owner,"text":"🤖 EDGE AI 3.0\nQUANTITATIVE INTELLIGENCE CENTRE\n\nExact performance analytics, strategy diagnostics, Order Flow Lab and owner-only live account observations.\n\nChoose a report or type your own question. Research generation needs confirmation. No trading settings are changed by analysis.","reply_markup":EDGE_MENU})
                        continue
                    if raw=="/familyintelligence": raw="📊 Family intelligence"
                    if raw in EDGE_ACTIONS:
                        assistant_mode.add(owner)
                        if raw=="💬 Ask Edge":
                            tg("sendMessage",{"chat_id":owner,"text":"Type any project question.","reply_markup":EDGE_MENU})
                            continue
                        raw=EDGE_ACTIONS[raw]
                    if raw=="🧹 New conversation":
                        try: client.post(base+"/assistant/history/clear",headers=auth,json={"owner":owner}).raise_for_status()
                        except Exception:
                            tg("sendMessage",{"chat_id":owner,"text":"Could not clear conversation. Existing history has been retained.","reply_markup":EDGE_MENU})
                            continue
                        assistant_drafts.pop(owner,None); assistant_mode.add(owner)
                        tg("sendMessage",{"chat_id":owner,"text":"New conversation started. What shall we investigate or build?","reply_markup":EDGE_MENU})
                        continue
                    if raw=="❌ Cancel strategy draft":
                        assistant_drafts.pop(owner,None); assistant_mode.add(owner)
                        tg("sendMessage",{"chat_id":owner,"text":"Draft cancelled. Keep chatting and we can refine the idea.","reply_markup":menu_keyboard([["🧹 New conversation","🏠 Main menu"]])})
                        continue
                    if raw=="✅ Create suggested strategies":
                        draft=assistant_drafts.pop(owner,None)
                        if not draft: reply="There is no pending strategy draft. Ask Edge AI to design one first."
                        else:
                            try:
                                response=client.post(base+f"/assistant/drafts/{draft}/confirm",headers=auth,json={"owner":owner})
                                response.raise_for_status(); result=response.json()
                                reply=f"✅ Strategy research queued\n\n{result['max_candidates']} candidates will be validated and admitted to forward paper testing.\nBatch: {result['batch'][:16]}"
                            except Exception: reply="The draft could not be queued. It may have expired or the daily generation limit may be full."
                        tg("sendMessage",{"chat_id":owner,"text":reply,"reply_markup":ASSISTANT_KEYBOARD})
                        continue
                    if raw=="🏠 Main menu": assistant_mode.discard(owner)
                    elif owner in assistant_mode and raw and not raw.startswith("/") and raw not in LABELS and raw not in LIVE_LABELS and raw not in SECTION_MENUS and raw!="🗑 Clear live strategies":
                        if owner in assistant_busy:
                            tg("sendMessage",{"chat_id":owner,"text":"I’m still analysing your last message. I’ll reply here when it’s ready."})
                            continue
                        assistant_busy.add(owner)
                        tg("sendMessage",{"chat_id":owner,"text":"🧠 Checking your project data…"})
                        assistant_pool.submit(assistant_request,owner,raw)
                        continue
                    if not callback and (raw.startswith("/") or raw in LABELS or raw in LIVE_LABELS):
                        picker_sessions.pop(owner,None)
                        live_selection.pop(owner,None)
                    from live_accounts import LiveAccounts
                    dialog_store=LiveAccounts(os.environ["DATABASE_URL"])
                    try: dialog=risk_dialog(dialog_store,owner,raw)
                    except Exception: dialog=("Setup unavailable. Select your strategy again.",LIVE_KEYBOARD)
                    finally: dialog_store.close()
                    if dialog:
                        tg("sendMessage",{"chat_id":owner,"text":dialog[0],"reply_markup":dialog[1]})
                        continue
                    if raw in SECTION_MENUS:
                        reply,keyboard=SECTION_MENUS[raw]
                        tg("sendMessage",{"chat_id":owner,"text":reply,"reply_markup":keyboard})
                        continue
                    raw=LIVE_LABELS.get(raw,raw)
                    if owner!=chat or raw.split(" ",1)[0] in ("/invite","/join","/connect","/mylive","/disconnect","/balance","/testlive","/select","/risk","/mypause","/myresume","/mysettings","/mytrades","/readiness","/activatelive","/exchangestatus","/livefills","/mybindings","/emergencystop") or raw in ("🔴 Live trading","🔗 Connect account","💳 Check balance","🧪 Test live connection","📊 Readiness review","✅ Enable live trading","📈 Exchange status","👻 Shadow signals","🎯 Strategies","🎯 Strategy","🧾 Live fills (exchange)") or raw.startswith("Select live: ") or raw=="✅ Continue to risk settings":
                        from live_accounts import LiveAccounts
                        store=LiveAccounts(os.environ["DATABASE_URL"])
                        keyboard=LIVE_KEYBOARD
                        try:
                            if owner==chat and raw=="/invite":
                                reply="Single-use invitation (10 minutes): /join "+store.issue(owner,"invite",600)
                            elif raw.startswith("/join "):
                                store.enroll(owner,raw.split(" ",1)[1])
                                reply="Enrolled. Use /connect to securely save your exchange credentials."
                            elif raw in ("/connect","🔗 Connect account"):
                                if owner==chat and not store.member(owner):
                                    with store.db: store.db.execute("INSERT INTO live_users VALUES(?,?) ON CONFLICT DO NOTHING",(owner,time.time()))
                                if not store.member(owner): reply="Invitation required."
                                elif not base.startswith("https://"): reply="Secure HTTPS connection unavailable."
                                else: reply="Open this private single-use link within 5 minutes. Never send API credentials in chat. Saving credentials does not enable trading.\n"+base+"/live/connect#"+store.issue(owner,"connect")
                            elif raw=="/disconnect":
                                store.disconnect(owner)
                                reply="Saved credentials removed. Revoke the API key on Bitunix as well."
                            elif raw=="/balance" and store.member(owner):
                                result=store.balance(owner)
                                reply="Bitunix connection verified. Available USDT: "+result["available_usdt"]+"\nOrders disabled."
                            elif raw in ("/testlive","🧪 Test live connection") and store.member(owner):
                                result=store.connection_test(owner)
                                age="not available" if result["snapshot_age_seconds"] is None else f"{result['snapshot_age_seconds']:.1f}s old"
                                reply=("🧪 LIVE CONNECTION TEST\n────────────\n"
                                       "✅ Bitunix authenticated account check passed\n"
                                       f"Available USDT: {result['available_usdt']}\n"
                                       f"Exchange snapshot: {'present' if result['snapshot_present'] else 'missing'} ({age})\n"
                                       f"Position/order reconciliation: {'✅' if result['reconciled'] else '⚠️ pending'}\n"
                                       f"TP/SL protection: {'✅' if result['protection_verified'] else '⚠️ pending'}\n"
                                       f"Live worker route: {'✅ armed' if result['worker_should_execute'] else '⚠️ not armed'}\n"
                                       "Orders submitted: 0\n\nThis test is read-only and does not place a Bitunix trade.")
                            elif raw=="/mybindings" and store.member(owner):
                                try:
                                    response=client.get(base+"/research/leaderboard",headers=auth)
                                    response.raise_for_status()
                                    names={x["id"]:x["name"] for x in response.json()["strategies"]}
                                except Exception:
                                    names={}
                                bindings=store.strategy_preferences(owner)
                                from live_binding_identity import equivalent_groups
                                groups=equivalent_groups(store.db,[b["strategy_id"] for b in bindings])
                                lines=[]
                                edit_buttons=[]
                                for binding in bindings:
                                    sid=binding["strategy_id"]; settings=binding["settings"]
                                    lines.append(f"{names.get(sid,sid[:12])}\n{sid[:12]} · {settings.get('leverage','?')}x · max positions {settings.get('max_positions','?')} · {settings.get('sizing_mode','risk_based')}")
                                    edit_buttons.append([{"text":f"Edit live: {sid[:12]} | {names.get(sid,'Strategy')[:28]}"},{"text":f"/removelive {sid[:12]}"}])
                                reply="📋 MY LIVE STRATEGIES\n\n"+("\n\n".join(lines) or "No assigned strategies.")+"\n\nEach binding is shown once. Paper research remains separate."
                                if groups: reply+="\n\n⚠️ Equivalent existing definitions: "+"; ".join(", ".join(s[:12] for s in group) for group in groups)+". Existing bindings have not been changed."
                                keyboard={"keyboard":edit_buttons+[[{"text":"🗑 Clear live strategies"}]]+[[{"text":"🎯 Strategies"},{"text":"👤 Account status"}],[{"text":"🏠 Main menu"}]],"resize_keyboard":True}
                            elif raw=="/select" and store.member(owner):
                                response=client.get(base+"/research/leaderboard",headers=auth)
                                response.raise_for_status()
                                with store.db:
                                    store.db.execute("CREATE TABLE IF NOT EXISTS live_risk_dialogs(telegram_id TEXT PRIMARY KEY, payload TEXT NOT NULL, expires REAL NOT NULL)")
                                    store.db.execute("DELETE FROM live_risk_dialogs WHERE telegram_id=?",(owner,))
                                assigned={x["strategy_id"] for x in store.strategy_preferences(owner)}
                                from live_binding_identity import identities
                                candidates=response.json()["strategies"]
                                rows=live_picker_rows(candidates,assigned,identities(store.db,assigned|{x["id"] for x in candidates}))
                                # The picker is an execution decision, so mirror the
                                # leaderboard order instead of the database order.
                                # Rank is primary; return and evidence break ties.
                                rows.sort(key=lambda x:(
                                    int(x.get("rank") or 999999),
                                    -(float(x.get("account_return_pct") or 0)),
                                    -(int((x.get("metrics") or {}).get("closed") or 0)),
                                ))
                                live_selection[owner]=set()
                                token=secrets.token_hex(6)
                                picker_sessions[owner]={"token":token,"rows":rows,"page":0,"expires":time.monotonic()+600}
                                reply,keyboard,_=live_picker_view(rows,live_selection[owner],token)
                            elif raw.startswith("Select live: ") and store.member(owner):
                                reply="This selection menu is outdated. Tap 🎯 Strategies to open the new interactive picker."
                                keyboard=LIVE_KEYBOARD
                            elif raw=="✅ Continue to risk settings" and store.member(owner):
                                assigned={x["strategy_id"] for x in store.strategy_preferences(owner)}
                                selected=sorted(set(live_selection.get(owner) or [])-assigned)
                                if not selected:
                                    reply="Select at least one strategy first."; keyboard=LIVE_KEYBOARD
                                else:
                                    # Seed the existing risk wizard with the multi-select set.
                                    import json
                                    with store.db:
                                        store.db.execute("CREATE TABLE IF NOT EXISTS live_risk_dialogs(telegram_id TEXT PRIMARY KEY, payload TEXT NOT NULL, expires REAL NOT NULL)")
                                        store.db.execute("INSERT INTO live_risk_dialogs VALUES(?,?,?) ON CONFLICT(telegram_id) DO UPDATE SET payload=excluded.payload,expires=excluded.expires",(owner,json.dumps({"version":3,"strategies":selected,"step":0,"capital":1000,"risk":5,"loss":5}),time.time()+600))
                                    reply="⚙️ LIVE SETUP\nSelected strategies:\n"+"\n".join(f"{x[:12]}" for x in selected)+"\n\n"+RISK_FIELDS[0][1]
                                    keyboard={"keyboard":[[{"text":x} for x in RISK_FIELDS[0][2]],[{"text":"❌ Cancel setup"}]],"resize_keyboard":True}
                                    live_selection.pop(owner,None)
                            elif raw.startswith("/risk ") and store.member(owner):
                                _,prefix,capital,risk,lev,pos,loss=raw.split()
                                if len(prefix)<12: raise ValueError("Use strategy ID")
                                rows=store.db.execute("SELECT id FROM research_accounts WHERE id LIKE ?",(prefix+"%",)).fetchall()
                                if len(rows)!=1: raise ValueError("Ambiguous strategy")
                                store.configure(owner,rows[0]["id"],float(capital),float(risk),int(lev),int(pos),float(loss))
                                reply="Live strategy settings saved. Shadow runs now; Bitunix orders only after readiness + activation."
                            elif raw=="/emergencystop" and store.member(owner):
                                try:
                                    store.emergency_disarm(owner)
                                    reply="🛑 NEW AUTOMATED ENTRIES DISARMED\nAccount activation OFF; paused. No exchange orders cancelled or positions closed. Check and manage open positions directly on Bitunix. Reactivation requires readiness."
                                except ValueError as exc:
                                    reply="Emergency stop not confirmed: "+str(exc)
                            elif raw in ("/mypause","/myresume") and store.member(owner):
                                store.pause(owner,raw=="/mypause")
                                reply="Shadow tracking "+("paused." if raw=="/mypause" else "resumed.")+" Bitunix live orders remain off until activation + worker."
                            elif raw=="/mytrades" and store.member(owner):
                                import json
                                try:
                                    rows=store.db.execute("SELECT snapshot FROM live_shadow_signals WHERE telegram_id=? ORDER BY observed_ts DESC LIMIT 5",(owner,)).fetchall()
                                except Exception:
                                    rows=[]
                                lines=[]
                                for row in rows:
                                    s=json.loads(row["snapshot"])
                                    p=s.get("preview",{})
                                    lines.append(f"{s['symbol']} | {s['side']} | {s['status']}\nEntry: {s['entry']} | SL: {s['stop']} | TP: {s['target']}\nHypothetical quantity: {p.get('quantity','Unavailable')} | Planned loss: {p.get('estimated_loss','Unavailable')}")
                                reply="👻 SHADOW SIGNALS (hypothetical — not exchange fills)\n\n"+("\n\n".join(lines) or "No recorded signals yet.")+"\n\nFor Bitunix-confirmed state use 📈 Exchange status; live fills need the execution worker."
                            elif raw=="/mysettings" and store.member(owner):
                                p=store.preferences(owner)
                                prof=p.get("execution_profile") or {}
                                modes=prof.get("display_modes") or {}
                                header="⚙️ LIVE STRATEGY & RISK\n────────────\n"
                                if not p.get("strategies"):
                                    reply=header+"No strategy bound yet.\nTap 🎯 Select live strategies to choose one or more for interactive capital/risk setup.\n👻 Shadow runs automatically after you save settings.\n🧾 Live Bitunix orders need readiness + activation + worker."
                                else:
                                    reply=header+store.profile_summary(owner)+"\n\nRisk settings (applies to all selected):\n"+"\n".join(f"{k}: {v}" for k,v in (p["settings"] or {}).items())+"\n\n"+modes.get("shadow","Shadow: hypothetical.")+"\n"+modes.get("live","Live: exchange-confirmed.")+"\n\nChange strategy/risk: 🎯 Select live strategies."
                            elif raw in ("/readiness","📊 Readiness review") and store.member(owner):
                                try: reply=store.readiness_text(owner)
                                except Exception: reply="Readiness unavailable. Ensure credentials are saved and the exchange poller is running."
                            elif raw in ("/exchangestatus","📈 Exchange status") and store.member(owner):
                                try: reply=store.exchange_status_text(owner)
                                except Exception: reply="Exchange status unavailable."
                            elif raw in ("/livefills","🧾 Live fills (exchange)") and store.member(owner):
                                if store.status(owner)["execution_enabled"]:
                                    try: reply=store.live_fills_text(owner)
                                    except Exception: reply="🧾 LIVE FILLS (exchange-confirmed)\nNo exchange-confirmed fills recorded yet."
                                else:
                                    reply="Live fills appear only after readiness, explicit activation, and the execution worker. Shadow signals are under 👻 Shadow signals."
                            elif raw in ("/activatelive","✅ Enable live trading") and store.member(owner):
                                try:
                                    result=store.confirm_activation(owner,button_confirm=True)
                                    prof=store.preferences(owner)["execution_profile"]
                                    reply="✅ Live strategies armed for this account.\nThe worker will evaluate the selected strategies continuously and will only submit when the fresh exchange, journal and TP/SL safety guards pass.\nworker_should_execute: "+str(prof["worker_should_execute"])+"\nTrading enabled flag: "+str(result["execution_enabled"])
                                except ValueError as exc:
                                    reply="Activation blocked: "+str(exc)+"\nRun Readiness review first. Configure does not enable trading."
                            elif raw.startswith("/activatelive ") and store.member(owner):
                                try:
                                    result=store.confirm_activation(owner,phrase=raw.split(" ",1)[1])
                                    reply="Live execution flag set. Enabled: "+str(result["execution_enabled"])
                                except ValueError as exc:
                                    reply="Activation blocked: "+str(exc)
                            elif raw=="/mylive":
                                status=store.status(owner)
                                pref=store.preferences(owner)
                                reply=live_dashboard(status,pref)
                            else: reply="Private account menu: /connect /balance /select /readiness /activatelive /mysettings /mytrades /mypause /myresume /mylive /disconnect" if store.member(owner) else "Invitation required."
                        except Exception as exc:
                            logging.exception("Telegram account request failed | action=%s",raw)
                            reply="Account action failed: "+str(exc)[:220]
                        finally: store.close()
                        tg("sendMessage",{"chat_id":owner,"text":reply[:3900],"link_preview_options":{"is_disabled":True},"reply_markup":keyboard})
                        continue
                    # Owner-only sortable leaderboard menu. Plain commands remain supported.
                    from leaderboard_sort import SORTS,SCOPES,OUTCOMES
                    if raw.startswith("🏆 Sort: ") or raw.startswith("/rank ") or raw.startswith("Rank: "):
                        try:
                            fields=raw.split()[1:] if raw.startswith("/rank ") else raw.split(": ",1)[1].split()
                            scope=fields[0] if fields else "all"
                            sort=fields[1] if len(fields)>1 else "return"
                            order=fields[2] if len(fields)>2 else "desc"
                            minimum=int(fields[3]) if len(fields)>3 else 0
                            page=max(1,int(fields[4])) if len(fields)>4 else 1
                            outcome=fields[5] if len(fields)>5 else "profitable"
                            if scope not in SCOPES or sort not in SORTS or order not in ("asc","desc") or minimum not in (0,10,25,50,100) or outcome not in OUTCOMES:
                                raise ValueError("Invalid ranking selection")
                            response=client.get(base+"/research/leaderboard",headers=auth,params={"sort":sort,"scope":scope,"order":order,"minimum":minimum,"status":"current","outcome":outcome})
                            response.raise_for_status()
                            rows=response.json()["strategies"]
                            pages=max(1,(len(rows)+7)//8); page=min(page,pages)
                            shown=rows[(page-1)*8:page*8]
                            lines=[f"🏆 {scope.upper()} LEADERBOARD",f"{SORTS[sort]} · {'highest' if order=='desc' else 'lowest'} first · {minimum}+ closed",f"Current non-retired paper accounts · {outcome} · before funding",f"Page {page}/{pages} · {len(rows)} strategies",""]
                            for x in shown:
                                a=x.get("account") or {}; m=x["metrics"]
                                lines.extend([f"#{x['display_rank']} | {x['name']}",f"ID {x['id'][:12]} · ${a['balance']:.2f} ({x['account_return_pct']:+.2f}%)",
                                    f"Win: {100*m['win_rate']:.1f}%" if m["win_rate"] is not None else "Win: Pending",
                                    f"Closed {m['closed']} · Open {m['open']} · PF {m['profit_factor']:.2f}" if m["profit_factor"] is not None else f"Closed {m['closed']} · Open {m['open']} · PF unavailable",
                                    f"Net ${m['net_pnl_before_funding']:+.2f} · UTC today ${m['pnl_today']:+.2f}",""])
                            if sort in ("expectancy","drawdown","week","month"):
                                from leaderboard_sort import METRICS
                                for i,x in reversed(list(enumerate(shown))):
                                    v=x["metrics"].get(METRICS[sort]); lines.insert(5+6*i+5,SORTS[sort]+": "+("Unavailable" if v is None else f"${v:+.2f}"))
                            if not shown: lines.append("No strategies match this filter.")
                            def rank_label(s=scope,k=sort,o=order,n=minimum,p=1,f=outcome):
                                return f"Rank: {s} {k} {o} {n} {p} {f}"
                            keys=[[rank_label(k=k) for k in group] for group in (("return","win"),("pnl","pf"),("closed","open"),("balance","expectancy"),("drawdown","today"),("week","month"))]
                            keys += [[rank_label(o="asc" if order=="desc" else "desc"),rank_label(n=50 if minimum==0 else 0)], [rank_label(n=10),rank_label(n=25),rank_label(n=100)],["🏆 Leaderboard filters"]]
                            if pages>1: keys.insert(0,[rank_label(p=max(1,page-1)),rank_label(p=min(pages,page+1))])
                            keys.append([rank_label(f="profitable"),rank_label(f="losing"),rank_label(f="all")])
                            keys.append(["🏠 Main menu"])
                            tg("sendMessage",{"chat_id":owner,"text":"\n".join(lines)[:3900],"reply_markup":menu_keyboard(keys)})
                        except Exception:
                            tg("sendMessage",{"chat_id":owner,"text":"Ranking unavailable. Use /rank all return desc 0 1 or the leaderboard menu."})
                        continue
                    if raw=="🏆 Leaderboard filters" or raw=="/rank":
                        keys=[[f"Rank: {scope} return desc 0 1" for scope in group] for group in (("all","reverse"),("long","short"),("24/7","pump"),("scalp","swing"),("intraday",))]
                        tg("sendMessage",{"chat_id":owner,"text":"🏆 LEADERBOARD FILTERS\nChoose a strategy group. Sort, sample-size and page options appear with the results.","reply_markup":menu_keyboard(keys+[["🏠 Main menu"]])})
                        continue
                    if raw=="/priceaudit" or raw=="🔎 Price audit":
                        try:
                            response=client.get(base+"/research/price-audit",headers=auth)
                            response.raise_for_status(); d=response.json(); counts=d["status_counts"]
                            lines=["🔎 PRICE TRACKING AUDIT",f"Open paper positions: {d['open_positions']}",f"Fresh: {counts['fresh']} · Missing: {counts['missing']} · Stale/invalid: {counts['stale_or_invalid']}","Venue coverage: "+str(d["venues"])]
                            lines.extend(f"{p['symbol']} · {p['strategy_id'][:12]} · {p['mark_status']}" for p in d["problem_positions"][:12])
                            gaps=d.get("recorded_binance_gaps")
                            lines.append("Recorded Binance cursor gaps: "+("Unavailable" if gaps is None else str(len(gaps))))
                            lines.append(d["note"])
                            tg("sendMessage",{"chat_id":owner,"text":"\n".join(lines)[:3900]})
                        except Exception:
                            tg("sendMessage",{"chat_id":owner,"text":"Price audit unavailable; no freshness claim can be made."})
                        continue
                    cmd=command(m.get("text",""))
                    reply=MENU
                    keyboard=KEYBOARD
                    if cmd=="/start": reverse_pending=None
                    if cmd=="/reverse":
                        reverse_pending=None
                        try:
                            raw=m.get("text","").strip()
                            query=["/reverse"] if LABELS.get(raw)=="/reverse" else ["/reverse",raw.split()[2]] if raw.startswith("Reverse ID: ") and len(raw.split())>=3 else raw.split()
                            response=client.get(base+"/research/leaderboard",headers=auth)
                            response.raise_for_status()
                            rows=response.json()["strategies"]
                            if len(query)==1:
                                reversed_ids={x.get("reverse_of") for x in rows if x.get("account")}
                                losers=[x for x in rows if x.get("account") and x["account"]["initial_balance"]==1000 and x["account"]["balance"]<1000 and x["id"] not in reversed_ids]
                                losers.sort(key=lambda x:x["account"]["balance"])
                                losers=losers[:15]
                                reply="🔄 REVERSE STRATEGY\nWorst-performing accounts by balance return. Select an account below.\n\n"+"\n\n".join(f"#{rows.index(x)+1} | {x['name']}\n${x['account']['balance']:.2f} | {(x['account']['balance']/1000-1)*100:+.2f}% | {x['metrics']['closed']} closed\nID: {x['id'][:12]}" for x in losers)
                                if losers:
                                    keyboard={"keyboard":[[{"text":f"Reverse ID: {x['id'][:12]} | {(x['account']['balance']/1000-1)*100:+.2f}%"}] for x in losers]+[[{"text":"🏠 Main menu"}]],"resize_keyboard":True}
                                else: reply="No eligible losing accounts without an existing reversal."
                            else:
                                matches=[x for x in rows if x["id"].startswith(query[1].lower()) and x.get("account") and x["account"]["initial_balance"]==1000]
                                if len(matches)!=1: reply="Use a unique strategy ID from /reverse."
                                else:
                                    x=matches[0]
                                    reverse_pending=(x["id"],time.monotonic()+120)
                                    reply=f"Reverse {x['name']} ({x['id'][:12]})?\nCurrent balance: ${x['account']['balance']:.2f}\nNew account: $1,000. Original entries paused; open trades remain managed.\nConfirm within 2 minutes."
                                    keyboard={"keyboard":[[{"text":"✅ Confirm reversal"},{"text":"🏠 Main menu"}]],"resize_keyboard":True,"one_time_keyboard":True}
                        except Exception: reply="Unable to load strategies."
                    if cmd=="/confirmreverse":
                        pending=reverse_pending
                        reverse_pending=None
                        if not pending or time.monotonic()>pending[1]: reply="Confirmation expired. Use /reverse again."
                        else:
                            try:
                                response=client.post(base+"/research/strategies/"+pending[0]+"/reverse",headers=auth)
                                response.raise_for_status()
                                result=response.json()
                                reply=f"🔄 {'Reverse strategy created' if result['created'] else 'Reverse strategy already exists'}\nID: {result['id'][:12]}\nBalance: ${result['balance']:.2f}"
                            except Exception: reply="Reverse request failed. Check /reverse before retrying."
                    if cmd in ("/confirm","/generate"):
                        from strategy_design import family_menu
                        reply,rows=family_menu()
                        keyboard=menu_keyboard(rows)
                        cmd="/families"
                    if cmd in COMMANDS:
                        try:
                            endpoint=base+COMMANDS[cmd]
                            response=client.request("POST" if cmd in ("/pumpgenerate","/snipergenerate","/resetshorts","/top5live") else "GET", endpoint, headers=auth, json={"count":5 if cmd=="/snipergenerate" else 20} if cmd in ("/pumpgenerate","/snipergenerate") else None)
                            reply=format_result(cmd,response.json()) if response.is_success else f"Research API returned {response.status_code}. Check configuration or generation limits."
                        except Exception as exc:
                            logging.warning("Telegram research request failed | command=%s | type=%s",cmd,type(exc).__name__)
                            reply="Research API unavailable. Check Railway service logs."
                    if cmd in ("/leaderboard","/reverseleaderboard","/shortleaderboard","/shorts","/strategies"):
                        group="reverse" if cmd=="/reverseleaderboard" else "pump" if cmd in ("/shortleaderboard","/shorts") else "all"
                        keyboard=menu_keyboard([[f"Rank: {group} return desc 0 1",f"Rank: {group} win desc 0 1"],["🏆 Leaderboard filters","🔎 Price audit"],[f"Rank: {group} return asc 0 1 losing",f"Rank: {group} return desc 0 1 all"],["🏠 Main menu"]])
                    if cmd in HEADINGS: reply=HEADINGS[cmd]+"\n────────────\n\n"+reply
                    tg("sendMessage",{"chat_id":chat,"text":reply[:3900],"reply_markup":keyboard})
            except Exception:
                logging.warning("Telegram polling failed; retrying")
                time.sleep(5)

if __name__=="__main__":
    from logging_setup import configure
    configure()
    main()
