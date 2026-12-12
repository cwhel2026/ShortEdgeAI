"""Observe paper signals for opted-in accounts. Public market data only; never submits orders."""
import os,time,logging,json,threading,asyncio
from collections import deque
from live_accounts import LiveAccounts

# The scanner runs every few seconds, but deploys, API latency and database
# locks can still make a 60-second window miss a newly-created research entry.
# Shadow rows are idempotent, so a wider window cannot duplicate them.
SHADOW_ENTRY_LOOKBACK = 900.0

def scan(store,now=None,contracts=None,quote_provider=None,evidence=None):
    now=time.time() if now is None else now
    db=store.db
    db.execute("""CREATE TABLE IF NOT EXISTS live_shadow_signals(
        telegram_id TEXT NOT NULL, position_id TEXT NOT NULL, observed_ts REAL NOT NULL,
        snapshot TEXT NOT NULL, PRIMARY KEY(telegram_id,position_id))""")
    db.commit()
    with db:
        # Serialise overlapping deployment replicas; no duplicate sizing decisions.
        if hasattr(db,"conn"):
            if not db.execute("SELECT pg_try_advisory_xact_lock(824612062) AS acquired").fetchone()["acquired"]: return 0
        rows=db.execute("""WITH selected AS (
              SELECT telegram_id,strategy_id,settings FROM live_strategy_preferences
              UNION ALL
              SELECT lp.telegram_id,lp.strategy_id,lp.settings FROM live_preferences lp
              WHERE NOT EXISTS (SELECT 1 FROM live_strategy_preferences sp
                                WHERE sp.telegram_id=lp.telegram_id AND sp.strategy_id=lp.strategy_id)
            )
            SELECT p.telegram_id,p.settings,r.id,r.symbol,r.side,r.entry,r.stop,r.target,r.entry_ts
            FROM selected p JOIN research_positions r ON r.account_id=p.strategy_id
            JOIN live_users u ON u.telegram_id=p.telegram_id
            WHERE NOT EXISTS(SELECT 1 FROM research_retired retired WHERE retired.id=r.account_id AND retired.reason='superseded_exact_inverse_v1')
            AND r.exit_ts IS NULL AND r.entry_ts>=? AND r.entry_ts<=?
            AND NOT EXISTS(SELECT 1 FROM live_paused s WHERE s.telegram_id=p.telegram_id)
            AND NOT EXISTS(SELECT 1 FROM live_shadow_signals s WHERE s.telegram_id=p.telegram_id AND s.position_id=r.id)
            ORDER BY r.entry_ts,r.id LIMIT 500""",(now-SHADOW_ENTRY_LOOKBACK,now)).fetchall()
        if evidence is not None:
            active=[json.loads(r['snapshot']) for r in db.execute('SELECT snapshot FROM live_shadow_signals').fetchall()]
            evidence.watch([s['symbol'].split(':')[-1] for s in active if s.get('independent_exit') and s.get('shadow_exit_ts') is None]+[r['symbol'].split(':')[-1] for r in rows])
        refresh_exits(db,quote_provider,now,evidence)
        count=0
        for row in rows:
            snapshot={k:row[k] for k in ("symbol","side","entry","stop","target","entry_ts")}
            snapshot["settings"]=json.loads(row["settings"])
            snapshot["execution_enabled"]=False
            snapshot["balance_basis"]="configured_hypothetical_capital"
            snapshot["funding_modelled"]=False
            snapshot["status"]="observed_only"
            if contracts:
                from dry_run import execution_preview
                symbol=row["symbol"].split(":")[-1]
                contract=contracts.get(symbol)
                if contract:
                    try:
                        settings=snapshot["settings"]
                        used=risk_usage(db,row["telegram_id"],now)
                        available=max(0,float(settings["capital"])-used["margin"]-used["daily_loss"])
                        snapshot["status"]="quote_unavailable"
                        quote=quote_provider(symbol) if quote_provider else None
                        if quote is None:
                            count+=db.execute("INSERT INTO live_shadow_signals VALUES(?,?,?,?) ON CONFLICT DO NOTHING",(row["telegram_id"],row["id"],now,json.dumps(snapshot))).rowcount
                            continue
                        checked=time.time() if quote_provider is fetch_quote else now
                        sized=execution_preview(settings,contract,row["entry"],row["stop"],row["target"],row["side"],available,quote,checked)
                        snapshot["signal_latency_seconds"]=checked-row["entry_ts"]
                        snapshot["execution_venue"]="BITUNIX"
                        if used["positions"]>=settings["max_positions"]:
                            snapshot["status"]="position_limit"
                        elif used["daily_loss"]+used["reserved_loss"]+float(sized["estimated_loss"])>float(settings["capital"])*float(settings["daily_loss_pct"])/100:
                            snapshot["status"]="daily_loss_limit"
                        else:
                            snapshot["preview"]=sized
                            snapshot["status"]="hypothetical_sized"
                            snapshot["independent_exit"]=True
                    except (ValueError,ArithmeticError,KeyError,TypeError):
                        if snapshot["status"]!="quote_unavailable" or quote_provider is not None:
                            snapshot["status"]="sizing_rejected"
            count+=db.execute("INSERT INTO live_shadow_signals VALUES(?,?,?,?) ON CONFLICT DO NOTHING",(row["telegram_id"],row["id"],now,json.dumps(snapshot))).rowcount
        return count

def risk_usage(db,owner,now):
    """Conservative daily realised losses plus stop-risk reservations for open shadows."""
    rows=db.execute("SELECT s.snapshot,r.exit_ts,r.exit_price FROM live_shadow_signals s JOIN research_positions r ON r.id=s.position_id WHERE s.telegram_id=?",(owner,)).fetchall()
    used={"positions":0,"margin":0.,"reserved_loss":0.,"daily_loss":0.}
    for row in rows:
        s=json.loads(row["snapshot"])
        if s.get("status")!="hypothetical_sized": continue
        p=s["preview"]
        exit_ts=s.get("shadow_exit_ts") if s.get("independent_exit") else row["exit_ts"]
        if exit_ts is None:
            used["positions"]+=1
            used["margin"]+=float(p["margin"])+float(p["quantity"])*float(p.get("simulated_entry",s["entry"]))* .0016
            used["reserved_loss"]+=float(p["estimated_loss"])
        elif exit_ts>=int(now//86400)*86400:
            entry,exit,qty=float(p.get("simulated_entry",s["entry"])),float(s["shadow_exit_price"] if s.get("independent_exit") else row["exit_price"]),float(p["quantity"])
            pnl=qty*((exit-entry)*(1 if s["side"]=="long" else -1)-(entry+exit)*.0016)
            used["daily_loss"]+=max(0,-pnl)
    return used

def refresh_exits(db,quote_provider,now,evidence=None):
    if quote_provider is None: return
    from dry_run import exit_preview,trigger_evidence
    rows=db.execute("SELECT telegram_id,position_id,snapshot FROM live_shadow_signals").fetchall()
    quotes={}
    for row in rows:
        s=json.loads(row["snapshot"])
        if not s.get("independent_exit") or s.get("shadow_exit_ts") is not None: continue
        symbol=s["symbol"].split(":")[-1]
        if symbol not in quotes: quotes[symbol]=quote_provider(symbol)
        quote=quotes[symbol]
        if quote is None: continue
        checked=time.time() if quote_provider is fetch_quote else now
        try: result=exit_preview(s,quote,checked)
        except (ValueError,ArithmeticError,KeyError,TypeError): continue
        if result:
            s.update(result)
            s['trigger_evidence']=trigger_evidence(s,quote,checked)
            if evidence is not None: s['observed_trade_wicks']=evidence.evidence(symbol,s,checked)
            db.execute("UPDATE live_shadow_signals SET snapshot=? WHERE telegram_id=? AND position_id=?",(json.dumps(s),row["telegram_id"],row["position_id"]))

def diagnostics(store,now=None):
    now=time.time() if now is None else now
    db=store.db
    users=db.execute("SELECT count(*) AS n FROM live_users").fetchone()["n"]
    configured=db.execute("SELECT count(*) AS n FROM live_preferences").fetchone()["n"]
    credentials=db.execute("SELECT count(*) AS n FROM live_credentials").fetchone()["n"]
    verified=db.execute("SELECT count(*) AS n FROM live_verifications v JOIN live_credentials c ON c.telegram_id=v.telegram_id AND c.updated_ts=v.credential_ts WHERE v.outcome='verified' AND v.checked_ts>=?",(now-900,)).fetchone()["n"]
    signals=db.execute("SELECT count(*) AS n,max(observed_ts) AS latest FROM live_shadow_signals").fetchone()
    return {"users":users,"configured":configured,"credentials_saved":credentials,"recently_verified":verified,"signals":signals["n"],"last_signal_age":None if signals["latest"] is None else round(now-signals["latest"],1),"execution_enabled":False}

def fetch_quote(symbol):
    """Public depth snapshot; receipt time is not exchange event time."""
    import httpx
    started=time.time()
    try:
        with httpx.Client(timeout=2,follow_redirects=False) as client:
            response=client.get("https://fapi.bitunix.com/api/v1/futures/market/depth",params={"symbol":symbol,"limit":"5"})
            response.raise_for_status()
            payload=response.json()
        if str(payload.get("code"))!="0": return None
        data=payload["data"]
        if time.time()-started>2: return None
        quote={"bid":data["bids"][0][0],"ask":data["asks"][0][0],"ts":started,"bids":data["bids"],"asks":data["asks"]}
        # Ticker is a separate sample; its receipt time is not exchange event time.
        try:
            with httpx.Client(timeout=1,follow_redirects=False) as client:
                ticker_started=time.time()
                response=client.get("https://fapi.bitunix.com/api/v1/futures/market/tickers",params={"symbols":symbol})
                response.raise_for_status()
                payload=response.json()
            if str(payload.get("code"))=="0":
                row=next((r for r in payload["data"] if r.get("symbol")==symbol),{})
                for field,key in (("lastPrice","last"),("markPrice","mark")):
                    if field in row:
                        quote[key]=row[field]
                        quote[key+"_ts"]=ticker_started
        except (httpx.HTTPError,ValueError,KeyError,TypeError): pass
        return quote
    except (httpx.HTTPError,ValueError,KeyError,IndexError,TypeError):
        return None

def fetch_contracts():
    import httpx
    with httpx.Client(timeout=10,follow_redirects=False) as client:
        response=client.get("https://fapi.bitunix.com/api/v1/futures/market/trading_pairs")
        response.raise_for_status()
        payload=response.json()
    if str(payload.get("code"))!="0" or not isinstance(payload.get("data"),list):
        raise ValueError("Invalid contract response")
    contracts={x["symbol"]:x for x in payload["data"] if isinstance(x,dict) and x.get("symbol","").endswith("USDT") and x.get("symbolStatus")=="OPEN"}
    if not contracts: raise ValueError("No open contracts")
    return contracts

class TradeEvidence:
    """Bounded public trade observations, never a substitute for executable quotes."""
    def __init__(self):
        self.lock=threading.Lock()
        self.symbols=set()
        self.events={}
    def watch(self,symbols):
        with self.lock:
            self.symbols=set(symbols)
            self.events={k:v for k,v in self.events.items() if k in self.symbols}
    def record(self,symbol,trade):
        with self.lock:
            if symbol in self.symbols:
                self.events.setdefault(symbol,deque(maxlen=20000)).append((trade.ts,trade.price))
    def evidence(self,symbol,snapshot,now):
        with self.lock:
            events=list(self.events.get(symbol,()))
        start=max(snapshot["entry_ts"],float(snapshot["preview"]["quote_ts"]))
        prices=[p for ts,p in events if start<=ts<=now]
        if not prices: return None
        low,high=min(prices),max(prices)
        return {"low":low,"high":high,"samples":len(prices),"coverage":"bounded_observed_trades_only",
                "stop_seen":low<=snapshot["stop"] if snapshot["side"]=="long" else high>=snapshot["stop"],
                "target_seen":high>=snapshot["target"] if snapshot["side"]=="long" else low<=snapshot["target"]}
    async def run(self):
        from stream import URL,parse_trades
        from websockets.asyncio.client import connect
        while True:
            with self.lock: symbols=sorted(self.symbols)
            if not symbols:
                await asyncio.sleep(1); continue
            try:
                async with connect(URL,ping_interval=20,max_queue=128) as ws:
                    for i in range(0,len(symbols),50):
                        await ws.send(json.dumps({"op":"subscribe","args":[{"symbol":s,"ch":"trade"} for s in symbols[i:i+50]]}))
                    ping=time.monotonic()
                    while True:
                        with self.lock: changed=set(symbols)!=self.symbols
                        if changed: break
                        if time.monotonic()-ping>=20:
                            await ws.send(json.dumps({"op":"ping","ping":int(time.time())}))
                            ping=time.monotonic()
                        try: raw=await asyncio.wait_for(ws.recv(),timeout=1)
                        except TimeoutError: continue
                        for symbol,trade in parse_trades(json.loads(raw)):
                            self.record(symbol,trade)
            except Exception:
                logging.warning("Shadow trade evidence disconnected; coverage incomplete")
                await asyncio.sleep(2)

def main():
    logging.basicConfig(level=logging.INFO)
    evidence=TradeEvidence()
    threading.Thread(target=lambda: asyncio.run(evidence.run()),daemon=True).start()
    contracts={}
    refresh_at=0
    report_at=0
    while True:
        if time.monotonic()>=refresh_at:
            try:
                contracts=fetch_contracts()
                refresh_at=time.monotonic()+60
            except Exception:
                contracts={}
                refresh_at=time.monotonic()+15
                logging.warning("Contract metadata unavailable; observation only")
        store=None
        try:
            store=LiveAccounts(os.environ["DATABASE_URL"])
            count=scan(store,contracts=contracts,quote_provider=fetch_quote,evidence=evidence)
            if count: logging.info("Shadow signals recorded: %d",count)
            if time.monotonic()>=report_at:
                logging.info("SHADOW HEALTH | %s",json.dumps(diagnostics(store),sort_keys=True))
                report_at=time.monotonic()+60
        except Exception:
            logging.error("Shadow scan unavailable")
        finally:
            if store: store.close()
        time.sleep(5)

if __name__=="__main__":
    from logging_setup import configure
    configure()
    main()
