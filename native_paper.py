"""Bitunix-native paper pilot. No private API, no live order submission."""
import hashlib
import json
import logging
import math
import os
import time
from decimal import Decimal,ROUND_DOWN,ROUND_UP
log=logging.getLogger(__name__)
FEE=.0006
SLIPPAGE=.0005
MAX_SPREAD_BPS=30
PILOT_LIMIT=7

def enabled():
    return os.getenv("BITUNIX_NATIVE_PAPER_ENABLED","true").lower()=="true"

def native_symbol(symbol):
    return "BITUNIX:"+symbol.split(":",1)[-1].replace("_","").upper()

def ensure(db):
    db.execute("""CREATE TABLE IF NOT EXISTS native_paper_accounts(
        id TEXT PRIMARY KEY,parent_id TEXT NOT NULL UNIQUE,created_ts REAL NOT NULL)""")
    db.execute("""CREATE TABLE IF NOT EXISTS native_paper_intents(
        id TEXT PRIMARY KEY,account_id TEXT NOT NULL,signal_symbol TEXT NOT NULL,execution_symbol TEXT NOT NULL,
        signal_ts REAL NOT NULL,created_ts REAL NOT NULL,expires_ts REAL NOT NULL,stop_pct REAL NOT NULL,target_pct REAL NOT NULL,
        definition TEXT NOT NULL,status TEXT NOT NULL)""")
    db.execute("CREATE INDEX IF NOT EXISTS native_paper_pending_idx ON native_paper_intents(status,expires_ts,execution_symbol)")
    db.commit()

def is_native(db,account):
    from assistant_queries import _exists
    return _exists(db,"native_paper_accounts") and db.execute("SELECT 1 FROM native_paper_accounts WHERE id=?",(account,)).fetchone() is not None

def provision(path):
    """Owner-approved bounded initial cohort. Never replenish or reset it automatically."""
    if not enabled():return []
    from dynamic import DynamicWorker
    from cohort_scan import cohort_rows
    from factory import canonical
    w=DynamicWorker(path)
    try:
        db=w.db
        db.execute("CREATE TABLE IF NOT EXISTS native_paper_release(id TEXT PRIMARY KEY,created_ts REAL NOT NULL)")
        db.execute("CREATE TABLE IF NOT EXISTS forward_admissions(id TEXT PRIMARY KEY,admitted_ts REAL NOT NULL)")
        db.commit()
        created=[]
        with db:
            cur=db.execute("INSERT INTO native_paper_release VALUES(?,?) ON CONFLICT DO NOTHING",("pilot-v1",time.time()))
            if not cur.rowcount:return []
            for row in cohort_rows(db):
                if len(created)>=PILOT_LIMIT:break
                if row["paused"] or row["retired"] or not row["registered"]:continue
                parent=row["id"];spec=json.loads(row["definition"]);cfg=spec.setdefault("execution",{})
                if cfg.get("market")=="pump_swings" or cfg.get("pricing")=="bitunix" or spec.get("reverse_of"):continue
                cfg["pricing"]="bitunix";body=canonical(spec);sid=hashlib.sha256(body.encode()).hexdigest()
                # Never repurpose an existing strategy/account, including a live binding.
                if db.execute("SELECT 1 FROM strategy_registry WHERE id=? UNION SELECT 1 FROM research_accounts WHERE id=?",(sid,sid)).fetchone():continue
                now=time.time()
                db.execute("INSERT INTO strategy_registry VALUES(?,?,?,?,?)",(sid,parent,body,"Bitunix native pilot of "+parent[:12],now))
                db.execute("INSERT INTO research_accounts VALUES(?,?,?,?)",(sid,1000,1000,1000))
                db.execute("INSERT INTO native_paper_accounts VALUES(?,?,?)",(sid,parent,now))
                db.execute("INSERT INTO dynamic_active VALUES(?,?)",(sid,body))
                db.execute("INSERT INTO forward_admissions VALUES(?,?)",(sid,now))
                created.append(sid)
            if not created:raise RuntimeError("No eligible native pilot accounts; release not recorded")
        return created
    finally:w.db.close()

def geometry(spec,features,ts):
    stop,target=spec["stop_pct"],spec["target_pct"]
    mgmt=spec.get("management",{})
    if "atr_frame" in mgmt:
        frame=mgmt["atr_frame"];atr=features.get(("atr_pct",frame));end=features.get(("_bar_end",frame),-1)
        if atr is None or not 0<=ts-end<frame:return None
        stop=atr/100*mgmt["atr_stop_multiple"];target=atr/100*mgmt["atr_target_multiple"]
    return (stop,target) if all(math.isfinite(v) and 0<v<1 for v in (stop,target)) else None

def prepare(db,id,account,symbol,side,ts,spec,features,now):
    from factory import canonical
    g=geometry(spec,features,ts)
    if not enabled() or not g or not symbol.startswith(("BINANCE:","MEXC:")) or not 0<=now-ts<=5:return False
    deadline=ts+min(30,max(1,(spec.get("hold_seconds") or 3153600000)*.1))
    if deadline<=now:return False
    native=native_symbol(symbol)
    cur=db.execute("INSERT INTO dynamic_pending VALUES(?,?,?,?,?) ON CONFLICT DO NOTHING",(id,account,native,side,ts))
    if not cur.rowcount:return False
    db.execute("INSERT INTO native_paper_intents VALUES(?,?,?,?,?,?,?,?,?,?,?)",(id,account,symbol,native,ts,now,deadline,*g,canonical(spec),"pending"))
    return True

def finish(db,id,status):
    with db:
        db.execute("UPDATE native_paper_intents SET status=? WHERE id=? AND status='pending'",(status,id))
        db.execute("DELETE FROM dynamic_pending WHERE id=?",(id,))

def expire(db,now):
    with db:
        count=db.execute("UPDATE native_paper_intents SET status='expired_no_native_evidence' WHERE status='pending' AND expires_ts<?",(now,)).rowcount
        db.execute("DELETE FROM dynamic_pending WHERE id IN (SELECT id FROM native_paper_intents WHERE status<>'pending')")
        return count

def positive(x):
    return isinstance(x,(int,float)) and math.isfinite(x) and x>0

def contract_ok(spec,symbol,leverage,now):
    return bool(spec and spec.get("symbol")==symbol and spec.get("open") and spec.get("api_supported") and
                0<=now-spec["ts"]<=600 and spec["min_leverage"]<=leverage<=spec["max_leverage"] and spec.get("tiers"))

def depth_vwap(levels,qty):
    total=0.;remain=qty
    for p,q in levels:
        take=min(q,remain);total+=p*take;remain-=take
        if remain<=qty*1e-12:return total/qty
    return None

def round_qty(qty,precision):
    return float(Decimal(str(qty)).quantize(Decimal(1).scaleb(-precision),rounding=ROUND_DOWN))

def protection_levels(fill,side,stop_pct,target_pct,precision):
    """Quantize trigger prices conservatively to the contract quote precision.
    For longs the stop is nearer and target farther; reverse for shorts.
    A paper market fill can be a fractional average, so do not round the fill.
    """
    if side not in ("long","short") or not isinstance(precision,int) or not 0<=precision<=12:return None
    if not all(positive(x) for x in (fill,stop_pct,target_pct)):return None
    entry=Decimal(str(fill));sign=1 if side=="long" else -1
    rounding=ROUND_UP if sign==1 else ROUND_DOWN
    quantum=Decimal(1).scaleb(-precision)
    stop=(entry*(1-sign*Decimal(str(stop_pct)))).quantize(quantum,rounding=rounding)
    target=(entry*(1+sign*Decimal(str(target_pct)))).quantize(quantum,rounding=rounding)
    stop,target=float(stop),float(target)
    if not (0<stop<fill<target if sign==1 else 0<target<fill<stop):return None
    return stop,target

def quote(book,symbol,ts,side,price):
    from research_liquidity import normalise
    if not book or book.get("symbol")!=symbol or book.get("source")!="BITUNIX_WS_BOOK15":return None
    received=book.get("received_ts");ex=book.get("exchange_ts")
    if not positive(received) or not positive(ex) or not 0<=ts-received<=3 or not 0<=ts-ex<=3:return None
    try:b=normalise(symbol,book["bids"],book["asks"],received,ex,"provisional_base_amount")
    except (ValueError,TypeError,KeyError,IndexError):return None
    bid,ask=b["bids"][0][0],b["asks"][0][0]
    if 10000*(ask-bid)/((bid+ask)/2)>MAX_SPREAD_BPS:return None
    sign=1 if side=="long" else -1
    # Snapshot and tick must be reasonably consistent. No stale best quote.
    if abs(price-(bid+ask)/2)/price>.005:return None
    levels=b["asks"] if sign==1 else b["bids"]
    base=max(price,ask) if sign==1 else min(price,bid)
    return base*(1+sign*SLIPPAGE),levels

def size_guard(contract,book,side,qty,fill,stop,leverage,symbol,ts,observed,on_reject=None):
    """Called inside account lock with actual ledger-calculated quantity.
    Report the failing guard, without changing the acceptance policy.
    """
    def reject(reason):
        if on_reject is not None:on_reject(reason)
        return None
    if not contract_ok(contract,symbol,leverage,ts):return reject("contract_unavailable_or_leverage")
    q=quote(book,symbol,ts,side,observed)
    if q is None:return reject("book_not_qualified")
    qty=round_qty(qty,contract["precision"])
    if qty<contract["min_qty"]:return reject("quantity_below_minimum")
    if qty>contract["max_qty"]:return reject("quantity_above_maximum")
    notional=qty*fill
    tier=next((t for t in contract["tiers"] if t["lo"]<=notional<t["hi"]),None)
    if not tier:return reject("position_tier_unavailable")
    if leverage>tier["leverage"]:return reject("position_tier_leverage")
    # Conservative maintenance margin buffer, not exact mark-price liquidation.
    if abs(fill-stop*(1-SLIPPAGE if side=="long" else 1+SLIPPAGE))/fill+2*FEE+.001>=1/leverage-tier["maintenance"]:return reject("maintenance_margin_buffer")
    v=depth_vwap(q[1],qty)
    if v is None:return reject("insufficient_displayed_depth")
    sign=1 if side=="long" else -1
    if sign*(v*(1+sign*SLIPPAGE)-fill)>fill*1e-10:return reject("depth_vwap_exceeds_fill")
    return qty

def fill(worker,p,meta,spec,symbol,ts,price,fresh,trade_id):
    from factory import canonical
    if meta["status"]!="pending":return "already_resolved"
    if worker.db.execute("SELECT 1 FROM research_positions WHERE id=?",(p["id"],)).fetchone():return "filled"
    if not enabled():return "policy_disabled"
    if symbol!=meta["execution_symbol"] or not symbol.startswith("BITUNIX:"):return "wrong_venue"
    now=time.time()
    if ts>meta["expires_ts"] or now>meta["expires_ts"]:return "expired_no_native_evidence"
    # The consumer sees only committed intent rows. Its first observation is
    # a stricter barrier than the pre-commit creation time (also after restart).
    barrier=worker.native_seen.setdefault(p["id"],now)
    if ts<=max(meta["created_ts"],meta["signal_ts"],barrier) or not fresh or not 0<=now-ts<=5:return "awaiting_native_tick"
    if not spec or canonical(spec)!=meta["definition"]:return "definition_changed"
    book=worker.native_book_lookup(symbol,ts);contract=worker.native_contract_lookup(symbol)
    lev=spec.get("execution",{}).get("leverage",10)
    if not contract_ok(contract,symbol,lev,ts):return "awaiting_native_contract"
    q=quote(book,symbol,ts,p["side"],price)
    if q is None:return "awaiting_native_book"
    fill_price=q[0]
    if not isinstance(contract.get("quote_precision"),int):return "awaiting_native_contract"
    levels=protection_levels(fill_price,p["side"],meta["stop_pct"],meta["target_pct"],contract["quote_precision"])
    if levels is None:return "invalid_native_protection_geometry"
    stop,target=levels
    from research_leases import open_claim_key,try_claim
    if worker.lease_holder and not try_claim(worker.db,open_claim_key(p["id"]),worker.lease_holder,worker.fence_token):return "claim_unavailable"
    opened=worker.ledger.open(p["id"],p["account_id"],symbol,p["side"],ts,fill_price,worker.notional/fill_price,
        worker.notional*FEE,stop,target,
        ts+(spec.get("hold_seconds") or 3153600000),execution=spec.get("execution"),
        price_evidence={"symbol":symbol,"ts":ts,"price":price,"book":book,"native_contract":contract,"native_policy":True,
                        "local_event_id":trade_id,"signal_symbol":meta["signal_symbol"]})
    if not opened:
        log.info("NATIVE PAPER LEDGER REJECT | id=%s strategy=%s symbol=%s reason=%s",p["id"][:12],p["account_id"][:12],symbol,getattr(worker.ledger,"last_entry_rejection",None) or "unspecified")
    return "filled" if opened else "ledger_rejected"

def summary(db):
    rows=[dict(r) for r in db.execute("""SELECT n.id,n.parent_id,a.balance,a.initial_balance,
        (SELECT count(*) FROM research_positions p WHERE p.account_id=n.id AND p.exit_ts IS NULL) AS open,
        (SELECT count(*) FROM research_positions p WHERE p.account_id=n.id AND p.exit_ts IS NOT NULL) AS closed
        FROM native_paper_accounts n JOIN research_accounts a ON a.id=n.id ORDER BY a.balance DESC,n.id""")]
    counts={r[0]:r[1] for r in db.execute("SELECT status,count(*) FROM native_paper_intents GROUP BY status")}
    return {"accounts":rows,"intents":counts,"note":"Native public tick + sampled depth paper model. Depth units provisional; no guaranteed fill, complete tick coverage, funding or exact mark liquidation. No live activation."}


def parse_contract(row,tiers,now):
    symbol="BITUNIX:"+row["symbol"]
    p=int(row["basePrecision"]);qp=int(row["quotePrecision"]);minq=float(row["minTradeVolume"]);maxq=float(row["maxMarketOrderVolume"])
    if row["quote"]!="USDT" or not 0<=p<=12 or not 0<=qp<=12 or not positive(minq) or not positive(maxq) or minq>maxq:raise ValueError("Invalid contract")
    parsed=[]
    for t in tiers:
        if t["symbol"]!=row["symbol"]:raise ValueError("Wrong tier")
        lo,hi,mm=float(t["startValue"]),float(t["endValue"]),float(t["maintenanceMarginRate"])
        if not math.isfinite(lo) or not positive(hi) or not 0<=lo<hi or not 0<mm<1:raise ValueError("Invalid tier")
        parsed.append({"lo":lo,"hi":hi,"maintenance":mm,"leverage":int(t["leverage"])})
    parsed.sort(key=lambda t:t["lo"])
    if not parsed or parsed[0]["lo"]!=0 or any(a["hi"]!=b["lo"] for a,b in zip(parsed,parsed[1:])):raise ValueError("Missing tiers")
    return {"symbol":symbol,"ts":now,"precision":p,"quote_precision":qp,"min_qty":minq,"max_qty":maxq,"open":row["symbolStatus"]=="OPEN",
            "api_supported":row["isApiSupported"] is True,"min_leverage":int(row["minLeverage"]),"max_leverage":int(row["maxLeverage"]),"tiers":parsed}

async def contract_loop(bus,path):
    import asyncio
    import httpx
    from market_feed import exposed_symbols
    base="https://fapi.bitunix.com/api/v1/futures/"
    cache={};last_pairs=0;rows={};last_report=0
    async with httpx.AsyncClient(timeout=4) as client:
        while True:
            try:
                now=time.time()
                if now-last_pairs>=120:
                    r=await client.get(base+"market/trading_pairs");r.raise_for_status();p=r.json()
                    if str(p["code"])!="0":raise ValueError("Trading pairs unavailable")
                    rows={x["symbol"]:x for x in p["data"] if x.get("quote")=="USDT"};last_pairs=now
                raw=await bus.get("shortedge:eligible_symbols");active=set(json.loads(raw)) if raw else set()
                exposed=await asyncio.to_thread(exposed_symbols,path)
                symbols={native_symbol(s).split(":")[1] for s in active|exposed}
                needed=sorted((s for s in symbols if s in rows and now-cache.get(s,0)>300),key=lambda s:(cache.get(s,0),s))[:3]
                for s in needed:
                    try:
                        r=await client.get(base+"position/get_position_tiers",params={"symbol":s});r.raise_for_status();p=r.json()
                        if str(p["code"])!="0":raise ValueError("Position tiers unavailable")
                        contract=parse_contract(rows[s],p["data"],time.time())
                        await bus.set("shortedge:native_contract:"+contract["symbol"],json.dumps(contract),ex=600)
                        cache[s]=time.time()
                    except (httpx.HTTPError,ValueError,KeyError,TypeError) as exc:log.warning("NATIVE CONTRACT UNAVAILABLE | symbol=%s type=%s",s,type(exc).__name__)
                    await asyncio.sleep(.3)
                if now-last_report>=60:
                    log.info("NATIVE CONTRACTS | wanted=%d fresh=%d",len(symbols),sum(now-cache.get(s,0)<600 for s in symbols));last_report=now
            except asyncio.CancelledError:raise
            except Exception:log.warning("NATIVE CONTRACT REFRESH unavailable",exc_info=True)
            await asyncio.sleep(2)


def book_at(books,ts):
    if not isinstance(books,list):return None
    qualified=[b for b in books if isinstance(b,dict) and positive(b.get("received_ts")) and positive(b.get("exchange_ts")) and 0<=ts-b["received_ts"]<=3 and 0<=ts-b["exchange_ts"]<=3]
    return max(qualified,key=lambda b:b["received_ts"],default=None)


def chart_symbols(path,now):
    from storage import connect
    from assistant_queries import _exists
    db=connect(path)
    try:
        if not _exists(db,"native_paper_accounts"):return []
        return [r[0] for r in db.execute("""SELECT p.symbol FROM research_positions p JOIN native_paper_accounts n ON n.id=p.account_id
            WHERE p.symbol LIKE ? AND (p.exit_ts IS NULL OR p.exit_ts>=?) GROUP BY p.symbol
            ORDER BY MAX(CASE WHEN p.exit_ts IS NULL THEN 1 ELSE 0 END) DESC,MAX(p.entry_ts) DESC LIMIT 80""",("BITUNIX:%",now-7200))]
    finally:db.close()

def parse_chart_candles(payload,frame,end,quality_counts=None):
    """Validate exchange LAST_PRICE candles individually, without inventing bars."""
    from collections import Counter
    if not isinstance(payload,dict) or str(payload.get("code"))!="0":
        raise ValueError("Bitunix candle API code="+str(payload.get("code") if isinstance(payload,dict) else "invalid_payload")[:40])
    data=payload.get("data")
    if not isinstance(data,list):raise ValueError("Bitunix candle data is not a list")
    rows={};rejected=Counter();conflicted=set()
    for raw in data:
        try:
            if not isinstance(raw,dict):raise TypeError("row")
            if raw.get("type","LAST_PRICE")!="LAST_PRICE":
                rejected["wrong_price_type"]+=1;continue
            t=float(raw["time"])/1000
            o,h,l,c,v=(float(raw[k]) for k in ("open","high","low","close","baseVol"))
            if not all(math.isfinite(x) for x in (t,o,h,l,c,v)) or t<0 or t%frame:
                rejected["invalid_timestamp_or_number"]+=1;continue
            if t+frame>end:
                rejected["incomplete_or_future"]+=1;continue
            if min(o,h,l,c)<=0 or l>min(o,c) or h<max(o,c) or v<0:
                # Preserve strict acceptance and the public rejection counters.
                # One exclusive reason per invalid row makes aggregate diagnostics
                # comparable, even when a row violates multiple invariants.
                reason=("zero_price" if min(o,h,l,c)==0 else
                        "negative_price" if min(o,h,l,c)<0 else
                        "inverted_range" if h<l else
                        "low_above_body" if l>min(o,c) else
                        "high_below_body" if h<max(o,c) else
                        "negative_volume")
                if quality_counts is not None:
                    quality_counts[reason]=quality_counts.get(reason,0)+1
                rejected["invalid_ohlcv"]+=1;continue
            row=(t,o,h,l,c,v)
            if t in conflicted:continue
            if t in rows and rows[t]!=row:
                conflicted.add(t);rows.pop(t);rejected["conflicting_duplicate"]+=1;continue
            rows[t]=row
        except (KeyError,TypeError,ValueError,OverflowError):
            rejected["malformed_row"]+=1
    return [rows[t] for t in sorted(rows)],dict(rejected),len(data)

async def candle_loop(path):
    """Dedicated qualified LAST_PRICE history for native trade charts only."""
    import asyncio
    import httpx
    from candles import Candles
    last={};attempted={};last_report=0;inserted=0
    def ingest(symbol,frame,rows,end):
        store=Candles(path,initialize=False)
        try:return store.ingest(symbol,frame,rows,end)
        finally:store.close()
    async with httpx.AsyncClient(timeout=5) as client:
        while True:
            try:
                now=time.time();symbols=await asyncio.to_thread(chart_symbols,path,now)
                last={k:v for k,v in last.items() if k[0] in symbols}
                attempted={k:v for k,v in attempted.items() if k[0] in symbols}
                candidates=[(s,f) for s in symbols for f in (60,300,900)
                    if now-last.get((s,f),0)>=min(f,120) and now-attempted.get((s,f),0)>=15]
                # Prefer missing one-minute chart coverage, then oldest attempts.
                candidates.sort(key=lambda k:(last.get(k,0)>0,attempted.get(k,0),k[1],k[0]))
                for symbol,frame in candidates[:2]:
                    attempted[symbol,frame]=time.time()
                    end=int(time.time()//frame)*frame
                    try:
                        r=await client.get("https://fapi.bitunix.com/api/v1/futures/market/kline",params={
                            "symbol":symbol.split(":")[1],"interval":{60:"1m",300:"5m",900:"15m"}[frame],
                            "endTime":int(end*1000),"limit":100,"type":"LAST_PRICE"})
                        r.raise_for_status();p=r.json()
                        rows,rejected,received=parse_chart_candles(p,frame,end)
                        if not rows:
                            log.warning("NATIVE CANDLE EMPTY | symbol=%s frame=%d received=%d rejected=%s",symbol,frame,received,rejected)
                        else:
                            added=await asyncio.to_thread(ingest,symbol,frame,rows,end)
                            inserted+=added
                            last[symbol,frame]=time.time()
                            log.info("NATIVE CANDLE INGEST | symbol=%s frame=%d received=%d valid=%d inserted=%d newest=%.0f rejected=%s",symbol,frame,received,len(rows),added,rows[-1][0],rejected)
                    except asyncio.CancelledError:raise
                    except Exception as exc:
                        log.warning("NATIVE CANDLE UNAVAILABLE | symbol=%s frame=%d error=%s detail=%s",symbol,frame,type(exc).__name__,str(exc)[:240])
                    await asyncio.sleep(.4)
                if now-last_report>=60:
                    log.info("NATIVE CHART CANDLES | markets=%d inserted=%d",len(symbols),inserted);last_report=now;inserted=0
            except asyncio.CancelledError:raise
            except Exception:log.warning("NATIVE CHART CANDLES unavailable",exc_info=True)
            await asyncio.sleep(3)
