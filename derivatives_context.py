"""Public forward-only derivatives observations. Never modifies paper/live ledgers."""
import asyncio
import json
import logging
import math
import re
import time
from collections import Counter
import httpx
from storage import connect
from market_context import qualified_symbol

log=logging.getLogger(__name__)
MARKETS=("BTCUSDT","ETHUSDT","SOLUSDT","XRPUSDT")
CADENCE=300
MAX_AGE=420
RETENTION=48*3600
MAX_FUNDING_ROWS=2000
OI_URL="https://fapi.binance.com/fapi/v1/openInterest"
NOTE=("Indicative Bitunix funding and mark/index basis; Binance open interest is venue-specific, not Bitunix OI. "
      "Forward-observed public samples only, no synthetic values, no historical backfill, no settled funding or balance changes. "
      "Not an executable strategy rule or evidence of future profitability.")

def number(value):
    if isinstance(value,bool):raise ValueError("Invalid numeric field")
    result=float(value)
    if not math.isfinite(result):raise ValueError("Nonfinite field")
    return result

def parse_funding(rows,received):
    if not isinstance(rows,list) or len(rows)>MAX_FUNDING_ROWS:raise ValueError("Unexpected funding batch size")
    counts=Counter(r.get("symbol") for r in rows if isinstance(r,dict) and isinstance(r.get("symbol"),str))
    result={}
    for row in rows:
        try:
            symbol=row["symbol"]
            if not isinstance(symbol,str) or counts[symbol]!=1 or not re.fullmatch(r"[A-Z0-9]{2,25}USDT",symbol):continue
            rate=number(row["fundingRate"]);mark=number(row["markPrice"]);index=number(row["indexPrice"])
            interval=number(row["fundingInterval"]);next_ts=number(row["nextFundingTime"])/1000
            if not 0<mark or not 0<index or abs(rate)>1 or interval!=int(interval) or not 1<=interval<=24:continue
            if not 0<=next_ts-received<=interval*3600+60:continue
            result[symbol]={"rate_fraction":rate,"rate_pct":rate*100,"interval_hours":int(interval),
                            "mark":mark,"index":index,"basis_bps":(mark/index-1)*10000,
                            "next_funding_ts":next_ts,"received_ts":received}
        except (KeyError,TypeError,ValueError,OverflowError):continue
    return result

def parse_oi(row,symbol,received):
    try:
        if not isinstance(row,dict) or row.get("symbol")!=symbol or symbol not in MARKETS:return None
        amount=number(row["openInterest"]);ts=number(row["time"])/1000
        if amount<=0 or not 0<=received-ts<=60:return None
        return {"amount":amount,"exchange_ts":ts,"received_ts":received}
    except (KeyError,ValueError,TypeError,OverflowError):return None

def ensure_schema(db):
    db.execute("""CREATE TABLE IF NOT EXISTS research_derivatives_latest(
        venue TEXT NOT NULL,symbol TEXT NOT NULL,kind TEXT NOT NULL,
        received_ts REAL NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(venue,symbol,kind))""")
    db.execute("""CREATE TABLE IF NOT EXISTS research_oi_observations(
        symbol TEXT NOT NULL,exchange_ts REAL NOT NULL,received_ts REAL NOT NULL,
        amount DOUBLE PRECISION NOT NULL,PRIMARY KEY(symbol,exchange_ts))""")
    db.commit()

def persist(db,funding,oi,now):
    """One bounded transaction per observation cycle."""
    rows=[]
    for s,p in funding.items():rows.append(("BITUNIX",s,"funding",p["received_ts"],json.dumps(p,allow_nan=False)))
    for s,p in oi.items():rows.append(("BINANCE",s,"oi",p["received_ts"],json.dumps(p,allow_nan=False)))
    with db:
        for start in range(0,len(rows),100):
            chunk=rows[start:start+100]
            db.execute("INSERT INTO research_derivatives_latest VALUES "+",".join(["(?,?,?,?,?)"]*len(chunk))+
                " ON CONFLICT(venue,symbol,kind) DO UPDATE SET received_ts=excluded.received_ts,payload=excluded.payload"
                " WHERE excluded.received_ts>research_derivatives_latest.received_ts",tuple(v for row in chunk for v in row))
        for symbol,p in oi.items():
            db.execute("INSERT INTO research_oi_observations VALUES(?,?,?,?) ON CONFLICT DO NOTHING",
                       (symbol,p["exchange_ts"],p["received_ts"],p["amount"]))
        db.execute("DELETE FROM research_oi_observations WHERE exchange_ts<?",(now-RETENTION,))
        db.execute("DELETE FROM research_derivatives_latest WHERE received_ts<?",(now-RETENTION,))

def store_cycle(path,funding,oi,now):
    db=connect(path)
    try:
        ensure_schema(db)
        persist(db,funding,oi,now)
    finally:db.close()

def report(db,symbol,now=None):
    from assistant_queries import _exists
    symbol=qualified_symbol(symbol)
    venue,raw=symbol.split(":",1)
    now=time.time() if now is None else now
    result={"symbol":symbol,"observed_at":now,"funding":None,"open_interest":None,"oi_change_30m_pct":None,"note":NOTE}
    if not _exists(db,"research_derivatives_latest"):
        result["status"]="not_started";return result
    kind="funding" if venue=="BITUNIX" else "oi" if venue=="BINANCE" and raw in MARKETS else None
    if kind is None:result["status"]="unsupported";return result
    row=db.execute("SELECT received_ts,payload FROM research_derivatives_latest WHERE venue=? AND symbol=? AND kind=?",(venue,raw,kind)).fetchone()
    if not row or not 0<=now-float(row[0])<=MAX_AGE:
        result["status"]="missing_or_stale";return result
    payload=json.loads(row[1])
    if kind=="funding":
        if payload["next_funding_ts"]<now:
            result["status"]="settlement_boundary_passed";return result
        result["funding"]=payload
    else:
        if not 0<=now-payload["exchange_ts"]<=MAX_AGE:
            result["status"]="missing_or_stale";return result
        result["open_interest"]=payload
        target=payload["exchange_ts"]-1800
        previous=db.execute("""SELECT exchange_ts,amount FROM research_oi_observations
            WHERE symbol=? AND exchange_ts>=? AND exchange_ts<=? AND received_ts<=?
            ORDER BY ABS(exchange_ts-?) ASC,exchange_ts DESC LIMIT 1""",
            (raw,target-60,target+60,payload["received_ts"],target)).fetchone()
        if previous and previous[1]>0:
            result["oi_change_30m_pct"]=(payload["amount"]/previous[1]-1)*100
            result["oi_baseline_ts"]=previous[0]
    result["status"]="observed"
    return result

async def sample(client):
    from native_mark_evidence import get_rows
    funding={};oi={};failures=0
    try:
        started=time.monotonic()
        rows=await get_rows(client,"funding_rate/batch")
        if time.monotonic()-started<=5:funding=parse_funding(rows,time.time())
        else:failures+=1
    except asyncio.CancelledError:raise
    except Exception:failures+=1
    for s in MARKETS:
        try:
            started=time.monotonic()
            r=await client.get(OI_URL,params={"symbol":s})
            r.raise_for_status()
            p=parse_oi(r.json(),s,time.time()) if time.monotonic()-started<=5 else None
            if p:oi[s]=p
            else:failures+=1
        except asyncio.CancelledError:raise
        except Exception:failures+=1
        await asyncio.sleep(.15)
    return funding,oi,failures

async def run(path):
    async with httpx.AsyncClient(timeout=4) as client:
        while True:
            started=time.monotonic()
            try:
                funding,oi,failed=await sample(client)
                await asyncio.to_thread(store_cycle,path,funding,oi,time.time())
                log.info("DERIVATIVES RESEARCH | funding_symbols=%d binance_oi=%d failed_requests=%d",len(funding),len(oi),failed)
            except asyncio.CancelledError:raise
            except Exception:log.exception("DERIVATIVES RESEARCH FAILED")
            await asyncio.sleep(max(1,CADENCE-(time.monotonic()-started)))
