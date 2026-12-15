"""Bounded Binance USD-M liquidation snapshot research; no trading hooks."""
import asyncio
import json
import logging
import math
import time
from storage import connect
from derivatives_context import MARKETS,number
from market_context import qualified_symbol
from websockets.asyncio.client import connect as websocket_connect

log=logging.getLogger(__name__)
URL="wss://fstream.binance.com/market/stream?streams="+"/".join(s.lower()+"@forceOrder" for s in MARKETS)
RETENTION=24*3600
NOTE=("Binance publishes selected liquidation order snapshots, not the complete liquidation tape. "
      "Peak sampled filled notional and occupied minutes are not total liquidation volume or counts of unique orders. "
      "SELL forced order is long-side liquidation pressure; BUY is short-side pressure. "
      "No observed snapshot does not establish zero liquidations. Binance evidence is not Bitunix evidence. "
      "Diagnostic only; no executable rules or backtest.")

def parse(message,received):
    try:
        if not isinstance(message,dict):return None
        data=message.get("data",message)
        if data["e"]!="forceOrder" or data.get("st",1)!=1:return None
        order=data["o"];symbol=order["s"];side=order["S"]
        if symbol not in MARKETS or side not in ("BUY","SELL"):return None
        if message.get("stream",symbol.lower()+"@forceOrder")!=symbol.lower()+"@forceOrder":return None
        if data.get("ps",symbol)!=symbol:return None
        event=number(data["E"])/1000
        trade=number(order["T"])/1000
        if not 0<=received-event<=30 or not 0<=event-trade<=30:return None
        q=number(order["q"]);z=number(order["z"]);price=number(order["ap"])
        notional=z*price
        if not 0<z<=q or price<=0 or not math.isfinite(notional):return None
        return (symbol,side,int(trade//60)*60,notional,event,received)
    except (TypeError,KeyError,ValueError,OverflowError):return None

def ensure_schema(db):
    db.execute("""CREATE TABLE IF NOT EXISTS research_liquidation_minutes(
        symbol TEXT NOT NULL,side TEXT NOT NULL,bucket BIGINT NOT NULL,
        peak_notional DOUBLE PRECISION NOT NULL,last_event_ts DOUBLE PRECISION NOT NULL,
        PRIMARY KEY(symbol,side,bucket))""")
    db.execute("""CREATE TABLE IF NOT EXISTS research_liquidation_health(
        id INTEGER PRIMARY KEY,observed_ts DOUBLE PRECISION NOT NULL,
        connected INTEGER NOT NULL,session_start DOUBLE PRECISION NOT NULL,
        accepted INTEGER NOT NULL,rejected INTEGER NOT NULL)""")
    db.commit()

def persist(db,rows,now,connected,session_start,accepted,rejected):
    with db:
        for symbol,side,bucket,peak,event,_ in rows:
            db.execute("""INSERT INTO research_liquidation_minutes VALUES(?,?,?,?,?)
                ON CONFLICT(symbol,side,bucket) DO UPDATE SET
                peak_notional=CASE WHEN excluded.peak_notional>research_liquidation_minutes.peak_notional
                THEN excluded.peak_notional ELSE research_liquidation_minutes.peak_notional END,
                last_event_ts=CASE WHEN excluded.last_event_ts>research_liquidation_minutes.last_event_ts
                THEN excluded.last_event_ts ELSE research_liquidation_minutes.last_event_ts END""",
                (symbol,side,bucket,peak,event))
        db.execute("""INSERT INTO research_liquidation_health VALUES(1,?,?,?,?,?)
            ON CONFLICT(id) DO UPDATE SET observed_ts=excluded.observed_ts,connected=excluded.connected,
            session_start=excluded.session_start,accepted=excluded.accepted,rejected=excluded.rejected
            WHERE excluded.observed_ts>=research_liquidation_health.observed_ts""",
            (now,int(connected),session_start,accepted,rejected))
        db.execute("DELETE FROM research_liquidation_minutes WHERE bucket<?",(now-RETENTION,))

def store(path,rows,now,connected,session_start,accepted,rejected):
    db=connect(path)
    try:
        ensure_schema(db)
        persist(db,rows,now,connected,session_start,accepted,rejected)
    finally:db.close()

def report(db,symbol,now=None):
    from assistant_queries import _exists
    symbol=qualified_symbol(symbol);venue,raw=symbol.split(":")
    now=time.time() if now is None else now
    end=int(now//60)*60;start=end-900
    out={"symbol":symbol,"observed_at":now,"window_start":start,"window_end":end,
         "status":"not_started","transport_observed":False,"window_connected":False,
         "sides":None,"note":NOTE}
    if venue!="BINANCE" or raw not in MARKETS:
        out["status"]="unsupported";return out
    if not _exists(db,"research_liquidation_health"):return out
    row=db.execute("SELECT observed_ts,connected,session_start,accepted,rejected FROM research_liquidation_health WHERE id=1").fetchone()
    if not row:return out
    out["transport_observed"]=bool(row["connected"] and 0<=now-row["observed_ts"]<=45)
    out["window_connected"]=bool(out["transport_observed"] and row["session_start"]<=start)
    out["status"]="sampled" if out["window_connected"] else "partial_or_stale"
    out["health_observed_ts"]=row["observed_ts"]
    out["session_start"]=row["session_start"]
    out["sides"]={side:{"occupied_minutes":0,"peak_sampled_filled_notional":None,"latest_event_ts":None} for side in ("long","short")}
    for r in db.execute("""SELECT side,COUNT(*) AS minutes,MAX(peak_notional) AS peak,MAX(last_event_ts) AS latest
        FROM research_liquidation_minutes WHERE symbol=? AND bucket>=? AND bucket<? GROUP BY side""",(raw,start,end)):
        side="long" if r["side"]=="SELL" else "short"
        out["sides"][side]={"occupied_minutes":int(r["minutes"]),"peak_sampled_filled_notional":float(r["peak"]),"latest_event_ts":r["latest"]}
    return out

async def run(path):
    """One public connection; bounded buffer, pings even on quiet markets."""
    backoff=2
    while True:
        session=time.time();accepted=rejected=0;pending={}
        try:
            async with websocket_connect(URL,open_timeout=10,ping_interval=20,ping_timeout=10,max_queue=64) as ws:
                session=time.time();next_flush=time.monotonic()
                while True:
                    try:
                        raw=await asyncio.wait_for(ws.recv(),timeout=5)
                        row=parse(json.loads(raw),time.time())
                        if row:
                            key=row[:3]
                            old=pending.get(key)
                            if old is None or row[3]>old[3]:pending[key]=row
                            accepted+=1
                        else:rejected+=1
                    except TimeoutError:pass
                    if time.monotonic()>=next_flush:
                        pong=await ws.ping()
                        await asyncio.wait_for(pong,timeout=5)
                        await asyncio.to_thread(store,path,list(pending.values()),time.time(),True,session,accepted,rejected)
                        pending.clear();next_flush=time.monotonic()+15;backoff=2
                        log.info("LIQUIDATION RESEARCH | connected=true accepted=%d rejected=%d session_start=%.0f",accepted,rejected,session)
        except asyncio.CancelledError:raise
        except Exception as exc:
            log.warning("LIQUIDATION RESEARCH DISCONNECTED | type=%s",type(exc).__name__)
            try:await asyncio.to_thread(store,path,list(pending.values()),time.time(),False,session,accepted,rejected)
            except Exception:log.warning("LIQUIDATION RESEARCH HEALTH WRITE FAILED",exc_info=True)
            await asyncio.sleep(backoff);backoff=min(backoff*2,60)
