"""Forward-only Bitunix mark/funding observations for native paper exposures.
Public samples are evidence, not settled funding, fills or liquidation events.
No ledger or risk changes.
"""
import asyncio
import json
import math
import logging
import time
import httpx
log=logging.getLogger(__name__)
KEY="shortedge:native_mark_evidence"
BASE="https://fapi.bitunix.com/api/v1/futures/market/"

def parse_rows(tickers,funding,wanted,mark_ts,funding_ts):
    def unique(rows):
        result={}
        duplicates=set()
        for row in rows:
            if not isinstance(row,dict):continue
            s=row.get("symbol")
            if s not in wanted:continue
            if s in result:duplicates.add(s)
            result[s]=row
        return {s:r for s,r in result.items() if s not in duplicates}
    t,f=unique(tickers),unique(funding)
    result={}
    for s in wanted:
        try:
            mark=float(t[s]["markPrice"])
            index=float(f[s]["indexPrice"])
            rate=float(f[s]["fundingRate"])
            next_time=float(f[s]["nextFundingTime"])/1000
            if not all(math.isfinite(v) for v in (mark,index,rate,next_time,mark_ts,funding_ts)) or min(mark,index)<=0:
                continue
            if not 0<=mark_ts-funding_ts<=30 or next_time<funding_ts:continue
            result[s]={"mark_price":mark,"index_price":index,"indicative_funding_rate":rate,
                       "next_funding_ts":next_time,"mark_received_ts":mark_ts,"funding_received_ts":funding_ts,
                       "source":"public REST sample; no exchange observation timestamp"}
        except (KeyError,ValueError,TypeError,OverflowError):continue
    return result

def open_symbols(path):
    from storage import connect
    from assistant_queries import _exists
    db=connect(path)
    try:
        if not _exists(db,"native_paper_accounts"):return set()
        return {r[0].split(":",1)[1] for r in db.execute("""SELECT DISTINCT p.symbol FROM research_positions p
             JOIN native_paper_accounts n ON n.id=p.account_id
             WHERE p.exit_ts IS NULL AND p.symbol LIKE ?""",("BITUNIX:%",))}
    finally:db.close()

async def get_rows(client,endpoint,params=None):
    r=await client.get(BASE+endpoint,params=params)
    r.raise_for_status()
    payload=r.json()
    if not isinstance(payload,dict):raise ValueError("Unexpected public response shape")
    if str(payload.get("code"))!="0":raise ValueError("Public API rejected request: code="+str(payload.get("code"))[:32]+" msg="+str(payload.get("msg",""))[:120])
    if not isinstance(payload.get("data"),list):raise ValueError("Public API data is not a list")
    return payload["data"]

async def run(bus,path):
    funding=[];funding_ts=0.;next_refresh=0.;last_log=0.
    async with httpx.AsyncClient(timeout=3) as client:
        while True:
            try:
                wanted=await asyncio.to_thread(open_symbols,path)
                if wanted:
                    if time.monotonic()>=next_refresh:
                        funding=await get_rows(client,"funding_rate/batch")
                        funding_ts=time.time()
                        next_refresh=time.monotonic()+10
                    started=time.monotonic()
                    rows=await get_rows(client,"tickers",{"symbols":",".join(sorted(wanted))})
                    received=time.time()
                    data=parse_rows(rows,funding,wanted,received,funding_ts) if time.monotonic()-started<=2 else {}
                else:
                    received=time.time();data={}
                payload={"as_of":received,"wanted":len(wanted),"covered":len(data),
                         "missing":sorted(wanted-set(data)),"observations":data,
                         "note":"Indicative funding and mark samples only; not realized funding or exact liquidation."}
                await bus.set(KEY,json.dumps(payload,allow_nan=False),ex=30)
                if time.monotonic()-last_log>=30:
                    log.info("NATIVE MARK EVIDENCE | wanted=%d covered=%d missing=%d",len(wanted),len(data),len(wanted)-len(data))
                    last_log=time.monotonic()
            except asyncio.CancelledError:raise
            except Exception as exc:log.warning("NATIVE MARK EVIDENCE FAILED | type=%s",type(exc).__name__)
            await asyncio.sleep(3)
