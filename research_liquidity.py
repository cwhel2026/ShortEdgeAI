"""Paper research only. Sampled displayed liquidity is not guaranteed executable.
No exchange orders, credentials, historical book reconstruction or fill repricing.
"""
import asyncio
import json
import logging
import math
import re
import time
from collections import Counter
import httpx
log=logging.getLogger(__name__)

def valid(x):return isinstance(x,(int,float)) and math.isfinite(x) and x>0

def normalise(symbol,bids,asks,received,exchange_ts=None,unit="unverified"):
    def levels(rows,reverse):
        out=[]
        for row in rows[:20]:
            p,q=float(row[0]),float(row[1])
            if not valid(p) or not valid(q):raise ValueError("Invalid book level")
            out.append((p,q))
        if not out or len({p for p,q in out})!=len(out):raise ValueError("Invalid book levels")
        return sorted(out,reverse=reverse)
    b,a=levels(bids,True),levels(asks,False)
    if b[0][0]>=a[0][0]:raise ValueError("Crossed book")
    if not valid(received) or (exchange_ts is not None and (not valid(exchange_ts) or exchange_ts>received+1 or received-exchange_ts>3)):raise ValueError("Stale book")
    return {"symbol":symbol,"bids":b,"asks":a,"received_ts":received,"exchange_ts":exchange_ts,"quantity_unit":unit}

async def fetch(client,symbol):
    venue,raw=symbol.split(":")
    if venue=="BINANCE":
        response=await client.get("https://fapi.binance.com/fapi/v1/depth",params={"symbol":raw,"limit":20})
        response.raise_for_status();p=response.json()
        return normalise(symbol,p["bids"],p["asks"],time.time(),int(p["T"])/1000,"base_asset")
    if venue=="MEXC":
        response=await client.get("https://api.mexc.com/api/v1/contract/depth/"+raw[:-4]+"_USDT",params={"limit":20})
        response.raise_for_status();p=response.json()
        if p.get("success") is not True or p.get("code")!=0:raise ValueError("MEXC depth")
        d=p["data"]
        # The depth payload uses contract quantities; do not assume base units.
        return normalise(symbol,d["bids"],d["asks"],time.time(),int(d["timestamp"])/1000,"unverified_contract_quantity")
    if venue=="BITUNIX":
        response=await client.get("https://fapi.bitunix.com/api/v1/futures/market/depth",params={"symbol":raw,"limit":"15"})
        response.raise_for_status();p=response.json()
        if str(p.get("code"))!="0":raise ValueError("Bitunix depth")
        d=p["data"]
        # No exchange timestamp in documented REST depth. Receipt is only an
        # upper bound on when this snapshot was available to the simulator.
        return normalise(symbol,d["bids"],d["asks"],time.time(),None,"provisional_base_amount")
    raise ValueError("Unsupported venue")

def assess(book,symbol,ts,side,leg,qty,fill,limit_entry=False):
    base={"status":"missing_book","note":"Displayed liquidity sample, not a guaranteed fill; original P&L unchanged."}
    if not book:return base
    if book.get("symbol")!=symbol:return {**base,"status":"wrong_venue"}
    received=book.get("received_ts");exchange=book.get("exchange_ts")
    if not valid(received) or not 0<=ts-received<=3 or (exchange is not None and (not valid(exchange) or not 0<=ts-exchange<=3)):
        return {**base,"status":"stale_or_future_book"}
    if side not in ("long","short") or leg not in ("entry","exit") or not valid(qty) or not valid(fill):return {**base,"status":"invalid_order"}
    try:
        # Revalidate persisted/cache input. A crossed or malformed book is not evidence.
        book=normalise(symbol,book["bids"],book["asks"],received,exchange,book.get("quantity_unit","unverified"))
    except (ValueError,TypeError,KeyError,IndexError):return {**base,"status":"invalid_book"}
    buy=(side=="long")== (leg=="entry")
    levels=book["asks"] if buy else book["bids"]
    result={**base,"book":book,"qty":qty,"order_side":"buy" if buy else "sell","best_price":levels[0][0],"simulated_fill":fill}
    if limit_entry:return {**result,"status":"limit_queue_unverified"}
    if book["quantity_unit"] not in ("base_asset","provisional_base_amount"):
        return {**result,"status":"quantity_units_unverified"}
    remain=qty;cost=0.
    for p,q in levels:
        take=min(remain,q);cost+=p*take;remain-=take
        if remain<=qty*1e-12:break
    if remain>qty*1e-12:return {**result,"status":"insufficient_displayed_depth","available_qty":qty-remain}
    vwap=cost/qty;adverse=(vwap-fill)*(1 if buy else -1)/fill*10000
    return {**result,"status":"more_adverse_snapshot" if adverse>0.01 else "snapshot_price_supported",
        "depth_vwap":vwap,"adverse_difference_bps":adverse,"provisional_units":book["quantity_unit"]!="base_asset"}

async def run(bus,path):
    from market_feed import exposed_symbols
    cooldown={};last={};counts=Counter();report_at=time.monotonic();refresh_at=0;exposed=set()
    async with httpx.AsyncClient(timeout=2) as client:
        while True:
            try:
                now=time.monotonic()
                if now>=refresh_at:
                    exposed=await asyncio.to_thread(exposed_symbols,path);refresh_at=now+10
                raw=await bus.get("shortedge:eligible_symbols")
                eligible=set(json.loads(raw)) if raw else set()
                symbols={s for s in exposed|eligible if re.fullmatch(r"(BINANCE|MEXC|BITUNIX):[A-Z0-9]{2,35}USDT",s)}
                last={s:t for s,t in last.items() if s in symbols}
                # Four requests per second max, open positions first but allow
                # candidate symbols to rotate. No additional REST on fill path.
                ready=sorted((s for s in symbols if cooldown.get(s.split(":")[0],0)<=now),
                    key=lambda s:(last.get(s,0)-(2 if s in exposed else 0),s))[:4]
                async def sample(symbol):
                    venue=symbol.split(":")[0];last[symbol]=time.monotonic()
                    try:
                        book=await fetch(client,symbol)
                        await bus.set("shortedge:research_book:"+symbol,json.dumps(book,separators=(",",":")),ex=5)
                        counts["sampled"]+=1
                    except httpx.HTTPStatusError as exc:
                        code=exc.response.status_code;counts["http_"+str(code)]+=1
                        if code in (403,451,418,429):
                            cooldown[venue]=time.monotonic()+(3600 if code in (403,451) else 600)
                            log.warning("PAPER BOOK ACCESS UNAVAILABLE | venue=%s status=%s",venue,code)
                    except (httpx.RequestError,ValueError,KeyError,TypeError,IndexError):counts["unavailable"]+=1
                await asyncio.gather(*(sample(s) for s in ready))
                if now-report_at>=60:
                    log.info("PAPER BOOK SAMPLER | symbols=%d outcomes=%s",len(symbols),dict(counts))
                    counts.clear();report_at=now
            except asyncio.CancelledError:raise
            except Exception:log.warning("PAPER BOOK SAMPLER unavailable",exc_info=True)
            await asyncio.sleep(1)
