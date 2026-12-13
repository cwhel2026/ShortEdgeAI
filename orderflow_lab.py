"""Run python -m orderflow_lab. Independent data-only commissioning worker.
No order-placement library, account credentials, backtest, or existing scanner hooks.
"""
import asyncio
import concurrent.futures
import hashlib
import json
import logging
import math
import os
import signal
import time
import uuid
import httpx
from websockets.asyncio.client import connect
from orderflow_core import MARKETS,VENUES,Market,parse
from orderflow_clc import evaluate
from orderflow_risk import contract,assess,RISK_TIERS
from orderflow_store import Store,encode

log=logging.getLogger("orderflow")
BASE="https://fapi.bitunix.com/api/v1/futures"
QUEUE_MAX=5000
FLUSH_SECONDS=5
MAX_BATCH=2000

async def get_data(client,path,params):
    r=await client.get(BASE+path,params=params)
    r.raise_for_status();body=r.json()
    if str(body.get("code"))!="0" or not isinstance(body.get("data"),list):raise ValueError("Bitunix public response invalid")
    return body["data"]

async def funding_observation(client,symbol):
    r=await client.get(BASE+"/market/funding_rate",params={"symbol":symbol})
    r.raise_for_status()
    body=r.json()
    if str(body.get("code"))!="0": raise ValueError("Funding endpoint rejected public request")
    rows=body.get("data")
    if isinstance(rows,dict): rows=[rows]
    if not isinstance(rows,list): raise ValueError("Unexpected funding response")
    row=next(x for x in rows if x.get("symbol")==symbol)
    mark={k:float(row[k]) for k in ("markPrice","indexPrice","fundingRate")}
    from orderflow_core import timestamp
    mark["nextFundingTime"]=timestamp(row["nextFundingTime"])*1000
    if not all(math.isfinite(v) for v in mark.values()) or min(mark["markPrice"],mark["indexPrice"])<=0:
        raise ValueError("Invalid funding values")
    return {**mark,"observed_ts":time.time(),"source":"BITUNIX_FUNDING_REST"}

async def load_specs(client):
    rows=await get_data(client,"/market/trading_pairs",{"symbols":",".join(MARKETS)})
    results={}
    for row in rows:
        sym=row.get("symbol")
        if sym not in MARKETS:continue
        try:
            tiers=await get_data(client,"/position/get_position_tiers",{"symbol":sym})
            results[sym]=contract(sym,row,tiers,time.time())
        except Exception as exc:
            log.warning("OFLAB CONTRACT UNVERIFIED | market=%s type=%s",sym,type(exc).__name__)
            # Precision alone can support analytics, never risk approval.
            precision=int(row["quotePrecision"])
            if 0<=precision<=12:
                results[sym]={"symbol":sym,"price_step":10**-precision,"requested_leverage":MARKETS[sym],
                    "requested_supported":False,"observed_ts":time.time(),"reason":"tiers_unverified"}
    return results

async def binance_buckets(client):
    r=await client.get("https://fapi.binance.com/fapi/v1/exchangeInfo");r.raise_for_status()
    out={}
    for row in r.json()["symbols"]:
        if row["symbol"] in MARKETS and row["contractType"]=="PERPETUAL" and row["status"]=="TRADING":
            tick=next(f["tickSize"] for f in row["filters"] if f["filterType"]=="PRICE_FILTER")
            out[row["symbol"]]=float(tick)*10
    return out

async def put(queue,event):
    # A congested pipeline must never silently skip market events.
    await asyncio.wait_for(queue.put(event),timeout=3)

async def feed(venue,queue,stop):
    delay=1
    url="wss://fapi.bitunix.com/public/" if venue=="BITUNIX" else "wss://fstream.binance.com/market/stream?streams="+"/".join(s.lower()+"@aggTrade" for s in MARKETS)
    while not stop.is_set():
        connection=uuid.uuid4().hex
        serial=0
        await put(queue,{"kind":"reset","venue":venue,"reason":"new_connection","connection":connection})
        try:
            async with connect(url,open_timeout=15,close_timeout=5,max_queue=128,ping_interval=20) as ws:
                if venue=="BITUNIX":
                    await ws.send(json.dumps({"op":"subscribe","args":[{"symbol":s,"ch":ch} for s in MARKETS for ch in ("trade","depth_book15","price")]}))
                last_trade=time.monotonic();ping=last_trade;connected=last_trade
                log.info("OFLAB CONNECT | venue=%s markets=%d",venue,len(MARKETS))
                while not stop.is_set():
                    if time.monotonic()-last_trade>30:raise RuntimeError("No accepted trade messages")
                    if venue=="BITUNIX" and time.monotonic()-ping>=15:
                        await ws.send(json.dumps({"op":"ping","ping":int(time.time())}));ping=time.monotonic()
                    try: raw=await asyncio.wait_for(ws.recv(),5)
                    except TimeoutError:continue
                    received=time.time()
                    msg=json.loads(raw)
                    try: events=parse(venue,msg)
                    except (ValueError,KeyError,TypeError,OverflowError):
                        symbol=msg.get("symbol") or msg.get("data",{}).get("s") if isinstance(msg.get("data"),dict) else msg.get("symbol")
                        if symbol in MARKETS:
                            await put(queue,{"kind":"invalid_channel","venue":venue,"symbol":symbol,"channel":msg.get("ch","trade")})
                        else:
                            await put(queue,{"kind":"reset","venue":venue,"reason":"unidentified_invalid_message"})
                        continue
                    for event in events:
                        serial+=1
                        event.update(received=received,connection=connection,occurrence=serial)
                        await put(queue,event)
                        if event["kind"]=="trade" and 0<=received-event["ts"]<=30:last_trade=time.monotonic()
                    if time.monotonic()-connected>60:delay=1
        except asyncio.CancelledError:raise
        except Exception as exc:
            log.warning("OFLAB DISCONNECTED | venue=%s reason=%s",venue,type(exc).__name__)
            await put(queue,{"kind":"reset","venue":venue,"reason":"disconnect","connection":connection})
            try:await asyncio.wait_for(stop.wait(),delay)
            except TimeoutError:pass
            delay=min(delay*2,60)

async def metadata(queue,stop):
    async with httpx.AsyncClient(timeout=8) as client:
        while not stop.is_set():
            try:
                specs=await load_specs(client)
                await put(queue,{"kind":"specs","data":specs})
                log.info("OFLAB CONTRACTS | markets=%d support=%s",len(specs),{s:x.get("requested_supported",False) for s,x in specs.items()})
            except Exception as exc:log.warning("OFLAB CONTRACTS FAILED | type=%s",type(exc).__name__)
            try:
                await put(queue,{"kind":"binance_specs","data":await binance_buckets(client)})
            except Exception as exc:
                log.warning("OFLAB BINANCE PRECISION FAILED | type=%s",type(exc).__name__)
            # Mark/index/funding from official public endpoint. Observation age
            # explicitly included; not treated as a tick-level liquidation feed.
            for _ in range(12):
                if stop.is_set():return
                for s in MARKETS:
                    try:
                        mark=await funding_observation(client,s)
                        await put(queue,{"kind":"mark","symbol":s,"data":mark})
                    except Exception as exc:log.warning("OFLAB MARK FAILED | market=%s type=%s",s,type(exc).__name__)
                try:await asyncio.wait_for(stop.wait(),10)
                except TimeoutError:pass

async def worker(queue,stop,store,executor,markets,specs,run_id):
    loop=asyncio.get_running_loop()
    events=[];profiles=[];marks={};stream_marks={};last_flush=last_history=last_report=last_prune=time.monotonic()
    prev_counts={};evaluated=0;accepted=0;received=0;last_candidates={}
    raw_hours=int(os.getenv("OFLAB_RAW_RETENTION_HOURS","6"))
    async def flush():
        nonlocal events,profiles,last_flush,last_history,last_prune,last_report,evaluated,accepted,received
        now=time.time();mono=time.monotonic()
        snapshots=[];candidates=[]
        for (venue,symbol),market in markets.items():
            snap=market.snapshot(now)
            snap["run_id"]=run_id
            if venue=="BITUNIX":
                snap["contract"]=specs.get(symbol)
                snap["mark"]=marks.get(symbol)
                snap["reported_stream_price"]=stream_marks.get(symbol)
                clc=evaluate(snap,now);snap["clc"]=clc
                evaluated+=clc["evaluated"]
                for candidate in clc["matches"]:
                    key=hashlib.sha256(f'{symbol}:{candidate["strategy"]}:{candidate["bar_end"]}'.encode()).hexdigest()
                    if last_candidates.get(candidate["strategy"]+symbol)==key:continue
                    last_candidates[candidate["strategy"]+symbol]=key
                    candidate.update(id=key,symbol=symbol,venue=venue,run_id=run_id)
                    # Explicitly no paper trades at commissioning. Public trade
                    # side and fee/mark-liquidation fidelity still unverified.
                    book=snap.get("book")
                    candidate["risk_screen"]=[{"risk_pct":risk,**assess(specs.get(symbol),candidate["side"],
                        candidate["reference_price"],candidate["stop"],candidate["target"],1000,risk,1000,book,now,taker_fee=.0006)}
                        for risk in RISK_TIERS]
                    candidate["fee_assumption"]={"taker":.0006,"source":"Bitunix published VIP0 illustration; not account-specific verification"}
                    candidate["execution_block"]="commissioning_unverified_aggressor_and_liquidation_model"
                    candidates.append(candidate)
            snapshots.append(snap)
        health={"ts":now,"run_id":run_id,"queue_depth":queue.qsize(),"mode":"commissioning_data_only",
            "paper_orders_enabled":False,"real_orders_enabled":False,"markets":len(markets),"expected_markets":8,
            "fresh_trades":sum(s["trade_fresh"] for s in snapshots),"fresh_books":sum(bool(s.get("book") and s["book"]["fresh"]) for s in snapshots),
            "candidates_written":len(candidates),"evaluation_checks":evaluated,
            "raw_retention_hours":raw_hours}
        history=mono-last_history>=15
        # One worker owns one DB connection, with bounded statement timeouts.
        await asyncio.wait_for(loop.run_in_executor(executor,store.write,snapshots,events,candidates,profiles,health,history),timeout=25)
        events=[];profiles=[];last_flush=mono
        if history:last_history=mono
        if mono-last_prune>=60:
            await asyncio.wait_for(loop.run_in_executor(executor,store.prune,now,raw_hours),timeout=20)
            last_prune=mono
        if mono-last_report>=60:
            elapsed=mono-last_report
            log.info("OFLAB HEALTH | fresh=%d/%d books=%d/4 queue=%d events_per_s=%.1f accepted=%d evaluations=%d mode=commissioning",
                     health["fresh_trades"],8,health["fresh_books"],queue.qsize(),received/elapsed,accepted,evaluated)
            for snap in snapshots:
                log.info("OFLAB MARKET | venue=%s symbol=%s fresh=%s age=%s received=%d segment=%d gaps=%d",
                         snap["venue"],snap["symbol"],snap["trade_fresh"],
                         round(now-snap["last_trade"],2) if snap["last_trade"] else None,snap["received_trades"],snap["segment"],snap["gaps"])
                if snap["venue"]=="BITUNIX":
                    log.info("OFLAB CALIBRATION | symbol=%s side=%s rest_mark=%s stream_price=%s",snap["symbol"],snap["side_consistency"],bool(snap.get("mark")),bool(snap.get("reported_stream_price")))
            last_report=mono;evaluated=accepted=received=0
    while not stop.is_set() or not queue.empty():
        try:e=await asyncio.wait_for(queue.get(),.5)
        except TimeoutError:e=None
        if e:
            received+=1
            try:
                if e["kind"]=="reset":
                    for (v,s),m in markets.items():
                        if v==e["venue"]:m.reset(e["reason"])
                    if e["venue"]=="BITUNIX":stream_marks.clear()
                elif e["kind"]=="invalid_channel":
                    m=markets.get((e["venue"],e["symbol"]))
                    if m:
                        if e["channel"]=="depth_book15":m.book=None
                        elif e["channel"]=="price":stream_marks.pop(e["symbol"],None)
                        else:m.reset("invalid_trade_message")
                elif e["kind"]=="specs":
                    specs.update(e["data"])
                    for s,x in e["data"].items():
                        key=("BITUNIX",s)
                        bucket=x["price_step"]*10
                        if key not in markets or markets[key].bucket!=bucket:markets[key]=Market(*key,bucket)
                elif e["kind"]=="mark":marks[e["symbol"]]=e["data"]
                elif e["kind"]=="stream_price":
                    if 0<=e["received"]-e["ts"]<=10:stream_marks[e["symbol"]]=e
                elif e["kind"]=="binance_specs":
                    for s,b in e["data"].items():
                        key=("BINANCE",s)
                        if key not in markets:markets[key]=Market(*key,b)
                else:
                    m=markets.get((e["venue"],e["symbol"]))
                    if m:
                        prior=m.day;previous=m.daily
                        if m.ingest(e,e["received"]):
                            accepted+=1
                            if e["kind"]=="trade":
                                events.append(e)
                                if prior is not None and prior!=m.day and previous:
                                    profiles.append({"id":f"{run_id}:{m.venue}:{m.symbol}:{m.segment}:{prior}",
                                        "venue":m.venue,"symbol":m.symbol,"day":prior,"coverage":"observed_segment_only",
                                        "profile":previous.summary(True)})
            except (KeyError,TypeError,ValueError,OverflowError):
                m=markets.get((e.get("venue"),e.get("symbol")))
                if m:m.reset("invalid_event")
                log.warning("OFLAB INVALID EVENT | venue=%s symbol=%s",e.get("venue"),e.get("symbol"))
            finally:queue.task_done()
        if len(events)>=MAX_BATCH or time.monotonic()-last_flush>=FLUSH_SECONDS:await flush()
    await flush()

async def main():
    path=os.environ["DATABASE_URL"]
    queue=asyncio.Queue(maxsize=QUEUE_MAX);stop=asyncio.Event();loop=asyncio.get_running_loop()
    for sig in (signal.SIGTERM,signal.SIGINT):
        loop.add_signal_handler(sig,stop.set)
    executor=concurrent.futures.ThreadPoolExecutor(max_workers=1)
    store=None;tasks=[]
    try:
        store=await loop.run_in_executor(executor,Store,path,True)
        checkpoint_ids=await loop.run_in_executor(executor,store.checkpoint_ids)
        specs={};markets={}
        async with httpx.AsyncClient(timeout=8) as client:
            try:specs=await load_specs(client)
            except Exception as exc:log.warning("OFLAB INITIAL SPEC FAILED | type=%s",type(exc).__name__)
            try:
                for s,b in (await binance_buckets(client)).items():
                    m=Market("BINANCE",s,b)
                    m.highest_binance_id=checkpoint_ids.get(s)
                    markets[("BINANCE",s)]=m
            except Exception as exc:log.warning("OFLAB BINANCE PRECISION FAILED | type=%s",type(exc).__name__)
        for s,x in specs.items():markets[("BITUNIX",s)]=Market("BITUNIX",s,x["price_step"]*10)
        run_id=uuid.uuid4().hex
        log.info("OFLAB START | run=%s paper_only=true mode=commissioning markets=%s",run_id[:12],",".join(MARKETS))
        tasks=[asyncio.create_task(feed(v,queue,stop)) for v in VENUES]+[asyncio.create_task(metadata(queue,stop))]
        writer=asyncio.create_task(worker(queue,stop,store,executor,markets,specs,run_id));tasks.append(writer)
        stop_task=asyncio.create_task(stop.wait());tasks.append(stop_task)
        done,_=await asyncio.wait(tasks,return_when=asyncio.FIRST_COMPLETED)
        for task in done:task.result()
        stop.set()
        for task in tasks[:3]:task.cancel()
        await asyncio.gather(*tasks[:3],return_exceptions=True)
        await asyncio.wait_for(writer,30)
    finally:
        for t in tasks:
            if not t.done():t.cancel()
        await asyncio.gather(*tasks,return_exceptions=True)
        if store:await asyncio.wait_for(loop.run_in_executor(executor,store.close),10)
        executor.shutdown(wait=False,cancel_futures=True)

if __name__=="__main__":
    logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    asyncio.run(main())
