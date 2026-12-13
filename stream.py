"""Public market data collector; run python -m stream."""
import asyncio
import json
import logging
import os
import time
import uuid
from datetime import datetime
import httpx
from websockets.asyncio.client import connect
from recorder import Recorder
from reversal import Trade
from worker import Worker
from dynamic import DynamicWorker
from features import Features

URL = "wss://fapi.bitunix.com/public/"
log = logging.getLogger(__name__)

def parse_trades(message):
    if message.get("ch") != "trade":
        return
    symbol = message["symbol"]
    for row in message["data"]:
        raw = row["t"]
        ts = datetime.fromisoformat(raw.replace("Z", "+00:00")).timestamp()
        yield symbol, Trade(ts, float(row["p"]), float(row["v"]), row["s"].lower())

async def symbols():
    async with httpx.AsyncClient(timeout=15) as client:
        res = await client.get("https://fapi.bitunix.com/api/v1/futures/market/tickers")
        res.raise_for_status()
        payload = res.json()
        if str(payload.get("code")) != "0":
            raise RuntimeError("Ticker discovery failed")
        rows=[x for x in payload["data"] if x.get("symbol","").endswith("USDT")]
        def gain(row):
            for key in ("priceChangePercent","changePercent","priceChangeRatio"):
                try:
                    if key in row: return float(row[key])
                except (TypeError,ValueError): pass
            try: return (float(row["lastPrice"])-float(row["open"]))/float(row["open"])*100
            except (KeyError,TypeError,ValueError,ZeroDivisionError): return float("-inf")
        ranked=sorted({x["symbol"]:x for x in rows}.values(),key=gain,reverse=True)
        result=[x["symbol"] for x in ranked[:25]]
        if not result:
            raise RuntimeError("Empty top-gainer universe")
        log.info("Top-gainer universe | selected=%d | top=%s",len(result),",".join(result[:5]))
        return result

async def collect(group, recorder, worker, dynamic, features, bus=None, reference_only=False):
    delay = 1
    events=0
    active=set()
    last_report=time.monotonic()
    from collections import deque
    from native_paper import enabled as native_enabled
    use_books=reference_only and native_enabled() and bus is not None
    while True:
        try:
            async with connect(URL, ping_interval=20, max_queue=128) as ws:
                book_history={s:deque(maxlen=24) for s in group};book_published={}
                if use_books:
                    await bus.delete(*["shortedge:native_book:BITUNIX:"+s for s in group])
                for start in range(0, len(group), 50):
                    await ws.send(json.dumps({"op":"subscribe","args":[{"symbol":s,"ch":"trade"} for s in group[start:start+50]]}))
                    if use_books:
                        await ws.send(json.dumps({"op":"subscribe","args":[{"symbol":s,"ch":"depth_book15"} for s in group[start:start+50]]}))
                    await asyncio.sleep(0.5)
                log.info("Subscription requests sent | markets=%d | sample=%s",len(group),",".join(group[:5]))
                last_trade=time.monotonic()
                next_ping = time.monotonic() + 20
                while True:
                    if time.monotonic()-last_trade>=90:
                        raise RuntimeError("No trade messages for 90 seconds; reconnecting")
                    if time.monotonic()-last_report>=60:
                        log.info("SCAN | subscribed=%d | active_last_minute=%d | received_trades=%d",len(group),len(active),events)
                        active.clear()
                        events=0
                        last_report=time.monotonic()
                    if time.monotonic() >= next_ping:
                        await ws.send(json.dumps({"op":"ping","ping":int(time.time())}))
                        next_ping = time.monotonic() + 20
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=5)
                    except TimeoutError:
                        continue
                    message = json.loads(raw)
                    if use_books and message.get("ch")=="depth_book15":
                        s=message.get("symbol");now=time.time()
                        if s in book_history and now-book_published.get(s,0)>=.25:
                            try:
                                from research_liquidity import normalise
                                data=message["data"]
                                book=normalise("BITUNIX:"+s,data["b"],data["a"],now,int(message["ts"])/1000,"provisional_base_amount")
                                book["source"]="BITUNIX_WS_BOOK15"
                                book_history[s].append(book)
                                await bus.set("shortedge:native_book:BITUNIX:"+s,json.dumps(list(book_history[s]),separators=(",",":")),ex=5)
                                book_published[s]=now
                            except (ValueError,KeyError,TypeError,IndexError):pass
                        continue
                    if message.get("op")=="subscribe" or message.get("event")=="subscribe":
                        log.info("Subscription response | %s",str(message)[:500])
                    # Feed has no documented unique trade ID. Preserve each
                    # received occurrence; reconnect duplicates remain possible.
                    batch = uuid.uuid4().hex
                    for i, (symbol, trade) in enumerate(parse_trades(message)):
                        last_trade=time.monotonic()
                        if reference_only:
                            if abs(time.time()-trade.ts)<=10:
                                await bus.set("shortedge:bitunix_reference:"+symbol,json.dumps({"ts":trade.ts,"price":trade.price}),ex=15)
                                from research_partition import publish_worker_count, live_stream_for_symbol
                                payload={"symbol":"BITUNIX:"+symbol,"id":f"{batch}:{i}","ts":trade.ts,"price":trade.price,"size":trade.size,"aggressor":trade.aggressor}
                                sc=publish_worker_count()
                                await bus.xadd(live_stream_for_symbol(payload["symbol"],sc),payload)
                            events+=1
                            active.add(symbol)
                            continue
                        if bus is not None:
                            from research_partition import publish_worker_count, live_stream_for_symbol
                            payload={"symbol":symbol,"id":f"{batch}:{i}","ts":trade.ts,"price":trade.price,"size":trade.size,"aggressor":trade.aggressor}
                            sc=publish_worker_count()
                            await bus.xadd(live_stream_for_symbol(payload["symbol"],sc),payload)
                            events+=1
                            active.add(symbol)
                            continue
                        if recorder.append(symbol, f"{batch}:{i}", trade):
                            events+=1
                            active.add(symbol)
                            if events==1: log.info("Trade received | symbol=%s | exchange_ts=%s",symbol,trade.ts)
                            worker.observe(symbol, trade)
                            dynamic.observe(symbol,trade.ts,trade.price,features.observe(symbol,trade))
                    delay = 1
        except Exception:
            if use_books:
                try:await bus.delete(*["shortedge:native_book:BITUNIX:"+s for s in group])
                except Exception:pass
            log.exception("Collector disconnected; possible data gap")
            await asyncio.sleep(delay)
            delay = min(delay*2, 60)

async def main():
    if os.getenv("NEW_FEED_ENABLED")=="true":
        from market_feed import production
        await production()
        return
    from market_feed import shadow
    probe_task=asyncio.create_task(shadow())
    await legacy_main()

async def legacy_main():
    if os.environ.get("RAILWAY_ENVIRONMENT") and not os.environ.get("DATABASE_URL"):
        raise RuntimeError("Collector requires shared DATABASE_URL on Railway")
    log.info("Collector boot | discovering Bitunix markets")
    universe = await symbols()
    log.info("Collector starting | USDT markets=%d | paper only",len(universe))
    bus=None
    if os.environ.get("MARKET_TRANSPORT")=="redis":
        from redis.asyncio import Redis
        bus=Redis.from_url(os.environ["REDIS_URL"])
        await bus.ping()
        log.info("Redis transport enabled; execution worker required")
    if bus:
        from candles import Candles
        cleanup=Candles(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB", "paper.sqlite"))
        try: log.info("CANDLE RETENTION | removed=%s",cleanup.prune_old(time.time()))
        finally: cleanup.close()
    recorder = None if bus else Recorder(os.environ.get("DATABASE_URL") or os.environ.get("TRADE_DB", "trades.sqlite"))
    worker = None if bus else Worker(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB", "paper.sqlite"))
    dynamic=None if bus else DynamicWorker(os.environ.get('DATABASE_URL') or os.environ.get('PAPER_DB','paper.sqlite'))
    features=Features()
    try:
        while True:
            tasks=[asyncio.create_task(collect(universe[i:i+200],recorder,worker,dynamic,features,bus)) for i in range(0,len(universe),200)]
            try:
                while True:
                    await asyncio.sleep(900)
                    try: updated=await symbols()
                    except Exception:
                        log.warning("Universe refresh failed; retaining subscriptions")
                        continue
                    if updated!=universe:
                        log.info("Universe changed | old=%d | new=%d",len(universe),len(updated))
                        universe=updated
                        break
            finally:
                for task in tasks: task.cancel()
                await asyncio.gather(*tasks,return_exceptions=True)
    finally:
        if bus is not None:
            await bus.aclose()
        else:
            dynamic.db.close()
            recorder.close()
            worker.paper.account.db.close()

if __name__ == "__main__":
    from logging_setup import configure
    configure()
    asyncio.run(main())
