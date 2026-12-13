"""Public futures feed adapters. Venue-qualified keys prevent cross-venue fills."""
import math
import httpx

def trade(venue,symbol,identifier,ts,price,size,side):
    ts,price,size=map(float,(ts,price,size))
    if not all(math.isfinite(x) and x>0 for x in (ts,price,size)) or side not in ("buy","sell"):
        raise ValueError("Invalid trade")
    return dict(symbol=venue+":"+symbol.replace("_",""),id=str(identifier),ts=ts,price=price,size=size,aggressor=side)

def binance_trade(message):
    x=message.get("data",message)
    if x.get("e")!="aggTrade": return None
    return trade("BINANCE",x["s"],x["a"],x["T"]/1000,x["p"],x["q"],"sell" if x["m"] else "buy")

MEXC_SIZES={}

def mexc_trades(message):
    if message.get("channel")!="push.deal": return []
    rows=message["data"]
    if isinstance(rows,dict): rows=[rows]
    return [trade("MEXC",message["symbol"],x.get("id",str(x["t"])+":"+str(x["p"])+":"+str(x["v"])),x["t"]/1000,x["p"],float(x["v"])*MEXC_SIZES.get(message["symbol"],1),{1:"buy",2:"sell"}[x["T"]]) for x in rows]

async def discover(venue):
    async with httpx.AsyncClient(timeout=15) as c:
        if venue=="BINANCE":
            r=await c.get("https://fapi.binance.com/fapi/v1/exchangeInfo")
            r.raise_for_status()
            return sorted(x["symbol"] for x in r.json()["symbols"] if x["contractType"]=="PERPETUAL" and x["quoteAsset"]=="USDT" and x["status"]=="TRADING")
        if venue=="MEXC":
            r=await c.get("https://api.mexc.com/api/v1/contract/detail")
            r.raise_for_status()
            rows=[x for x in r.json()["data"] if x["symbol"].endswith("_USDT") and x["state"]==0 and float(x.get("contractSize",0))>0]
            MEXC_SIZES.update({x["symbol"]:float(x["contractSize"]) for x in rows})
            return sorted(x["symbol"] for x in rows)
        raise ValueError("Unknown venue")

FRAMES={60:"1m",300:"5m",900:"15m",3600:"1h",14400:"4h",86400:"1d"}
MEXC_FRAMES={60:"Min1",300:"Min5",900:"Min15",3600:"Min60",14400:"Hour4",86400:"Day1"}

def valid_candles(rows,frame,end):
    result={}
    for row in rows:
        t,o,h,l,c,v=map(float,row)
        if all(math.isfinite(x) for x in (t,o,h,l,c,v)) and t>=0 and t%frame==0 and t+frame<=end and 0<l<=min(o,c)<=max(o,c)<=h and v>=0:
            result[t]=(t,o,h,l,c,v)
    return [result[t] for t in sorted(result)]

async def candles(client,venue,symbol,frame,end):
    if venue=="BINANCE":
        r=await client.get("https://fapi.binance.com/fapi/v1/klines",params={"symbol":symbol,"interval":FRAMES[frame],"endTime":int(end*1000)-1,"limit":256})
        r.raise_for_status()
        rows=[(x[0]/1000,*x[1:6]) for x in r.json()]
    elif venue=="MEXC":
        r=await client.get("https://api.mexc.com/api/v1/contract/kline/"+symbol,params={"interval":MEXC_FRAMES[frame],"start":int(end-256*frame),"end":int(end)})
        r.raise_for_status()
        payload=r.json()
        if not payload.get("success"): raise ValueError("MEXC candle request failed")
        x=payload["data"]
        rows=((t,o,h,l,c,float(v)*MEXC_SIZES[symbol]) for t,o,h,l,c,v in zip(*(x[k] for k in ("time","open","high","low","close","vol"))))
    else: raise ValueError("Unknown venue")
    return valid_candles(rows,frame,end)

import asyncio
import json
import logging
import time
from websockets.asyncio.client import connect

async def probe(venue):
    universe=await discover(venue)
    if not universe: raise RuntimeError("Empty market universe")
    symbol="BTCUSDT" if venue=="BINANCE" else "BTC_USDT"
    url="wss://fstream.binance.com/market/ws/btcusdt@aggTrade" if venue=="BINANCE" else "wss://contract.mexc.com/edge"
    async with connect(url,open_timeout=10) as ws:
        if venue=="MEXC":
            await ws.send(json.dumps({"method":"sub.deal","param":{"symbol":symbol}}))
        async with asyncio.timeout(25):
            while True:
                msg=json.loads(await ws.recv())
                trades=[binance_trade(msg)] if venue=="BINANCE" else mexc_trades(msg)
                if any(t and abs(time.time()-t["ts"])<30 for t in trades): break
    async with httpx.AsyncClient(timeout=15) as client:
        end=int(time.time()//60)*60
        bars=await candles(client,venue,symbol,60,end)
        if len(bars)<26 or bars[-1][0]!=end-60 or any(b[0]-a[0]!=60 for a,b in zip(bars,bars[1:])):
            raise RuntimeError("Insufficient contiguous candle coverage")
    return len(universe),len(bars)

async def shadow():
    while True:
        for venue in ("BINANCE","MEXC"):
            try:
                markets,bars=await probe(venue)
                logging.info("SHADOW FEED | selected=%s markets=%d candles=%d",venue,markets,bars)
                break
            except Exception as exc:
                logging.warning("SHADOW FEED | unavailable=%s reason=%s",venue,str(exc))
        else:
            logging.error("SHADOW FEED | no healthy provider")
        await asyncio.sleep(60)

BINANCE_PUBLISH = """
local old=redis.call('GET',KEYS[1])
if old and tonumber(old)>=tonumber(ARGV[1]) then return 0 end
if old and tonumber(ARGV[1])>tonumber(old)+1 then
  redis.call('HSET','shortedge:price_gaps',KEYS[1],old..':'..ARGV[1])
end
local primary_id=redis.call('XADD',KEYS[2],'*',unpack(ARGV,2))
redis.call('SET',KEYS[1],ARGV[1])
if #KEYS==4 then
  local fields={unpack(ARGV,2)}
  table.insert(fields,'primary_stream');table.insert(fields,KEYS[2])
  table.insert(fields,'primary_event_id');table.insert(fields,primary_id)
  local shadow=redis.pcall('XADD',KEYS[3],'MAXLEN','~',100000,'*',unpack(fields))
  if type(shadow)=='table' and shadow.err then redis.pcall('INCR',KEYS[4]) end
end
return 1
"""

MAX_GAP_RECOVERY_TICKS=2000
# Preserve the previous long-run budget of one REST page per two seconds,
# but permit a small bounded burst when several symbols reconnect together.
GAP_BUDGET_KEY="shortedge:binance_gap_page_budget:v3"
GAP_PAGE_BUDGET="""
local stamp=redis.call('TIME')
local now=tonumber(stamp[1])+tonumber(stamp[2])/1000000
local saved=redis.call('HMGET',KEYS[1],'tokens','reserved','at')
local at=tonumber(saved[3]) or now
local elapsed=math.max(0,now-at)
local tokens=math.min(2,(tonumber(saved[1]) or 2)+elapsed*0.25)
local reserved=math.min(2,(tonumber(saved[2]) or 2)+elapsed*0.25)
local cost=tonumber(ARGV[1])
local priority=ARGV[2]=='1'
local allowed=0
if cost>=1 and cost<=2 then
    if priority and reserved>=cost then
        reserved=reserved-cost
        allowed=1
    elseif tokens>=cost then
        tokens=tokens-cost
        allowed=1
    elseif priority and tokens+reserved>=cost then
        tokens=tokens-(cost-reserved)
        reserved=0
        allowed=1
    end
end
redis.call('HSET',KEYS[1],'tokens',tokens,'reserved',reserved,'at',math.max(at,now))
redis.call('EXPIRE',KEYS[1],60)
return allowed
"""

def gap_page_cost(previous,current):
    missing=current-previous-1
    return (missing+999)//1000 if 1<=missing<=MAX_GAP_RECOVERY_TICKS else 0

async def reserve_gap_pages(bus,previous,current,exposed=False):
    cost=gap_page_cost(previous,current)
    if not cost:return False
    return bool(await bus.eval(GAP_PAGE_BUDGET,1,GAP_BUDGET_KEY,cost,"1" if exposed else "0"))

async def recover_binance_gap(client,symbol,previous,next_id):
    """All-or-nothing contiguous aggregate-ID repair, with a total time budget."""
    count=next_id-previous-1
    if not 1<=count<=MAX_GAP_RECOVERY_TICKS:return []
    result=[]
    async with asyncio.timeout(2):
        for start in range(previous+1,next_id,1000):
            size=min(1000,next_id-start)
            response=await client.get("https://fapi.binance.com/fapi/v1/aggTrades",params={"symbol":symbol,"fromId":start,"limit":size})
            response.raise_for_status()
            payload=response.json()
            if not isinstance(payload,list) or [int(x["a"]) for x in payload]!=list(range(start,start+size)):
                return []
            for x in payload:
                row=trade("BINANCE",symbol,x["a"],x["T"]/1000,x["p"],x["q"],"sell" if x["m"] else "buy")
                row["recovered"]="1"
                row["collector_received_ts"]=time.time()
                result.append(row)
    if any(a["ts"]>b["ts"] for a,b in zip(result,result[1:])):return []
    return result

async def group_publish_loop(queue,flush,batch_size=512,flush_interval=.05):
    """Single ordered publisher. WebSocket receipt is independent of Redis I/O."""
    while True:
        first=await queue.get()
        if first is None:return
        batch=[first]
        closing=False
        deadline=time.monotonic()+flush_interval
        while len(batch)<batch_size:
            remaining=deadline-time.monotonic()
            if remaining<=0:break
            try:
                item=queue.get_nowait()
            except asyncio.QueueEmpty:
                try:item=await asyncio.wait_for(queue.get(),remaining)
                except TimeoutError:break
            if item is None:
                closing=True
                break
            batch.append(item)
        await flush(batch)
        if closing:return

class PublishCursorCache:
    """Short-lived hints only. Redis Lua remains the authoritative dedup gate.

    Each socket owns its cache. A rejected publish invalidates its hint;
    gaps or expiry force an authoritative read. Never advance on an
    exception/uncertain delivery. Reconnect starts with an empty cache.
    """
    def __init__(self,ttl=2.):
        self.ttl=ttl
        self.values={}
        self.read_at={}
        self.reads=0
        self.hits=0
    async def cursors(self,bus,rows,now):
        first={}
        for row in rows:first.setdefault(row["symbol"],int(row["id"]))
        refresh=[]
        for symbol,identifier in first.items():
            old=self.values.get(symbol)
            if (symbol not in self.values or now-self.read_at.get(symbol,float("-inf"))>=self.ttl
                    or old is None or identifier>old+1 or identifier<=old):
                refresh.append(symbol)
            else:self.hits+=1
        if refresh:
            values=await bus.mget(["shortedge:trade_cursor:"+s for s in refresh])
            for symbol,value in zip(refresh,values):
                self.values[symbol]=int(value) if value is not None else None
                self.read_at[symbol]=now
            self.reads+=len(refresh)
        return {s:self.values.get(s) for s in first}
    def confirmed(self,rows,results):
        if len(rows)!=len(results):
            self.values.clear();self.read_at.clear()
            raise RuntimeError("Incomplete publish acknowledgement")
        for row,result in zip(rows,results):
            symbol=row["symbol"]
            if result==1:
                # Do not extend the last authoritative read deadline.
                self.values[symbol]=int(row["id"])
            else:
                self.values.pop(symbol,None)
                self.read_at.pop(symbol,None)

class BinanceMembership:
    """One in-flight request, subscribe before unsubscribe; ACK or reconnect."""
    def __init__(self,initial):
        self.active=set(initial)
        self.pending=None
        self.next_id=1
    async def sync(self,ws,desired,now):
        if self.pending:
            if now-self.pending[3]>10:raise RuntimeError("Binance subscription ACK timeout")
            return
        desired=set(desired)
        added=desired-self.active
        removed=self.active-desired
        method,changed=("SUBSCRIBE",added) if added else ("UNSUBSCRIBE",removed)
        if not changed:return
        identifier=self.next_id;self.next_id+=1
        await ws.send(json.dumps({"method":method,"params":[x.lower()+"@aggTrade" for x in sorted(changed)],"id":identifier}))
        self.pending=(identifier,method,changed,now)
    def acknowledge(self,msg):
        if not self.pending or msg.get("id")!=self.pending[0]:return False
        _,method,changed,_=self.pending
        if "result" not in msg or msg["result"] is not None or "code" in msg:
            raise RuntimeError("Binance subscription update rejected")
        if method=="SUBSCRIBE":self.active.update(changed)
        else:self.active.difference_update(changed)
        self.pending=None
        logging.info("BINANCE MEMBERSHIP ACK | method=%s changed=%d subscribed=%d",method,len(changed),len(self.active))
        return True

async def collect_group(venue,group,bus,entry_watchdog=None):
    url=("wss://fstream.binance.com/market/stream?streams="+"/".join(s.lower()+"@aggTrade" for s in group)) if venue=="BINANCE" else "wss://contract.mexc.com/edge"
    initial=list(group)
    async with connect(url,open_timeout=45,ping_interval=None,max_queue=256) as ws:
        membership=BinanceMembership(initial) if venue=="BINANCE" else None
        primary_coverage=getattr(bus,"primary_binance_coverage",None) if entry_watchdog is not None and venue=="BINANCE" else None
        coverage_token=object()
        if primary_coverage is not None:primary_coverage[coverage_token]=set(initial)
        if venue=="MEXC":
            for symbol in group:
                await ws.send(json.dumps({"method":"sub.deal","param":{"symbol":symbol}}))
                await asyncio.sleep(.05)
        last=time.monotonic()
        ping=last
        report=last
        received=0
        active=set()
        queue=asyncio.Queue(maxsize=4096)
        last_health=0.
        cursor_cache=PublishCursorCache()
        from execution_metrics import LatencyWindow
        publish_latency=LatencyWindow()
        async def flush(pending):
            nonlocal last_health
            if not pending: return
            publish=pending
            if venue=="BINANCE":
                cursor_started=time.monotonic()
                cursors=await cursor_cache.cursors(bus,pending,cursor_started)
                publish_latency.observe("cursor_read",(time.monotonic()-cursor_started)*1000)
                publish=[]
                repair_deadline=time.monotonic()+2.
                # Discover gaps first, then allocate repair attempts to open
                # positions before scanner-only markets. Publish in original order.
                gaps=[]
                for index,row in enumerate(pending):
                    symbol=row["symbol"];old=cursors[symbol];current=int(row["id"])
                    if old is not None and current>int(old)+1:gaps.append((index,symbol,int(old),current))
                    if old is None or current>int(old):cursors[symbol]=current
                exposed=set(getattr(bus,"exposure_symbols",()))
                repairs={}
                repair_attempts=0
                for index,symbol,old,current in sorted(gaps,key=lambda g:(g[1] not in exposed,g[0])):
                    recovered=[]
                    reason="too_large"
                    if gap_page_cost(old,current):
                        reason="batch_budget"
                        if repair_attempts<2 and time.monotonic()<repair_deadline:
                            repair_attempts+=1
                            reason="shared_page_budget"
                            recovery_started=time.monotonic()
                            try:
                                async with asyncio.timeout(max(.001,repair_deadline-time.monotonic())):
                                    if await reserve_gap_pages(bus,old,current,symbol in exposed):
                                        reason="incomplete_response"
                                        async with httpx.AsyncClient(timeout=2) as client:
                                            recovered=await recover_binance_gap(client,symbol.split(":",1)[1],old,current)
                            except Exception:
                                reason="recovery_failed_or_timed_out"
                                logging.warning("PRICE GAP RECOVERY FAILED | symbol=%s",symbol)
                            finally:
                                publish_latency.observe("gap_recovery",(time.monotonic()-recovery_started)*1000)
                    if recovered and recovered[-1]["ts"]<=pending[index]["ts"]:
                        repairs[index]=recovered
                        logging.info("PRICE GAP RECOVERED | symbol=%s ticks=%d exposed=%s",symbol,len(recovered),symbol in exposed)
                    else:
                        if recovered:reason="timestamp_order"
                        logging.warning("PRICE GAP UNRESOLVED | symbol=%s previous=%s next=%d reason=%s exposed=%s",symbol,old,current,reason,symbol in exposed)
                for index,row in enumerate(pending):
                    publish.extend(repairs.get(index,()))
                    publish.append(row)
            pipeline_started=time.monotonic()
            async with bus.pipeline(transaction=False) as pipe:
                from research_partition import publish_worker_count, live_stream_for_symbol
                shard_count=publish_worker_count()
                from paper_position_monitor import mirror_enabled,enqueue_tick,STREAM,MIRROR_ERRORS
                mirror=mirror_enabled()
                for row in publish:
                    stream=live_stream_for_symbol(row["symbol"],shard_count)
                    if venue=="BINANCE":
                        keys=["shortedge:trade_cursor:"+row["symbol"],stream]
                        if mirror:keys.extend((STREAM,MIRROR_ERRORS))
                        pipe.eval(BINANCE_PUBLISH,len(keys),*keys,row["id"],*sum(([k,str(v)] for k,v in row.items()),[]))
                    else:
                        enqueue_tick(pipe,stream,row,mirror)
                results=await pipe.execute()
            publish_latency.observe("redis_pipeline",(time.monotonic()-pipeline_started)*1000)
            if venue=="BINANCE":cursor_cache.confirmed(publish,results)
            if entry_watchdog is not None and any(result and row.get("recovered")!="1" and abs(time.time()-row["ts"])<=30 for row,result in zip(publish,results)):
                if entry_watchdog.published() and time.monotonic()-last_health>=10:
                    await bus.set("shortedge:entry_feed_health",json.dumps({"venue":venue,"published_at":time.time()}),ex=90)
                    last_health=time.monotonic()
            # No replay on uncertain Redis delivery: cursor recovery remains authoritative.
        publisher=asyncio.create_task(group_publish_loop(queue,flush))
        try:
            while True:
                if publisher.done():
                    publisher.result()
                    raise RuntimeError("Trade publisher stopped unexpectedly")
                if time.monotonic()-report>=30:
                    logging.info("LIVE GROUP | venue=%s subscribed=%d active=%d trades=%d publish_queue=%d",venue,len(group),len(active),received,queue.qsize())
                    logging.info("COLLECTOR PUBLISH STAGES | venue=%s cursor_reads=%d cursor_hits=%d timings=%s",venue,cursor_cache.reads,cursor_cache.hits,publish_latency.snapshot())
                    cursor_cache.reads=cursor_cache.hits=0
                    publish_latency.clear()
                    report=time.monotonic()
                    received=0
                    active.clear()
                if membership is not None:
                    await membership.sync(ws,group,time.monotonic())
                if time.monotonic()-last>60: raise RuntimeError("Trade feed stalled")
                if venue=="MEXC" and time.monotonic()-ping>15:
                    await ws.send(json.dumps({"method":"ping"}))
                    ping=time.monotonic()
                try: raw=await asyncio.wait_for(ws.recv(),.5)
                except TimeoutError: continue
                msg=json.loads(raw)
                if membership is not None and membership.acknowledge(msg):
                    if primary_coverage is not None:primary_coverage[coverage_token]=set(membership.active)
                    continue
                rows=[binance_trade(msg)] if venue=="BINANCE" else mexc_trades(msg)
                for row in rows:
                    if row and abs(time.time()-row["ts"])<30:
                        row["collector_received_ts"]=time.time()
                        try:queue.put_nowait(row)
                        except asyncio.QueueFull:
                            try:await asyncio.wait_for(queue.put(row),.25)
                            except TimeoutError:
                                logging.error("TRADE PUBLISH QUEUE FULL | venue=%s symbol=%s possible data gap",venue,row["symbol"])
                                raise RuntimeError("Trade publisher backlog exceeded bound")
                        last=time.monotonic()
                        received+=1
                        active.add(row["symbol"])
        finally:
            if primary_coverage is not None:primary_coverage.pop(coverage_token,None)
            if not publisher.done():
                try:
                    async with asyncio.timeout(5):
                        await queue.put(None)
                        await publisher
                except Exception:
                    logging.exception("TRADE BUFFER FLUSH FAILED | venue=%s buffered=%d possible data gap",venue,queue.qsize())
            if not publisher.done():
                publisher.cancel()
            results=await asyncio.gather(publisher,return_exceptions=True)
            if isinstance(results[0],BaseException) and not isinstance(results[0],asyncio.CancelledError):
                logging.error("TRADE PUBLISHER FAILED | venue=%s buffered=%d possible data gap error=%s",venue,queue.qsize(),type(results[0]).__name__)


def persist_candles(path,symbol,frame,rows,end):
    from candles import Candles
    store=Candles(path)
    try: return store.ingest(symbol,frame,rows,end)
    finally: store.close()

async def warm_venue(venue,universe,path):
    # One dedicated database writer; reuse its connection for the entire sweep.
    from concurrent.futures import ThreadPoolExecutor
    from candles import Candles
    queue=asyncio.Queue()
    # Interleave frames so a restart cannot starve the shorter timeframes.
    # Prioritize symbols with incomplete recent history after a restart.
    from candles import Candles
    def pending():
        # production() provisions the shared schema before starting warm tasks.
        store=Candles(path,initialize=False)
        try:
            tasks=[]
            now=time.time()
            # Prioritise short timeframes globally so a restart restores
            # entry indicator readiness quickly instead of warming one symbol
            # across all frames before moving to the next symbol.
            for frame in (60,300,900,3600,14400,86400):
                end=int(now//frame)*frame
                for symbol in universe:
                    rows=list(store.series(venue+":"+symbol.replace("_",""),frame,end-26*frame,end))
                    if len({int(row["ts"]) for row in rows})<26:
                        tasks.append((symbol,frame))
            return tasks
        finally:
            store.close()
    missing=await asyncio.to_thread(pending)
    priority=set(missing)
    for task in missing: queue.put_nowait(task)
    for frame in (60,300,900,3600,14400,86400):
        for symbol in universe:
            if (symbol,frame) not in priority: queue.put_nowait((symbol,frame))
    # Bounded concurrency: the previous global lock serialized all candle
    # requests, making recovery take hours across the shared universe.
    # Eight in-flight requests stays below exchange limits while allowing
    # short timeframes to catch up promptly.
    limiter=asyncio.Semaphore(8)
    loop=asyncio.get_running_loop()
    with ThreadPoolExecutor(max_workers=1) as writer:
        store=await loop.run_in_executor(writer,lambda:Candles(path,initialize=False))
        def ingest_with_reconnect(symbol,frame,rows,end):
            nonlocal store
            try:
                return store.ingest(symbol,frame,rows,end)
            except Exception:
                if not getattr(getattr(store.db,"conn",None),"broken",False):
                    raise
                store.close()
                store=Candles(path,initialize=False)
                return store.ingest(symbol,frame,rows,end)
        try:
            async with httpx.AsyncClient(timeout=15) as client:
                async def load():
                    while True:
                        try: symbol,frame=queue.get_nowait()
                        except asyncio.QueueEmpty: return
                        try:
                            async with limiter:
                                await asyncio.sleep(.05)
                                end=int(time.time()//frame)*frame
                                rows=await candles(client,venue,symbol,frame,end)
                            started=time.monotonic()
                            qualified_symbol=venue+":"+symbol.replace("_","")
                            inserted=await loop.run_in_executor(writer,ingest_with_reconnect,qualified_symbol,frame,rows,end)
                            if venue=="MEXC":
                                logging.info("BACKUP CANDLE RESULT | provider=MEXC symbol=%s frame=%s fetched=%d inserted=%d",symbol,frame,len(rows),inserted)
                            elif inserted:
                                logging.info("CANDLE WARMUP | venue=%s symbol=%s frame=%s inserted=%s",venue,symbol,frame,inserted)
                            elapsed=time.monotonic()-started
                            if elapsed>2: logging.warning("SLOW CANDLE WRITE | symbol=%s frame=%s seconds=%.2f",symbol,frame,elapsed)
                        except httpx.HTTPStatusError as exc:
                            logging.warning("WARMUP HTTP | status=%s symbol=%s",exc.response.status_code,symbol)
                            if exc.response.status_code in (418,429):
                                async with limiter: await asyncio.sleep(60)
                        except Exception:
                            logging.exception("WARMUP FAILED | %s %s",symbol,frame)
                        finally: queue.task_done()
                await asyncio.gather(*(load() for _ in range(4)))
        finally:
            await loop.run_in_executor(writer,store.close)

async def warm_loop(venue,universe,path):
    while True:
        await warm_venue(venue,list(universe),path)
        await asyncio.sleep(60)

async def provider_health(venue):
    failures=0
    while True:
        await asyncio.sleep(60)
        try:
            await probe(venue)
            failures=0
        except Exception as exc:
            failures+=1
            logging.warning("PROVIDER HEALTH | venue=%s failures=%d reason=%s",venue,failures,str(exc))
            if failures>=3: raise RuntimeError("Provider failed three health probes")

async def primary_recovery():
    while True:
        await asyncio.sleep(60)
        try: await probe("BINANCE")
        except Exception: continue
        logging.info("PRIMARY RECOVERED | switching to BINANCE")
        return

def exposed_symbols(path):
    from storage import connect
    db=connect(path)
    try:
        result={row[0] for row in db.execute("SELECT symbol FROM research_positions WHERE exit_ts IS NULL UNION SELECT symbol FROM paper_positions WHERE exit_ts IS NULL")}
        from assistant_queries import _exists
        if _exists(db,"native_paper_intents"):
            result.update(r[0] for r in db.execute("SELECT DISTINCT execution_symbol FROM native_paper_intents WHERE status=\'pending\' AND expires_ts>=?",(time.time(),)))
        return result
    finally: db.close()

async def monitor_group(venue,group,bus,entry_watchdog=None):
    await asyncio.sleep(0.5)
    while True:
        try: await collect_group(venue,group,bus,entry_watchdog)
        except Exception as exc:
            logging.warning("%s FEED RETRY | venue=%s reason=%s","ENTRY" if entry_watchdog else "EXIT",venue,str(exc))
            await asyncio.sleep(5)

def stable_subscription_groups(previous,desired,limit=50):
    """Keep unchanged sockets alive; only restart groups whose members leave.
    New members form separate groups, with a bounded fragmentation budget.
    """
    import math
    remaining=set(desired)
    groups=[]
    for old in sorted(previous):
        kept=tuple(s for s in old if s in remaining)
        if kept:
            groups.append(kept)
            remaining.difference_update(kept)
    additions=sorted(remaining)
    groups.extend(tuple(additions[i:i+limit]) for i in range(0,len(additions),limit))
    # Prevent a long-lived process accumulating unbounded tiny connections.
    max_groups=max(4,math.ceil(len(desired)/limit)+2)
    if len(groups)>max_groups:
        ordered=sorted(set(desired))
        groups=[tuple(ordered[i:i+limit]) for i in range(0,len(ordered),limit)]
    return set(groups)

async def exit_monitor(bus,path,exposure_cache=None):
    from stream import collect
    tasks={}
    binance_members=[]
    binance_task=asyncio.create_task(primary_subscription_loop("BINANCE",binance_members,bus,None))
    try:
        while True:
            try:
                if binance_task.done():binance_task.result();raise RuntimeError("Binance exit subscription supervisor stopped")
                exposed=await asyncio.to_thread(exposed_symbols,path)
                if exposure_cache is not None:
                    exposure_cache.clear();exposure_cache.update(exposed)
                active=await bus.get("shortedge:active_venue")
                if isinstance(active,bytes): active=active.decode()
                desired={}
                primary_covered=set().union(*getattr(bus,"primary_binance_coverage",{}).values())
                for symbol in exposed:
                    venue,raw=symbol.split(":",1) if ":" in symbol else ("BITUNIX",symbol)
                    if venue=="BINANCE" and hasattr(bus,"primary_binance_coverage"):
                        if raw in primary_covered:continue
                    elif venue==active:
                        eligible_raw=await bus.get("shortedge:eligible_symbols")
                        if eligible_raw and symbol in json.loads(eligible_raw): continue
                    if venue=="MEXC": raw=raw[:-4]+"_USDT"
                    desired.setdefault("BITUNIX_REFERENCE" if venue=="BITUNIX" and ":" in symbol else venue,[]).append(raw)
                from native_paper import enabled as native_enabled
                if native_enabled():
                    raw=await bus.get("shortedge:native_reference_symbols")
                    refs=json.loads(raw) if raw else []
                    desired.setdefault("BITUNIX_REFERENCE",[]).extend(refs)
                binance_members[:]=sorted(set(desired.pop("BINANCE",[])))
                for venue in set(tasks)|set(desired):
                    members=set(desired.get(venue,[]))
                    old=tasks.get(venue,{})
                    planned=stable_subscription_groups(old,members)
                    stopped=[t for group,t in old.items() if group not in planned or t.done()]
                    changed=bool(stopped or planned-set(old))
                    for t in stopped:t.cancel()
                    if stopped:await asyncio.gather(*stopped,return_exceptions=True)
                    retained={group:t for group,t in old.items() if group in planned and not t.done()}
                    new=planned-set(retained)
                    if venue=="MEXC" and new:await discover(venue)
                    for group in sorted(new):
                        coro=(collect(list(group),None,None,None,None,bus) if venue=="BITUNIX" else
                              collect(list(group),None,None,None,None,bus,reference_only=True) if venue=="BITUNIX_REFERENCE" else
                              monitor_group(venue,list(group),bus))
                        retained[group]=asyncio.create_task(coro)
                    if retained:tasks[venue]=retained
                    else:tasks.pop(venue,None)
                    if changed:logging.info("EXIT MONITOR | venue=%s markets=%d retained_groups=%d started_groups=%d stopped_groups=%d",venue,len(members),len(retained)-len(new),len(new),len(stopped))
            except Exception:
                logging.exception("EXIT MONITOR refresh failed")
            await asyncio.sleep(5)
    finally:
        workers=[binance_task,*[t for group in tasks.values() for t in group.values()]]
        for t in workers: t.cancel()
        await asyncio.gather(*workers,return_exceptions=True)

def stale_binance_marks(path,now):
    from storage import connect
    db=connect(path)
    try:
        return [(r[0],r[1]) for r in db.execute("""SELECT DISTINCT p.symbol,m.ts
            FROM research_positions p LEFT JOIN research_prices m ON m.symbol=p.symbol
            WHERE p.exit_ts IS NULL AND p.symbol LIKE ? AND (m.ts IS NULL OR m.ts<? OR m.ts>?)
            ORDER BY p.symbol""",("BINANCE:%",now-30,now))]
    finally:db.close()

def classify_latest_trade(cursor,latest_id,latest_ts,mark_ts,now):
    if not all(math.isfinite(t) for t in (latest_ts,now)) or latest_ts>now+2:
        return "invalid_exchange_time"
    if cursor is None:return "cursor_missing"
    if latest_id>int(cursor):return "exchange_ahead_of_publisher"
    if latest_id<int(cursor):return "rest_behind_publisher"
    if mark_ts is None or latest_ts>mark_ts+.001:return "publisher_ahead_of_ledger"
    return "quiet_market" if now-latest_ts>30 else "recent_exchange_trade"

async def stale_exit_probe(bus,path):
    """Read-only exchange cross-check for stale open-position marks.
    Never inject a ticker or retrospectively invent a fill. Share the general
    gap budget, leaving its reserved exposure capacity available for repairs.
    """
    attempted={}
    async with httpx.AsyncClient(timeout=3) as client:
        while True:
            try:
                now=time.time()
                marks=await asyncio.to_thread(stale_binance_marks,path,now)
                attempted={s:t for s,t in attempted.items() if s in {x[0] for x in marks}}
                due=sorted((x for x in marks if now-attempted.get(x[0],0)>=60),
                           key=lambda x:(attempted.get(x[0],0),x[0]))
                if due and await reserve_gap_pages(bus,0,2):
                    symbol,mark_ts=due[0];attempted[symbol]=now
                    response=await client.get("https://fapi.binance.com/fapi/v1/aggTrades",params={"symbol":symbol.split(":",1)[1],"limit":1})
                    response.raise_for_status()
                    data=response.json()
                    if not isinstance(data,list) or len(data)!=1:raise ValueError("Unexpected aggregate trade response")
                    latest=data[0];latest_id=int(latest["a"]);latest_ts=float(latest["T"])/1000
                    cursor=await bus.get("shortedge:trade_cursor:"+symbol)
                    status=classify_latest_trade(cursor,latest_id,latest_ts,mark_ts,time.time())
                    logging.info("STALE EXIT PROBE | symbol=%s status=%s exchange_age_s=%.2f cursor=%s latest_id=%d",symbol,status,time.time()-latest_ts,cursor,latest_id)
            except asyncio.CancelledError:raise
            except Exception as exc:logging.warning("STALE EXIT PROBE FAILED | type=%s",type(exc).__name__)
            await asyncio.sleep(10)

async def bitunix_universe():
    async with httpx.AsyncClient(timeout=15) as client:
        response=await client.get("https://fapi.bitunix.com/api/v1/futures/market/trading_pairs")
        response.raise_for_status()
        payload=response.json()
        if str(payload.get("code"))!="0" or not isinstance(payload.get("data"),list):
            raise RuntimeError("Bitunix contract discovery failed")
        symbols={x["symbol"] for x in payload["data"] if x.get("symbol","").endswith("USDT") and x.get("symbolStatus")=="OPEN"}
        if not symbols: raise RuntimeError("No confirmed open Bitunix contracts")
        return symbols

def bitunix_change_pct(row):
    """Calculate percentage points from documented Bitunix ticker fields."""
    opened=float(row["open"])
    last=float(row["lastPrice"])
    if not all(math.isfinite(x) and x>0 for x in (opened,last)):
        raise ValueError("Invalid ticker prices")
    change=(last/opened-1)*100
    if not math.isfinite(change):
        raise ValueError("Invalid ticker change")
    return change

def bitunix_radar_snapshot(rows,eligible,now):
    """Whole-market discovery, independent of the restricted execution universe."""
    valid={};conflicted=set()
    for row in rows:
        try:
            symbol=row["symbol"].replace("_","")
            if symbol not in eligible or symbol in conflicted:continue
            change=bitunix_change_pct(row)
            value={"symbol":symbol,"change_pct":change,"last":float(row["lastPrice"])}
            if symbol in valid and valid[symbol]!=value:
                valid.pop(symbol);conflicted.add(symbol);continue
            valid[symbol]=value
        except (KeyError,TypeError,ValueError,OverflowError,AttributeError):continue
    ranked=sorted(valid.values(),key=lambda x:(-x["change_pct"],x["symbol"]))
    return {"as_of":now,"eligible":len(eligible),"covered":len(ranked),"missing":sorted(eligible-set(valid)),
            "gainers":[x for x in ranked if x["change_pct"]>0],
            "losers":[x for x in reversed(ranked) if x["change_pct"]<0],
            "flat":[x for x in ranked if x["change_pct"]==0],
            "note":"24h public ticker radar; not executable quotes or strategy admission"}

async def bitunix_radar_loop(bus):
    """Poll all Bitunix contracts without changing scanner membership or orders."""
    async with httpx.AsyncClient(timeout=12) as client:
        while True:
            try:
                eligible=await bitunix_universe()
                response=await client.get("https://fapi.bitunix.com/api/v1/futures/market/tickers")
                response.raise_for_status()
                payload=response.json()
                if str(payload.get("code"))!="0" or not isinstance(payload.get("data"),list):
                    raise ValueError("Bitunix ticker payload")
                radar=bitunix_radar_snapshot(payload["data"],eligible,time.time())
                if not radar["covered"]:raise ValueError("Empty qualified radar")
                await bus.set("shortedge:bitunix_full_radar",json.dumps(radar),ex=90)
                logging.info("BITUNIX FULL RADAR | covered=%d eligible=%d gainers=%d losers=%d missing=%d",radar["covered"],radar["eligible"],len(radar["gainers"]),len(radar["losers"]),len(radar["missing"]))
            except asyncio.CancelledError:raise
            except Exception:
                logging.warning("BITUNIX FULL RADAR unavailable",exc_info=True)
            await asyncio.sleep(30)

async def top_bitunix_universe(limit=25):
    """Return the top Bitunix USDT perpetual gainers by 24h percentage change."""
    async with httpx.AsyncClient(timeout=15) as client:
        response=await client.get("https://fapi.bitunix.com/api/v1/futures/market/tickers")
        response.raise_for_status()
        payload=response.json()
        rows=payload.get("data") if isinstance(payload,dict) else None
        if str(payload.get("code"))!="0" or not isinstance(rows,list): raise RuntimeError("Bitunix ticker ranking failed")
        eligible=await bitunix_universe()
        ranked=[]
        for row in rows:
            symbol=str(row.get("symbol","")).replace("_","")
            if symbol not in eligible: continue
            try:
                pct=bitunix_change_pct(row)
            except (KeyError,TypeError,ValueError,OverflowError): continue
            ranked.append((pct,symbol))
        ranked.sort(key=lambda x:(-x[0],x[1]))
        result=[symbol for _,symbol in ranked[:limit]]
        if not result: raise RuntimeError("No ranked Bitunix gainers")
        return set(result)

def intersect_universe(venue,universe,eligible):
    return sorted(s for s in universe if s.replace("_","") in eligible)

async def pump_watch_universe(path, eligible):
    """Return live-feed symbols for all current 100%+ Bitunix pump candidates."""
    from research_pump_swing import scan_candidates
    rows=await asyncio.to_thread(scan_candidates,path,persist=False,eligible_symbols=eligible)
    watched=set()
    for row in rows:
        if float(row.get("gain_pct",0)) < 100:
            continue
        if row.get("phase") == "missed_top":
            continue
        raw=str(row.get("symbol","")).split(":",1)[-1].replace("_","")
        if raw in eligible:
            watched.add(raw)
    return watched

def rank_markets(rows,venue,universe):
    allowed={s.replace("_","") for s in universe}
    valid=[]
    for row in rows:
        try:
            symbol=row["symbol"].replace("_","")
            change=float(row["priceChangePercent"] if venue=="BINANCE" else row["riseFallRate"])* (1 if venue=="BINANCE" else 100)
            volume=float(row["quoteVolume"] if venue=="BINANCE" else row["amount24"])
            if symbol in allowed and math.isfinite(change) and math.isfinite(volume) and volume>=0:
                valid.append((venue+":"+symbol,change,volume))
        except (KeyError,ValueError,TypeError): continue
    if len({x[0] for x in valid})!=len(allowed): raise RuntimeError("Incomplete market ranking")
    return {"gainers":[x[0] for x in sorted(valid,key=lambda x:(-x[1],x[0])) if x[1]>0],"losers":[x[0] for x in sorted(valid,key=lambda x:(x[1],x[0])) if x[1]<0],"volume":[x[0] for x in sorted(valid,key=lambda x:(-x[2],x[0]))]}

async def ranking_loop(venue,universe,bus,path):
    while True:
        try:
            async with httpx.AsyncClient(timeout=15) as client:
                response=await client.get("https://fapi.binance.com/fapi/v1/ticker/24hr" if venue=="BINANCE" else "https://api.mexc.com/api/v1/contract/ticker")
                response.raise_for_status()
                payload=response.json()
                ranks=rank_markets(payload if venue=="BINANCE" else payload["data"],venue,universe)
                from research_pump_swing import scan_candidates, market_payload
                # Pump candidates must be drawn from Bitunix's current top-25
                # daily gainers, never the full legacy candle archive.
                bitunix_contracts=await bitunix_universe()
                pump_rows=await asyncio.to_thread(scan_candidates,path,eligible_symbols=bitunix_contracts)
                pump_data=market_payload(pump_rows)
                ranks.update(pump_data)
                active_pumps=[row for row in pump_rows if row.get("phase") in ("top_confirmed","slowing")]
                logging.info("PUMP RANKING | candidates=%d active=%d symbols=%s phases=%s",
                             len(pump_rows),len(active_pumps),
                             ",".join(sorted({str(row.get("symbol","")).split(":",1)[-1] for row in active_pumps})[:20]),
                             ",".join(sorted({str(row.get("phase")) for row in active_pumps})))
                await bus.set("shortedge:market_ranks",json.dumps(ranks),ex=90)
        except Exception:
            await bus.delete("shortedge:market_ranks")
            logging.exception("Market rankings unavailable")
        await asyncio.sleep(30)

def radar_admissions(radar,eligible,base,now,extra_limit):
    """Opt-in bounded discovery expansion; require a complete fresh radar.
    Always keep the baseline gainers and pump candidates. Balance extra
    candidates between rising and falling markets; do not alter signals.
    """
    result=set(base)
    if extra_limit<=0 or not isinstance(radar,dict):return result
    try:
        if not 0<=now-float(radar["as_of"])<=90 or radar["covered"]!=len(eligible) or radar["eligible"]!=len(eligible) or radar["missing"]:
            return result
        lists=[[row["symbol"] for row in radar[k] if row["symbol"] in eligible and row["symbol"] not in result] for k in ("losers","gainers")]
    except (ValueError,TypeError,KeyError):return result
    added=0
    for i in range(max(map(len,lists),default=0)):
        for rows in lists:
            if i<len(rows) and rows[i] not in result:
                result.add(rows[i]);added+=1
                if added>=extra_limit:return result
    return result

async def expanded_universe(bus,eligible,base):
    import os
    limit=max(0,min(100,int(os.getenv("BITUNIX_RADAR_EXTRA_MARKETS","0"))))
    if not limit:return set(base)
    try:
        raw=await bus.get("shortedge:bitunix_full_radar")
        return radar_admissions(json.loads(raw) if raw else None,eligible,base,time.time(),limit)
    except (TypeError,ValueError):return set(base)

class UniverseChanged(RuntimeError):
    """Expected membership rotation, not a venue outage."""

def membership_slots(existing,desired,limit=50):
    """Retain symbols in their existing slots; fill free space without moving them."""
    remaining=set(desired)
    slots=[]
    for group in existing:
        kept=[symbol for symbol in group if symbol in remaining]
        slots.append(kept)
        remaining.difference_update(kept)
    additions=sorted(remaining)
    for group in slots:
        take=min(limit-len(group),len(additions))
        group.extend(additions[:take]);del additions[:take]
    slots.extend(additions[i:i+limit] for i in range(0,len(additions),limit))
    return slots

async def primary_subscription_loop(venue,universe,bus,watchdog,exposures=None):
    """Update Binance socket memberships in place; no routine session teardown."""
    from entry_feed_health import cancel_tasks
    groups=[]
    try:
        while True:
            # Keep already-subscribed exposures until the position closes.
            desired=set(universe)
            if exposures is not None:
                exposed=exposures()
                desired.update(s for group,_ in groups for s in group if "BINANCE:"+s in exposed)
            planned=membership_slots([group for group,_ in groups],desired)
            for i,wanted in enumerate(planned):
                if i<len(groups):
                    group,task=groups[i]
                    if not wanted:
                        # Retire only empty sockets, not sockets with remaining markets.
                        if task is not None:
                            if not await cancel_tasks([task],timeout=10):raise RuntimeError("Empty group teardown timed out")
                            groups[i]=(group,None)
                        group[:]=[]
                        continue
                    if group!=wanted:
                        logging.info("%s LIVE MEMBERSHIP | slot=%d added=%d removed=%d","PRIMARY" if watchdog is not None else "EXIT",i,len(set(wanted)-set(group)),len(set(group)-set(wanted)))
                        group[:]=wanted
                    if task is None or task.done():
                        if task is not None and not task.cancelled():task.exception()
                        groups[i]=(group,asyncio.create_task(monitor_group(venue,group,bus,watchdog)))
                elif wanted:
                    group=list(wanted)
                    groups.append((group,asyncio.create_task(monitor_group(venue,group,bus,watchdog))))
                    logging.info("%s SOCKET START | slot=%d markets=%d","PRIMARY" if watchdog is not None else "EXIT",i,len(group))
            while groups and groups[-1][1] is None:groups.pop()
            await asyncio.sleep(.5)
    finally:
        if not await cancel_tasks([t for _,t in groups if t is not None],timeout=10):
            logging.critical("Primary group shutdown timed out")
            import os
            os._exit(1)

async def universe_refresh(venue,universe,bus,path,incremental=False,backup_universe=None):
    while True:
        await asyncio.sleep(300)
        eligible=await bitunix_universe()
        top25=await top_bitunix_universe()
        pump_watch=await pump_watch_universe(path,eligible)
        selected=await expanded_universe(bus,eligible,top25 | pump_watch)
        current=intersect_universe(venue,await discover(venue),selected)
        if not current:raise RuntimeError("No shared Bitunix contracts")
        if current!=universe:
            if not incremental:
                await bus.delete("shortedge:eligible_symbols")
                raise UniverseChanged("Tradable universe changed; rebuilding subscriptions")
            before=set(universe)
            if backup_universe is not None:
                backup_universe[:]=intersect_universe("MEXC",await discover("MEXC"),{s.replace("_","") for s in current})
            # Existing Binance sockets reconcile their memberships in place.
            universe[:]=current
            logging.info("FEED INCREMENTAL MEMBERSHIP | venue=%s added=%d removed=%d retained=%d",venue,len(set(current)-before),len(before-set(current)),len(before&set(current)))
        await bus.set("shortedge:eligible_symbols",json.dumps([venue+":"+s.replace("_","") for s in current]),ex=420)
        from native_paper import enabled as native_enabled
        if native_enabled():await bus.set("shortedge:native_reference_symbols",json.dumps(sorted(set(pump_watch)|{s.replace("_","") for s in current})),ex=420)

async def bitunix_reference_group(symbols,bus):
    from stream import collect
    await collect(symbols,None,None,None,None,bus,reference_only=True)

async def production():
    import os
    from redis.asyncio import Redis
    import uuid
    from entry_feed_health import EntryWatchdog,cancel_tasks,entry_health_loop,EntrySessionBus,EntryOwnershipLost
    bus=EntrySessionBus(Redis.from_url(os.environ["REDIS_URL"]),uuid.uuid4().hex)
    await bus.claim()
    watchdog=EntryWatchdog()
    watchdog.start()
    # Session claim already cleared entry metadata atomically.
    from candles import Candles
    cleanup=Candles(os.environ["DATABASE_URL"])
    try: logging.info("CANDLE RETENTION | removed=%s",cleanup.prune_old(time.time()))
    finally: cleanup.close()
    exposure_cache=await asyncio.to_thread(exposed_symbols,os.environ["DATABASE_URL"])
    bus.exposure_symbols=exposure_cache
    bus.primary_binance_coverage={}
    exits=asyncio.create_task(exit_monitor(bus,os.environ["DATABASE_URL"],exposure_cache))
    from research_liquidity import run as sample_books
    liquidity=asyncio.create_task(sample_books(bus,os.environ["DATABASE_URL"]))
    from native_paper import enabled as native_enabled,contract_loop,candle_loop
    native_tasks=[asyncio.create_task(contract_loop(bus,os.environ["DATABASE_URL"])),asyncio.create_task(candle_loop(os.environ["DATABASE_URL"]))] if native_enabled() else []
    native_tasks.append(asyncio.create_task(bitunix_radar_loop(bus)))
    native_tasks.append(asyncio.create_task(stale_exit_probe(bus,os.environ["DATABASE_URL"])))
    if native_enabled():
        from native_mark_evidence import run as observe_marks
        native_tasks.append(asyncio.create_task(observe_marks(bus,os.environ["DATABASE_URL"])))
        from native_funding_evidence import run as observe_settlements
        native_tasks.append(asyncio.create_task(observe_settlements(bus,os.environ["DATABASE_URL"])))
    backup_tasks=[]
    preferred="BINANCE"
    try:
        while True:
            # Membership rotations retry the healthy venue instead of
            # needlessly forcing a cross-exchange failover.
            venue_order=(preferred,"MEXC" if preferred=="BINANCE" else "BINANCE")
            retry_same=False
            for venue in venue_order:
                if not await bus.owns_entry():return
                tasks=[]
                watchdog.last_tick=None
                watchdog.arm("subscription_startup",180)
                try:
                    await probe(venue)
                    bitunix_eligible=await bitunix_universe()
                    top25=await top_bitunix_universe()
                    pump_watch=await pump_watch_universe(os.environ["DATABASE_URL"],bitunix_eligible)
                    selected=await expanded_universe(bus,bitunix_eligible,top25 | pump_watch)
                    universe=intersect_universe(venue,await discover(venue),selected)
                    if not universe: raise RuntimeError("No shared Bitunix contracts")
                    await bus.set("shortedge:eligible_symbols",json.dumps([venue+":"+s.replace("_","") for s in universe]),ex=420)
                    await bus.set("shortedge:active_venue",venue)
                    incremental=(os.getenv("RESEARCH_INCREMENTAL_PRIMARY","true").lower()=="true" and native_enabled() and venue=="BINANCE")
                    backup_universe=[]
                    tasks.append(asyncio.create_task(universe_refresh(venue,universe,bus,os.environ["DATABASE_URL"],incremental=incremental,backup_universe=backup_universe if incremental else None)))
                    tasks.append(asyncio.create_task(ranking_loop(venue,universe,bus,os.environ["DATABASE_URL"])))
                    tasks.append(asyncio.create_task(entry_health_loop(bus,venue,watchdog)))
                    logging.info("ACTIVE FEED | venue=%s markets=%d",venue,len(universe))
                    # Pump-watch candidates must receive native Bitunix ticks even
                    # while Binance remains the primary candle provider.
                    reference_symbols=sorted(pump_watch)
                    if native_enabled() or os.getenv("BITUNIX_REFERENCE_ENABLED","false").lower()=="true":
                        reference_symbols=sorted(set(reference_symbols)|{s.replace("_","") for s in universe})
                    if native_enabled():
                        # One subscription owner for qualified Bitunix symbols,
                        # including open positions outside the scanner universe.
                        await bus.set("shortedge:native_reference_symbols",json.dumps(reference_symbols),ex=420)
                    else:
                        for i in range(0,len(reference_symbols),100):
                            tasks.append(asyncio.create_task(bitunix_reference_group(reference_symbols[i:i+100],bus)))
                            await asyncio.sleep(.5)
                    if reference_symbols:
                        logging.info("BITUNIX PUMP REFERENCE | markets=%d",len(reference_symbols))
                    if incremental:
                        tasks.append(asyncio.create_task(primary_subscription_loop(venue,universe,bus,watchdog,lambda:exposure_cache)))
                    else:
                        for i in range(0,len(universe),50):
                            tasks.append(asyncio.create_task(monitor_group(venue,universe[i:i+50],bus,watchdog)))
                            await asyncio.sleep(2)
                    tasks.append(asyncio.create_task(warm_loop(venue,universe,os.environ["DATABASE_URL"])))
                    # Keep a separate MEXC candle cache warm while Binance is
                    # primary; it is consulted only when Binance readiness fails.
                    if venue=="BINANCE":
                        try:
                            backup_universe[:]=intersect_universe("MEXC",await discover("MEXC"),{s.replace("_","") for s in universe})
                            if backup_tasks and not backup_tasks[-1].done():
                                if not await cancel_tasks(backup_tasks):
                                    logging.critical("BACKUP WARMER TEARDOWN TIMEOUT")
                                    os._exit(1)
                            backup_tasks.clear()
                            if not backup_tasks:
                                backup_tasks.append(asyncio.create_task(
                                    warm_loop("MEXC",backup_universe,os.environ["DATABASE_URL"])
                                ))
                                logging.info("BACKUP CANDLE FEED | provider=MEXC markets=%d",len(backup_universe))
                            else:
                                logging.info("BACKUP CANDLE FEED | provider=MEXC already_running=true")
                        except Exception:
                            logging.exception("BACKUP CANDLE FEED unavailable | provider=MEXC")
                    tasks.append(asyncio.create_task(provider_health(venue)))
                    if venue=="MEXC": tasks.append(asyncio.create_task(primary_recovery()))
                    done,_=await asyncio.wait(tasks,return_when=asyncio.FIRST_COMPLETED)
                    for task in done: task.result()
                except EntryOwnershipLost:
                    logging.info("ENTRY SESSION SUPERSEDED | venue=%s",venue)
                    return
                except UniverseChanged as exc:
                    preferred=venue
                    retry_same=True
                    logging.info("FEED MEMBERSHIP ROTATION | venue=%s reason=%s",venue,str(exc))
                except Exception as exc:
                    preferred="BINANCE"
                    logging.warning("FEED FAILED | venue=%s reason=%s",venue,str(exc))
                finally:
                    watchdog.arm("subscription_teardown",45)
                    await bus.clear_entry()
                    if not await cancel_tasks(tasks):
                        logging.critical("ENTRY TEARDOWN TIMEOUT | venue=%s; restarting collector",venue)
                        os._exit(1)
                    watchdog.arm("between_sessions",180)
                if retry_same:break
            await asyncio.sleep(.5 if retry_same else 10)
    finally:
        watchdog.arm("shutdown",45)
        if not await cancel_tasks([exits,liquidity,*native_tasks,*backup_tasks]): os._exit(1)
        await bus.clear_entry()
        watchdog.stopped.set()
        await bus.aclose()

if __name__=="__main__":
    from logging_setup import configure
    configure()
    import os
    asyncio.run(production() if os.getenv("NEW_FEED_ENABLED")=="true" else shadow())
