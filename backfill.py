"""Single-instance public candle downloader; no trading credentials required."""
import os
import time
import logging
import httpx
from candles import Candles

BASE="https://fapi.bitunix.com/api/v1/futures/market/"
FRAMES={60:"1m",300:"5m",900:"15m",1800:"30m",3600:"1h",14400:"4h",86400:"1d"}

class UnsupportedMarket(Exception): pass

def request(client,endpoint,params=None):
    for attempt in range(5):
        time.sleep(.25)
        try:
            response=client.get(BASE+endpoint,params=params)
            response.raise_for_status()
            payload=response.json()
            if str(payload.get("code")) in {"20015","20001"}: raise UnsupportedMarket(str(payload.get("msg",payload["code"])))
            if str(payload.get("code"))!="0": raise ValueError("Exchange error: "+str(payload.get("code"))+" "+str(payload.get("msg","")))
            if not isinstance(payload.get("data"),list): raise ValueError("Invalid response")
            return payload["data"]
        except (httpx.HTTPError,ValueError):
            if attempt==4: raise
            time.sleep(2**attempt)

def page(client,symbol,frame,end,invalid_counts=None):
    data=request(client,"kline",{"symbol":symbol,"interval":FRAMES[frame],"endTime":int(end*1000),"limit":64,"type":"LAST_PRICE"})
    rows=[]
    for x in data:
        try:
            ts=int(x["time"])/1000
            values=tuple(float(x[k]) for k in ("open","high","low","close","baseVol"))
        except (KeyError,TypeError,ValueError,OverflowError):
            if invalid_counts is not None:
                key=(symbol,frame)
                invalid_counts[key]=invalid_counts.get(key,0)+1
            continue
        if ts>=end: continue
        o,h,l,close,v=values
        import math
        if not all(math.isfinite(a) for a in (ts,*values)) or ts<0 or ts%frame or min(o,h,l,close)<=0 or l>min(o,close) or h<max(o,close) or v<0:
            if invalid_counts is not None:
                key=(symbol,frame)
                invalid_counts[key]=invalid_counts.get(key,0)+1
                count=invalid_counts[key]
            continue
        rows.append((ts,*values))
    return rows

def sync(store,client,symbol,frame,days,now,pages=10,invalid_counts=None):
    end=int(now//frame)*frame
    target=end-days*86400
    inserted=store.ingest(symbol,frame,page(client,symbol,frame,end,invalid_counts),now)
    # Retry recent gaps using the same venue; never fabricate OHLCV.
    recent=list(store.series(symbol,frame,end-64*frame,end))
    present={int(row["ts"]) for row in recent}
    missing=[ts for ts in range(end-64*frame,end,frame) if ts not in present]
    if missing and recent:
        retry_end=min(end,missing[-1]+frame)
        recovered=store.ingest(symbol,frame,page(client,symbol,frame,retry_end,invalid_counts),now)
        inserted+=recovered
        logging.info("CANDLE GAP RETRY | symbol=%s frame=%s missing=%d inserted=%d",symbol,frame,len(missing),recovered)
    bounds=store.db.execute("SELECT min(ts),max(ts) FROM historical_candles WHERE symbol=? AND frame=?",(symbol,frame)).fetchone()
    cursor=bounds[0]
    if cursor is None: return
    for _ in range(pages):
        if cursor<=target: break
        rows=page(client,symbol,frame,cursor,invalid_counts)
        if not rows: break
        inserted+=store.ingest(symbol,frame,rows,now)
        cursor=min(x[0] for x in rows)
    invalid=invalid_counts.get((symbol,frame),0) if invalid_counts is not None else 0
    logging.info("BACKFILL | symbol=%s | frame=%s | inserted=%d | invalid=%d | oldest=%s",symbol,frame,inserted,invalid,cursor)

def main():
    path=os.environ.get("DATABASE_URL") or os.environ.get("TRADE_DB","trades.sqlite")
    days=int(os.environ.get("BACKFILL_DAYS","90"))
    pages=int(os.environ.get("BACKFILL_HISTORY_PAGES","0"))
    store=Candles(path)
    try:
        with httpx.Client(timeout=20) as client:
            while True:
                try:
                    symbols=sorted({x["symbol"] for x in request(client,"trading_pairs") if x["symbol"].endswith("USDT") and x.get("symbolStatus")=="OPEN"})
                    if not symbols: raise ValueError("No confirmed open Bitunix markets")
                    unsupported=set()
                    invalid_counts={}
                    logging.info("Candle warmup scan starting | markets=%d | target_days=%d",len(symbols),days)
                    for symbol in symbols:
                        for frame in (60,300,900,3600,14400,86400,1800):
                            if symbol in unsupported: continue
                            try: sync(store,client,symbol,frame,days,time.time(),pages=pages,invalid_counts=invalid_counts)
                            except UnsupportedMarket as exc:
                                unsupported.add(symbol)
                                logging.warning("Unsupported candle market | %s %s | %s",symbol,frame,exc)
                            except Exception:
                                logging.exception("Backfill failed for %s %s",symbol,frame)
                                if getattr(getattr(store.db,"conn",None),"broken",False):
                                    store.close()
                                    store=Candles(path)
                except Exception: logging.exception("Universe discovery failed")
                if invalid_counts:
                    logging.warning("BACKFILL INVALID SUMMARY | samples=%d series=%d",sum(invalid_counts.values()),len(invalid_counts))
                time.sleep(300)
    finally: store.close()

if __name__=="__main__":
    from logging_setup import configure
    configure()
    logging.getLogger("httpx").setLevel(logging.WARNING)
    main()
