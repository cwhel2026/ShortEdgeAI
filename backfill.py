"""Single-instance public candle downloader; no trading credentials required."""
import os
import time
import logging
import httpx
from candles import Candles

BASE="https://fapi.bitunix.com/api/v1/futures/market/"
FRAMES={60:"1m",300:"5m",900:"15m",1800:"30m",3600:"1h",14400:"4h",86400:"1d"}

def request(client,endpoint,params=None):
    for attempt in range(5):
        time.sleep(.25)
        try:
            response=client.get(BASE+endpoint,params=params)
            response.raise_for_status()
            payload=response.json()
            if str(payload.get("code"))!="0": raise ValueError("Exchange error: "+str(payload.get("code")))
            if not isinstance(payload.get("data"),list): raise ValueError("Invalid response")
            return payload["data"]
        except (httpx.HTTPError,ValueError):
            if attempt==4: raise
            time.sleep(2**attempt)

def page(client,symbol,frame,end):
    data=request(client,"kline",{"symbol":symbol,"interval":FRAMES[frame],"endTime":int(end*1000),"limit":200,"type":"LAST_PRICE"})
    rows=[]
    for x in data:
        ts=int(x["time"])/1000
        if ts>=end: raise ValueError("Nonexclusive candle boundary")
        rows.append((ts,x["open"],x["high"],x["low"],x["close"],x["baseVol"]))
    return rows

def sync(store,client,symbol,frame,days,now,pages=10):
    end=int(now//frame)*frame
    target=end-days*86400
    inserted=store.ingest(symbol,frame,page(client,symbol,frame,end),now)
    # Repair internal holes before extending old history, with bounded calls.
    for lo,hi in store.gaps(symbol,frame,target,end,limit=pages):
        inserted+=store.ingest(symbol,frame,page(client,symbol,frame,hi),now)
    bounds=store.db.execute("SELECT min(ts),max(ts) FROM historical_candles WHERE symbol=? AND frame=?",(symbol,frame)).fetchone()
    cursor=bounds[0]
    if cursor is None: return
    for _ in range(pages):
        if cursor<=target: break
        rows=page(client,symbol,frame,cursor)
        if not rows: break
        inserted+=store.ingest(symbol,frame,rows,now)
        cursor=min(x[0] for x in rows)
    with store.db:
        store.db.execute("INSERT INTO candle_progress VALUES(?,?,?,?) ON CONFLICT(symbol,frame) DO UPDATE SET updated=excluded.updated,status=excluded.status",(symbol,frame,now,'scanned'))
    logging.info("BACKFILL | symbol=%s | frame=%s | inserted=%d | oldest=%s",symbol,frame,inserted,cursor)

def main():
    path=os.environ.get("DATABASE_URL") or os.environ.get("TRADE_DB","trades.sqlite")
    days=int(os.environ.get("BACKFILL_DAYS","90"))
    store=Candles(path)
    try:
        with httpx.Client(timeout=20) as client:
            while True:
                try:
                    symbols=sorted({x["symbol"] for x in request(client,"tickers") if x["symbol"].endswith("USDT")})
                    logging.info("Historical scan starting | markets=%d | target_days=%d",len(symbols),days)
                    for symbol in symbols:
                        for frame in FRAMES:
                            try: sync(store,client,symbol,frame,days,time.time(),pages=2)
                            except Exception: logging.exception("Backfill failed for %s %s",symbol,frame)
                except Exception: logging.exception("Universe discovery failed")
                time.sleep(300)
    finally: store.close()

if __name__=="__main__":
    logging.basicConfig(level=logging.INFO)
    main()
