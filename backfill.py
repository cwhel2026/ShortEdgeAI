"""Single-instance public candle downloader; no trading credentials required."""
import os
import time
import logging
import httpx
from collections import defaultdict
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

def page(client,symbol,frame,end,invalid_counts=None,quality_counts=None):
    data=request(client,"kline",{"symbol":symbol,"interval":FRAMES[frame],"endTime":int(end*1000),"limit":64,"type":"LAST_PRICE"})
    from native_paper import parse_chart_candles
    rows,rejected,_=parse_chart_candles({"code":0,"data":data},frame,end,quality_counts=quality_counts)
    invalid=sum(v for k,v in rejected.items() if k!="incomplete_or_future")
    if invalid_counts is not None and invalid:
        key=(symbol,frame)
        invalid_counts[key]=invalid_counts.get(key,0)+invalid
    return rows

class GapRetryBudget:
    """Avoid repeating the identical page or hammering an unresolved series."""
    def __init__(self,cooldown=300):
        self.cooldown=cooldown
        self.last={}
    def allow(self,symbol,frame,end,retry_end,now):
        if retry_end>=end:
            return False
        key=(symbol,frame)
        if now-self.last.get(key,float("-inf"))<self.cooldown:
            return False
        self.last[key]=now
        return True
    def prune(self,symbols):
        self.last={k:v for k,v in self.last.items() if k[0] in symbols}


def sync(store,client,symbol,frame,days,now,pages=10,invalid_counts=None,
         quality_counts=None,gap_budget=None,totals=None):
    end=int(now//frame)*frame
    target=end-days*86400
    inserted=store.ingest(symbol,frame,page(client,symbol,frame,end,invalid_counts,quality_counts),now)
    # Retry recent gaps using the same venue; never fabricate OHLCV.
    recent=list(store.series(symbol,frame,end-64*frame,end))
    present={int(row["ts"]) for row in recent}
    missing=[ts for ts in range(end-64*frame,end,frame) if ts not in present]
    if missing and frame in (300,900):
        from candle_rollup_recovery import recover
        recovered=recover(store,symbol,frame,missing,end)
        if recovered:
            inserted+=recovered
            if totals is not None:totals["minute_rollup_inserted"]+=recovered
            recent=list(store.series(symbol,frame,end-64*frame,end))
            present={int(row["ts"]) for row in recent}
            missing=[ts for ts in range(end-64*frame,end,frame) if ts not in present]
            logging.info("CANDLE MINUTE ROLLUP | symbol=%s frame=%d inserted=%d remaining=%d",symbol,frame,recovered,len(missing))
    if missing and recent:
        retry_end=min(end,missing[-1]+frame)
        if gap_budget is None or gap_budget.allow(symbol,frame,end,retry_end,now):
            recovered=store.ingest(symbol,frame,page(client,symbol,frame,retry_end,invalid_counts,quality_counts),now)
            inserted+=recovered
            if totals is not None:
                totals["gap_retry"]+=1
                totals["gap_rows_inserted"]+=recovered
            logging.info("CANDLE GAP RETRY | symbol=%s frame=%s missing=%d inserted=%d",symbol,frame,len(missing),recovered)
        elif totals is not None:
            totals["gap_retry_skipped"]+=1
    bounds=store.db.execute("SELECT min(ts),max(ts) FROM historical_candles WHERE symbol=? AND frame=?",(symbol,frame)).fetchone()
    cursor=bounds[0]
    if cursor is None: return
    for _ in range(pages):
        if cursor<=target: break
        rows=page(client,symbol,frame,cursor,invalid_counts,quality_counts)
        if not rows: break
        inserted+=store.ingest(symbol,frame,rows,now)
        next_cursor=min(x[0] for x in rows)
        if next_cursor>=cursor: break
        cursor=next_cursor
    invalid=invalid_counts.get((symbol,frame),0) if invalid_counts is not None else 0
    logging.info("BACKFILL | symbol=%s | frame=%s | inserted=%d | invalid=%d | oldest=%s",symbol,frame,inserted,invalid,cursor)

def active_markets(db,universe,now):
    """Prioritize exposed and recently observed markets without Redis dependency."""
    from assistant_queries import _exists
    symbols=set()
    for table in ("research_positions","paper_positions"):
        if _exists(db,table):
            symbols.update(r[0] for r in db.execute(
                f"SELECT DISTINCT symbol FROM {table} WHERE exit_ts IS NULL"))
    if _exists(db,"research_prices"):
        symbols.update(r[0] for r in db.execute(
            "SELECT symbol FROM research_prices WHERE ts>=? AND ts<=?",
            (now-600,now+5)))
    return {s.split(":",1)[-1].replace("_","").upper() for s in symbols
            if isinstance(s,str)} & set(universe)


class CandleSchedule:
    """One bounded serial writer, active deadlines plus guaranteed catalogue progress."""
    def __init__(self):
        self.last={}
        self.background=[]
        self.cursor=0
        self.active_streak=0

    def refresh(self,symbols):
        wanted=sorted(set(symbols))
        allowed=set(wanted)
        self.last={key:stamp for key,stamp in self.last.items() if key[0] in allowed}
        previous=self.background[self.cursor%len(self.background)] if self.background else None
        self.background=[(s,f) for s in wanted for f in sorted(FRAMES)]
        # Preserve catalogue progress across refreshes and universe changes.
        from bisect import bisect_left
        self.cursor=(bisect_left(self.background,previous)%len(self.background)
                     if previous and self.background else 0)

    def choose(self,active,unsupported,now):
        candidates=[]
        for s in sorted(set(active)-unsupported):
            for frame in FRAMES:
                key=(s,frame)
                last=self.last.get(key)
                urgency=(now-last)/frame if last is not None else 1.0
                if urgency>=1:
                    candidates.append((-urgency,frame,s))
        selected=None
        if self.active_streak<4 and candidates:
            _,frame,s=min(candidates)
            selected=(s,frame)
            self.active_streak+=1
            mode="active"
        else:
            for _ in range(len(self.background)):
                key=self.background[self.cursor]
                self.cursor=(self.cursor+1)%len(self.background)
                if key[0] not in unsupported:
                    selected=key
                    break
            self.active_streak=0
            mode="catalogue"
        if selected:
            self.last[selected]=now
            return (*selected,mode)
        return None


def main():
    path=os.environ.get("DATABASE_URL") or os.environ.get("TRADE_DB","trades.sqlite")
    days=int(os.environ.get("BACKFILL_DAYS","90"))
    pages=int(os.environ.get("BACKFILL_HISTORY_PAGES","0"))
    store=Candles(path)
    schedule=CandleSchedule()
    gap_budget=GapRetryBudget()
    quality_counts=defaultdict(int)
    symbols=[];active=set();unsupported=set();invalid_counts={}
    next_discovery=next_active=next_report=0
    totals=defaultdict(int)
    try:
        with httpx.Client(timeout=20) as client:
            while True:
                clock=time.monotonic()
                if clock>=next_discovery:
                    next_discovery=clock+300
                    try:
                        discovered=sorted({x["symbol"] for x in request(client,"trading_pairs") if x["symbol"].endswith("USDT") and x.get("symbolStatus")=="OPEN"})
                        if not discovered: raise ValueError("No confirmed open Bitunix markets")
                        symbols=discovered
                        unsupported.clear()
                        schedule.refresh(symbols)
                        gap_budget.prune(set(symbols))
                        next_active=0
                    except Exception:
                        logging.exception("Universe discovery failed")
                        next_discovery=clock+30
                if clock>=next_active:
                    next_active=clock+30
                    try:
                        active=active_markets(store.db,symbols,time.time())
                    except Exception:
                        logging.exception("Active candle priority discovery failed")
                        if getattr(getattr(store.db,"conn",None),"broken",False):
                            store.close()
                            store=Candles(path)
                if clock>=next_report:
                    logging.info("CANDLE SCHEDULER | markets=%d active=%d attempts=%s invalid=%d",
                                 len(symbols),len(active),dict(totals),sum(invalid_counts.values()))
                    logging.info("CANDLE QUALITY | reasons=%s",dict(quality_counts))
                    totals.clear();invalid_counts.clear();quality_counts.clear();next_report=clock+60
                job=schedule.choose(active,unsupported,clock)
                if job is None:
                    time.sleep(2)
                    continue
                symbol,frame,mode=job
                totals[mode]+=1
                try:
                    sync(store,client,symbol,frame,days,time.time(),
                         pages=0 if mode=="active" else pages,invalid_counts=invalid_counts,
                         quality_counts=quality_counts,gap_budget=gap_budget,totals=totals)
                except UnsupportedMarket as exc:
                    unsupported.add(symbol)
                    logging.warning("Unsupported candle market | %s %s | %s",symbol,frame,exc)
                except Exception:
                    logging.exception("Backfill failed for %s %s",symbol,frame)
                    if getattr(getattr(store.db,"conn",None),"broken",False):
                        store.close()
                        store=Candles(path)
    finally: store.close()

if __name__=="__main__":
    from logging_setup import configure
    configure()
    logging.getLogger("httpx").setLevel(logging.WARNING)
    main()
