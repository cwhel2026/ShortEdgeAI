"""Owner-only Chart Pro requests using the existing isolated chart lane."""
import json
import time
import re
import hashlib
import logging
import os
from collections import OrderedDict
from terminal_notifications import enqueue
from terminal_charts import FRAMES,chart,candle_image,equity_chart,lab_image,comparison_chart,movers_chart

log=logging.getLogger("chart.pro")
CACHE=OrderedDict()
MAX_CACHE_BYTES=24*1024*1024
MAX_CACHE_ITEMS=48
CACHE_TTL=120
CACHE_BYTES=0
COMMANDS={"/chart","/equity","/flow","/labchart","/chartstatus","/compare","/gainers","/losers","/heatmap"}
LAB_MARKETS={"BTCUSDT","ETHUSDT","SOLUSDT","XRPUSDT"}

def parse_command(raw):
    parts=raw.strip().split()
    if not parts:return None
    cmd=parts[0].split("@")[0].lower()
    if cmd not in COMMANDS:return None
    args=parts[1:]
    if cmd=="/chartstatus":
        if args:raise ValueError("Usage: /chartstatus")
        return {"type":"status"}
    if cmd in ("/gainers","/losers","/heatmap"):
        if args:raise ValueError("Usage: "+cmd)
        return {"type":"movers","mode":cmd[1:]}
    if cmd=="/compare":
        if not 2<=len(args)<=5 or any(not re.fullmatch("[a-fA-F0-9]{6,64}",a) for a in args):raise ValueError("Usage: /compare ID1 ID2 [ID3 ID4 ID5]")
        return {"type":"comparison","accounts":args}
    if cmd=="/equity":
        if len(args)!=1 or not re.fullmatch("[a-fA-F0-9]{6,64}",args[0]):raise ValueError("Usage: /equity strategy-ID")
        return {"type":"equity","account":args[0].lower()}
    if cmd in ("/flow","/labchart"):
        if len(args)!=1:raise ValueError("Usage: /flow BTC")
        symbol=args[0].upper()
        if not symbol.endswith("USDT"):symbol+="USDT"
        if symbol not in LAB_MARKETS:raise ValueError("Order Flow Lab supports BTC, ETH, SOL and XRP only.")
        return {"type":"lab","symbol":symbol}
    if not 2<=len(args)<=4:raise ValueError("Usage: /chart BTC 15m ema rsi (or MEXC:BTC)")
    symbol=args[0].upper()
    if ":" not in symbol:symbol="BINANCE:"+symbol
    venue,_,pair=symbol.partition(":")
    if venue not in ("BINANCE","MEXC","BITUNIX") or not re.fullmatch("[A-Z0-9]{2,25}",pair):raise ValueError("Specify a valid venue and symbol.")
    if not pair.endswith("USDT"):pair+="USDT"
    frame=args[1].lower()
    if frame not in FRAMES:raise ValueError("Available frames: "+", ".join(FRAMES))
    indicators=sorted(set(a.lower() for a in args[2:]))
    if set(indicators)-{"ema","rsi"}:raise ValueError("Supported indicators: ema, rsi")
    return {"type":"market","symbol":venue+":"+pair,"frame":FRAMES[frame],"indicators":indicators}

def pending(db,owner=None):
    sql="SELECT COUNT(*) FROM terminal_outbox WHERE category IN ('charts','manual_chart') AND state IN ('queued','sending')"
    return db.execute(sql+(" AND owner=?" if owner is not None else ""),(str(owner),) if owner is not None else ()).fetchone()[0]

def check_capacity(db,owner,now):
    if pending(db,owner)>=12 or pending(db)>=100:raise ValueError("Chart queue is busy. Try again shortly.")
    recent=db.execute("SELECT COUNT(*) FROM terminal_outbox WHERE category='manual_chart' AND owner=? AND created_ts>=?",(str(owner),now-60)).fetchone()[0]
    if recent>=8:raise ValueError("Chart limit: eight manual requests per minute.")

def request_trade(db,owner,identifier,p,now=None):
    now=time.time() if now is None else now
    check_capacity(db,owner,now)
    trade=dict(p["trade"])
    confirmed_open=False
    trade.pop("chart_snapshot",None)
    # Refresh the original entry notification from the authoritative ledger.
    # If the trade has since closed, show its complete recorded lifecycle.
    from assistant_queries import _exists
    if trade.get("id"):
        if p.get("lab") and _exists(db,"oflab_paper_orders"):
            row=db.execute("SELECT payload FROM oflab_paper_orders WHERE id=?",(trade["id"],)).fetchone()
            if row:
                latest=json.loads(row["payload"])
                if latest.get("symbol")==trade["symbol"] and latest.get("state")=="closed" and latest.get("exit_ts") is not None and latest["exit_ts"]<=now:
                    trade.update(latest)
                    p={**p,"kind":"closed"}
        elif not p.get("lab") and _exists(db,"research_positions"):
            row=db.execute("SELECT * FROM research_positions WHERE id=?",(trade["id"],)).fetchone()
            if row and row["symbol"]==trade["symbol"]:
                if row["exit_ts"] is not None and row["exit_ts"]<=now:
                    trade.update(dict(row))
                    p={**p,"kind":"closed"}
                elif row["exit_ts"] is None and p["kind"]=="entry":
                    trade.update(dict(row))
                    confirmed_open=True
                    from price_integrity import mark_details
                    mark=db.execute("SELECT ts,price FROM research_prices WHERE symbol=?",(trade["symbol"],)).fetchone() if _exists(db,"research_prices") else None
                    # Freeze request-time mark; never borrow another venue or
                    # claim the latest candle close is a live executable quote.
                    if all(isinstance(trade.get(k),(int,float)) for k in ("qty","entry_fee","entry","stop","target")):
                        trade["chart_snapshot"]=mark_details(trade,mark,now)
                    else:trade["chart_snapshot"]={"mark_status":"missing"}
                    if _exists(db,"research_fill_origin") and _exists(db,"research_sequence_intervals"):
                        from research_continuity import report_open
                        trade["chart_snapshot"]["coverage"]=report_open(db,trade)["status"]
    cutoff=trade.get("exit_ts") if p["kind"]=="closed" else trade["entry_ts"]
    if confirmed_open:cutoff=now
    with db:return enqueue(db,owner,"manual_chart",identifier+":"+str(int(now//5)),"",priority=1,
        extra={"trade":trade,"lab":p.get("lab",False),"as_of":cutoff,"review_as_of":now if p["kind"]=="closed" else None,"reply_to":p.get("reply_to")},now=now)

def request(db,owner,spec,now=None):
    now=time.time() if now is None else now
    spec=dict(spec)
    if spec["type"]=="equity":
        from assistant_queries import _resolve
        spec["account"]=_resolve(db,spec["account"])
    if spec["type"]=="comparison":
        from assistant_queries import _resolve
        spec["accounts"]=list(dict.fromkeys(_resolve(db,a) for a in spec["accounts"]))
        if len(spec["accounts"])<2:raise ValueError("Choose at least two different strategies.")
    check_capacity(db,owner,now)
    # Freeze the observation cutoff at request time; cache repeated same-minute
    # requests without pulling data later than that cutoff.
    cutoff=int(now//30)*30
    spec["as_of"]=cutoff
    event=hashlib.sha256(json.dumps(spec,sort_keys=True).encode()).hexdigest()
    with db:return enqueue(db,owner,"manual_chart","pro:"+event+":"+str(int(now//5)),"",priority=1,extra={"chart_pro":spec},now=now)

def cache_key(p):
    if p.get("chart_pro"):value=p["chart_pro"]
    elif p.get("account"):value={"type":"equity","account":p["account"],"as_of":int(time.time()//30)*30}
    else:
        trade=p["trade"]
        value={"type":"trade","lab":p.get("lab",False),"as_of":p.get("as_of"),"review_as_of":p.get("review_as_of"),
               "trade":{k:trade.get(k) for k in ("id","symbol","side","entry","stop","target","entry_ts","exit_ts","exit_price","realized","net_pnl","reason","entry_fee","exit_fee","qty","chart_snapshot","strategy_name","name","account_id")}}
    return hashlib.sha256(json.dumps(value,sort_keys=True).encode()).hexdigest()

def render(db,p):
    global CACHE_BYTES
    start=time.monotonic();key=cache_key(p);hit=False;image=None
    for k,(ts,data) in list(CACHE.items()):
        if start-ts>CACHE_TTL:
            CACHE_BYTES-=len(data);del CACHE[k]
    if key in CACHE:
        _,image=CACHE[key];CACHE.move_to_end(key);hit=True
    else:
        spec=p.get("chart_pro")
        if spec:
            kind=spec["type"];cutoff=spec["as_of"]
            if kind=="market":image=candle_image(db,spec["symbol"],spec["frame"],cutoff,indicators=spec["indicators"])
            elif kind=="lab":image=lab_image(db,spec["symbol"],cutoff)
            elif kind=="equity":image=equity_chart(db,spec["account"],cutoff)
            elif kind=="comparison":image=comparison_chart(db,spec["accounts"],cutoff)
            elif kind=="movers":image=movers_chart(db,scanner_symbols(),cutoff,spec["mode"])
            else:raise ValueError("Unknown chart type")
        elif p.get("account"):image=equity_chart(db,p["account"],int(time.time()//30)*30)
        else:
            # Only the manual chart worker requests public chart data. No writes
            # into the strategy or execution history, and no network in local tests.
            from terminal_charts import refresh_trade_candles
            refresh=refresh_trade_candles if os.getenv("RAILWAY_ENVIRONMENT") and p["trade"].get("id") and not p.get("lab") else None
            image=chart(db,p["trade"],p.get("lab",False),p.get("as_of"),review_as_of=p.get("review_as_of"),refresh=refresh)
            if image and not p.get("lab"):
                from terminal_charts import append_integrity_panel
                cutoff=p.get("as_of") or p["trade"].get("exit_ts") or p["trade"]["entry_ts"]
                image=append_integrity_panel(db,p["trade"],image,cutoff)
        if image and len(image)<=MAX_CACHE_BYTES:
            while CACHE and (len(CACHE)>=MAX_CACHE_ITEMS or CACHE_BYTES+len(image)>MAX_CACHE_BYTES):
                _,(_,old)=CACHE.popitem(last=False);CACHE_BYTES-=len(old)
            CACHE[key]=(start,image);CACHE_BYTES+=len(image)
    elapsed=(time.monotonic()-start)*1000
    log.info("CHART PRO RENDER | cache_hit=%s available=%s ms=%.1f bytes=%d pending=%d",hit,bool(image),elapsed,len(image or b""),pending(db))
    return image

def status(db,owner):
    rows=db.execute("SELECT state,COUNT(*) AS n FROM terminal_outbox WHERE owner=? AND category IN ('charts','manual_chart') GROUP BY state",(str(owner),)).fetchall()
    counts={r["state"]:r["n"] for r in rows}
    return "CHART PRO / DELIVERY\n"+ "\n".join(k.title()+": "+str(counts.get(k,0)) for k in ("queued","sending","delivered","suppressed","failed","uncertain"))+"\n\nRendering is separate from urgent text alerts. Cache hits and render duration are recorded in worker logs."


def scanner_symbols():
    import redis
    url=os.getenv("REDIS_URL")
    if not url:return []
    bus=redis.Redis.from_url(url,decode_responses=True,socket_timeout=2,socket_connect_timeout=2)
    try:
        raw=bus.get("shortedge:eligible_symbols")
        rows=json.loads(raw) if raw else []
        if not isinstance(rows,list):return []
        return list(dict.fromkeys(s for s in rows if isinstance(s,str) and re.fullmatch(r"(BINANCE|MEXC|BITUNIX):[A-Z0-9]{2,35}",s)))[:40]
    finally:bus.close()
