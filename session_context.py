"""Read-only session structure from exact venue-qualified completed candles."""
from datetime import datetime,timedelta,timezone
from zoneinfo import ZoneInfo
import math
import time
from market_context import qualified_symbol

SESSIONS={"asia":"Asia/Tokyo","london":"Europe/London","new_york":"America/New_York"}
FRAME=300
OPENING_MINUTES=30

def session_bounds(session,now):
    if session not in SESSIONS:raise ValueError("Unsupported session")
    local=datetime.fromtimestamp(now,ZoneInfo(SESSIONS[session]))
    start=local.replace(hour=8,minute=0,second=0,microsecond=0)
    if local<start:start-=timedelta(days=1)
    end=start.replace(hour=17)
    prior=start-timedelta(days=1)
    return tuple(int(x.timestamp()) for x in (start,end,prior,prior.replace(hour=17)))

def range_evidence(rows,symbol,start,end):
    expected=list(range(start,end,FRAME))
    if not expected or len(rows)!=len(expected):return None
    high=[];low=[];volume=[];weighted=[]
    for row,ts in zip(rows,expected):
        try:
            if row["symbol"]!=symbol or row["frame"]!=FRAME or row["ts"]!=ts:return None
            o,h,l,c,v=(float(row[k]) for k in ("open","high","low","close","volume"))
            if not all(math.isfinite(x) for x in (o,h,l,c,v)) or not 0<l<=min(o,c)<=max(o,c)<=h or v<0:return None
            high.append(h);low.append(l);volume.append(v);weighted.append((h+l+c)/3*v)
        except (TypeError,ValueError,KeyError,OverflowError):return None
    total=sum(volume)
    return {"start_ts":start,"end_ts":end,"bars":len(rows),"high":max(high),"low":min(low),
            "last_close":float(rows[-1]["close"]),"volume":total,
            "candle_vwap_proxy":sum(weighted)/total if total>0 else None}

def report(db,symbol,session="london",now=None):
    from assistant_queries import _exists
    symbol=qualified_symbol(symbol)
    now=time.time() if now is None else now
    start,end,prior_start,prior_end=session_bounds(session,now)
    as_of=int(now//FRAME)*FRAME
    opening_end=start+OPENING_MINUTES*60
    completed_end=min(as_of,end)
    available=_exists(db,"historical_candles")
    def read(a,b):
        if not available or b<=a:return None
        rows=db.execute("SELECT symbol,frame,ts,open,high,low,close,volume FROM historical_candles WHERE symbol=? AND frame=? AND ts>=? AND ts<? ORDER BY ts",(symbol,FRAME,a,b)).fetchall()
        return range_evidence(rows,symbol,a,b)
    current=read(start,completed_end)
    opening=read(start,opening_end) if as_of>=opening_end else None
    previous=read(prior_start,prior_end)
    utc=datetime.fromtimestamp(now,timezone.utc)
    day=int(utc.replace(hour=0,minute=0,second=0,microsecond=0).timestamp())
    previous_day=read(day-86400,day)
    return {"symbol":symbol,"session":session,"timezone":SESSIONS[session],"active":start<=now<end,
            "session_start":start,"session_end":end,"observed_at":now,"completed_bar_end":as_of,
            "available":available,"opening_range_minutes":OPENING_MINUTES,
            "opening_range_status":"forming" if as_of<opening_end else "ready" if opening else "missing",
            "opening_range":opening,"session_so_far":current,"previous_session":previous,"previous_utc_day":previous_day,
            "note":"08:00–17:00 local research sessions including weekends, not exchange opening hours. Completed five-minute candles only, exact contiguous venue-qualified windows. Missing windows remain unknown. Candle VWAP is an OHLCV proxy, not trade-level VWAP. Outside the session the most recently started session is reported; this is read-only context, not an executable strategy or backtest."}
