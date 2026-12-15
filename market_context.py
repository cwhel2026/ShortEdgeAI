"""Forward-observed cross-market context. Read-only; not executable entry rules."""
import math
import re
import statistics
import time

FRAMES=(60,300,900,3600,14400,86400)
WINDOW=20
VENUES={"BITUNIX","BINANCE","MEXC"}

def reference_symbols(venue,universe):
    """Candle warmer only: reference symbols must not enter the scanner universe."""
    reference={"BINANCE":"BTCUSDT","MEXC":"BTC_USDT"}.get(venue)
    return list(dict.fromkeys(([reference] if reference else [])+list(universe)))

def qualified_symbol(value):
    if not isinstance(value,str):raise ValueError("Provide venue-qualified symbol, e.g. BINANCE:ETHUSDT")
    value=value.upper()
    if not re.fullmatch(r"(BITUNIX|BINANCE|MEXC):[A-Z0-9]{2,25}USDT",value):
        raise ValueError("Provide venue-qualified USDT perpetual symbol")
    return value

def aligned_closes(rows,symbol,frame,end):
    """Exactly 21 contiguous completed closes, from one qualified source."""
    expected=list(range(end-(WINDOW+1)*frame,end,frame))
    if len(rows)!=len(expected):return None
    closes=[]
    for row,ts in zip(rows,expected):
        try:
            o,h,l,c,v=(float(row[k]) for k in ("open","high","low","close","volume"))
            if row["symbol"]!=symbol or row["frame"]!=frame or row["ts"]!=ts:
                return None
            if not all(math.isfinite(x) for x in (o,h,l,c,v)) or not 0<l<=min(o,c)<=max(o,c)<=h or v<0:
                return None
            closes.append(c)
        except (KeyError,TypeError,ValueError,OverflowError):return None
    return closes

def context(symbol,frame,end,asset_rows,btc_rows):
    reference=symbol.split(":")[0]+":BTCUSDT"
    a=aligned_closes(asset_rows,symbol,frame,end)
    b=aligned_closes(btc_rows,reference,frame,end)
    out={"symbol":symbol,"reference":reference,"frame":frame,"window_returns":WINDOW,
         "bar_end":end,"ready":bool(a and b),"missing":[]}
    if not a:out["missing"].append("asset_contiguous_window")
    if not b:out["missing"].append("btc_contiguous_window")
    if not out["ready"]:return out
    ar=[math.log(y/x) for x,y in zip(a,a[1:])]
    br=[math.log(y/x) for x,y in zip(b,b[1:])]
    am,bm=statistics.mean(ar),statistics.mean(br)
    covariance=sum((x-am)*(y-bm) for x,y in zip(ar,br))
    av=sum((x-am)**2 for x in ar);bv=sum((y-bm)**2 for y in br)
    asset_return=(a[-1]/a[0]-1)*100
    btc_return=(b[-1]/b[0]-1)*100
    threshold=statistics.pstdev(br)*math.sqrt(WINDOW)*100
    out.update(asset_return_pct=asset_return,btc_return_pct=btc_return,
               relative_strength_pct_points=asset_return-btc_return,
               correlation=max(-1.,min(1.,covariance/math.sqrt(av*bv))) if av>1e-20 and bv>1e-20 else None,
               beta=covariance/bv if bv>1e-20 else None,
               btc_regime=("up" if btc_return>threshold else "down" if btc_return< -threshold else "flat"),
               btc_regime_threshold_pct=threshold)
    return out

def report(db,symbol,frame=300,now=None):
    from assistant_queries import _exists
    symbol=qualified_symbol(symbol)
    if type(frame) is not int or frame not in FRAMES:raise ValueError("Unsupported context timeframe")
    now=time.time() if now is None else now
    end=int(now//frame)*frame
    reference=symbol.split(":")[0]+":BTCUSDT"
    available=_exists(db,"historical_candles")
    def read(key):
        if not available:return []
        return db.execute("SELECT symbol,frame,ts,open,high,low,close,volume FROM historical_candles WHERE symbol=? AND frame=? AND ts>=? AND ts<? ORDER BY ts",(key,frame,end-(WINDOW+1)*frame,end)).fetchall()
    a=read(symbol)
    b=a if reference==symbol else read(reference)
    result=context(symbol,frame,end,a,b)
    result.update(observed_at=now,available=available,
                  note="Exact venue-qualified stored candles only; no cross-venue fallback. Twenty aligned close-to-close log returns for correlation/beta; relative strength is the difference in total simple returns. BTC regime is a descriptive volatility-scaled heuristic, not a trade signal. Not live execution eligibility or backtest evidence.")
    return result
