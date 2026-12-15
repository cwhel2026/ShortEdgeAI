"""Completed-bar session and market-regime rule inputs.
Explicit same-venue provenance required for session opening-range features.
No account or execution side effects.
"""
import math
from session_context import session_bounds

SESSION_FEATURES={
    "london_or_high_distance_pct","london_or_low_distance_pct",
    "new_york_or_high_distance_pct","new_york_or_low_distance_pct",
}

def trend_efficiency(history):
    """20 close-to-close moves: net displacement / total absolute path."""
    if len(history)<21:return None
    bars=list(history)[-21:]
    try:
        if any(b[0]!=a[0]+1 for a,b in zip(bars,bars[1:])):return None
        closes=[float(b[2]) for b in bars]
        if not all(math.isfinite(p) and p>0 for p in closes):return None
        path=math.fsum(abs(b-a) for a,b in zip(closes,closes[1:]))
        if path==0:return 0.
        return min(1.,abs(closes[-1]-closes[0])/path)
    except (TypeError,IndexError,ValueError,OverflowError):return None

def session_features(symbol,frame,history,sources):
    if frame!=300 or not history or ":" not in symbol or sources!={symbol}:return {}
    if symbol.split(":",1)[0] not in ("BITUNIX","BINANCE","MEXC"):return {}
    bars=list(history)
    end=(bars[-1][0]+1)*frame
    result={}
    for session in ("london","new_york"):
        start,stop,_,_=session_bounds(session,end)
        opening_end=start+1800
        # Require the opening range to finish and a subsequent completed bar
        # so a breakout cannot be inferred from its own range-building candle.
        if not opening_end<end<stop:continue
        relevant=[b for b in bars if start<=b[0]*frame<end]
        expected=list(range(start//frame,end//frame))
        if [b[0] for b in relevant]!=expected:continue
        try:
            for b in relevant:
                o,c,h,l=(float(b[i]) for i in (1,2,5,6))
                if not all(math.isfinite(x) for x in (o,c,h,l)) or not 0<l<=min(o,c)<=max(o,c)<=h:
                    raise ValueError("invalid OHLC")
            opening=relevant[:6]
            high=max(b[5] for b in opening);low=min(b[6] for b in opening)
            close=float(relevant[-1][2])
            result[session+"_or_high_distance_pct"]=(close/high-1)*100
            result[session+"_or_low_distance_pct"]=(close/low-1)*100
        except (TypeError,IndexError,ValueError,OverflowError):continue
    return result
