"""Dimensionless volatility expansion from completed contiguous bars only."""
import math
import statistics

def expansion_ratio(history):
    # 40 true ranges, first 35 form baseline and final 5 form the
    # independent short window. Normalize by preceding close per bar.
    if len(history)<41:return None
    bars=list(history)[-41:]
    ranges=[]
    try:
        for a,b in zip(bars,bars[1:]):
            if b[0]!=a[0]+1:return None
            close=float(a[2]);hi=float(b[5]);lo=float(b[6])
            if not all(math.isfinite(x) and x>0 for x in (close,hi,lo)) or hi<lo:return None
            tr=max(hi-lo,abs(hi-close),abs(lo-close))/close
            if not math.isfinite(tr):return None
            ranges.append(tr)
        baseline=statistics.mean(ranges[:35])
        if baseline<=0:return None
        result=statistics.mean(ranges[35:])/baseline
        return result if math.isfinite(result) else None
    except (TypeError,ValueError,IndexError,OverflowError):return None
