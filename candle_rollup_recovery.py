"""Recover higher-timeframe candle gaps from complete same-venue minute bars."""
import math

def rollup_missing(rows,frame,missing):
    if frame not in (300,900):raise ValueError("Unsupported rollup frame")
    missing=set(missing)
    minutes={}
    conflicts=set()
    for row in rows:
        try:
            t=float(row["ts"])
            o,h,l,c,v=(float(row[k]) for k in ("open","high","low","close","volume"))
            if not all(math.isfinite(x) for x in (t,o,h,l,c,v)) or t<0 or t%60 or not 0<l<=min(o,c)<=max(o,c)<=h or v<0:continue
            value=(o,h,l,c,v)
            if t in minutes and minutes[t]!=value:conflicts.add(t)
            minutes[t]=value
        except (TypeError,KeyError,ValueError,OverflowError):continue
    result=[]
    for start in sorted(missing):
        if start<0 or start%frame:continue
        stamps=list(range(int(start),int(start)+frame,60))
        if any(t not in minutes or t in conflicts for t in stamps):continue
        group=[minutes[t] for t in stamps]
        volume=math.fsum(x[4] for x in group)
        if not math.isfinite(volume):continue
        result.append((start,group[0][0],max(x[1] for x in group),min(x[2] for x in group),group[-1][3],volume))
    return result

def recover(store,symbol,frame,missing,end):
    """Exact storage key only; never combine venues or overwrite existing bars."""
    if frame not in (300,900) or not missing:return 0
    missing=[int(t) for t in missing if end-64*frame<=t and t+frame<=end]
    if not missing:return 0
    rows=store.series(symbol,60,min(missing),end)
    recovered=rollup_missing(rows,frame,missing)
    return store.ingest(symbol,frame,recovered,end) if recovered else 0
