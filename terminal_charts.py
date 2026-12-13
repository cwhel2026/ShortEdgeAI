"""Chart Pro. Exact recorded data, no exchange fallback or invented bars."""
import io
import math
import json
import time
import logging
from functools import lru_cache
from datetime import datetime
from zoneinfo import ZoneInfo
from PIL import Image,ImageDraw,ImageFont

BG="#0b111c";PANEL="#101c2d";TEXT="#eaf2fb";MUTED="#a1b1c5";GREEN="#43d7a5";RED="#f17489";GRID="#27384c";GOLD="#f4ba65";BLUE="#81b7ff"
W,H=1440,1060
LEFT,RIGHT,TOP,BOTTOM=78,1190,190,680
TZ=ZoneInfo("Europe/London")
log=logging.getLogger("chart.pro")
FRAMES={"1m":60,"5m":300,"15m":900,"1h":3600,"4h":14400,"1d":86400}

@lru_cache(maxsize=32)
def font(size,bold=False):
    for path in ("DejaVuSans-Bold.ttf" if bold else "DejaVuSans.ttf",
                 "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf" if bold else "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"):
        try:return ImageFont.truetype(path,size)
        except OSError:pass
    return ImageFont.load_default(size=size)
def text(d,xy,s,size=26,color=TEXT,bold=False,anchor=None):
    d.text(xy,str(s),fill=color,font=font(size,bold),anchor=anchor)
def fit(d,s,max_width,size=26,bold=False):
    s=str(s)
    while s and d.textlength(s,font=font(size,bold))>max_width:s=s[:-1]
    return s
def label(d,xy,s,max_width,size=26,color=TEXT,bold=False):
    value=str(s)
    if d.textlength(value,font=font(size,bold))>max_width:
        value=fit(d,value,max_width-35,size,bold)+"…"
    text(d,xy,value,size,color,bold)
def png(im):
    b=io.BytesIO();im.save(b,format="PNG",compress_level=5);return b.getvalue()
def exists(db,table):
    from assistant_queries import _exists
    return _exists(db,table)
def finite(v):return isinstance(v,(float,int)) and math.isfinite(v)
def positive(v):return finite(v) and v>0
def price(v):
    if not finite(v):return "N/A"
    if abs(v)>=1000:return format(v,",.2f").rstrip("0").rstrip(".")
    return format(v,".8g")
def usd(v):return ("$"+format(v,"+,.2f")) if finite(v) else "N/A"
def uk(t,fmt="%d %b %H:%M"):return datetime.fromtimestamp(t,TZ).strftime(fmt)
def canvas(heading,sub,detail="",trade=False):
    im=Image.new("RGB",(W,1320 if trade else H),BG);d=ImageDraw.Draw(im)
    d.rectangle((0,0,W,7),fill=GREEN)
    text(d,(40,26),"SHORT EDGE AI",25,GREEN,True)
    text(d,(W-40,29),"CHART PRO",24,MUTED,True,anchor="ra")
    label(d,(40,64),heading,W-80,48,TEXT,True)
    label(d,(42,126),sub,W-84,27,MUTED)
    if detail:label(d,(42,155),detail,W-84,22,MUTED)
    d.rounded_rectangle((28,180,W-28,845),radius=20,fill=PANEL)
    return im,d
def axis(d,values,t0,t1,lower=TOP,upper=BOTTOM,trade=False):
    lo,hi=min(values),max(values)
    pad=max((hi-lo)*.09,abs(hi)*.0001,1e-12);lo-=pad;hi+=pad
    y=lambda v:upper-(v-lo)/(hi-lo)*(upper-lower)
    x=lambda t:LEFT+(t-t0)/max(1,t1-t0)*(RIGHT-LEFT)
    for i in range(6):
        v=lo+(hi-lo)*i/5;yy=y(v)
        d.line((LEFT,yy,RIGHT,yy),fill=GRID,width=1)
        if not trade:text(d,(RIGHT+16,yy),price(v),23,MUTED,anchor="lm")
    for i in range(5):
        t=t0+(t1-t0)*i/4;xx=x(t)
        d.line((xx,lower,xx,upper),fill=GRID,width=1)
        text(d,(xx,upper+22),uk(t,"%H:%M:%S" if trade and t1-t0<=1200 else "%H:%M" if t1-t0<86400 else "%d %b"),22,MUTED,anchor="ma")
    return x,y
def footer(d,lines):
    for i,line in enumerate(lines[:3]):label(d,(42,865+i*48),line,W-84,25,TEXT if i==0 else MUTED,i==0)
def read_candles(db,symbol,frame,as_of,limit=96):
    if not exists(db,"historical_candles"):return []
    rows=[dict(r) for r in db.execute("SELECT * FROM historical_candles WHERE symbol=? AND frame=? AND ts<=? ORDER BY ts DESC LIMIT ?",(symbol,frame,as_of-frame,limit))]
    rows.reverse()
    return [r for r in rows if all(positive(r.get(k)) for k in ("open","high","low","close")) and finite(r.get("ts")) and r["ts"]+frame<=as_of and r["low"]<=min(r["open"],r["close"])<=max(r["open"],r["close"])<=r["high"]]
def ema_points(rows,frame,period=21):
    result=[];last=None;value=None;count=0
    for r in rows:
        if last is None or r["ts"]-last!=frame:value=r["close"];count=1
        else:value+=(r["close"]-value)*2/(period+1);count+=1
        result.append(value if count>=period else None);last=r["ts"]
    return result
def rsi_points(rows,frame,period=14):
    result=[];prev=None;gain=loss=0.;n=0
    for r in rows:
        if prev is None or r["ts"]-prev["ts"]!=frame:gain=loss=0.;n=0
        else:
            change=r["close"]-prev["close"];g=max(change,0);l=max(-change,0)
            if n<period:gain+=g/period;loss+=l/period;n+=1
            else:gain=(gain*(period-1)+g)/period;loss=(loss*(period-1)+l)/period
        result.append((100 if gain>0 else 50) if loss==0 and n>=period else 100-100/(1+gain/loss) if n>=period else None)
        prev=r
    return result
def line_series(d,rows,values,x,y,frame,color):
    last=None
    for r,v in zip(rows,values):
        if v is None:last=None;continue
        point=(x(r["ts"]),y(v))
        if last and r["ts"]-last[0]==frame:d.line((*last[1],*point),fill=color,width=4)
        last=(r["ts"],point)
def overlays(d,p,as_of,t0,t1,x,y):
    if not p:return
    entry,stop,target=(p.get(k) for k in ("entry","stop","target"))
    if not all(positive(v) for v in (entry,stop,target)):return
    et=p.get("entry_ts")
    if not finite(et) or et>as_of:return
    start=x(max(t0,et));end=x(min(t1,p["exit_ts"])) if closed_at(p,as_of) else x(t1)
    if start<=end:
        for v,col in ((stop,"#392638"),(target,"#163c36")):
            d.rectangle((start,min(y(entry),y(v)),end,max(y(entry),y(v))),fill=col)
    for v,col in ((entry,TEXT),(stop,RED),(target,GREEN)):
        d.line((LEFT,y(v),RIGHT,y(v)),fill=col,width=2)
def closed_at(p,as_of):
    return finite(p.get("exit_ts")) and p["entry_ts"]<=p["exit_ts"]<=as_of
def execution_evidence(db,p,as_of,lab=False):
    """Only persisted matching-source fill evidence, never guessed from OHLC."""
    result={}
    if lab or not p.get("id") or not exists(db,"research_fill_evidence"):return result
    for row in db.execute("SELECT * FROM research_fill_evidence WHERE trade_id=?",(p["id"],)):
        r=dict(row);leg=r.get("leg")
        if leg not in ("entry","exit") or r.get("source_symbol")!=p["symbol"]:continue
        if leg=="exit" and not closed_at(p,as_of):continue
        if not finite(r.get("observed_ts")) or not 0<=r["observed_ts"]<=as_of or not positive(r.get("observed_price")):continue
        fill=p.get("entry" if leg=="entry" else "exit_price")
        if not positive(fill) or not positive(r.get("fill_price")) or not math.isclose(fill,r["fill_price"],rel_tol=1e-9):continue
        result[leg]=r
    return result
def stop_metrics(p,evidence,as_of):
    if not closed_at(p,as_of) or not positive(p.get("exit_price")):return {}
    if p.get("side") not in ("long","short"):return {}
    sign=1 if p["side"]=="long" else -1
    result={}
    fill=p["exit_price"];stop=p.get("stop")
    if str(p.get("reason","")).lower() in ("stop","sl","stop_loss") and positive(stop):
        result["stop_overrun_pct"]=100*sign*(stop-fill)/stop
    obs=evidence.get("exit",{}).get("observed_price")
    if positive(obs):
        result["observed"]=obs
        result["model_slippage_pct"]=100*sign*(obs-fill)/obs
        if "stop_overrun_pct" in result:result["trigger_overrun_pct"]=100*sign*(stop-obs)/stop
    return result
def current_mark(p,as_of):
    s=p.get("chart_snapshot") or {}
    t,v=s.get("mark_ts"),s.get("mark_price")
    if closed_at(p,as_of) or s.get("mark_status")!="fresh" or not positive(v) or not finite(t) or not p["entry_ts"]<=t<=as_of or as_of-t>30:return None
    return v
def level_labels(d,p,as_of,y):
    levels=[("ENTRY",p.get("entry"),TEXT),("SL",p.get("stop"),RED),("TP",p.get("target"),GREEN)]
    if closed_at(p,as_of):levels.append(("EXIT",p.get("exit_price"),BLUE))
    elif current_mark(p,as_of) is not None:levels.append(("CURRENT",current_mark(p,as_of),GOLD))
    levels=sorted(((y(v),name,v,col) for name,v,col in levels if positive(v)),key=lambda a:a[0])
    ys=[]
    for yy,*_ in levels:ys.append(max(TOP+20,yy,ys[-1]+64 if ys else TOP+20))
    if ys and ys[-1]>BOTTOM-22:
        shift=ys[-1]-(BOTTOM-22);ys=[v-shift for v in ys]
    for (yy,name,v,col),label_y in zip(levels,ys):
        d.line((RIGHT,yy,RIGHT+12,yy,RIGHT+28,label_y),fill=col,width=2)
        d.rounded_rectangle((RIGHT+30,label_y-26,W-38,label_y+26),radius=6,fill="#213044",outline=col,width=1)
        text(d,(RIGHT+40,label_y-23),name,18,col,True)
        label(d,(RIGHT+40,label_y-1),price(v),W-RIGHT-84,19,col,True)
def evidence_markers(d,p,evidence,as_of,t0,t1,x,y):
    for leg,r in evidence.items():
        t,v=r["observed_ts"],r["observed_price"]
        if t0<=t<=min(as_of,t1):
            xx,yy=x(t),y(v)
            d.polygon([(xx,yy-9),(xx+9,yy),(xx,yy+9),(xx-9,yy)],fill=GOLD,outline=BG)
def trade_footer(d,p,evidence,as_of,coverage):
    closed=closed_at(p,as_of)
    reason=str(p.get("reason") or "unknown").replace("_"," ").upper()
    pnl=p.get("realized",p.get("net_pnl")) if closed else None
    col=GREEN if finite(pnl) and pnl>0 else RED if finite(pnl) and pnl<0 else TEXT
    d.rounded_rectangle((28,860,W-28,1280),radius=18,fill=PANEL)
    snapshot=p.get("chart_snapshot") if not closed else None
    label(d,(48,879),("CLOSED  ·  "+reason+"  ·  "+usd(pnl)) if closed else "OPEN PAPER TRADE · REQUEST SNAPSHOT" if snapshot is not None else "PAPER ENTRY · EVENT SNAPSHOT",W-96,38,col,True)
    end=p["exit_ts"] if closed else None
    elapsed=int(max(0,(end if closed else as_of)-p["entry_ts"])) if closed or snapshot is not None else None
    duration=f"{elapsed//3600}h {elapsed%3600//60}m {elapsed%60}s" if elapsed is not None else "N/A"
    lines=[
      "Entry: "+uk(p["entry_ts"],"%d %b %H:%M:%S")+" UK   |   Exit: "+(uk(end,"%d %b %H:%M:%S")+" UK" if closed else "not shown"),
      "Holding: "+duration+"   |   Fees: "+usd(sum(p[k] for k in (("entry_fee","exit_fee") if closed else ("entry_fee",)) if finite(p.get(k)))) if finite(p.get("entry_fee")) and (not closed or finite(p.get("exit_fee"))) else "Holding: "+duration+"   |   Fees: unavailable",
    ]
    if snapshot is not None:
        mark=current_mark(p,as_of)
        if mark is not None:
            lines.append("Current "+price(mark)+" · observed "+uk(snapshot["mark_ts"],"%H:%M:%S")+" UK · est. P&L "+usd(snapshot.get("unrealized_estimate")))
            sign=1 if p["side"]=="long" else -1
            risk=abs(p["entry"]-p["stop"])
            rr=sign*(mark-p["entry"])/risk if risk else 0
            lines.append(f"Gross R {rr:+.2f} · Distance to TP {100*sign*(p['target']-mark)/mark:+.2f}% · SL {100*sign*(mark-p['stop'])/mark:+.2f}%")
        else:lines.append("Current price / estimated P&L unavailable: "+str(snapshot.get("mark_status","missing")))
        lines.append("Tick coverage: "+str(snapshot.get("coverage","unverified")).replace("_"," "))
    m=stop_metrics(p,evidence,as_of)
    if "stop_overrun_pct" in m:lines.append(f"Stop-to-fill adverse difference: {m['stop_overrun_pct']:+.3f}%")
    if "observed" in m:
        lines.append("Observed exit: "+price(m["observed"])+f"   |   Model slippage (adverse): {m['model_slippage_pct']:+.3f}%")
    elif closed:lines.append("Observed exit evidence unavailable; model slippage not inferred.")
    if evidence and snapshot is None:lines.append("Gold diamond = recorded market observation; blue = simulated exit")
    lines.append(coverage)
    for i,line in enumerate(lines[:6]):label(d,(50,947+i*52),line,W-100,26,MUTED)
def markers(d,p,as_of,t0,t1,x,y):
    if not p:return
    mark=current_mark(p,as_of)
    if mark is not None:
        d.line((LEFT,y(mark),RIGHT,y(mark)),fill=GOLD,width=2)
    for leg,t,v,col in (("entry",p.get("entry_ts"),p.get("entry"),GREEN if p["side"]=="long" else RED),("exit",p.get("exit_ts"),p.get("exit_price"),BLUE)):
        if finite(t) and positive(v) and t0<=t<=min(t1,as_of):
            xx,yy=x(t),y(v)
            if leg=="exit":d.line((LEFT,yy,RIGHT,yy),fill=BLUE,width=2)
            d.line((xx,TOP,xx,BOTTOM),fill=col,width=3)
            # Ring remains visible even when observed-price diamond overlaps.
            d.ellipse((xx-15,yy-15,xx+15,yy+15),outline=col,width=5)
            action=("BUY" if p["side"]=="long" else "SELL") if leg=="entry" else ("SELL" if p["side"]=="long" else "BUY")
            name=action+" TO OPEN" if leg=="entry" else action+" TO CLOSE"
            bw,bh=310,100
            bx=max(LEFT+8,min(RIGHT-bw-8,xx-bw-25 if xx>LEFT+bw+30 else xx+25))
            by=max(TOP+8,min(BOTTOM-bh-8,yy-124 if leg=="entry" else yy+26))
            d.line((xx,yy,bx+bw if bx<xx else bx,by+bh/2),fill=col,width=3)
            d.rounded_rectangle((bx,by,bx+bw,by+bh),radius=8,fill=BG,outline=col,width=2)
            label(d,(bx+10,by+5),name,bw-20,23,col,True)
            label(d,(bx+10,by+35),price(v),bw-20,26,TEXT,True)
            text(d,(bx+10,by+68),uk(t,"%H:%M:%S")+" UK · paper fill",20,TEXT)
def missing_candle_slots(rows,frame,as_of):
    """Count actual missing closed intervals, including the unrecorded tail."""
    if not rows:return []
    end=int(as_of//frame)*frame
    present={r["ts"] for r in rows}
    return [t for t in range(int(rows[0]["ts"]),end,frame) if t not in present]

def refresh_trade_candles(symbol,frame,end):
    """Bounded read-only chart refresh; never writes strategy candle history."""
    import httpx
    from market_feed import valid_candles
    venue,raw=symbol.split(":",1)
    if venue not in ("BINANCE","BITUNIX") or frame not in (60,300,900):
        return []
    interval={60:"1m",300:"5m",900:"15m"}[frame]
    with httpx.Client(timeout=3,follow_redirects=False) as client:
        if venue=="BINANCE":
            response=client.get("https://fapi.binance.com/fapi/v1/klines",params={"symbol":raw,"interval":interval,"endTime":int(end*1000)-1,"limit":100})
            response.raise_for_status()
            rows=valid_candles([(x[0]/1000,*x[1:6]) for x in response.json()],frame,end)
        else:
            from native_paper import parse_chart_candles
            response=client.get("https://fapi.bitunix.com/api/v1/futures/market/kline",params={"symbol":raw,"interval":interval,"endTime":int(end*1000),"limit":100,"type":"LAST_PRICE"})
            response.raise_for_status()
            rows,_,_=parse_chart_candles(response.json(),frame,end)
    return [dict(zip(("ts","open","high","low","close","volume"),r)) for r in rows]

def trade_candle_window(db,symbol,frame,as_of,p,review_as_of=None,refresh=None):
    """Zoom to execution and never draw an unfinished bar as completed.
    A closed review may include its completed exit bar, explicitly retrospective.
    The execution cutoff is unchanged and never used to alter the ledger.
    """
    rows=read_candles(db,symbol,frame,as_of)
    if not p or not finite(p.get("entry_ts")) or p["entry_ts"]>as_of:
        return rows,False
    start=int(p["entry_ts"]//frame)*frame-6*frame
    refreshed={}
    exit_end=int(p["exit_ts"]//frame)*frame+frame if closed_at(p,as_of) else None
    end=int(as_of//frame)*frame
    review_end=exit_end if exit_end and finite(review_as_of) and exit_end<=review_as_of else end
    needs_refresh=not rows or bool(missing_candle_slots([r for r in rows if r["ts"]>=start],frame,as_of)) or rows[-1]["ts"]+frame<end
    if review_end>end and not any(r["ts"]==exit_end-frame for r in read_candles(db,symbol,frame,review_end,limit=1)):
        needs_refresh=True
    if refresh and needs_refresh:
        try:
            refreshed={r["ts"]:r for r in refresh(symbol,frame,review_end)
                       if start<=r["ts"] and r["ts"]+frame<=review_end and r["ts"]%frame==0
                       and all(positive(r.get(k)) for k in ("open","high","low","close"))
                       and r["low"]<=min(r["open"],r["close"])<=max(r["open"],r["close"])<=r["high"]
                       and finite(r.get("volume")) and r["volume"]>=0}
            merged={t:r for t,r in refreshed.items() if t+frame<=as_of}
            merged.update({r["ts"]:r for r in rows})
            rows=[merged[t] for t in sorted(merged)]
            log.info("CHART CANDLE REFRESH | symbol=%s frame=%d valid=%d",symbol,frame,len(refreshed))
        except Exception as exc:
            log.warning("CHART CANDLE REFRESH unavailable | symbol=%s frame=%d error=%s",symbol,frame,type(exc).__name__)
    zoom=[r for r in rows if r["ts"]>=start]
    if len(zoom)>=3 and zoom[0]["ts"]<=p["entry_ts"]:
        rows=zoom
    retrospective=False
    if closed_at(p,as_of) and finite(review_as_of):
        exit_start=int(p["exit_ts"]//frame)*frame
        exit_end=exit_start+frame
        if exit_end>as_of and exit_end<=review_as_of:
            extra=read_candles(db,symbol,frame,exit_end,limit=1)
            row=extra[0] if extra and extra[0]["ts"]==exit_start else refreshed.get(exit_start)
            if row:
                rows=rows+[row]
                retrospective=True
    return rows,retrospective

def candle_image(db,symbol,frame,as_of,p=None,indicators=(),review_as_of=None,refresh=None):
    rows,retrospective=trade_candle_window(db,symbol,frame,as_of,p,review_as_of,refresh=refresh)
    if len(rows)<3 or as_of-(rows[-1]["ts"]+frame)>2*frame:return None
    if p and (not finite(p.get("entry_ts")) or p["entry_ts"]>as_of):return None
    t0=rows[0]["ts"];t1=max(rows[-1]["ts"]+frame,as_of+(frame*.6 if p else 0))
    if p and p["entry_ts"]<t0:return None
    evidence=execution_evidence(db,p,as_of) if p else {}
    vals=[r[k] for r in rows for k in ("low","high")]
    if p:
        vals.extend(p[k] for k in ("entry","stop","target") if positive(p.get(k)))
        if positive(p.get("exit_price")) and finite(p.get("exit_ts")) and p["exit_ts"]<=as_of:vals.append(p["exit_price"])
    vals.extend(r["observed_price"] for r in evidence.values())
    if p and current_mark(p,as_of) is not None:vals.append(current_mark(p,as_of))
    tf=next((k for k,v in FRAMES.items() if v==frame),str(frame)+"s")
    ema=ema_points(rows,frame) if "ema" in indicators else []
    rsi=rsi_points(rows,frame) if "rsi" in indicators else []
    # EMA only after a contiguous warmup; RSI never spans a missing candle.
    if ema:vals.extend(v for v in ema if v is not None)
    name=(p or {}).get("strategy_name") or (p or {}).get("name") or ""
    im,d=canvas(symbol+"  ·  "+tf+(("  ·  "+str(p["side"]).upper()) if p else ""),
        ("Execution zoom · same-venue candles · "+uk(as_of,"%H:%M:%S")+" UK" if p else "Recorded venue-specific completed candles  |  "+uk(as_of)+" UK"),name,trade=bool(p))
    x,y=axis(d,vals,t0,t1,trade=bool(p))
    if p and closed_at(p,as_of) and retrospective:
        d.rectangle((x(p["exit_ts"]),TOP,RIGHT,BOTTOM),fill="#202b3c")
    coverage_end=max(as_of,rows[-1]["ts"]+frame) if retrospective else as_of
    missing=missing_candle_slots(rows,frame,coverage_end)
    for ts in missing:
        d.rectangle((x(ts),TOP,x(ts+frame),BOTTOM),fill="#202736")
        d.line((x(ts),BOTTOM-12,x(ts+frame),BOTTOM-12),fill=GOLD,width=3)
    overlays(d,p,as_of,t0,t1,x,y)
    half=max(2,min(11,(RIGHT-LEFT)*frame/max(frame,t1-t0)*.34))
    for r in rows:
        xx=x(r["ts"]+frame/2);col=GREEN if r["close"]>=r["open"] else RED
        d.line((xx,y(r["high"]),xx,y(r["low"])),fill=col,width=3)
        a,b=sorted((y(r["open"]),y(r["close"])))
        d.rectangle((xx-half,a,xx+half,max(a+2,b)),fill=col)
    if ema:
        line_series(d,rows,ema,lambda t:x(t+frame/2),y,frame,GOLD)
        text(d,(LEFT,TOP+14),"EMA 21" if any(v is not None for v in ema) else "EMA 21 unavailable",22,GOLD,True)
    markers(d,p,as_of,t0,t1,x,y)
    if p:
        evidence_markers(d,p,evidence,as_of,t0,t1,x,y)
        level_labels(d,p,as_of,y)
    if rsi:
        d.line((LEFT,758,RIGHT,758),fill=GRID,width=1)
        line_series(d,rows,rsi,lambda t:x(t+frame/2),lambda v:825-v*.9,frame,GOLD)
        text(d,(LEFT,733),"RSI 14" if any(v is not None for v in rsi) else "RSI 14 unavailable",22,GOLD)
    elif all(finite(r.get("volume")) and r["volume"]>=0 for r in rows):
        maximum=max(r["volume"] for r in rows) or 1.
        for r in rows:
            xx=x(r["ts"]+frame/2);h=78*r["volume"]/maximum
            d.rectangle((xx-half,825-h,xx+half,825),fill=GREEN if r["close"]>=r["open"] else RED)
        text(d,(LEFT,733),"RECORDED VOLUME",20,MUTED)
    gaps=len(missing)
    lines=[]
    if p:
        lines.append("ENTRY "+price(p.get("entry"))+"    STOP "+price(p.get("stop"))+"    TARGET "+price(p.get("target")))
        if finite(p.get("exit_ts")) and p["exit_ts"]<=as_of:lines.append("EXIT "+price(p.get("exit_price"))+"    REALISED "+usd(p.get("realized",p.get("net_pnl"))))
        else:lines.append("Paper execution  |  "+str(p.get("account_id",""))[:12]+"  |  no future candles")
    else:lines.extend(["Market chart · completed bars only","No exchange substitution · no trade simulated"])
    lines.append(f"{len(rows)} candles  |  {gaps} discontinuities  |  UK timestamps")
    if p:
        note=" | exit bar review only" if retrospective else " | open bar excluded"
        status=f"{len(rows)} closed {tf} bars | {gaps} missing"
        if gaps:status+=" (gold baseline)"
        trade_footer(d,p,evidence,as_of,status+note)
    else:footer(d,lines)
    return png(im)
def lab_image(db,symbol,as_of,p=None):
    if not exists(db,"oflab_history"):return None
    if p and (not finite(p.get("entry_ts")) or p["entry_ts"]>as_of):return None
    raw=list(reversed([dict(r) for r in db.execute("SELECT ts,payload FROM oflab_history WHERE symbol=? AND venue='BITUNIX' AND ts<=? ORDER BY ts DESC LIMIT 100",(symbol,as_of))]))
    rows=[]
    for row in raw:
        j=json.loads(row["payload"]);rows.append({"ts":row["ts"],**j})
    valid=[r for r in rows if r.get("trade_fresh") and positive(r.get("price"))]
    if len(valid)<3 or as_of-valid[-1]["ts"]>45:return None
    t0=rows[0]["ts"];t1=max(rows[-1]["ts"],as_of)
    vals=[r["price"] for r in valid]
    if p:
        vals.extend(p[k] for k in ("entry","stop","target") if positive(p.get(k)))
        if finite(p.get("exit_ts")) and p["exit_ts"]<=as_of and positive(p.get("exit_price")):vals.append(p["exit_price"])
    im,d=canvas("BITUNIX:"+symbol,"Order Flow Lab · sampled trade-price checkpoints · "+uk(as_of)+" UK","Not OHLC · reported trade side is unverified",trade=bool(p))
    x,y=axis(d,vals,t0,t1,trade=bool(p));overlays(d,p,as_of,t0,t1,x,y)
    prev=None;gaps=0
    for r in rows:
        if not r.get("trade_fresh") or not positive(r.get("price")):prev=None;gaps+=1;continue
        pt=(x(r["ts"]),y(r["price"]))
        if prev and r["ts"]-prev["ts"]<=25 and r.get("run_id") and r.get("run_id")==prev.get("run_id") and r.get("segment")==prev.get("segment"):
            d.line((x(prev["ts"]),y(prev["price"]),*pt),fill=GREEN,width=4)
        else:d.ellipse((pt[0]-4,pt[1]-4,pt[0]+4,pt[1]+4),fill=GREEN);gaps+=int(prev is not None)
        prev=r
    markers(d,p,as_of,t0,t1,x,y)
    if p:level_labels(d,p,as_of,y)
    cv=[r["cvd_reported_side"] for r in valid if finite(r.get("cvd_reported_side"))]
    if cv:
        lo,hi=min(cv),max(cv);scale=max(1e-12,hi-lo)
        text(d,(LEFT,735),"REPORTED-SIDE CVD · NOT VERIFIED AGGRESSOR FLOW",21,GOLD)
        prev=None
        for r in rows:
            v=r.get("cvd_reported_side")
            if not r.get("trade_fresh") or not finite(v):prev=None;continue
            pt=(x(r["ts"]),825-(v-lo)/scale*55)
            if prev and r["ts"]-prev[0]["ts"]<=25 and r.get("run_id") and r["run_id"]==prev[0].get("run_id") and r.get("segment")==prev[0].get("segment"):d.line((*prev[1],*pt),fill=GOLD,width=3)
            prev=(r,pt)
    lines=["POC "+price(valid[-1].get("poc"))+"  |  Last "+price(valid[-1]["price"])]
    if p:lines.append("ENTRY "+price(p.get("entry"))+"  STOP "+price(p.get("stop"))+"  TARGET "+price(p.get("target")))
    else:lines.append("Independent Bitunix observations · no Binance price substitution")
    lines.append(f"{len(valid)} fresh observations  |  {gaps} discontinuities  |  provisional paper data")
    if p:trade_footer(d,p,{},as_of,f"{len(valid)} recorded checkpoints | {gaps} gaps | provisional sampled marks")
    else:footer(d,lines)
    return png(im)
def execution_only(db,p,as_of,lab=False):
    # No candles or price trajectory are invented. Require a recorded trade ID.
    if not p.get("id") or not finite(p.get("entry_ts")) or p["entry_ts"]>as_of:return None
    evidence=execution_evidence(db,p,as_of,lab)
    vals=[p[k] for k in ("entry","stop","target")]
    if closed_at(p,as_of) and positive(p.get("exit_price")):vals.append(p["exit_price"])
    vals.extend(r["observed_price"] for r in evidence.values())
    if current_mark(p,as_of) is not None:vals.append(current_mark(p,as_of))
    t0=min([p["entry_ts"]]+[r["observed_ts"] for r in evidence.values()])-30
    t1=max(as_of,t0+60)
    im,d=canvas(p["symbol"]+"  ·  "+str(p["side"]).upper(),"EXECUTION RECORD ONLY · market candles unavailable","No market path inferred or other exchange substituted",trade=True)
    x,y=axis(d,vals,t0,t1,trade=True)
    for k,col in (("entry",TEXT),("stop",RED),("target",GREEN)):d.line((LEFT,y(p[k]),RIGHT,y(p[k])),fill=col,width=2)
    markers(d,p,as_of,t0,t1,x,y)
    evidence_markers(d,p,evidence,as_of,t0,t1,x,y);level_labels(d,p,as_of,y)
    text(d,(LEFT,760),"Recorded execution points and planned levels only",28,MUTED,True)
    trade_footer(d,p,evidence,as_of,"No sufficient matching market history at cutoff · no candles drawn")
    return png(im)
def chart(db,p,lab=False,as_of=None,review_as_of=None,refresh=None):
    as_of=float(as_of if as_of is not None else p.get("exit_ts") or p["entry_ts"])
    if not all(positive(p.get(k)) for k in ("entry","stop","target")):return None
    if p.get("side") not in ("long","short"):return None
    if not finite(p.get("entry_ts")) or p["entry_ts"]>as_of:return None
    if lab:
        image=lab_image(db,p["symbol"],as_of,p)
        if image:return image
    else:
        frame=next((f for f in FRAMES.values() if (as_of-p["entry_ts"])/f<=80),86400)
        for candidate in (f for f in FRAMES.values() if f>=frame):
            image=candle_image(db,p["symbol"],candidate,as_of,p,review_as_of=review_as_of,refresh=refresh if candidate==frame else None)
            if image:
                log.info("CHART PRO SOURCE | symbol=%s requested_frame=%s actual_frame=%s",p["symbol"],frame,candidate)
                return image
    log.info("CHART PRO SOURCE | symbol=%s mode=execution_only",p["symbol"])
    return execution_only(db,p,as_of,lab)
def equity_chart(db,account,as_of=None):
    if not exists(db,"research_equity_history"):return None
    as_of=time.time() if as_of is None else as_of
    rows=list(reversed([dict(r) for r in db.execute("SELECT ts,equity,stale_positions FROM research_equity_history WHERE account_id=? AND ts<=? ORDER BY ts DESC LIMIT 500",(account,as_of))]))
    valid=[r for r in rows if finite(r["equity"]) and not r["stale_positions"]]
    if len(valid)<3:return None
    im,d=canvas("Strategy equity  ·  "+account[:12],"Recorded forward equity · up to 500 snapshots","Stale observations and time gaps excluded")
    x,y=axis(d,[r["equity"] for r in valid],rows[0]["ts"],rows[-1]["ts"])
    peak=None;drawdown=0.;prev=None
    for r in rows:
        if not finite(r["equity"]) or r["stale_positions"]:prev=None;continue
        v=r["equity"];peak=v if peak is None else max(peak,v);drawdown=max(drawdown,peak-v)
        pt=(x(r["ts"]),y(v))
        if prev and r["ts"]-prev[0]<=900:d.line((*prev[1],*pt),fill=GREEN,width=4)
        else:d.ellipse((pt[0]-4,pt[1]-4,pt[0]+4,pt[1]+4),fill=GREEN)
        prev=(r["ts"],pt)
    footer(d,["Latest recorded equity: "+price(valid[-1]["equity"])+" USD","Observed-window peak-to-trough drawdown: "+price(drawdown)+" USD",f"{len(valid)} valid snapshots · not lifetime drawdown · no backtest"])
    return png(im)


def comparison_chart(db,accounts,as_of):
    if not exists(db,"research_equity_history"):return None
    series=[]
    for account in accounts:
        rows=list(reversed([dict(r) for r in db.execute("SELECT ts,equity,stale_positions FROM research_equity_history WHERE account_id=? AND ts<=? ORDER BY ts DESC LIMIT 500",(account,as_of))]))
        if sum(finite(r["equity"]) and not r["stale_positions"] for r in rows)<3:return None
        series.append((account,rows))
    vals=[r["equity"] for _,rs in series for r in rs if finite(r["equity"]) and not r["stale_positions"]]
    t0=min(rs[0]["ts"] for _,rs in series);t1=max(rs[-1]["ts"] for _,rs in series)
    im,d=canvas("Strategy equity comparison","Recorded forward equity in USD · individual observation windows","No normalisation · no backtesting")
    x,y=axis(d,vals,t0,t1)
    for i,(account,rows) in enumerate(series):
        color=(GREEN,BLUE,GOLD,RED,"#bba5fa")[i];prev=None
        for r in rows:
            if not finite(r["equity"]) or r["stale_positions"]:prev=None;continue
            pt=(x(r["ts"]),y(r["equity"]))
            if prev and r["ts"]-prev[0]<=900:d.line((*prev[1],*pt),fill=color,width=4)
            else:d.ellipse((pt[0]-4,pt[1]-4,pt[0]+4,pt[1]+4),fill=color)
            prev=(r["ts"],pt)
        text(d,(LEFT+(i%3)*370,740+(i//3)*42),account[:12],24,color,True)
    footer(d,["Equity snapshots, not realised cash balances","Different start dates and missing intervals are not interpolated","All series required · up to 500 observations each"])
    return png(im)

def movers_chart(db,symbols,as_of,mode):
    """A bounded scanner-universe snapshot, not an exchange-wide ranking."""
    rows=[]
    for symbol in symbols[:40]:
        bars=read_candles(db,symbol,3600,as_of,1)
        if not bars:continue
        b=bars[-1]
        # Require the latest completed hour; older candles aren't ranked.
        if b["ts"]+3600!=int(as_of//3600)*3600:continue
        rows.append((symbol,100*(b["close"]/b["open"]-1)))
    if mode=="gainers":rows=sorted((r for r in rows if r[1]>0),key=lambda r:-r[1])[:12]
    elif mode=="losers":rows=sorted((r for r in rows if r[1]<0),key=lambda r:r[1])[:12]
    else:rows=sorted(rows,key=lambda r:-abs(r[1]))[:12]
    if not rows:return None
    im,d=canvas("Market "+("heatmap" if mode=="heatmap" else mode),"Current scanner subset · completed 1h candle change","Not exchange-wide 24h rankings")
    if mode=="heatmap":
        for i,(symbol,v) in enumerate(rows):
            xx=55+(i%3)*447;yy=215+(i//3)*151
            d.rounded_rectangle((xx,yy,xx+420,yy+130),radius=12,fill="#193e36" if v>=0 else "#3e2735")
            label(d,(xx+18,yy+18),symbol,380,25,TEXT,True)
            text(d,(xx+18,yy+58),f"{v:+.2f}%",38,GREEN if v>=0 else RED,True)
    else:
        maximum=max(abs(v) for _,v in rows) or 1.
        for i,(symbol,v) in enumerate(rows):
            yy=207+i*50
            label(d,(55,yy),symbol,350,24,TEXT,True)
            d.rounded_rectangle((425,yy+5,425+730*abs(v)/maximum,yy+32),radius=5,fill=GREEN if v>=0 else RED)
            text(d,(W-65,yy),f"{v:+.2f}%",24,GREEN if v>=0 else RED,anchor="ra")
    footer(d,[f"{len(rows)} shown · {len(symbols)} scanner symbols considered","Only symbols with latest completed 1h bars qualify","As of "+uk(as_of)+" UK · no substitution"])
    return png(im)


def append_integrity_panel(db,p,image,as_of):
    """Retrospective independent observation panel, separate from signal chart.
    No price path is inferred from sampled points; the official exit candle
    is explicitly post-event data, never passed back into the strategy engine."""
    from research_integrity_audit import trade_report
    audits=trade_report(db,p["id"]) if p.get("id") else []
    audits=[a for a in audits if a["leg"]=="entry" or closed_at(p,as_of)]
    if not audits:return image
    original=Image.open(io.BytesIO(image)).convert("RGB")
    h=original.height
    im=Image.new("RGB",(W,h+470),BG);im.paste(original,(0,0));d=ImageDraw.Draw(im)
    d.rounded_rectangle((28,h+12,W-28,h+448),radius=18,fill=PANEL)
    text(d,(48,h+28),"EXCHANGE RECONCILIATION  /  RETROSPECTIVE",29,TEXT,True)
    y0=h+76
    for a in audits:
        payload=a["payload"];status=a["status"]
        col=GREEN if status=="matched_observation" else RED if status=="disputed" else GOLD
        label(d,(50,y0),a["leg"].upper()+" · "+status.replace("_"," ").upper()+" · "+str(payload.get("reason","")).replace("_"," "),W-100,25,col,True)
        y0+=36
    a=next((a for a in audits if a["leg"]=="exit"),audits[-1]);payload=a["payload"]
    bar=payload.get("official_bar");ticks=payload.get("tick_sample") or []
    obs=payload.get("observed_price");ts=payload.get("observed_ts")
    if bar:
        label(d,(50,h+157),"Official completed event-minute OHLC (may include later prices)",W-100,24,MUTED)
        label(d,(50,h+192),"O "+price(bar["open"])+"   H "+price(bar["high"])+"   L "+price(bar["low"])+"   C "+price(bar["close"]),W-100,24,TEXT)
    else:label(d,(50,h+157),"Official completed candle unavailable.",W-100,24,MUTED)
    valid=[r for r in ticks if positive(r.get("price")) and finite(r.get("ts"))]
    if valid and finite(ts) and positive(obs):
        left,right,top,bottom=70,W-210,h+249,h+390
        lo=min([r["price"] for r in valid]+[obs]);hi=max([r["price"] for r in valid]+[obs])
        pad=max((hi-lo)*.08,abs(hi)*.00001);lo-=pad;hi+=pad
        x=lambda t:left+(t-(ts-5))/10*(right-left)
        y=lambda v:bottom-(v-lo)/(hi-lo)*(bottom-top)
        for yy in (top,(top+bottom)/2,bottom):d.line((left,yy,right,yy),fill=GRID,width=1)
        for r in valid:
            if ts-5<=r["ts"]<=ts+5:
                xx,yy=x(r["ts"]),y(r["price"])
                d.ellipse((xx-3,yy-3,xx+3,yy+3),fill=BLUE)
        xx,yy=x(ts),y(obs)
        d.line((xx,top,xx,bottom),fill=GOLD,width=2)
        d.polygon([(xx,yy-8),(xx+8,yy),(xx,yy+8),(xx-8,yy)],fill=GOLD,outline=BG)
        text(d,(right+12,top),price(hi),20,MUTED)
        text(d,(right+12,bottom),price(lo),20,MUTED)
        text(d,(left,bottom+9),"-5s",19,MUTED);text(d,(xx,bottom+9),"event",19,GOLD,anchor="ma");text(d,(right,bottom+9),"+5s",19,MUTED,anchor="ra")
        label(d,(50,h+424),f"{len(valid)} sampled exchange trades · no interpolation · not proof of complete coverage",W-100,22,MUTED)
    else:label(d,(50,h+285),"No independent tick sample available. No market path inferred.",W-100,24,MUTED)
    return png(im)
