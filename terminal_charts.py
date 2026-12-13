"""Chart Pro. Exact recorded data, no exchange fallback or invented bars."""
import io
import math
import json
import time
from functools import lru_cache
from datetime import datetime
from zoneinfo import ZoneInfo
from PIL import Image,ImageDraw,ImageFont

BG="#0b111c";PANEL="#101c2d";TEXT="#eaf2fb";MUTED="#a1b1c5";GREEN="#43d7a5";RED="#f17489";GRID="#27384c";GOLD="#f4ba65";BLUE="#81b7ff"
W,H=1440,1060
LEFT,RIGHT,TOP,BOTTOM=78,1190,190,680
TZ=ZoneInfo("Europe/London")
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
def canvas(heading,sub,detail=""):
    im=Image.new("RGB",(W,H),BG);d=ImageDraw.Draw(im)
    d.rectangle((0,0,W,7),fill=GREEN)
    text(d,(40,26),"SHORT EDGE AI",25,GREEN,True)
    text(d,(W-40,29),"CHART PRO",24,MUTED,True,anchor="ra")
    label(d,(40,64),heading,W-80,48,TEXT,True)
    label(d,(42,126),sub,W-84,27,MUTED)
    if detail:label(d,(42,155),detail,W-84,22,MUTED)
    d.rounded_rectangle((28,180,W-28,845),radius=20,fill=PANEL)
    return im,d
def axis(d,values,t0,t1,lower=TOP,upper=BOTTOM):
    lo,hi=min(values),max(values)
    pad=max((hi-lo)*.09,abs(hi)*.0001,1e-12);lo-=pad;hi+=pad
    y=lambda v:upper-(v-lo)/(hi-lo)*(upper-lower)
    x=lambda t:LEFT+(t-t0)/max(1,t1-t0)*(RIGHT-LEFT)
    for i in range(6):
        v=lo+(hi-lo)*i/5;yy=y(v)
        d.line((LEFT,yy,RIGHT,yy),fill=GRID,width=1)
        text(d,(RIGHT+16,yy),price(v),23,MUTED,anchor="lm")
    for i in range(5):
        t=t0+(t1-t0)*i/4;xx=x(t)
        d.line((xx,lower,xx,upper),fill=GRID,width=1)
        text(d,(xx,upper+22),uk(t,"%H:%M" if t1-t0<86400 else "%d %b"),22,MUTED,anchor="ma")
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
    start=x(max(t0,et));end=x(t1)
    if start<=end:
        for v,col in ((stop,"#392638"),(target,"#163c36")):
            d.rectangle((start,min(y(entry),y(v)),end,max(y(entry),y(v))),fill=col)
    for v,col in ((entry,TEXT),(stop,RED),(target,GREEN)):
        d.line((LEFT,y(v),RIGHT,y(v)),fill=col,width=2)
def markers(d,p,as_of,t0,t1,x,y):
    if not p:return
    for label_,t,v,col in (("ENTRY",p.get("entry_ts"),p.get("entry"),TEXT),("EXIT",p.get("exit_ts"),p.get("exit_price"),BLUE)):
        if finite(t) and positive(v) and t0<=t<=min(t1,as_of):
            xx,yy=x(t),y(v);d.line((xx,TOP,xx,BOTTOM),fill=col,width=2)
            d.ellipse((xx-8,yy-8,xx+8,yy+8),fill=col,outline=BG,width=3)
            text(d,(xx,TOP+(4 if label_=="ENTRY" else 34)),label_,20,col,True,anchor="ma")
def candle_image(db,symbol,frame,as_of,p=None,indicators=()):
    rows=read_candles(db,symbol,frame,as_of)
    if len(rows)<3 or as_of-(rows[-1]["ts"]+frame)>2*frame:return None
    if p and (not finite(p.get("entry_ts")) or p["entry_ts"]>as_of):return None
    t0=rows[0]["ts"];t1=max(rows[-1]["ts"]+frame,as_of)
    vals=[r[k] for r in rows for k in ("low","high")]
    if p:
        vals.extend(p[k] for k in ("entry","stop","target") if positive(p.get(k)))
        if positive(p.get("exit_price")) and finite(p.get("exit_ts")) and p["exit_ts"]<=as_of:vals.append(p["exit_price"])
    tf=next((k for k,v in FRAMES.items() if v==frame),str(frame)+"s")
    ema=ema_points(rows,frame) if "ema" in indicators else []
    rsi=rsi_points(rows,frame) if "rsi" in indicators else []
    # EMA only after a contiguous warmup; RSI never spans a missing candle.
    if ema:vals.extend(v for v in ema if v is not None)
    name=(p or {}).get("strategy_name") or (p or {}).get("name") or ""
    im,d=canvas(symbol+"  ·  "+tf+(("  ·  "+str(p["side"]).upper()) if p else ""),
        "Recorded venue-specific candles  |  "+uk(as_of)+" UK",name)
    x,y=axis(d,vals,t0,t1)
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
    gaps=sum(b["ts"]-a["ts"]!=frame for a,b in zip(rows,rows[1:]))
    lines=[]
    if p:
        lines.append("ENTRY "+price(p.get("entry"))+"    STOP "+price(p.get("stop"))+"    TARGET "+price(p.get("target")))
        if finite(p.get("exit_ts")) and p["exit_ts"]<=as_of:lines.append("EXIT "+price(p.get("exit_price"))+"    REALISED "+usd(p.get("realized",p.get("net_pnl"))))
        else:lines.append("Paper execution  |  "+str(p.get("account_id",""))[:12]+"  |  no future candles")
    else:lines.extend(["Market chart · completed bars only","No exchange substitution · no trade simulated"])
    lines.append(f"{len(rows)} candles  |  {gaps} discontinuities  |  UK timestamps")
    footer(d,lines);return png(im)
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
    im,d=canvas("BITUNIX:"+symbol,"Order Flow Lab · sampled trade-price checkpoints · "+uk(as_of)+" UK","Not OHLC · reported trade side is unverified")
    x,y=axis(d,vals,t0,t1);overlays(d,p,as_of,t0,t1,x,y)
    prev=None;gaps=0
    for r in rows:
        if not r.get("trade_fresh") or not positive(r.get("price")):prev=None;gaps+=1;continue
        pt=(x(r["ts"]),y(r["price"]))
        if prev and r["ts"]-prev["ts"]<=25 and r.get("run_id") and r.get("run_id")==prev.get("run_id") and r.get("segment")==prev.get("segment"):
            d.line((x(prev["ts"]),y(prev["price"]),*pt),fill=GREEN,width=4)
        else:d.ellipse((pt[0]-4,pt[1]-4,pt[0]+4,pt[1]+4),fill=GREEN);gaps+=int(prev is not None)
        prev=r
    markers(d,p,as_of,t0,t1,x,y)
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
    footer(d,lines);return png(im)
def chart(db,p,lab=False,as_of=None):
    as_of=float(as_of if as_of is not None else p.get("exit_ts") or p["entry_ts"])
    if not all(positive(p.get(k)) for k in ("entry","stop","target")):return None
    if lab:return lab_image(db,p["symbol"],as_of,p)
    frame=next((f for f in FRAMES.values() if (as_of-p["entry_ts"])/f<=80),86400)
    return candle_image(db,p["symbol"],frame,as_of,p)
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
