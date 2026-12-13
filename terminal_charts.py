"""Read-only chart jobs. No external data retrieval, no synthetic prices."""
import io
import math
import json
from datetime import datetime
from zoneinfo import ZoneInfo
from PIL import Image,ImageDraw,ImageFont
from terminal_notifications import num

BG="#0b1220";PANEL="#142033";TEXT="#eff6ff";MUTED="#9cacc1";GREEN="#47dfad";RED="#f47a8d";GRID="#2c3c52"
def font(size,bold=False):
    try:return ImageFont.truetype("DejaVuSans-Bold.ttf" if bold else "DejaVuSans.ttf",size)
    except OSError:return ImageFont.load_default()
def text(d,xy,s,size=20,color=TEXT,bold=False):
    d.text(xy,str(s),fill=color,font=font(size,bold))
def png(im):
    b=io.BytesIO();im.save(b,format="PNG",optimize=True);return b.getvalue()
def canvas(heading,sub):
    im=Image.new("RGB",(900,540),BG);d=ImageDraw.Draw(im)
    text(d,(30,20),"SHORT EDGE AI  /  TERMINAL 4.0",18,GREEN,True)
    text(d,(30,52),heading[:65],30,TEXT,True)
    text(d,(30,94),sub[:110],15,MUTED)
    d.rounded_rectangle((25,130,875,475),radius=14,fill=PANEL)
    return im,d
def exists(db,table):
    from assistant_queries import _exists
    return _exists(db,table)
def chart(db,p,lab=False,as_of=None):
    as_of=float(as_of if as_of is not None else p.get("exit_ts") or p["entry_ts"])
    entry=p.get("entry");stop=p.get("stop");target=p.get("target")
    if not all(isinstance(x,(int,float)) and math.isfinite(x) and x>0 for x in (entry,stop,target)):return None
    if lab:
        if not exists(db,"oflab_history"):return None
        rows=[]
        for r in db.execute("SELECT ts,payload FROM oflab_history WHERE symbol=? AND venue='BITUNIX' AND ts<=? ORDER BY ts DESC LIMIT 100",(p["symbol"],as_of)):
            j=json.loads(r["payload"])
            if j.get("trade_fresh") and isinstance(j.get("price"),(int,float)) and j["price"]>0:
                rows.append((r["ts"],j["price"],j.get("segment"),j.get("run_id")))
        rows=list(reversed(rows))
        if len(rows)<3:return None
        im,d=canvas(p["symbol"]+"  ·  "+p["side"].upper(),"BITUNIX observed price checkpoints · not OHLC · gaps not reconstructed")
        values=[x[1] for x in rows]+[entry,stop,target];lo,hi=min(values),max(values)
        if hi<=lo:return None
        y=lambda v:445-(v-lo)/(hi-lo)*280
        x=lambda t:50+(t-rows[0][0])/max(1,rows[-1][0]-rows[0][0])*675
        for a,b in zip(rows,rows[1:]):
            if b[0]-a[0]<=25 and a[2:]==b[2:] and a[3] is not None:d.line((x(a[0]),y(a[1]),x(b[0]),y(b[1])),fill=GREEN,width=3)
            else:d.ellipse((x(b[0])-3,y(b[1])-3,x(b[0])+3,y(b[1])+3),fill=GREEN)
        for v,label,color in [(entry,"ENTRY",TEXT),(stop,"STOP",RED),(target,"TARGET",GREEN)]:
            d.line((45,y(v),735,y(v)),fill=color,width=1);text(d,(740,y(v)-9),label+" "+num(v),13,color)
        text(d,(30,493),"Provisional paper model · recorded checkpoints only",17,MUTED)
        return png(im)
    if not exists(db,"historical_candles"):return None
    frame=next((f for f in (60,300,900,3600,14400,86400) if (as_of-p["entry_ts"])/f<=80),86400)
    rows=[dict(r) for r in db.execute("SELECT ts,open,high,low,close FROM historical_candles WHERE symbol=? AND frame=? AND ts<=? ORDER BY ts DESC LIMIT 100",(p["symbol"],frame,as_of-frame))]
    rows=list(reversed(rows))
    if len(rows)<3 or as_of-(rows[-1]["ts"]+frame)>2*frame:return None
    vals=[x[k] for x in rows for k in ("low","high")]+[entry,stop,target]
    if not all(math.isfinite(v) and v>0 for v in vals):return None
    lo,hi=min(vals),max(vals)
    if hi<=lo:return None
    im,d=canvas(p["symbol"]+"  ·  "+p["side"].upper(),f"Recorded {frame//60}m candles · exact stored venue series · paper only")
    y=lambda v:445-(v-lo)/(hi-lo)*280
    first=rows[0]["ts"];last=rows[-1]["ts"]
    span=max(frame,last-first);x=lambda t:50+(t-first)/span*670
    width=max(2,min(10,330*frame/span))
    for r in rows:
        xx=x(r["ts"]);color=GREEN if r["close"]>=r["open"] else RED
        d.line((xx,y(r["high"]),xx,y(r["low"])),fill=color,width=2)
        a,b=sorted((y(r["open"]),y(r["close"])))
        d.rectangle((xx-width,a,xx+width,max(a+1,b)),fill=color)
    for v,label,color in [(entry,"ENTRY",TEXT),(stop,"STOP",RED),(target,"TARGET",GREEN)]:
        d.line((45,y(v),735,y(v)),fill=color,width=1);text(d,(740,y(v)-9),label+" "+num(v),13,color)
    gaps=sum(b["ts"]-a["ts"]!=frame for a,b in zip(rows,rows[1:]))
    text(d,(30,493),f"{len(rows)} recorded candles · {gaps} gaps · no price substitution",17,MUTED)
    return png(im)
def equity_chart(db,account):
    if not exists(db,"research_equity_history"):return None
    rows=list(reversed([dict(r) for r in db.execute("SELECT ts,equity,stale_positions FROM research_equity_history WHERE account_id=? ORDER BY ts DESC LIMIT 500",(account,))]))
    valid=[r for r in rows if r["equity"] is not None and not r["stale_positions"] and math.isfinite(r["equity"])]
    if len(valid)<3:return None
    lo=min(r["equity"] for r in valid);hi=max(r["equity"] for r in valid)
    if hi==lo:hi+=1;lo-=1
    im,d=canvas("Recorded equity  ·  "+account[:12],"Forward research snapshots · stale observations excluded")
    t0,t1=rows[0]["ts"],rows[-1]["ts"];x=lambda t:50+(t-t0)/max(1,t1-t0)*675;y=lambda v:445-(v-lo)/(hi-lo)*280
    prev=None
    for r in rows:
        if r["equity"] is None or r["stale_positions"] or not math.isfinite(r["equity"]):prev=None;continue
        pt=(x(r["ts"]),y(r["equity"]))
        if prev and r["ts"]-prev[0]<=900:d.line((*prev[1],*pt),fill=GREEN,width=3)
        else:d.ellipse((pt[0]-2,pt[1]-2,pt[0]+2,pt[1]+2),fill=GREEN)
        prev=(r["ts"],pt)
    text(d,(740,155),num(hi),16);text(d,(740,438),num(lo),16)
    text(d,(30,493),f"{len(valid)} non-stale observations · no backtest",17,MUTED)
    return png(im)
