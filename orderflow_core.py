"""Live-only analytics. No exchange orders, backtests or legacy scanner imports."""
from collections import OrderedDict, deque
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
from decimal import Decimal, ROUND_FLOOR
import math
import time

MARKETS={"BTCUSDT":200,"ETHUSDT":200,"SOLUSDT":100,"XRPUSDT":100}
FRAMES=(15,30,60,180,300,900)
VENUES=("BITUNIX","BINANCE")
MAX_LEVELS=12000

def number(value):
    n=float(value)
    if not math.isfinite(n) or n<=0: raise ValueError("Nonpositive/nonfinite market value")
    return n

def timestamp(value):
    if isinstance(value,str) and "T" in value:
        t=datetime.fromisoformat(value.replace("Z","+00:00"))
        if t.tzinfo is None: raise ValueError("Missing timezone")
        return t.timestamp()
    return number(value)/1000

def parse(venue,msg):
    """Bitunix reports filled side; taker semantics require independent validation.
    Binance aggTrade is aggregated executed volume, not individual fills."""
    if venue=="BITUNIX":
        symbol=msg.get("symbol")
        if symbol not in MARKETS: return []
        ch=msg.get("ch")
        if ch=="trade":
            rows=[]
            for i,r in enumerate(msg["data"]):
                side=r["s"].lower()
                if side not in ("buy","sell"): raise ValueError("Unknown side")
                rows.append({"kind":"trade","venue":venue,"symbol":symbol,"ts":timestamp(r["t"]),
                    "price":number(r["p"]),"qty":number(r["v"]),"side":side,
                    "id":str(r["id"]) if r.get("id") is not None else None,"published_ts":timestamp(msg["ts"])})
            return rows
        if ch=="price":
            r=msg["data"]
            rate=float(r["fr"])
            if not math.isfinite(rate):raise ValueError("Invalid funding rate")
            return [{"kind":"stream_price","venue":venue,"symbol":symbol,"ts":timestamp(msg["ts"]),
                "reported_market_price":number(r["mp"]),"index_price":number(r["ip"]),"funding_rate":rate,
                "next_funding_ts":timestamp(r["nft"])}]
        if ch=="depth_book15":
            return [{"kind":"book","venue":venue,"symbol":symbol,"ts":timestamp(msg["ts"]),
                "bids":msg["data"]["b"],"asks":msg["data"]["a"]}]
        return []
    x=msg.get("data",msg)
    if x.get("e")!="aggTrade" or x.get("s") not in MARKETS: return []
    if not isinstance(x["m"],bool): raise ValueError("Invalid maker flag")
    return [{"kind":"trade","venue":venue,"symbol":x["s"],"ts":timestamp(x["T"]),
        "price":number(x["p"]),"qty":number(x["q"]),"side":"sell" if x["m"] else "buy",
        "id":str(int(x["a"])),"published_ts":timestamp(x["E"])}]

def sessions(ts):
    utc=datetime.fromtimestamp(ts,timezone.utc)
    london=utc.astimezone(ZoneInfo("Europe/London"))
    ny=utc.astimezone(ZoneInfo("America/New_York"))
    tokyo=utc.astimezone(ZoneInfo("Asia/Tokyo"))
    labels=[]
    for name,t in (("Asia",tokyo),("London",london),("New York",ny)):
        if 8<=t.hour<17: labels.append(name)
    if "London" in labels and "New York" in labels: labels.append("Overlap")
    if utc.weekday()>=5: labels.append("Weekend")
    return labels or ["Rollover"]

class Profile:
    def __init__(self,bucket,area=.7):
        self.bucket=Decimal(str(bucket))
        if not self.bucket.is_finite() or self.bucket<=0 or not 0<area<=1: raise ValueError("Invalid profile")
        self.area=area
        self.levels={}
        self.volume=self.delta=self.pv=0.
        self.count=0
        self.high=self.low=None
        self.open=self.close=None
    def add(self,p,q,side):
        k=int((Decimal(str(p))/self.bucket).to_integral_value(rounding=ROUND_FLOOR))
        if k not in self.levels and len(self.levels)>=MAX_LEVELS: raise OverflowError("Profile level capacity")
        v=self.levels.setdefault(k,[0.,0.])
        v[0 if side=="buy" else 1]+=q
        self.volume+=q;self.delta+=q if side=="buy" else -q;self.pv+=p*q
        self.count+=1
        if self.open is None: self.open=p
        self.close=p
        self.high=p if self.high is None else max(p,self.high)
        self.low=p if self.low is None else min(p,self.low)
    def price(self,k): return float(k*self.bucket)
    def summary(self,detail=False):
        if not self.levels: return None
        keys=sorted(self.levels);vol={k:sum(self.levels[k]) for k in keys}
        poc=max(keys,key=lambda k:(vol[k],-k))
        lo=hi=keys.index(poc);covered=vol[poc]
        # Expand from POC by adjacent occupied price buckets, deterministic lower tie.
        while covered<self.volume*self.area and (lo>0 or hi<len(keys)-1):
            if lo>0 and (hi==len(keys)-1 or vol[keys[lo-1]]>=vol[keys[hi+1]]):
                lo-=1;covered+=vol[keys[lo]]
            else: hi+=1;covered+=vol[keys[hi]]
        result={"poc":self.price(poc),"val":self.price(keys[lo]),"vah":self.price(keys[hi]),
            "value_area_fraction":covered/self.volume,"volume":self.volume,"delta":self.delta,"vwap":self.pv/self.volume,
            "count":self.count,"open":self.open,"high":self.high,"low":self.low,"close":self.close,"bucket":float(self.bucket)}
        if detail:
            # Restrict payload only; summaries above use every level.
            selected=sorted(sorted(keys,key=lambda k:(-vol[k],k))[:400])
            result["levels"]=[[self.price(k),*self.levels[k]] for k in selected]
            mean=self.volume/len(keys)
            result["hvn"]=[self.price(k) for k in sorted(keys,key=lambda k:-vol[k])[:10] if vol[k]>=1.5*mean]
            result["lvn"]=[self.price(k) for k in sorted(keys,key=lambda k:vol[k])[:10] if vol[k]<=.5*mean]
            result["levels_total"]=len(keys)
            result["levels_truncated"]=len(selected)<len(keys)
        return result
    def footprint(self,ratio=3.,min_volume=0.):
        r=self.summary(True)
        if not r: return None
        buy=[];sell=[]
        for k,(b,s) in sorted(self.levels.items()):
            below=self.levels.get(k-1,[0,0])[1]
            above=self.levels.get(k+1,[0,0])[0]
            # No infinite ratio from an empty comparison bucket.
            if below>0 and b>=min_volume and b>=ratio*below: buy.append(k)
            if above>0 and s>=min_volume and s>=ratio*above: sell.append(k)
        def stack(keys):
            run=best=0;prev=None
            for k in keys:
                run=run+1 if prev is not None and k==prev+1 else 1
                best=max(best,run);prev=k
            return best
        r.update(buy_stack=stack(buy),sell_stack=stack(sell),imbalance_ratio=ratio)
        return r

class Market:
    def __init__(self,venue,symbol,bucket):
        if venue not in VENUES or symbol not in MARKETS: raise ValueError("Invalid market")
        self.venue=venue;self.symbol=symbol;self.bucket=bucket
        self.segment=0;self.last=None;self.last_id=None;self.seen=OrderedDict()
        self.book=None;self.gaps=0;self.duplicates=0;self.total=0;self.latency=None
        self.highest_binance_id=None
        self.side_checks={"agree":0,"disagree":0,"ambiguous":0}
        self.completed=deque(maxlen=96);self.previous_day=None;self.reset("startup")
    def reset(self,reason):
        self.segment+=1;self.gaps+=int(reason!="startup")
        self.reason=reason;self.started=None;self.last=None;self.last_id=None;self.seen.clear()
        self.book=None;self.daily=None;self.day=None;self.previous_day=None;self.cvd=0.
        self.side_checks={"agree":0,"disagree":0,"ambiguous":0}
        self.session_key=None;self.session_profile=None;self.week=None;self.weekly=None
        self.bars={};self.completed.clear()
    def ingest(self,event,received):
        if event["venue"]!=self.venue or event["symbol"]!=self.symbol: raise ValueError("Cross venue data")
        t=event["ts"]
        # Bitunix trade timestamps may have second precision. Publication latency
        # is kept separately from event time; no manufactured subsecond ordering.
        if not math.isfinite(t) or t>received+2 or received-t>30: self.reset("stale_or_future_event");return False
        if event["kind"]=="book":
            if self.book and t<self.book["ts"]: return False
            bids=sorted([(number(p),number(q)) for p,q in event["bids"]],reverse=True)[:15]
            asks=sorted([(number(p),number(q)) for p,q in event["asks"]])[:15]
            if not bids or not asks or bids[0][0]>=asks[0][0]: self.book=None;return False
            if len({p for p,q in bids})!=len(bids) or len({p for p,q in asks})!=len(asks): self.book=None;return False
            self.book={"ts":t,"received_ts":received,"bids":bids,"asks":asks}
            return True
        i=event["id"]
        if self.venue=="BINANCE" and self.highest_binance_id is not None and int(i)<=self.highest_binance_id:
            self.duplicates+=1;return False
        if i is not None and i in self.seen:
            self.duplicates+=1;return False
        if self.last is not None and t<self.last:
            self.reset("out_of_order");return False
        if self.venue=="BINANCE" and self.last_id is not None and int(i)!=int(self.last_id)+1:
            self.reset("aggregate_id_gap")
        if i is not None:
            self.seen[i]=None
            if len(self.seen)>20000: self.seen.popitem(last=False)
        self.last_id=i
        if self.venue=="BINANCE":self.highest_binance_id=int(i)
        self.last=t;self.started=t if self.started is None else self.started
        self.latency=max(0,received-t);self.total+=1
        p,q,side=event["price"],event["qty"],event["side"]
        # Corroboration only: a previous quote is not proof of aggressor side.
        if self.venue=="BITUNIX" and self.book and event.get("published_ts") is not None:
            age=event["published_ts"]-self.book["ts"]
            if 0<=age<=.25 and self.book["received_ts"]<=received:
                expected="buy" if p>=self.book["asks"][0][0] else "sell" if p<=self.book["bids"][0][0] else None
                if expected:self.side_checks["agree" if expected==side else "disagree"]+=1
                else:self.side_checks["ambiguous"]+=1
        day=int(t//86400);week=(day+3)//7
        if self.day!=day:
            self.previous_day=self.daily.summary(True) if self.daily else None
            self.daily=Profile(self.bucket);self.day=day;self.cvd=0.
        if self.week!=week: self.weekly=Profile(self.bucket);self.week=week
        sk=(day,tuple(sessions(t)))
        if self.session_key!=sk: self.session_profile=Profile(self.bucket);self.session_key=sk
        self.cvd+=q if side=="buy" else -q
        try:
            for profile in (self.daily,self.weekly,self.session_profile): profile.add(p,q,side)
            for f in FRAMES:
                start=int(t//f)*f
                old=self.bars.get(f)
                if old is None or old[0]!=start:
                    if old:
                        self.completed.append({"frame":f,"start":old[0],"end":old[0]+f,
                            "complete":old[0]>=self.started and start==old[0]+f,**old[1].footprint()})
                    old=(start,Profile(self.bucket));self.bars[f]=old
                old[1].add(p,q,side)
        except OverflowError:
            self.reset("profile_capacity");return False
        return True
    def snapshot(self,now):
        book=None
        if self.book:
            b,a=self.book["bids"],self.book["asks"]
            bid,ask=b[0][0],a[0][0]
            bq=sum(q for p,q in b);aq=sum(q for p,q in a)
            book={**self.book,"spread_bps":10000*(ask-bid)/((ask+bid)/2),
                "imbalance":(bq-aq)/(bq+aq),"microprice":(ask*b[0][1]+bid*a[0][1])/(b[0][1]+a[0][1]),
                "fresh":0<=now-self.book["ts"]<=3}
        ready=self.last is not None and 0<=now-self.last<=10
        return {"venue":self.venue,"symbol":self.symbol,"segment":self.segment,"segment_started":self.started,
            "last_trade":self.last,"trade_fresh":ready,"latency_s":self.latency,"received_trades":self.total,
            "gaps":self.gaps,"duplicates":self.duplicates,"last_binance_id":self.highest_binance_id,"last_reset":self.reason,"sessions":sessions(now),
            "cvd_reported_side":self.cvd,"daily":self.daily.summary(True) if self.daily else None,
            "weekly":self.weekly.summary() if self.weekly else None,"session":self.session_profile.summary() if self.session_profile else None,
            "previous_day":self.previous_day,"book":book,"footprints":[{"frame":f,"start":b[0],**b[1].footprint()} for f,b in self.bars.items()],
            "closed_bars":list(self.completed)[-36:],
            "coverage":"observed_segment_only","trade_id_available":self.venue=="BINANCE",
            "side_consistency":dict(self.side_checks),"aggressor_verified":self.venue=="BINANCE"}
