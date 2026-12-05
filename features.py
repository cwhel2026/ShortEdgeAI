"""Bounded shared market features; only completed bars are used."""
from collections import defaultdict,deque
from factory import FRAMES
import statistics

class Features:
    def __init__(self):
        self.current={}
        self.history=defaultdict(lambda:deque(maxlen=64))
        self.values=defaultdict(dict)
    def observe(self,symbol,trade):
        for frame in FRAMES:
            key=(symbol,frame)
            bucket=int(trade.ts//frame)
            bar=self.current.get(key)
            if bar and bucket<bar[0]: continue
            if bar and bucket>bar[0]:
                h=self.history[key]
                if bucket!=bar[0]+1:
                    h.clear()
                    for feature in list(self.values[symbol]):
                        if feature[1]==frame: self.values[symbol].pop(feature,None)
                else:
                    h.append(bar)
                    self.calculate(symbol,frame,h)
                bar=None
            if bar is None:
                bar=[bucket,trade.price,trade.price,0.,0.,trade.price,trade.price]
                self.current[key]=bar
            bar[2]=trade.price
            bar[5]=max(bar[5],trade.price)
            bar[6]=min(bar[6],trade.price)
            bar[3]+=trade.size
            bar[4]+=trade.size*(1 if trade.aggressor=="buy" else -1)
        return dict(self.values[symbol])
    def calculate(self,symbol,frame,h):
        b=h[-1]
        v=self.values[symbol]
        v["_bar_end",frame]=(b[0]+1)*frame
        span=b[5]-b[6]
        v["body_pct",frame]=abs(b[2]-b[1])/b[1]*100
        v["upper_wick_ratio",frame]=(b[5]-max(b[1],b[2]))/span if span else 0
        v["lower_wick_ratio",frame]=(min(b[1],b[2])-b[6])/span if span else 0
        if len(h)>=2:
            p=h[-2]
            v["bull_engulfing",frame]=int(p[2]<p[1] and b[2]>b[1] and b[1]<=p[2] and b[2]>=p[1])
            v["bear_engulfing",frame]=int(p[2]>p[1] and b[2]<b[1] and b[1]>=p[2] and b[2]<=p[1])
            v["inside_bar",frame]=int(b[5]<=p[5] and b[6]>=p[6])
        v["return_pct",frame]=(b[2]/b[1]-1)*100
        v["cvd_imbalance",frame]=b[4]/b[3] if b[3] else 0
        if len(h)>=21:
            bars=list(h)
            closes=[x[2] for x in bars]
            avg=statistics.mean(x[3] for x in bars[-21:-1])
            if avg>0: v["volume_ratio",frame]=b[3]/avg
            changes=[y-x for x,y in zip(closes[-15:-1],closes[-14:])]
            gain=sum(max(x,0) for x in changes)
            loss=sum(max(-x,0) for x in changes)
            v["rsi",frame]=100*gain/(gain+loss) if gain+loss else 50
            ema=closes[0]
            for c in closes[1:]: ema+=2/21*(c-ema)
            v["ema_distance",frame]=(closes[-1]/ema-1)*100
            v["volatility",frame]=statistics.pstdev([(y/x-1)*100 for x,y in zip(closes[-21:-1],closes[-20:])])

        if len(h)>=3:
            first=h[-3]
            v["bull_fvg_pct",frame]=max(0,(b[6]/first[5]-1)*100)
            v["bear_fvg_pct",frame]=max(0,(1-b[5]/first[6])*100)
        if len(h)>=21:
            prior=list(h)[-21:-1]
            resistance=max(x[5] for x in prior)
            support=min(x[6] for x in prior)
            v["resistance_distance",frame]=(resistance/b[2]-1)*100
            v["support_distance",frame]=(b[2]/support-1)*100
            v["breakout_pct",frame]=(b[2]/resistance-1)*100

            v["bull_sweep",frame]=int(b[6]<support and b[2]>support)
            v["bear_sweep",frame]=int(b[5]>resistance and b[2]<resistance)
            v["range_position",frame]=(b[2]-support)/(resistance-support) if resistance>support else .5
            v["bear_breakout_pct",frame]=(support/b[2]-1)*100
            bars=list(h)[-15:]
            tr=[max(y[5]-y[6],abs(y[5]-x[2]),abs(y[6]-x[2])) for x,y in zip(bars,bars[1:])]
            v["atr_pct",frame]=statistics.mean(tr)/b[2]*100
