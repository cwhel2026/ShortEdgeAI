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
                    for feature in ("rsi","return_pct","volume_ratio","ema_distance","volatility","cvd_imbalance"):
                        self.values[symbol].pop((feature,frame),None)
                else:
                    h.append(bar)
                    self.calculate(symbol,frame,h)
                bar=None
            if bar is None:
                bar=[bucket,trade.price,trade.price,0.,0.]
                self.current[key]=bar
            bar[2]=trade.price
            bar[3]+=trade.size
            bar[4]+=trade.size*(1 if trade.aggressor=="buy" else -1)
        return dict(self.values[symbol])
    def calculate(self,symbol,frame,h):
        b=h[-1]
        v=self.values[symbol]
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
