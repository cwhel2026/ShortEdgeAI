"""Bounded shared market features; only completed bars are used."""
from collections import defaultdict,deque
from factory import FRAMES
import statistics

class Features:
    def __init__(self):
        self.current={}
        self.zones={}
        self.structure={}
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
                    self.zones.pop(key,None)
                    self.structure.pop(key,None)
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
        v["body_range_ratio",frame]=abs(b[2]-b[1])/span if span else 0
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
            v.pop(('volume_ratio',frame),None)
            if avg>0: v["volume_ratio",frame]=b[3]/avg
            changes=[y-x for x,y in zip(closes[-15:-1],closes[-14:])]
            gain=sum(max(x,0) for x in changes)
            loss=sum(max(-x,0) for x in changes)
            v["rsi",frame]=100*gain/(gain+loss) if gain+loss else 50
            ema=closes[0]
            for c in closes[1:]: ema+=2/21*(c-ema)
            v['ema',frame]=ema
            v['sma',frame]=statistics.mean(closes[-20:])
            v["ema_distance",frame]=(closes[-1]/ema-1)*100
            v["volatility",frame]=statistics.pstdev([(y/x-1)*100 for x,y in zip(closes[-21:-1],closes[-20:])])

        if len(h)>=3:
            first=h[-3]
            v["bull_fvg_pct",frame]=max(0,(b[6]/first[5]-1)*100)
            v["bear_fvg_pct",frame]=max(0,(1-b[5]/first[6])*100)
        key=(symbol,frame)
        zones=self.zones.setdefault(key,{})
        for side in ("bull","bear"):
            v[side+"_fvg_retest",frame]=0
            zone=zones.get(side)
            if zone:
                low,high,created=zone
                if b[0]-created>64 or (b[2]<low if side=="bull" else b[2]>high):
                    zones.pop(side,None)
                elif b[0]>created and b[6]<=high and b[5]>=low:
                    v[side+"_fvg_retest",frame]=1
            if len(h)>=3:
                first=h[-3]
                if side=="bull" and b[6]>first[5]:
                    zones[side]=(first[5],b[6],b[0])
                elif side=="bear" and b[5]<first[6]:
                    zones[side]=(b[5],first[6],b[0])
            v[side+"_fvg_active",frame]=int(side in zones)
        if len(h)>=21:
            prior=list(h)[-21:-1]
            resistance=max(x[5] for x in prior)
            support=min(x[6] for x in prior)
            v["resistance_distance",frame]=(resistance/b[2]-1)*100
            v["support_distance",frame]=(b[2]/support-1)*100
            v["breakout_pct",frame]=(b[2]/resistance-1)*100

            v["bull_sweep",frame]=int(b[6]<support and b[2]>support)
            v["bear_sweep",frame]=int(b[5]>resistance and b[2]<resistance)
            v["discount_zone",frame]=int(b[2]<(resistance+support)/2)
            v["premium_zone",frame]=int(b[2]>(resistance+support)/2)
            v["range_position",frame]=(b[2]-support)/(resistance-support) if resistance>support else .5
            v["bear_breakout_pct",frame]=(support/b[2]-1)*100
            bars=list(h)[-15:]
            tr=[max(y[5]-y[6],abs(y[5]-x[2]),abs(y[6]-x[2])) for x,y in zip(bars,bars[1:])]
            v['atr',frame]=statistics.mean(tr)
            v["atr_pct",frame]=statistics.mean(tr)/b[2]*100

        if len(h)>=21:
            bars=list(h)[-21:]
            closes=[x[2] for x in bars]
            mean=statistics.mean(closes[-20:])
            sd=statistics.pstdev(closes[-20:])
            v["zscore",frame]=(b[2]-mean)/sd if sd else 0
            v["bollinger_width",frame]=4*sd/mean*100
            hi=max(x[5] for x in bars[-14:])
            lo=min(x[6] for x in bars[-14:])
            v["stochastic",frame]=100*(b[2]-lo)/(hi-lo) if hi>lo else 50
            volume=sum(x[3] for x in bars)
            v.pop(('vwap',frame),None)
            v.pop(('obv',frame),None)
            v.pop(('vwap_distance',frame),None)
            v.pop(('obv_change',frame),None)
            if volume:
                vwap=sum((x[5]+x[6]+x[2])/3*x[3] for x in bars)/volume
                v['vwap',frame]=vwap
                v['obv',frame]=sum(y[3]*(1 if y[2]>x[2] else -1 if y[2]<x[2] else 0) for x,y in zip(bars,bars[1:]))
                v["vwap_distance",frame]=(b[2]/vwap-1)*100
                v["obv_change",frame]=sum(y[3]*(1 if y[2]>x[2] else -1 if y[2]<x[2] else 0) for x,y in zip(bars,bars[1:]))/volume
            v["fib_retracement",frame]=(hi-b[2])/(hi-lo) if hi>lo else .5
            prior=bars[:-1]
            highs=[x[5] for x in prior]
            lows=[x[6] for x in prior]
            v["bos_bull",frame]=int(b[2]>max(highs))
            v["bos_bear",frame]=int(b[2]<min(lows))
            for side in ("bull","bear"):
                name=side+"_ob"
                v[name+"_mitigation",frame]=0
                zone=zones.get(name)
                if zone:
                    low,high,created=zone
                    if b[0]-created>64 or (b[2]<low if side=="bull" else b[2]>high):
                        zones.pop(name,None)
                    elif b[0]>created and b[6]<=high and b[5]>=low:
                        v[name+"_mitigation",frame]=1
                        zones.pop(name,None)
                if v["bos_"+side,frame] and abs(b[2]-b[1])/b[1]*100>=v["atr_pct",frame]:
                    opposite=next((x for x in reversed(prior[-8:]) if (x[2]<x[1] if side=="bull" else x[2]>x[1])),None)
                    if opposite:
                        zones[name]=(opposite[6],opposite[5],b[0])
                v[name+"_active",frame]=int(name in zones)
            for name in ("swing_high_distance","swing_low_distance","swing_trend"):
                v.pop((name,frame),None)
            peaks=[highs[i] for i in range(1,len(highs)-1) if highs[i]>highs[i-1] and highs[i]>=highs[i+1]]
            troughs=[lows[i] for i in range(1,len(lows)-1) if lows[i]<lows[i-1] and lows[i]<=lows[i+1]]
            if peaks and troughs:
                v["swing_high_distance",frame]=(peaks[-1]/b[2]-1)*100
                v["swing_low_distance",frame]=(b[2]/troughs[-1]-1)*100
            if len(peaks)>=2 and len(troughs)>=2:
                v["swing_trend",frame]=int(peaks[-1]>peaks[-2] and troughs[-1]>troughs[-2])-int(peaks[-1]<peaks[-2] and troughs[-1]<troughs[-2])
            previous=self.structure.get(key,0)
            v["choch_bull",frame]=int(previous==-1 and bool(peaks) and b[2]>peaks[-1])
            v["choch_bear",frame]=int(previous==1 and bool(troughs) and b[2]<troughs[-1])
            trend=v.get(("swing_trend",frame),0)
            if trend: self.structure[key]=trend
            v["equal_highs",frame]=int(len(peaks)>=2 and abs(peaks[-1]/peaks[-2]-1)<=.001)
            v["equal_lows",frame]=int(len(troughs)>=2 and abs(troughs[-1]/troughs[-2]-1)<=.001)
        if len(h)>=6:
            recent=list(h)[-6:]
            signed=sum(x[4] for x in recent)
            volume=sum(x[3] for x in recent)
            move=recent[-1][2]/recent[0][1]-1
            imbalance=signed/volume if volume else 0
            v["bull_flow_divergence",frame]=int(move<0 and imbalance>0)
            v["bear_flow_divergence",frame]=int(move>0 and imbalance<0)
        if len(h)>=26:
            closes=[x[2] for x in h]
            def ema(period):
                result=closes[0]
                for price in closes[1:]: result+=(price-result)*2/(period+1)
                return result
            v['macd',frame]=ema(12)-ema(26)
            v["macd_pct",frame]=(ema(12)-ema(26))/b[2]*100

    def dump_symbol(self,symbol):
        return {'current':{str(f):b for (s,f),b in self.current.items() if s==symbol},
                'history':{str(f):list(h) for (s,f),h in self.history.items() if s==symbol},
                'zones':{str(f):z for (s,f),z in self.zones.items() if s==symbol},
                'structure':{str(f):v for (s,f),v in self.structure.items() if s==symbol},
                'values':[[name,frame,value] for (name,frame),value in self.values[symbol].items()]}

    def restore_symbol(self,symbol,state):
        for name in ('current','history','zones','structure'):
            target=getattr(self,name)
            for frame,value in state[name].items():
                target[symbol,int(frame)]=deque(value,maxlen=64) if name=='history' else value
        self.values[symbol]={(name,frame):value for name,frame,value in state['values']}
