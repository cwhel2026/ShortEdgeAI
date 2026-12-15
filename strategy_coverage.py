"""Bounded read-only indicator evidence for research creation, not trade admission."""
import json
import math
import time
from collections import Counter,defaultdict

MAX_ROWS=10000
NOTE=("Persisted completed-bar feature snapshots only; observed symbols are not the full exchange or current scanner universe. "
      "Coverage does not certify source provenance, bar continuity, market eligibility, trade permissions or profitability.")

class IndicatorCoverage:
    def __init__(self,rows,now,*,truncated=False,available=True):
        from factory import FEATURES,FRAMES
        self.now=now
        self.truncated=truncated
        self.available=available
        self.symbols=defaultdict(set)
        self.fresh=defaultdict(set)
        self.invalid=0
        for row in rows:
            symbol=str(row["symbol"])
            venue=symbol.split(":",1)[0] if ":" in symbol else "BITUNIX"
            self.symbols[venue].add(symbol)
            frame=row["frame"]
            if type(frame) is not int or frame not in FRAMES:
                continue
            try:
                end=float(row["bar_end"])
                if not math.isfinite(end) or end%frame or not 0<=now-end<frame:
                    continue
                payload=json.loads(row["payload"])
                if not isinstance(payload,list):raise ValueError("invalid payload")
                values={}
                for item in payload:
                    if not isinstance(item,dict) or item.get("frame")!=frame:
                        raise ValueError("invalid item")
                    key=item.get("feature")
                    if key=="_bar_end":
                        if item.get("value")!=end:raise ValueError("bar end mismatch")
                        continue
                    if key not in FEATURES:continue
                    value=item.get("value")
                    if type(value) not in (int,float) or not math.isfinite(value) or key in values:
                        raise ValueError("invalid feature")
                    values[key]=value
                self.fresh[symbol].update((key,frame) for key in values)
            except (ValueError,TypeError,KeyError,OverflowError):
                self.invalid+=1

    def summary(self):
        counts={}
        for venue,symbols in sorted(self.symbols.items()):
            frames=defaultdict(Counter)
            for symbol in symbols:
                for key,frame in self.fresh.get(symbol,()):
                    frames[frame][key]+=1
            counts[venue]={"observed_symbols":len(symbols),
                           "fresh_features":{str(f):dict(sorted(c.items())) for f,c in sorted(frames.items())}}
        return {"available":self.available,"truncated":self.truncated,"observed_at":self.now,
                "invalid_rows":self.invalid,"venues":counts,"note":NOTE}

    def candidate(self,spec):
        from research_routing import rule_features
        required=rule_features(spec)
        management=spec.get("management") or {}
        if "atr_frame" in management:required.add(("atr_pct",management["atr_frame"]))
        venues={}
        for venue,symbols in sorted(self.symbols.items()):
            missing=Counter()
            ready=0
            for symbol in symbols:
                absent=required-self.fresh.get(symbol,set())
                if not absent:ready+=1
                missing.update(absent)
            venues[venue]={"observed_symbols":len(symbols),"jointly_ready":ready,
                           "missing_units":[{"feature":k[0],"frame":k[1],"symbols":n}
                                             for k,n in sorted(missing.items(),key=lambda x:(-x[1],x[0]))]}
        return {"available":self.available,"truncated":self.truncated,"observed_at":self.now,
                "required_units":[{"feature":k,"frame":f} for k,f in sorted(required)],
                "venues":venues,"note":NOTE}

def load_coverage(db,now=None):
    from assistant_queries import _exists
    now=time.time() if now is None else now
    if not _exists(db,"research_indicator_state"):
        return IndicatorCoverage([],now,available=False)
    rows=db.execute("SELECT symbol,frame,bar_end,payload FROM research_indicator_state ORDER BY symbol,frame LIMIT ?",(MAX_ROWS+1,)).fetchall()
    return IndicatorCoverage(rows[:MAX_ROWS],now,truncated=len(rows)>MAX_ROWS)
