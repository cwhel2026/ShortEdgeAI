"""Research simulation only. No exchange orders."""
from dataclasses import dataclass

@dataclass
class Position:
    entry: float
    ts: float
    low: float
    high: float

class StrategyLab:
    def __init__(self, fee_bps=6, slippage_bps=5, stop_pct=.03, target_pct=.06, max_hold=3600):
        self.fee = fee_bps / 10000
        self.slip = slippage_bps / 10000
        self.stop = stop_pct
        self.target = target_pct
        self.max_hold = max_hold
        self.positions = {}
        self.pending = set()
        self.previous = {}

    def observe(self, symbol, trade, research):
        f = research["features"]
        results = []
        for name in ("aggressive", "balanced", "conservative"):
            key = (symbol, name)
            p = self.positions.get(key)
            if p is None and key in self.pending:
                self.pending.remove(key)
                entry = trade.price * (1-self.slip)
                self.positions[key] = Position(entry, trade.ts, entry, entry)
                continue
            if p is not None:
                p.low = min(p.low, trade.price)
                p.high = max(p.high, trade.price)
                reason = ("stop" if trade.price >= p.entry*(1+self.stop)
                          else "target" if trade.price <= p.entry*(1-self.target)
                          else "timeout" if trade.ts-p.ts >= self.max_hold else None)
                if reason:
                    exit_price = trade.price*(1+self.slip)
                    gross = (p.entry-exit_price)/p.entry
                    results.append({"symbol":symbol,"strategy":name,"entry":p.entry,
                        "exit":exit_price,"reason":reason,"entry_ts":p.ts,"exit_ts":trade.ts,
                        "net_return_before_funding":gross-self.fee*(1+exit_price/p.entry),
                        "mae":max(0,p.high/p.entry-1),"mfe":max(0,1-p.low/p.entry)})
                    del self.positions[key]
                continue
            if research["state"] != "qualified" or f is None:
                continue
            flags = research["squeeze_flags"]
            if "accelerating_price" in flags:
                continue
            exhaustion = f["momentum_decay"] > .002
            flip = f["flow_flip"]
            prior = self.previous.get(symbol)
            # Retest proxy, not a confirmed structural retest.
            retest = prior is not None and prior["drawdown_from_60s_peak"] > .01 and f["drawdown_from_60s_peak"] < prior["drawdown_from_60s_peak"] and f["imbalance_15s"] < -.2
            signal = ((exhaustion and f["buy_absorption_proxy"]) if name=="aggressive"
                      else (exhaustion and flip) if name=="balanced"
                      else (retest and exhaustion))
            if signal:
                self.pending.add(key)
        if f is not None:
            self.previous[symbol] = f
        return results
