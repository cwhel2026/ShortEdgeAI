"""Research-only signal pipeline; thresholds are unvalidated."""
from pump import PumpRadar
from reversal import ReversalRadar

class ResearchEngine:
    def __init__(self):
        self.watch = PumpRadar(threshold=10)
        self.flow = ReversalRadar()

    def observe(self, symbol, trade):
        watches = self.watch.observe(symbol, trade.ts, trade.price)
        features = self.flow.observe(symbol, trade)
        qualified = [p for p in watches if p.gain_pct + 1e-9 >= 15]
        flags = []
        if features is not None:
            if features["imbalance_15s"] > 0.35:
                flags.append("aggressive_buying")
            if features["momentum_decay"] < -0.002:
                flags.append("accelerating_price")
            if features["drawdown_from_60s_peak"] < 0.002:
                flags.append("near_recent_high")
        return {
            "symbol": symbol,
            "timestamp": trade.ts,
            "state": "qualified" if qualified else "watch" if watches else "normal",
            "windows": watches,
            "features": features,
            "squeeze_flags": flags,
            "data_ready": features is not None,
            "execution_enabled": False,
        }
