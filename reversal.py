"""Experimental order-flow features, not validated entry signals."""
from collections import deque
from dataclasses import dataclass
from math import isfinite

@dataclass(frozen=True)
class Trade:
    ts: float
    price: float
    size: float
    aggressor: str

class ReversalRadar:
    def __init__(self):
        self.trades = {}

    def observe(self, symbol: str, trade: Trade):
        if (not all(isfinite(x) for x in (trade.ts, trade.price, trade.size))
                or trade.price <= 0 or trade.size <= 0
                or trade.aggressor not in ("buy", "sell")):
            raise ValueError("Invalid trade")
        q = self.trades.setdefault(symbol, deque())
        if q and trade.ts < q[-1].ts:
            raise ValueError("Out-of-order trade")
        q.append(trade)
        while q and q[0].ts < trade.ts - 60:
            q.popleft()
        recent = [t for t in q if t.ts > trade.ts - 15]
        prior = [t for t in q if trade.ts - 30 < t.ts <= trade.ts - 15]
        if len(recent) < 5 or len(prior) < 5:
            return None
        def flow(items):
            buy = sum(t.price*t.size for t in items if t.aggressor == "buy")
            sell = sum(t.price*t.size for t in items if t.aggressor == "sell")
            return buy, sell
        buy, sell = flow(recent)
        old_buy, old_sell = flow(prior)
        move = recent[-1].price / recent[0].price - 1
        old_move = prior[-1].price / prior[0].price - 1
        imbalance = (buy-sell)/(buy+sell)
        old_imbalance = (old_buy-old_sell)/(old_buy+old_sell)
        peak = max(t.price for t in q)
        return {
            "symbol": symbol, "timestamp": trade.ts,
            "cvd_notional_15s": buy-sell,
            "imbalance_15s": imbalance,
            "momentum_decay": old_move-move,
            "buy_absorption_proxy": imbalance > 0.3 and move <= 0,
            "flow_flip": old_imbalance > 0.2 and imbalance < -0.2,
            "drawdown_from_60s_peak": 1-trade.price/peak,
            "experimental": True,
        }
