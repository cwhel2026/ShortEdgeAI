"""Event-time rolling pump detector; research only."""
from collections import deque
from dataclasses import dataclass
from math import isfinite

WINDOWS = (300, 900, 1800, 3600, 14400, 43200, 86400, 259200, 604800)

@dataclass(frozen=True)
class Pump:
    symbol: str
    window_seconds: int
    origin_time: float
    origin_price: float
    observed_time: float
    price: float
    gain_pct: float

class PumpRadar:
    def __init__(self, threshold=15.0):
        self.threshold = threshold
        self.minima = {}
        self.last = {}

    def observe(self, symbol: str, timestamp: float, price: float):
        if not isfinite(price) or price <= 0 or not isfinite(timestamp):
            raise ValueError("Invalid observation")
        if timestamp <= self.last.get(symbol, float("-inf")):
            raise ValueError("Duplicate or out-of-order observation")
        self.last[symbol] = timestamp
        signals = []
        for window in WINDOWS:
            q = self.minima.setdefault((symbol, window), deque())
            while q and q[0][0] < timestamp - window:
                q.popleft()
            while q and q[-1][1] >= price:
                q.pop()
            q.append((timestamp, price))
            origin_time, origin_price = q[0]
            gain = (price / origin_price - 1) * 100
            if gain + 1e-9 >= self.threshold:
                signals.append(Pump(symbol, window, origin_time, origin_price,
                                    timestamp, price, gain))
        return signals
