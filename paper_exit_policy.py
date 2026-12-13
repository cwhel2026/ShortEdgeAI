"""Pure existing paper exit policy. No exchange orders, funding or book fills.

Both engines use the same conservative trigger priority and base slippage.
Native depth refinement remains separate; a base prediction is not a fill.
"""
import math
from dataclasses import dataclass

@dataclass(frozen=True)
class ExitDecision:
    reason:str
    trigger:float
    fill:float

def evaluate_exit(position,ts,price,bar_high=None,bar_low=None):
    if not all(math.isfinite(v) for v in (ts,price)) or price<=0 or ts<=position["entry_ts"]:
        return None
    if position["side"] not in ("long","short"):return None
    long=position["side"]=="long"
    high=price if bar_high is None else max(price,bar_high)
    low=price if bar_low is None else min(price,bar_low)
    stop_hit=low<=position["stop"] if long else high>=position["stop"]
    target_hit=high>=position["target"] if long else low<=position["target"]
    reason="stop" if stop_hit else "target" if target_hit else "expiry" if ts>=position["expires"] else None
    leverage=position.get("risk_leverage")
    boundary=None
    if leverage is not None:
        from universal import simulated_liquidation_price
        boundary=simulated_liquidation_price(position["entry"],position["side"],leverage)
        if (low<=boundary if long else high>=boundary):reason="simulated_liquidation"
    if reason is None:return None
    level=position["stop"] if reason=="stop" else position["target"] if reason=="target" else boundary if reason=="simulated_liquidation" else price
    base=min(level,price) if long else max(level,price)
    return ExitDecision(reason,level,base*(.9995 if long else 1.0005))
