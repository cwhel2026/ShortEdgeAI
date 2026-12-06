"""Pure preflight only. No exchange order submission or activation."""
from decimal import Decimal
import hashlib

def positive(value):
    d=Decimal(str(value))
    if not d.is_finite() or d<=0: raise ValueError("Invalid positive value")
    return d

def client_order_id(owner,signal,leg):
    if leg not in ("entry","stop","target","close"): raise ValueError("Invalid leg")
    return hashlib.sha256(f"{owner}:{signal}:{leg}".encode()).hexdigest()[:32]

def preflight(settings,state,preview,now):
    """Reject by default; all exchange state must be independently verified."""
    if state.get("global_enabled") is not True or settings.get("execution_enabled") is not True:
        raise ValueError("Live execution disabled")
    if state.get("paused",True) or state.get("reconciled") is not True:
        raise ValueError("Paused or unreconciled")
    if state.get("protection_verified") is not True:
        raise ValueError("Protective order capability unverified")
    for key in ("account_ts","position_ts","quote_ts"):
        age=Decimal(str(now))-positive(state[key])
        if not age.is_finite() or not 0<=age<=3: raise ValueError("Stale exchange state")
    if state.get("pending_unknown",True): raise ValueError("Unresolved order")
    capital=positive(settings["capital"])
    risk=positive(settings["risk_pct"])
    if risk>5: raise ValueError("Risk exceeds ceiling")
    if positive(preview["estimated_loss"])>capital*risk/100: raise ValueError("Trade risk exceeded")
    if positive(preview["margin"])>positive(state["available"]): raise ValueError("Insufficient margin")
    losses=Decimal(str(state["daily_loss"]))
    reserved=Decimal(str(state["reserved_loss"]))
    if not all(x.is_finite() and x>=0 for x in (losses,reserved)): raise ValueError("Invalid loss state")
    if losses+reserved+positive(preview["estimated_loss"])>capital*positive(settings["daily_loss_pct"])/100:
        raise ValueError("Daily risk exceeded")
    positions=state["positions"]
    if type(positions) is not int or positions<0 or positions>=settings["max_positions"]: raise ValueError("Position limit")
    return True
