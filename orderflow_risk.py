"""Research estimates only. No account credentials or execution.
Conservative maintenance calculation ignores any favourable tier deduction.
No paper orders until exchange units, fees and liquidation model are verified.
"""
from decimal import Decimal, ROUND_DOWN
import math
from orderflow_core import MARKETS,number

LEGACY_RISK_TIERS=(.0025,.005,.01)
RISK_TIERS=(.05,)
SUPPORTED_RISK_TIERS=LEGACY_RISK_TIERS+RISK_TIERS

def contract(symbol,row,tiers,ts):
    if symbol not in MARKETS or row["symbol"]!=symbol or row["quote"]!="USDT": raise ValueError("Invalid contract")
    precision=int(row["basePrecision"]); quote=int(row["quotePrecision"])
    if not 0<=precision<=12 or not 0<=quote<=12: raise ValueError("Precision")
    result={"symbol":symbol,"requested_leverage":MARKETS[symbol],"max_leverage":int(row["maxLeverage"]),
      "min_leverage":int(row["minLeverage"]),"qty_step":10**-precision,"price_step":10**-quote,
      "min_qty":number(row["minTradeVolume"]),"max_qty":number(row["maxMarketOrderVolume"]),
      "open":row["symbolStatus"]=="OPEN","api_supported":row["isApiSupported"] is True,"observed_ts":ts}
    result["tiers"]=[]
    for t in tiers:
        if t["symbol"]!=symbol: raise ValueError("Wrong tier market")
        lo,hi,mm=float(t["startValue"]),number(t["endValue"]),number(t["maintenanceMarginRate"])
        lev=int(t["leverage"])
        if not math.isfinite(lo) or not 0<=lo<hi or not 0<mm<1 or lev<1: raise ValueError("Bad tier")
        result["tiers"].append({"lo":lo,"hi":hi,"maintenance":mm,"leverage":lev})
    result["tiers"].sort(key=lambda t:t["lo"])
    if not result["tiers"] or result["tiers"][0]["lo"]!=0 or any(a["hi"]!=b["lo"] for a,b in zip(result["tiers"],result["tiers"][1:])): raise ValueError("Incomplete tier coverage")
    result["requested_supported"]=result["open"] and result["api_supported"] and result["min_leverage"]<=MARKETS[symbol]<=result["max_leverage"] and any(t["leverage"]>=MARKETS[symbol] for t in result["tiers"])
    return result

def depth_fill(levels,qty):
    remaining=number(qty);notional=0.
    for p,q in levels:
        p,q=number(p),number(q)
        take=min(remaining,q);notional+=p*take;remaining-=take
        if remaining<=qty*1e-12: return notional/qty
    return None

def assess(spec,side,entry,stop,target,equity,risk,available,book,now,taker_fee=None,slippage_bps=2.,buffer_bps=5.,reserved_risk=0.,daily_loss=0.):
    def reject(reason): return {"accepted":False,"reason":reason}
    if not spec or not spec.get("requested_supported"): return reject("unsupported_or_unverified_leverage")
    if not 0<=now-spec["observed_ts"]<=900: return reject("stale_contract")
    if side not in ("long","short") or risk not in SUPPORTED_RISK_TIERS: return reject("invalid_risk")
    if taker_fee is None: return reject("fee_schedule_unverified")
    vals=(entry,stop,target,equity,available,taker_fee,slippage_bps,buffer_bps,reserved_risk,daily_loss)
    if not all(math.isfinite(v) for v in vals) or min(entry,stop,target,equity,available)<=0 or not 0<taker_fee<.01 or min(slippage_bps,buffer_bps,reserved_risk,daily_loss)<0: return reject("invalid_inputs")
    daily_limit=equity*(.05 if risk==.05 else .02)
    if daily_loss>=daily_limit: return reject("daily_loss_limit")
    if not book or not 0<=now-book["ts"]<=3 or book["spread_bps"]>4: return reject("stale_or_wide_book")
    sign=1 if side=="long" else -1
    if sign*(entry-stop)<=0 or sign*(target-entry)<=0: return reject("invalid_geometry")
    leverage=spec["requested_leverage"]
    # Allow for adverse entry and exit execution, and both taker fees.
    adverse_entry=entry*(1+sign*slippage_bps/10000)
    adverse_stop=stop*(1-sign*slippage_bps/10000)
    loss_per_unit=sign*(adverse_entry-adverse_stop)+taker_fee*(adverse_entry+adverse_stop)
    reward=sign*(target-adverse_entry)-taker_fee*(target+adverse_entry)-target*slippage_bps/10000
    if reward<loss_per_unit*1.2: return reject("net_reward_too_small")
    portfolio_cap=equity*(.05 if risk==.05 else .015)
    budget=min(equity*risk,portfolio_cap-reserved_risk)
    if risk==.05 and daily_loss>0 and budget>daily_limit-daily_loss+1e-9:
        return reject("daily_risk_budget_insufficient")
    if budget<=0: return reject("correlated_portfolio_risk")
    qty=min(budget/loss_per_unit,available/(adverse_entry*(1/leverage+2*taker_fee)),spec["max_qty"])
    # Only round down, never enlarge an order to minimum size.
    step=Decimal(str(spec["qty_step"]))
    qty=float((Decimal(str(qty))/step).to_integral_value(rounding=ROUND_DOWN)*step)
    if qty<spec["min_qty"]: return reject("quantity_below_minimum")
    fill=depth_fill(book["asks"] if sign==1 else book["bids"],qty)
    if fill is None or sign*(fill-entry)>entry*slippage_bps/10000: return reject("insufficient_depth_or_slippage")
    notional=qty*adverse_entry
    stressed=max(notional,qty*adverse_stop,qty*target)
    tier=next((t for t in spec["tiers"] if t["lo"]<=stressed<t["hi"]),None)
    if not tier or leverage>tier["leverage"]: return reject("position_tier_leverage")
    mm=tier["maintenance"]+taker_fee
    margin=notional/leverage
    # Reserve entry fee in the isolated budget; no favourable tier deductions.
    usable=margin-notional*taker_fee
    mark_based=(adverse_entry-usable/qty)/(1-mm) if sign==1 else (adverse_entry+usable/qty)/(1+mm)
    entry_based=adverse_entry+sign*(adverse_entry*mm-usable/qty)
    liquidation=max(mark_based,entry_based) if sign==1 else min(mark_based,entry_based)
    if not math.isfinite(liquidation) or liquidation<=0 or sign*(adverse_stop-liquidation)<=adverse_entry*buffer_bps/10000:
        return reject("stop_too_close_to_liquidation")
    return {"accepted":True,"reason":"conservative_estimate_only","side":side,"qty":qty,
        "notional":notional,"margin":margin,"risk_budget":budget,"risk_estimate":qty*loss_per_unit,
        "liquidation_estimate":liquidation,"requested_leverage":leverage,"entry_depth_vwap":fill,
        "fees_at_stop":qty*taker_fee*(adverse_entry+adverse_stop),"net_reward_risk":reward/loss_per_unit}
