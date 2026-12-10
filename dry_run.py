"""Pure hypothetical sizing. Never submits orders or accesses credentials."""
from decimal import Decimal, ROUND_DOWN

def number(value):
    n=Decimal(str(value))
    if not n.is_finite(): raise ValueError("Nonfinite input")
    return n

def preview(settings,contract,entry,stop,target,side,available,fee="0.0006",slippage="0.001"):
    if contract.get("symbolStatus")!="OPEN" or contract.get("isApiSupported") is not True:
        raise ValueError("Contract unavailable")
    entry,stop,target,available,fee,slippage=map(number,(entry,stop,target,available,fee,slippage))
    capital,risk,leverage=map(number,(settings["capital"],settings["risk_pct"],settings["leverage"]))
    if not (entry>0 and stop>0 and target>0 and available>0 and capital>0 and 0<risk<=5 and 0<=fee<1 and 0<=slippage<1):
        raise ValueError("Invalid sizing inputs")
    if not (side=="long" and stop<entry<target or side=="short" and target<entry<stop):
        raise ValueError("Invalid protective distances")
    if not number(contract["minLeverage"])<=leverage<=number(contract["maxLeverage"]):
        raise ValueError("Unsupported leverage")
    precision=contract["basePrecision"]
    if type(precision) is not int or not 0<=precision<=18: raise ValueError("Invalid precision")
    mode=str(settings.get("sizing_mode", "risk_based"))
    # Percentage sizing is based on the live available balance.  Legacy and
    # fixed sizing retain the configured capital ceiling for compatibility.
    budget=available if mode=="account_pct" else min(capital,available)
    unit_loss=abs(entry-stop)+(entry+stop)*(fee+slippage)
    # Risk remains a hard safety ceiling.  The optional sizing mode controls
    # the requested notional underneath that ceiling: either a fixed USDT
    # amount or a percentage of the available account budget.
    value=settings.get("sizing_value")
    if mode=="fixed_usdt":
        if value is None or number(value)<=0: raise ValueError("Invalid fixed size")
        requested=min(budget,number(value))
    elif mode=="account_pct":
        if value is None or not 0<number(value)<=100: raise ValueError("Invalid account percentage")
        requested=budget*number(value)/100
    elif mode=="risk_based":
        requested=budget
    else:
        raise ValueError("Invalid sizing mode")
    target_quantity=requested/entry
    risk_quantity=budget*risk/100/unit_loss
    margin_quantity=budget/(entry/leverage+entry*(fee+slippage))
    quantity=min(target_quantity,risk_quantity,margin_quantity,number(contract["maxMarketOrderVolume"]))
    quantity=quantity.quantize(Decimal(1).scaleb(-precision),rounding=ROUND_DOWN)
    if quantity<=0 or quantity<number(contract["minTradeVolume"]): raise ValueError("Below exchange minimum")
    return {"quantity":str(quantity),"estimated_loss":str(quantity*unit_loss),"margin":str(quantity*entry/leverage),
            "notional":str(quantity*entry),"requested_notional":str(requested),"sizing_mode":mode,
            "sizing_value":None if value is None else str(value),"execution_enabled":False}


def execution_preview(settings,contract,entry,stop,target,side,available,quote,now,max_deviation="0.002",max_age="3"):
    """Conservative top-of-book simulation; preserve structural exits, never place orders."""
    entry,stop,target,bid,ask,ts,now,limit,age=map(number,(entry,stop,target,quote["bid"],quote["ask"],quote["ts"],now,max_deviation,max_age))
    if not (0<bid<=ask and 0<=now-ts<=age and entry>0 and 0<limit<1):
        raise ValueError("Invalid or stale execution quote")
    if side not in ("long","short"): raise ValueError("Invalid side")
    fill=ask if side=="long" else bid
    deviation=abs(fill-entry)/entry
    if deviation>limit: raise ValueError("Entry deviation exceeds limit")
    sized=preview(settings,contract,fill,stop,target,side,available)
    levels=quote.get("asks" if side=="long" else "bids")
    if levels is not None:
        # Reject if the intended quantity cannot execute at the quoted best price.
        # Do not silently resize or assume liquidity deeper in the book.
        depth_price=depth_fill(levels,sized["quantity"],side)
        if depth_price!=fill: raise ValueError("Insufficient top-level liquidity")
    return dict(sized,signal_entry=str(entry),simulated_entry=str(fill),bid=str(bid),ask=str(ask),
                quote_ts=str(ts),entry_deviation_pct=str(deviation*100),stop=str(stop),target=str(target),
                reward_risk=str(abs(target-fill)/abs(fill-stop)),fill_model="depth_snapshot_not_guaranteed" if levels is not None else "top_of_book_not_guaranteed",
                exit_model="not_simulated")


def exit_preview(snapshot,quote,now):
    """Sampled executable-side trigger model, not exchange mark-price or wick replay."""
    bid,ask,ts,now,stop,target=map(number,(quote["bid"],quote["ask"],quote["ts"],now,snapshot["stop"],snapshot["target"]))
    if not (0<bid<=ask and 0<=now-ts<=3): raise ValueError("Invalid exit quote")
    side=snapshot["side"]
    if side not in ("long","short"): raise ValueError("Invalid side")
    price=bid if side=="long" else ask
    reason=("stop" if price<=stop else "target" if price>=target else None) if side=="long" else ("stop" if price>=stop else "target" if price<=target else None)
    if reason is None: return None
    return {"shadow_exit_ts":float(now),"shadow_exit_price":str(price),"shadow_exit_reason":reason,
            "shadow_exit_bid":str(bid),"shadow_exit_ask":str(ask),"shadow_exit_model":"sampled_executable_side"}


def depth_fill(levels,quantity,side):
    remaining=number(quantity)
    if remaining<=0 or side not in ("long","short"): raise ValueError("Invalid depth request")
    total=remaining
    cost=Decimal(0)
    previous=None
    for level in levels:
        price,size=map(number,level[:2])
        if price<=0 or size<0 or (previous is not None and (price<previous if side=="long" else price>previous)):
            raise ValueError("Invalid depth")
        previous=price
        take=min(remaining,size)
        cost+=take*price
        remaining-=take
        if remaining==0: return cost/total
    raise ValueError("Insufficient depth")


def trigger_evidence(snapshot,quote,now):
    """Compare distinct price sources; never substitute a missing source."""
    now=number(now)
    stop,target=map(number,(snapshot["stop"],snapshot["target"]))
    side=snapshot["side"]
    if side not in ("long","short"): raise ValueError("Invalid side")
    evidence={}
    for source in ("last","mark"):
        if source not in quote or source+"_ts" not in quote: continue
        price,ts=map(number,(quote[source],quote[source+"_ts"]))
        if price<=0 or not 0<=now-ts<=3: continue
        reason=("stop" if price<=stop else "target" if price>=target else None) if side=="long" else ("stop" if price>=stop else "target" if price<=target else None)
        evidence[source]={"price":str(price),"ts":float(ts),"trigger":reason}
    return evidence
