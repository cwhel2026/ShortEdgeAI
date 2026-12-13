"""Initial measured strategy families, candidate research only.
No automatic strategy mutation or synthetic performance.
"""
import hashlib
import json

STRATEGIES=(
 {"name":"VAL rejection","side":"long","regimes":["balanced","potential_reversal"],"location":"val","confirmation":"seller_absorption","style":"intraday"},
 {"name":"VAH rejection","side":"short","regimes":["balanced","potential_reversal"],"location":"vah","confirmation":"buyer_absorption","style":"intraday"},
 {"name":"Bullish delta divergence","side":"long","regimes":["balanced","bearish_trending","potential_reversal"],"location":"swing_low","confirmation":"bullish_divergence","style":"intraday"},
 {"name":"Bearish delta divergence","side":"short","regimes":["balanced","bullish_trending","potential_reversal"],"location":"swing_high","confirmation":"bearish_divergence","style":"intraday"},
 {"name":"POC long continuation","side":"long","regimes":["bullish_trending"],"location":"poc","confirmation":"buy_stack","style":"intraday"},
 {"name":"POC short continuation","side":"short","regimes":["bearish_trending"],"location":"poc","confirmation":"sell_stack","style":"intraday"},
 {"name":"VWAP long pullback","side":"long","regimes":["bullish_trending"],"location":"vwap","confirmation":"positive_delta","style":"intraday"},
 {"name":"VWAP short pullback","side":"short","regimes":["bearish_trending"],"location":"vwap","confirmation":"negative_delta","style":"intraday"},
 {"name":"Book pressure long","side":"long","regimes":["bullish_trending","expansion"],"location":"vwap","confirmation":"book_buy","style":"scalp"},
 {"name":"Book pressure short","side":"short","regimes":["bearish_trending","expansion"],"location":"vwap","confirmation":"book_sell","style":"scalp"},
)
# These additions are separate immutable definitions. The reference level
# precedes the sweep/breakout; no developing profile can move the level.
SEQUENCE_STRATEGIES=(
 {"name":"Sell-side sweep and reclaim","side":"long","regimes":["balanced","expansion","bearish_trending"],"location":"prior_bar_low","confirmation":"sell_sweep_reclaim","style":"intraday"},
 {"name":"Buy-side sweep and reclaim","side":"short","regimes":["balanced","expansion","bullish_trending"],"location":"prior_bar_high","confirmation":"buy_sweep_reclaim","style":"intraday"},
 {"name":"Failed breakout - trapped buyers","side":"short","regimes":["balanced","expansion","bullish_trending"],"location":"prior_bar_high","confirmation":"trapped_buyers","style":"intraday"},
 {"name":"Failed breakdown - trapped sellers","side":"long","regimes":["balanced","expansion","bearish_trending"],"location":"prior_bar_low","confirmation":"trapped_sellers","style":"intraday"},
)

def sequence_evidence(spec,a,b,c,bucket):
    """Three fully closed consecutive bars: reference, attempt, confirmation.
    Reported-side delta is evidence, not proof of absorption or trader identity."""
    sign=1 if spec["side"]=="long" else -1
    level=a["low"] if sign==1 else a["high"]
    threshold=spec["delta_threshold"]
    excursion=level-b["low"] if sign==1 else b["high"]-level
    if excursion<max(bucket,level*spec["min_excursion_bps"]/10000):return None
    if min(b["volume"],c["volume"],a["volume"])<=0:return None
    bd=b["delta"]/b["volume"];cd=c["delta"]/c["volume"]
    if sign*bd>-threshold or sign*cd<threshold:return None
    # Require material volume in the attempted breakout, and a close on
    # the reclaimed side of the original level in the confirmation bar.
    if b["volume"]<a["volume"]*spec["attempt_volume_ratio"]:return None
    if sign*(c["close"]-level)<bucket:return None
    if sign*(c["close"]-b["close"])<=0:return None
    if sign*(b["close"]-level)>=0:
        if spec["confirmation"] not in ("sell_sweep_reclaim","buy_sweep_reclaim"):return None
    else:
        if spec["confirmation"] not in ("trapped_buyers","trapped_sellers"):return None
    # No second new extreme in the confirmation bar.
    if (sign==1 and c["low"]<b["low"]) or (sign==-1 and c["high"]>b["high"]):return None
    stop=min(b["low"],c["low"],level)-bucket if sign==1 else max(b["high"],c["high"],level)+bucket
    return {"level":level,"stop":stop,"attempt_delta_fraction":bd,"confirmation_delta_fraction":cd,
            "excursion":excursion,"reference_bar":a,"attempt_bar":b,"confirmation_bar":c,
            "attempt_volume_ratio":b["volume"]/a["volume"]}

def definitions():
    result=[]
    for row in STRATEGIES+SEQUENCE_STRATEGIES:
        spec={**row,"version":1,"tolerance_bps":8,"delta_threshold":.20,
              "stack":3,"book_threshold":.4,"max_signal_age":3,"max_spread_bps":4,
              "slippage_bps":2,"min_net_reward_risk":1.2,"reward_risk":2,
              "cooldown_seconds":60,"max_positions":1,"boundary":"UTC day rollover",
              "stop_method":"beyond completed confirmation bar and location by one bucket",
              "risk_tiers":[.0025,.005,.01]}
        if row in SEQUENCE_STRATEGIES:
            spec.update(min_excursion_bps=2,attempt_volume_ratio=1.1,stop_method="beyond sweep/breakout and confirmation extremes by one bucket",readiness="three consecutive completed one-minute bars")
        spec["id"]=hashlib.sha256(json.dumps(spec,sort_keys=True).encode()).hexdigest()[:20]
        result.append(spec)
    return result

def evaluate(snapshot,now):
    """Only consecutive completed observations; developing profile is as-of now.
    Signal evidence is never retroactively changed. No trading action here."""
    bars=[b for b in snapshot["closed_bars"] if b["frame"]==60 and b["complete"]]
    bars.sort(key=lambda b:b["start"])
    result={"regime":"unready","reason":"need_three_consecutive_closed_minutes","matches":[],"evaluated":0}
    daily=snapshot["daily"]
    if not snapshot["trade_fresh"] or not daily or len(bars)<3: return result
    a,b,c=bars[-3:]
    if not a["end"]==b["start"] or not b["end"]==c["start"] or not 0<=now-c["end"]<=65: return result
    p=c["close"];span=max(c["high"]-c["low"],daily["bucket"])
    if a["high"]<b["high"]<c["high"] and a["low"]<b["low"]<c["low"]: regime="bullish_trending"
    elif a["high"]>b["high"]>c["high"] and a["low"]>b["low"]>c["low"]: regime="bearish_trending"
    elif span>2*max(a["high"]-a["low"],b["high"]-b["low"],daily["bucket"]): regime="expansion"
    elif span<.5*max(a["high"]-a["low"],b["high"]-b["low"]): regime="compression"
    else: regime="balanced"
    result.update(regime=regime,reason=None)
    book=snapshot.get("book") or {}
    locations={k:daily[k] for k in ("val","vah","poc","vwap")}
    locations.update(swing_low=min(a["low"],b["low"]),swing_high=max(a["high"],b["high"]))
    delta=c["delta"]/c["volume"]
    confirmations={
      "seller_absorption":delta<=-.2 and p>=c["low"]+.65*span,
      "buyer_absorption":delta>=.2 and p<=c["high"]-.65*span,
      "bullish_divergence":c["low"]<b["low"] and c["delta"]>b["delta"] and p>c["low"]+.5*span,
      "bearish_divergence":c["high"]>b["high"] and c["delta"]<b["delta"] and p<c["high"]-.5*span,
      "buy_stack":c["buy_stack"]>=3 and delta>0,"sell_stack":c["sell_stack"]>=3 and delta<0,
      "positive_delta":delta>=.2,"negative_delta":delta<=-.2,
      "book_buy":book.get("fresh",False) and book.get("imbalance",0)>=.4 and delta>0,
      "book_sell":book.get("fresh",False) and book.get("imbalance",0)<=-.4 and delta<0}
    for spec in definitions():
        result["evaluated"]+=1
        if regime not in spec["regimes"]:continue
        sign=1 if spec["side"]=="long" else -1
        tol=p*spec["tolerance_bps"]/10000
        sequence=None
        if spec["confirmation"] in ("sell_sweep_reclaim","buy_sweep_reclaim","trapped_buyers","trapped_sellers"):
            sequence=sequence_evidence(spec,a,b,c,daily["bucket"])
            if sequence is None:continue
            level=sequence["level"];stop=sequence["stop"]
        else:
            level=locations[spec["location"]]
            if spec["location"] in ("val","vah") and daily["vah"]<=daily["val"]:continue
            reaction=c["low"]<=level+tol and c["high"]>=level-tol and sign*(p-level)>=0
            if not reaction or not confirmations[spec["confirmation"]]:continue
            stop=min(c["low"],level)-daily["bucket"] if sign==1 else max(c["high"],level)+daily["bucket"]
        target=p+sign*abs(p-stop)*spec["reward_risk"]
        if min(stop,target)<=0 or abs(p-stop)<=0: continue
        result["matches"].append({"strategy":spec["id"],"name":spec["name"],"style":spec["style"],"side":spec["side"],
            "observed_ts":now,"bar_end":c["end"],"context":{"regime":regime,"sessions":snapshot["sessions"]},
            "location":{"type":spec["location"],"price":level,"tolerance":tol},
            "confirmation":{"type":spec["confirmation"],"reported_side_delta":delta,"bar":c,
                "book_imbalance":book.get("imbalance"),"aggressor_verified":snapshot["aggressor_verified"],"sequence":sequence},
            "reference_price":p,"stop":stop,"target":target,
            "state":"candidate_only" if not snapshot["aggressor_verified"] else "requires_risk_validation"})
    return result
