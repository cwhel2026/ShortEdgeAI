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
def definitions():
    result=[]
    for row in STRATEGIES:
        spec={**row,"version":1,"tolerance_bps":8,"delta_threshold":.20,
              "stack":3,"book_threshold":.4,"max_signal_age":3,"max_spread_bps":4,
              "slippage_bps":2,"min_net_reward_risk":1.2,"reward_risk":2,
              "cooldown_seconds":60,"max_positions":1,"boundary":"UTC day rollover",
              "stop_method":"beyond completed confirmation bar and location by one bucket",
              "risk_tiers":[.0025,.005,.01]}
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
        level=locations[spec["location"]];tol=p*spec["tolerance_bps"]/10000
        sign=1 if spec["side"]=="long" else -1
        reaction=c["low"]<=level+tol and c["high"]>=level-tol and sign*(p-level)>=0
        if regime not in spec["regimes"] or not reaction or not confirmations[spec["confirmation"]]: continue
        stop=min(c["low"],level)-daily["bucket"] if sign==1 else max(c["high"],level)+daily["bucket"]
        target=p+sign*abs(p-stop)*spec["reward_risk"]
        if min(stop,target)<=0 or abs(p-stop)<=0: continue
        result["matches"].append({"strategy":spec["id"],"name":spec["name"],"style":spec["style"],"side":spec["side"],
            "observed_ts":now,"bar_end":c["end"],"context":{"regime":regime,"sessions":snapshot["sessions"]},
            "location":{"type":spec["location"],"price":level,"tolerance":tol},
            "confirmation":{"type":spec["confirmation"],"reported_side_delta":delta,"bar":c,
                "book_imbalance":book.get("imbalance"),"aggressor_verified":snapshot["aggressor_verified"]},
            "reference_price":p,"stop":stop,"target":target,
            "state":"candidate_only" if not snapshot["aggressor_verified"] else "requires_risk_validation"})
    return result
