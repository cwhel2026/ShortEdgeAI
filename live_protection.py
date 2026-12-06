"""Pure protective order verification; no exchange mutations."""
from decimal import Decimal

def verify_protection(position,orders,now):
    def dec(v):
        d=Decimal(str(v))
        if not d.is_finite() or d<=0: raise ValueError("Invalid positive value")
        return d
    qty=dec(position["quantity"])
    entry=dec(position["entry"])
    stop=dec(position["stop"])
    target=dec(position["target"])
    side=position["side"]
    if side not in ("long","short"): raise ValueError("Invalid position side")
    if not (stop<entry<target if side=="long" else target<entry<stop):
        raise ValueError("Invalid protective levels")
    found={}
    for order in orders:
        if order.get("position_id")!=position["position_id"] or order.get("symbol")!=position["symbol"]: continue
        if order.get("status")!="open" or order.get("reduce_only") is not True: continue
        if order.get("side")!=("sell" if side=="long" else "buy"): continue
        age=Decimal(str(now))-dec(order["observed_ts"])
        if not age.is_finite() or not 0<=age<=3: continue
        leg=order.get("leg")
        if leg not in ("stop","target"): continue
        if order.get("trigger_source")!=position["trigger_source"]: continue
        if dec(order["quantity"])!=qty or dec(order["trigger_price"])!=(stop if leg=="stop" else target): continue
        if not order.get("exchange_id"): continue
        if leg in found: raise ValueError("Duplicate protective leg")
        found[leg]=order["exchange_id"]
    protected=set(found)=={"stop","target"} and found["stop"]!=found["target"]
    return {"protected":protected,"block_entries":not protected,"confirmed_legs":found,
            "requires_operator_attention":not protected}
