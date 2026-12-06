"""Normalized exchange observations; no network or order submission."""
from decimal import Decimal

def reconcile(intent, observation):
    if observation is None:
        return {"state":"unknown","block_entries":True}
    if observation.get("client_id")!=intent["client_id"]:
        raise ValueError("Client identity mismatch")
    if observation.get("symbol")!=intent["symbol"]:
        raise ValueError("Symbol mismatch")
    if observation.get("side")!=intent["side"]:
        raise ValueError("Side mismatch")
    exchange_id=observation.get("exchange_id")
    if not exchange_id or (intent.get("exchange_id") and exchange_id!=intent["exchange_id"]):
        raise ValueError("Exchange identity mismatch")
    qty=Decimal(str(intent["quantity"]))
    filled=Decimal(str(observation["filled_quantity"]))
    if not qty.is_finite() or not filled.is_finite() or qty<=0 or not 0<=filled<=qty:
        raise ValueError("Invalid fill quantity")
    status=observation.get("status")
    if status=="filled" and filled!=qty: raise ValueError("Inconsistent full fill")
    if status=="rejected" and filled: raise ValueError("Inconsistent rejection")
    if status not in ("open","partial","filled","cancelled","rejected"):
        return {"state":"unknown","block_entries":True}
    price=None
    if filled:
        price=Decimal(str(observation["average_fill_price"]))
        if not price.is_finite() or price<=0: raise ValueError("Invalid fill price")
    return {"state":status,"exchange_id":exchange_id,"filled_quantity":str(filled),
            "average_fill_price":str(price) if price is not None else None,
            "requires_protection":filled>0,"block_entries":status in ("open","partial") or filled>0}
