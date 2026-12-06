"""Normalized exchange observations; no network or order submission."""
from decimal import Decimal


def _position_qty(row):
    for key in ("qty", "quantity", "holdVol", "holdVolume", "size"):
        if key in row:
            return Decimal(str(row[key]))
    return Decimal(0)


def snapshot_reconcile_flags(db, owner, *, pending_orders, positions):
    """Journal vs exchange pending/positions without placing orders."""
    pending_orders = pending_orders if isinstance(pending_orders, list) else []
    positions = positions if isinstance(positions, list) else []
    open_positions = 0
    for row in positions:
        try:
            if _position_qty(row) != 0:
                open_positions += 1
        except (ValueError, ArithmeticError, TypeError):
            continue

    journal_cids = set()
    journal_exchange_ids = set()
    unresolved = 0
    table = db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='order_intents'"
        if not hasattr(db, "conn")
        else "SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='order_intents'"
    ).fetchone()
    if table:
        for row in db.execute(
            "SELECT client_id,exchange_id,state FROM order_intents WHERE owner=?",
            (str(owner),),
        ).fetchall():
            journal_cids.add(row["client_id"])
            if row["exchange_id"]:
                journal_exchange_ids.add(str(row["exchange_id"]))
            if row["state"] in ("reserved", "unknown", "submitted"):
                unresolved += 1

    orphan_pending = []
    for order in pending_orders:
        cid = order.get("clientId") or order.get("client_id")
        oid = order.get("orderId") or order.get("id")
        oid = str(oid) if oid else None
        if cid and cid in journal_cids:
            continue
        if oid and oid in journal_exchange_ids:
            continue
        orphan_pending.append(order)

    pending_unknown = bool(orphan_pending)
    reconciled = not pending_unknown and unresolved == 0
    protection_verified = open_positions == 0
    return {
        "reconciled": reconciled,
        "pending_unknown": pending_unknown,
        "protection_verified": protection_verified,
        "unresolved_intents": unresolved,
        "orphan_pending_orders": len(orphan_pending),
        "open_positions": open_positions,
    }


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
