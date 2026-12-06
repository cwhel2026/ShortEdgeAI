"""Normalized exchange observations; no network or order submission."""
from decimal import Decimal

POSITION_QTY_KEYS = ("qty", "quantity", "holdVol", "holdVolume", "size")
POSITION_MARKERS = ("symbol", "positionId", "position_id", "holdVol", "qty", "quantity", "size", "holdVolume")
UNRESOLVED_INTENT_STATES = ("reserved", "unknown", "submitted", "partial", "open")
TERMINAL_ORDER_STATES = ("filled", "cancelled", "rejected")


def _row_looks_like_position(row):
    return isinstance(row, dict) and any(k in row for k in POSITION_MARKERS)


def parse_position_quantity(row):
    """Return (quantity or None, status) where status is ok | zero | unknown."""
    if not isinstance(row, dict):
        return None, "unknown"
    if not _row_looks_like_position(row):
        return Decimal(0), "ok"
    found_key = False
    for key in POSITION_QTY_KEYS:
        if key not in row:
            continue
        found_key = True
        raw = row[key]
        if raw is None or raw == "":
            return None, "unknown"
        try:
            qty = Decimal(str(raw))
        except (ArithmeticError, ValueError, TypeError):
            return None, "unknown"
        if not qty.is_finite():
            return None, "unknown"
        if qty == 0:
            return Decimal(0), "zero"
        return qty, "ok"
    if found_key:
        return None, "unknown"
    return None, "unknown"


def _position_qty(row):
    qty, status = parse_position_quantity(row)
    if status == "unknown":
        raise ValueError("Unrecognized position quantity")
    return qty or Decimal(0)


def parse_order_quantity(row):
    """Best-effort pending-order quantity parse; unknown when order row lacks qty."""
    if not isinstance(row, dict):
        return None, "unknown"
    if not (row.get("orderId") or row.get("id") or row.get("clientId") or row.get("client_id")):
        return None, "unknown"
    for key in ("qty", "quantity", "volume", "orderQty", "origQty"):
        if key not in row:
            continue
        raw = row[key]
        if raw is None or raw == "":
            return None, "unknown"
        try:
            qty = Decimal(str(raw))
        except (ArithmeticError, ValueError, TypeError):
            return None, "unknown"
        if not qty.is_finite() or qty < 0:
            return None, "unknown"
        return qty, "ok"
    return None, "unknown"


def snapshot_reconcile_flags(
    db,
    owner,
    *,
    pending_orders,
    positions,
    protection_verified=None,
):
    """Journal vs exchange pending/positions without placing orders."""
    pending_orders = pending_orders if isinstance(pending_orders, list) else []
    positions = positions if isinstance(positions, list) else []
    open_positions = 0
    quantity_unknown = False
    for row in positions:
        qty, status = parse_position_quantity(row)
        if status == "unknown":
            quantity_unknown = True
            continue
        if qty and qty != 0:
            open_positions += 1

    journal_cids = set()
    journal_exchange_ids = set()
    unresolved = 0
    table = db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='order_intents'"
        if not hasattr(db, "conn")
        else "SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='order_intents'"
    ).fetchone()
    if table:
        placeholders = ",".join("?" for _ in UNRESOLVED_INTENT_STATES)
        for row in db.execute(
            f"SELECT client_id,exchange_id,state FROM order_intents WHERE owner=? AND state IN ({placeholders})",
            (str(owner), *UNRESOLVED_INTENT_STATES),
        ).fetchall():
            journal_cids.add(row["client_id"])
            if row["exchange_id"]:
                journal_exchange_ids.add(str(row["exchange_id"]))
            unresolved += 1

    orphan_pending = []
    for order in pending_orders:
        qty, ostatus = parse_order_quantity(order)
        if ostatus == "unknown":
            quantity_unknown = True
        cid = order.get("clientId") or order.get("client_id")
        oid = order.get("orderId") or order.get("id")
        oid = str(oid) if oid else None
        if cid and cid in journal_cids:
            continue
        if oid and oid in journal_exchange_ids:
            continue
        orphan_pending.append(order)

    pending_unknown = bool(orphan_pending) or quantity_unknown
    reconciled = not pending_unknown and unresolved == 0
    if protection_verified is None:
        protection_verified = open_positions == 0
    return {
        "reconciled": reconciled,
        "pending_unknown": pending_unknown,
        "protection_verified": protection_verified,
        "unresolved_intents": unresolved,
        "orphan_pending_orders": len(orphan_pending),
        "open_positions": open_positions,
        "quantity_unknown": quantity_unknown,
    }


def reconcile(intent, observation):
    if observation is None:
        return {"state": "unknown", "block_entries": True}
    if observation.get("client_id") != intent["client_id"]:
        raise ValueError("Client identity mismatch")
    if observation.get("symbol") != intent["symbol"]:
        raise ValueError("Symbol mismatch")
    if observation.get("side") != intent["side"]:
        raise ValueError("Side mismatch")
    exchange_id = observation.get("exchange_id")
    if not exchange_id or (intent.get("exchange_id") and exchange_id != intent["exchange_id"]):
        raise ValueError("Exchange identity mismatch")
    qty = Decimal(str(intent["quantity"]))
    filled = Decimal(str(observation["filled_quantity"]))
    if not qty.is_finite() or not filled.is_finite() or qty <= 0 or not 0 <= filled <= qty:
        raise ValueError("Invalid fill quantity")
    status = observation.get("status")
    if status == "filled" and filled != qty:
        raise ValueError("Inconsistent full fill")
    if status == "rejected" and filled:
        raise ValueError("Inconsistent rejection")
    if status not in ("open", "partial", "filled", "cancelled", "rejected"):
        return {"state": "unknown", "block_entries": True}
    price = None
    if filled:
        price = Decimal(str(observation["average_fill_price"]))
        if not price.is_finite() or price <= 0:
            raise ValueError("Invalid fill price")
    needs_protection = filled > 0 and status in ("open", "partial", "filled")
    return {
        "state": status,
        "exchange_id": exchange_id,
        "filled_quantity": str(filled),
        "average_fill_price": str(price) if price is not None else None,
        "requires_protection": needs_protection,
        "block_entries": status in ("open", "partial") or needs_protection,
    }