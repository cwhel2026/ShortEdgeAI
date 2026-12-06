"""Pure protective order verification; no exchange mutations."""
from decimal import Decimal

from live_reconciliation import parse_position_quantity


def normalize_pending_tpsl(data):
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        for key in ("orderList", "list", "orders"):
            if isinstance(data.get(key), list):
                return data[key]
    return []


def _position_side(row):
    raw = str(row.get("side") or row.get("positionSide") or "").lower()
    if raw in ("buy", "long"):
        return "long"
    if raw in ("sell", "short"):
        return "short"
    return None


def exchange_legs_cover_position(position_row, pending_rows, now, *, trigger_source):
    """True only when REST pending TP and SL cover the position size (exchange evidence)."""
    qty, status = parse_position_quantity(position_row)
    if status == "unknown" or qty is None or qty <= 0:
        return False
    position_id = str(position_row.get("positionId") or position_row.get("id") or "")
    if not position_id:
        return False
    side = _position_side(position_row)
    if side not in ("long", "short"):
        return False
    entry = position_row.get("avgOpenPrice") or position_row.get("openPrice") or position_row.get("entryPrice")
    stop = position_row.get("slPrice") or position_row.get("stopPrice")
    target = position_row.get("tpPrice") or position_row.get("takeProfitPrice")
    if entry is None or stop is None or target is None:
        return False
    position = {
        "position_id": position_id,
        "symbol": str(position_row.get("symbol") or ""),
        "quantity": str(qty),
        "entry": str(entry),
        "stop": str(stop),
        "target": str(target),
        "side": side,
        "trigger_source": trigger_source,
    }
    matched = {"tp": None, "sl": None}
    for row in pending_rows:
        if str(row.get("positionId")) != position_id:
            continue
        if row.get("tpPrice") is not None and str(row.get("tpPrice")) == str(target):
            if str(row.get("tpQty") or row.get("qty") or qty) == str(qty):
                matched["tp"] = row.get("id") or row.get("orderId")
        if row.get("slPrice") is not None and str(row.get("slPrice")) == str(stop):
            if str(row.get("slQty") or row.get("qty") or qty) == str(qty):
                matched["sl"] = row.get("id") or row.get("orderId")
    orders = []
    observed = float(now)
    for leg, oid, price in (
        ("target", matched["tp"], target),
        ("stop", matched["sl"], stop),
    ):
        if not oid:
            continue
        orders.append(
            {
                "position_id": position_id,
                "symbol": position["symbol"],
                "status": "open",
                "reduce_only": True,
                "side": "sell" if side == "long" else "buy",
                "observed_ts": observed,
                "leg": leg,
                "trigger_source": trigger_source,
                "quantity": str(qty),
                "trigger_price": str(price),
                "exchange_id": str(oid),
            }
        )
    if len(orders) < 2:
        return False
    return bool(verify_protection(position, orders, now)["protected"])


def protection_verified_for_open_positions(positions, pending_tpsl, now, *, trigger_source="bitunix_rest"):
    pending_rows = normalize_pending_tpsl(pending_tpsl)
    for row in positions if isinstance(positions, list) else []:
        qty, status = parse_position_quantity(row)
        if status == "unknown":
            return False
        if qty and qty != 0:
            if not exchange_legs_cover_position(row, pending_rows, now, trigger_source=trigger_source):
                return False
    return True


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
