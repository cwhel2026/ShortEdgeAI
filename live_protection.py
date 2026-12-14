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
    """Verify actual REST TP/SL legs; open-position endpoint omits their prices."""
    try:
        qty,status=parse_position_quantity(position_row)
        pid=str(position_row.get("positionId") or position_row.get("id") or "")
        symbol=str(position_row.get("symbol") or "")
        side=_position_side(position_row)
        entry=Decimal(str(position_row.get("avgOpenPrice") or position_row.get("openPrice") or position_row.get("entryPrice")))
        if status=="unknown" or qty is None or qty<=0 or not pid or not symbol or side not in ("long","short") or not entry.is_finite() or entry<=0:
            return False
        expected={"tp":position_row.get("tpPrice") or position_row.get("takeProfitPrice"),
                  "sl":position_row.get("slPrice") or position_row.get("stopPrice")}
        found={"tp":[],"sl":[]}
        for row in pending_rows:
            if not isinstance(row,dict) or str(row.get("positionId"))!=pid or row.get("symbol")!=symbol:
                continue
            oid=row.get("id") or row.get("orderId")
            if not oid:continue
            for leg in ("tp","sl"):
                raw=row.get(leg+"Price")
                if raw in (None,"","0",0):continue
                price=Decimal(str(raw))
                amount=Decimal(str(row.get(leg+"Qty")))
                if not price.is_finite() or price<=0 or not amount.is_finite() or amount!=qty:
                    return False
                if row.get(leg+"StopType") not in ("LAST_PRICE","MARK_PRICE"):
                    return False
                if expected[leg] not in (None,"","0",0) and price!=Decimal(str(expected[leg])):
                    return False
                # Conservative entry-bracket policy; do not certify unknown
                # or adverse levels. Trailing stops require a separate policy.
                if (price>entry)!=(side=="long" if leg=="tp" else side=="short") or price==entry:
                    return False
                if leg=="sl" and row.get("slOrderType","MARKET")!="MARKET":
                    return False
                found[leg].append((str(oid),price))
        # Bitunix may return both independently specified legs in one TP/SL
        # order row with a single id. Explicit price/qty on each leg is required.
        return len(found["tp"])==1 and len(found["sl"])==1
    except (ArithmeticError,ValueError,TypeError,AttributeError):
        return False

def protection_verified_for_open_positions(positions, pending_tpsl, now, *, trigger_source="bitunix_rest"):
    if not isinstance(positions,list) or not isinstance(pending_tpsl,list) or len(pending_tpsl)>=100:
        return False
    pending_rows=pending_tpsl
    for row in positions:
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
