"""Operator-controlled emergency rehearsal/runbook.

No scheduler, Telegram activation, or entry logic calls this module.
A preview performs read-only checks; execution requires an exact plan digest
and a separately confirmed operator action. Never auto-retry a mutation.
"""
import hashlib
import json
import time
from decimal import Decimal
from live_exchange_poller import _pending_orders
from live_reconciliation import parse_position_quantity

def snapshot(client, read):
    """Read full ordinary-order and position coverage, and pending TP/SL.
    Any failed or incomplete read is unknown, not an empty account.
    """
    positions=read("positions",{})
    orders=_pending_orders(read("orders",{"limit":100}))
    if not isinstance(positions,list):
        raise ValueError("Unrecognized position response")
    active={}
    for row in positions:
        qty,status=parse_position_quantity(row)
        if status=="unknown" or qty is None:
            raise ValueError("Unknown position quantity")
        if qty==0:continue
        pid=str(row.get("positionId") or "")
        symbol=str(row.get("symbol") or "")
        if not pid or not symbol or pid in active:
            raise ValueError("Missing or duplicate position identity")
        active[pid]=(symbol,str(qty.normalize()))
    pending={}
    for row in orders:
        oid=str(row.get("orderId") or "")
        symbol=str(row.get("symbol") or "")
        if not oid or not symbol or oid in pending:
            raise ValueError("Missing or duplicate order identity")
        pending[oid]=symbol
    tpsl=client.get_pending_tpsl()
    if tpsl.get("outcome")!="confirmed" or not isinstance(tpsl.get("data"),list):
        raise ValueError("TP/SL state unknown")
    return {"positions":active,"orders":pending,"pending_tpsl":len(tpsl["data"])}

def digest_plan(owner,state):
    payload=json.dumps({"owner":str(owner),"state":state},sort_keys=True,separators=(",",":"))
    return hashlib.sha256(payload.encode()).hexdigest()

def runbook(owner,client,read,*,confirm=None,disarm=None):
    """Preview or execute a separately confirmed emergency plan.

    A disarm callback is mandatory for execution and must confirm that no
    automated entries can be submitted. The operator must also prevent
    concurrent manual/API trading. This is deliberately not a background job.
    """
    before=snapshot(client,read)
    token=digest_plan(owner,before)
    if confirm is None:
        return {"mode":"preview","plan":before,"confirmation":token,"mutations":0}
    if confirm!=token:
        raise ValueError("Exchange state changed; review a new emergency plan")
    if disarm is None or disarm() is not True:
        raise ValueError("Emergency disarm not confirmed")
    if snapshot(client,read)!=before:
        raise ValueError("Exchange state changed after disarm; review again")
    mutations=0
    for oid,symbol in sorted(before["orders"].items()):
        result=client.cancel_order(symbol,order_id=oid)
        mutations+=1
        if result.get("outcome")!="confirmed":
            return {"mode":"stopped","reason":"cancel_unconfirmed","mutations":mutations}
    after_cancel=snapshot(client,read)
    if after_cancel["orders"] or after_cancel["positions"]!=before["positions"]:
        return {"mode":"stopped","reason":"state_changed_after_cancel","mutations":mutations}
    remaining=dict(before["positions"])
    for pid in sorted(before["positions"]):
        current=snapshot(client,read)
        if current["orders"] or current["positions"]!=remaining:
            return {"mode":"stopped","reason":"position_state_changed","mutations":mutations}
        result=client.flash_close_position(pid)
        mutations+=1
        if result.get("outcome")!="confirmed":
            return {"mode":"stopped","reason":"close_unconfirmed","mutations":mutations}
        remaining.pop(pid)
        observed=snapshot(client,read)
        if observed["orders"] or observed["positions"]!=remaining:
            return {"mode":"stopped","reason":"close_not_observed","mutations":mutations}
    final=snapshot(client,read)
    flat=not final["positions"] and not final["orders"] and final["pending_tpsl"]==0
    return {"mode":"complete" if flat else "stopped","flat":flat,
            "reason":None if flat else "remaining_exchange_state","mutations":mutations}
