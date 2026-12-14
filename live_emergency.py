"""Operator-controlled emergency rehearsal/runbook.

No scheduler, Telegram activation, or entry logic calls this module.
A preview performs read-only checks; execution requires an exact plan digest
and a separately confirmed operator action. Never auto-retry a mutation.
"""
import hashlib
import json
from live_exchange_poller import _pending_orders
from live_reconciliation import parse_position_quantity, POSITION_QTY_KEYS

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
        if not isinstance(row,dict) or not row.get("positionId") or not row.get("symbol") or not any(k in row for k in POSITION_QTY_KEYS):
            raise ValueError("Invalid position row")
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


def main():
    """Manual Railway shell command. No automatic entry path invokes this."""
    import argparse
    import os
    from live_accounts import LiveAccounts
    from live_exchange_poller import load_api_keys
    from live_exchange_private import BitunixPrivateWrite
    from live_exchange_readonly import read as exchange_read
    from live_execution_worker import ADVISORY_LOCK
    parser=argparse.ArgumentParser(description="Emergency account review; default is read-only")
    parser.add_argument("--owner",required=True)
    parser.add_argument("--confirm",help="Exact digest from a reviewed preview; real cancellations and closes")
    args=parser.parse_args()
    store=LiveAccounts(os.environ["DATABASE_URL"])
    locked=False
    try:
        if not store.member(args.owner):
            raise ValueError("Unknown enrolled account")
        keys=load_api_keys(store.db,args.owner)
        client=BitunixPrivateWrite(keys["key"],keys["secret"])
        def reader(resource,params):
            return exchange_read(keys["key"],keys["secret"],resource,params)["data"]
        if args.confirm:
            if not hasattr(store.db,"conn"):
                raise ValueError("Postgres worker lock required for emergency mutations")
            locked=bool(store.db.execute("SELECT pg_try_advisory_lock(?) AS acquired",(ADVISORY_LOCK,)).fetchone()["acquired"])
            if not locked:
                raise ValueError("Live worker busy; emergency action not confirmed")
        def disarm():
            return store.emergency_disarm(args.owner)["new_entries_disarmed"] is True
        result=runbook(args.owner,client,reader,confirm=args.confirm,disarm=disarm)
        print(json.dumps(result,sort_keys=True))
        return 0 if result["mode"] in ("preview","complete") else 2
    finally:
        if locked:
            store.db.execute("SELECT pg_advisory_unlock(?)",(ADVISORY_LOCK,))
        store.close()


if __name__=="__main__":
    raise SystemExit(main())
