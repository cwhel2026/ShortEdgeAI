"""Experimental fenced Binance paper tick consumer; NOT a runnable service.

Only pre-provisioned independent positions with an exact durable checkpoint are
eligible. No transition/provisioning API, exchange execution or automatic failover.
Production remains on research epoch zero. Exercise using disposable test ledgers.
"""
import json
import math
from research_exit_ownership import lock_position,read_fence
from research_continuity import ident
from paper_exit_policy import evaluate_exit,proposed_stop
from paper_position_monitor import linked_event,redis_id
from research_position_excursions import excursion_values,write_excursions

DDL="""CREATE TABLE IF NOT EXISTS research_independent_progress(
    position_id TEXT PRIMARY KEY, epoch BIGINT NOT NULL,
    stream TEXT NOT NULL, event_id TEXT NOT NULL,
    aggregate_id BIGINT NOT NULL, observed_ts DOUBLE PRECISION NOT NULL,
    management TEXT NOT NULL
)"""

def ensure_schema(db):
    from research_position_excursions import ensure_schema as excursions
    excursions(db)
    db.execute(DDL)
    db.commit()

def consume_tick(ledger,position_id,epoch,row,now):
    """Atomic exit, protection and checkpoint update; no entry generation.

    A gap or unexpected source halts progress without advancing the checkpoint.
    No retrospective fabrication or automatic ownership reassignment.
    """
    link=linked_event(row)
    if link is None:return "unlinked_event"
    stream,event=link
    try:
        ts,price=float(row["ts"]),float(row["price"])
        aggregate=ident(row["id"])
        symbol=row["symbol"]
        if aggregate is None or not symbol.startswith("BINANCE:") or not all(math.isfinite(v) for v in (ts,price,now)) or price<=0 or not 0<=now-ts<=30:
            return "invalid_or_stale_tick"
    except (KeyError,TypeError,ValueError,OverflowError):return "invalid_or_stale_tick"
    db=ledger.db
    with db:
        p=lock_position(db,position_id)
        if p is None or p["exit_ts"] is not None:return "not_open"
        fence=read_fence(db,position_id)
        if fence.owner!="independent" or fence.epoch!=epoch:return "not_owner"
        if p["symbol"]!=symbol or ts<=p["entry_ts"]:return "wrong_position_or_pre_entry"
        from native_paper import is_native
        if is_native(db,p["account_id"]):return "unsupported_native_account"
        checkpoint=db.execute("SELECT * FROM research_independent_progress WHERE position_id=?",(position_id,)).fetchone()
        if checkpoint is None or checkpoint["epoch"]!=epoch or checkpoint["stream"]!=stream:
            return "missing_or_wrong_checkpoint"
        if redis_id(event)<=redis_id(checkpoint["event_id"]) or aggregate<=checkpoint["aggregate_id"]:
            return "duplicate_or_old"
        if aggregate!=checkpoint["aggregate_id"]+1 or ts<checkpoint["observed_ts"]:
            return "sequence_gap"
        if redis_id(event)<=redis_id(fence.stream_watermark):return "before_handoff"
        position=dict(p)
        risk=db.execute("SELECT leverage FROM research_position_risk WHERE id=?",(position_id,)).fetchone()
        if risk is None:return "missing_risk"
        position["risk_leverage"]=risk[0]
        management=json.loads(checkpoint["management"])
        if not isinstance(management,dict):return "invalid_management"
        decision=evaluate_exit(position,ts,price)
        excursion=excursion_values(position["side"],position["entry"],price,price)
        if excursion is not None:write_excursions(db,{position_id:excursion})
        if decision:
            evidence={"symbol":symbol,"ts":ts,"price":price,"trigger":decision.trigger,
                      "exchange_trade_id":str(aggregate),"recovered":row.get("recovered")=="1",
                      "primary_stream":stream,"primary_event_id":event,"exit_owner":"independent","exit_epoch":epoch}
            if not ledger._close_locked(position,ts,decision.fill,decision.fill*position["qty"]*.0006,0,decision.reason,evidence):
                raise RuntimeError("Fenced close failed under row lock")
            status="closed"
        else:
            stop=proposed_stop(position,price,management)
            if stop is not None:
                if db.execute("UPDATE research_positions SET stop=? WHERE id=? AND exit_ts IS NULL AND stop=?",
                              (stop,position_id,position["stop"])).rowcount!=1:
                    raise RuntimeError("Fenced protection update failed")
            status="protected" if stop is not None else "observed"
        if db.execute("""UPDATE research_independent_progress SET event_id=?,aggregate_id=?,observed_ts=?
                         WHERE position_id=? AND epoch=? AND event_id=?""",
                      (event,aggregate,ts,position_id,epoch,checkpoint["event_id"])).rowcount!=1:
            raise RuntimeError("Independent checkpoint CAS failed")
        return status
