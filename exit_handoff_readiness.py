"""Read-only exit handover prerequisites; not a transfer or activation API.

Report actual observed per-position coverage, freshness, ownership and model
support. A healthy report alone cannot authorize handover: quiescence and a
common durable per-position checkpoint are still mandatory.
"""
import time
from research_continuity import report_open
from research_exit_ownership import read_fence
from price_integrity import mark_details
from native_paper import is_native

def inspect_positions(db,now=None,limit=100):
    now=time.time() if now is None else now
    rows=db.execute("""SELECT p.*,m.ts AS mark_ts,m.price AS mark_price
        FROM research_positions p LEFT JOIN research_prices m ON m.symbol=p.symbol
        WHERE p.exit_ts IS NULL ORDER BY p.entry_ts,p.id""").fetchall()
    counts={}
    details=[]
    supported=0
    for row in rows:
        p=dict(row)
        blockers=[]
        if not p["symbol"].startswith("BINANCE:") or is_native(db,p["account_id"]):
            blockers.append("unsupported_execution_model")
        else:supported+=1
        fence=read_fence(db,p["id"])
        if fence.owner!="research" or fence.epoch!=0:blockers.append("nonlegacy_ownership")
        mark={"ts":p["mark_ts"],"price":p["mark_price"]} if p["mark_ts"] is not None else None
        freshness=mark_details(p,mark,now)["mark_status"]
        if freshness!="fresh":blockers.append("mark_"+freshness)
        coverage=report_open(db,p)
        status=coverage.get("status","unavailable")
        if status!="contiguous_through_last_recorded_id":blockers.append("coverage_"+status)
        if status=="contiguous_through_last_recorded_id" and not 0<=now-coverage.get("last_ts",0)<=30:
            blockers.append("coverage_stale")
        for reason in blockers:counts[reason]=counts.get(reason,0)+1
        if len(details)<limit:
            details.append({"position_id":p["id"],"symbol":p["symbol"],"owner":fence.owner,"epoch":fence.epoch,
                            "coverage":coverage,"mark_status":freshness,"blockers":blockers})
    return {"open_positions":len(rows),"base_model_supported":supported,
            "blocker_counts":counts,"positions":details,"truncated":len(rows)>limit,
            "transfer_enabled":False,
            "mandatory_remaining":["coordinated_quiescence","durable_common_position_checkpoint","verified_recovery_and_failback"],
            "note":"Read-only prerequisites. No position is authorized for transfer by this report."}
