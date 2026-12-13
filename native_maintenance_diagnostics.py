"""Read-only isolated-margin approximation for native paper research.

Not Bitunix's exact liquidation formula: no cross collateral, maintenance
deduction, settlement funding, liquidation fee or exchange risk engine.
Never triggers a close or changes the ledger.
"""
import math
import json
import time

def maintenance_snapshot(position,contract,observation,now):
    result={"status":"unavailable","authoritative":False,"liquidation_enabled":False}
    if not isinstance(contract,dict) or not isinstance(observation,dict):
        return {**result,"status":"missing_evidence"}
    try:
        mark=float(observation["mark_price"])
        mark_ts=float(observation["mark_received_ts"])
        contract_ts=float(contract["ts"])
        entry=float(position["entry"])
        qty=float(position["qty"])
        leverage=float(position["risk_leverage"])
        if not all(math.isfinite(v) for v in (mark,mark_ts,contract_ts,entry,qty,leverage,now)) or min(mark,entry,qty)<=0 or leverage<1:
            return {**result,"status":"invalid_evidence"}
        if not 0<=now-mark_ts<=15 or not 0<=now-contract_ts<=600 or mark_ts<position["entry_ts"]:
            return {**result,"status":"stale_evidence"}
        if contract["symbol"]!=position["symbol"] or position["side"] not in ("long","short"):
            return {**result,"status":"wrong_source"}
        notional=qty*mark
        tiers=[t for t in contract["tiers"] if float(t["lo"])<=notional<float(t["hi"])]
        if len(tiers)!=1:return {**result,"status":"tier_unavailable"}
        maintenance=float(tiers[0]["maintenance"])
        if not 0<maintenance<1:return {**result,"status":"invalid_tier"}
        sign=1 if position["side"]=="long" else -1
        margin=qty*entry/leverage
        pnl=sign*qty*(mark-entry)
        required=notional*maintenance
        excess=margin+pnl-required
        if not all(math.isfinite(v) for v in (notional,margin,pnl,required,excess)):
            return {**result,"status":"invalid_evidence"}
        return {**result,"status":"sampled","mark_price":mark,"mark_received_ts":mark_ts,
                "modeled_initial_margin":margin,"unrealized_pnl_before_fees":pnl,
                "modeled_maintenance":required,"maintenance_rate":maintenance,
                "modeled_margin_excess":excess,"modeled_buffer_breached":excess<=0,
                "note":"Illustrative isolated-margin estimate; not an exchange liquidation threshold."}
    except (KeyError,ValueError,TypeError,OverflowError):return {**result,"status":"invalid_evidence"}

def inspect(db,bus,sample,now=None,limit=100):
    now=time.time() if now is None else now
    rows=db.execute("""SELECT p.*, r.leverage AS risk_leverage FROM research_positions p
        JOIN native_paper_accounts n ON n.id=p.account_id
        LEFT JOIN research_position_risk r ON r.id=p.id
        WHERE p.exit_ts IS NULL ORDER BY p.id LIMIT ?""",(limit+1,)).fetchall()
    rows=rows[:limit+1]
    symbols=sorted({r["symbol"] for r in rows[:limit]})
    contracts={}
    if symbols:
        for symbol,raw in zip(symbols,bus.mget(["shortedge:native_contract:"+s for s in symbols])):
            if raw:
                try:contracts[symbol]=json.loads(raw)
                except (TypeError,ValueError):pass
    output=[]
    for row in rows[:limit]:
        p=dict(row)
        result=maintenance_snapshot(p,contracts.get(p["symbol"]),sample.get("observations",{}).get(p["symbol"].split(":",1)[-1]),now)
        output.append({"position_id":p["id"],"symbol":p["symbol"],**result})
    return {"positions":output,"truncated":len(rows)>limit,"liquidation_enabled":False,
            "sampled":sum(p["status"]=="sampled" for p in output),
            "modeled_buffer_breaches":sum(p.get("modeled_buffer_breached",False) for p in output)}
