"""Observed-depth paper simulation, never real orders.

Only new cross-venue-confirmed research versions are eligible. Bitunix side
labels are not certified aggressor data. Mark observations are sampled REST,
not tick-level liquidation proof. Incomplete intervals quarantine positions.
"""
import hashlib
import json
import math
import logging
from orderflow_core import MARKETS
from orderflow_risk import assess,depth_fill,RISK_TIERS

log=logging.getLogger("orderflow.paper")
POLICY="cross_venue_observed_depth_v1"
FEE=.0006  # published VIP0 research assumption, not account-specific
MARK_MAX_AGE=3.
BOOK_MAX_AGE=3.
ENTRY_LATENCY=.15
SIGNAL_MAX_AGE=10.
DDL=(
"""CREATE TABLE IF NOT EXISTS oflab_paper_accounts(id TEXT PRIMARY KEY,strategy TEXT NOT NULL,name TEXT NOT NULL,risk REAL NOT NULL,balance REAL NOT NULL,created_at REAL NOT NULL,blocked INTEGER NOT NULL)""",
"""CREATE TABLE IF NOT EXISTS oflab_paper_orders(id TEXT PRIMARY KEY,account_id TEXT NOT NULL,symbol TEXT NOT NULL,state TEXT NOT NULL,updated_at REAL NOT NULL,payload TEXT NOT NULL)""",
"""CREATE INDEX IF NOT EXISTS oflab_paper_state ON oflab_paper_orders(state,symbol)""",
"""CREATE INDEX IF NOT EXISTS oflab_paper_account ON oflab_paper_orders(account_id,state)""",
"""CREATE TABLE IF NOT EXISTS oflab_paper_events(id TEXT PRIMARY KEY,order_id TEXT NOT NULL,ts REAL NOT NULL,kind TEXT NOT NULL,payload TEXT NOT NULL)""",
)
def encode(x):return json.dumps(x,sort_keys=True,separators=(",",":"),allow_nan=False)
def key(*parts):return hashlib.sha256(":".join(map(str,parts)).encode()).hexdigest()
def version_id(base):return key(POLICY,base)[:20]
def ensure_schema(db):
    for sql in DDL:db.execute(sql)

def seed(db,now):
    from orderflow_clc import definitions
    for d in definitions():
        if d["confirmation"] in ("book_buy","book_sell"):continue
        version=version_id(d["id"])
        for risk in RISK_TIERS:
            account=key(version,risk)[:24]
            db.execute("INSERT INTO oflab_paper_accounts VALUES(?,?,?,?,?,?,0) ON CONFLICT DO NOTHING",
                (account,version,d["name"]+" / cross-venue",risk,1000.,now))

def fresh_mark(mark,now):
    return bool(mark and mark.get("source")=="BITUNIX_TICKER_REST" and 0<=now-mark["funding_observed_ts"]<=20 and
        0<=now-mark["observed_ts"]<=MARK_MAX_AGE and
        math.isfinite(mark["markPrice"]) and mark["markPrice"]>0 and
        math.isfinite(mark["nextFundingTime"]) and mark["nextFundingTime"]/1000>now)

def cross_candidates(primary,secondary,now):
    """Independent Binance aggressor confirmation and Bitunix price-only
    context/location. No Bitunix reported-side metric is an entry predicate."""
    from orderflow_clc import evaluate,definitions
    if not primary or not secondary or primary["venue"]!="BITUNIX" or secondary["venue"]!="BINANCE":return []
    if primary["symbol"]!=secondary["symbol"] or not secondary.get("aggressor_verified"):return []
    if not primary.get("trade_fresh") or not secondary.get("trade_fresh"):return []
    if not (primary.get("book") or {}).get("fresh") or not fresh_mark(primary.get("mark"),now):return []
    if primary["symbol"] not in MARKETS:return []
    daily=primary.get("daily")
    bars=sorted((b for b in primary["closed_bars"] if b["frame"]==60 and b["complete"]),key=lambda b:b["start"])
    if not daily or len(bars)<3:return []
    a,b,c=bars[-3:]
    if not a["end"]==b["start"] or not b["end"]==c["start"] or not 0<=now-c["end"]<=SIGNAL_MAX_AGE:return []
    regime=primary.get("clc",{}).get("regime")
    p=c["close"];bucket=daily["bucket"]
    definitions_by_id={d["id"]:d for d in definitions()}
    result=[]
    for confirm in evaluate(secondary,now)["matches"]:
        spec=definitions_by_id[confirm["strategy"]]
        if confirm["bar_end"]!=c["end"] or regime not in spec["regimes"]:continue
        kind=spec["confirmation"];sign=1 if spec["side"]=="long" else -1
        if kind in ("book_buy","book_sell"):continue
        sequence=kind in ("sell_sweep_reclaim","buy_sweep_reclaim","trapped_buyers","trapped_sellers")
        span=max(c["high"]-c["low"],bucket)
        tol=p*spec["tolerance_bps"]/10000
        if sequence:
            level=a["low"] if sign==1 else a["high"]
            excursion=level-b["low"] if sign==1 else b["high"]-level
            if excursion<max(bucket,level*spec["min_excursion_bps"]/10000) or b["volume"]<a["volume"]*spec["attempt_volume_ratio"]:continue
            if sign*(c["close"]-level)<bucket or sign*(c["close"]-b["close"])<=0:continue
            reclaimed=sign*(b["close"]-level)>=0
            if reclaimed!=(kind in ("sell_sweep_reclaim","buy_sweep_reclaim")):continue
            if (sign==1 and c["low"]<b["low"]) or (sign==-1 and c["high"]>b["high"]):continue
            stop=min(b["low"],c["low"],level)-bucket if sign==1 else max(b["high"],c["high"],level)+bucket
        else:
            locations={k:daily[k] for k in ("val","vah","poc","vwap")}
            locations.update(swing_low=min(a["low"],b["low"]),swing_high=max(a["high"],b["high"]))
            level=locations[spec["location"]]
            if spec["location"] in ("val","vah") and daily["vah"]<=daily["val"]:continue
            if not (c["low"]<=level+tol and c["high"]>=level-tol and sign*(p-level)>=0):continue
            if kind=="seller_absorption" and p<c["low"]+.65*span:continue
            if kind=="buyer_absorption" and p>c["high"]-.65*span:continue
            if kind=="bullish_divergence" and not (c["low"]<b["low"] and p>c["low"]+.5*span):continue
            if kind=="bearish_divergence" and not (c["high"]>b["high"] and p<c["high"]-.5*span):continue
            stop=min(c["low"],level)-bucket if sign==1 else max(c["high"],level)+bucket
        target=p+sign*abs(p-stop)*spec["reward_risk"]
        if min(stop,target)<=0 or sign*(p-stop)<=0:continue
        result.append({"base_strategy":spec["id"],"strategy":version_id(spec["id"]),
            "name":spec["name"]+" / cross-venue","symbol":primary["symbol"],"venue":"BITUNIX",
            "side":spec["side"],"style":spec["style"],"policy":POLICY,"observed_ts":now,"bar_end":c["end"],
            "segment":primary["segment"],"run_id":primary["run_id"],"contract":primary.get("contract"),
            "context":{"regime":regime,"sessions":primary["sessions"],"source":"BITUNIX_PRICE"},
            "location":{"type":spec["location"],"price":level,"source":"BITUNIX_PRICE","tolerance":tol},
            "confirmation":{"type":kind,"source":"BINANCE","aggressor_verified":True},
            "primary_price_evidence":{"bars":[{k:x[k] for k in ("start","end","high","low","close","volume")} for x in (a,b,c)],"profile_bucket":bucket},
            "secondary_confirmation":confirm,"reference_price":p,"stop":stop,"target":target,
            "side_semantics":"Bitunix price geometry only; Binance independent aggressor confirmation",
            "state":"provisional_cross_venue_candidate"})
    return result

def save(db,p,state,now,kind):
    p.update(state=state,updated_at=now)
    db.execute("""INSERT INTO oflab_paper_orders VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET
        state=excluded.state,updated_at=excluded.updated_at,payload=excluded.payload""",
        (p["id"],p["account_id"],p["symbol"],state,now,encode(p)))
    db.execute("INSERT INTO oflab_paper_events VALUES(?,?,?,?,?) ON CONFLICT DO NOTHING",
        (key(p["id"],kind,now),p["id"],now,kind,encode(p)))
    log.info("OFLAB PAPER | state=%s id=%s symbol=%s strategy=%s reason=%s",state,p["id"][:12],p["symbol"],p["strategy"][:12],p.get("reason",""))

def uncertain(db,p,now,reason):
    p["reason"]=reason
    if p["state"]=="pending":
        save(db,p,"rejected",now,"rejected")
        return
    # Do not close with a fabricated price or release the reserved margin.
    db.execute("UPDATE oflab_paper_accounts SET blocked=1 WHERE id=?",(p["account_id"],))
    p["net_pnl"]=None
    save(db,p,"uncertain",now,"uncertain")

def reject(db,p,now,reason):
    p["reason"]=reason
    save(db,p,"rejected",now,"rejected")

def queue_signals(db,candidates,now):
    queued=[]
    if not candidates:return queued
    accounts={a["strategy"]:a for a in db.execute("SELECT * FROM oflab_paper_accounts WHERE blocked=0 AND risk=?",(RISK_TIERS[0],))}
    busy={r[0] for r in db.execute("SELECT DISTINCT account_id FROM oflab_paper_orders WHERE state IN ('pending','open','uncertain')")}
    for c in candidates:
        if c.get("policy")!=POLICY or c.get("venue")!="BITUNIX" or c["symbol"] not in MARKETS:continue
        if not 0<=now-c["observed_ts"]<=1 or not 0<=now-c["bar_end"]<=SIGNAL_MAX_AGE:continue
        account=accounts.get(c["strategy"])
        for a in ([account] if account else []):
            # One position or pending order per independent account across correlated markets.
            if a["id"] in busy:continue
            last=db.execute("SELECT MAX(updated_at) FROM oflab_paper_orders WHERE account_id=? AND state='closed'",(a["id"],)).fetchone()[0]
            if last is not None and now-last<60:continue
            order_id=key(a["id"],c["symbol"],c["bar_end"])
            if db.execute("SELECT 1 FROM oflab_paper_orders WHERE id=?",(order_id,)).fetchone():continue
            p={**c,"id":order_id,"account_id":a["id"],"risk_pct":a["risk"],
                "queued_at":now,"expires_at":min(now+3,c["bar_end"]+SIGNAL_MAX_AGE),
                "model":"provisional_observed_depth_sampled_mark","fee_rate":FEE}
            save(db,p,"pending",now,"signal")
            queued.append(order_id);busy.add(a["id"])
    return queued

def close(db,p,now,reason,price=None,quote=None,mark=None):
    sign=1 if p["side"]=="long" else -1
    if reason=="sampled_mark_liquidation":
        # Conservative full isolated margin loss; no invented execution price.
        pnl=-p["margin"];exit_fee=0.;gross=None
    else:
        gross=sign*(price-p["entry"])*p["qty"]
        exit_fee=price*p["qty"]*FEE;pnl=gross-exit_fee
    p.update(reason=reason,exit_ts=now,exit_price=price,exit_fee=exit_fee,
        gross_pnl=gross,net_pnl=pnl-p["entry_fee"],exit_quote=quote,exit_mark=mark,
        evidence_status="provisional_sampled_mark")
    db.execute("UPDATE oflab_paper_accounts SET balance=balance+? WHERE id=?",(pnl,p["account_id"]))
    save(db,p,"closed",now,"closed")

def orders(db,symbol=None):
    sql="SELECT payload FROM oflab_paper_orders WHERE state IN ('pending','open')"
    rows=db.execute(sql+(" AND symbol=?" if symbol else ""),(symbol,) if symbol else ()).fetchall()
    return [json.loads(r[0]) for r in rows]

def recover(db,now):
    for p in orders(db):uncertain(db,p,now,"worker_restart_unobserved_interval")

def loss_today(db,account,now):
    day=int(now//86400)*86400
    total=0.
    for r in db.execute("SELECT payload FROM oflab_paper_orders WHERE account_id=? AND state='closed' AND updated_at>=?",(account,day)):
        x=json.loads(r[0]);total+=min(0.,x["net_pnl"])
    return -total

def advance(db,observations,now,enabled,decision_barriers=None):
    decision_barriers=decision_barriers or {}
    # Only observations received after the signal's durable decision can fill.
    active={}
    for p in orders(db):active.setdefault(p["symbol"],[]).append(p)
    if not active:return
    for e in observations:
        if e.get("venue")!="BITUNIX":continue
        t=e["received"];symbol=e.get("symbol")
        affected=[p for group in active.values() for p in group] if symbol is None else active.get(symbol,[])
        for p in affected:
            if p["state"] not in ("pending","open") or t<p["queued_at"]:continue
            if e["kind"]=="gap" or p["run_id"]!=e.get("run_id",p["run_id"]) or p["segment"]!=e.get("segment",p["segment"]):
                uncertain(db,p,t,"feed_gap_or_segment_change");continue
            if t>now or now-t>10:
                uncertain(db,p,now,"processing_delay");continue
            mark=e.get("mark")
            if p["state"]=="pending":
                if p["risk_pct"] not in RISK_TIERS:reject(db,p,t,"legacy_risk_cohort_retired");continue
                if not enabled:reject(db,p,t,"paper_disabled");continue
                if t>p["expires_at"]:reject(db,p,t,"signal_expired");continue
                barrier=max(p["queued_at"],decision_barriers.get(p["id"],p["queued_at"]))
                if e["kind"]!="book" or t<barrier+ENTRY_LATENCY:continue
                book=e["book"]
                if book["ts"]<barrier:continue
                if not fresh_mark(mark,t) or not 0<=t-book["ts"]<=BOOK_MAX_AGE:reject(db,p,t,"stale_mark_or_book");continue
                if mark["nextFundingTime"]/1000-t<=60:reject(db,p,t,"funding_boundary_too_close");continue
                sign=1 if p["side"]=="long" else -1
                entry=(book["asks"] if sign==1 else book["bids"])[0][0]
                if abs(entry-p["reference_price"])/p["reference_price"]>0.0002:
                    reject(db,p,t,"entry_drift");continue
                a=db.execute("SELECT * FROM oflab_paper_accounts WHERE id=?",(p["account_id"],)).fetchone()
                if not a or a["blocked"]:reject(db,p,t,"account_blocked");continue
                r=assess(p["contract"],p["side"],entry,p["stop"],p["target"],a["balance"],
                    p["risk_pct"],a["balance"],book,t,taker_fee=FEE,daily_loss=loss_today(db,p["account_id"],t))
                if not r["accepted"]:reject(db,p,t,r["reason"]);continue
                fill=r["entry_depth_vwap"];qty=r["qty"];margin=fill*qty/r["requested_leverage"]
                if sign*(mark["markPrice"]-r["liquidation_estimate"])<=fill*.0005:
                    reject(db,p,t,"mark_too_close_to_liquidation");continue
                fee=fill*qty*FEE
                boundary=min((int(t//86400)+1)*86400,mark["nextFundingTime"]/1000-5)
                p.update(entry=fill,qty=qty,entry_ts=t,margin=margin,notional=fill*qty,
                    entry_fee=fee,liquidation=r["liquidation_estimate"],risk_estimate=r["risk_estimate"],
                    leverage=r["requested_leverage"],entry_quote=book,entry_mark=mark,boundary=boundary,
                    funding_ts=mark["nextFundingTime"]/1000,last_book=t,last_mark=mark["observed_ts"],
                    last_observation=t,reason="observed_depth_entry")
                db.execute("UPDATE oflab_paper_accounts SET balance=balance-? WHERE id=?",(fee,p["account_id"]))
                save(db,p,"open",t,"opened");continue
            # Open trades are monitored regardless of entry enablement.
            if t<p["entry_ts"]:continue
            if t<p["last_observation"]:
                uncertain(db,p,now,"out_of_order_execution_observation");continue
            if t>=p["funding_ts"] or (mark and mark["nextFundingTime"]/1000!=p["funding_ts"]):
                uncertain(db,p,t,"funding_boundary_unresolved");continue
            if t-p["last_book"]>BOOK_MAX_AGE or not fresh_mark(mark,t) or mark["observed_ts"]-p["last_mark"]>MARK_MAX_AGE:
                uncertain(db,p,t,"unobserved_book_or_mark_interval");continue
            p["last_mark"]=max(p["last_mark"],mark["observed_ts"]);p["last_observation"]=t
            sign=1 if p["side"]=="long" else -1
            if sign*(mark["markPrice"]-p["liquidation"])<=0:
                close(db,p,t,"sampled_mark_liquidation",mark=mark);continue
            if e["kind"]!="book":continue
            book=e["book"]
            if not 0<=t-book["ts"]<=BOOK_MAX_AGE:
                uncertain(db,p,t,"stale_book");continue
            p["last_book"]=t
            levels=book["bids"] if sign==1 else book["asks"]
            best=levels[0][0]
            reason="stop" if sign*(best-p["stop"])<=0 else "target" if sign*(best-p["target"])>=0 else "intraday_boundary" if t>=p["boundary"] else None
            if not reason:continue
            # A quote crossing liquidation with a noncontemporaneous mark
            # cannot establish stop-before-liquidation ordering.
            if sign*(best-p["liquidation"])<=0:
                uncertain(db,p,t,"ambiguous_stop_vs_liquidation");continue
            fill=depth_fill(levels,p["qty"])
            if fill is None:
                uncertain(db,p,t,"insufficient_exit_depth");continue
            if sign*(fill-p["liquidation"])<=0:
                uncertain(db,p,t,"ambiguous_exit_depth_vs_liquidation");continue
            close(db,p,t,reason,fill,book,mark)
    for group in active.values():
        for p in group:
            if p["state"]=="pending" and now>p["expires_at"]:reject(db,p,now,"signal_expired")
            elif p["state"]=="open":
                if now-p["last_book"]>BOOK_MAX_AGE or now-p["last_mark"]>MARK_MAX_AGE:
                    uncertain(db,p,now,"observation_timeout")
                else:
                    # Persist monitoring checkpoint without an event per quote.
                    db.execute("UPDATE oflab_paper_orders SET payload=?,updated_at=? WHERE id=?",(encode(p),now,p["id"]))

def summary(db,limit=100):
    accounts=[]
    for a in db.execute("SELECT * FROM oflab_paper_accounts ORDER BY balance DESC,id").fetchall():
        records=[json.loads(r[0]) for r in db.execute("SELECT payload FROM oflab_paper_orders WHERE account_id=? AND state IN ('closed','open','uncertain')",(a["id"],))]
        closed=[p for p in records if p["state"]=="closed"]
        pnl=[p["net_pnl"] for p in closed];wins=[x for x in pnl if x>0];loss=[x for x in pnl if x<0]
        accounts.append({**dict(a),"entry_enabled":a["risk"] in RISK_TIERS and not a["blocked"],"cohort":"active_5_percent" if a["risk"] in RISK_TIERS else "legacy_read_only","closed":len(closed),"open":sum(p["state"]=="open" for p in records),
            "uncertain":sum(p["state"]=="uncertain" for p in records),"net_closed_pnl":sum(pnl),
            "win_rate":len(wins)/len(pnl) if pnl else None,"profit_factor":sum(wins)/-sum(loss) if loss else None,
            "evidence":"provisional_not_exchange_reconciled"})
    trades=[json.loads(r[0]) for r in db.execute("SELECT payload FROM oflab_paper_orders ORDER BY updated_at DESC LIMIT ?",(min(200,max(1,limit)),))]
    return {"accounts":accounts,"orders":trades,"mode":"provisional_observed_depth_sampled_mark","real_orders_enabled":False}
