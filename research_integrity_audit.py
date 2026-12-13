"""Retrospective audit only: independent public REST evidence, never a new fill."""
import json
import logging
import math
import re
import time
from collections import Counter
import httpx
from storage import connect

log=logging.getLogger(__name__)
BASE="https://fapi.binance.com/fapi/v1/"
FINAL=("matched_observation","disputed","unconfirmed","unsupported_venue")
def ensure(db):
    db.execute("""CREATE TABLE IF NOT EXISTS research_fill_audit(
      trade_id TEXT NOT NULL,leg TEXT NOT NULL,status TEXT NOT NULL,
      checked_ts REAL NOT NULL,attempts INTEGER NOT NULL,payload TEXT NOT NULL,
      PRIMARY KEY(trade_id,leg))""")
    db.execute("CREATE INDEX IF NOT EXISTS idx_fill_audit_status_checked ON research_fill_audit(status,checked_ts)")
    db.commit()

def finite(v):return isinstance(v,(int,float)) and math.isfinite(v)
def positive(v):return finite(v) and v>0
def same(a,b):return positive(a) and positive(b) and math.isclose(a,b,rel_tol=1e-10,abs_tol=1e-12)

def check_range(price,bar):
    if not bar:return "missing"
    lo,hi=bar["low"],bar["high"]
    if not positive(lo) or not positive(hi) or hi<lo:return "invalid"
    return "in_range" if (lo<=price<=hi or same(price,lo) or same(price,hi)) else "outside_range"

def local_bar(db,source,ts):
    from assistant_queries import _exists
    if not _exists(db,"historical_candles"):return None
    row=db.execute("SELECT ts,open,high,low,close,volume FROM historical_candles WHERE symbol=? AND frame=60 AND ts=?",(source,int(ts//60)*60)).fetchone()
    return dict(row) if row else None

def official_bar(client,symbol,ts):
    start=int(ts//60)*60000
    r=client.get(BASE+"klines",params={"symbol":symbol,"interval":"1m","startTime":start,"endTime":start+59999,"limit":1})
    r.raise_for_status()
    rows=r.json()
    if not isinstance(rows,list) or len(rows)!=1 or int(rows[0][0])!=start or int(rows[0][6])!=start+59999:return None
    b=rows[0];result={"ts":start/1000,"open":float(b[1]),"high":float(b[2]),"low":float(b[3]),"close":float(b[4]),"volume":float(b[5])}
    if not all(positive(result[k]) for k in ("open","high","low","close")) or not result["low"]<=min(result["open"],result["close"])<=max(result["open"],result["close"])<=result["high"]:return None
    return result

def official_ticks(client,symbol,ts):
    center=round(ts*1000)
    # Bounded timestamp window. A full page is not proof of exhaustive coverage.
    start,end=center-5000,center+5000
    r=client.get(BASE+"aggTrades",params={"symbol":symbol,"startTime":start,"endTime":end,"limit":1000})
    r.raise_for_status()
    raw=r.json()
    if not isinstance(raw,list):raise ValueError("Invalid aggregate-trade response")
    ticks=[]
    for x in raw:
        t=int(x["T"]);v=float(x["p"]);identifier=int(x["a"])
        if start<=t<=end and identifier>=0 and positive(v):ticks.append({"id":str(identifier),"ts":t/1000,"price":v})
    ticks.sort(key=lambda t:(t["ts"],int(t["id"])))
    return ticks,len(raw)>=1000

def reconcile(e,position,client,local=None,origin=None):
    """Match observation, not simulated fill. Candle range is weaker evidence."""
    origin=origin or {};source=e["source_symbol"];ts=e["observed_ts"];price=e["observed_price"]
    report={"source_symbol":source,"observed_ts":ts,"observed_price":price,"recorded_fill":e["fill_price"],
      "local_bar":local,"local_range":check_range(price,local),"origin":origin,
      "note":"Retrospective market observation verification only; not real order execution or proof of gap-free history."}
    expected=position["entry"] if e["leg"]=="entry" else position["exit_price"]
    if source!=position["symbol"] or not same(expected,e["fill_price"]):
        return "disputed",{**report,"reason":"ledger_source_or_fill_mismatch"}
    if not re.fullmatch(r"BINANCE:[A-Z0-9]{2,35}",source):
        return "unsupported_venue",{**report,"reason":"independent_trade_lookup_not_implemented_for_venue"}
    symbol=source.split(":")[1]
    bar=official_bar(client,symbol,ts);ticks,truncated=official_ticks(client,symbol,ts)
    report.update(official_bar=bar,official_range=check_range(price,bar),tick_page_truncated=truncated,
        tick_sample=sorted(sorted(ticks,key=lambda x:abs(x["ts"]-ts))[:120],key=lambda x:(x["ts"],int(x["id"]))))
    report["local_candle_discrepancy"]=bool(local and bar and any(not same(local[k],bar[k]) for k in ("open","high","low","close")))
    ident=origin.get("exchange_trade_id")
    matches=[t for t in ticks if abs(t["ts"]-ts)<=.001 and same(t["price"],price) and (ident is None or t["id"]==str(ident))]
    if report["official_range"]=="outside_range":
        return "disputed",{**report,"reason":"outside_official_completed_candle"}
    if ident is not None and any(t["id"]==str(ident) for t in ticks) and not matches:
        return "disputed",{**report,"reason":"exchange_trade_id_price_or_time_mismatch"}
    if matches:
        return "matched_observation",{**report,"matched_trade":matches[0],"reason":"exact_price_timestamp_and_id" if ident is not None else "exact_price_timestamp"}
    return "unconfirmed",{**report,"reason":"no_matching_trade_in_bounded_response"}

def run(path,now=None,limit=24,budget=30):
    """Small batch on scheduler, no network in execution workers."""
    from assistant_queries import _exists
    now=time.time() if now is None else now
    db=connect(path);counts=Counter();started=time.monotonic()
    try:
        if hasattr(db,"conn"):
            db.execute("SET statement_timeout TO '5s'")
            db.execute("SET lock_timeout TO '2s'")
        ensure(db)
        if not _exists(db,"research_fill_evidence"):return {}
        origins=_exists(db,"research_fill_origin")
        rows=db.execute("""SELECT e.*,p.symbol,p.entry,p.exit_price,p.side,p.exit_ts,p.reason,p.account_id,
              COALESCE(a.attempts,0) AS audit_attempts
              FROM research_fill_evidence e JOIN research_positions p ON p.id=e.trade_id
              LEFT JOIN research_fill_audit a ON a.trade_id=e.trade_id AND a.leg=e.leg
              WHERE e.observed_ts>=? AND e.observed_ts<=?
              AND (a.trade_id IS NULL OR (a.status IN ('unavailable','unconfirmed') AND a.attempts<3 AND a.checked_ts<=?))
              ORDER BY CASE WHEN a.trade_id IS NULL THEN 0 ELSE 1 END,e.observed_ts DESC,e.trade_id,e.leg LIMIT ?""",
              (now-36*3600,now-90,now-600,limit)).fetchall()
        with httpx.Client(timeout=3) as client:
            for r in rows:
                if time.monotonic()-started>=budget:break
                e=dict(r);origin={}
                if origins:
                    o=db.execute("SELECT payload FROM research_fill_origin WHERE trade_id=? AND leg=?",(e["trade_id"],e["leg"])).fetchone()
                    if o:origin=json.loads(o[0])
                local=local_bar(db,e["source_symbol"],e["observed_ts"])
                try:status,payload=reconcile(e,e,client,local,origin)
                except (httpx.HTTPError,ValueError,TypeError,KeyError,IndexError) as exc:
                    status,payload="unavailable",{"reason":type(exc).__name__,"source_symbol":e["source_symbol"],"local_range":check_range(e["observed_price"],local)}
                    if isinstance(exc,httpx.HTTPStatusError) and exc.response.status_code in (418,429):break
                with db:
                    db.execute("""INSERT INTO research_fill_audit VALUES(?,?,?,?,?,?)
                        ON CONFLICT(trade_id,leg) DO UPDATE SET status=excluded.status,checked_ts=excluded.checked_ts,attempts=excluded.attempts,payload=excluded.payload""",
                        (e["trade_id"],e["leg"],status,now,e["audit_attempts"]+1,json.dumps(payload,separators=(",",":"))))
                counts[status]+=1
                if status=="disputed":log.warning("PAPER INTEGRITY DISPUTED | trade=%s symbol=%s leg=%s reason=%s",e["trade_id"][:12],e["source_symbol"],e["leg"],payload["reason"])
        return dict(counts)
    finally:db.close()

def trade_report(db,id):
    from assistant_queries import _exists
    if not _exists(db,"research_fill_audit"):return []
    return [{**dict(r),"payload":json.loads(r["payload"])} for r in db.execute("SELECT leg,status,checked_ts,payload FROM research_fill_audit WHERE trade_id=? ORDER BY leg",(id,))]

def summary(db,limit=15):
    from assistant_queries import _exists
    if not _exists(db,"research_fill_audit"):return {"available":False,"note":"Reconciliation has not run yet"}
    counts={r[0]:r[1] for r in db.execute("SELECT status,COUNT(*) FROM research_fill_audit GROUP BY status")}
    rows=[dict(r) for r in db.execute("""SELECT a.trade_id,a.leg,a.status,a.checked_ts,p.symbol,p.account_id,p.realized
       FROM research_fill_audit a JOIN research_positions p ON p.id=a.trade_id WHERE a.status='disputed'
       ORDER BY a.checked_ts DESC LIMIT ?""",(limit,))]
    # A separate evidence-qualified subset, not an altered leaderboard.
    row=db.execute("""SELECT COUNT(*) AS closed,COALESCE(SUM(p.realized),0) AS pnl FROM research_positions p
        JOIN research_fill_audit a ON a.trade_id=p.id AND a.leg='entry' AND a.status='matched_observation'
        JOIN research_fill_audit b ON b.trade_id=p.id AND b.leg='exit' AND b.status='matched_observation'
        WHERE p.exit_ts IS NOT NULL""").fetchone()
    total=db.execute("SELECT COUNT(*) FROM research_positions WHERE exit_ts IS NOT NULL").fetchone()[0]
    return {"available":True,"fill_status_counts":counts,"recent_disputed":rows,"closed_trade_count":total,"both_observations_matched":dict(row),
        "note":"Matched observations do not validate complete tick coverage, liquidity or real fills. All original results retained; unverified and disputed trades are not represented in this subset."}
