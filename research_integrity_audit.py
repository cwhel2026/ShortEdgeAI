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
    db.execute("CREATE TABLE IF NOT EXISTS research_audit_access(venue TEXT PRIMARY KEY,until_ts REAL NOT NULL,reason TEXT NOT NULL)")
    db.execute("""CREATE TABLE IF NOT EXISTS research_trade_quality(trade_id TEXT PRIMARY KEY,checked_ts REAL NOT NULL,continuity TEXT NOT NULL,entry_liquidity TEXT NOT NULL,exit_liquidity TEXT NOT NULL,quality TEXT NOT NULL)""")
    db.execute("CREATE INDEX IF NOT EXISTS idx_trade_quality_status ON research_trade_quality(quality,checked_ts)")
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

MEXC="https://api.mexc.com/api/v1/contract/"
BITUNIX="https://fapi.bitunix.com/api/v1/futures/market/"

def checked_bar(ts,o,h,l,c,v):
    b={"ts":ts,"open":float(o),"high":float(h),"low":float(l),"close":float(c),"volume":float(v)}
    if not all(positive(b[k]) for k in ("open","high","low","close")) or not b["low"]<=min(b["open"],b["close"])<=max(b["open"],b["close"])<=b["high"]:return None
    return b

def mexc_bar(client,symbol,ts):
    start=int(ts//60)*60
    raw=symbol[:-4]+"_USDT"
    r=client.get(MEXC+"kline/"+raw,params={"interval":"Min1","start":start,"end":start+59})
    r.raise_for_status();body=r.json()
    if body.get("success") is not True or body.get("code")!=0:raise ValueError("MEXC kline response")
    data=body["data"];matches=[i for i,t in enumerate(data["time"]) if int(t)==start]
    if len(matches)!=1:return None
    i=matches[0]
    return checked_bar(start,*(data[k][i] for k in ("open","high","low","close","vol")))

def mexc_recent(client,symbol,ts):
    r=client.get(MEXC+"deals/"+symbol[:-4]+"_USDT",params={"limit":100})
    r.raise_for_status();body=r.json()
    if body.get("success") is not True or body.get("code")!=0:raise ValueError("MEXC deals response")
    raw=body["data"];ticks=[]
    for i,x in enumerate(raw):
        t=int(x["t"])/1000;v=float(x["p"])
        # API does not document stable trade identifiers. Local ordinal only.
        if abs(t-ts)<=5 and positive(v):ticks.append({"id":str(i),"ts":t,"price":v})
    return sorted(ticks,key=lambda x:(x["ts"],int(x["id"]))),len(raw)>=100

def bitunix_bar(client,symbol,ts):
    start=int(ts//60)*60000
    r=client.get(BITUNIX+"kline",params={"symbol":symbol,"interval":"1m","endTime":start+60000,"limit":1,"type":"LAST_PRICE"})
    r.raise_for_status();body=r.json()
    if str(body.get("code"))!="0":raise ValueError("Bitunix kline response")
    rows=body["data"]
    if len(rows)!=1 or int(rows[0]["time"])!=start or rows[0].get("type","LAST_PRICE")!="LAST_PRICE":return None
    b=rows[0];return checked_bar(start/1000,b["open"],b["high"],b["low"],b["close"],b["baseVol"])

def reconcile(e,position,client,local=None,origin=None):
    """Match observation, not simulated fill. Candle range is weaker evidence."""
    origin=origin or {};source=e["source_symbol"];ts=e["observed_ts"];price=e["observed_price"]
    report={"source_symbol":source,"observed_ts":ts,"observed_price":price,"recorded_fill":e["fill_price"],
      "local_bar":local,"local_range":check_range(price,local),"origin":origin,
      "note":"Retrospective market observation verification only; not real order execution or proof of gap-free history."}
    expected=position["entry"] if e["leg"]=="entry" else position["exit_price"]
    if source!=position["symbol"] or not same(expected,e["fill_price"]):
        return "disputed",{**report,"reason":"ledger_source_or_fill_mismatch"}
    if not re.fullmatch(r"(BINANCE|MEXC|BITUNIX):[A-Z0-9]{2,35}USDT",source):
        return "unsupported_venue",{**report,"reason":"independent_lookup_not_implemented_for_source"}
    venue,symbol=source.split(":")
    report["venue"]=venue
    if venue=="BINANCE":
        bar=official_bar(client,symbol,ts);ticks,truncated=official_ticks(client,symbol,ts)
    elif venue=="MEXC":
        bar=mexc_bar(client,symbol,ts);ticks,truncated=mexc_recent(client,symbol,ts)
        report["tick_limit"]="latest_100_only_no_stable_trade_id"
    else:
        bar=bitunix_bar(client,symbol,ts);ticks=[];truncated=False
        report["tick_limit"]="no_documented_public_historical_trade_endpoint"
    report.update(official_bar=bar,official_range=check_range(price,bar),tick_page_truncated=truncated,
        tick_sample=sorted(sorted(ticks,key=lambda x:abs(x["ts"]-ts))[:120],key=lambda x:(x["ts"],int(x["id"]))))
    report["local_candle_discrepancy"]=bool(local and bar and any(not same(local[k],bar[k]) for k in ("open","high","low","close")))
    ident=origin.get("exchange_trade_id") if venue=="BINANCE" else None
    matches=[t for t in ticks if abs(t["ts"]-ts)<=.001 and same(t["price"],price) and (ident is None or t["id"]==str(ident))]
    if report["official_range"]=="outside_range":
        return "disputed",{**report,"reason":"outside_official_completed_candle"}
    if ident is not None and any(t["id"]==str(ident) for t in ticks) and not matches:
        return "disputed",{**report,"reason":"exchange_trade_id_price_or_time_mismatch"}
    if matches:
        return "matched_observation",{**report,"matched_trade":matches[0],"reason":"exact_price_timestamp_and_id" if ident is not None else "exact_price_timestamp"}
    if report["official_range"]=="in_range":return "candle_consistent",{**report,"reason":"completed_range_only_no_independent_tick_match"}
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
              AND (a.trade_id IS NULL OR (a.status IN ('unavailable','unconfirmed','candle_consistent','unsupported_venue') AND a.attempts<4 AND a.checked_ts<=?))
              AND NOT EXISTS (SELECT 1 FROM research_audit_access b WHERE substr(e.source_symbol,1,length(b.venue)+1)=b.venue || ':' AND b.until_ts>?)
              ORDER BY CASE WHEN a.trade_id IS NULL THEN 0 ELSE 1 END,e.observed_ts DESC,e.trade_id,e.leg LIMIT ?""",
              (now-36*3600,now-90,now-600,now,limit)).fetchall()
        with httpx.Client(timeout=3) as client:
            blocked=set()
            for r in rows:
                if time.monotonic()-started>=budget:break
                e=dict(r);origin={};venue=e["source_symbol"].split(":")[0]
                if venue in blocked:continue
                if origins:
                    o=db.execute("SELECT payload FROM research_fill_origin WHERE trade_id=? AND leg=?",(e["trade_id"],e["leg"])).fetchone()
                    if o:origin=json.loads(o[0])
                local=local_bar(db,e["source_symbol"],e["observed_ts"])
                try:status,payload=reconcile(e,e,client,local,origin)
                except (httpx.HTTPError,ValueError,TypeError,KeyError,IndexError) as exc:
                    status,payload="unavailable",{"reason":type(exc).__name__,"source_symbol":e["source_symbol"],"local_range":check_range(e["observed_price"],local)}
                    if isinstance(exc,httpx.HTTPStatusError):
                        code=exc.response.status_code;payload["http_status"]=code
                        if code in (418,429,451,403):
                            blocked.add(venue)
                            with db:db.execute("INSERT INTO research_audit_access VALUES(?,?,?) ON CONFLICT(venue) DO UPDATE SET until_ts=excluded.until_ts,reason=excluded.reason",(venue,now+(3600 if code in (451,403) else 600),"HTTP "+str(code)))
                            log.warning("PAPER AUDIT ACCESS UNAVAILABLE | venue=%s status=%s",venue,code)
                with db:
                    db.execute("""INSERT INTO research_fill_audit VALUES(?,?,?,?,?,?)
                        ON CONFLICT(trade_id,leg) DO UPDATE SET status=excluded.status,checked_ts=excluded.checked_ts,attempts=excluded.attempts,payload=excluded.payload""",
                        (e["trade_id"],e["leg"],status,now,e["audit_attempts"]+1,json.dumps(payload,separators=(",",":"))))
                counts[status]+=1
                if status=="disputed":log.warning("PAPER INTEGRITY DISPUTED | trade=%s symbol=%s leg=%s reason=%s",e["trade_id"][:12],e["source_symbol"],e["leg"],payload["reason"])
        counts["quality_reviews"]=review_closed(db,now,limit=60)
        return dict(counts)
    finally:db.close()

def execution_quality(db,p):
    from assistant_queries import _exists
    from research_continuity import report
    origins={}
    if _exists(db,"research_fill_origin"):
        origins={r["leg"]:json.loads(r["payload"]) for r in db.execute("SELECT leg,payload FROM research_fill_origin WHERE trade_id=?",(p["id"],))}
    return {"continuity":report(db,p),"liquidity":{leg:origins.get(leg,{}).get("liquidity",{"status":"not_recorded"}) for leg in ("entry","exit")}}

def review_closed(db,now,limit=60):
    # Revisit newly reconciled observations without scanning the entire ledger.
    rows=db.execute("""SELECT p.id,p.symbol,p.exit_ts FROM research_positions p
        LEFT JOIN research_trade_quality q ON q.trade_id=p.id
        WHERE p.exit_ts IS NOT NULL AND p.exit_ts>=? AND p.exit_ts<=?
        AND (q.trade_id IS NULL OR EXISTS (SELECT 1 FROM research_fill_audit a WHERE a.trade_id=p.id AND a.checked_ts>q.checked_ts))
        ORDER BY p.exit_ts DESC,p.id LIMIT ?""",(now-36*3600,now-90,limit)).fetchall()
    for p in rows:
        quality=execution_quality(db,p);cov=quality["continuity"]["status"];liquidity=quality["liquidity"]
        a,b=(liquidity[k]["status"] for k in ("entry","exit"))
        audits={r["leg"]:r["status"] for r in trade_report(db,p["id"])}
        if "disputed" in audits.values() or cov=="gap_detected" or any(s in ("more_adverse_snapshot","insufficient_displayed_depth","wrong_venue") for s in (a,b)):
            status="review_required"
        elif cov=="contiguous_observed_ids" and a==b=="snapshot_price_supported" and not any(l.get("provisional_units",True) for l in liquidity.values()) and all(audits.get(k)=="matched_observation" for k in ("entry","exit")):
            status="sampled_evidence_supported"
        else:status="incomplete_evidence"
        with db:
            db.execute("""INSERT INTO research_trade_quality VALUES(?,?,?,?,?,?) ON CONFLICT(trade_id) DO UPDATE SET
                checked_ts=excluded.checked_ts,continuity=excluded.continuity,entry_liquidity=excluded.entry_liquidity,
                exit_liquidity=excluded.exit_liquidity,quality=excluded.quality""",(p["id"],now,cov,a,b,status))
        if status=="review_required":log.warning("PAPER QUALITY REVIEW | trade=%s symbol=%s coverage=%s entry=%s exit=%s",p["id"][:12],p["symbol"],cov,a,b)
    return len(rows)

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
    access=[dict(r) for r in db.execute("SELECT * FROM research_audit_access WHERE until_ts>? ORDER BY venue",(time.time(),))] if _exists(db,"research_audit_access") else []
    quality_counts={r[0]:r[1] for r in db.execute("SELECT quality,COUNT(*) FROM research_trade_quality GROUP BY quality")} if _exists(db,"research_trade_quality") else {}
    qualified=dict(db.execute("""SELECT COUNT(*) AS closed,COALESCE(SUM(p.realized),0) AS pnl FROM research_positions p
        JOIN research_trade_quality q ON q.trade_id=p.id AND q.quality=\'sampled_evidence_supported\' WHERE p.exit_ts IS NOT NULL""").fetchone()) if _exists(db,"research_trade_quality") else {"closed":0,"pnl":0}
    return {"available":True,"sampled_evidence_subset":qualified,"quality_counts":quality_counts,"access_limitations":access,"fill_status_counts":counts,"recent_disputed":rows,"closed_trade_count":total,"both_observations_matched":dict(row),
        "note":"Matched observations do not validate complete tick coverage, liquidity or real fills. All original results retained; unverified and disputed trades are not represented in this subset."}
