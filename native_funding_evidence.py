"""Forward settlement evidence, never a rewrite of the authoritative ledger.

Bitunix public funding history includes actual settlement rate and mark price.
The paper funding estimate assumes the pilot's quantity is base-asset units.
Positive cost is a debit, negative cost a credit. No balance mutation.
"""
import asyncio
import json
import math
import time
import logging
from decimal import Decimal, InvalidOperation
import httpx
from native_mark_evidence import get_rows
from storage import connect

log=logging.getLogger(__name__)
KEY="shortedge:native_settlement_health"
WINDOW=86400
DOC="https://www.bitunix.com/api-docs/futures/market/get_funding_rate_history.html"

def ensure_schema(db,now=None):
    now=time.time() if now is None else now
    db.execute("""CREATE TABLE IF NOT EXISTS native_funding_release(
        id TEXT PRIMARY KEY, activated_ts REAL NOT NULL)""")
    db.execute("""CREATE TABLE IF NOT EXISTS native_funding_evidence(
        position_id TEXT NOT NULL, funding_ms BIGINT NOT NULL, symbol TEXT NOT NULL,
        mark_price TEXT NOT NULL, funding_rate TEXT NOT NULL, modeled_cost TEXT NOT NULL,
        recorded_ts REAL NOT NULL, PRIMARY KEY(position_id,funding_ms))""")
    db.execute("""CREATE TABLE IF NOT EXISTS native_funding_conflicts(
        position_id TEXT NOT NULL, funding_ms BIGINT NOT NULL,
        detected_ts REAL NOT NULL, PRIMARY KEY(position_id,funding_ms))""")
    db.execute("INSERT INTO native_funding_release VALUES(?,?) ON CONFLICT DO NOTHING",("forward-v1",now))
    db.commit()
    return db.execute("SELECT activated_ts FROM native_funding_release WHERE id=?",("forward-v1",)).fetchone()[0]

async def fetch_recent_settlements(client,symbol):
    # Use the exchange's documented example request rather than an almost
    # empty time range immediately after activation. Filter locally instead.
    return await get_rows(client,"get_funding_rate_history",{"symbol":symbol,"limit":200})

def parse_settlements(rows,after,now):
    """Reject conflicting or malformed responses, never interpret them as zero."""
    if not isinstance(rows,list) or len(rows)>200:
        raise ValueError("Funding response invalid")
    records={}
    oldest=None
    for row in rows:
        try:
            ms=int(str(row["fundingTime"]))
            mark=Decimal(str(row["markPrice"]))
            rate=Decimal(str(row["fundingRate"]))
            if ms<=0 or not mark.is_finite() or mark<=0 or not rate.is_finite() or abs(rate)>1:
                raise ValueError("Invalid settlement")
        except (KeyError,TypeError,ValueError,InvalidOperation) as exc:
            raise ValueError("Invalid settlement row") from exc
        oldest=ms/1000 if oldest is None else min(oldest,ms/1000)
        if not after<ms/1000<=now:continue
        pair=(mark,rate)
        if ms in records and records[ms]!=pair:
            raise ValueError("Conflicting settlement evidence")
        records[ms]=pair
    if len(rows)==200 and (oldest is None or oldest>after):
        raise ValueError("Funding response potentially truncated within forward window")
    return sorted((ms,*pair) for ms,pair in records.items())

def record_settlements(db,symbol,rows,after,now):
    records=parse_settlements(rows,after,now)
    inserted=conflicts=ambiguous=0
    with db:
        for ms,mark,rate in records:
            ts=ms/1000
            positions=db.execute("""SELECT p.id,p.side,p.qty,p.entry_ts,p.exit_ts
                FROM research_positions p JOIN native_paper_accounts n ON n.id=p.account_id
                WHERE p.symbol=? AND p.entry_ts<=? AND (p.exit_ts IS NULL OR p.exit_ts>=?)""",
                ("BITUNIX:"+symbol,ts,ts)).fetchall()
            for p in positions:
                if p["entry_ts"]==ts or p["exit_ts"]==ts:
                    ambiguous+=1
                    continue
                qty=Decimal(str(p["qty"]))
                if p["side"] not in ("long","short") or not qty.is_finite() or qty<=0:
                    raise ValueError("Invalid paper position")
                cost=qty*mark*rate*(1 if p["side"]=="long" else -1)
                values=(p["id"],ms,"BITUNIX:"+symbol,str(mark),str(rate),str(cost),now)
                cur=db.execute("INSERT INTO native_funding_evidence VALUES(?,?,?,?,?,?,?) ON CONFLICT DO NOTHING",values)
                if cur.rowcount:inserted+=1
                else:
                    prior=db.execute("SELECT mark_price,funding_rate,modeled_cost FROM native_funding_evidence WHERE position_id=? AND funding_ms=?",(p["id"],ms)).fetchone()
                    if tuple(Decimal(prior[i]) for i in range(3))!=(mark,rate,cost):
                        conflicts+=1
                        db.execute("INSERT INTO native_funding_conflicts VALUES(?,?,?) ON CONFLICT DO NOTHING",(p["id"],ms,now))
    return {"settlements":len(records),"inserted":inserted,"conflicts":conflicts,"ambiguous_boundaries":ambiguous}

def symbols_for_poll(db,after):
    return sorted({r[0].split(":",1)[1] for r in db.execute("""SELECT DISTINCT p.symbol
        FROM research_positions p JOIN native_paper_accounts n ON n.id=p.account_id
        WHERE p.symbol LIKE ? AND (p.exit_ts IS NULL OR p.exit_ts>?)""",("BITUNIX:%",after))})

def read_summary(db):
    from assistant_queries import _exists
    if not _exists(db,"native_funding_release"):return {"status":"not_started","ledger_applied":False}
    cutoff=db.execute("SELECT activated_ts FROM native_funding_release WHERE id=?",("forward-v1",)).fetchone()
    if not cutoff:return {"status":"not_started","ledger_applied":False}
    # Aggregate decimal strings without silently casting/rounding in SQL.
    # Bound API work; the total is explicitly for the returned sample only.
    rows=db.execute("""SELECT e.position_id,e.modeled_cost FROM native_funding_evidence e
        JOIN research_positions p ON p.id=e.position_id
        WHERE p.entry_ts<e.funding_ms/1000.0 AND (p.exit_ts IS NULL OR p.exit_ts>e.funding_ms/1000.0)
        ORDER BY e.funding_ms DESC,e.position_id LIMIT 1001""").fetchall()
    costs={}
    for r in rows[:1000]:costs[r[0]]=costs.get(r[0],Decimal(0))+Decimal(r[1])
    return {"status":"observing","activated_ts":cutoff[0],"ledger_applied":False,
            "sample_records":min(len(rows),1000),"truncated":len(rows)>1000,
            "sample_modeled_net_cost":str(sum(costs.values(),Decimal(0))),
            "note":"Separate estimates from published settlements, not complete coverage or actual account funding."}

def initialize(path):
    db=connect(path)
    try:return ensure_schema(db)
    finally:db.close()

def discover(path,after):
    db=connect(path)
    try:return symbols_for_poll(db,after)
    finally:db.close()

def ingest(path,symbol,rows,after,now):
    db=connect(path)
    try:return record_settlements(db,symbol,rows,after,now)
    finally:db.close()

def due_symbols(symbols,attempted,now,limit=4):
    return sorted((s for s in symbols if now-attempted.get(s,0)>=60),
                  key=lambda s:(attempted.get(s,0),s))[:limit]

def account_settlements(path):
    from native_funding_accounting import enabled,ensure_schema,reconcile_batch
    if not enabled():return {"enabled":False,"applied":0}
    db=connect(path)
    try:
        cutoff=ensure_schema(db)
        return {"enabled":True,"activated_ts":cutoff,**reconcile_batch(db,cutoff)}
    finally:db.close()

async def run(bus,path):
    cutoff=await asyncio.to_thread(initialize,path)
    scanned={};attempted={}
    async with httpx.AsyncClient(timeout=4) as client:
        while True:
            try:
                now=time.time()
                after=max(cutoff,now-WINDOW)
                symbols=await asyncio.to_thread(discover,path,after)
                scanned={s:t for s,t in scanned.items() if s in symbols}
                attempted={s:t for s,t in attempted.items() if s in symbols}
                due=due_symbols(symbols,attempted,now)
                counts={"settlements":0,"inserted":0,"conflicts":0,"ambiguous_boundaries":0,"failed":0}
                for s in due:
                    attempted[s]=now
                    try:
                        rows=await fetch_recent_settlements(client,s)
                        result=await asyncio.to_thread(ingest,path,s,rows,after,now)
                        for k,v in result.items():counts[k]+=v
                        scanned[s]=now
                    except asyncio.CancelledError:raise
                    except Exception as exc:
                        counts["failed"]+=1
                        reason=str(exc)[:200] if isinstance(exc,(ValueError,httpx.HTTPStatusError)) else "internal or transport error"
                        log.warning("NATIVE FUNDING SAMPLE FAILED | symbol=%s type=%s reason=%s",s,type(exc).__name__,reason)
                    await asyncio.sleep(.3)
                accounting=await asyncio.to_thread(account_settlements,path)
                payload={"as_of":time.time(),"activated_ts":cutoff,"symbols":len(symbols),
                         "recently_polled":sum(now-t<=120 for t in scanned.values()),
                         "recently_attempted":sum(now-t<=120 for t in attempted.values()),**counts,
                         "ledger_applied":False,"closed_trade_accounting":accounting,"window_seconds":WINDOW}
                await bus.set(KEY,json.dumps(payload),ex=90)
                log.info("NATIVE FUNDING SETTLEMENTS | %s",json.dumps(payload))
            except asyncio.CancelledError:raise
            except Exception:log.exception("NATIVE FUNDING OBSERVER FAILED")
            await asyncio.sleep(15)
