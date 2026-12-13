"""Transactional funding accounting for closed native paper trades.

Disabled by default pending validation of settlement coverage and quantity units.
Only settlements after the persistent accounting activation are eligible.
Open-position funding remains a separate observation, not an account debit.
"""
import os
import math
import time
from decimal import Decimal
from research_exit_ownership import lock_position

def enabled():
    return os.getenv("BITUNIX_NATIVE_FUNDING_ACCOUNTING","false").lower()=="true"

def ensure_schema(db,now=None):
    db.execute("""CREATE TABLE IF NOT EXISTS native_funding_accounting_release(
        id TEXT PRIMARY KEY, activated_ts REAL NOT NULL)""")
    db.execute("""CREATE TABLE IF NOT EXISTS native_funding_applied(
        position_id TEXT NOT NULL, funding_ms BIGINT NOT NULL,
        cost TEXT NOT NULL, applied_ts REAL NOT NULL,
        PRIMARY KEY(position_id,funding_ms))""")
    db.execute("""CREATE TABLE IF NOT EXISTS native_funding_conflicts(
        position_id TEXT NOT NULL, funding_ms BIGINT NOT NULL,
        detected_ts REAL NOT NULL, PRIMARY KEY(position_id,funding_ms))""")
    db.execute("INSERT INTO native_funding_accounting_release VALUES(?,?) ON CONFLICT DO NOTHING",
               ("closed-v1",time.time() if now is None else now))
    db.commit()
    return db.execute("SELECT activated_ts FROM native_funding_accounting_release WHERE id=?",("closed-v1",)).fetchone()[0]

def reconcile_position(db,position_id,cutoff,now=None):
    """Position, applied evidence, balance, realized P&L and stats commit together."""
    now=time.time() if now is None else now
    with db:
        p=lock_position(db,position_id)
        if p is None or p["exit_ts"] is None:return {"status":"not_closed","applied":0}
        if not p["symbol"].startswith("BITUNIX:") or not db.execute(
                "SELECT 1 FROM native_paper_accounts WHERE id=?",(p["account_id"],)).fetchone():
            return {"status":"not_native","applied":0}
        if p["exit_ts"]<=cutoff:return {"status":"before_activation","applied":0}
        prior=db.execute("SELECT cost FROM native_funding_applied WHERE position_id=?",(position_id,)).fetchall()
        already=sum((Decimal(row[0]) for row in prior),Decimal(0))
        if p["funding"] is None or not math.isclose(float(already),p["funding"],rel_tol=1e-12,abs_tol=1e-10):
            return {"status":"existing_funding_mismatch","applied":0}
        if db.execute("SELECT 1 FROM native_funding_conflicts WHERE position_id=? LIMIT 1",(position_id,)).fetchone():
            return {"status":"conflicting_evidence","applied":0}
        rows=db.execute("""SELECT e.funding_ms,e.modeled_cost FROM native_funding_evidence e
            LEFT JOIN native_funding_applied a ON a.position_id=e.position_id AND a.funding_ms=e.funding_ms
            WHERE e.position_id=? AND e.symbol=? AND a.position_id IS NULL
            AND e.funding_ms/1000.0>? AND e.funding_ms/1000.0>? AND e.funding_ms/1000.0<?
            ORDER BY e.funding_ms""",(position_id,p["symbol"],cutoff,p["entry_ts"],p["exit_ts"])).fetchall()
        if not rows:return {"status":"nothing_due","applied":0}
        if not db.execute("SELECT 1 FROM research_forward_stats WHERE account_id=?",(p["account_id"],)).fetchone():
            return {"status":"missing_statistics","applied":0}
        delta=sum((Decimal(row["modeled_cost"]) for row in rows),Decimal(0))
        amount=float(delta);new_funding=float(already+delta);new_net=p["realized"]-amount
        if not all(math.isfinite(v) for v in (amount,new_funding,new_net)):
            raise ValueError("Nonfinite funding correction")
        for row in rows:
            cur=db.execute("INSERT INTO native_funding_applied VALUES(?,?,?,?) ON CONFLICT DO NOTHING",
                           (position_id,row["funding_ms"],row["modeled_cost"],now))
            if cur.rowcount!=1:raise RuntimeError("Concurrent funding application")
        if db.execute("UPDATE research_positions SET funding=?,realized=? WHERE id=? AND exit_ts IS NOT NULL",
                      (new_funding,new_net,position_id)).rowcount!=1:raise RuntimeError("Funding position update failed")
        if db.execute("UPDATE research_accounts SET balance=balance-? WHERE id=?",
                      (amount,p["account_id"])).rowcount!=1:raise RuntimeError("Funding account update failed")
        wins_delta=int(new_net>0)-int(p["realized"]>0)
        if db.execute("""UPDATE research_forward_stats SET net_pnl=net_pnl-?,wins=wins+?,
                      updated_ts=CASE WHEN updated_ts>? THEN updated_ts ELSE ? END WHERE account_id=?""",
                      (amount,wins_delta,now,now,p["account_id"])).rowcount!=1:
            raise RuntimeError("Funding stats update failed")
        from research_evolution import enqueue_profile
        enqueue_profile(db,p["account_id"],now)
        return {"status":"applied","applied":len(rows),"net_cost":str(delta)}

def reconcile_batch(db,cutoff,limit=100):
    rows=db.execute("""SELECT DISTINCT p.id FROM research_positions p
        JOIN native_paper_accounts n ON n.id=p.account_id
        JOIN native_funding_evidence e ON e.position_id=p.id AND e.symbol=p.symbol
        LEFT JOIN native_funding_applied a ON a.position_id=e.position_id AND a.funding_ms=e.funding_ms
        WHERE p.exit_ts IS NOT NULL AND a.position_id IS NULL
          AND e.funding_ms/1000.0>? AND e.funding_ms/1000.0>p.entry_ts
          AND e.funding_ms/1000.0<p.exit_ts
          AND NOT EXISTS (SELECT 1 FROM native_funding_conflicts c WHERE c.position_id=p.id)
        ORDER BY p.id LIMIT ?""",(cutoff,limit)).fetchall()
    counts={"positions":len(rows),"applied":0,"blocked":0}
    for row in rows:
        result=reconcile_position(db,row[0],cutoff)
        counts["applied"]+=result["applied"]
        counts["blocked"]+=result["status"] not in ("applied","nothing_due")
    return counts
