"""Read-only status reporting for the persistent owner-created 24/7 cohort."""
import json
import time
import logging

def is_cohort(row):
    cfg=json.loads(row["definition"]).get("execution",{})
    return cfg.get("daily_max")==0 and cfg.get("max_positions")==3

def cohort_rows(db):
    rows=db.execute("""SELECT s.id,s.definition,s.created_ts,
       CASE WHEN d.id IS NULL THEN 0 ELSE 1 END AS registered,
       CASE WHEN p.id IS NULL THEN 0 ELSE 1 END AS paused,
       CASE WHEN r.id IS NULL THEN 0 ELSE 1 END AS retired
       FROM strategy_registry s JOIN research_accounts a ON a.id=s.id
       LEFT JOIN dynamic_active d ON d.id=s.id
       LEFT JOIN research_paused p ON p.id=s.id LEFT JOIN research_retired r ON r.id=s.id
       WHERE a.initial_balance=1000 AND s.parent_id IS NOT NULL AND (s.hypothesis LIKE ? OR s.hypothesis LIKE ?)
       ORDER BY s.created_ts,s.id""",("24/7 top-5 clone of %","Bitunix native pilot of %")).fetchall()
    return [r for r in rows if is_cohort(r)]

def ensure_schema(db):
    db.execute("""CREATE TABLE IF NOT EXISTS research_cohort_scan(
       id TEXT PRIMARY KEY,reason TEXT NOT NULL,checked_at REAL NOT NULL,
       activity_ts REAL,symbol TEXT,outcome TEXT,missing TEXT)""")
    db.commit()

def publish_status(worker,rows,catalog,sleeping):
    now=time.time()
    report=now>=worker.cohort_report_at
    status={}
    with worker.db:
        for row in rows:
            sid=row["id"]
            reason=("retired" if row["retired"] else "paused" if row["paused"] else
                "unregistered" if not row["registered"] else "catalogue_limit" if sid not in catalog
                else sleeping.get(sid,"scanning"))
            status[sid]=reason
            worker.db.execute("""INSERT INTO research_cohort_scan(id,reason,checked_at) VALUES(?,?,?)
              ON CONFLICT(id) DO UPDATE SET reason=excluded.reason,checked_at=excluded.checked_at
              WHERE excluded.checked_at>=research_cohort_scan.checked_at""",(sid,reason,now))
            activity=worker.cohort_activity.get(sid)
            if activity:
                ts,symbol,outcome,missing=activity
                worker.db.execute("""UPDATE research_cohort_scan SET activity_ts=?,symbol=?,outcome=?,missing=?
                  WHERE id=? AND (activity_ts IS NULL OR activity_ts<=?)""",(ts,symbol,outcome,missing,sid,ts))
            if report or worker.cohort_status.get(sid)!=reason:
                logging.info("24/7 SCANNER | strategy=%s status=%s last_activity=%s",sid[:12],reason,activity)
    worker.cohort_status=status
    worker.cohort_activity.clear()
    if report: worker.cohort_report_at=now+60

def read_status(db,sid,now=None):
    # Old deployments and fixture databases may not have worker diagnostics.
    from assistant_queries import _exists
    if not _exists(db,"research_cohort_scan"): return None
    row=db.execute("SELECT * FROM research_cohort_scan WHERE id=?",(sid,)).fetchone()
    if not row: return None
    out=dict(row)
    now=time.time() if now is None else now
    if not 0<=now-out["checked_at"]<=30:
        out["reason"]="scanner_status_stale"
    return out
