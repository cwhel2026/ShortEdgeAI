"""Worker-reported diagnostics for reverse paper strategies."""
import json
import logging
import time

log = logging.getLogger(__name__)

DDL = """
CREATE TABLE IF NOT EXISTS research_reverse_scan (
    id TEXT PRIMARY KEY, included INTEGER NOT NULL, reason TEXT NOT NULL,
    checked_at REAL NOT NULL, activity_ts REAL, symbol TEXT,
    outcome TEXT, missing TEXT, signal TEXT
)
"""


def publish_scanner_status(worker, rows, catalog, sleeping):
    if not rows:
        return
    db = worker.db
    now = time.time()
    status = {}
    report = now >= worker.reverse_report_at
    with db:
        for row in rows:
            sid = row["id"]
            if row["retired"]:
                reason = "retired"
            elif row["paused"]:
                reason = "paused"
            elif not row["registered"] or not row["funded"]:
                reason = "unregistered"
            elif sid not in catalog:
                reason = sleeping.get(sid, "catalogue_limit")
            else:
                reason = sleeping.get(sid, "scanning")
            status[sid] = reason
            db.execute("""
                INSERT INTO research_reverse_scan(id,included,reason,checked_at)
                VALUES(?,?,?,?) ON CONFLICT(id) DO UPDATE SET
                    included=excluded.included,reason=excluded.reason,
                    checked_at=excluded.checked_at
                WHERE excluded.checked_at>=research_reverse_scan.checked_at
                """, (sid, int(reason == "scanning"), reason, now))
            activity = worker.reverse_activity.get(sid)
            if activity:
                ts, symbol, outcome, missing = activity
                db.execute("""
                    UPDATE research_reverse_scan SET activity_ts=?,symbol=?,outcome=?,missing=?
                    WHERE id=? AND (activity_ts IS NULL OR activity_ts<=?)
                    """, (ts, symbol, outcome, missing, sid, ts))
            signal = worker.reverse_signals.get(sid)
            if signal:
                db.execute("UPDATE research_reverse_scan SET signal=? WHERE id=?", (json.dumps(signal), sid))
            if report or worker.reverse_scanner.get(sid) != reason:
                evidence = db.execute("""
                    SELECT
                        (SELECT count(*) FROM research_paused WHERE id=?) AS parent_paused,
                        (SELECT count(*) FROM dynamic_pending WHERE account_id=?) AS pending,
                        (SELECT count(*) FROM research_positions WHERE account_id=?) AS trades,
                        (SELECT state FROM research_capacity_state WHERE strategy_id=?) AS capacity,
                        (SELECT outcome FROM research_reverse_scan WHERE id=?) AS outcome,
                        (SELECT missing FROM research_reverse_scan WHERE id=?) AS missing
                    """, (row["parent_id"], sid, sid, sid, sid, sid)).fetchone()
                log.info(
                    "REVERSE SCANNER | parent=%s child=%s funded=%s registered=%s "
                    "parent_paused=%s scanner=%s capacity=%s outcome=%s missing=%s pending=%d trades=%d",
                    row["parent_id"][:12], sid[:12], row["funded"], row["registered"],
                    evidence["parent_paused"], reason, evidence["capacity"], evidence["outcome"],
                    evidence["missing"], evidence["pending"], evidence["trades"],
                )
    if report:
        worker.reverse_report_at = now + 60
    worker.reverse_scanner = status
    worker.reverse_activity.clear()
    worker.reverse_signals.clear()


def read_status(db, strategy_id, parent):
    registration = db.execute("""
        SELECT
            CASE WHEN d.id IS NOT NULL THEN 1 ELSE 0 END AS registered,
            CASE WHEN p.id IS NOT NULL THEN 1 ELSE 0 END AS paused,
            CASE WHEN original.id IS NOT NULL THEN 1 ELSE 0 END AS original_paused,
            c.state AS capacity_state,c.reason AS capacity_reason
        FROM strategy_registry s
        LEFT JOIN dynamic_active d ON d.id=s.id
        LEFT JOIN research_paused p ON p.id=s.id
        LEFT JOIN research_paused original ON original.id=?
        LEFT JOIN research_capacity_state c ON c.strategy_id=s.id
        WHERE s.id=?
        """, (parent, strategy_id)).fetchone()
    row = db.execute("SELECT * FROM research_reverse_scan WHERE id=?", (strategy_id,)).fetchone()
    scan = dict(row) if row else {}
    fresh = scan.get("checked_at", 0) >= time.time() - 30
    signal_payload = scan.pop("signal", None)
    signal = json.loads(signal_payload) if signal_payload else None
    scan["included"] = bool(scan["included"]) if fresh else None
    if not fresh:
        scan["reason"] = "awaiting_scanner" if not row else "scanner_status_stale"
    pending = db.execute("""
        SELECT symbol,side,ts FROM dynamic_pending WHERE account_id=?
        ORDER BY ts DESC LIMIT 10
        """, (strategy_id,)).fetchall()
    return {
        "id": strategy_id, "original_id": parent,
        **dict(registration),
        "pending_count": db.execute("SELECT count(*) FROM dynamic_pending WHERE account_id=?", (strategy_id,)).fetchone()[0],
        "trade_count": db.execute("SELECT count(*) FROM research_positions WHERE account_id=?", (strategy_id,)).fetchone()[0],
        "scanner": scan, "last_signal": signal,
        "pending": [dict(item) for item in pending],
    }
