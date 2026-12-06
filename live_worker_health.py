"""Shared heartbeat rows for long-running Railway workers."""
import time

PAPER_COLLECTOR_ID = 1
LIVE_EXECUTION_WORKER_ID = 2
DEFAULT_DISABLED_IDLE_SECONDS = 45.0


def ensure_schema(db):
    db.execute(
        """CREATE TABLE IF NOT EXISTS worker_health(
        id INTEGER PRIMARY KEY,
        last_processed REAL NOT NULL,
        events INTEGER NOT NULL)"""
    )
    if not hasattr(db, "conn"):
        cols = {r[1] for r in db.execute("PRAGMA table_info(worker_health)").fetchall()}
    else:
        rows = db.execute(
            """SELECT column_name FROM information_schema.columns
            WHERE table_schema=current_schema() AND table_name='worker_health'"""
        ).fetchall()
        cols = {r["column_name"] for r in rows}
    if "mode" not in cols:
        db.execute("ALTER TABLE worker_health ADD COLUMN mode TEXT NOT NULL DEFAULT 'ok'")
    db.commit()


def touch_health(db, worker_id, *, now=None, mode="ok", increment=0):
    """Record a heartbeat. mode is ok | disabled | error for operator dashboards."""
    now = time.time() if now is None else now
    ensure_schema(db)
    with db:
        db.execute(
            """INSERT INTO worker_health(id,last_processed,events,mode) VALUES(?,?,?,?)
            ON CONFLICT(id) DO UPDATE SET
            last_processed=excluded.last_processed,
            events=worker_health.events+excluded.events,
            mode=excluded.mode""",
            (int(worker_id), float(now), int(increment), str(mode)),
        )


def read_health(db, worker_id, now=None):
    ensure_schema(db)
    now = time.time() if now is None else now
    row = db.execute(
        "SELECT last_processed,events,mode FROM worker_health WHERE id=?",
        (int(worker_id),),
    ).fetchone()
    if not row:
        return {"passed": False, "checked_at": now, "detail": "no heartbeat"}
    age = now - float(row["last_processed"])
    fresh = 0 <= age <= 90
    try:
        mode = row["mode"]
    except (KeyError, IndexError, TypeError):
        mode = "ok"
    ok_mode = mode in ("ok", "disabled")
    return {
        "passed": fresh and ok_mode,
        "checked_at": now,
        "detail": {
            "age_seconds": age,
            "events": row["events"],
            "mode": mode,
            "worker_id": int(worker_id),
        },
    }


def best_execution_worker_health(db, now=None):
    """Prefer live execution worker (id=2); fall back to paper collector (id=1)."""
    live = read_health(db, LIVE_EXECUTION_WORKER_ID, now=now)
    if live["passed"]:
        return live
    paper = read_health(db, PAPER_COLLECTOR_ID, now=now)
    if paper["passed"]:
        return paper
    if isinstance(live.get("detail"), dict):
        return live
    return paper