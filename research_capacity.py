"""Forward research capacity and explicit admission states."""
import os
import time

STATES = (
    "active_forward_test",
    "awaiting_capacity",
    "awaiting_indicators",
)

DDL = """CREATE TABLE IF NOT EXISTS research_capacity_state(
  strategy_id TEXT PRIMARY KEY,
  state TEXT NOT NULL,
  reason TEXT,
  updated_ts REAL NOT NULL
)"""


def max_active_forward():
    raw = os.environ.get("RESEARCH_MAX_ACTIVE_FORWARD", "10000")
    try:
        value = int(raw)
    except ValueError:
        value = 10000
    return max(1, value)


class ResearchCapacityManager:
    def __init__(self, db, limit=None):
        self.db = db
        self.limit = limit if limit is not None else max_active_forward()
        ensure_schema(db)

    def counts(self):
        rows = self.db.execute(
            "SELECT state, count(*) AS n FROM research_capacity_state GROUP BY state"
        ).fetchall()
        out = {state: 0 for state in STATES}
        for row in rows:
            out[row[0]] = row[1]
        out["limit"] = self.limit
        return out

    def state_of(self, strategy_id):
        row = self.db.execute(
            "SELECT state, reason FROM research_capacity_state WHERE strategy_id=?",
            (strategy_id,),
        ).fetchone()
        return (row[0], row[1]) if row else (None, None)

    def states_of(self, strategy_ids):
        ids = sorted(set(strategy_ids))
        result = {}
        for offset in range(0, len(ids), 200):
            chunk = ids[offset:offset+200]
            placeholders = ",".join("?" for _ in chunk)
            rows = self.db.execute(
                "SELECT strategy_id,state,reason FROM research_capacity_state WHERE strategy_id IN ("+placeholders+")",
                tuple(chunk),
            ).fetchall()
            result.update({row[0]: (row[1], row[2]) for row in rows})
        return result

    def set_state(self, strategy_id, state, reason=None, now=None):
        if state not in STATES:
            raise ValueError("Invalid capacity state")
        now = now or time.time()
        with self.db:
            self.db.execute(
                """INSERT INTO research_capacity_state VALUES(?,?,?,?)
                   ON CONFLICT(strategy_id) DO UPDATE SET
                     state=excluded.state, reason=excluded.reason, updated_ts=excluded.updated_ts""",
                (strategy_id, state, reason, now),
            )

    def active_count(self):
        row = self.db.execute(
            "SELECT count(*) FROM research_capacity_state WHERE state=?",
            ("active_forward_test",),
        ).fetchone()
        return row[0] if row else 0

    def can_promote(self):
        return self.active_count() < self.limit

    def promote(self, strategy_id, reason="admitted_forward"):
        if not self.can_promote():
            self.set_state(
                strategy_id,
                "awaiting_capacity",
                f"limit={self.limit}",
            )
            return False
        self.set_state(strategy_id, "active_forward_test", reason)
        return True

    def mark_awaiting_indicators(self, strategy_id, missing_label):
        self.set_state(
            strategy_id,
            "awaiting_indicators",
            f"missing:{missing_label}",
        )

    def evaluable(self, strategy_id):
        state, _ = self.state_of(strategy_id)
        if state is None:
            return True
        return state in ("active_forward_test", "awaiting_indicators")

    def _write_state(self, strategy_id, state, reason, now, active_slots):
        if state == "active_forward_test" and active_slots[0] >= self.limit:
            state = "awaiting_capacity"
            reason = f"limit={self.limit}"
        if state == "active_forward_test":
            active_slots[0] += 1
        self.db.execute(
            """INSERT INTO research_capacity_state VALUES(?,?,?,?)
               ON CONFLICT(strategy_id) DO UPDATE SET
                 state=excluded.state, reason=excluded.reason, updated_ts=excluded.updated_ts""",
            (strategy_id, state, reason, now),
        )

    def sync_catalog(self, active_ids, *, reconcile_excluded=False, displaced=()):
        """Ensure every dynamic_active id has a capacity row; respect cap ordering."""
        active_ids = list(dict.fromkeys(active_ids))
        active_set = set(active_ids)
        now = time.time()
        with self.db:
            if hasattr(self.db, "conn"):
                self.db.execute("SELECT pg_advisory_xact_lock(?,?)",(734820,192))
            existing = {row[0]: row[1] for row in self.db.execute(
                "SELECT strategy_id,state FROM research_capacity_state").fetchall()}
            # Warming strategies retain their reserved admission slot.
            admitted = [sid for sid in active_ids if existing.get(sid) in
                        ("active_forward_test","awaiting_indicators")]
            selected = set(admitted[:self.limit])
            for sid in active_ids:
                if len(selected)>=self.limit:
                    break
                selected.add(sid)
            changes=[]
            if reconcile_excluded:
                excluded = self.db.execute("""
                    SELECT d.id FROM dynamic_active d
                    LEFT JOIN research_paused p ON p.id=d.id
                    LEFT JOIN research_retired r ON r.id=d.id
                    WHERE p.id IS NOT NULL OR r.id IS NOT NULL
                       OR d.definition LIKE ?
                    """,('%"reverse_of"%',)).fetchall()
                for sid in sorted(set(displaced) | {row[0] for row in excluded}):
                    if sid not in active_set and existing.get(sid) != "awaiting_capacity":
                        changes.append((sid, "awaiting_capacity", "outside_entry_catalogue", now))
            for sid in active_ids:
                old=existing.get(sid)
                state=(old if old in ("active_forward_test","awaiting_indicators")
                       else "active_forward_test") if sid in selected else "awaiting_capacity"
                if old!=state:
                    changes.append((sid,state,"catalog_sync" if sid in selected else f"limit={self.limit}",now))
            for start in range(0,len(changes),200):
                chunk=changes[start:start+200]
                self.db.execute("INSERT INTO research_capacity_state VALUES "+
                    ",".join(["(?,?,?,?)"]*len(chunk))+
                    " ON CONFLICT(strategy_id) DO UPDATE SET state=excluded.state,reason=excluded.reason,updated_ts=excluded.updated_ts",
                    tuple(v for row in chunk for v in row))

    def summary(self):
        counts = self.counts()
        counts["active_forward"] = counts.pop("active_forward_test")
        return counts


def ensure_schema(db):
    db.execute(DDL)
    db.commit()


def read_capacity_snapshot(db):
    ensure_schema(db)
    mgr = ResearchCapacityManager(db)
    recent = [
        dict(row)
        for row in db.execute(
            """SELECT strategy_id, state, reason, updated_ts FROM research_capacity_state
               ORDER BY updated_ts DESC LIMIT 20"""
        ).fetchall()
    ]
    return {"counts": mgr.summary(), "recent": recent}