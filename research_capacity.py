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

    def sync_catalog(self, active_ids):
        """Ensure every dynamic_active id has a capacity row; respect cap ordering."""
        active_ids = list(active_ids)
        now = time.time()
        active_slots = [self.active_count()]
        with self.db:
            for strategy_id in active_ids:
                row = self.db.execute(
                    "SELECT state FROM research_capacity_state WHERE strategy_id=?",
                    (strategy_id,),
                ).fetchone()
                if row and row[0] == "active_forward_test":
                    continue
                if row and row[0] == "awaiting_capacity":
                    if active_slots[0] < self.limit:
                        self._write_state(
                            strategy_id, "active_forward_test", "catalog_sync", now, active_slots
                        )
                    continue
                if active_slots[0] < self.limit:
                    self._write_state(
                        strategy_id, "active_forward_test", "catalog_sync", now, active_slots
                    )
                else:
                    self._write_state(
                        strategy_id, "awaiting_capacity", f"limit={self.limit}", now, active_slots
                    )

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