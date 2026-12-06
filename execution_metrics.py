"""Execution worker runtime metrics for dashboards (no credentials)."""
import json
import time

DDL = """CREATE TABLE IF NOT EXISTS execution_runtime_metrics(
  id INTEGER PRIMARY KEY CHECK(id=1),
  collected_at REAL NOT NULL,
  payload TEXT NOT NULL
)"""


def ensure_schema(db):
    db.execute(DDL)
    db.commit()


def write_metrics(db, payload, now=None):
    ensure_schema(db)
    now = now or time.time()
    body = json.dumps(payload, sort_keys=True, allow_nan=False)
    with db:
        db.execute(
            """INSERT INTO execution_runtime_metrics VALUES(1,?,?)
               ON CONFLICT(id) DO UPDATE SET collected_at=excluded.collected_at,payload=excluded.payload""",
            (now, body),
        )


def read_metrics(db):
    ensure_schema(db)
    row = db.execute(
        "SELECT collected_at,payload FROM execution_runtime_metrics WHERE id=1"
    ).fetchone()
    if not row:
        return None
    data = json.loads(row[1])
    return {"collected_at": row[0], **data}