"""Partition leases, fencing tokens, and paper entry idempotency."""
import os
import socket
import time
import uuid

LEASE_DDL = """CREATE TABLE IF NOT EXISTS research_partition_leases(
  partition_id INTEGER PRIMARY KEY,
  holder TEXT NOT NULL,
  fence_token BIGINT NOT NULL,
  leased_at DOUBLE PRECISION NOT NULL,
  heartbeat_at DOUBLE PRECISION NOT NULL,
  expires_at DOUBLE PRECISION NOT NULL
)"""

IDEMPOTENCY_DDL = """CREATE TABLE IF NOT EXISTS research_paper_idempotency(
  claim_key TEXT PRIMARY KEY,
  holder TEXT NOT NULL,
  fence_token BIGINT NOT NULL,
  created_ts DOUBLE PRECISION NOT NULL
)"""

DEFAULT_LEASE_TTL = 45.0


def worker_instance_id(config):
    explicit = os.environ.get("RESEARCH_WORKER_INSTANCE_ID")
    if explicit:
        return explicit
    host = socket.gethostname().split(".")[0]
    return f"w{config.worker_id}-{host}-{uuid.uuid4().hex[:8]}"


class PartitionLeaseManager:
    """Postgres-backed partition lease with monotonic fencing tokens."""

    def __init__(self, db, partition_id, holder, ttl=None):
        self.db = db
        self.partition_id = int(partition_id)
        self.holder = holder
        self.ttl = ttl if ttl is not None else float(
            os.environ.get("RESEARCH_LEASE_TTL_SECONDS", str(DEFAULT_LEASE_TTL))
        )
        self.fence_token = 0
        ensure_schema(db)

    def acquire(self, now=None):
        now = now or time.time()
        expires = now + self.ttl
        with self.db:
            row = self.db.execute(
                "SELECT holder, fence_token, expires_at FROM research_partition_leases WHERE partition_id=?",
                (self.partition_id,),
            ).fetchone()
            if row and row[0] != self.holder and float(row[2]) > now:
                return False, int(row[1])
            fence = int(row[1]) + 1 if row else 1
            self.db.execute(
                """INSERT INTO research_partition_leases VALUES(?,?,?,?,?,?)
                   ON CONFLICT(partition_id) DO UPDATE SET
                     holder=excluded.holder,
                     fence_token=excluded.fence_token,
                     leased_at=excluded.leased_at,
                     heartbeat_at=excluded.heartbeat_at,
                     expires_at=excluded.expires_at""",
                (self.partition_id, self.holder, fence, now, now, expires),
            )
            check = self.db.execute(
                "SELECT holder, fence_token FROM research_partition_leases WHERE partition_id=?",
                (self.partition_id,),
            ).fetchone()
        if not check or check[0] != self.holder:
            return False, int(check[1]) if check else 0
        self.fence_token = int(check[1])
        return True, self.fence_token

    def renew(self, now=None):
        if not self.fence_token:
            return False
        now = now or time.time()
        expires = now + self.ttl
        with self.db:
            cur = self.db.execute(
                """UPDATE research_partition_leases
                   SET heartbeat_at=?, expires_at=?
                   WHERE partition_id=? AND holder=? AND fence_token=?""",
                (now, expires, self.partition_id, self.holder, self.fence_token),
            )
        return cur.rowcount == 1

    def release(self, now=None):
        """Expire only our own lease, retaining the monotonic fencing token."""
        now = time.time() if now is None else now
        with self.db:
            cur = self.db.execute(
                "UPDATE research_partition_leases SET expires_at=? WHERE partition_id=? AND holder=? AND fence_token=?",
                (now, self.partition_id, self.holder, self.fence_token),
            )
        return cur.rowcount == 1

    def still_holds(self, now=None):
        now = now or time.time()
        row = self.db.execute(
            """SELECT holder, fence_token, expires_at FROM research_partition_leases
               WHERE partition_id=?""",
            (self.partition_id,),
        ).fetchone()
        if not row:
            return False
        return (
            row[0] == self.holder
            and int(row[1]) == self.fence_token
            and float(row[2]) > now
        )


def ensure_schema(db):
    db.execute(LEASE_DDL)
    db.execute(IDEMPOTENCY_DDL)
    db.commit()


def entry_claim_key(account_id, symbol, event_bar_ts, side):
    return f"signal:{account_id}:{symbol}:{int(event_bar_ts)}:{side}"


def open_claim_key(position_id):
    return f"open:{position_id}"


def try_claim(db, claim_key, holder, fence_token, now=None):
    """Reserve idempotency key; returns True if this holder may proceed."""
    ensure_schema(db)
    now = now or time.time()
    with db:
        cur = db.execute(
            """INSERT INTO research_paper_idempotency VALUES(?,?,?,?)
               ON CONFLICT(claim_key) DO NOTHING""",
            (claim_key, holder, int(fence_token), now),
        )
        if cur.rowcount:
            return True
        row = db.execute(
            "SELECT holder, fence_token FROM research_paper_idempotency WHERE claim_key=?",
            (claim_key,),
        ).fetchone()
    if not row:
        return False
    return row[0] == holder and int(row[1]) == int(fence_token)


def read_lease_status(db, partition_id):
    ensure_schema(db)
    row = db.execute(
        "SELECT holder, fence_token, heartbeat_at, expires_at FROM research_partition_leases WHERE partition_id=?",
        (int(partition_id),),
    ).fetchone()
    if not row:
        return None
    return {
        "holder": row[0],
        "fence_token": int(row[1]),
        "heartbeat_at": float(row[2]),
        "expires_at": float(row[3]),
    }