"""Deterministic symbol partitions for horizontally sharded forward execution."""
import json
import os
import time
import zlib
from dataclasses import dataclass

BASE_STREAM = "shortedge:trades"
LIVE_STREAM = "shortedge:trades:live"
BASE_ADVISORY_LOCK = 734820191


@dataclass(frozen=True)
class WorkerShardConfig:
    role: str
    worker_id: int
    worker_count: int

    @property
    def sharded(self):
        return self.worker_count > 1


def load_shard_config():
    role = os.environ.get("RESEARCH_EXECUTION_ROLE", "single").strip().lower()
    worker_id = int(os.environ.get("RESEARCH_WORKER_ID", "0"))
    worker_count = int(os.environ.get("RESEARCH_WORKER_COUNT", "1"))
    if worker_count < 1:
        raise ValueError("RESEARCH_WORKER_COUNT must be >= 1")
    if not 0 <= worker_id < worker_count:
        raise ValueError("RESEARCH_WORKER_ID must satisfy 0 <= id < RESEARCH_WORKER_COUNT")
    if role == "single" and worker_count > 1:
        role = "shard"
    return WorkerShardConfig(role=role, worker_id=worker_id, worker_count=worker_count)


def partition_for_symbol(symbol, worker_count):
    if worker_count <= 1:
        return 0
    return zlib.crc32(symbol.encode()) % worker_count


def owns_symbol(symbol, worker_id, worker_count):
    return partition_for_symbol(symbol, worker_count) == worker_id


def trade_stream_for_symbol(symbol, worker_count):
    """Redis stream key for a trade event (producer side)."""
    if worker_count <= 1:
        return BASE_STREAM
    part = partition_for_symbol(symbol, worker_count)
    return f"{BASE_STREAM}:p{part}"


def consumer_stream(config):
    """Redis stream this worker consumer reads."""
    if not config.sharded:
        return BASE_STREAM
    return f"{BASE_STREAM}:p{config.worker_id}"

def live_stream_for_symbol(symbol, worker_count):
    """Low-latency stream for current market events; replay stays isolated."""
    if worker_count <= 1:
        return LIVE_STREAM
    return f"{LIVE_STREAM}:p{partition_for_symbol(symbol, worker_count)}"

def consumer_live_stream(config):
    if not config.sharded:
        return LIVE_STREAM
    return f"{LIVE_STREAM}:p{config.worker_id}"


def consumer_group(config):
    return "execution" if not config.sharded else f"execution-p{config.worker_id}"


def consumer_name(config):
    return "primary" if not config.sharded else f"worker-{config.worker_id}"


def advisory_lock_key(config):
    if not config.sharded:
        return BASE_ADVISORY_LOCK
    return BASE_ADVISORY_LOCK + 1 + config.worker_id


def acquire_advisory_lock(db, config):
    key = advisory_lock_key(config)
    row = db.execute("SELECT pg_try_advisory_lock(?)", (key,)).fetchone()
    if row[0]:
        return True
    db.execute("SELECT pg_advisory_lock(?)", (key,))
    return True


def publish_worker_count():
    """Feed publishers read shard count (default single stream)."""
    return int(os.environ.get("RESEARCH_WORKER_COUNT", "1"))


def heartbeat_key(worker_id):
    return f"shortedge:research_worker:{worker_id}"


def write_heartbeat(bus, config, now=None):
    now = now or time.time()
    payload = json.dumps(
        {
            "worker_id": config.worker_id,
            "worker_count": config.worker_count,
            "role": config.role,
            "ts": now,
        }
    )
    bus.setex(heartbeat_key(config.worker_id), 90, payload)


def list_heartbeats(bus, worker_count):
    workers = []
    for worker_id in range(worker_count):
        raw = bus.get(heartbeat_key(worker_id))
        if raw:
            workers.append(json.loads(raw))
    return workers


# Distinct from every partition lock. Session-scoped: released on disconnect.
TOPOLOGY_LOCK=734820190

def acquire_topology_lock(db,config,wait=False):
    """Single and sharded writers must not overlap during a coordinated cutover.

    Same-count shard workers may coexist. Different shard counts still require
    a coordinated drain/configuration change; this is not a live migration.
    """
    fn="pg_try_advisory_lock_shared" if config.sharded else "pg_try_advisory_lock"
    if wait:
        db.execute("SELECT "+fn.replace("pg_try_","pg_")+"(?)",(TOPOLOGY_LOCK,)).fetchone()
        return True
    return bool(db.execute("SELECT "+fn+"(?)",(TOPOLOGY_LOCK,)).fetchone()[0])
