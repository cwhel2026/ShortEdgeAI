"""Per-strategy account entry locks for multi-partition workers (Postgres + sqlite dev)."""
import threading
import zlib

# Each forward strategy uses one research_accounts row (account_id == strategy id).
# Platform-wide caps use research_capacity (RESEARCH_MAX_ACTIVE_FORWARD).

_sqlite_guard = threading.Lock()
_sqlite_locks: dict[str, threading.Lock] = {}


def account_advisory_key(account_id: str) -> int:
    return zlib.crc32(account_id.encode()) % (2**31)


def _sqlite_lock(account_id: str) -> threading.Lock:
    with _sqlite_guard:
        if account_id not in _sqlite_locks:
            _sqlite_locks[account_id] = threading.Lock()
        return _sqlite_locks[account_id]


def lock_strategy_account_for_entry(db, account_id: str):
    """Serialize entry checks for one strategy account across execution partitions."""
    if not account_id:
        return None
    if hasattr(db, "conn"):
        db.execute("SELECT pg_advisory_xact_lock(?)", (account_advisory_key(account_id),))
        return None
    lock = _sqlite_lock(account_id)
    lock.acquire()
    return lock


def release_strategy_account_lock(lock) -> None:
    if lock is not None:
        lock.release()