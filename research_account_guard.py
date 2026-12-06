"""Per-strategy account entry locks for multi-partition workers (Postgres)."""
import zlib

# Each forward strategy uses one research_accounts row (account_id == strategy id).
# Limits (daily_max, max_positions, balance) are enforced per strategy account.
# Platform-wide caps use research_capacity (RESEARCH_MAX_ACTIVE_FORWARD), not this module.


def account_advisory_key(account_id: str) -> int:
    return zlib.crc32(account_id.encode()) % (2**31)


def lock_strategy_account_for_entry(db, account_id: str) -> None:
    """Serialize entry checks for one strategy account across execution partitions."""
    if not account_id or not hasattr(db, "conn"):
        return
    db.execute("SELECT pg_advisory_xact_lock(?)", (account_advisory_key(account_id),))