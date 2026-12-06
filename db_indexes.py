"""Idempotent performance indexes shared by workers and stores."""


def _table_exists(db, name):
    if hasattr(db, "conn"):
        return (
            db.execute(
                "SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name=?",
                (name,),
            ).fetchone()
            is not None
        )
    return (
        db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
        ).fetchone()
        is not None
    )


def ensure_indexes(db):
    """Create missing indexes; safe to call on every worker startup."""
    statements = []
    if _table_exists(db, "research_positions"):
        statements.extend(
            [
                """CREATE INDEX IF NOT EXISTS idx_research_positions_account_entry
                   ON research_positions(account_id, entry_ts)""",
                """CREATE INDEX IF NOT EXISTS idx_research_positions_open_account
                   ON research_positions(account_id) WHERE exit_ts IS NULL""",
            ]
        )
    if _table_exists(db, "order_intents"):
        statements.extend(
            [
                """CREATE INDEX IF NOT EXISTS idx_order_intents_owner_signal_leg
                   ON order_intents(owner, signal, leg)""",
                """CREATE INDEX IF NOT EXISTS idx_order_intents_owner_updated
                   ON order_intents(owner, updated DESC)""",
            ]
        )
    if _table_exists(db, "historical_candles"):
        statements.append(
            """CREATE INDEX IF NOT EXISTS idx_historical_candles_lookup
               ON historical_candles(symbol, frame, ts)"""
        )
    for sql in statements:
        db.execute(sql)
    if statements:
        db.commit()