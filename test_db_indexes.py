from db_indexes import ensure_indexes


def test_ensure_indexes_idempotent(tmp_path):
    from storage import connect

    db = connect(tmp_path / "idx.db")
    try:
        db.execute(
            """CREATE TABLE IF NOT EXISTS research_positions(
            id TEXT PRIMARY KEY, account_id TEXT, symbol TEXT, side TEXT,
            entry_ts REAL, entry REAL, qty REAL, entry_fee REAL, stop REAL,
            target REAL, expires REAL, exit_ts REAL, exit_price REAL,
            exit_fee REAL, funding REAL, realized REAL, reason TEXT)"""
        )
        db.execute(
            """CREATE TABLE IF NOT EXISTS order_intents(
            client_id TEXT PRIMARY KEY, owner TEXT, signal TEXT, leg TEXT, updated REAL)"""
        )
        db.execute(
            """CREATE TABLE IF NOT EXISTS historical_candles(
            symbol TEXT, frame INTEGER, ts REAL, open REAL, high REAL, low REAL,
            close REAL, volume REAL, PRIMARY KEY(symbol,frame,ts))"""
        )
        db.commit()
        ensure_indexes(db)
        ensure_indexes(db)
        names = {
            row[0]
            for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='index'"
            ).fetchall()
        }
        assert "idx_research_positions_account_entry" in names
        assert "idx_order_intents_owner_signal_leg" in names
    finally:
        db.close()