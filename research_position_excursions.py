"""Forward excursion tracking (MFE/MAE) from live ticks — not backtested."""
EXCURSION_DDL = """CREATE TABLE IF NOT EXISTS research_position_excursions(
  id TEXT PRIMARY KEY,
  mfe_pct REAL NOT NULL,
  mae_pct REAL NOT NULL)"""


def ensure_schema(db):
    db.execute(EXCURSION_DDL)


def touch_excursion(db, position_id, side, entry, high, low):
    if entry <= 0:
        return
    long = side == "long"
    mfe = ((high / entry - 1) if long else (1 - low / entry)) * 100
    mae = ((1 - low / entry) if long else (high / entry - 1)) * 100
    mfe = max(0.0, mfe)
    mae = max(0.0, mae)
    ensure_schema(db)
    row = db.execute(
        "SELECT mfe_pct, mae_pct FROM research_position_excursions WHERE id=?", (position_id,)
    ).fetchone()
    if row is None:
        db.execute(
            "INSERT INTO research_position_excursions VALUES(?,?,?)",
            (position_id, mfe, mae),
        )
    else:
        db.execute(
            """UPDATE research_position_excursions SET mfe_pct=?, mae_pct=? WHERE id=?""",
            (max(float(row["mfe_pct"]), mfe), max(float(row["mae_pct"]), mae), position_id),
        )