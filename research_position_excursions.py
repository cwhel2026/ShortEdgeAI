"""Forward excursion tracking (MFE/MAE) from live ticks — not backtested."""
EXCURSION_DDL = """CREATE TABLE IF NOT EXISTS research_position_excursions(
  id TEXT PRIMARY KEY,
  mfe_pct REAL NOT NULL,
  mae_pct REAL NOT NULL)"""


def ensure_schema(db):
    db.execute(EXCURSION_DDL)


def excursion_values(side, entry, high, low):
    if entry <= 0:
        return
    long = side == "long"
    mfe = ((high / entry - 1) if long else (1 - low / entry)) * 100
    mae = ((1 - low / entry) if long else (high / entry - 1)) * 100
    mfe = max(0.0, mfe)
    mae = max(0.0, mae)
    return mfe, mae


def touch_excursion(db, position_id, side, entry, high, low):
    values = excursion_values(side, entry, high, low)
    if values is None:
        return
    ensure_schema(db)
    write_excursions(db, {position_id: values})


def write_excursions(db, values):
    rows = sorted(values.items())
    for start in range(0, len(rows), 250):
        chunk = rows[start:start+250]
        db.execute(
            "INSERT INTO research_position_excursions VALUES " + ",".join(["(?,?,?)"]*len(chunk)) +
            " ON CONFLICT(id) DO UPDATE SET mfe_pct=CASE WHEN excluded.mfe_pct>research_position_excursions.mfe_pct THEN excluded.mfe_pct ELSE research_position_excursions.mfe_pct END, mae_pct=CASE WHEN excluded.mae_pct>research_position_excursions.mae_pct THEN excluded.mae_pct ELSE research_position_excursions.mae_pct END WHERE excluded.mfe_pct>research_position_excursions.mfe_pct OR excluded.mae_pct>research_position_excursions.mae_pct",
            tuple(v for position_id, pair in chunk for v in (position_id, *pair)),
        )

