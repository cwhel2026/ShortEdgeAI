from dynamic import DynamicWorker
from universal import UniversalLedger


def _open(path, trade_id, expires=200):
    ledger = UniversalLedger(path)
    ledger.account("a")
    assert ledger.open(trade_id, "a", "BITUNIX:BTCUSDT", "long", 100, 100, 1, .06, 95, 110, expires)
    ledger.db.close()


def test_range_touch_closes_at_level_not_last_tick(tmp_path):
    path = str(tmp_path / "paper.sqlite")
    _open(path, "range")
    worker = DynamicWorker(path)
    worker.observe("BITUNIX:BTCUSDT", 150, 101, {}, allow_entries=False, bar_high=102, bar_low=94)
    row = worker.db.execute("SELECT exit_price,reason FROM research_positions WHERE id='range'").fetchone()
    assert row["reason"] == "stop"
    assert row["exit_price"] < 95
    worker.db.close()


def test_expiry_closes_position(tmp_path):
    path = str(tmp_path / "paper.sqlite")
    _open(path, "expiry", expires=150)
    worker = DynamicWorker(path)
    worker.observe("BITUNIX:BTCUSDT", 150, 101, {}, allow_entries=False)
    row = worker.db.execute("SELECT exit_ts,reason FROM research_positions WHERE id='expiry'").fetchone()
    assert row["exit_ts"] == 150
    assert row["reason"] == "expiry"
    worker.db.close()


def test_excursion_checkpoint_skips_unchanged_values(tmp_path):
    from storage import connect
    from research_position_excursions import ensure_schema,write_excursions
    db=connect(tmp_path/"excursion.sqlite")
    try:
        ensure_schema(db)
        write_excursions(db,{"p":(2.,3.)})
        count=db.total_changes
        write_excursions(db,{"p":(1.,3.)})
        assert db.total_changes==count
        write_excursions(db,{"p":(4.,1.)})
        row=db.execute("SELECT mfe_pct,mae_pct FROM research_position_excursions WHERE id='p'").fetchone()
        assert tuple(row)==(4.,3.)
    finally:db.close()
