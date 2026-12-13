from universal import UniversalLedger
from research_checkpoint import write_marks,exit_health

def exercise_marks(ledger,symbol):
    db=ledger.db
    db.execute("CREATE TABLE IF NOT EXISTS dynamic_marks(symbol TEXT PRIMARY KEY, ts REAL NOT NULL)")
    with db:
        write_marks(db,[(symbol,(100,10)),(symbol+"2",(101,11))])
        write_marks(db,[(symbol,(99,5))])
    row=db.execute("SELECT ts,price FROM research_prices WHERE symbol=?",(symbol,)).fetchone()
    assert tuple(row[i] for i in range(2))==(100,10)
    assert db.execute("SELECT ts FROM dynamic_marks WHERE symbol=?",(symbol,)).fetchone()[0]==100
    try:
        with db:
            write_marks(db,[(symbol,(102,12))])
            raise RuntimeError("rollback")
    except RuntimeError:pass
    assert db.execute("SELECT price FROM research_prices WHERE symbol=?",(symbol,)).fetchone()[0]==10
    assert db.execute("SELECT ts FROM dynamic_marks WHERE symbol=?",(symbol,)).fetchone()[0]==100

def test_sqlite_mark_checkpoint_and_rollback(tmp_path):
    l=UniversalLedger(tmp_path/"marks.db")
    try:exercise_marks(l,"BINANCE:TEST")
    finally:l.db.close()

def test_exit_health_distinguishes_no_trigger_from_stale_and_unhandled_trigger(tmp_path):
    l=UniversalLedger(tmp_path/"health.db")
    try:
        for i in range(4):
            account=str(i)
            l.account(account)
            assert l.open(account,account,"BINANCE:TEST"+account,"long",100,100,1,.06,95,110,300)
        l.db.execute("CREATE TABLE IF NOT EXISTS dynamic_marks(symbol TEXT PRIMARY KEY,ts REAL NOT NULL)")
        with l.db:
            write_marks(l.db,[("BINANCE:TEST0",(120,101)),("BINANCE:TEST1",(120,94)),("BINANCE:TEST2",(101,100))])
        h=exit_health(l.db,140)
        assert h["open"]==4 and h["fresh"]==2 and h["current_mark_triggers"]==1
        assert h["stale_or_invalid"]==1 and h["missing"]==1
        assert h["recent_closed"]==0
    finally:l.db.close()


def exercise_combined_checkpoint(path,symbol):
    from dynamic import DynamicWorker
    from research_continuity import Coverage
    from research_checkpoint import flush_price_and_continuity
    import pytest
    worker=DynamicWorker(path,buffered=True)
    db=worker.db
    coverage=Coverage(db)
    try:
        worker.dirty_prices[symbol]=(100,10)
        coverage.observe(symbol,"100",100)
        original=coverage.write_checkpoint
        def fail():
            original()
            raise RuntimeError("injected checkpoint failure")
        coverage.write_checkpoint=fail
        with pytest.raises(RuntimeError,match="injected"):
            flush_price_and_continuity(worker,coverage)
        assert db.execute("SELECT ts FROM research_prices WHERE symbol=?",(symbol,)).fetchone() is None
        assert db.execute("SELECT last_id FROM research_sequence_intervals WHERE symbol=?",(symbol,)).fetchone() is None
        assert worker.dirty_prices and coverage.dirty
        coverage.write_checkpoint=original
        flush_price_and_continuity(worker,coverage)
        assert db.execute("SELECT ts FROM research_prices WHERE symbol=?",(symbol,)).fetchone()[0]==100
        assert db.execute("SELECT last_id FROM research_sequence_intervals WHERE symbol=?",(symbol,)).fetchone()[0]==100
        assert not worker.dirty_prices and not coverage.dirty
    finally:db.close()

def test_combined_checkpoint_retries_both_buffers_after_rollback(tmp_path):
    exercise_combined_checkpoint(tmp_path/"combined.db","BINANCE:COMBINED")
