from research_stats_incremental import leaderboard_snapshot, record_close, read_account_stats
from universal import UniversalLedger


def test_incremental_close_stats(tmp_path):
    path = str(tmp_path / "paper.sqlite")
    ledger = UniversalLedger(path)
    ledger.account("acct")
    assert ledger.open("t1", "acct", "BITUNIX:BTCUSDT", "long", 100, 100, 1, 0.06, 95, 110, 200)
    assert ledger.close("t1", 150, 105, 0.06, 0, "target")
    stats = read_account_stats(ledger.db, "acct")
    assert stats["closed"] == 1
    assert stats["net_pnl"] > 0
    board = leaderboard_snapshot(ledger.db)
    assert board[0]["account_id"] == "acct"
    ledger.db.close()