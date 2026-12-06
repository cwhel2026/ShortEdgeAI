"""Paper accuracy regression — ordering, intrabar, stale, duplicates, leaderboard parity."""
from performance import leaderboard
from test_research_routing_integrity import _long_rsi_spec, _regime_features
from universal import UniversalLedger


def test_intrabar_stop_before_target_conservative(tmp_path):
    from dynamic import DynamicWorker
    from factory import canonical

    path = str(tmp_path / "exit.db")
    trade_id = "paper-exit"
    UniversalLedger(path).account("a")
    UniversalLedger(path).open(
        trade_id, "a", "BITUNIX:BTCUSDT", "long", 100, 100, 1, 0.06, 95, 110, 200
    )
    UniversalLedger(path).db.close()
    worker = DynamicWorker(path)
    worker.observe(
        "BITUNIX:BTCUSDT",
        150,
        101,
        {},
        allow_entries=True,
        bar_high=102,
        bar_low=94,
        catalog_refreshed=True,
    )
    assert (
        worker.db.execute("SELECT reason FROM research_positions WHERE id=?", (trade_id,)).fetchone()[
            "reason"
        ]
        == "stop"
    )
    worker.db.close()


def test_stale_signal_clock_suppresses_reentry(tmp_path):
    import hashlib
    from dynamic import DynamicWorker
    from factory import canonical

    path = str(tmp_path / "stale.db")
    worker = DynamicWorker(path)
    body = canonical(_long_rsi_spec())
    account = hashlib.sha256(body.encode()).hexdigest()
    worker.activate(account, __import__("json").loads(body))
    worker.refresh_catalog()
    symbol = "BITUNIX:BTCUSDT"
    worker.last_bars[symbol] = {60: 60}
    features = _regime_features(120)
    worker.observe(symbol, 121.0, 100.0, features, catalog_refreshed=True)
    n1 = worker.db.execute("SELECT count(*) FROM dynamic_pending").fetchone()[0]
    worker.observe(symbol, 122.0, 100.0, features, catalog_refreshed=True)
    assert n1 == 1
    assert worker.db.execute("SELECT count(*) FROM dynamic_pending").fetchone()[0] == 0
    assert (
        worker.db.execute(
            "SELECT count(*) FROM research_positions WHERE exit_ts IS NULL"
        ).fetchone()[0]
        == 1
    )
    worker.db.close()


def test_leaderboard_matches_closed_trades_only(tmp_path):
    ledger = UniversalLedger(tmp_path / "lb.db")
    ledger.account("s")
    ledger.open("o", "s", "BINANCE:ZUSDT", "long", 1, 100, 1, 0.06, 95, 110, 1000)
    ledger.open("c", "s", "BINANCE:WUSDT", "long", 2, 100, 1, 0.06, 95, 110, 100)
    qty = ledger.db.execute("SELECT qty FROM research_positions WHERE id='c'").fetchone()["qty"]
    assert ledger.close("c", 3, 110, qty * 110 * 0.0006, 0, "target")
    rows = ledger.db.execute("SELECT * FROM research_positions").fetchall()
    board = leaderboard([{**dict(r), "strategy": r["account_id"]} for r in rows])
    assert len(board) == 1 and board[0]["closed"] == 1
    ledger.db.close()


def test_duplicate_position_id_rejected(tmp_path):
    ledger = UniversalLedger(tmp_path / "dup.db")
    ledger.account("s")
    assert ledger.open("same", "s", "BINANCE:DUSDT", "long", 1, 100, 1, 0.06, 95, 110, 100)
    assert not ledger.open("same", "s", "BINANCE:EUSDT", "long", 2, 100, 1, 0.06, 95, 110, 200)
    ledger.db.close()


def test_restart_preserves_realized(tmp_path):
    path = tmp_path / "restart.db"
    ledger = UniversalLedger(path)
    ledger.account("s")
    ledger.open("t", "s", "BINANCE:FUSDT", "long", 1, 100, 1, 0.06, 95, 110, 100)
    ledger.close("t", 2, 110, 0.066, 0, "target")
    ledger.db.close()
    ledger = UniversalLedger(path)
    assert ledger.db.execute("SELECT realized FROM research_positions WHERE id='t'").fetchone()[0] is not None
    ledger.db.close()

def test_target_gap_does_not_inflate_paper_profit(tmp_path):
    import pytest
    from dynamic import DynamicWorker

    path = str(tmp_path / "target-gap.db")
    ledger = UniversalLedger(path)
    for side, stop, target, observed, expected in (
        ("long", 95, 110, 120, 110 * .9995),
        ("short", 105, 90, 80, 90 * 1.0005),
    ):
        ledger.account(side)
        assert ledger.open(side, side, "BINANCE:" + side, side, 100, 100, 1, .06, stop, target, 200)
        worker = DynamicWorker(path)
        worker.observe("BINANCE:" + side, 150, observed, {}, allow_entries=False, catalog_refreshed=True)
        row = worker.db.execute("SELECT exit_price,reason FROM research_positions WHERE id=?", (side,)).fetchone()
        assert row["reason"] == "target"
        assert row["exit_price"] == pytest.approx(expected)
        worker.db.close()
    ledger.db.close()
