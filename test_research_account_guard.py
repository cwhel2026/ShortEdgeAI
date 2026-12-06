from research_account_guard import account_advisory_key
from universal import UniversalLedger


def test_advisory_key_stable():
    assert account_advisory_key("acct-a") == account_advisory_key("acct-a")
    assert account_advisory_key("acct-a") != account_advisory_key("acct-b")


def test_daily_max_enforced_per_strategy_account(tmp_path):
    path = str(tmp_path / "paper.sqlite")
    ledger = UniversalLedger(path)
    ledger.account("strat")
    cfg = {"daily_max": 1, "max_positions": 5}
    assert ledger.open(
        "t1", "strat", "BITUNIX:BTCUSDT", "long", 100, 100, 1, 0.06, 95, 110, 200, cfg
    )
    assert not ledger.open(
        "t2", "strat", "BITUNIX:ETHUSDT", "long", 101, 100, 1, 0.06, 95, 110, 200, cfg
    )
    ledger.db.close()


def test_position_cap_enforced_per_strategy_account(tmp_path):
    path = str(tmp_path / "paper.sqlite")
    ledger = UniversalLedger(path)
    ledger.account("strat")
    cfg = {"daily_max": 10, "max_positions": 1}
    assert ledger.open(
        "t1", "strat", "BITUNIX:BTCUSDT", "long", 100, 100, 1, 0.06, 95, 110, 200, cfg
    )
    assert not ledger.open(
        "t2", "strat", "BITUNIX:ETHUSDT", "long", 101, 100, 1, 0.06, 95, 110, 200, cfg
    )
    ledger.db.close()