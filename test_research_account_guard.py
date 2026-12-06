from concurrent.futures import ThreadPoolExecutor, as_completed

from research_account_guard import account_advisory_key
from universal import UniversalLedger


def test_advisory_key_stable():
    assert account_advisory_key("acct-a") == account_advisory_key("acct-a")
    assert account_advisory_key("acct-a") != account_advisory_key("acct-b")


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


def test_concurrent_opens_same_strategy_respect_daily_max(tmp_path):
    path = str(tmp_path / "paper.sqlite")
    cfg = {"daily_max": 2, "max_positions": 10}

    def attempt(i):
        ledger = UniversalLedger(path)
        ledger.account("strat")
        ok = ledger.open(
            f"t{i}",
            "strat",
            f"BITUNIX:SYM{i}USDT",
            "long",
            200 + i,
            100,
            1,
            0.06,
            95,
            110,
            400,
            cfg,
        )
        ledger.db.close()
        return ok

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = [f.result() for f in [pool.submit(attempt, i) for i in range(12)]]
    assert sum(results) == 2
    verify = UniversalLedger(path)
    n = verify.db.execute(
        "SELECT count(*) FROM research_positions WHERE account_id=?", ("strat",)
    ).fetchone()[0]
    assert n == 2
    verify.db.close()


def test_daily_loss_cap_blocks_further_entries(tmp_path):
    path = str(tmp_path / "paper.sqlite")
    ledger = UniversalLedger(path)
    ledger.account("strat", 1000, 1000)
    cfg = {"daily_max": 10, "max_positions": 5, "daily_loss_pct": 1}
    day = 1_700_000_000.0
    assert ledger.open("a", "strat", "BITUNIX:AUSDT", "long", day, 100, 1, 5, 95, 110, day + 100, cfg)
    row = ledger.db.execute("SELECT qty FROM research_positions WHERE id='a'").fetchone()
    fee = row["qty"] * 90 * 0.0006
    assert ledger.close("a", day + 10, 90, fee, 0, "stop")
    assert not ledger.open(
        "b", "strat", "BITUNIX:BUSDT", "long", day + 20, 100, 1, 5, 95, 110, day + 120, cfg
    )
    ledger.db.close()

def test_overnight_loss_counts_on_close_day(tmp_path):
    ledger = UniversalLedger(str(tmp_path / "overnight.sqlite"))
    ledger.account("strat")
    cfg = {"daily_max": 10, "max_positions": 5, "daily_loss_pct": 1}
    day = 86400.0
    assert ledger.open("a", "strat", "BITUNIX:AUSDT", "long", day-10, 100, 1, .06, 95, 110, day+100, cfg)
    row = ledger.db.execute("SELECT qty FROM research_positions WHERE id='a'").fetchone()
    assert ledger.close("a", day+1, 90, row["qty"]*90*.0006, 0, "stop")
    assert not ledger.open("b", "strat", "BITUNIX:BUSDT", "long", day+2, 100, 1, .06, 95, 110, day+100, cfg)
    ledger.db.close()
