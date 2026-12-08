"""Global scanner admission must not interfere with paper position management."""
import time

from dynamic import DynamicWorker
from research_scanner_schedule import global_entry_blocks
from universal import UniversalLedger


def _spec(**execution):
    return {
        "direction": "long",
        "entries": {"long": [{"feature": "rsi", "frame": 60, "op": "<", "value": 30}]},
        "stop_pct": 0.03,
        "target_pct": 0.06,
        "execution": execution,
    }


def test_global_sleep_reasons_and_market_specific_cooldown_is_not_global(tmp_path):
    ledger = UniversalLedger(str(tmp_path / "sleep.db"))
    ledger.account("a")
    catalog = {"a": (_spec(daily_max=6, max_positions=1, cooldown=3600), (60,))}
    assert global_entry_blocks(ledger.db, catalog, 101) == {}
    assert ledger.open("p", "a", "BITUNIX:BTCUSDT", "long",
                       100, 100, 1, .06, 95, 110, 200,
                       execution={"daily_max":6, "max_positions":1})
    assert global_entry_blocks(ledger.db, catalog, 101) == {"a": "position_limit"}
    assert ledger.close("p", 150, 110, .066, 0, "target")
    assert global_entry_blocks(ledger.db, catalog, 151) == {}
    # Per-market cooldown must be enforced by entry_blocks, not remove
    # the whole strategy from its entry routing index.
    catalog["a"][0]["execution"]["daily_max"] = 1
    assert global_entry_blocks(ledger.db, catalog, 151) == {"a": "daily_limit"}
    assert global_entry_blocks(ledger.db, catalog, 86400) == {}
    ledger.db.close()


def test_disabled_account_does_not_enter_scanner(tmp_path):
    ledger = UniversalLedger(str(tmp_path / "paused.db"))
    ledger.account("a")
    catalog = {"a": (_spec(daily_max=6), (60,))}
    with ledger.db:
        ledger.db.execute("INSERT INTO research_paused(id) VALUES(?)", ("a",))
    assert global_entry_blocks(ledger.db, catalog, 100) == {"a": "account_disabled"}
    with ledger.db:
        ledger.db.execute("DELETE FROM research_paused WHERE id=?", ("a",))
    assert global_entry_blocks(ledger.db, catalog, 100) == {}
    ledger.db.close()


def test_sleeping_strategy_exits_and_wakes_on_position_close(tmp_path):
    path = str(tmp_path / "worker.db")
    worker = DynamicWorker(path)
    worker.activate("a", _spec(daily_max=6, max_positions=1))
    worker.refresh_catalog()
    assert "a" in worker.routing_index.specs

    ts = time.time()
    assert worker.ledger.open("position", "a", "BITUNIX:BTCUSDT", "long",
                              ts - 10, 100, 1, .06, 95, 110, ts + 100,
                              execution={"daily_max":6, "max_positions":1})
    worker.refresh_at = 0
    worker.refresh_catalog()
    assert worker.scan_sleeping == {"a": "position_limit"}
    assert "a" not in worker.routing_index.specs
    # Paper exit path runs before the entry routing index is consulted.
    worker.observe("BITUNIX:BTCUSDT", ts, 94, {},
                   allow_entries=False, catalog_refreshed=True)
    row = worker.db.execute(
        "SELECT reason FROM research_positions WHERE id='position'"
    ).fetchone()
    assert row["reason"] == "stop"
    assert worker.refresh_at == 0
    worker.refresh_catalog()
    assert "a" in worker.routing_index.specs
    assert worker.scan_sleeping == {}
    worker.db.close()


def test_batch_admission_handles_more_than_200_accounts(tmp_path):
    ledger = UniversalLedger(str(tmp_path / "batch.db"))
    catalog = {}
    for i in range(205):
        account = f"strat-{i}"
        ledger.account(account)
        catalog[account] = (_spec(daily_max=6), (60,))
    blocked = global_entry_blocks(ledger.db, catalog, 100)
    assert blocked == {}
    ledger.db.close()


def test_missing_symbol_indicators_skip_admission_query(tmp_path, monkeypatch):
    import research_entry_eligibility
    worker = DynamicWorker(str(tmp_path / "missing.db"))
    worker.activate("a", _spec(daily_max=6, max_positions=3))
    worker.refresh_catalog()
    calls = []
    original = research_entry_eligibility.entry_blocks

    def spy(db, candidates, catalog, symbol, ts):
        calls.append(tuple(candidates))
        return original(db, candidates, catalog, symbol, ts)

    monkeypatch.setattr(research_entry_eligibility, "entry_blocks", spy)
    ts = time.time()
    worker.observe("BITUNIX:BTCUSDT", ts, 100.0,
                   {("_bar_end", 60): ts - 1},
                   allow_entries=True, catalog_refreshed=True)
    assert calls == [()]
    assert worker.capacity.state_of("a")[0] == "awaiting_indicators"
    worker.db.close()
