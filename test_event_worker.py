from event_worker import candle_symbol, candle_series, entry_is_fresh, should_run_dynamic


def test_candle_symbol_strips_venue_and_separator():
    assert candle_symbol("BINANCE:BTCUSDT") == "BTCUSDT"
    assert candle_symbol("MEXC:BTC_USDT") == "BTCUSDT"
    assert candle_symbol("BTCUSDT") == "BTCUSDT"


def test_entry_freshness_boundary():
    assert entry_is_fresh(100, 105)
    assert not entry_is_fresh(100, 105.01)


class FakeStore:
    def __init__(self, rows): self.rows=rows
    def series(self, key, frame, start, end): return self.rows.get(key, [])


def test_candle_series_prefers_qualified_when_available():
    qualified=[{"ts":i} for i in range(26)]
    raw=[{"ts":i} for i in range(3)]
    store=FakeStore({"BINANCE:BTCUSDT":qualified,"BTCUSDT":raw})
    assert candle_series(store,"BINANCE:BTCUSDT",60,0,100)==qualified


def test_candle_series_falls_back_to_raw_legacy_storage():
    raw=[{"ts":i} for i in range(26)]
    store=FakeStore({"BTCUSDT":raw})
    assert candle_series(store,"BINANCE:BTCUSDT",60,0,100)==[]
    assert candle_series(store,"BITUNIX:BTCUSDT",60,0,100)==raw


def test_candle_series_prefers_freshest_source():
    stale=[{"ts":i} for i in range(26)]
    fresh=[{"ts":i+100} for i in range(26)]
    store=FakeStore({"BINANCE:BTCUSDT":stale,"BTCUSDT":fresh})
    assert candle_series(store,"BINANCE:BTCUSDT",60,0,200)==stale
    bitunix=FakeStore({"BITUNIX:BTCUSDT":stale,"BTCUSDT":fresh})
    assert candle_series(bitunix,"BITUNIX:BTCUSDT",60,0,200)==fresh


def test_sleeping_scanners_skip_unnecessary_indicator_work():
    minute = frozenset({60})
    multiple = frozenset({60, 300})
    assert not should_run_dynamic(False, False, False, True, (minute,), (60,))
    assert not should_run_dynamic(False, False, True, False, (minute,), (60,))
    assert not should_run_dynamic(False, False, True, True, (multiple,), (60,))
    assert should_run_dynamic(False, False, True, True, (multiple, minute), (60,))


def test_paper_positions_and_pending_entries_bypass_scanner_sleep():
    assert should_run_dynamic(True, False, False, False, (), ())
    assert should_run_dynamic(False, True, False, False, (), ())
    assert should_run_dynamic(True, False, False, True, (), ())
    assert should_run_dynamic(False, True, False, True, (), ())


def test_execution_prioritizes_open_positions_then_pending_then_research():
    from event_worker import priority_symbols
    assert priority_symbols(["A","B","C","D"],{"D"},{"B","D"})==["D","B","A","C"]


def test_sharded_warmup_and_repair_are_disjoint_and_exhaustive():
    from event_worker import shard_symbols
    from research_partition import WorkerShardConfig
    symbols={f"{venue}:COIN{i}USDT" for i in range(100) for venue in ("BITUNIX","BINANCE","MEXC")}
    groups=[shard_symbols(symbols,WorkerShardConfig("shard",i,4)) for i in range(4)]
    assert set.union(*groups)==symbols
    assert sum(map(len,groups))==len(symbols)
    assert shard_symbols(symbols,WorkerShardConfig("single",0,1))==symbols


def test_noncritical_maintenance_yields_to_live_backlog_but_snapshot_has_deadline():
    from event_worker import maintenance_allowed
    assert maintenance_allowed(999,1000)
    assert not maintenance_allowed(1000,1000)
    assert not maintenance_allowed(2000,1000,now=99,deadline=100)
    assert maintenance_allowed(2000,1000,now=100,deadline=100)


def test_frame_repair_cycle_without_fresh_ticks(monkeypatch):
    from event_worker import repair_candle_cycle
    calls=[]
    def repair(features,store,symbol,as_of,retry_at,now,frames,budget):
        calls.append((symbol,as_of,frames))
        return 1
    monkeypatch.setattr("event_worker.repair_symbol_frames",repair)
    # No event batch or tick freshness is needed to warm persisted candles.
    cursor,repaired=repair_candle_cycle(None,None,{"B","A"},(60,),{},0,1,1,100)
    assert (cursor,repaired)==(1,1)
    assert calls==[("A",100,(60,))]
    cursor,repaired=repair_candle_cycle(None,None,{"B","A"},(60,),{},cursor,1,1,101)
    assert (cursor,repaired)==(2,1)
    assert calls[-1]==("B",101,(60,))
    assert not entry_is_fresh(100,107)


def test_frame_repair_cycle_empty_or_exhausted_budget(monkeypatch):
    from event_worker import repair_candle_cycle
    def forbidden(*args):
        raise AssertionError("No repair should run")
    monkeypatch.setattr("event_worker.repair_symbol_frames",forbidden)
    assert repair_candle_cycle(None,None,set(),(),{},0,1,1,100)==(0,0)
    assert repair_candle_cycle(None,None,{"A"},(),{},0,1,0,100)==(0,0)
