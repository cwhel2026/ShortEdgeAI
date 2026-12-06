from event_worker import candle_symbol, candle_series, entry_is_fresh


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
