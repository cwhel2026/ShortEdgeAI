from event_worker import candle_symbol, entry_is_fresh


def test_candle_symbol_strips_venue_and_separator():
    assert candle_symbol("BINANCE:BTCUSDT") == "BTCUSDT"
    assert candle_symbol("MEXC:BTC_USDT") == "BTCUSDT"
    assert candle_symbol("BTCUSDT") == "BTCUSDT"


def test_entry_freshness_boundary():
    assert entry_is_fresh(100, 105)
    assert not entry_is_fresh(100, 105.01)
