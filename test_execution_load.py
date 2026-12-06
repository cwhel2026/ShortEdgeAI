"""Lightweight stress helpers for execution pipeline batching."""
from unittest.mock import MagicMock

from event_worker import refresh_symbol_candles
from features import Features


def test_candle_refresh_skips_ready_history():
    features = Features()
    frame = 60
    symbol = "BINANCE:BTCUSDT"
    for i in range(26):
        features.history[symbol, frame].append([i, 1, 1, 1, None, 1, 1])
    store = MagicMock()
    retry_at = {}
    end_bucket = 25
    trade_ts = (end_bucket + 1) * frame
    refreshed = refresh_symbol_candles(
        features,
        store,
        symbol,
        trade_ts=trade_ts,
        retry_at=retry_at,
        now_mono=0,
        frames=(frame,),
    )
    assert refreshed == 0
    store.series.assert_not_called()