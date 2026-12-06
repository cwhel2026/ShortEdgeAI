from event_worker import candle_series

class Store:
    def series(self,symbol,frame,start,end):
        return [{"ts":60}] if symbol=="BTCUSDT" else []

def test_binance_cannot_use_bitunix_history():
    assert candle_series(Store(),"BINANCE:BTCUSDT",60,0,120)==[]

def test_bitunix_legacy_history_remains_available():
    assert candle_series(Store(),"BITUNIX:BTCUSDT",60,0,120)==[{"ts":60}]
