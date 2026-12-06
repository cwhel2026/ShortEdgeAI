import time

from live_signal_guard import live_entry_limits, reject_live_entry


def test_fresh_signal_within_drift(monkeypatch):
    monkeypatch.setenv("LIVE_ENTRY_MAX_SIGNAL_AGE", "30")
    monkeypatch.setenv("LIVE_ENTRY_MAX_PRICE_DRIFT_PCT", "0.02")
    now = 1000.0
    row = {"entry_ts": 995, "entry": 100.0, "symbol": "BINANCE:BTCUSDT", "side": "long", "stop": 95, "target": 110}
    assert reject_live_entry(row, {"price": 100.5}, now) is None


def test_stale_signal_rejected(monkeypatch):
    monkeypatch.setenv("LIVE_ENTRY_MAX_SIGNAL_AGE", "5")
    row = {"entry_ts": 100, "entry": 100.0}
    assert reject_live_entry(row, {"price": 100}, 110) == "stale_signal"


def test_price_drift_rejected(monkeypatch):
    monkeypatch.setenv("LIVE_ENTRY_MAX_PRICE_DRIFT_PCT", "0.005")
    row = {"entry_ts": 99, "entry": 100.0}
    assert reject_live_entry(row, {"price": 101}, 100) == "price_drift"


def test_limits_from_env(monkeypatch):
    monkeypatch.setenv("LIVE_ENTRY_MAX_SIGNAL_AGE", "12")
    limits = live_entry_limits()
    assert limits["max_signal_age"] == 12.0