import pytest
from pump import PumpRadar

def test_threshold():
    r = PumpRadar()
    assert not r.observe("ABC", 0, 100)
    assert not r.observe("ABC", 60, 114.99)
    assert len(r.observe("ABC", 120, 115)) == 9

def test_window_expiry():
    r = PumpRadar()
    r.observe("ABC", 0, 100)
    r.observe("ABC", 301, 110)
    signals = r.observe("ABC", 302, 116)
    assert 300 not in [s.window_seconds for s in signals]
    assert 900 in [s.window_seconds for s in signals]

def test_symbol_isolation():
    r = PumpRadar()
    r.observe("ABC", 0, 1)
    assert not r.observe("XYZ", 1, 100)

def test_invalid_and_stale():
    r = PumpRadar()
    r.observe("ABC", 10, 100)
    with pytest.raises(ValueError):
        r.observe("ABC", 9, 120)
    with pytest.raises(ValueError):
        r.observe("ABC", 11, float("nan"))
