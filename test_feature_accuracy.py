from collections import deque
import pytest
from features import Features

def test_wicks_and_body():
    f=Features()
    f.calculate("X",60,deque([[0,10,12,5,3,14,8]]))
    v=f.values["X"]
    assert v["body_range_ratio",60]==pytest.approx(1/3)
    assert v["upper_wick_ratio",60]==pytest.approx(1/3)
    assert v["lower_wick_ratio",60]==pytest.approx(1/3)
    assert v["cvd_imbalance",60]==pytest.approx(.6)

def test_flat_market():
    f=Features()
    h=deque([[i,100,100,10,0,100,100] for i in range(30)])
    f.calculate("X",60,h)
    v=f.values["X"]
    for k in ("atr_pct","macd_pct","ema_distance","bollinger_width","zscore"):
        assert v[k,60]==pytest.approx(0)
    assert v["rsi",60]==50
    assert v["stochastic",60]==50
    assert v["volume_ratio",60]==1

def test_missing_flow_clears_old_values():
    f=Features()
    h=deque([[i,100,99,10,5,101,98] for i in range(30)])
    f.calculate("X",60,h)
    assert f.values["X"]["bull_flow_divergence",60]==1
    h.append([30,100,99,0,None,101,98])
    f.calculate("X",60,h)
    assert ("bull_flow_divergence",60) not in f.values["X"]
    assert ("cvd_imbalance",60) not in f.values["X"]

def test_sweep():
    f=Features()
    h=deque([[i,100,100,10,0,105,95] for i in range(20)])
    h.append([20,100,101,10,0,103,94])
    f.calculate("X",60,h)
    assert f.values["X"]["bull_sweep",60]==1
    assert f.values["X"]["bear_sweep",60]==0
