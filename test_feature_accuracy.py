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

def test_wilder_reference():
    from features import wilder
    assert wilder([2,4,6,10,2],3)==pytest.approx(14/3)
    
def test_fvg():
    f=Features()
    h=deque([[0,100,101,1,0,102,99],[1,103,105,1,0,106,103],[2,107,108,1,0,109,106]])
    f.calculate("X",60,h)
    assert f.values["X"]["bull_fvg_pct",60]==pytest.approx((106/102-1)*100)
    assert f.values["X"]["bull_fvg_active",60]==1

def test_bear_sweep():
    f=Features()
    h=deque([[i,100,100,10,0,105,95] for i in range(20)])
    h.append([20,100,99,10,0,106,96])
    f.calculate("X",60,h)
    assert f.values["X"]["bear_sweep",60]==1
    assert f.values["X"]["bull_sweep",60]==0

def test_fvg_invalidation():
    f=Features()
    h=deque([[0,100,101,1,0,102,99],[1,103,105,1,0,106,103],[2,107,108,1,0,109,106]])
    f.calculate("X",60,h)
    h.append([3,105,100,1,0,106,99])
    f.calculate("X",60,h)
    assert f.values["X"]["bull_fvg_active",60]==0

def test_short_history_does_not_raise():
    f=Features()
    h=deque([[i,100+i,101+i,99+i,100.5+i,101+i,99+i] for i in range(14)])
    f.calculate("SHORT",60,h)
    assert ("rsi",60) in f.values["SHORT"]
