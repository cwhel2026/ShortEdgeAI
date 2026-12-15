from datetime import datetime,timezone
from collections import deque
import pytest
from session_regime_features import trend_efficiency,session_features
from features import Features
from strategy_design import validate_design
from dynamic import direction

def history():
    start=int(datetime(2026,12,15,8,tzinfo=timezone.utc).timestamp())//300
    return deque([[start+i,100,100,10,0,101,99] for i in range(6)]+[[start+6,101,103,10,0,104,100]])

def test_session_features_require_complete_same_venue_range_and_later_bar():
    h=history()
    s="BINANCE:ETHUSDT"
    v=session_features(s,300,h,{s})
    assert v["london_or_high_distance_pct"]==pytest.approx((103/101-1)*100)
    assert v["london_or_low_distance_pct"]==pytest.approx((103/99-1)*100)
    assert not session_features(s,300,list(h)[:6],{s})
    assert not session_features(s,300,list(h)[1:],{s})
    assert not session_features(s,300,h,{s,"MEXC:ETHUSDT"})
    assert not session_features(s,300,h,{"restored_checkpoint_unknown"})
    assert not session_features(s,60,h,{s})

def test_directional_efficiency_and_gaps():
    h=[[i,100,100+i,10,0,130,90] for i in range(21)]
    assert trend_efficiency(h)==1
    h=[[i,100,100+i%2,10,0,102,99] for i in range(21)]
    assert trend_efficiency(h)==0
    assert trend_efficiency(h[:-1]) is None
    h[-1][0]+=1
    assert trend_efficiency(h) is None

def test_feature_engine_clears_unavailable_session_evidence():
    h=history();s="BINANCE:ETHUSDT"
    f=Features();f.source_history[s,300].add(s)
    f.calculate(s,300,h)
    assert ("london_or_high_distance_pct",300) in f.values[s]
    f.source_history[s,300].add("MEXC:ETHUSDT")
    f.calculate(s,300,h)
    assert ("london_or_high_distance_pct",300) not in f.values[s]

def test_opening_range_family_validates_direction_and_timeframe():
    r={"feature":"london_or_high_distance_pct","frame":300,"op":">","value":.1}
    spec={"direction":"long","entries":{"long":[r,{"feature":"volume_ratio","frame":300,"op":">","value":1.5}]},"stop_pct":.01,"target_pct":.02}
    assert validate_design(spec,"london_opening_range")==spec
    assert direction(spec,{("london_or_high_distance_pct",300):.3,("volume_ratio",300):2})=="long"
    assert direction(spec,{("volume_ratio",300):2}) is None
    r["op"]="<"
    with pytest.raises(ValueError):validate_design(spec,"london_opening_range")
    r["op"]=">";r["frame"]=60
    with pytest.raises(ValueError):validate_design(spec,"london_opening_range")
