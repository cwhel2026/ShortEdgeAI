from collections import deque
from datetime import datetime,timezone
import pytest
from candles import Candles
from session_context import session_bounds,report,range_evidence
from volatility_context import expansion_ratio
from features import Features
from strategy_design import validate_design
from assistant_queries import read_project

def stamp(year,month,day,hour,minute=0):
    return int(datetime(year,month,day,hour,minute,tzinfo=timezone.utc).timestamp())

def test_session_clock_tracks_dst_and_previous_local_day():
    winter=stamp(2026,1,15,14)
    summer=stamp(2026,7,15,14)
    assert session_bounds("london",winter)[0]==stamp(2026,1,15,8)
    assert session_bounds("london",summer)[0]==stamp(2026,7,15,7)
    assert session_bounds("new_york",winter)[0]==stamp(2026,1,15,13)
    assert session_bounds("new_york",summer)[0]==stamp(2026,7,15,12)
    start,end,previous,previous_end=session_bounds("new_york",stamp(2026,3,8,13))
    assert start==stamp(2026,3,8,12) and previous==stamp(2026,3,7,13)
    assert end-start==previous_end-previous==9*3600

def test_opening_range_only_when_completed_and_exact_source(tmp_path):
    store=Candles(str(tmp_path/"session.db"))
    try:
        start=stamp(2026,1,15,8)
        symbol="BINANCE:ETHUSDT"
        rows=[[start+i*300,100,101+i,99-i,100,10] for i in range(6)]
        store.ingest(symbol,300,rows,start+1800)
        forming=report(store.db,symbol,now=start+1799)
        assert forming["opening_range_status"]=="forming" and forming["opening_range"] is None
        ready=report(store.db,symbol,now=start+1800)
        assert ready["opening_range_status"]=="ready"
        assert ready["opening_range"]["high"]==106 and ready["opening_range"]["low"]==94
        assert ready["opening_range"]["candle_vwap_proxy"]==100
        assert ready["previous_session"] is None and ready["previous_utc_day"] is None
        assert report(store.db,"MEXC:ETHUSDT",now=start+1800)["opening_range_status"]=="missing"
        store.db.execute("DELETE FROM historical_candles WHERE symbol=? AND ts=?",(symbol,start+600))
        store.db.commit()
        assert report(store.db,symbol,now=start+1800)["opening_range_status"]=="missing"
        assert read_project(store.db,"owner",{"operation":"session_context","symbol":symbol,"session":"london"})["available"]
    finally:store.close()

def bars():
    return deque([[i,100,100,10,0,101 if i<36 else 103,99 if i<36 else 97] for i in range(41)])

def test_volatility_ratio_independent_baseline():
    h=bars()
    assert expansion_ratio(h)==pytest.approx(3)
    assert expansion_ratio(list(h)[:-1]) is None
    f=Features()
    f.calculate("BINANCE:ETHUSDT",300,h)
    assert f.values["BINANCE:ETHUSDT"]["volatility_expansion_ratio",300]==pytest.approx(3)
    h[-1][0]+=1
    f.calculate("BINANCE:ETHUSDT",300,h)
    assert ("volatility_expansion_ratio",300) not in f.values["BINANCE:ETHUSDT"]

def test_zero_baseline_and_bad_values_remain_unavailable():
    h=bars()
    for b in list(h)[:36]:b[5]=b[6]=100
    assert expansion_ratio(h) is None
    h=bars();h[-1][5]=float("inf")
    assert expansion_ratio(h) is None

def test_new_family_requires_ratio_and_breakout():
    spec={"direction":"long","entries":{"long":[{"feature":"volatility_expansion_ratio","frame":300,"op":">","value":1.5},{"feature":"breakout_pct","frame":300,"op":">","value":.2}]},"stop_pct":.02,"target_pct":.04}
    assert validate_design(spec,"volatility_expansion")==spec
    spec["entries"]["long"].pop()
    with pytest.raises(ValueError):validate_design(spec,"volatility_expansion")
