import pytest
from storage import connect
from derivatives_context import parse_funding,parse_oi,ensure_schema,persist,report

def funding(symbol="ETHUSDT",**kwargs):
    return {"symbol":symbol,"markPrice":"101","indexPrice":"100","fundingRate":"0.0005",
            "fundingInterval":8,"nextFundingTime":str(20000*1000),**kwargs}

def oi(symbol="ETHUSDT",amount=100,ts=1000):
    return {"symbol":symbol,"openInterest":str(amount),"time":ts*1000}

def test_funding_units_and_reject_invalid_or_ambiguous():
    result=parse_funding([funding(),funding("BTCUSDT",fundingRate="NaN"),
                          funding("SOLUSDT"),funding("SOLUSDT"),funding("XRPUSDT",fundingInterval=0)],1000)
    assert list(result)==["ETHUSDT"]
    p=result["ETHUSDT"]
    assert p["rate_fraction"]==pytest.approx(.0005)
    assert p["rate_pct"]==pytest.approx(.05)
    assert p["basis_bps"]==pytest.approx(100)
    assert p["interval_hours"]==8

def test_oi_requires_matching_symbol_and_fresh_timestamp():
    assert parse_oi(oi(),"ETHUSDT",1001)["amount"]==100
    assert parse_oi(oi(),"BTCUSDT",1001) is None
    assert parse_oi(oi(),"ETHUSDT",1100) is None
    assert parse_oi(oi(ts=1010),"ETHUSDT",1000) is None
    assert parse_oi(oi(amount=0),"ETHUSDT",1001) is None

def test_forward_observations_and_venue_isolation(tmp_path):
    db=connect(str(tmp_path/"derivatives.db"))
    try:
        assert report(db,"BITUNIX:ETHUSDT",1000)["status"]=="not_started"
        ensure_schema(db)
        f=parse_funding([funding()],1000)
        first=parse_oi(oi(),"ETHUSDT",1000)
        persist(db,f,{"ETHUSDT":first},1000)
        assert report(db,"BITUNIX:ETHUSDT",1001)["funding"]["rate_pct"]==pytest.approx(.05)
        assert report(db,"BITUNIX:ETHUSDT",1001)["open_interest"] is None
        assert report(db,"BINANCE:ETHUSDT",1001)["oi_change_30m_pct"] is None
        second=parse_oi(oi(amount=125,ts=2800),"ETHUSDT",2801)
        persist(db,{},{"ETHUSDT":second},2801)
        data=report(db,"BINANCE:ETHUSDT",2802)
        assert data["funding"] is None
        assert data["oi_change_30m_pct"]==pytest.approx(25)
        assert data["oi_baseline_ts"]==1000
        assert report(db,"BITUNIX:ETHUSDT",2802)["status"]=="missing_or_stale"
        assert report(db,"BINANCE:ETHUSDT",3300)["status"]=="missing_or_stale"
        assert report(db,"MEXC:ETHUSDT",2802)["status"]=="unsupported"
        persist(db,{}, {},200000)
        assert db.execute("SELECT count(*) FROM research_oi_observations").fetchone()[0]==0
    finally:db.close()

def test_missing_baseline_and_settlement_boundary(tmp_path):
    db=connect(str(tmp_path/"boundary.db"))
    try:
        ensure_schema(db)
        f=parse_funding([funding(nextFundingTime="1100000")],1000)
        persist(db,f,{"ETHUSDT":parse_oi(oi(),"ETHUSDT",1000)},1000)
        assert report(db,"BITUNIX:ETHUSDT",1101)["status"]=="settlement_boundary_passed"
        persist(db,{},{"ETHUSDT":parse_oi(oi(amount=120,ts=2900),"ETHUSDT",2900)},2900)
        assert report(db,"BINANCE:ETHUSDT",2901)["oi_change_30m_pct"] is None
    finally:db.close()
