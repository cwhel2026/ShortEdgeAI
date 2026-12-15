import pytest
from storage import connect
from liquidation_context import parse,ensure_schema,persist,report

def event(symbol="BTCUSDT",side="SELL",kind=1,**kwargs):
    return {"e":"forceOrder","E":1000000,"st":kind,"ps":symbol,
            "o":{"s":symbol,"S":side,"q":"2","ap":"100","z":"1","T":999000,**kwargs}}

def test_parse_only_supported_fresh_filled_usdm_snapshots():
    assert parse(event(),1001)==("BTCUSDT","SELL",960,100.,1000.,1001)
    assert parse(event(kind=2),1001) is None
    assert parse(event("DOGEUSDT"),1001) is None
    assert parse(event(),1031) is None
    assert parse(event(),999) is None
    assert parse(event(z="3"),1001) is None
    assert parse(event(ap="NaN"),1001) is None
    assert parse(event(z="0"),1001) is None
    assert parse({"stream":"ethusdt@forceOrder","data":event()},1001) is None

def test_peak_is_idempotent_and_not_total(tmp_path):
    db=connect(str(tmp_path/"liquidations.db"))
    try:
        assert report(db,"BINANCE:BTCUSDT",1001)["status"]=="not_started"
        ensure_schema(db)
        a=parse(event(),1001)
        b=parse(event(z="2"),1001)
        c=parse(event(side="BUY"),1001)
        persist(db,[a,b,a,c],1001,True,0,4,0)
        result=report(db,"BINANCE:BTCUSDT",1021)
        assert result["status"]=="sampled"
        assert result["sides"]["long"]["peak_sampled_filled_notional"]==200
        assert result["sides"]["long"]["occupied_minutes"]==1
        assert result["sides"]["short"]["peak_sampled_filled_notional"]==100
        assert report(db,"BITUNIX:BTCUSDT",1021)["status"]=="unsupported"
        assert report(db,"BINANCE:ETHUSDT",1021)["sides"]["long"]["peak_sampled_filled_notional"] is None
        assert report(db,"BINANCE:BTCUSDT",1100)["status"]=="partial_or_stale"
        persist(db,[],1022,False,0,4,0)
        assert report(db,"BINANCE:BTCUSDT",1023)["status"]=="partial_or_stale"
        persist(db,[],1024,True,1024,0,0)
        assert not report(db,"BINANCE:BTCUSDT",1025)["window_connected"]
        persist(db,[],100000,True,99000,0,0)
        assert db.execute("SELECT COUNT(*) FROM research_liquidation_minutes").fetchone()[0]==0
    finally:db.close()
