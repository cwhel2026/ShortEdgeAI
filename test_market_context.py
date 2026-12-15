import math
import pytest
from market_context import context,reference_symbols,report,qualified_symbol
from candles import Candles
from assistant_queries import read_project

def series(symbol,frame,end,returns):
    price=100.
    out=[]
    start=end-(len(returns)+1)*frame
    for i,r in enumerate([0.]+returns):
        old=price;price*=math.exp(r)
        out.append({"symbol":symbol,"frame":frame,"ts":start+i*frame,
                    "open":old,"high":max(old,price),"low":min(old,price),"close":price,"volume":10})
    return out

def test_exact_aligned_cross_market_context():
    frame,end=300,9000
    btc=[.002,-.001]*10
    asset=[2*x for x in btc]
    a=series("BINANCE:ETHUSDT",frame,end,asset)
    b=series("BINANCE:BTCUSDT",frame,end,btc)
    d=context("BINANCE:ETHUSDT",frame,end,a,b)
    assert d["ready"]
    assert d["correlation"]==pytest.approx(1)
    assert d["beta"]==pytest.approx(2)
    assert d["relative_strength_pct_points"]==pytest.approx((math.exp(.02)-math.exp(.01))*100)

def test_reject_gaps_future_and_cross_venue_data():
    frame,end=60,1800
    a=series("BINANCE:ETHUSDT",frame,end,[.001]*20)
    b=series("BINANCE:BTCUSDT",frame,end,[.002]*20)
    for invalid in (b[:-1],b[1:],series("MEXC:BTCUSDT",frame,end,[.002]*20),
                    series("BINANCE:BTCUSDT",frame,end+frame,[.002]*20)):
        d=context("BINANCE:ETHUSDT",frame,end,a,invalid)
        assert not d["ready"] and "btc_contiguous_window" in d["missing"]
        assert "correlation" not in d
    b[0]["close"]=float("nan")
    assert not context("BINANCE:ETHUSDT",frame,end,a,b)["ready"]

def test_constant_returns_do_not_invent_correlation():
    frame,end=60,1800
    a=series("BINANCE:ETHUSDT",frame,end,[0.]*20)
    b=series("BINANCE:BTCUSDT",frame,end,[0.]*20)
    d=context("BINANCE:ETHUSDT",frame,end,a,b)
    assert d["ready"] and d["correlation"] is None and d["beta"] is None
    assert d["btc_regime"]=="flat"

def test_reference_warming_does_not_change_scanner_membership():
    universe=["ETHUSDT","SOLUSDT"]
    assert reference_symbols("BINANCE",universe)==["BTCUSDT","ETHUSDT","SOLUSDT"]
    assert universe==["ETHUSDT","SOLUSDT"]
    assert reference_symbols("MEXC",["ETH_USDT","BTC_USDT"])==["BTC_USDT","ETH_USDT"]
    assert reference_symbols("BITUNIX",universe)==universe

def test_report_only_uses_exact_qualified_source(tmp_path):
    store=Candles(str(tmp_path/"candles.db"))
    try:
        frame,end=300,9000
        for symbol in ("BINANCE:ETHUSDT","MEXC:BTCUSDT","BTCUSDT"):
            rows=series(symbol,frame,end,[.002,-.001]*10)
            store.ingest(symbol,frame,[[r[k] for k in ("ts","open","high","low","close","volume")] for r in rows],end)
        assert not report(store.db,"BINANCE:ETHUSDT",frame,now=end+1)["ready"]
        rows=series("BINANCE:BTCUSDT",frame,end,[.002,-.001]*10)
        store.ingest("BINANCE:BTCUSDT",frame,[[r[k] for k in ("ts","open","high","low","close","volume")] for r in rows],end)
        assert report(store.db,"BINANCE:ETHUSDT",frame,now=end+1)["ready"]
        assert read_project(store.db,"owner",{"operation":"market_context","symbol":"BINANCE:ETHUSDT","frame":300})["available"]
        with pytest.raises(ValueError):qualified_symbol("ETHUSDT")
    finally:store.close()
