from candles import Candles
from candle_rollup_recovery import recover,rollup_missing

def test_rollup_exact_same_series_and_complete_minutes(tmp_path):
    store=Candles(str(tmp_path/"rollup.db"))
    try:
        symbol="BITUNIX:ETHUSDT"
        rows=[(i*60,100+i,102+i,99+i,101+i,2) for i in range(10)]
        store.ingest(symbol,60,rows,600)
        store.ingest(symbol,300,[(0,90,99,89,98,5)],600)
        assert recover(store,symbol,300,[0,300],600)==1
        out=list(store.series(symbol,300,0,600))
        assert out[0]["open"]==90
        assert tuple(out[1][k] for k in ("ts","open","high","low","close","volume"))==(300,105,111,104,110,10)
        assert recover(store,"BINANCE:ETHUSDT",300,[300],600)==0
        assert recover(store,symbol,300,[600],600)==0
    finally:store.close()

def test_gaps_invalid_and_conflicting_minutes_remain_missing():
    rows=[dict(ts=i*60,open=100,high=102,low=99,close=101,volume=2) for i in range(5)]
    assert len(rollup_missing(rows,300,[0]))==1
    assert rollup_missing(rows[:-1],300,[0])==[]
    assert rollup_missing(rows+[dict(rows[0],high=103)],300,[0])==[]
    bad=[dict(r) for r in rows];bad[2]["low"]=102
    assert rollup_missing(bad,300,[0])==[]
